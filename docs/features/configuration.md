# Configuration & Entrypoint

> **Category:** Infrastructure · **Source:** `src/config/`, `src/main.ts`, `src/infrastructure/server/{bootstrap,banner,bannerFormat,storageAdapter,storageManager,shutdownCoordinator}.ts`, `src/require-bun.ts`, `src/bun-only.ts`, `src/shared/{logger,version}.ts`

## Purpose & Scope

Configuration resolution, validation, and process entrypoint for the bunqueue server. Discovers an optional `bunqueue.config.{ts,js,mjs}` file, merges CLI flags > config file > environment variables > defaults, validates every active setting before binding any socket, and produces typed config objects (`ResolvedConfig`, `CloudConfig`, `S3BackupConfig`, TLS options) for `bootServer`.

- **Config layer (`src/config/`):** file discovery (`loader.ts`), `BunqueueConfig`/`defineConfig` (`types.ts`), single-source numeric table `SETTINGS` (`settings.ts`, `envSetting.ts`), whole-number parsing and error aggregation (`numbers.ts`, reusing `parseDurationEnv`/`assertDuration` from [Shared Timers & Durations](./shared-timers.md)), schema validation (`schema.ts`, `schemaFields.ts`), auth token parsing (`auth.ts`), boolean/log-word parsing (`text.ts`, `logging.ts`), storage selection (`storage.ts`), component env readers for embedded mode (`componentEnv.ts`), CLI flag helpers (`cliFlags.ts`), and once-per-process warning deduplication (`warnings.ts`).
- **Storage lifecycle (`storageAdapter.ts`, `storageManager.ts`):** driver strategy registration, validation, manager construction, and retryable/coalesced async shutdown (retaining adapter ownership on rejected shutdown; PostgreSQL tracks lease release, worker removal, broker unregister, event subscription, SQL pool, and deferred writes independently).
- **Entrypoint & runtime (`src/main.ts`, `src/shared/logger.ts`, `src/shared/version.ts`, `src/bun-only.ts`, `src/require-bun.ts`):** top-level server vs CLI dispatch, structured `Logger`, package `VERSION`, and Bun-only guards that fail fast under Node.

Delegated: server bootstrap/signals/graceful drain (`bootServer`), CLI command routing ([CLI](./cli.md)), TLS/auth/CORS enforcement ([Security](./security-tls-auth.md)), S3 backup execution ([S3 Backup](./backup-s3.md)), and Cloud telemetry ([Cloud Integration](./cloud-integration.md)).

## Public Interface

Exported from `src/config/index.ts`:

```typescript
export function defineConfig(config: BunqueueConfig): BunqueueConfig;
export function loadConfigFile(explicitPath?: string): Promise<BunqueueConfig | null>;
export function resolveServerConfig(fileConfig: BunqueueConfig | null, env?: Env): ResolvedConfig;
export function resolveCloudConfig(fileConfig: BunqueueConfig | null, dataPath?: string, env?: Env): CloudConfig | null;
export function resolveBackupConfig(fileConfig: BunqueueConfig | null, databasePath: string, env?: Env): S3BackupConfig;
export function resolveTlsServerOptions(config: { tlsCertFile?: string; tlsKeyFile?: string }): { certFile: string; keyFile: string } | null;
export class ConfigError extends Error { readonly problems: readonly string[] }
```

`defineConfig` and `BunqueueConfig` are re-exported from `src/main.ts` so user config files can `import { defineConfig } from 'bunqueue'`. Every resolver throws one aggregated `ConfigError` when an active setting is invalid; tolerated values populate `ResolvedConfig.configWarnings`. `resolveBackupConfig` never throws for backup problems and returns them in `configErrors` instead.

Component readers (`src/config/componentEnv.ts`, shared by embedded mode and `resolveServerConfig`): `readWebhookDelivery`, `readMonitoringThresholds`, and `readRemovedResultRetention`.

`Logger` (`src/shared/logger.ts`) exposes `enableJsonMode`, `disableJsonMode`, `setLevel`, level methods (`debug`/`info`/`warn`/`error`, `debugToStderr`/`infoToStderr`), and component singletons (`serverLog`, `tcpLog`, `httpLog`, `cronLog`, `statsLog`, `storageLog`, `queueLog`, `webhookLog`, `backupLog`). `LogEntry` (`{ timestamp, level, component, message, reqId?, data? }`) is emitted in JSON mode only.

## Entrypoint & Resolution Behavior

### Process Dispatch (`src/main.ts`)

1. All side-effecting dispatch and logger bootstrap are gated on `if (import.meta.main)` so importing `defineConfig` from `bunqueue` is side-effect free.
2. Bare invocation (no `process.argv[2]`) calls `loadConfigFile()` -> `resolveServerConfig()` -> `bootServer()`. Any argument routes dynamically to `src/cli/index.ts`.
3. `exitOnConfigError` catches `ConfigError`, prints `Fatal error: <message>` to stderr (or `{ "ok": false, "error": ... }` with `--json`), and exits `1` without a stack trace. Unexpected errors rethrow with full stack traces.
4. `LOG_FORMAT` / `LOG_LEVEL` apply immediately on startup under `import.meta.main`; `bootServer` then applies resolved config (`logging.*` > env > `text`/`info`). `bootServer` only enables JSON mode and never disables an already-enabled JSON logger.

### Config File Discovery & Schema (`loader.ts`, `schema.ts`)

- Explicit path: resolves to absolute and throws `ConfigError` (`Config file not found: <abs>`) if missing.
- Auto-discovery: checks `bunqueue.config.ts`, `bunqueue.config.js`, `bunqueue.config.mjs` in `process.cwd()`, verifying `assertSafeAutoDiscoveredConfig` (rejects symlinks, world-writable `0o002` files, and foreign non-root UIDs on POSIX) before importing and returning `mod.default ?? mod` or `null`.
- `normalizeConfigFile` returns a validated copy: `null` sections/keys count as absent; finite numbers in range are floored; ports, `timeouts.shutdown`/`stats`, and `backup.interval`/`retention` also accept numeric strings; non-boolean values in boolean fields keep JS truthiness with a warning; `cors.origins` accepts an array or comma-separated string (dropping empty/nullish items with a warning); unknown keys warn without failing startup.
- `timeouts.worker`, `timeouts.lock`, `webhooks.maxRetries`, and `webhooks.retryDelay` in config files are ignored with a warning naming the authoritative env var (`WORKER_TIMEOUT_MS`, `LOCK_TIMEOUT_MS`, `WEBHOOK_*`).

### Validation Rules (`numbers.ts`, `text.ts`, `auth.ts`, `settings.ts`)

- **Whole numbers (`readEnvInteger` / `parseIntegerEnv`):** accept optional sign, digits, decimal fraction (truncated), matching unit (`ms`/`mb`, any case), and trailing `# comment`. Reject scientific notation (`1e12`), foreign units (`30s`, `5m`), hex (`0x10`), and trailing garbage (`6789abc`). Empty/unset env vars fall through to the next source; an empty canonical env var hides legacy aliases (`??`).
- **Booleans (`envBoolean`):** accept `1`/`0`, `true`/`false`, `yes`/`no`, `on`/`off` (any case, trimmed). Unknown words emit a warning and keep their default/compatibility value (`false` for `S3_BACKUP_ENABLED`/`S3_VIRTUAL_HOSTED_STYLE`/`METRICS_AUTH`; `true` for `BUNQUEUE_CLOUD_*`).
- **Log words (`resolveLogging`):** case-insensitive, quotes stripped; aliases `warning` -> `warn`, `trace`/`verbose` -> `debug`, `fatal`/`critical` -> `error`. Unknown words warn and leave level unchanged / format as `text`.
- **CLI flags:** missing or empty flag values error instead of coercing `true` to `1`.
- **Auth tokens (`auth.ts`):** every entry in `auth.tokens` must be a non-blank string (trimmed); blank or non-string entries fail startup. `AUTH_TOKENS` and `--auth-tokens` split on commas, trim, and drop empty segments; a non-empty value yielding zero tokens (e.g. `,`) is a `ConfigError`. Both configured and presented tokens are trimmed before comparison; blank tokens never authenticate. `auth.tokens: []` explicitly disables auth.
- **Disabled-feature isolation (`ConfigIssues.forFeature`):** invalid `BUNQUEUE_POSTGRES_*` off PostgreSQL, `BUNQUEUE_CLOUD_*` without Cloud, `BUNQUEUE_CLOUD_INTERVAL_MS` (adaptive cadence, never applied), and `S3_BACKUP_*` while backups are off downgrade to warnings rather than aborting startup.
- **Component env pre-validation:** `resolveServerConfig` validates `WORKER_CLEANUP_INTERVAL_MS`, `TCP_IDLE_TIMEOUT_MS`, `TCP_MAX_WRITE_QUEUE_BYTES`, `RATE_LIMIT_*`, and monitoring thresholds up front so typos fail before binding. Embedded components reuse the same `SETTINGS` definitions and log tolerated values once via `warnConfigOnce`.

### Storage, TLS, Cloud & Backup Resolution

- **Storage driver (`selectStorage`):** file fields precede env vars: `storage.driver` (`memory` | `sqlite` | `postgres`) -> `storage.url` (`postgres`) -> `storage.dataPath` (`sqlite`) -> `BUNQUEUE_STORAGE_DRIVER` -> `BUNQUEUE_POSTGRES_URL` -> `BUNQUEUE_DATA_PATH` > `BQ_DATA_PATH` > `DATA_PATH` > `SQLITE_PATH` -> `memory`. Ambiguous combinations (PostgreSQL + SQLite path) or `sqlite` without a path fail startup.
- **PostgreSQL:** values must be positive (`maxQueuedOperations >= 0`); runtime enforces minimums (pool 2, lease 1000 ms, poll 25 ms). Session timeouts cap at `POSTGRES_MAX_SESSION_TIMEOUT_MS` (`2_147_483_647` ms). On init failure the partial pool is closed; `shutdownPostgres()` releases leases, workers, broker registration, listeners, and pool in order (retried once on transient rejection).
- **Retention & removed results:** `maxCompletedJobs` (default `50_000`) bounds the hot cache/recovery window, not disk retention. `completedRetentionMs` (`null` default; `0` = next tick) enables bounded SQLite/memory age cleanup (ignored on PostgreSQL). `removedResultRetentionMs` (`60_000`) and `maxRemovedResults` (`1_000`) bound the memory-only `removedResults` ring for `removeOnComplete` completion waits (`0` disables; ignored on PostgreSQL; embedded `getSharedManager` reads the same env vars via `readRemovedResultRetention`; see [Core Queue Engine](./core-queue-engine.md#removed-result-retention)).
- **TLS (`resolveTlsServerOptions`):** neither set -> `null`; exactly one set -> throws `TLS misconfigured` and exits `1` before binding; both set -> `{ certFile, keyFile }`.
- **Cloud (`resolveCloudConfig`):** returns `null` unless both `url` and `apiKey` resolve; missing `instanceId` logs an error and returns `null`. Strips trailing slashes from `url`; defaults `instanceName` to `hostname()`.
- **S3 backup (`resolveBackupConfig`):** reads `S3_*` with `AWS_*` fallbacks and requires persistent SQLite (enabling S3 backup with `memory` or `postgres` fails startup via `backupStartupError()`). Missing credentials or invalid interval (`< 60000`) / retention (`< 1`) on SQLite populate `configErrors`, log at error level, and skip scheduled/manual backups without stopping the server; `bunqueue backup` CLI throws `ConfigError` on invalid interval/retention.

### Bun-Only Guards & Startup Banner

- `src/bun-only.ts` is mapped under the `"node"` export condition for all package entrypoints (`.`, `./client`, `./queue`, `./mcp`, `./workflow`, `./agents`), throwing an actionable Bun-required error under Node.
- `src/require-bun.ts` is imported first by `src/client/index.ts` and `src/client/workflow/index.ts` as defense-in-depth for bundlers running on Node.
- `banner.ts` / `bannerFormat.ts` render startup output inside a non-fatal `try/catch` before listeners bind: `LISTENERS` (RFC 3986 IPv6 bracketing), `ENDPOINTS`, `RUNTIME` (redacted PG host/schema, broker ID, SQLite WAL, TLS cert basename + SIGHUP, token count without secrets), and context-aware `QUICK TOOLS`. Strips ANSI/control bytes from dynamic strings and respects `NO_COLOR`, `TERM=dumb`, `COLORTERM`, and `FORCE_COLOR` (`src/shared/colorSupport.ts`).
- Graceful shutdown (`shutdownCoordinator.ts`) memoizes one cleanup promise on the first signal, drains active jobs within `shutdownTimeoutMs`, runs best-effort optional cleanup, and gives storage two bounded close attempts before exiting `0` or `1`.

## Configuration

Resolved by `resolveServerConfig` from `SETTINGS` (`src/config/settings.ts`). "Accepts" applies to env vars, config-file keys (fractions truncated), and CLI flags. "boolean" accepts `1`/`0`, `true`/`false`, `yes`/`no`, `on`/`off` (any case).

| Env var | Config-file path / flag | Default | Accepts |
| --- | --- | --- | --- |
| `TCP_PORT` / `HTTP_PORT` | `server.tcpPort` / `httpPort` (`--tcp-port` / `--http-port`) | `6789` / `6790` | `0..65535` (`0` = OS-assigned) |
| `HOST` | `server.host` / `--host` | `0.0.0.0` | string |
| `TCP_SOCKET_PATH` / `HTTP_SOCKET_PATH` | `server.tcpSocketPath` / `httpSocketPath` | `undefined` | string |
| `TLS_CERT_FILE` / `TLS_KEY_FILE` | `server.tlsCertFile` / `tlsKeyFile` (`--tls-cert` / `--tls-key`) | `undefined` | string (both or neither) |
| `AUTH_TOKENS` | `auth.tokens` / `--auth-tokens` | `[]` | non-blank comma-separated / string[] |
| `BUNQUEUE_STORAGE_DRIVER` | `storage.driver` | inferred | `memory`, `sqlite`, `postgres` |
| `BUNQUEUE_DATA_PATH` > `BQ_DATA_PATH` > `DATA_PATH` > `SQLITE_PATH` | `storage.dataPath` / `--data-path` | `undefined` | string |
| `BUNQUEUE_MAX_COMPLETED_JOBS` / `MAX_COMPLETED_JOBS` | `storage.maxCompletedJobs` / `--max-completed-jobs` | `50000` | `>= 1` |
| `BUNQUEUE_COMPLETED_RETENTION_MS` / `COMPLETED_RETENTION_MS` | `storage.completedRetentionMs` / `--completed-retention-ms` | `null` | `ms >= 0` (file: or `null`) |
| `BUNQUEUE_REMOVED_RESULT_RETENTION_MS` | `storage.removedResultRetentionMs` / `--removed-result-retention-ms` | `60000` | `ms >= 0` (`0` off; invalid = default) |
| `BUNQUEUE_MAX_REMOVED_RESULTS` | `storage.maxRemovedResults` / `--max-removed-results` | `1000` | `>= 0` (`0` off; invalid = default) |
| `BUNQUEUE_POSTGRES_URL` / `_NAMESPACE` / `BUNQUEUE_BROKER_ID` | `storage.url` / `namespace` / `brokerId` | `undefined` / `default` / generated | string |
| `BUNQUEUE_POSTGRES_POOL_SIZE` / `_LEASE_DURATION_MS` / `_POLL_INTERVAL_MS` | `storage.poolSize` / `leaseDurationMs` / `pollIntervalMs` | `4` / `30000` / `250` | `>= 1` (runtime mins: `2`, `1000`, `25`) |
| `BUNQUEUE_POSTGRES_STATEMENT_TIMEOUT_MS` / `_LOCK_TIMEOUT_MS` / `_IDLE_TRANSACTION_TIMEOUT_MS` | `storage.statementTimeoutMs` / `lockTimeoutMs` / `idleTransactionTimeoutMs` | `30000` / `5000` / `30000` | `ms 1..2147483647` |
| `BUNQUEUE_POSTGRES_MAX_CONCURRENT_OPERATIONS` / `_MAX_QUEUED_OPERATIONS` | `storage.maxConcurrentOperations` / `maxQueuedOperations` | `16` / `128` | `>= 1` / `>= 0` |
| `BUNQUEUE_POSTGRES_MAX_SNAPSHOT_JOBS` / `_MAX_SNAPSHOT_PAYLOAD_BYTES` | `storage.maxSnapshotJobs` / `maxSnapshotPayloadBytes` | `100000` / `268435456` | `>= 1` / `bytes >= 1` |
| `CORS_ALLOW_ORIGIN` | `cors.origins` | `[]` | string[] / comma-separated |
| `METRICS_AUTH` / `METRICS_MAX_QUEUES` | `auth.requireAuthForMetrics` / `telemetry.maxPrometheusQueues` | `false` / `100` | boolean / `>= 0` (`0` = no per-queue series) |
| `S3_BACKUP_ENABLED` / `_INTERVAL` / `_RETENTION` / `S3_VIRTUAL_HOSTED_STYLE` | `backup.enabled` / `interval` / `retention` / `virtualHostedStyle` | `false` / `21600000` / `7` / provider | boolean / `>= 60000` / `>= 1` / boolean |
| `SHUTDOWN_TIMEOUT_MS` / `STATS_INTERVAL_MS` | `timeouts.shutdown` / `timeouts.stats` | `30000` / `300000` | `ms >= 0` / `ms >= 1` |
| `WEBHOOK_MAX_RETRIES` / `WEBHOOK_RETRY_DELAY_MS` | env only (`webhooks.*` ignored) | `3` / `1000` | `>= 1` / `ms >= 0` |
| `WORKER_TIMEOUT_MS` / `LOCK_TIMEOUT_MS` / `WORKER_CLEANUP_INTERVAL_MS` | env only (`timeouts.worker`/`lock` ignored) | `30000` / `5000` / `60000` | `ms >= 1` |
| `TCP_IDLE_TIMEOUT_MS` / `TCP_MAX_WRITE_QUEUE_BYTES` | env only | `60000` / `67108864` | `>= 0` (`0` disables) |
| `TCP_MAX_CONNECTIONS` / `TCP_AUTH_TIMEOUT_MS` | env only | `10000` / `15000` | `>= 1` / `ms >= 0` (`0` disables) |
| `TRUST_PROXY` / `TRUST_PROXY_HOPS` | env only | `false` / `1` | boolean / integer `>= 1` |
| `RATE_LIMIT_WINDOW_MS` / `_CLEANUP_MS` / `_MAX_REQUESTS` | env only | `60000` / `60000` / `10000` | `>= 1` (`0` disables window) / `>= 1` / `>= 1` |
| `LOG_LEVEL` / `LOG_FORMAT` | `logging.level` / `logging.format` | `info` / `text` | `debug\|info\|warn\|error` (+ aliases) / `text\|json` |
| `QUEUE_IDLE_THRESHOLD_MS` / `WORKER_OVERLOAD_THRESHOLD_MS` | env only | `30000` | `ms >= 0` (`0` disables) |
| `QUEUE_SIZE_THRESHOLD` / `MEMORY_WARNING_MB` / `STORAGE_WARNING_MB` | env only | `0` (disabled) | `>= 0` |
| `BUNQUEUE_CLOUD_INCLUDE_JOB_DATA`, `_USE_WEBSOCKET`, `_USE_HTTP`, `_REMOTE_COMMANDS` | env only | `true` | boolean |
| `BUNQUEUE_CLOUD_INTERVAL_MS` / `_BUFFER_SIZE` / `_CIRCUIT_BREAKER_THRESHOLD` / `_RESET_MS` | env only (`_INTERVAL_MS` adaptive, not applied) | `15000` / `720` / `5` / `60000` | `>= 1` |

`METRICS_AUTH` enabled with no auth token logs a startup warning and causes `/prometheus` to answer `503`.

### Upgrade compatibility with 2.9.10

Values that worked as intended on 2.9.10 remain accepted; values 2.9.10 replaced or ignored keep the same effective value with a startup warning; only values that 2.9.10 misread (`30s`, `1e3`) or could not safely run with (`NaN` port, `0` stats/lock/worker/webhook/rate-limit bounds, negative shutdown timeout, blank auth tokens) abort startup.

| Input | Current behavior |
| --- | --- |
| `+6789`, `6789.0`, `1500.5`, `5000ms`, `512MB`, `60000 # comment` | Accepted (fractions truncated) |
| `TCP_IDLE_TIMEOUT_MS` / `TCP_MAX_WRITE_QUEUE_BYTES` `-1` or `abc` | `0` (disabled) + warning |
| Monitoring thresholds `-1` or `abc` | `0` (disabled) + warning |
| `BUNQUEUE_COMPLETED_RETENTION_MS` `-1`, `abc`, blank, or invalid file value | Retention off + warning |
| `METRICS_MAX_QUEUES`, `*_MAX_COMPLETED_JOBS`, PG counts/timeouts (`abc`/out of range low) | Default + warning |
| `RATE_LIMIT_WINDOW_MS=0` / negative; `RATE_LIMIT_CLEANUP_MS` `<= 0` or `abc`; `RATE_LIMIT_MAX_REQUESTS=abc` | Window disabled (warn on negative) / default sweep + warn / no limit + warn (`0`, `-1` error) |
| `WEBHOOK_RETRY_DELAY_MS` `abc` or `-1` | `0` ms (immediate retries) + warning |
| `S3_BACKUP_INTERVAL` / `_RETENTION` `0` or `abc`; missing S3 creds or out-of-range | Default + warning; server runs without backups + error log |
| Unknown boolean or log word; quoted `"true"` / `"info"`; `WARNING`/`trace`/`verbose`/`fatal` | Default/compat value + warning; log aliases mapped |
| Inactive-feature env vars (`BUNQUEUE_POSTGRES_*`, `BUNQUEUE_CLOUD_*`, `S3_BACKUP_*`, `_CLOUD_INTERVAL_MS`) | Warning only |
| Empty canonical `BUNQUEUE_MAX_COMPLETED_JOBS` / `BUNQUEUE_COMPLETED_RETENTION_MS` | Default / off (hides legacy alias) |
| File: numeric strings for ports/shutdown/stats/backup; `null` keys; `cors.origins` string or sparse array; non-boolean booleans; `timeouts.worker`/`lock`, `webhooks.*` | Parsed / unset / split + warn / truthiness + warn / ignored + warn naming env var |
| `bunqueue start --tcp-port`/`--http-port` `abc`/out-of-range (`-p abc`) | Warning + default `6789`/`6790` (`-p` dropped); misread forms error |
| `AUTH_TOKENS=$'s3cret\n'` / client `"s3cret\n"` | Both sides trimmed; matches |

## Related Docs

- [CLI](./cli.md) · [Security: TLS, Auth, CORS](./security-tls-auth.md) · [S3 Backup](./backup-s3.md) · [Cloud Integration](./cloud-integration.md)
- [Core Queue Engine](./core-queue-engine.md) · [PostgreSQL 17-19 Multi-Broker](./postgres-multibroker.md) · [Stats & Monitoring](./stats-and-monitoring.md)
- [Architecture](../architecture.md) · [Data Model](../data-model.md)

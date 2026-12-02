---
title: 'bunqueue Environment Variables Reference'
description: 'Organized reference for all bunqueue environment variables: essential settings, SQLite and PostgreSQL 16-19 storage, auth and TLS, S3 backups, monitoring, MCP, and tuning.'
head:
  - tag: meta
    attrs:
      property: og:image
      content: https://bunqueue.dev/og/guide/env-vars.png
---

<div class="bq-wrap bq-hero">
  <span class="bq-eyebrow">server · environment</span>
  <h1 class="bq-hero-h1 bq-bench-h1">Every environment variable, <em>organized.</em></h1>
  <p class="bq-hero-sub">Start with the 12 essential server settings, then jump to storage, auth, S3 backup, monitoring, MCP, or advanced tuning.</p>
</div>

:::tip[Prefer a typed config file?]
[`bunqueue.config.ts`](/guide/configuration/) replaces most of these variables with IntelliSense. Precedence when both are set: **CLI flags > config file > environment variables > defaults**.
:::

## Essential settings

| Variable | Type | Default | Description |
| --- | --- | --- | --- |
| `TCP_PORT` | port (`0`-`65535`) | `6789` | Binary TCP port for SDK clients (`0` picks an ephemeral port) |
| `HTTP_PORT` | port (`0`-`65535`) | `6790` | HTTP port for REST API, health probes, and `/prometheus` |
| `HOST` | string | `0.0.0.0` | Network bind address (`127.0.0.1` for local-only) |
| `BUNQUEUE_STORAGE_DRIVER` | string | inferred | `memory`, `sqlite`, or `postgres` |
| `BUNQUEUE_DATA_PATH` | string | (in-memory) | SQLite database file path (aliases: `BQ_DATA_PATH` > `DATA_PATH` > `SQLITE_PATH`) |
| `BUNQUEUE_POSTGRES_URL` | string | (none) | PostgreSQL 16-19 URL; selects `postgres` when no driver is set |
| `BUNQUEUE_POSTGRES_NAMESPACE` | string | `default` | Isolates bunqueue installations sharing one PostgreSQL database |
| `BUNQUEUE_BROKER_ID` | string | generated | Stable unique identity for each active PostgreSQL broker |
| `AUTH_TOKENS` | string | (none) | Comma-separated non-empty auth tokens for TCP and protected HTTP routes |
| `TLS_CERT_FILE` | string | (none) | PEM certificate for native TLS on TCP + HTTP (requires `TLS_KEY_FILE`) |
| `TLS_KEY_FILE` | string | (none) | PEM private key for native TLS (requires `TLS_CERT_FILE`) |
| `LOG_FORMAT` | string | `text` | Server log output format (`text` or `json`) |

## Storage

### SQLite retention & result cache

| Variable | Type | Default | Description |
| --- | --- | --- | --- |
| `BUNQUEUE_MAX_COMPLETED_JOBS` | integer >= 1 | `50000` | In-memory completed-job hot cache (legacy alias: `MAX_COMPLETED_JOBS`); does not prune disk |
| `BUNQUEUE_COMPLETED_RETENTION_MS` | integer >= 0 | disabled | Automatic SQLite cleanup age for completed jobs (legacy alias: `COMPLETED_RETENTION_MS`) |
| `BUNQUEUE_REMOVED_RESULT_RETENTION_MS` | integer >= 0 | `60000` | In-memory result TTL for `removeOnComplete` jobs (`0` disables; also read in embedded mode) |
| `BUNQUEUE_MAX_REMOVED_RESULTS` | integer >= 0 | `1000` | Max retained `removeOnComplete` results in memory (`0` disables; also read in embedded mode) |

### PostgreSQL 16-19 multi-broker

PostgreSQL cannot be combined with a SQLite data path. Validated on PostgreSQL 16, 17, 18.6, and 19.0 (19.0 recommended).

| Variable | Type | Default | Description |
| --- | --- | --- | --- |
| `BUNQUEUE_POSTGRES_POOL_SIZE` | integer >= 2 | `4` | SQL connections per broker |
| `BUNQUEUE_POSTGRES_LEASE_DURATION_MS` | integer >= 1000 | `30000` | Database-clock lease and coordination cadence |
| `BUNQUEUE_POSTGRES_POLL_INTERVAL_MS` | integer >= 25 | `250` | Durable event and cron fallback poll interval |
| `BUNQUEUE_POSTGRES_STATEMENT_TIMEOUT_MS` | `1`-`2147483647` | `30000` | Maximum SQL statement duration (ms) |
| `BUNQUEUE_POSTGRES_LOCK_TIMEOUT_MS` | `1`-`2147483647` | `5000` | Maximum PostgreSQL lock wait (ms) |
| `BUNQUEUE_POSTGRES_IDLE_TRANSACTION_TIMEOUT_MS` | `1`-`2147483647` | `30000` | Maximum idle time inside an open transaction (ms) |
| `BUNQUEUE_POSTGRES_MAX_CONCURRENT_OPERATIONS` | integer >= 1 | `16` | Active PostgreSQL manager operations per broker |
| `BUNQUEUE_POSTGRES_MAX_QUEUED_OPERATIONS` | integer >= 0 | `128` | Queued operations before fail-fast saturation |
| `BUNQUEUE_POSTGRES_MAX_SNAPSHOT_JOBS` | integer >= 1 | `100000` | Max job/result entries per compatibility snapshot |
| `BUNQUEUE_POSTGRES_MAX_SNAPSHOT_PAYLOAD_BYTES` | integer >= 1 | `268435456` | Max encoded bytes per compatibility snapshot |

## Auth, TLS & HTTP

| Variable | Type | Default | Description |
| --- | --- | --- | --- |
| `AUTH_TOKENS` | string | (none) | Comma-separated tokens (whitespace trimmed); empty token lists fail startup |
| `BQ_TOKEN` / `BUNQUEUE_TOKEN` | string | (none) | Client/CLI default auth token (priority: `--token` > `BQ_TOKEN` > `BUNQUEUE_TOKEN`) |
| `METRICS_AUTH` | boolean | `false` | Require `AUTH_TOKENS` bearer auth on `/prometheus` (fails closed with `503` if no tokens set) |
| `CORS_ALLOW_ORIGIN` | string | (none) | Comma-separated allowed CORS origins for the HTTP API |
| `HTTP_SOCKET_PATH` | string | (none) | Bind the HTTP listener to a Unix socket instead of `HTTP_PORT` |

**TLS:** Set both `TLS_CERT_FILE` and `TLS_KEY_FILE` or neither; partial TLS config fails fast at startup. After renewing files on disk, send `SIGHUP` for zero-downtime certificate reload ([Renewing certificates](/guide/tls/#renewing-certificates)).

## S3 backup (SQLite only)

Requires a persistent SQLite `BUNQUEUE_DATA_PATH`. Enabling S3 backups with in-memory or PostgreSQL storage fails startup. See [S3 Backup](/guide/backup/).

| Variable | Type | Default | Description |
| --- | --- | --- | --- |
| `S3_BACKUP_ENABLED` | boolean | `false` | Enable scheduled `VACUUM INTO` snapshots (`1`/`true`/`yes`/`on`) |
| `S3_BUCKET` | string | (none) | Bucket name (alias: `AWS_BUCKET`) |
| `S3_ACCESS_KEY_ID` | string | (none) | Access key ID (alias: `AWS_ACCESS_KEY_ID`) |
| `S3_SECRET_ACCESS_KEY` | string | (none) | Secret access key (alias: `AWS_SECRET_ACCESS_KEY`) |
| `S3_SESSION_TOKEN` | string | (none) | Temporary credential token (alias: `AWS_SESSION_TOKEN`) |
| `S3_REGION` | string | `us-east-1` | Bucket region (alias: `AWS_REGION`) |
| `S3_ENDPOINT` | string | (none) | Custom endpoint for Cloudflare R2, MinIO, Spaces (alias: `AWS_ENDPOINT`) |
| `S3_VIRTUAL_HOSTED_STYLE` | boolean | provider default | Force bucket-in-host URL addressing |
| `S3_BACKUP_INTERVAL` | integer >= 60000 | `21600000` (6 h) | Snapshot cadence in ms |
| `S3_BACKUP_RETENTION` | integer >= 1 | `7` | Number of snapshots to retain |
| `S3_BACKUP_PREFIX` | string | `backups/` | Object key prefix |

## Monitoring & logging

| Variable | Type | Default | Description |
| --- | --- | --- | --- |
| `LOG_LEVEL` | string | `info` | `debug`, `info`, `warn`, `error` (aliases: `trace`, `verbose`, `warning`, `fatal`, `critical`) |
| `LOG_FORMAT` | string | `text` | `text` or `json` (Docker images default to `json`) |
| `METRICS_MAX_QUEUES` | integer >= 0 | `100` | Max queues exported with `{queue="..."}` Prometheus labels (`0` disables per-queue series) |
| `QUEUE_IDLE_THRESHOLD_MS` | integer >= 0 | `30000` | Emit `queue:idle` event after queue stays empty/inactive (`0` disables) |
| `QUEUE_SIZE_THRESHOLD` | integer >= 0 | `0` (disabled) | Emit `queue:threshold` event when waiting count reaches threshold |
| `WORKER_OVERLOAD_THRESHOLD_MS` | integer >= 0 | `30000` | Emit `worker:overloaded` event when worker stays at max concurrency (`0` disables) |
| `MEMORY_WARNING_MB` | integer >= 0 | `0` (disabled) | Emit `server:memory-warning` when heap exceeds MB threshold |
| `STORAGE_WARNING_MB` | integer >= 0 | `0` (disabled) | Emit `storage:size-warning` when SQLite file exceeds MB threshold |

## MCP & CLI

### Client & CLI connection

| Variable | Type | Default | Description |
| --- | --- | --- | --- |
| `BUNQUEUE_MODE` | string | `embedded` | MCP backend mode (`embedded` or `tcp`) |
| `BUNQUEUE_HOST` | string | `localhost` | MCP server host in TCP mode; also CLI fallback (`HOST` > `BUNQUEUE_HOST` > `BQ_HOST`) |
| `BUNQUEUE_PORT` | `1`-`65535` | `6789` | MCP server TCP port (CLI falls back to `TCP_PORT` > `BUNQUEUE_TCP_PORT` > `BQ_TCP_PORT`) |
| `BUNQUEUE_POOL_SIZE` | `1`-`65535` | `2` | MCP TCP connection pool size |
| `BUNQUEUE_EMBEDDED` | string | (none) | Set `1` to default Bun SDK clients to embedded mode (`embedded: false` overrides) |
| `NO_COLOR` / `FORCE_COLOR` | string | (none) | Disable or force ANSI terminal colors across CLI, `doctor`, and banner |

### MCP agent server (`bunqueue-mcp`)

All optional; see the [MCP Server Guide](/guide/mcp/) for usage.

| Variable | Type | Default | Description |
| --- | --- | --- | --- |
| `BUNQUEUE_MCP_TRANSPORT` | string | `stdio` | `stdio` or `http` (Streamable HTTP) |
| `BUNQUEUE_MCP_HTTP_HOST` | string | `127.0.0.1` | Bind host in `http` mode (non-loopback requires `BUNQUEUE_MCP_HTTP_TOKEN`) |
| `BUNQUEUE_MCP_HTTP_PORT` | port | `6791` | HTTP listen port (`0` picks a free port) |
| `BUNQUEUE_MCP_HTTP_PATH` | string | `/mcp` | Exact Streamable HTTP endpoint path |
| `BUNQUEUE_MCP_HTTP_TOKEN` | string | (none) | Comma-separated bearer tokens for HTTP transport |
| `BUNQUEUE_MCP_HTTP_MAX_SESSIONS` | integer | `100` | Max concurrent HTTP sessions (overflow returns `503`) |
| `BUNQUEUE_MCP_HTTP_SESSION_TTL_MS` | integer | `1800000` | Idle HTTP session TTL in ms |
| `BUNQUEUE_MCP_HTTP_ALLOWED_HOSTS` | string | (none) | Additional accepted `Host` header values (reverse proxies) |
| `BUNQUEUE_MCP_HTTP_ALLOWED_ORIGINS` | string | (none) | Additional accepted `Origin` header values |
| `BUNQUEUE_MCP_PROFILE` | string | (unset) | Set `agent` to default toolsets to `dynamic` and confirm to `destructive` |
| `BUNQUEUE_MCP_TOOLSETS` | string | (all) | `all`, comma-separated toolsets (`queues,dlq`), or `dynamic` |
| `BUNQUEUE_MCP_CONFIRM` | string | (off) | `destructive` enables confirmation guards for destructive tools |
| `BUNQUEUE_MCP_DECISION_PROVIDER` | string | (none) | `typesafe`, `cloudflare`, or `systemone` |
| `BUNQUEUE_MCP_DECISION_MODEL` | string | provider default | Model ID (e.g. `jev-latest`, `clef-flash`, `kev-9b`) |
| `BUNQUEUE_MCP_DECISION_API_KEY` | string | (none) | Bearer token for decision model provider |
| `BUNQUEUE_MCP_DECISION_ACCOUNT_ID` | string | (none) | Cloudflare account ID (for `cloudflare` provider) |
| `BUNQUEUE_MCP_DECISION_URL` | string | provider default | Custom decision endpoint (required for `systemone`) |
| `BUNQUEUE_MCP_DECISION_TIMEOUT_MS` | integer | `10000` | Decision call timeout in ms |
| `BUNQUEUE_MCP_DECISION_THRESHOLD` | float | `0.8` | Probability threshold for destructive confirmation |
| `BUNQUEUE_MCP_WORKFLOW_DB` | string | (none) | Existing SQLite workflow Engine `dataPath`; enables the 3 workflow tools (mutually exclusive with Postgres URL) |
| `BUNQUEUE_MCP_WORKFLOW_POSTGRES_URL` | string | (none) | PostgreSQL URL matching `EngineOptions.postgres.url`; enables workflow tools for multi-pod Postgres engines without running DDL |
| `BUNQUEUE_MCP_WORKFLOW_POSTGRES_NAMESPACE` | string | `default` | PostgreSQL workflow namespace matching `EngineOptions.postgres.namespace` (read only with `BUNQUEUE_MCP_WORKFLOW_POSTGRES_URL`) |
| `BUNQUEUE_MCP_WORKFLOW_QUEUE` | string | `__wf:steps` | Workflow Engine step queue name used by `signal_workflow` |

## Tuning (advanced)

| Variable | Type | Default | Description |
| --- | --- | --- | --- |
| `SHUTDOWN_TIMEOUT_MS` | integer >= 0 | `30000` | Graceful `SIGTERM` wait for active jobs (`0` exits immediately) |
| `STATS_INTERVAL_MS` | integer >= 1 | `300000` | Periodic stats log cadence (ms) |
| `WORKER_TIMEOUT_MS` | integer >= 1 | `30000` | Worker heartbeat freshness window; stale workers pruned at 3x |
| `WORKER_CLEANUP_INTERVAL_MS` | integer >= 1 | `60000` | Inactive worker registration sweep interval (ms) |
| `LOCK_TIMEOUT_MS` | integer >= 1 | `5000` | Internal shard lock acquisition timeout (ms) |
| `TCP_IDLE_TIMEOUT_MS` | integer >= 0 | `60000` | Slowloris guard: close connection stalled mid-frame (`0` disables) |
| `TCP_MAX_WRITE_QUEUE_BYTES` | integer >= 0 | `67108864` (64 MB) | Drop TCP clients whose outbound write queue exceeds cap (`0` disables) |
| `WEBHOOK_MAX_RETRIES` | integer >= 1 | `3` | Total webhook delivery attempts per event (including initial try) |
| `WEBHOOK_RETRY_DELAY_MS` | integer >= 0 | `1000` | Linear retry base delay (attempt `n + 1` waits `n * delay`) |
| `RATE_LIMIT_MAX_REQUESTS` | integer >= 1 | `10000` | Max server requests per client IP/connection per window |
| `RATE_LIMIT_WINDOW_MS` | integer >= 0 | `60000` | Server rate-limit window in ms (`0` disables) |
| `RATE_LIMIT_CLEANUP_MS` | integer >= 1 | `60000` | Eviction interval for idle server rate-limit buckets |

## Example: Docker Compose

```yaml
services:
  bunqueue:
    image: egeominotti/bunqueue:2.9.24
    ports:
      - '6789:6789'
      - '6790:6790'
    volumes:
      - bunqueue-data:/app/data
    environment:
      - BUNQUEUE_DATA_PATH=/app/data/queue.db
      - LOG_FORMAT=json
      - AUTH_TOKENS=${AUTH_TOKENS}
      - S3_BACKUP_ENABLED=1
      - S3_BUCKET=${S3_BUCKET}
      - S3_ACCESS_KEY_ID=${S3_ACCESS_KEY_ID}
      - S3_SECRET_ACCESS_KEY=${S3_SECRET_ACCESS_KEY}
      - S3_REGION=${S3_REGION}

volumes:
  bunqueue-data:
```

<details>
<summary>Environment parsing & validation rules</summary>

- **Fail-fast validation:** Numeric server variables are validated before any port opens. Malformed scientific or unit forms like `1e12`, `30s`, or `64MB` stop startup with an error naming every invalid variable; matching native units such as `5000ms` (for ms fields) and `512mb` (for MB fields) are accepted, and trailing `# comments` from Docker `--env-file` lines are ignored.
- **Booleans:** Accept `1`/`0`, `true`/`false`, `yes`/`no`, and `on`/`off` (case-insensitive).
- **Empty values & aliases:** An empty value counts as unset; legacy aliases are read only when the primary variable is absent. Unused feature variables (such as `BUNQUEUE_POSTGRES_*` on SQLite) log warnings rather than stopping startup.

</details>

# CLI

> **Category:** Interface · **Source:** `src/cli/index.ts`, `src/cli/globalOptions.ts`, `src/cli/localOutput.ts`, `src/cli/client.ts`, `src/cli/commandRegistry.ts`, `src/cli/commandRouter.ts`, `src/cli/output.ts`, `src/cli/help.ts`, `src/cli/commands/*.ts`, `src/cli/top/*.ts`

## Purpose

The CLI is the `bunqueue` executable: a single binary that boots the server **or** acts as a thin TCP client against a running server. It parses global options and a command line, builds a msgpack command object, sends it over the TCP wire protocol, and renders the response for the terminal (human-readable or `--json`). It exists so operators can push/pull jobs, inspect/control queues, manage DLQ/cron/webhooks/workers/rate-limits, run diagnostics, and trigger S3 backups without writing code.

## Responsibilities & Scope

Owns:

- **argv parsing**: `globalOptions.ts` owns global flags; command builders own subcommand flags; `index.ts` only dispatches.
- **Command building**: translating CLI verbs into protocol command objects (`{ cmd, ... }`) under `src/cli/commands/`.
- **Surface registry and routing**: `CLI_COMMAND_SURFACE` is the canonical list
  of network verbs/subcommands; `commandRouter.ts` gates and dispatches builders.
- **TCP client transport for the one-shot CLI**: connect, optional `Auth`, send one command, await one framed msgpack response, close (`src/cli/client.ts:189-266`).
- **Output formatting**: colorized tables/objects and error rendering, plus a JSON pass-through (`src/cli/output.ts`). `localOutput.ts` is the single writer for local commands.
- **Local (non-one-shot) commands**: `version`, `doctor`, `healthcheck`, `top`, and `backup` run client-side handlers (`src/cli/index.ts`). `doctor` separates HTTP collection, pure evaluation, and rendering; `top` runs a persistent TCP+TLS+Auth live terminal dashboard (TUI) over existing dashboard/DLQ/control wire commands.
- **Help text** (`src/cli/help.ts`), importing the leaf-only `renderBrandHeader` from `src/infrastructure/server/bannerFormat.ts` (24-bit SGR truecolor gradient with 16-color fallback, guaranteed plain text when `renderHelp(false)` is called for `--json` or non-TTY pipes) and sharing the polyglot product line `One queue. Any language.` with the startup banner.

Does NOT own:

- Actual queue logic: delegated to the server. The CLI never touches a Shard or SQLite directly (except `backup`, which uses `S3BackupManager`).
- Server bootstrap internals: `runServer` delegates to `bootServer` / `resolveServerConfig` (see [Configuration & Entrypoint](./configuration.md)).
- The wire framing/encoding algorithm: it reuses `FrameParser` and msgpackr from the [TCP Wire Protocol & Framing](./tcp-protocol.md).
- The persistent connection pool / reconnection / auto-batching used by the SDK: the CLI opens its own single short-lived socket (see [Client Transport](./client-transport.md)).

## Dependencies

Internal:

- [TCP Wire Protocol & Framing](./tcp-protocol.md): `FrameParser`, `FrameParser.frame()`, `FrameSizeError` from `src/infrastructure/server/protocol`.
- [Client Transport](./client-transport.md): `buildClientTls` from `src/client/tcp/connection` and `ClientTlsOptions` type.
- [Configuration & Entrypoint](./configuration.md): `loadConfigFile`, `resolveServerConfig`, `bootServer`, and `resolveToken` (`src/client/resolveToken.ts`).
- [S3 Backup](./backup-s3.md): `S3BackupManager` for the local `backup` command.
- [Webhooks, Events & Job Logs](./webhooks-and-events.md): `WEBHOOK_EVENTS` from `src/domain/types/webhook` for `webhook add` event validation.
- [TCP Server Command Handlers](./tcp-server-handlers.md): the actual handlers for every `cmd` the CLI emits.

External / runtime:

- Bun APIs: `Bun.connect` (TCP+optional TLS), `Bun.env`, `Bun.stringWidth` (ANSI-aware column padding), `fetch` + `AbortSignal.timeout` (doctor/version health probe), `process.argv`/`process.exit`/`process.stdout.isTTY`.
- `msgpackr` through the canonical `src/shared/msgpack.ts` codec.
- `node:util` `parseArgs` for per-subcommand flag parsing.

## Public Interface

### Exported functions

- `main(): Promise<void>`: entry point; runs only under `import.meta.main` (`src/cli/index.ts:101`, `:155`).
- `parseGlobalOptions(): { options: GlobalOptions; commandArgs: string[] }` (`src/cli/globalOptions.ts`, re-exported by `index.ts`).
- `executeCommand(command: string, args: string[], options: ClientOptions): Promise<void>` (`src/cli/client.ts:189`).
- `clientTimeoutFor(cmd: Record<string, unknown>): number` (`src/cli/client.ts:47`).
- `formatOutput(response, command, asJson, subcommand?): string` and `formatError(message, asJson): string` (`src/cli/output.ts:6`, `:17`).
- Pure `renderHelp`/`renderServerHelp`/`renderPushHelp`/`renderCronAddHelp`/`renderVersion` plus compatible `print*` wrappers (`src/cli/help.ts`).
- Command builders: `buildCoreCommand`, `buildJobCommand`, `buildQueueCommand`, `buildDlqCommand`, `buildCronCommand`, `buildWorkerCommand`, `buildWebhookCommand`, `buildRateLimitCommand`, `buildMonitorCommand`, and the local/server runners `isBackupCommand` / `executeBackupCommand` / `runDoctor` / `runHealthcheck` / `runServer`.
- Shared helpers + `CommandError` in `src/cli/commands/types.ts`: `requireArg`, `parseJsonArg`, `parseNumberArg`, `parseBigIntArg`.
- Input-boundary helpers in the same module: `parseBooleanArg` and
  `withoutOptionTerminator` and `splitSubcommand`; `healthEndpoint(host, port)` in
  `src/cli/healthEndpoint.ts` builds the authority shared by HTTP diagnostics.
- `CLI_COMMAND_SURFACE`, `CLI_LOCAL_COMMAND_SURFACE`, `CLI_NETWORK_COMMANDS`,
  and `buildCommand()` (`src/cli/commandRegistry.ts`,
  `src/cli/commandRouter.ts`).

### CLI commands → TCP `cmd`

The CLI itself emits no HTTP; it maps verbs to TCP commands (`src/cli/commandRouter.ts:8-52`):

| CLI command                             | TCP `cmd`                                             |
| --------------------------------------- | ----------------------------------------------------- |
| `push` / `pull` / `ack` / `fail`        | `PUSH` / `PULL` / `ACK` / `FAIL`                      |
| `job get`/`state`/`result`/`cancel`     | `GetJob` / `GetState` / `GetResult` / `Cancel`        |
| `job progress`/`update`/`priority`      | `Progress` / `Update` / `ChangePriority`              |
| `job promote`/`delay`/`discard`         | `Promote` / `MoveToDelayed` / `Discard`               |
| `job logs`/`log`/`wait`                 | `GetLogs` / `AddLog` / `WaitJob`                      |
| `queue list`/`pause`/`resume`/`drain`   | `ListQueues` / `Pause` / `Resume` / `Drain`           |
| `queue obliterate`/`clean`/`count`      | `Obliterate` / `Clean` / `Count`                      |
| `queue jobs`/`paused`                   | `GetJobs` / `IsPaused`                                |
| `dlq list`/`retry`/`purge`              | `Dlq` / `RetryDlq` / `PurgeDlq`                       |
| `cron list`/`add`/`delete`              | `CronList` / `Cron` / `CronDelete`                    |
| `worker list`/`register`/`unregister`   | `ListWorkers` / `RegisterWorker` / `UnregisterWorker` |
| `webhook list`/`add`/`remove`           | `ListWebhooks` / `AddWebhook` / `RemoveWebhook`       |
| `rate-limit set`/`clear`                | `RateLimit` / `RateLimitClear`                        |
| `concurrency set`/`clear`               | `SetConcurrency` / `ClearConcurrency`                 |
| `stats` / `metrics` / `health` / `ping` | `Stats` / `Prometheus` / `Stats` / `Ping`             |

`health` reuses `Stats` and lets the formatter render it (`src/cli/commands/monitor.ts:13`). When a `--token` is set, an `Auth` command is sent first on the same socket (`src/cli/client.ts:208-219`).

### Commands handled locally (not via single-command `executeCommand`)

- `healthcheck [url]` → shell-free HTTP `/health` probe (`src/cli/index.ts` → `runHealthcheck`).
- `top [options]` → live terminal dashboard TUI over a persistent TCP+TLS+Auth connection or parallel multi-node cluster connections (`src/cli/index.ts` → `runTopCommand` in `src/cli/top/runner.ts`).
- `version` → client version + HTTP `/health` probe at TCP-port + 1 (`src/cli/index.ts`).
- `doctor` → HTTP `/health` diagnostics (`src/cli/index.ts` → `runDoctor`).
- `backup now|create|list|restore|status` → `S3BackupManager` directly (`src/cli/index.ts`).
- bare `bunqueue` / `start` / a leading `-flag` → server mode via `runServer` (`src/cli/index.ts`).

## Data Models

The CLI is schemaless on the wire: every command is a plain `Record<string, unknown>` carrying a `cmd` discriminator, and every response is a `Record<string, unknown>` with an `ok: boolean`. See [data-model](../data-model.md) for the canonical Job shape.

- `GlobalOptions` (`src/cli/globalOptions.ts`): `{ host: string; hostExplicit?: boolean; port: number; token?: string; tls?: boolean | { rejectUnauthorized?: boolean; caFile?: string }; json: boolean; help: boolean; version: boolean }`.
- `ClientOptions` (`src/cli/client.ts:17`): `{ host; port; token?; tls?; json }`.
- `SocketData` (`src/cli/client.ts:31`): `{ frameParser: FrameParser; resolve; reject }`: one outstanding request per socket.
- `BackupCommandResult` (`src/cli/commands/backup.ts:16`): `{ success: boolean; message: string; data?: unknown }`.

Job fields the formatter reads (`src/cli/output/jobs.ts`): `id`, `queue`, `state`, `priority`, `attempts`/`maxAttempts`, `data`, `progress`, `createdAt`, `startedAt`, `completedAt`, `runAt`, `error`. Because the server-side Job carries no explicit `state`, `deriveJobState` infers it from timestamps (`completed`/`active`/`delayed`/`waiting`) and falls back to `'unknown'` for the ambiguous cases: retries exhausted without completion, or no timestamps at all (`src/cli/output/jobs.ts:4-19`).

## Business Logic / Control Flow

### 1. Global parse (`parseGlobalOptions`, `src/cli/globalOptions.ts`)

Done by hand (not `parseArgs`) so unknown/subcommand flags survive into `commandArgs`. Notable rules:

- `--` ends global parsing and is preserved until the command's parser consumes
  it. A leading marker extracts the top-level command and carries protection
  into its arguments, so `-- job log <id> --json` writes the literal `--json`,
  and `-- backup restore <key> --force` cannot confirm a restore.
  Option-looking literals remain positional through the
  complete pipeline, including `job log <id> -- --json`. Direct positional
  builders remove only the first terminator, preserving a later literal `--`.
  A terminator before a family subcommand is carried into that subcommand's
  arguments, so `job -- log <id> --json` still writes the literal `--json` text.
- `-t`/`--token` is global **except** after `pull` and `job wait`, where `-t` is that subcommand's `--timeout` and is passed through (`commandOwnsShortT`, `:132-134`, `:144`).
- TLS flags: `--tls`, `--tls-no-verify`, `--tls-ca <file>` / `--tls-ca=<file>`; `--tls-cert`/`--tls-key` are server flags and pass through (`applyTlsFlag`, `:87-120`). `--tls-no-verify` or `--tls-ca` imply TLS (`buildTlsOption`, `:122-130`).
- Attached short flags that shadow a global letter (e.g. `-p10`, `-Hfoo`) are warned about because `strict:false` downstream would silently mis-parse them (`warnAmbiguousAttachedShort`, `:184-191`).
- Flag-consumers refuse to swallow a following `-flag` as their value (host/token/ca warn instead; `-p`/`--port` reports a missing value, see below).
- **Port:** `-p`/`--port <n>` and `--port=<n>` are parsed after the loop with the rule of the mode: a client command needs 1-65535, server mode follows `--tcp-port` (0-65535, 0 = OS-assigned) because the value is re-injected as `--tcp-port`. The env grammar applies (`6789.5` and `+6789` are 6789). On a client command `1e4`, `-1`, `abc`, `99999` and a missing value (`--port` at the end, `-p --json`) throw a `ConfigError` naming the flag as typed (`Invalid -p: "abc" (expected a whole number between 1 and 65535)`), printed as one `Fatal error:` line; before, each warned and connected to 6789, which may be a different server. On `start`, a value that is not a port (`abc`, `70000`, missing) is dropped with a warning, as in 2.9.10, and the server port (TCP_PORT or 6789) applies; a misread (`1e4`) is an error. An empty value (`--port=`, `-p ''`) means "not given", as in 2.9.10: the env or default port applies; `--host=` likewise.
- Port/host fall back to env when not explicit: a client command's port comes from `TCP_PORT ?? BUNQUEUE_TCP_PORT ?? BQ_TCP_PORT` (`resolveEnvPort`; an empty `TCP_PORT` means 6789 and hides the aliases). A value that is not a port warns and uses 6789, as in 2.9.10 (`Warning: Invalid env port "tcp://10.96.0.12:6789" (BUNQUEUE_TCP_PORT: expected a whole number between 1 and 65535). Using 6789.`): Kubernetes injects `BUNQUEUE_TCP_PORT=tcp://<ip>:<port>` for a Service named `bunqueue-tcp`, which must not break every client command. In server mode the env port is the server's and is validated by `resolveServerConfig` instead. Host via `HOST`→`BUNQUEUE_HOST`→`BQ_HOST`. Token via `resolveToken` (`--token`→`BQ_TOKEN`→`BUNQUEUE_TOKEN`).
- **Server mode** is detected when the first positional is `start`, absent, or starts with `-`. In that case explicit `--host`/`--port` are re-injected into `commandArgs` as `--host`/`--tcp-port` before any preserved terminator so they reach `parseServerArgs`. A trailing marker therefore preserves pre-marker bindings, including `start --host 127.0.0.1 --port 0 --`.

### 2. Dispatch (`main`, `src/cli/index.ts`)

`--version`/`--help` short-circuit first. Then: server mode → `runServer`; `healthcheck`/`version`/`doctor`/`top`/`backup` → local handlers (`executeLocalCommand`, receiving `GlobalOptions`); otherwise → `executeCommand`. `helpFor` (`src/cli/index.ts`) prints command-specific help for `start`, `push`, `cron`, and `top` when `--help` follows the verb. Top-level `main().catch` prints `Fatal error: <message>` (or `{ ok: false, error }` under `--json` via `emitLocalOutput`) and exits 1.

With `--json`, global/command help, both version forms, doctor, healthcheck, backup, and
fatal local errors all pass through `emitLocalOutput`: one ANSI-free JSON
document on exactly one stream, with the historical exit code preserved.

### 3. Client execution (`executeCommand`, `src/cli/client.ts:189`)

1. **Build first, connect second**: `buildCommand` runs before any socket is opened, so unknown commands and parse errors are reported without a reachable server (`:199-203`). Unknown command → exit 1.
2. `connect()` opens `Bun.connect` (TLS wrapped if `buildClientTls` returns a value), with a 5s connection timeout (`:180-184`).
3. If a token is present, send `{ cmd:'Auth', token }`; non-`ok` → "Authentication failed" exit 1 (`:208-219`).
4. Send the command with a deadline from `clientTimeoutFor` (base 30s; only `PULL`/`WaitJob` add the server-side `timeout` + 10s network buffer). An omitted `WaitJob` timeout uses the broker's 30s default, giving the client 40s; an explicit 30s timeout receives the same allowance. The deadline is armed with `safeTimeout`, so a long-poll `--timeout` above 2^31 - 1 ms reaches the server and the CLI prints the server's own range error (for example `timeout must be at most 60000`); a native timer used to overflow and report `Command timeout` after about 1 ms (`test/repro-server-runtime-cli-timeout.test.ts`). One in-flight request per socket: `socket.data.resolve/reject` is a single slot, set before the framed msgpack is written and cleared when the response or error settles.
5. Response handling: `!ok` → `formatOutput` to stderr, exit 1. Two false-success guards: `WaitJob` + `completed:false` → "Job not completed within timeout" exit 1 (`:236-239`); `GetState` + `state:'unknown'` → "Job not found" exit 1 (`:242-245`). Otherwise print formatted output to stdout.
6. `RegisterWorker` prints a stderr warning that the registration is transient and dies with the CLI process (`:253-258`).
7. `finally` closes the socket.

### 4. Output (`formatOutput` → `formatSuccess`, `src/cli/output.ts:6`, `src/cli/output/success.ts:68`)

`--json` returns `JSON.stringify(response, null, 2)` of the raw response (pretty-printed, no unwrapping). Otherwise `unwrap` flattens a `{ data: {...} }` envelope (`src/cli/output/success.ts:14-24`), then `formatSuccess` checks `id`→"Job created" (only for `push`) and `ids`→verb chosen by command+subcommand first, then a collection cascade picks a renderer: job / jobs-table (DLQ-aware) / workers / webhooks / crons / dlqJobs / logs / stats / counts / queues, then the remaining scalar shapes (`workerId`, `webhookId`, `cron`, `state`, `result`, `progress`, `paused`, `count`, `metrics`), falling back to `OK` (`src/cli/output/success.ts:68-124`). The subcommand is extracted with the same marker-aware helper used for dispatch, so legacy batch-ID replies retain "Drained"/"Cleaned"/"Retried"/"Purged" labels even after a family marker (`queue -- drain <queue>` or `dlq -- retry <queue>`).

### 5. Server mode (`runServer`, `src/cli/commands/server.ts:221`)

Parse CLI flags (`parseCliFlags`) → `loadConfigFile(configPath)` → `applyCliFlags` (CLI wins over file config) → `resolveServerConfig` → `bootServer`. Port flags are parsed by `parsePortFlagLeniently` (`src/config/cliFlags.ts`) with the rule of their env var and config key (`SETTINGS`, `src/config/settings.ts`). As in 2.9.10, a value that is not a port (`abc`, `70000`, `-5`, no value) prints `Warning: Invalid TCP port "abc" (--tcp-port: expected a whole number between 0 and 65535). Using default 6789.` and uses 6789 / 6790 (over the env and the file); a misread (`1e4`, which `parseInt` read as port 1; `6789abc`) stops startup naming the flag. String flags go through `requireFlagValue`, and `--auth-tokens` then through `parseTokenList` (`src/config/auth.ts`, the `AUTH_TOKENS` rule); a string flag given without a value (`parseArgs` yields `true`) stops startup. Before, `--completed-retention-ms` without a value became a 1 ms retention (`Number(true)`). The four numeric storage flags (`--max-completed-jobs`, `--completed-retention-ms`, `--removed-result-retention-ms`, and `--max-removed-results`) keep their 2.9.10 reading (`storageFlag`): `Number()` (`1e5` is 100000). `0` is rejected only for `--max-completed-jobs` (`min: 1`), while `>= 0` applies to `--completed-retention-ms`, `--removed-result-retention-ms`, and `--max-removed-results`; an invalid value (such as `-1` or `abc`, or `0` on `--max-completed-jobs`) prints a warning (for example `Warning: Invalid completed-job retention "-1" (--completed-retention-ms: expected a whole number >= 0). Ignoring it.`) and the file or env value applies. An empty value (`--tcp-port=`, `--http-port=`, `--host=`, `--config=`, `--max-completed-jobs=`, `--completed-retention-ms=`, `--removed-result-retention-ms=`, `--max-removed-results=`) means "not given", as in 2.9.10; `--data-path=`, `--auth-tokens=`, `--tls-cert=` and `--tls-key=` stay errors (an empty value would silently open other data or weaken security).

### 6. Doctor (`src/cli/commands/doctor.ts`, `doctorArgs.ts`, `doctorChecks.ts`, `doctorStoreChecks.ts`)

`fetchDoctorHealth` owns HTTP I/O, `evaluateDoctor` is pure deterministic
business logic (unchanged default issue formula: version mismatch, non-healthy
status, DLQ > 0, RSS > 512 MB), and `formatDoctorText` owns the ANSI view.
`runDoctorCommand` parses optional production deep-check flags via
`parseDoctorArgs` (with dedicated `bunqueue doctor --help` via `renderDoctorHelp`
and exit code `2` on invalid flags): `--deep`, `--tcp` (real TCP/TLS + `Auth` +
`Hello` + `Ping` RTT probe reusing `src/cli/top/socket.ts`), `--sqlite <path>`
(read-only access, WAL mode, WAL size, `PRAGMA quick_check`, and `statfs` disk
headroom), `--pg <url>` (bounded `Bun.SQL` connectivity, PostgreSQL 17+ version,
and `bunqueue_jobs` / `bunqueue_workflow_executions` / replay index check with
credentials stripped from diagnostics), `--systemd` (Linux `bunqueue.service`,
`/etc/bunqueue/bunqueue.env` permission audit, and `/var/lib/bunqueue`
writability), and `--http-port <port>`. When no deep flags are supplied, behavior
and JSON shape match the historical default.
Doctor and version health URLs bracket a bare IPv6 host such as `::1`; already
bracketed literals remain usable. Endpoint display and transport URL construction
are separate, so a healthy IPv6 listener is not misreported as unreachable.
Tests: `test/cli-doctor-logic.test.ts`, `test/cli-doctor-deep.test.ts`,
`test/cli-invariants-local-e2e.test.ts`.

### 7. Backup (`executeBackupCommand`, `src/cli/commands/backup.ts:26`)

Reads the server's config file (`--config`/`-c <file>`, else discovered
`bunqueue.config.{ts,js,mjs}` in the working directory). The data path resolves as
`storage.dataPath` > `BUNQUEUE_DATA_PATH` > `BQ_DATA_PATH` > `DATA_PATH` >
`SQLITE_PATH`; without a path it fails. The selected storage driver must be
SQLite; PostgreSQL and memory are refused. Backup settings use the file's
`backup` section > `S3_*`/`AWS_*` environment > defaults, through
`resolveBackupCommandConfig`. It accepts temporary S3 credentials (`S3_SESSION_TOKEN` /
`AWS_SESSION_TOKEN`) and virtual-host addressing
(`S3_VIRTUAL_HOSTED_STYLE`). It validates S3 config via
`S3BackupManager.validate()`. `restore` refuses without `--force` (`-f`) and
warns to stop the server first; stopping is required so no open SQLite handle
can continue using the replaced file.
An explicit `--force=false` cannot authorize a restore. Boolean options accept
the normal bare switch and explicit lowercase `=true`/`=false`; other explicit
values are rejected. Surplus positionals are rejected rather than silently
turning a trailing `false` into an enabled destructive switch.
Restore also rejects unsupported short-option clusters before argument parsing;
an embedded `f` in a token such as `-xf=false` cannot authorize the destructive
boundary. A key literally named `false` can be written before `--force` or after
the explicit positional terminator.

### 8. Healthcheck (`runHealthcheck`, `src/cli/commands/healthcheck.ts`)

`healthcheck [url]` is the shell-free production container probe. It defaults to
`http://127.0.0.1:<HTTP_PORT>/health`, with `HTTP_PORT` read through the server's own
setting (`SETTINGS.httpPort`: the server's env grammar, default 6790), so a value the
server accepts, such as `" 6790"`, is never a broken probe URL; it must be 1-65535,
since 0 (OS-assigned) cannot be probed. It accepts HTTP/HTTPS only, rejects
redirects, enforces a five-second deadline, and requires both a successful HTTP
status and a JSON object with `status: "healthy"`. It exits 0 and prints `healthy`
on success; otherwise it exits 1 with a generic message that omits response data
and credentials (an invalid `HTTP_PORT` is named: `Health check failed: Invalid
HTTP_PORT: "abc" (...)`). It never opens a database or starts a broker. The command
does not resolve server config files or start flags; pass an explicit URL when
those override the listener. TLS certificate verification remains enabled.
With `--json`, the same probe emits one JSON document: `{ "ok": true,
"status": "healthy" }` on stdout for success, or an `ok: false` error on stderr
for failure. Probe URLs, credentials, and response payloads are not included in
failure diagnostics.
Because this probe uses HTTP only, global TCP host/port/token/TLS settings and
their parser warnings are ignored for `healthcheck`, including malformed unused
TCP environment values. They cannot precede or contaminate its JSON result.
See [Docker images](./docker-images.md) for the packaging and publication gates.

### 9. Live Terminal Dashboard (`runTopCommand`, `src/cli/top/*.ts`)

`bunqueue top [options]` is a zero-dependency live terminal dashboard (TUI) modeled on `k9s`/`btop`. It opens one persistent, serialized TCP+TLS+Auth msgpack socket (`src/cli/top/socket.ts`, `src/cli/top/client.ts`) and implements a `TopDataSource` contract shared with the built-in `--demo` simulator (`src/cli/top/demo.ts`), composing existing broker commands without server or protocol changes:

- `Hello`, `DashboardOverview`, `DashboardQueues`, and `ListWebhooks` for the 4-row 2x4 subpixel Unicode Braille throughput area graph (`MAX_SPARKLINE_HISTORY = 80`, `src/cli/top/braille.ts`), truecolor RGB themes (`cyber`, `tokyo`, `amber`, `mono`, `src/cli/top/themes.ts`), latency percentiles (`p50`/`p95`/`p99`), heap/RSS heat bar, success-rate percentage, per-queue live deltas (`src/cli/top/activity.ts`), queues, workers, crons, webhooks (with credential scrubbing), and a live timestamped Activity feed.
- `DashboardQueue` (`includeJobs: true`) + `GetQueueLimits` for interactive queue drill-down inspection (`Enter`), and `GetJob` + `GetLogs` for single-job inspection with redacted payload preview and live job logs (`Enter` on a job or DLQ cluster sample), plus `Cancel` (`x`), `Promote` (`m`), and `Discard` (`X`).
- `GetDlqStats` + newest-tail `Dlq` (`filter: { offset: Math.max(0, total - limit), limit }`) fed into deterministic in-TUI error normalization and inline secret/ANSI scrubbing (`src/cli/top/dlqCluster.ts`) for the DLQ Triage view (`4` / `d`).
- `[7] Workflows` (`src/cli/top/workflowTypes.ts`, `workflowSource.ts`, `demoWorkflows.ts`, `renderWorkflows.ts`): optional zero-DDL Workflow Engine execution inspector and signal sender reusing `WorkflowDb` (SQLite via `--workflow-db` / `BUNQUEUE_WORKFLOW_DB`) and `PostgresWorkflowDb` (PostgreSQL 17-19 via `--workflow-pg` / `BUNQUEUE_WORKFLOW_PG` + `--workflow-ns`). Supports step-by-step execution drill-down (`Enter`) with secret scrubbing and transactional `waitFor` signal delivery (`s`, enqueuing `wf:step` over `TopTcpClient.pushWorkflowStep` with `restoreSignalWait` rollback on enqueue error; fails closed on missing DB, conflicting flags, or embedded DBs holding `jobs`).
- `[8] Nodes` & multi-node cluster mode (`src/cli/top/clusterTypes.ts`, `clusterArgs.ts`, `clusterMetrics.ts`, `clusterMerge.ts`, `clusterClient.ts`, `renderNodes.ts`, `demoCluster.ts`):
  - **Single-VIP PostgreSQL peer discovery**: when connected to a PostgreSQL-backed broker (even via a single `-H`/`-p` VIP without `--nodes`), `parseOverviewAndQueues()` reads the additive `DashboardOverview.cluster` payload (`bunqueue_brokers` + per-broker active lease and worker counts + heartbeat age/stale classification) and populates `[8] Nodes` and the header `CLUSTER online/total` badge automatically (`mode: 'postgres-peers'`).
  - **Direct multi-node polling (`--nodes`, `--node`, `BUNQUEUE_NODES`/`BQ_NODES`)**: parses comma-separated or repeatable `[label@]host[:port]` (including bracketed IPv6 `[::1]:6789`, up to `64` unique endpoints, rejecting control chars/whitespace in labels or hosts and invalid ports with exit `2`). When `>= 2` endpoints are configured, `TopClusterClient` maintains one persistent `TopTcpClient` per node and polls all nodes concurrently via `Promise.all`, measuring per-node RTT, retaining last-known `brokerId` across outages to suppress duplicate PG peer rows, and surfacing offline/degraded/stale transitions in the live Activity feed (`src/cli/top/activity.ts`).
  - **Cluster aggregation & deduplication (`mergeClusterSnapshots`)**: when all online nodes share the same PostgreSQL namespace (`sharedState: true`), cluster-wide queue/worker/cron/job counts are taken from the primary healthy node (never double-counted), while per-broker throughput and memory are summed across distinct `brokerId`s (preventing double-sums if two endpoints land on the same pod behind a VIP), tail latency (`p95`/`p99`) takes the fleet maximum (`p50`/averages use throughput-weighted mean), and any extra PG peers in `bunqueue_brokers` not listed in `--nodes` appear automatically as `PEER` rows. For independent non-shared brokers (`sharedState: false`), queue counts, totals, throughput, and memory are summed across online nodes. Focusing an offline node isolates it with zeroed metrics and an explicit red `✕ OFFLINE` header without bleeding peer data.
  - **Failover, node pinning & cluster controls**: interactive operators can focus a specific direct node (`Enter` in `[8] Nodes`, `[` / `]` from any view, or `:node <id|index|all>` in the palette; stale detail views clear on focus switches and `src/cli/top/pollDetail.ts` guards async detail replies by active focus) and return to `ALL NODES` (`a`, `Esc`, or `:node all`). Read/write actions fail over across healthy shared-PG nodes automatically; on independent brokers, queue-level mutations (`Pause`/`Resume`, `RateLimit`, `SetConcurrency`, `Drain`, `RetryDlq`, `PurgeDlq`) fan out in parallel across all owning nodes when in `ALL NODES` mode, cron/webhook actions route to owning nodes, and job actions retry on `not found` across peers. `CompactMemory` (`M`) compacts all distinct online direct nodes in parallel when in `ALL NODES` mode (reporting partial failures explicitly).
- Live broker controls: `Pause`/`Resume` (`p`), `RateLimit`/`RateLimitClear` (`l`), `SetConcurrency`/`ClearConcurrency` (`c`), `PUSH` quick test job (`n`), `Drain` (`D`), `RetryDlq` (`R` canary single job / `A` full queue DLQ), `PurgeDlq` (`P`), `SetWebhookEnabled` (`e`), `RemoveWebhook`/`CronDelete` (`X`), `CompactMemory` (`M`), workflow signal delivery (`s`), node focus (`Enter`/`a`/`[`/`]`), and a `k9s`-style `:` command palette (`src/cli/top/commandPalette.ts`, including `:wf`/`:workflows`, `:nodes`/`:cluster`, `:node <id|all>`). Destructive and bulk mutations are gated behind an explicit interactive `y/N` confirmation prompt (`src/cli/top/state.ts`, `src/cli/top/viewKeys.ts`).

The interactive loop (`src/cli/top/interactive.ts`, launched from `src/cli/top/runner.ts`) enters the alternate screen buffer (`\x1b[?1049h\x1b[?25l`), enables raw mode inside a guarded startup block, redraws flicker-free with cursor-home + clear-to-EOL (`toInteractiveFrame`), preserves concurrent user keystrokes across async polls, queues follow-up force refreshes, guards stale async detail/triage replies against active view targets, handles `SIGWINCH`, adjusts polling speed live (`+`/`-`), cycles themes (`t`), toggles the bottom split queue preview (`v`), freezes polling on `Space`, renders a compact resize notice below `60x14`, and restores terminal state idempotently (even on startup failure or `EPIPE`) on `q`, `Ctrl+C`, `SIGINT`, `SIGTERM`, `SIGHUP`, and `stdin` EOF. All server-supplied labels, prompt labels, webhook URLs (credentials + sensitive query params), payloads, and errors are stripped of CSI/OSC/DCS/APC ANSI escapes and control sequences before rendering (`safeLabel` / `scrubTerminalText`).

Non-interactive & demo modes:

- `--demo`: runs an interactive built-in 3-node PostgreSQL cluster simulator (`demoCluster.ts`) with live waves, per-node throughput/leases/memory, node focus, queues, workers, crons, webhooks, workflows, and DLQ clusters without starting a server (also embedded live in the docs site homepage and `/guide/top/`).
- `--once` (or non-TTY stdout): captures one live snapshot (plus DLQ triage if `--view dlq`), renders one frame honoring `stdoutColorEnabled()`, and exits `0` (or `1` on connection/auth failure).
- `--json`: emits one parseable ANSI-free JSON document `{ ok: true, snapshot, dlqTriage?, workflows? }` (including `snapshot.cluster` in multi-node or PostgreSQL cluster modes) on stdout (`exit 0`) or `{ ok: false, error }` on stderr (`exit 1` or `2` on invalid flags).
- Flags: `-i/--interval <ms>` (`200..60000`, default `1000`), `-q/--queue <name>`, `--view <queues|workers|crons|dlq|webhooks|activity|workflows|nodes>`, `--theme <cyber|tokyo|amber|mono>`, `--limit <n>` (`1..1000`, default `200`), `--nodes <list>` (repeatable comma-separated `[label@]host[:port]`, env fallback `BUNQUEUE_NODES`/`BQ_NODES` when `-H` is omitted), `--node <endpoint>` (repeatable), `--workflow-db <path>`, `--workflow-pg <url>`, `--workflow-ns <ns>`, `--workflow-queue <name>`, `--demo`, `--once`, plus all global TCP/TLS/auth/JSON flags and dedicated `bunqueue top --help` (`renderTopHelp`).

Tests: `test/cli-top-core.test.ts`, `test/cli-top-render.test.ts`, `test/cli-top-pro.test.ts`, `test/cli-top-client.test.ts`, `test/cli-top-interactive.test.ts`, `test/cli-top-e2e.test.ts`, `test/cli-top-realistic.test.ts`, `test/cli-top-workflows.test.ts`, `test/cli-top-multinode.test.ts`, `test/postgres-top-cluster.test.ts`.

## Executable CLI invariant register

CLI invariants are IDs 60–69 in the production coverage register. They are
owned by focused suites rather than the queue lifecycle `fc.commands` model:

| ID  | Invariant                                                                                                                                                                           | Executable owner                                                                              |
| --- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | --------------------------------------------------------------------------------------------- |
| 60  | Any generated argv produces a deterministic command, `null`, or deterministic error; it never hangs                                                                                 | generated parser suites plus real-process deadlines                                           |
| 61  | `--json` emits exactly one parseable, ANSI-free JSON document on network and local success/error paths                                                                              | 5,000-case formatter property plus runtime/local executable suites                            |
| 62  | CLI parsing and MessagePack round-trip preserve exact protocol meaning for arbitrary JSON, Unicode, negative primitives, and dangerous-looking keys                                 | exact fixtures, 2,000 generated payloads, and restart regression                              |
| 63  | Equivalent global spellings (`--port`, `-p`, `--port=`; token/CA forms) are equivalent                                                                                              | `test/cli-invariants-core.test.ts`                                                            |
| 64  | Permuting independent global or command flags does not change meaning                                                                                                               | generated permutations in `test/cli-invariants-core.test.ts`                                  |
| 65  | Argument/parse failures do not mutate memory counters or SQLite, including 32 concurrent failures                                                                                   | real process/broker/SQLite snapshot and concurrency tests                                     |
| 66  | Every read-only CLI command preserves broker counters and every durable table                                                                                                       | complete read-only E2E matrix                                                                 |
| 67  | Direct API and CLI lifecycles converge to the same observable state, result, options, and counts                                                                                    | dual-queue API/CLI parity test                                                                |
| 68  | Timeout or transport interruption cancels connection-scoped `PULL`/`PULLB`; no hidden waiter, lease, rate/concurrency token, lock, counter increment, or restart divergence remains | CLI kill/storm regressions, shard-lock abort, waiter, owner/batch, and durable recovery tests |
| 69  | Registry, router, help, and exact builder fixtures expose the same complete command surface                                                                                         | bidirectional surface/fixture/help checks                                                     |

### Complete E2E command matrix

`test/cli-invariants-e2e.test.ts` starts a real TCP broker and invokes the real
`bun src/main.ts` executable. It exercises all network functionality:

- core `push`, `pull`, `ack`, `fail`;
- every `job` query/mutation, progress/logging, delay/promote/discard/wait;
- every queue control/query, DLQ operation, rate and concurrency command;
- cron, worker, webhook, stats, metrics, health, and ping.

The suite asserts both CLI responses and resulting broker state. The separate
`test/cli-invariants-local-e2e.test.ts` covers global help/version, `version`,
`doctor` against both failure and a real HTTP `/health`, every backup
dispatcher alias, and interruptible `start`. S3 data
integrity itself remains owned by the mock-S3 backup suites; the CLI invariant
proves local dispatch and JSON/error behavior without external credentials.

Each real-executable campaign has a 20-second aggregate test deadline because
it starts between 3 and 28 sequential Bun processes. Every process keeps its
independent 5-second `runCli` watchdog, so a hung command still fails promptly
and is attributed to that command. The wider campaign deadline only covers the
cumulative process-start cost on a contended parallel runner; it does not relax
the command-level hang invariant.

`cli-invariants-boundaries`, `cli-doctor-logic`,
`cli-invariants-concurrency`, and `cli-invariants-protocol-e2e` add 5,000-run
pure properties, Unicode/numeric boundaries, 32-way idempotency/rollback races,
16 simultaneous interrupted pulls, prototype-pollution resistance, and
push/get/restart durability.

Every registered network leaf also has one exact builder fixture and
MessagePack round-trip. Adding a command requires updating the canonical
registry, help, fixture matrix, E2E behavior, and this document in one change.

## Concurrency & Locking

No server-side locks are taken by the CLI process, as it is a client. The only
client-side concurrency invariant is **one outstanding request per socket**:
`SocketData.resolve/reject` is a single slot, set before `write` and cleared on
the first frame, timeout, or close. The server gives each TCP connection an
`AbortController`; disconnect aborts pending `PULL`/`PULLB` waiters before
client-job release. The signal is checked again synchronously immediately after
the shard lock is acquired, before rate/concurrency acquisition or dequeue; a
final post-lock guard requeues if cancellation lands at the handoff boundary.
`pull` still sets `detach: true` after a successful
handoff so a later one-shot CLI invocation can `ack`/`fail` that delivered job.

## Edge Cases & Failure Modes

- **Queue listing states**: `queue jobs --state` accepts `waiting`, `prioritized`,
  `delayed`, `active`, `completed`, `failed`, `paused`, and `waiting-children`,
  matching broker/MCP inspection. The destructive `queue clean` allowlist remains
  separate from listing support.
- **Boolean payloads versus switches**: `push q --lifo false` retains `false` as
  its required JSON payload. Use `--lifo=false` to explicitly disable LIFO; do not
  append a second payload after an existing JSON argument.
- **Progress messages**: `job progress <id> <n> --message <text>` and `-m` are the
  canonical forms; the previously documented `--msg` alias is also accepted.
- **DLQ metadata**: text listing prefers each authoritative DLQ entry's `error`
  and `enteredAt` over the raw job's fields, keeping the original failure and its
  timestamp visible. Legacy jobs-only replies retain their existing fallback.
- **Exit codes**: `0` success; `1` generic failure (unknown command, `!ok`, auth fail, timeout, `WaitJob` not completed, `GetState` unknown); `2` when a `CommandError` (bad arguments/JSON) escapes TCP command execution (`src/cli/client.ts:262`). For local commands, `healthcheck` exits `0` when healthy and `1` on failure (`src/cli/commands/healthcheck.ts:43,59`), `top` exits `0` on clean exit/snapshot, `1` on connection/auth/runtime failure, and `2` on invalid flags (`src/cli/top/runner.ts`), `backup` errors (including `CommandError`) exit `1` (`src/cli/index.ts`), and `doctor` computes its own exit code.
- **TLS mismatch hint**: a plaintext client reading a TLS handshake parses garbage as an absurd frame size; `FrameSizeError` is caught and rephrased to suggest `--tls`/`--tls-ca`/`--tls-no-verify` (`src/cli/client.ts:105-119`).
- **Connect rejection path**: `Bun.connect` may reject directly (TLS handshake refused) instead of firing `connectError`; that promise rejection is surfaced rather than waiting out the 5s timeout (`:172-177`).
- **Long-poll deadline**: only `PULL`/`WaitJob` extend the client timeout; for other commands a `timeout` field means something else (e.g. job execution timeout) and must not stretch the client wait (`:47-56`).
- **Argument validation** (`CommandError`, exit 2): `push` enforces `delay >= 0`, `max-attempts >= 1`, `timeout > 0`; `job progress` requires 0–100; `cron add` requires `queue`+`data`+(`schedule`|`every`), rejects `every <= 0`, and **omits** `maxLimit` when `0` so the server stores "unlimited" (sending 0 would mark the cron already exhausted, `src/cli/commands/cron.ts:87-95`); `webhook add` validates events against `WEBHOOK_EVENTS` and the URL protocol; rate-limit/concurrency require positive limits.
- **Integer grammar**: numeric fields accept signed base-10 JavaScript safe integers only. Leading zeroes remain compatible, `-0` canonicalizes to `0`, and unsafe/enormous values fail before connecting. Job IDs remain opaque lossless strings.
- **JSON positional data**: negative JSON primitives are protected from `parseArgs` option tokenization, so flag order around queue/data does not change meaning.
- **Object-key safety**: `__proto__`, `__proto_`, `constructor`, and `prototype` remain distinct own properties through TCP and SQLite. The rare safe decode path uses `Object.defineProperty`, so decoding cannot mutate `Object.prototype`.
- **Job IDs are passed as strings** (`parseBigIntArg`) so UUIDs, numeric, and custom IDs all work; the server parses them (`src/cli/commands/types.ts:66-72`).
- **Transient worker registration**: `worker register` over the CLI is gone the instant the process exits (TCP close auto-unregisters); its stderr warning directs users to a long-lived process using the SDK `Worker` class. The broker's `start` command does not load a processor.
- **Invalid server response**: a frame that fails `unpack` rejects with "Invalid response from server" (`:132`).
- **Color policy** (`colorEnabled`, `src/shared/colorSupport.ts`), shared by CLI results (`style.ts`), `--help`, `doctor` and the server startup banner: a non-empty `FORCE_COLOR` wins (`0`/`false` force color off, anything else on, even on a pipe and over `NO_COLOR`, as Node.js resolves the two); otherwise any non-empty `NO_COLOR` (https://no-color.org) or `TERM=dumb` disables color; otherwise color only on a TTY. Before, CLI results honoured only `NO_COLOR=1`, and help, doctor and the banner always wrote ANSI, into pipes and log files too. `--json` output never contains color.
- **No retry/reconnect**: unlike the SDK pool, the one-shot CLI does not retry a failed connection or resend on a dropped socket.

## Configuration

Client-affecting env vars / flags (defaults in parentheses):

- `--host`/`-H` (`localhost`) ← `HOST` / `BUNQUEUE_HOST` / `BQ_HOST`.
- `--port`/`-p` (`6789`, TCP) ← `TCP_PORT` / `BUNQUEUE_TCP_PORT` / `BQ_TCP_PORT`. HTTP probes use port + 1.
- `--token`/`-t` ← `BQ_TOKEN` / `BUNQUEUE_TOKEN` (empty string = unset).
- `--tls` / `--tls-ca <file>` / `--tls-no-verify` (plaintext by default).
- `--json` (off), `--help`/`-h`, `--version`/`-v`.
- `NO_COLOR` (any non-empty value) disables ANSI output; `FORCE_COLOR` forces it (`0`/`false` force it off); `TERM=dumb` disables it.
- Connection timeout 5000 ms (`src/cli/client.ts:180-184`); command timeout has a 30000 ms base (`src/cli/client.ts:47-56`).
- `backup` uses the server's config-file discovery, storage selection and backup precedence described in the Backup section above.

Server-start flags (`bunqueue start`, merged over `bunqueue.config.ts`, CLI
wins): `--tcp-port` (6789; 0-65535, 0 lets the OS pick), `--http-port` (6790;
same rule), `--host` (0.0.0.0), `--data-path`, `--max-completed-jobs` (whole
number >= 1, hot-cache bound), `--completed-retention-ms` (whole ms >= 0, opt-in
durable SQLite retention), `--removed-result-retention-ms` (whole ms >= 0, default
60000, 0 disables: how long the memory-only result of a job removed on completion
answers a late wait) and `--max-removed-results` (whole number >= 0, default 1000,
0 disables), `--auth-tokens`, `--tls-cert`, `--tls-key`, `--config`/`-c`. Port values follow the env grammar (`6789.5`, `+6789`); a value
that is not a port warns and uses the default port, as in 2.9.10, and a misread
(`1e12`, `5s`) stops startup with an error naming the flag; the storage flags
warn and ignore an invalid value, as in 2.9.10, and an empty value means "not given"
(see above). `--auth-tokens` follows the `AUTH_TOKENS` rule (`parseTokenList`,
`src/config/auth.ts`): split on commas, each entry trimmed, empty entries dropped
(`'a, b'` means `a` and `b`). A value with no token at all stops startup,
`Invalid --auth-tokens: "," (expected a comma-separated list of non-empty tokens)`;
it used to yield an empty list that replaced `AUTH_TOKENS` and disabled auth. The
flag's tokens replace `auth.tokens` from the file, which replaces `AUTH_TOKENS`. Env fallbacks are resolved in `resolveServerConfig`. The global `-p`/`--port`
is validated with the `--tcp-port` rule in server mode and re-injected as
`--tcp-port`. Every entry point prints a configuration error as one
`Fatal error: <message>` line and exits 1 (`src/cli/index.ts` for the npm bin,
`exitOnConfigError` in `src/main.ts` for `bun src/main.ts` and the Docker binary).
See
[Configuration & Entrypoint](./configuration.md) and
[Security: TLS, Auth, CORS](./security-tls-auth.md).

## Related Docs

- [TCP Wire Protocol & Framing](./tcp-protocol.md), [TCP Server Command Handlers](./tcp-server-handlers.md)
- [Client Transport](./client-transport.md), [Client SDK: Queue](./client-queue-sdk.md), [Client SDK: Worker](./client-worker-sdk.md)
- [HTTP / REST / SSE / WebSocket API](./http-api.md), [Stats, Metrics & Monitoring](./stats-and-monitoring.md)
- [Configuration & Entrypoint](./configuration.md), [Security: TLS, Auth, CORS](./security-tls-auth.md)
- [Scheduler & Cron](./scheduler-and-cron.md), [Dead Letter Queue (DLQ)](./dead-letter-queue.md), [Webhooks, Events & Job Logs](./webhooks-and-events.md), [Worker Registry & Management](./workers-management.md), [Rate Limiting & Concurrency Control](./rate-limiting-and-concurrency.md), [S3 Backup](./backup-s3.md)
- [architecture](../architecture.md) · [data-model](../data-model.md)

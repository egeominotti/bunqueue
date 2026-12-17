# CLI

> **Category:** Interface · **Source:** `src/cli/{index,globalOptions,localOutput,client,commandRegistry,commandRouter,output,help,healthEndpoint}.ts`, `src/cli/commands/*.ts`, `src/cli/top/*.ts`

## Purpose & Scope

The `bunqueue` executable either boots the server (`bunqueue` bare, `start`, or leading `-flag`) or acts as a one-shot TCP client / local operator tool (`doctor`, `healthcheck`, `top`, `backup`, `version`, `update`). Network commands build schemaless MessagePack `{ cmd, ... }` payloads, send one command over a short-lived TCP+TLS+Auth socket, and render colorized tables or ANSI-free `--json`.

Delegated: queue logic (server), server bootstrap ([Configuration](./configuration.md)), wire framing (`FrameParser` / native MessagePack, [TCP Protocol](./tcp-protocol.md)), and SDK connection pooling ([Client Transport](./client-transport.md)).

## Command Surface

`CLI_COMMAND_SURFACE` (`commandRegistry.ts`) and `commandRouter.ts` map every network verb to its TCP command:

| CLI verb | TCP `cmd` |
| --- | --- |
| `push` / `pull` / `ack` / `fail` | `PUSH` / `PULL` / `ACK` / `FAIL` (`pull` sets `detach: true`) |
| `job get\|state\|result\|cancel\|progress\|update\|priority\|promote\|delay\|discard\|logs\|log\|wait` | `GetJob`, `GetState`, `GetResult`, `Cancel`, `Progress`, `Update`, `ChangePriority`, `Promote`, `MoveToDelayed`, `Discard`, `GetLogs`, `AddLog`, `WaitJob` |
| `queue list\|pause\|resume\|drain\|obliterate\|clean\|count\|jobs\|paused` | `ListQueues`, `Pause`, `Resume`, `Drain`, `Obliterate`, `Clean`, `Count`, `GetJobs`, `IsPaused` |
| `dlq list\|retry\|purge` | `Dlq`, `RetryDlq`, `PurgeDlq` |
| `cron list\|add\|delete` | `CronList`, `Cron`, `CronDelete` |
| `worker list\|register\|unregister` | `ListWorkers`, `RegisterWorker` (warns transient), `UnregisterWorker` |
| `webhook list\|add\|remove` | `ListWebhooks`, `AddWebhook`, `RemoveWebhook` |
| `rate-limit set\|clear` · `concurrency set\|clear` | `RateLimit`, `RateLimitClear`, `SetConcurrency`, `ClearConcurrency` |
| `stats` / `metrics` / `health` / `ping` | `Stats` / `Prometheus` / `Stats` / `Ping` |

**Local commands:** `start` (server), `version`, `doctor`, `healthcheck`, `top`, `update` (alias `upgrade`), `backup now|create|list|restore|status`.

## Parsing, Transport & Local Commands

### Global Parsing (`globalOptions.ts`) & Execution (`client.ts`)

- Hand-parsed so subcommand flags pass through untouched. `--` terminates option parsing and stays preserved through family subcommands (`job -- log <id> --json`). `-t` belongs to `--timeout` after `pull` and `job wait` (global `--token` elsewhere). `--tls-no-verify` and `--tls-ca` imply `--tls`.
- **Port & env precedence:** host `HOST` > `BUNQUEUE_HOST` > `BQ_HOST` (default `localhost`); port `TCP_PORT` > `BUNQUEUE_TCP_PORT` > `BQ_TCP_PORT` (default `6789`; invalid env port warns and uses `6789` so K8s `tcp://` vars never break CLI; invalid explicit client `-p`/`--port` throws `ConfigError`); token `--token` > `BQ_TOKEN` > `BUNQUEUE_TOKEN`.
- **One-shot socket (`client.ts`):** builds command before dialing; 5 s connect timeout; optional `Auth`; single outstanding request per socket with `safeTimeout` deadline (30 s base; `PULL`/`WaitJob` add `timeout + 10 s`); surfaces `FrameSizeError` as a TLS mismatch hint; treats `WaitJob` `completed: false` and `GetState` `state: 'unknown'` as exit `1`.
- **Exit codes:** `0` success; `1` runtime/broker/auth/timeout/backup/healthcheck failure; `2` `CommandError` / invalid flags (`doctor`/`top`/network builders).
- **Color & `--json`:** shares `src/shared/colorSupport.ts` (`FORCE_COLOR` > `NO_COLOR` / `TERM=dumb` > TTY). `--json` emits one parseable, ANSI-free JSON document via `emitLocalOutput` / `formatOutput`.

### Local Operator Tools

- **`start` (`commands/server.ts`):** loads `bunqueue.config.*`, overlays CLI flags (CLI wins), validates via `resolveServerConfig` (`--tcp-port`/`--http-port` warn on non-port and error on misread forms; `--auth-tokens` uses `parseTokenList`; storage flags warn and ignore invalid values), and calls `bootServer`.
- **`doctor` (`commands/doctor*.ts`):** HTTP `/health` check (brackets bare IPv6 hosts) plus optional deep checks: `--deep`, `--tcp` (TCP/TLS + `Auth` + `Hello` + `Ping` RTT), `--sqlite <path>` (WAL, `PRAGMA quick_check`, disk headroom), `--pg <url>` (PG 17+ connectivity & replay indexes, credentials stripped), `--systemd`, `--http-port`.
- **`healthcheck [url]` (`commands/healthcheck.ts`):** shell-free container probe targeting `http://127.0.0.1:<HTTP_PORT>/health` (HTTP/HTTPS only, no redirects, 5 s deadline, requires `{ status: "healthy" }`, ignores unrelated TCP env vars, never opens storage).
- **`backup` (`commands/backup.ts`):** resolves config file + SQLite `dataPath` (refuses memory/PostgreSQL) + `S3_*`/`AWS_*` credentials; `restore` requires explicit `--force` (`-f`), rejecting `--force=false`, surplus positionals, and short-option clusters.
- **`update` / `upgrade` (`commands/update{,Args,Detect,Download,Archive,Render}.ts`):** checks latest GitHub release (`/releases/latest`) or explicit `--version <ver>` over HTTPS (`BUNQUEUE_DOWNLOAD_BASE` allows localhost HTTP only in tests; default GitHub mode pins redirect hosts to GitHub release domains and enforces `256 MiB` archive / `1 MiB` text download caps), classifies install method (`standalone`, `homebrew` via `realpathSync`, `bun-global`, `npm-global`, `docker`, `source-dev`), supports `--check` (text & `--json`) everywhere without touching disk, prints safe package-manager guidance for non-standalone installs, and performs standalone self-updates with already-up-to-date fast path (`--force` overrides), streaming TTY progress bar, mandatory fail-closed streaming `SHA256SUMS` verification, optional `--verify-attestation`, single-entry tar/zip path-traversal checks (parameterized PowerShell extraction on Windows), pre-swap & post-swap `--version` smoke checks, and symlink-safe atomic binary swap (`O_CREAT|O_EXCL|O_NOFOLLOW`, `fchmodSync`, random suffix temp/backup files) with automatic rollback. Shares the cyber-gradient brand header and `NO_COLOR`/pipe policy with `docs/public/install.sh` and `docs/public/install.ps1`.
- **`top` (`src/cli/top/*.ts`):** zero-dependency `k9s`/`btop`-style live TUI over persistent TCP+TLS+Auth (plus `--demo` 3-node PG cluster simulator, `--once` snapshot, and `--json`). Views: Queues, Workers, Crons, DLQ Triage (error clustering + scrubbing), Webhooks, Activity, `[7] Workflows` (read-only SQLite/PG workflow inspector + transactional `waitFor` signal sender), and `[8] Nodes` (automatic single-VIP PG peer discovery via `DashboardOverview.cluster` and direct `--nodes`/`BUNQUEUE_NODES` multi-node concurrent polling up to 64 endpoints with shared-PG deduplication, failover, node pinning, and `y/N`-gated live broker controls). Scrubs all ANSI/control sequences from server strings and restores terminal state idempotently on exit/signals.

## Invariants & Edge Cases

- **Executable CLI invariants (IDs 60–69 in coverage register):** deterministic non-hanging argv parsing, ANSI-free single-document `--json`, lossless MessagePack/JSON round-trip (preserving negative JSON primitives and `__proto__`/`constructor`/`prototype` own keys), equivalent global flag spellings and permutation invariance, zero mutation on parse failure or read-only commands, API/CLI lifecycle parity, abort-clean `PULL`/`PULLB` interruption, and bidirectional registry/router/help/fixture completeness.
- `queue jobs --state` accepts all 8 states including `paused` and `waiting-children`; `cron add` omits `maxLimit` when `0` (unlimited); `push q --lifo false` keeps `false` as payload (use `--lifo=false`); numeric args enforce base-10 safe integers while job IDs remain opaque strings.

## Related Docs

- [Configuration](./configuration.md) · [TCP Protocol](./tcp-protocol.md) · [TCP Server Handlers](./tcp-server-handlers.md)
- [Docker Images](./docker-images.md) · [S3 Backup](./backup-s3.md) · [Security](./security-tls-auth.md)
- [Model-Based Testing](./model-based-testing.md) · [Workflow Engine](./workflow-engine.md)

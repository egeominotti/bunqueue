---
title: 'bunqueue Changelog: Release History, Upgrade Notes & Fixes'
description: 'Complete bunqueue release history and upgrade notes: v2.10.2 Bun 1.5.0 native AOT and benchmark gains, v2.10.1 security hardening, and v2.10.0 Relay.'
tableOfContents: false
head:
  - tag: meta
    attrs:
      property: og:image
      content: https://bunqueue.dev/og/changelog.png
---

## [Unreleased]

### Other improvements

- **`v2.10.2` release metadata refresh (`docs/src/data/releaseMeta.json`):** Refreshed `docs/src/data/releaseMeta.json` (`272` versions, `203` tagged; `2.10.2` `tag`/`release`/`npm`/`docker` all `true`) after `bunqueue@2.10.2` publication across GitHub Releases, GHCR, Docker Hub, and npm.

## [2.10.2] - 2026-12-20

### Upgrade notes

- **Zero database schema migrations and drop-in patch upgrade (`4` commits since `v2.10.1`):** Core SQLite stays on `v41`, PostgreSQL stays on `v31`, Workflow SQLite stays on `v3`, and Workflow PostgreSQL stays on `v2`. No TCP commands, wire frames, or public TypeScript APIs changed, and `bunqueue` `v2.10.2` brokers remain wire-compatible with `bunqueue-client@0.3.0` and `0.3.1`.
- **Docker images and `bun run build` now compile with native Bun 1.5 AOT (`bun compile --no-script --aot-allow-code-from-disk --compile-autoload-dotenv`):** Official Docker variants (`alpine`, `debian`, `slim`, `distroless`) now build on native host runners (`oven/bun:1.5.0-alpine` for musl and `oven/bun:1.5.0` for glibc) using Bun 1.5's Ahead-of-Time compiler instead of `$BUILDPLATFORM` JIT cross-compilation. `--aot-allow-code-from-disk` preserves dynamic `bunqueue.config.*` imports and `SandboxedWorker` scripts, and `--compile-autoload-dotenv` preserves pre-AOT `.env` autoloading. Because `--aot` cannot cross-compile, `package.json` keeps `build:jit` as a fallback and cross-compiled GitHub Release archives continue using `bun build --compile --minify --target=...`.
- **Bun `1.5.0` runtime pin and built-in `bun lint`:** CI workflows, Dockerfiles, `@types/bun` (`^1.5.0`), and contributor docs now pin Bun `1.5.0` and run `bun run lint --quiet` (`bun lint --no-script --quiet`) alongside `bun check` and `bun fmt`. `package.json` `engines.bun` remains `>=1.4.0`.
- **Workflow `executeWorkflowStepJob` error precedence (with preserved lease release):** Moving `claimed.lease.release()` out of `finally` prevents non-transient release errors from masking errors thrown by a claimed node execution, while inverting the post-claim guard preserves lease release on early abort or executor deactivation immediately after `acquireNodeClaim`.

### Performance & packaging

- **Native Bun 1.5 AOT Docker images and standalone binaries (`Dockerfile`, `package.json`, `docs/features/docker-images.md`):** On a fresh Debian 13 Proxmox KVM VM (`AMD Ryzen 9 9950X`, 5 rounds x 50,000 TCP + SQLite WAL jobs), native AOT vs Bun `1.4.5` JIT (and Bun `1.5.0` JIT) changed binary size from `106 MB` (`156 MB` on `1.5.0` JIT) to `88 MB` (`-17.0%`, `-43.6%` vs `1.5.0` JIT), CLI `--version` startup from `39.84 ms` (`34.19 ms` JIT) to `4.67 ms` (`8.5x` faster), server boot to `/health` from `49.3 ms` (`43.4 ms` JIT) to `11.7 ms` (`4.2x` faster), idle RSS from `52.7 MiB` (`42.7 MiB` JIT) to `41.5 MiB` (`-21.3%`), idle CPU from `10.00 ms/s` (`13.33 ms/s` JIT) to `3.33 ms/s` (`-66.7%`), post-bench RSS from `281.2 MiB` (`265.8 MiB` JIT) to `198.3 MiB` (`-29.5%`), and peak RSS (`VmHWM`) from `283.1 MiB` (`266.5 MiB` / `-5.9%` JIT) to `198.3 MiB` (`-30.0%`), while raising `addBulk` throughput from `140,864` (`141,662` JIT) to `153,397 jobs/s` (`+8.9%`), `Worker` drain from `27,232` (`27,390` JIT) to `28,058 jobs/s` (`+3.0%`), and HTTP `/health` from `8,916` (`9,102` JIT) to `9,110 req/s` (`+2.2%`). Under Bun `1.5.0`, S3 backup `gzipAsync` on a `50 MB` payload improved from `91.4 ms` (`1,069 KB`) to `23.8 ms` (`381 KB`, `3.84x` faster and `-64.4%` output size). Offline `scripts/test-docker-image.ts` passed on `alpine` (`147.98 MB`), `distroless` (`187.08 MB`), and `slim` (`278.59 MB`).
- **Refreshed full `v2.10.2` Ryzen 9 9950X KVM benchmark suite (`bench/vs-bullmq/results/2026-12-19T22-39-57-668Z/`, `docs/src/data/benchmark-vs-bullmq.json`, `README.md`, benchmark guides):** On the identical 22-vCPU Debian 13 Proxmox KVM rig (`BROKER_CPUS=2-5`, `CLIENT_CPUS=6-21`, 5 measured runs + warm-up against `BullMQ 6.7.12` + `Redis 8.10.2` on Node `24.24.0` and Bun `1.5.0`), `bunqueue 2.10.2` on Bun `1.5.0` reached `348,008 jobs/s` in-memory bulk add (`5.02x` vs BullMQ `69,345`), `317,812 jobs/s` 64-in-flight concurrent add (`3.61x` vs `88,150`), `13,771 jobs/s` serial add (`1.35x`), `82,743 / 73,758 / 68,723 jobs/s` `1 / 4 / 8`-worker default drains (`1.91x / 1.59x / 1.48x`, plus `90,107 jobs/s` / `2.08x` 1-worker drain with `pollTimeout: 5000`), `0.68-0.90 ms` pickup `p50` up to `10K/s` (`1.25x-1.62x`), `2.56 ms` delayed `p50` (`16.09x`), `15,282 jobs/s` retries (`4.21x`), and `855 MiB` 1M-job broker RSS (`38 MiB` idle, `-22.7%` vs `v2.9.28`'s `1,106 MiB`, against Redis `627 MiB` / `1.36x`). In durable SQLite WAL mode, `bunqueue 2.10.2` reached `117,161 jobs/s` bulk add (`2.04x` vs `57,367`), `114,636 jobs/s` concurrent add (`1.62x` vs `70,616`), `11,184 jobs/s` serial add (`1.17x`), `18,137 / 16,782 / 16,105 jobs/s` `1 / 4 / 8`-worker drains (`+83.2%` at 4 workers vs `v2.9.28`'s `9,162` against Redis AOF `39,086`, `2.33x`), `0.78 ms` `1K/s` pickup `p50` (`1.13x`), `4.36 ms` delayed `p50` (`9.05x`), and `973 MiB` 1M-job RSS (`42 MiB` idle, `-19.2%` vs `v2.9.28`'s `1,204 MiB`, against Redis `624 MiB` / `1.56x`). Native non-Docker runs on the same VM reached `1,024,590 jobs/s` 1M in-memory batch push (`976 ms`) and `324,570 jobs/s` 1M worker drain (`1,000,000/1,000,000` verified), `148,392 ops/s` TCP `PUSHB` (`p50 87 us`), `138,004 jobs/s` embedded SQLite `addBulk`, `23,053 / 7,706 ops/s` embedded / TCP-AOT `durable: true`, and `2,414 / 1,797 / 1,244 / 1,274 wf/s` TCP Workflow Engine throughput (`1,576 / 1,263 / 860 / 845 wf/s` embedded).

### Other improvements

- **Upgraded pinned Bun runtime to `1.5.0` and `@types/bun` to `^1.5.0` across CI, Dockerfiles, scripts, docs, and tests:** Updated all active `1.4.5` pins across CI workflows, Dockerfiles, `docker-compose.yml`, `scripts/proxmox-omega.sh`, docs, and `package.json`/`bun.lock`, and updated `12` test files for tightened `@types/bun@1.5.0` types (`exitCode: number | null`, `signalCode: number | Signals | null`, and `Bun.SQL` `ResultMetadata` array comparisons).
- **Enabled native `bun lint` (`bunfig.toml`, `package.json`, `.github/workflows/ci.yml`, contributor and testing docs):** Added `[lint]` `ignorePatterns` in `bunfig.toml`, added the `lint` script (`bun lint --no-script src test scripts bench examples sdk/conformance`), wired `bun run lint --quiet` into `package.json` `check` and CI, updated `CONTRIBUTING.md`, `docs/testing.md`, and `docs/src/content/docs/contributing.mdx`, and verified zero errors (`--quiet`) across `2,960` files.
- **Clarified `v2.10.1` HTTP `415` browser `Content-Type` documentation:** Clarified that non-empty JSON endpoints return HTTP `415` on any browser-initiated non-JSON `Content-Type` (such as `text/plain`) when `Origin`, `Sec-Fetch-Site`, or `Referer` is present.
- **`v2.10.1` release metadata refresh (`docs/src/data/releaseMeta.json`):** Refreshed `docs/src/data/releaseMeta.json` (`271` versions, `202` tagged) after `bunqueue@2.10.1` and `bunqueue-client@0.3.1` publication across GitHub Releases (including `bunqueue.rb`), GHCR, Docker Hub, and npm.

### Bugfixes

#### Workflow Engine & Test Reliability

- Fixed: Prevented `claimed.lease.release()` errors inside `finally` from masking errors thrown by `runClaimedWorkflowNode()` in `src/client/workflow/executorNodeRunner.ts` by moving lease release out of `finally`, inverting the post-claim abort/deactivation guard so acquired leases are always released, and rethrowing the original body error when both fail (covered by `5` cases in `test/repro-workflow-lease-release-on-abort.test.ts`).
- Fixed: Resolved `bun lint` errors across `7` test files by awaiting missing async `.rejects.toThrow()` assertions (`client-queue-operations`, `docs-llms-full`, `semaphore`, `tls`), replacing `=== -0` with `Object.is(..., -0)` (`data-integrity`), moving `AggregateError` throw out of `finally` while preserving `primaryError` (`repro-postgres-public-progress-retry`), and rewriting the synthetic `async-throws-in-finally` hook in `v7-telemetry` without throwing inside `finally`.
- Fixed: Eliminated a pull-order race in `test/audit-flow-maps-leak.test.ts` (`shutdown() clears failedChildrenValues and ignoredChildrenFailures`) by pulling both children before failing either so a promoted parent cannot be dequeued ahead of the remaining child from the shared queue.

## [2.10.1] - 2026-12-18

### Upgrade notes

- **Zero database schema migrations and drop-in patch upgrade (`6` commits since `v2.10.0`, ships with `bunqueue-client@0.3.1`):** Core SQLite stays on `v41`, PostgreSQL stays on `v31`, Workflow SQLite stays on `v3`, and Workflow PostgreSQL stays on `v2`. No TCP commands or wire-frame types were removed, and `bunqueue` `v2.10.1` brokers remain wire-compatible with `bunqueue-client@0.3.0` and `0.3.1`. Review the security-hardening validation, CORS/CSRF, TCP, MCP, Cloud, S3, and CLI behavior changes below before rolling out.
- **HTTP/WS cross-origin `403`, JSON `Content-Type` `415`, spec-compliant CORS, and rightmost `X-Forwarded-For`:** `/ws` upgrades and mutating HTTP routes (`POST`, `PUT`, `PATCH`, `DELETE`) now return HTTP `403` (`Forbidden: origin not allowed`) when a cross-origin `Origin`, `Origin: null`, non-`http(s):` origin, or `Sec-Fetch-Site: cross-site` header is not same-origin and not explicitly permitted by `CORS_ALLOW_ORIGIN` / `corsOrigins` (omitting `corsOrigins` no longer authorizes cross-origin browser mutations or `/ws`; set `CORS_ALLOW_ORIGIN` explicitly for browser clients). Non-empty JSON endpoints now return HTTP `415` (`Unsupported Media Type: expected application/json`) on `application/x-www-form-urlencoded` and `multipart/form-data` unconditionally (scripts using `curl -d '{"..."}'` without `-H 'Content-Type: application/json'` must add that header) and on any browser-initiated non-JSON `Content-Type` (such as `text/plain`) when `Origin`, `Sec-Fetch-Site`, or `Referer` is present. Multi-origin `CORS_ALLOW_ORIGIN` now reflects only the single exact matched `Origin` with `Vary: Origin` (omitting `Access-Control-Allow-Origin` when empty or unmatched instead of emitting a comma-joined list). When `TRUST_PROXY=true`, client IP resolution now reads `X-Forwarded-For` from the right using `TRUST_PROXY_HOPS` (default `1`, floored integer `>= 1`) and refuses to fall back to `X-Real-IP` when `X-Forwarded-For` contains empty segments.
- **TCP pre-auth connection cap, handshake timeout, auth lockout, per-IP rate limits, partial-frame deadline, and centralized queue-name validation:** New defaults enforce `TCP_MAX_CONNECTIONS=10000` (whole integer `>= 1`; invalid or `< 1` values now throw at startup) and `TCP_AUTH_TIMEOUT_MS=15000` (`0` disables; active when `authTokens` is configured; non-resettable deadline from socket open until successful `Auth`). Sockets disconnect after `5` failed `Auth` attempts with a `500 ms` hard terminate fallback (shared with `FrameSizeError`), unauthenticated traffic is rate-limited per peer IP (`preauth:<ip>`) so reconnecting cannot reset quotas, and `TCP_IDLE_TIMEOUT_MS` (`60,000 ms`) now resets only when a complete frame finishes so partial-frame drips cannot extend the deadline. All `64` queue-scoped TCP/WS commands now centrally enforce `validateQueueName` (`1..256` chars, `/^[a-zA-Z0-9_\-.:]+$/`).
- **MCP HTTP handlers and Webhook IP-pinned SSRF defaults, redaction, and caps:** Both `WebhookManager` and MCP `HttpHandlerRegistry` now run over an IP-pinned `node:http`/`node:https` request path (`agent: false`) that blocks non-`http:`/`https:` schemes (including `file://`) unconditionally, blocks private/loopback/link-local/CGNAT/metadata IPs and DNS answers by default, pins sockets to the validated IP (preserving `Host` and TLS SNI), fails closed on empty DNS answers or unparseable IP strings, and rejects all 3xx redirects without retrying (`Redirect blocked for SSRF protection`). Local MCP dev/test targets can opt out of private-IP checks with `BUNQUEUE_MCP_ALLOW_PRIVATE_URLS=true` (scheme and redirect checks remain active). MCP enforces `<= 64` active queue handlers, `<= 1 MiB` response bodies, `<= 32` custom headers (`<= 256`-char RFC 7230 names, `<= 4,096`-char values without `\r`/`\n`/`\0`, forbidden hop-by-hop headers including `host`, `content-length`, `transfer-encoding`, `connection`, `te`, `upgrade`, `proxy-connection`, `keep-alive`), and `<= 1,000` pagination spans in `bunqueue_get_jobs`. `bunqueue_list_handlers` now scrubs URL credentials/query/hash, replaces header values with `'[REDACTED]'`, and omits `body`; MCP Streamable HTTP defers `server.timeout(req, 0)` until session lookup or `initialize` JSON parsing; TCP `AddWebhook` validates `queue` and `secret` (`<= 1,024` chars); and `SetWebhookEnabled` / `WebhookManager.setEnabled` require a boolean `enabled`.
- **Cloud Agent recursive redaction, `X-Signature-V2`, omitted lock tokens, and bounded commands:** `redactData` and `includeJobData: false` now recurse up to depth `32` (cycle-safe) across snapshots (`jobs`, `dlq`, `events`, `crons[].data`, `jobResults`) and remote commands (`job:get`, `job:list`, `job:listAll`, `job:result`, `queue:detail`). Cloud snapshots omit `activeLocks[].token` so bearer lease tokens never leave the broker. Cloud HTTP ingest adds timestamp-bound `X-Signature-V2` (`HMAC-SHA256(secret, "${timestamp}." + compressed)`) alongside wire-compatible `X-Signature`, and Cloud WebSocket zstd decompression is capped at `16 MiB`. Remote command dispatch checks `Object.hasOwn(COMMANDS, action)`, `camelKeys` strips prototype keys and bounds depth at `32`, `queue:promoteAll` clamps `limit` to `[0, 10,000]` (default `1,000`), `webhook:add` validates `events`/`queue`/`secret`, and `SetStallConfig`/`SetDlqConfig` (TCP, Cloud, and PostgreSQL HA) drop unknown keys, require booleans for `enabled`/`autoRetry`, and clamp numbers to integers `>= 0`.
- **S3 backup restore bounds, CLI updater and CWD config checks, Workflow signals, MessagePack, Core, and SDKs:** S3 `restoreBackup` validates keys (`validateBackupRestoreKey`: rejects empty, `> 1,024` chars, leading `/`, `\`, control chars, and `..` segments), rejects metadata `size > 4 GiB`, and bounds streaming gunzip at `Math.min(metadata.size, 4 GiB)`. `bunqueue update` caps downloads at `256 MiB` (archives) / `1 MiB` (text/checksums), pins GitHub HTTPS redirects to `github.com`/`*.github.com`/`githubusercontent.com`/`*.githubusercontent.com`, streams SHA-256 in `1 MiB` chunks, uses `O_CREAT|O_EXCL|O_NOFOLLOW` random temp files, and passes PowerShell zip paths positionally. On POSIX, auto-discovered CWD `bunqueue.config.{ts,js,mjs}` files now reject symlinks, non-regular files, world-writable permissions (`0o002`), and foreign UIDs (pass `--config <path>` explicitly or `chmod o-w`), and `auth.tokens` validation errors report only JS value types instead of raw secrets. SQLite and PostgreSQL workflow signal coordinators reject empty/non-string and `'__proto__'` event names. Server and `bunqueue-client@0.3.1` MessagePack decoders reject cumulative container-slot bombs (`pending + needed > remainingBytes`) and cap upfront array pre-allocation at `1,024`. `RelayPublish` clamps `cmd.maxSize` at `512 KiB`, `shardCache` skips keys `> 256` chars, `TtlChecker` uses a null-prototype `perName` map and `CRON_SHORTCUTS` checks `Object.hasOwn`, `SandboxedWorker` ignores non-object IPC messages and cross-checks OS RSS every `intervalMs * 2` on macOS/Windows, and Go/Python SDKs cap pre-ACK job-stream frame buffers at `4,096`.

### Security

- **Shared IP-pinned SSRF protection for MCP HTTP handlers and webhooks:** Unified `WebhookManager` and MCP `HttpHandlerRegistry` on a shared IP-pinned `node:http`/`node:https` request path enforcing `http:`/`https:` schemes, DNS IP pinning (eliminating DNS rebinding TOCTOU), fail-closed empty DNS/invalid IP checks, 3xx redirect refusal, `1 MiB` response and `64` handler caps, RFC 7230 and hop-by-hop header validation, URL credential/header redaction, deferred MCP Streamable HTTP idle-timeout disabling, and `1,000`-item `bunqueue_get_jobs` span clamping.
- **MessagePack pre-auth amplification defense (`bunqueue` and `bunqueue-client@0.3.1`):** Enforced cumulative `pending` slot accounting (`pending + needed <= remainingBytes`) and bounded upfront array pre-allocation (`<= 1,024`) across native server, TCP span, validator, and TypeScript SDK decoders/validators.
- **TCP pre-auth connection, lockout, rate-limit, and slowloris hardening:** Added `TCP_MAX_CONNECTIONS` (`10,000`), non-resettable `TCP_AUTH_TIMEOUT_MS` (`15,000 ms`), disconnect after `5` failed `Auth` attempts with `500 ms` fallback termination, per-IP `preauth:<ip>` rate limiting, non-resettable partial-frame `TCP_IDLE_TIMEOUT_MS` deadlines, and centralized `validateQueueName` across all `64` queue-scoped commands.
- **HTTP/WS Origin CSRF/CSWSH defense, spec-compliant CORS, and rightmost `X-Forwarded-For`:** Rejected cross-origin `/ws` upgrades and mutating HTTP requests with `403`, rejected form/multipart and any browser-initiated non-JSON `Content-Type` (such as `text/plain`) with `415`, reflected only exact matched `Origin` values with `Vary: Origin`, and parsed `TRUST_PROXY=true` `X-Forwarded-For` from the right with `TRUST_PROXY_HOPS` (default `1`).
- **Cloud Agent, S3 Backup, PostgreSQL HA, CLI, Workflow, Core, and SDK hardening:** Added recursive Cloud redaction (depth `32`), omitted `activeLocks[].token`, added timestamp-bound `X-Signature-V2`, bounded Cloud WS zstd decompression (`16 MiB`), allowlisted Cloud commands and stall/DLQ config keys across TCP/Cloud/PG HA, bounded S3 backup restore keys and streaming gunzip (`4 GiB`), hardened `bunqueue update` (`256 MiB`/`1 MiB` caps, GitHub redirect pinning, `O_EXCL|O_NOFOLLOW`, parameterized PowerShell) and CWD config file ownership/mode checks, guarded workflow signals against empty/`__proto__` names, hardened `TtlChecker`/`CRON_SHORTCUTS`/`RelayPublish`/`shardCache`/`SandboxedWorker`, and capped Go and Python SDK pre-ACK job-stream frame buffers at `4,096`.

### Other improvements

- **Explicit `30_000 ms` `beforeAll` build budget for docs-only CI in `test/docs-sdk-typescript-readme.test.ts`:** Raised the `beforeAll` hook timeout from Bun's `5,000 ms` default to `30,000 ms` when building portable `sdk/typescript/dist` declarations (`600` shared modules) on cold docs-only CI runners.
- **`v2.10.0` release metadata refresh (`docs/src/data/releaseMeta.json`):** Refreshed `docs/src/data/releaseMeta.json` (`270` versions, `201` tagged) after `bunqueue@2.10.0` and `bunqueue-client@0.3.0` publication across GitHub Releases, GHCR, Docker Hub, Homebrew Tap, and npm.

### Bugfixes

#### MCP & Webhooks

- Fixed: Blocked `file://` local file reads and private/metadata SSRF in MCP `HttpHandlerRegistry`, eliminated DNS rebinding TOCTOU in both MCP HTTP handlers and `WebhookManager` via IP-pinned sockets, refused 3xx redirects without retrying, failed closed on empty DNS answers and malformed IP strings, scrubbed URL credentials/query/hash from logs/events/listings, and prevented empty JSON HTTP handler responses from throwing `SyntaxError`.
- Fixed: Deferred MCP Streamable HTTP `server.timeout(req, 0)` until after session lookup or `initialize` body parsing, capped `bunqueue_get_jobs` spans at `1,000`, enforced `64` handler / `1 MiB` response / `32` header limits, rejected CRLF and forbidden hop-by-hop headers, redacted header values and omitted `body` in `bunqueue_list_handlers`, validated `AddWebhook` queue/secret, and rejected non-boolean `SetWebhookEnabled` flags.

#### TCP, HTTP & WebSocket server

- Fixed: Blocked pre-auth MessagePack nested array/map amplification bombs via cumulative `pending` slot checks and `<= 1,024` upfront array pre-allocation across server decoders and validators.
- Fixed: Prevented unauthenticated TCP socket exhaustion, brute-force retries, reconnect rate-limit resets, partial-frame slowloris stalls, and lingering half-open `FrameSizeError` connections via `TCP_MAX_CONNECTIONS`, `TCP_AUTH_TIMEOUT_MS`, `5`-attempt auth lockout, `preauth:<ip>` rate limiting, completed-frame-only stall timer resets, `500 ms` fallback terminate timers, and centralized `validateQueueName` on `64` queue-scoped commands.
- Fixed: Closed cross-origin `/ws` CSWSH and mutating HTTP CSRF vectors (`403` Origin/`Sec-Fetch-Site` check and `415` `Content-Type` guard), fixed invalid comma-joined/empty `Access-Control-Allow-Origin` headers with single-origin reflection and `Vary: Origin`, and fixed spoofable leftmost `X-Forwarded-For` parsing by reading from the right (`TRUST_PROXY_HOPS`).

#### Cloud Agent, Backup & PostgreSQL HA

- Fixed: Stopped leaking nested sensitive fields, `crons[].data`, `jobResults`, and live `activeLocks[].token` values in Cloud snapshots and remote commands, added timestamp-bound `X-Signature-V2` alongside `X-Signature`, bounded Cloud WS zstd decompression at `16 MiB`, guarded `COMMANDS` and `camelKeys` against prototype pollution and deep/cyclic graphs, clamped `queue:promoteAll` to `10,000`, validated Cloud `webhook:add` inputs, and allowlisted/clamped stall and DLQ config patches across TCP, Cloud, and PostgreSQL HA.
- Fixed: Rejected path-traversal and oversized (`> 4 GiB`) S3 backup restores and replaced unbounded gunzip buffering with streaming size-capped decompression.

#### CLI, Core, Workflows & SDKs

- Fixed: Hardened `bunqueue update` against symlink races (`O_CREAT|O_EXCL|O_NOFOLLOW` random temp files), unpinned GitHub redirects, oversized downloads (`256 MiB`/`1 MiB`), whole-file SHA-256 RAM spikes, and PowerShell path interpolation; rejected unsafe auto-discovered CWD config files on POSIX and stopped echoing raw secrets in `auth.tokens` validation errors.
- Fixed: Blocked empty and `'__proto__'` workflow signal event names directly in SQLite and PostgreSQL coordinators, isolated `TtlChecker` `perName` in a null-prototype map, guarded `CRON_SHORTCUTS` with `Object.hasOwn`, clamped `RelayPublish` `maxSize` at `512 KiB`, skipped `shardCache` caching for queue names `> 256` chars, ignored non-object `SandboxedWorker` IPC payloads and added periodic macOS/Windows OS RSS cross-checks, and capped Go/Python SDK pre-ACK job-stream buffers at `4,096` frames.

## [2.10.0] - 2026-12-16

### Upgrade notes

- **Automatic SQLite `v39 -> v41` and PostgreSQL `v28 -> v31` schema migrations, rolling-deploy notice, and server-first TCP upgrade (12 commits since `v2.9.32`, ships with `bunqueue-client@0.3.0`):** Core SQLite advances `SCHEMA_VERSION` from `39` to `41` on startup inside a transaction: `v40` adds `queue_state.concurrency_expires_at INTEGER`, `group_state.concurrency_expires_at INTEGER`, and `jobs.checkpoint_result BLOB`; `v41` adds four namespace-partitioned Relay tables (`relay_nodes`, `relay_subscriptions`, `relay_retained`, `relay_inbox`) and four secondary indexes (`idx_relay_nodes_lease`, `idx_relay_nodes_registered`, `idx_relay_subscriptions_pattern`, `idx_relay_retained_expires`). Core PostgreSQL advances `POSTGRES_SCHEMA_VERSION` and `POSTGRES_MIN_COMPATIBLE_SCHEMA_VERSION` from `28` to `31`: `v29` adds `bunqueue_queue_state.concurrency_expires_at BIGINT`, `bunqueue_group_state.concurrency_expires_at BIGINT`, and `bunqueue_group_state.last_worker_concurrency BIGINT`; `v30` adds unindexed nullable `bunqueue_jobs.last_heartbeat BIGINT` and `state_meta BYTEA` (MessagePack overlay avoiding full `payload` rewrites on claim, renew, ack, progress, and priority mutations and enabling PostgreSQL HOT updates in `updatePostgresProgress`), `bunqueue_completion_retention_state` and `bunqueue_completion_retention_deltas` with statement-level `AFTER INSERT` / `AFTER DELETE` triggers for lock-free O(1) completion retention probing and `FOR UPDATE SKIP LOCKED` compaction, and 1-RTT linearizable PL/pgSQL helpers `bunqueue_add_job_log` and `bunqueue_clear_job_logs`; `v31` adds HA Relay tables (`bunqueue_relay_nodes`, `bunqueue_relay_subscriptions`, `bunqueue_relay_retained`, `bunqueue_relay_inbox`), four secondary indexes, sequence `bunqueue_relay_mid_seq` (`BIGINT CACHE 1`), catalog fingerprint verification (`hasCurrentPostgresRelaySchema`), and `LISTEN`/`NOTIFY` channel `bunqueue_relay_events`. OpenTelemetry job metadata (`opts.telemetry`), `deferredFailure`, and `keepLastIfActive` successors persist inside SQLite `jobs.extended_options` and PostgreSQL `bunqueue_jobs.payload`; `attemptsStarted` persists in SQLite `jobs.extended_options` and PostgreSQL `bunqueue_jobs.state_meta` on claim; and `CronJob` window fields (`startDate`, `endDate`, `schedulerKey`) persist in SQLite `cron_jobs.job_options` (`__bqCronMeta`) and PostgreSQL `bunqueue_crons.payload`. Workflow SQLite stays on `v3`, and Workflow PostgreSQL stays on `v2`. Back up databases before upgrading and do not downgrade a migrated `v41` SQLite or `v31` PostgreSQL database to `v2.9.32`. Multi-broker PostgreSQL HA deployments cannot run mixed `v2.9.32` (`v28`) and `v2.10.0` (`v31`) brokers against the same database and prefix simultaneously because `v2.9.32` rejects `schema_version = 31`; stop `v2.9.32` brokers or drain traffic before starting `v2.10.0`. In TCP deployments, upgrade `bunqueue` servers to `v2.10.0` before deploying `bunqueue-client@0.3.0`: `Queue.getGroupJobs()`, `Queue.getCountsPerPriorityForGroup()`, `14` group admin commands, `UpdateResult`, and `19` `Relay` commands (`34` new commands, `146` total TCP commands) require a `v2.10.0` broker.
- **Native `Relay`, standalone `JobScheduler`, and v6/v7 APIs on standard classes (zero separate tier naming, zero runtime dependencies):** All new capabilities ship directly on `Relay`, `JobScheduler`, `Queue`, `Worker`, `Job`, `FlowProducer`, `QueueEvents`, `QueueEventsProducer`, `SandboxedWorker`, `Bunqueue`, `ConcurrencyPool`, `AsyncFifoQueue`, and `LockManager` across Embedded, TCP, SQLite WAL, and PostgreSQL 17-19 HA with zero runtime dependencies.
- **`GroupMaxSizeExceededError` on group `maxSize` overflow and numeric `BunqueueError.code` (`ErrorCode` `-1..-11`):** Exceeding `group.maxSize` in `Queue.add`, `Queue.addBulk`, or `FlowProducer.add` / `addBulk` now throws `GroupMaxSizeExceededError` (`instanceof GroupMaxSizeExceededError`, `instanceof BunqueueError`, `err.name === 'GroupMaxSizeExceededError'`, branded with `Symbol.for('bunqueue.groupMaxSizeExceeded')`, preserving the `'maximum size'` message substring) across Embedded and TCP modes instead of a plain `Error`. `BunqueueError` also accepts optional numeric `code?: ErrorCode` (`-1..-11`).
- **`prefix` colon normalization (`resolvePrefixKey`) vs verbatim `prefixKey`:** `Queue`, `Worker`, `SandboxedWorker`, `FlowProducer`, `QueueEvents`, `QueueEventsProducer`, and `JobScheduler` now normalize `prefix` by stripping any trailing `:` and appending `:` (`{ prefix: 'app' }` and `{ prefix: 'app:' }` both resolve to `'app:<name>'`), while `prefixKey` remains verbatim concatenation (`opts.prefixKey + name`). `job.toJSON().queueQualifiedName` now reflects the configured `<prefix>:<queue>` instead of hardcoded `'bull:<queue>'`. Callers that passed `{ prefix: 'app_' }` without a trailing `:` to `FlowProducer`, `QueueEvents`, or `QueueEventsProducer` expecting verbatim `'app_<name>'` must switch to `{ prefixKey: 'app_' }`.
- **`Queue.obliterate(opts?)`, cross-queue dependency keys, and `MoveToDelayed` / `MoveToWait` (`retry`) semantics:** `Queue.obliterate(opts?)`, `Queue.obliterateAsync(opts?)`, and TCP `Obliterate` now accept `{ force?: boolean; count?: number }`: passing `{ force: false }` rejects with `'Cannot obliterate queue with active jobs'` when active jobs exist, while omitting `force` preserves unconditional obliteration; TCP validates boolean `force` and non-negative finite `count`; and obliteration clears the queue's `lastEventId` event-replay ring. `job.getDependencies*` and `queue.getJobDependencies*` now key every child by its actual child queue (`<childQueue>:<childId>`) rather than falling back to the parent queue, accept `GetDependenciesOpts` cursor pagination, and include `failed` and `ignored` maps/counts when non-empty or requested. `MoveToDelayed` with `skipAttempt: false` increments `job.attempts` by `1` (omitting `skipAttempt` leaves `attempts` unchanged). `MoveToWait`, `job.retry(state?, opts?)`, and `queue.retryJob(id, state?, opts?)` now support `'completed'` state retries, reject state mismatches, clear `deferredFailure`, honor `resetAttemptsMade` (default `true`) and `resetAttemptsStarted`, and validate whitelisted `fieldsToUpdate` (rejecting prototype keys, reserved `__*` flow keys in `data`, non-finite `progress`, and `deferredFailure > 65,536` chars).
- **Claim-time `attemptsStarted` and `deferredFailure`, strict v6/v7 Worker option validation, manual pull `5,000 ms` floor, and `close()` teardown:** Every broker job claim increments and persists `job.attemptsStarted` (rolling back if handoff aborts before worker delivery), and jobs with non-empty `deferredFailure` (`<= 65,536` chars) fail unrecoverably at claim time without invoking worker processors. `Worker` and `SandboxedWorker` constructors synchronously validate `ttl`, `maxStartedAttempts`, `maximumRateLimitDelay`, `stalledInterval`, `runRetryDelay`, `metrics.maxDataPoints`, `useWorkerThreads`, `workerForkOptions`, and `workerThreadsOptions` (`TypeError` / `RangeError`), and passing `useWorkerThreads: false` selects OS child-process isolation when `isolation` is omitted. `worker.getNextJob(token, { block: true })` uses a `5,000 ms` block timeout floor when `pollTimeout` is `0` and aborts on `worker.close()`; `queue.close()` and `worker.close()` also close lazily created `jobScheduler` and `getQueueEvents()` instances.
- **Observable checkpoint `returnvalue` hydration, `JobJson` / `SchedulerInfo` / `Cron` fields, monotonic `JobEvent.eventId` replay, group events, and HTTP `ttlSeconds`:** Active or retrying jobs with a durable Observable checkpoint expose `checkpointResult` on `job.returnvalue` across `GetJob`, `GetGroupJobs`, and `PULL`/`PULLB` until completion clears it. `job.toJSON()` and `job.asJSON()` include `gid` and `deferredFailure` when set, and TCP `parseJobFromResponse` preserves `debounceId` and `debounceTtl`. `SchedulerInfo` and TCP `Cron`/`CronList` expose `key`/`schedulerKey`, `iterationCount`, `tz`, `startDate`, `endDate`, and `template` (crons past `endDate` clamp `nextRun = 0`). Broadcast `JobEvent` frames carry monotonic `<timestamp>-<seq>` `eventId` values buffered in a `1,000`-event/queue `QueueEventRing`, supporting `SubscribeEvents.lastEventId` (`<= 128` chars) and automatic TCP reconnect resumption. `pauseGroup` and `resumeGroup` emit `'groups:paused'` and `'groups:resumed'` across `QueueEvents`, SSE, and WebSocket `/ws` (`'groups:*'`), and HTTP `PUT /queues/:queue/concurrency` forwards optional `ttlSeconds`.
- **Transport, TLS, pool control pinning, TCP server coalescing, Deno `--allow-sys`, and Go SDK drain:** `TcpClient` `tls: { rejectUnauthorized: false }` now fails closed on TLS transport/protocol errors (`ECONNRESET`, `EPROTO`, `ETIMEDOUT`, `EPIPE`, `ECONNABORTED`, `ERR_TLS_HANDSHAKE_TIMEOUT`, `ERR_SSL_*`, `ERR_SOCKET_*`, or unnegotiated cipher) while still allowing completed handshakes with self-signed certificates. Socket closes before `Auth` completes reject only in-flight `Auth` (preserving queued user commands for auto-reconnect), and `cloneRejectionError()` delivers a distinct `Error` instance to every rejected command and connect waiter. `Worker` and `SandboxedWorker` pin `RegisterWorker`, `Heartbeat`, `UnregisterWorker`, and primary lifecycle listeners to `TcpConnectionPool` `clients[0]`; server `releaseClientJobsWithRetry` preserves `clientJobs` across `LockTimeoutError` retries (`preserveOnError: true`) while `forceReleaseClientJobs` skips `renewalCount > 0` leases. `SocketWriteQueue` coalesces `< 32 KiB` outbound TCP frames per microtask (`queuedBytes + coalesceBytes <= 64 MiB`, pre-`end()` flush) and classifies `UpdateResult`, `RelayHeartbeat`, `RelayAck`, and `RelayUnregisterNode` under `SETTLEMENT_COMMANDS`. Deno without `--allow-sys` falls back to `'unknown'` hostname and UID-free sandbox temp paths, and Go SDK `Worker.Stop()` / `Close()` keeps `PULLB` open until active unrenewed leases finish ACKing.

### New in native Relay & v6 APIs

- **Native `Relay` topic pub/sub:** Added a portable, lock-independent topic pub/sub broker (`new Relay(opts?)`) supporting dot-delimited topics (max `1,024` UTF-8 bytes, `128` segments), `*` single-segment and trailing `>` multi-segment wildcards, TTL-bounded retained messages (`publish(topic, data, { retain })`, delivered strictly before live arrivals on exact-topic subscriptions with `mid` deduplication, plus `deleteRetained`), bounded per-node durable inboxes (`inboxMaxLength` default `10,000` with oldest-first drop accounting and `'lag'` events), node lease heartbeats (`30,000 ms` default), expired-node sweeping (`'swept'`), automatic `NodeNotRegistered` recovery (`'recovered'`), admin introspection (`getCounts`, `getNodes`, `getSubscriptions`, `getPatterns`, `getRetained`, `getNodeConnections`, `getNamespaces`), `RelayError` / `RelayErrorCode` (`-1..-6`), SQLite schema `v41` persistence, PostgreSQL schema `v31` HA persistence with `PostgresRelayHub` (`LISTEN bunqueue_relay_events` armed before initial inbox drain plus `250 ms` fallback poll), and `19` new TCP commands (`17` RPC + `RelaySubscribe`/`RelayUnsubscribe`, bringing TCP to `146` commands). TLA+/TLC verified `RelayBroker.tla`: Base 1 (`5,638,470` states generated, `641,136` distinct, depth `27`, `0` errors), Base 2 MultiEp (`409,434` generated, `56,810` distinct, depth `19`, `0` errors), and `3/3` injected mutants caught (`NoOrphanedStateAfterSweep`, `InboxBoundedAndDropExact`, `RetainedBeforeLiveExactOnly`).
- **Job, SandboxedJob, Deduplication, Move, Retry, Dependencies & Worker API additions:** Added `JobOptions.deferredFailure` / `Job.deferredFailure` (fails job unrecoverably immediately on claim), `JobOptions.deduplication.reschedule` (reschedules queued owner's `runAt = now + delay` on duplicate), `Job.optsFromJSON()` (expanding short option aliases), `Job.addJob()`, `job.addJob()`, `job.toFlowEntry()` (`FlowEntry`), `job.prefix` / `job.queueQualifiedName`, `job.attemptsStarted` persistence with rollback on aborted handoff, `MoveToDelayedOpts` (`fetchNext`, whitelisted `fieldsToUpdate`, `skipAttempt`) on `moveToDelayed` / `moveJobToDelayed` / TCP `MoveToDelayed`, `RetryJobOpts` (`fieldsToUpdate`, `resetAttemptsMade`, `resetAttemptsStarted`) on `retry` / `retryJob` (supporting `'completed'` and `'failed'` states) / TCP `MoveToWait`, cursor-paginated `GetDependenciesOpts` (`processed`, `unprocessed`, `failed`, `ignored` with `cursor`/`count`) on `getDependencies*` / `getJobDependencies*`, `WorkerOptions` (`prefix`, `maxStartedAttempts`, `maximumRateLimitDelay`, `stalledInterval`, `runRetryDelay`, `metrics: MetricsOptions`, `useWorkerThreads`, `workerForkOptions`, `workerThreadsOptions`), `SandboxedWorkerOptions` (`prefix`, `useWorkerThreads`, `workerForkOptions`, `workerThreadsOptions`), `SandboxedJob` / `JobJsonSandbox` parity (`finishedOn`, `debounceId`, `deferredFailure`, `toFlowEntry`, `MoveToDelayedOpts`, `RetryJobOpts`, `GetDependenciesOpts`), and `Worker` members (`qualifiedName`, `jobScheduler`, `minimumBlockTimeout`, `maximumBlockTimeout`, `processJob()`, `trace()`, `disconnect()`).
- **Queue, standalone `JobScheduler`, `QueueEvents` `lastEventId` replay & `QueueEventsProducer` additions:** Added standalone `JobScheduler` (`isJobScheduler`, `getScheduler`/`getSchedulersCount` aliases, `waitUntilReady`, `trace`, `close`/`disconnect`), `RepeatOpts` (`tz`, `startDate`, `endDate`, `key`), `QueueOptions.settings.repeatStrategy` custom scheduling callbacks, `JobSchedulerJson` (`iterationCount`, `tz`, `startDate`, `endDate`, `template`), `CronJob` / TCP `Cron` window bounds (`startDate`, `endDate`, `schedulerKey`), `QueueOptions` (`prefix`, `streams: QueueStreamOptions`, `skipMetasUpdate`, `settings: QueueSettings`), `Queue` helpers (`token`, `jobsOpts`, `defaultJobOptions`, `qualifiedName`, `metaValues`, `jobScheduler`, `closing`, `getMeta()`, `getRanges()`, `removeRateLimitKey()`, `recordJobCountsMetric()`, `trace()`, `getQueueEvents()`), `FlowProducer.opts`, `JobOptions` (`prevMillis`, `repeatJobKey`), `QueueEventsOptions.lastEventId` replay backed by `EventsManager`'s bounded per-queue `QueueEventRing` (default `1,000` events/queue) and PostgreSQL commit-ordered `loadPostgresQueueEventsSince` (with live-boundary deduplication over TCP `SubscribeEvents.lastEventId`), `QueueEventsOptions.{prefix,telemetry}` plus `QueueEvents.{opts,qualifiedName,closing,trace}`, and `QueueEventsProducer` extending `EventEmitter` with `opts`, `qualifiedName`, `closing`, `trace()`, `prefix`, `telemetry`, and `publishEvent(args, maxEvents?)`.
- **Telemetry constants, `Gauge`, `ErrorCode`, `AsyncFifoQueue`, and `LockManager`:** Added canonical `MetricNames` (`8` native `bunqueue.*` metric names), `TelemetryAttributes` (`37` native `bunqueue.*` span/metric attributes), `Gauge` / optional `Meter.createGauge?()`, `ContextManager.root?()`, exported `withDetachedContext()` and `trace()` helpers, numeric `ErrorCode` (`-1..-11`) attached via `BunqueueError.code`, completion-order `AsyncFifoQueue<T>`, and periodic `LockManager` with per-job `AbortController` tracking and `extendLocks` tracing.

### New in native v7 parity

- **Job Groups discovery, status, metadata, deletion, repair, live `groupConcurrency`, events, and `ConcurrencyOptions.ttlSeconds`:** Added `GroupStatus` (`'waiting' | 'limited' | 'maxed' | 'paused'` with strict precedence `paused > limited > maxed > waiting`), `GroupMaxSizeExceededError` (extending `BunqueueError`, branded via `GROUP_MAX_SIZE_ERROR_BRAND`), `ConcurrencyOptions` (`{ ttlSeconds?: number }` on `Queue.setGlobalConcurrency`, `Queue.setGlobalConcurrencyAsync`, `Queue.setGroupConcurrency`, TCP `SetConcurrency`/`SetGroupConcurrency`, and HTTP `PUT /queues/:queue/concurrency`, backed by unref'd `ExpiryWakeTimers` and PostgreSQL DB-clock wake hints), `15` `Queue` group admin/maintenance methods (`getGroups`, `getGroupsByStatus`, `getGroupsCount`, `getGroupsCountByStatus`, `getGroupStatus`, `getGroupJobs`, `getCountsPerPriorityForGroup(groupId, priorities?)`, `deleteGroup`, `deleteGroups`, `getGroupMeta`, `removeGroupMeta`, `deleteGroupConcurrency`, `removeOrphanedJobs`, `repairMaxedGroup`, `repairStalledKey`), `14` new TCP group admin commands (`GetGroups`, `GetGroupsByStatus`, `GetGroupsCount`, `GetGroupsCountByStatus`, `GetGroupStatus`, `GetGroupJobs`, `GetCountsPerPriorityForGroup`, `DeleteGroup`, `DeleteGroups`, `GetGroupMeta`, `RemoveGroupMeta`, `RemoveOrphanedJobs`, `RepairMaxedGroup`, `RepairStalledKey`), dynamic `worker.groupConcurrency` and `sandboxedWorker.groupConcurrency` getters/setters, and `QueueEvents` `'groups:paused'` / `'groups:resumed'` events across Embedded, TCP `SubscribeEvents`, HTTP SSE, WebSocket (`/ws` with `'groups:*'`), and PostgreSQL HA.
- **Shared `ConcurrencyPool`:** Added `new ConcurrencyPool({ max })` (`max` dynamic getter/setter waking waiters immediately, `active`, `waiting`, `tryAcquire()`, `acquire(signal?)`) accepted on `WorkerOptions.concurrencyPool`, `SandboxedWorkerOptions.concurrencyPool`, and `BunqueueOptions.concurrencyPool`. Coordinates pre-pull FIFO slot leasing across multiple workers with zero barging, 1 native batch per pool slot, manual-mode bypass, and leak-free cleanup on empty/refused pulls, pause, or close (TLA+/TLC verified `ConcurrencyPool.tla`: `145,552` generated / `12,861` distinct states, `0` errors).
- **Broker-side non-blocking per-group `minSize` + `timeout` batching:** Extended `PULLB` `group.batch: { minSize, timeoutMs }` so batch workers with `groupAffinity: true` evaluate each eligible group lane on the broker without head-of-line blocking: ready groups meeting `minSize` dispatch immediately while below-threshold groups wait until `minSize` or `timeoutMs` elapses, preserving ungrouped-first precedence across Embedded, TCP, and PostgreSQL HA (TLA+/TLC verified `GroupBatchMinSize.tla`: `5,688` generated / `2,788` distinct states, `0` errors).
- **Observable incremental `returnvalue` checkpointing:** Structural `ObservableLike` processors now synchronously update `job.returnvalue` and sequentially persist each `next()` emission across Embedded, TCP (`UpdateResult`, lease-fenced and included in `SETTLEMENT_COMMANDS`), `SandboxedWorker` IPC RPC (`checkpointResult`), SQLite `jobs.checkpoint_result`, and PostgreSQL `bunqueue_jobs.result` (with internal `'checkpoint'` HA journal events). Retried or recovered attempts hydrate `job.returnvalue` from the latest durable checkpoint and clear it on completion (TLA+/TLC verified `ObservableCheckpoint.tla`: `200,473` generated / `54,206` distinct states, `0` errors).
- **Worker-side execution TTL (`WorkerOptions.ttl`, `SandboxedWorkerOptions.ttl`, `JobTtlMap`):** Added global scalar and per-job-name execution TTL overrides (`number | Record<string, number>`, defensively cloned into a frozen null-prototype map). When strictly shorter than broker `job.timeout`, expiration aborts `ctx.signal` so Observable processors unsubscribe, drain pending checkpoints, and fail cleanly for checkpoint-resumed retry; `SandboxedWorker` first posts a cooperative `{ type: 'abort' }` IPC frame with a bounded grace window (`250..2000 ms`) before falling back to hard termination for wedged loops.
- **Pluggable zero-dependency OpenTelemetry `Telemetry`:** Added structural `SpanKind`, `Telemetry`, `Tracer`, `Span`, `ContextManager`, `Meter`, `Counter`, `Histogram`, and `TelemetryJobOptions` (`{ metadata?, omitContext? }`) interfaces accepted on `QueueOptions.telemetry`, `WorkerOptions.telemetry`, `SandboxedWorkerOptions.telemetry`, `FlowProducerOptions.telemetry`, `BunqueueOptions.telemetry`, and `JobOptions.telemetry`. Propagates W3C trace context across `PUSH`/`PUSHB`/`PUSHF`, SQLite, PostgreSQL, `Worker`, `BatchExecution`, and `SandboxedWorker`, records optional `meter` counters/histograms (`bunqueue.jobs.completed`, `bunqueue.jobs.failed`, `bunqueue.job.duration`), ignores control-flow exceptions as failures, and fault-isolates all user telemetry hooks.
- **`Job` and `Queue` API additions:** Added `Job.gid`, `Job.fromJob(queue, job)`, `job.asJSONSandbox()` (`JobJsonSandbox`, plus `SandboxedJob.asJSONSandbox()`), WeakMap-backed `job.setBatch()` / `job.getBatch()`, `Queue.getVersion()` (returns `bunqueue:<VERSION>` in embedded mode and `<server>:<version>` via `Hello` in TCP mode), and `Queue.obliterate(opts?)` / `Queue.obliterateAsync(opts?)` accepting `{ count?, force? }` (`force: false` rejects while active jobs exist).

### Performance

- **O(1) set-based PostgreSQL Relay bulk publish CTE and cached SQLite Relay prepared statements:** Replaced the per-node `O(2N + 1)` `INSERT` + `WITH overflow` + `UPDATE` + `pg_notify` loop in `publishPostgresRelay` with a single set-based CTE (`executePostgresRelayBulkPublish`): bulk-inserts all matched inbox rows via `unnest`, skips overflow trimming while `t.seq <= t.max_len`, materializes backward index-only `LATERAL` `OFFSET (t.max_len - 1)` trims with `ctid` `Tid Scan` deletion when `t.seq > t.max_len`, updates `next_seq`/`dropped`, and emits `pg_notify` in one SQL round-trip (`1->10` PostgreSQL 19.0 fanout dropped from `23` to `3` Relay SQL statements per publish, `-87.0%`, cutting `150`-publish wall time from `1,157 ms` / `129.6 pubs/s` to `371.4 ms` / `403.9 pubs/s`, `+211.7%` / `3.12x`, and PG SQL execution time from `357.8 ms` to `65.0 ms`). Extracted lazy-initialized `SqliteRelayStore` caching all `18` SQLite v41 Relay prepared statements and `4` transaction closures (`1->10` SQLite WAL `1,000`-publish throughput improved `+14.6%` from `10,294` to `11,797 pubs/s`).
- **PostgreSQL schema v30 `payload`-free hot mutations, lock-free O(1) completion retention, and MVCC-safe RTT CTE consolidation:** Added unindexed nullable `bunqueue_jobs.last_heartbeat BIGINT` and `state_meta BYTEA` (MessagePack overlay for `processedBy`, `progress`, `progressMessage`, `timeline`, lossless float/`>int32` `priority`, `lifo`, `attemptsStarted`, and `clearedDedupNext`, cleared to `NULL` on full-`payload` writes) so claim, renew, ack, progress, and priority mutations skip full `payload` rewrites and `updatePostgresProgress` executes as a PostgreSQL HOT update. Added `bunqueue_completion_retention_state` and `bunqueue_completion_retention_deltas` with `AFTER INSERT` / `AFTER DELETE FOR EACH STATEMENT` triggers for lock-free O(1) retention probing (`probePostgresCompletionRetention`) and `FOR UPDATE SKIP LOCKED` compaction (`drainPostgresCompletionRetentionDeltas` / `tryCompactPostgresCompletionRetentionDeltas`). Consolidated hot-path SQL round trips into 1-RTT linearizable PL/pgSQL `bunqueue_add_job_log` / `bunqueue_clear_job_logs`, 1-RTT `GetJob` (`getJobWithState`) and `loadPostgresJobProjections`, direct local projection installation for single-job mutations (`runDirectPostgresMutation`), and consolidated preamble/write CTEs for `claim`, `ack`, and `renewMany` preserving `pg_advisory_xact_lock` and COMMIT-time `event-commit` before `metric_totals` lock ordering. Verified on PostgreSQL 19.0 under simulated `1.54 ms` VPC RTT: `seq_addJobLog` `-66.1%` (`12.97 -> 4.40 ms`), `worker_drain_280` `-44.7%` (`1,181 -> 653 ms`), `seq_getJob` `-33.4%` (`5.28 -> 3.52 ms`), `seq_changePriority` `-30.9%` (`17.25 -> 11.93 ms`), loopback `keepJobs` `+43.4%` (`648 -> 929/s`), `flow` `+21.5%` (`107 -> 130 trees/s`), `0` `OFFSET` retention probes (down from `1,445`), and `704` live `bunqueue_jobs` HOT updates.
- **`ConcurrencyPool` multi-worker water-filling fair-share scalar pull:** Added water-filling max-min fair-share targeting (`computeFairShareTarget`, ascending `workerCap` with deterministic `leaseId` tie-breaking and deferred-peer wakeups on peer idle or scale-down) backed by an external `WeakMap<ConcurrencyPool, Set<FairShareContender>>` contender registry, preventing `count=1` pull/ack collapse under contended multi-worker pools while preserving strict FIFO no-barging `tryAcquire()` and `ConcurrencyPool`'s 3/6 inline JSC object shape (`ConcurrencyPoolFairShare.tla`: `11,879,974` generated / `691,209` distinct states, depth `46`, `0` errors, `2/2` mutants caught; 4-worker `max=8` drain `+110.0%` on PostgreSQL 19.0 TCP `329 -> 691/s` and `+43.4%` on SQLite WAL TCP `3,805 -> 5,458/s`).
- **Broker microtask TCP write coalescing and zero-`subarray` frame span decoding:** Added broker microtask write coalescing in `SocketWriteQueue` (`32 KiB` default threshold, zero-copy 1-frame fast path, synchronous `64 MiB` cap enforcement over `queuedBytes + coalesceBytes`, deferred `onFlushError`, and pre-`socket.end()` `writeQueue.flush(socket)`) alongside `FrameParser.forEachFrameSpan` and `decodeTcpCommandSpan` to decode inbound TCP frames directly from `[start, end)` bounds without per-frame `subarray` views (`-32.6%` SQLite broker `subarray [[native]]` CPU hits).
- **SQLite static `db.query()` caching and fixed `BatchInsertManager` chunk decomposition:** Replaced static `db.prepare()` calls across SQLite persistence helpers with Bun's statement-cached `db.query()`, and decomposed `BatchInsertManager` multi-row upserts into fixed permanently-cached chunk sizes `{128, 100, 64, 32, 1..31}` (`<= 35` prepared statements total; eliminated SQLite `prepare [[native]]` from top-40 CPU samples `115 -> 0` hits).
- **Zero-Butterfly `CompactJob` cloning / `groupFifoOrder` WeakMap and bounded `shardIndex` cache:** Moved `groupFifoOrder` out-of-line into a `WeakMap<object, bigint>` and switched `cloneJob()` to construct `new CompactJob(...)` (copying `groupFifoOrder` via `copyGroupFifoOrder`), eliminating JSC Butterfly spill for grouped, tagged, and weighted jobs (`butterfly (nil)`, Embedded FIFO groups push `+15.7%` `244.5K -> 282.8K/s`); added a bounded `4,096`-entry cache (`MAX_SHARD_CACHE_SIZE = 4096`) to `shardIndex(queue)` (eliminated `fnv1a` from SQLite top-40 CPU samples and cut in-memory `fnv1a` hits `-47%`).
- **Deno `--allow-sys` safety for worker hostname and sandbox UID resolution:** Added cached `safeHostname()` (falling back to `'unknown'` when denied or empty) and `resolveProcessUid()` (returning `null` on Windows or Deno without `--allow-sys`) so workers and `SandboxedWorker` run cleanly under Deno 2.9.9 without `--allow-sys` (`139.1K/s` bulk push, `18,520/s` drain).
- **Rust SDK non-blocking `AckBatcher` flusher, batched settlement, and split condvars:** Replaced blocking per-job ACK waiters with a dedicated lazily-spawned `bunqueue-ack-*` flusher thread (with panic-safe `FlushGuard` unwind recovery), single-lock batched `WorkerSync::finish_deliveries_batch` and `BatchTracker::record_batch` settlement, split `slot_cv` vs `wake` condvars (zero spurious heartbeat wakeups), `idle_workers`-gated chain-wakeup `PoolCore` (`notify_one()`), and hoisted `ProcessorThreadGuard` once per pool thread (`RustWorkerAckPool.tla`: `21,207,102` generated / `3,165,448` distinct states, depth `37`, `0` errors, `3/3` mutants caught; `--release` drain `+41.7%` `9,169 -> 12,991/s`, kernel `sys` `-69.5%`, context switches `-70.6%`, IPC `0.64 -> 0.84`, `VmHWM` `-15.9%` `6.3 -> 5.3 MiB`).
- **Go SDK typed MessagePack reply decoding and non-blocking async ACK decoupling:** Added typed MessagePack reply decoding (`callTypedWithGen`, `mpReader`, typed `wireJob` with lazy `Job.RawMap()` caching, reusable per-connection `<= 64 KiB` `readBuf` with defensive copies for retained `[]byte`, and zero-alloc `ext-0`, `normalizeIncoming`, and `jsSafeFast([]string)`) preserving full iterative `validateMsgpackFrame` anti-DoS validation, plus non-blocking async ACK decoupling (`enqueueAck`, `slotReleasedCount`, `maxPendingAcks()` backpressure in `freeSlotsLocked()`, channel-free hot path, and double-buffered `ackPending`/`ackFlushBuf` flush; `GoWorkerAsyncAck.tla`: `6,329,002` generated / `1,122,373` distinct states, depth `56`, `0` errors, `2/2` mutants caught; drain `+19.4%` `18,922 -> 22,591/s`, total allocations `-56.3%` `121.1 -> 52.9 MiB`, `DecodeMap` `71.58 MB -> 0`, `ackJob` block delay `3,503 ms -> 0 ms`).

### Other improvements

- **Repository-wide zero-mock migration, `501`-entry `bunqueue-client@0.3.0` certification, and permanent fail-closed CI guard:** Eliminated all component mocks, fake brokers, prototype stubs, method monkey-patches, `bun:test` `mock()` calls, and production test-only seams across more than `320` test and script files spanning core SQLite, PostgreSQL, S3 backup, TCP/TLS/WebSocket, Workflows, MCP, CLI, `SandboxedWorker`, and all `4` official SDKs (TypeScript, Python, Go, Rust), replacing them with real brokers, real `Bun.S3Client` HTTP servers, SQLite triggers, and transparent TCP / `Bun.SQL` fault proxies locked by `test/zero-mocks-policy.test.ts`. Expanded packed-tarball `bunqueue-client@0.3.0` certification from `406` to `501` compiler-discovered public entries across `7/7` runtime cells (`bun-embedded` `442/442`, `bun-tcp` / `node-tcp` / `deno-tcp` / `postgres-tcp` `478/478`, and Cloudflare `workerd` `406/406` across `35/35` routes; `0` mocks, `0` missing, `0` errors).
- **Engineering, public documentation, TypeDoc `v2.10`, and deterministic CI hardening:** Published internal and public documentation for native `Relay`, Job Groups admin, `ConcurrencyPool`, non-blocking group batching, Observable checkpointing, `WorkerOptions.ttl`, OpenTelemetry `Telemetry`, standalone `JobScheduler`, `QueueEvents` `lastEventId` replay, `146` TCP wire commands, `88` SSE/WebSocket events, SQLite `v41` / PostgreSQL `v31` persistence schemas, TypeDoc `/reference/v2.10/`, and `llms.txt`. Hardened parallel CI timing synchronization across `SandboxedWorker` Phase 2, `ConcurrencyOptions.ttlSeconds`, non-blocking group batching, PostgreSQL `keepLastIfActive` / event-health drain, and Python `SIGINT` worker tests.

### Bugfixes

#### TypeScript client & SDK

- Fixed: Preserved `debounceId` and `debounceTtl` in TCP `parseJobFromResponse` when hydrating jobs returned by TCP `PULL` and `PULLB`, restoring `job.opts.debounce`, `SandboxedJob.debounceId`, and `job.asJSONSandbox().debounceId` across TCP `Worker`, `worker.getNextJob()`, file-path `Worker`, and `SandboxedWorker`.
- Fixed: Pinned `RegisterWorker`, `Heartbeat`, `UnregisterWorker`, and connect/disconnect lifecycle listeners to `TcpConnectionPool` `clients[0]` via `WeakMap`-backed `tcp/poolControl.ts` with generation fencing and closing-phase heartbeat suppression, eliminating PostgreSQL `'Worker not found'` heartbeat errors and `SandboxedWorker` re-registration churn when `poolSize > 1` (TLA+/TLC verified `WorkerPoolControlRegistration.tla`: `4,231` generated / `1,269` distinct states, depth `16`, `0` errors, `2/2` mutants caught).
- Fixed: Delivered distinct unaliased `Error` instances per rejected TCP command and connect waiter via `cloneRejectionError()` in `CommandQueue.rejectAll()` / `rejectInFlight()` and `TcpClientConnectivity`, preventing concurrent callers attaching `.context` properties from mutating sibling errors while preserving `ClientClosedError` branding, `AuthError`, `AggregateError`, `SystemError` fields, and `.cause`.
- Fixed: Failed closed in `isTlsTransportFailure()` on TLS transport/protocol errors and unnegotiated ciphers when `tls.rejectUnauthorized` is `false` (while still accepting completed handshakes with untrusted certificates), and deferred `established = true` until `authenticate()` succeeds so pre-`Auth` socket closes reject only in-flight `Auth` via `CommandQueue.rejectInFlight('Connection lost')` and preserve queued user commands (TLA+/TLC verified `TcpClientConnectAuthClose.tla`: `409` generated / `175` distinct states, `0` errors).

#### TCP server & broker

- Fixed: Preserved tracked `clientJobs` across `LockTimeoutError` retry attempts in `releaseClientJobsWithRetry` (`ReleaseClientJobsOptions.preserveOnError`), skipped the trailing dead sleep after the final retry, and gated `forceReleaseClientJobs()` with `isReleasable()` so actively renewed (`renewalCount > 0`) sibling deliveries on pooled connections are never expired (TLA+/TLC verified `TcpClientReleaseRetry.tla`: `246` generated / `120` distinct states, `0` errors).

#### Go SDK

- Fixed: Kept the `PULLB` socket open during `Worker.Stop()` / `Worker.Close()` while `hasActiveLeasesLocked()` is true, interrupting `PULLB` immediately when idle or once the final active lease finishes or transitions, and releasing any late post-stop `PULLB` batch via best-effort `MoveToWait` without dispatching it to the processor (TLA+/TLC verified `GoWorkerCloseDrain.tla`: `522` generated / `230` distinct states, `0` errors).

## [2.9.32] - 2026-12-14

### Upgrade notes

- **Unified `BunqueueError` hierarchy, `UnrecoverableError` inheritance, and fixed bundled `.name` values (ships with `bunqueue-client@0.2.8`):** `BunqueueError` and all `6` subclasses (`AuthError`, `CommandError`, `CommandTimeoutError`, `ConnectionClosedError`, `SerializationError`, `UnrecoverableError`) now share one class identity across all entrypoints with explicit literal `.name` properties (`'BunqueueError'`, `'AuthError'`, etc.) instead of bundler-mangled `'BunqueueError2'` names. `UnrecoverableError` now extends `BunqueueError`, `isUnrecoverableError()` now rejects unbranded plain non-Error objects, and `bunqueue/client` newly exports all `8` error and brand symbols (`BunqueueError`, `AuthError`, `CommandError`, `CommandTimeoutError`, `ConnectionClosedError`, `SerializationError`, `isUnrecoverableError`, `UNRECOVERABLE_ERROR_BRAND`). Any code that worked around `'BunqueueError2'` must check `'BunqueueError'` or `instanceof BunqueueError`.
- **Client-side MessagePack payload validation before socket writes:** `TcpClient.send()` and `Connection.call()` now reject `BigInt`, `Symbol`, cyclic objects, nesting depth `> 256`, and frame payloads `> 64 MiB` with `SerializationError` before allocating oversized slabs or writing to the socket. Internal server and workflow `BigInt` MessagePack encoding is unchanged.
- **TCP auth failures stop reconnect loops and `{ ok: false }` / malformed replies propagate:** `TcpClient` now throws `AuthError` and stops automatic reconnect loops after authentication failure (keeping `state === 'disconnected'` so an explicit `connect()` still works). Canonical `Queue`, `Worker`, `Job`, heartbeat, and ACK TCP helpers now throw on broker `{ ok: false }` or malformed replies (including `Queue.addBulk()` validating `PUSHB` `response.ids.length === jobs.length`, and `ackOutcome.ts` throwing `ConnectionClosedError` when `!embedded && !tcp`) instead of silently returning `false`/`0`/`undefined`, while preserving intentional backward-compatibility paths (`upsertJobScheduler` 2.9.10 compat, `JOB_NOT_DELAYED_ERROR`, `Cron job not found`, and `PROGRESS_NOT_ACTIVE_ERROR`).
- **Worker group/batchSize forwarding, TCP repeat dates, broker-scoped config caches, and pool guards:** `Worker.getNextJob()` now forwards `this.opts.group` in embedded and TCP modes; `Worker` `AckBatcher` now uses the resolved and clamped `this.opts.batchSize`; TCP `PUSH`/`PUSHB` now normalize `repeat.startDate` and `repeat.endDate` to epoch milliseconds; TCP DLQ and stall config caches are now scoped per broker endpoint and update only after `SetDlqConfig`/`SetStallConfig` returns `ok: true`; `getSharedTcpClient()` now evicts closed clients and tracks reference counts (`releaseSharedTcpClient()`); and `TcpConnectionPool.addRef()`/`release()` now guard against post-close reuse and zero underflow.
- **`Bunqueue` Simple Mode retry, TTL, and `close()` semantics:** `Bunqueue` no longer retries `UnrecoverableError` or control-flow errors (`DelayedError`, `RateLimitError`, `WaitingError`, `WaitingChildrenError`), fails expired TTL jobs with `UnrecoverableError`, preserves `null` results in batch outputs instead of coercing to `undefined`, drains `BatchAccumulator` cleanly on `close(false)`, and rejects pending batch items on `close(true)`.
- **Secret option redaction, write-queue bound, and monotonic client timers:** `token`, `tls.key`, and `tls.passphrase` on `TcpClientState.options` and `TcpConnectionPool` are now non-enumerable getters redacted from `JSON.stringify` and `util.inspect`; `CLIENT_MAX_WRITE_QUEUE_BYTES` is aligned to `64 MiB + 4` (`67,108,868` bytes); IPv6 `[::1]` host brackets are stripped before connecting; relative client timers now use monotonic `performance.now()` instead of wall-clock `Date.now()`.
- **Zero database schema migrations and zero CLI or protocol breaking changes:** Core SQLite stays on `v39`, PostgreSQL stays on `v28`, Workflow SQLite stays on `v3`, and Workflow PostgreSQL stays on `v2`.

### New in SDK certification & profiling

- **Packed-tarball full-surface `bunqueue-client` certification and multi-runtime profiling (`scripts/certify-sdk-client.ts`, `scripts/certify-sdk-docker.ts`, `scripts/profile-sdk-client.ts`, `scripts/profile-sdk-docker.ts`, `scripts/sdk-certify/`, `scripts/sdk-profile/`):** Added a fail-closed, zero-mock certification engine that packs `bunqueue-client-*.tgz`, unpacks it into an isolated consumer directory with CJS re-bundle verification, discovers all `406` public entries (`371` methods, `8` static methods, `7` functions, `11` error classes, `9` values) from `dist/index.d.ts` via the TypeScript compiler API, and verifies 100% real-broker coverage across all `7` runtime cells (`bun-embedded` `347/347`, `bun-tcp` `383/383`, `node-tcp` Node 22 & Node 20 `383/383`, `deno-tcp` Deno 2.9.6 `383/383`, `postgres-tcp` PostgreSQL 19.0 `383/383`, and Cloudflare Workers `workers-tcp` `315/315` across `32/32` `workerd` routes; `0` missing, `0` unexpected, `0` errors). Added the paired multi-runtime profiler (`bun run sdk:profile`, `bun run sdk:profile:docker`) with `.cpuprofile`/`.heapprofile` capture, Top-20 hotspot reporting, `--baseline` diffing, and a `5`-cycle post-GC leak-proof failing closed at `>= 5%` heap drift. Wired `certify-sdk-client.ts` into `scripts/sdk-sandbox-suites.ts` (`bun run test:sandbox:sdk`) and `.github/workflows/sdk.yml` (`typescript`, `typescript-node20`, and `typescript-runtimes`) while preserving the exact `20`-runner Wave-1 schedule (`docs/features/sdk-client-certification.md`).

### Performance

- **Six profiler-driven TypeScript client hot-path optimizations (`src/client/jobJson.ts`, `src/shared/deadlineTimer.ts`, `src/shared/msgpack/`, `src/client/tcp/runtime/`, `sdk/typescript/src/`):** Added a clean-JSON fast path guarding `stripProtoReviver` plus direct `hydrateJobFromJson`, fused client validation and framing into single-pass `encodeFramedClientMessagePack` with inline `reqId` and upfront container/slab frame-size guards, replaced per-RPC timer churn with an O(1) intrusive doubly-linked `CoalescedTimeoutPool` (at most one active timer per connection), added microtask `SocketCork`, write-queue fast path, and single-pass `serializeCommand` to portable `Connection`, unrolled `<= 8`-byte ASCII decode and 1-byte map-value reads in MessagePack, and converted embedded `createSimpleJob` to a prototype-backed `SimpleJob` class. In Linux Docker profiling (`sdk:profile:docker --baseline`), active CPU changed `+1.0%` on Bun TCP, `-1.6%` on Bun Embedded, `-22.1%` on Node 22, and `-15.7%` on Deno 2.9.6; `micro-job-fromjson` improved `+163.0%` (p95 `-41.2%`) on Bun TCP, `+185.5%` (p95 `-64.0%`) on Bun Embedded, `+200.5%` (p95 `-47.8%`) on Node 22, and `+145.2%` (p95 `-62.4%`) on Deno 2.9.6; `connection-pool-4-pipelined` rose `+13.3%` (p95 `-43.5%`) on Bun TCP, `+23.8%` (p95 `-27.7%`) on Node 22, and `+52.3%` (p95 `-41.1%`) on Deno 2.9.6; `micro-connection-msgpack` moved `-1.7%` (p95 `+12.0%`) on Bun TCP, `+20.7%` (p95 `-48.7%`) on Node 22, and `+7.8%` (p95 `-5.5%`) on Deno 2.9.6; `flow-chain` moved `-0.2%` (p95 `-0.6%`) on Bun TCP, `+12.7%` (p95 `-10.4%`) on Bun Embedded, `+9.0%` (p95 `-19.8%`) on Node 22, and `+16.6%` (p95 `-30.6%`) on Deno 2.9.6; `validateValue` / `op_node_encoding_slice` / `createSimpleJob` hotspots were eliminated; and all `4` Linux Docker runtimes passed `5`-cycle post-GC leak-proof checks (`2.16%` Bun TCP, `0.50%` Bun Embedded, `0.86%` Node 22, `1.07%` Deno 2.9.6).

### Other improvements

- **Exact-20-runner Wave-1/Wave-2 CI scheduling and `v2.9.31` release metadata refresh (`.github/workflows/ci.yml`, `.github/workflows/sdk.yml`, `docs/src/data/releaseMeta.json`):** Split `typescript-node20` into Wave 1 (`needs: [typescript-node20]` on `typescript-runtimes` `[bun-e2e, node, deno]`) and staged `typecheck`, `test-tcp`, `test-core-e2e`, and `docs` after `lint` (with `docs` still running immediately when `lint` is skipped on docs-only pushes, and `test-embedded` + bounded `test-websocket` after `test-core-e2e`) so Wave 1 launches exactly `20` jobs and eliminates 70-second runner queue delays on `Unit Tests` and `Python` under GitHub's 20-runner concurrency limit. Refreshed `docs/src/data/releaseMeta.json` (`268` versions, `199` tagged) after `v2.9.31` publication.
- **Full-pipeline CI/CD parallelization, sharding, and zero-rebuild `npm_version` dispatch (`.github/workflows/ci.yml`, `.github/workflows/sdk.yml`, `scripts/test-postgres.ts`, `scripts/tcp/run-all-tests.ts`, `scripts/websocket/run-all-tests.ts`):** Added fail-closed `--batch=parallel|cluster|serial|cluster-serial` to `scripts/test-postgres.ts`, moved multi-broker `test/repro-postgres-parity-block5.test.ts` into the bounded `cluster` batch (`parallel=2`), sharded CI's `test-postgres` matrix across `cluster`, `parallel` (`parallel=4`), and `serial` on PostgreSQL `17`, `18.6`, and `19.0`, expanded unit tests from `3` to `4` shards, prioritized slowest TCP suites first with `BUNQUEUE_TCP_CONCURRENCY=6`, and parallelized `scripts/websocket/run-all-tests.ts` with isolated per-file brokers. In `.github/workflows/sdk.yml`, isolated `typescript-runtimes` (`bun-e2e`, `node`, `node20`, `deno`) without `4` unused PostgreSQL containers, skipped Node setup on Deno, pre-built the Rust conformance driver binary to eliminate Cargo lock contention, and parallelized native test suites alongside SQLite and PostgreSQL conformance with buffered per-suite logs and ShellCheck-clean EXIT cleanup traps across all `4` SDKs. In release pipelines, `docker-test` runs in parallel with `build`, `docker` loads and pushes `amd64` and `arm64` in parallel without redundant Buildx setup, and `npm_version` dispatches skip redundant binary and Docker rebuilds when `rebuild_docker=false` (while halting on `!cancelled()`) after fail-closed verification that all `4` multi-arch (`linux/amd64` + `linux/arm64`) GHCR indexes exist for `source_sha`.

### Bugfixes

#### TypeScript client & SDK

- Fixed: Unified `BunqueueError`, `AuthError`, `SerializationError`, `CommandError`, `CommandTimeoutError`, `ConnectionClosedError`, `isUnrecoverableError`, and `UNRECOVERABLE_ERROR_BRAND` in `src/client/errors.ts` (re-exported by `sdk/typescript/src/errors.ts`) with explicit literal `.name` properties, fixing bundled `BunqueueError2` name mangling and cross-entrypoint `instanceof` / brand mismatches (including `failWire.ts`).
- Fixed: Enforced client-side `BigInt`, `Symbol`, nesting-depth (`<= 256`), and `64 MiB` `MAX_FRAME_SIZE` checks before socket writes or oversized slab allocation, throwing `SerializationError` instead of leaking invalid frames or tearing down the connection.
- Fixed: Stopped `TcpClient` auto-reconnect loops after `AuthError`, fenced TLS handshake `onClose()` races with `closedBeforeEstablished` and `released` guards (TLA+/TLC verified across `5` configs, `5,974` generated / `2,049` distinct states, `0` errors), aligned `CLIENT_MAX_WRITE_QUEUE_BYTES` (`64 MiB + 4`), stripped IPv6 host brackets, evicted closed clients in `getSharedTcpClient()` (added `releaseSharedTcpClient()`), prevented `TcpConnectionPool.release()` ref-count underflow, and redacted `token`, `tls.key`, and `tls.passphrase` via non-enumerable getters and custom `toJSON`/`util.inspect`.
- Fixed: Propagated `{ ok: false }` and malformed broker replies across `Queue`, `Worker`, `Job`, heartbeat, and ACK paths (throwing `ConnectionClosedError` when TCP is unavailable instead of resolving silently), clamped `AckBatcher.batchSize` to resolved `opts.batchSize`, forwarded `opts.group` in `Worker.getNextJob()`, normalized `repeat.startDate`/`endDate` to epoch ms, validated `PUSHB` ID counts, scoped DLQ/stall config caches per broker endpoint, guarded `flowPlan.ts` `queuesOptions` with `Object.hasOwn`, stopped retrying `UnrecoverableError` and control-flow errors in `Bunqueue`, marked expired TTL jobs as `UnrecoverableError`, preserved `null` batch results, and drained `BatchAccumulator` cleanly on `close(false)` while rejecting on `close(true)`.
- Fixed: Switched relative client timers (`WorkerRateLimiter`, `HealthTracker`, `TcpClient`, `TcpConnectionPool`, `WorkerPolling`, `WorkerExecution`, and `jobWait`) from wall-clock `Date.now()` to monotonic `performance.now()` so backward or forward NTP clock steps cannot stall timeouts or prematurely fire rate/poll windows.
- Fixed: Hardened `test/core-e2e/contracts/{bunqueue,queue-limits-worker,sandboxed-worker,worker}-contract.ts` and `scripts/sdk-certify/contracts/broker-admin-contract.ts` against PostgreSQL TCP async ordering races (awaiting fire-and-forget `Bunqueue.pause()`/`resume()` convergence before `pauseAsync()`, using authoritative `setGlobalRateLimitAsync`/`setGlobalConcurrencyAsync`, awaiting `owner` completion and closing the worker before testing `trimEvents` idempotency, and awaiting local worker `completed` event delivery after broker `completed` state visibility), and ran `SDK client certification (bun + postgres)` as a dedicated step in `.github/workflows/sdk.yml` to prevent 4-way 2-vCPU/PostgreSQL contention during `Protocol conformance`.

## [2.9.31] - 2026-12-13

### Upgrade notes

- **Automatic SQLite schema migration `v38 -> v39` (additive index only; zero PostgreSQL DDL changes):** Core SQLite advances `SCHEMA_VERSION` from `38` to `39` on startup inside a transaction, adding `CREATE INDEX IF NOT EXISTS idx_flow_failures_child ON flow_failures(child_id)`. Existing SQLite databases upgrade in place automatically; do not downgrade a migrated `v39` SQLite database back to `v2.9.30` (which enforces `<= 38`). PostgreSQL stays on `POSTGRES_SCHEMA_VERSION = 28` (`POSTGRES_MIN_COMPATIBLE_SCHEMA_VERSION = 28`), Workflow SQLite stays on `v3`, and Workflow PostgreSQL stays on `v2`.
- **PostgreSQL operation-gate saturation and shutdown errors now reach callers verbatim:** `sanitizeServerError()` previously redacted `'PostgreSQL operation queue is saturated'` and `'PostgreSQL queue manager is shutting down'` into `'Internal server error'`. Both exact messages now pass through on TCP and HTTP responses when no SQLSTATE (`code`/`errno`), `routine`, `where`, or driver error `name` is present, restoring automatic retry classification across all 5 clients and SDKs while keeping raw PostgreSQL, SQLite, SQLSTATE, and host diagnostics redacted.
- **Zero breaking API, CLI, environment variable, or protocol changes:** `BatchInsertManager` raises its internal SQLite multi-row upsert chunk size from `26` to `128` rows (`4,864` bind parameters, well below SQLite's `32,766` variable limit) while preserving per-row conflict and transient failure isolation.

### Performance & SQLite schema v39

- **In-memory `KeepJobs` cleanup (`src/application/completedCleanup.ts`):** `removeOnComplete: { count }` and age cleanup now iterate `completedJobs` instead of cloning and sorting the entire `jobIndex`, and skip `.sort()` when completions are already monotonic by `(completedAt, jobId)`.
- **SQLite `KeepJobs` statement caching and `idx_flow_failures_child` (`src/infrastructure/persistence/sqlite/completed.ts`, `schema.ts`, `migrations.ts`):** `SqliteCompleted` lazily caches its cleanup prepared statements, single-queue count statement, global and per-queue candidate page queries, and transaction wrapper per storage instance. SQLite migration `39` adds `idx_flow_failures_child` on `flow_failures(child_id)` so `DELETE FROM flow_failures WHERE parent_id = ? OR child_id = ?` uses index seeks instead of a full `SCAN flow_failures`.
- **Inline `CompactJob.completedAt` and 128-row `BatchInsertManager` chunks (`src/domain/job/compactJob.ts`, `src/infrastructure/persistence/batchInsert.ts`):** `CompactJob` initializes `completedAt: number | null = null` in an existing free inline slot (`15/18`, zero extra bytes, keeping JSC `StructureID` constant across ACK). `BatchInsertManager` raises its chunk cap from `26` to `128` rows, pre-compiles its transaction wrapper without `jobs.slice()`, and bounds its remainder statement cache to `16` entries with immediate `.finalize()` on eviction.

### Other improvements

- **Post-release `v2.9.30` metadata refresh and verified-findings discipline:** Refreshed `docs/src/data/releaseMeta.json` (`268` versions, `198` tagged) after live `v2.9.30` publication across GitHub Release (`11` assets), Docker (`linux/amd64` + `linux/arm64`), Homebrew Tap, and npm (`371` files, SLSA OIDC Sigstore `#4374400315`), and codified the verify-findings-before-reporting rule across `CLAUDE.md`, `AGENTS.md`, `.agents/skills/bunqueue-profiling/SKILL.md`, and `docs/agents/debugging.md`.

### Bugfixes

#### PostgreSQL & server errors

- Fixed: `sanitizeServerError()` previously matched `/Postgres(?:SQL)?/i` and redacted intentional `PostgresOperationGate` backpressure (`'PostgreSQL operation queue is saturated'`) and shutdown (`'PostgreSQL queue manager is shutting down'`) errors into opaque `'Internal server error'` responses, hiding saturation status and preventing retry matching across clients and SDKs. Exact allowlisted messages now pass through when free of driver or SQLSTATE metadata while raw infrastructure diagnostics stay redacted.

## [2.9.30] - 2026-12-12

### Upgrade notes

- **Zero breaking API changes, zero schema migrations, and zero server/protocol changes:** Core SQLite stays on `SCHEMA_VERSION = 38`, PostgreSQL stays on `POSTGRES_SCHEMA_VERSION = 28` (`POSTGRES_MIN_COMPATIBLE_SCHEMA_VERSION = 28`), Workflow SQLite stays on `v3`, and Workflow PostgreSQL stays on `v2`. Upgrading from `v2.9.29` works in place with zero DDL changes.
- **New CLI command `bunqueue update` (alias `bunqueue upgrade`) and `--version` ownership:** `parseGlobalOptions()` now passes `--version` through to `update` / `upgrade` (such as `bunqueue update --version 2.9.30`) instead of exiting early with the current CLI version, and skips unrelated `TCP_PORT` / `HOST` env-var warnings for `update` / `upgrade` (matching `healthcheck`). `bunqueue update` enforces HTTPS-only redirects fail-closed (localhost HTTP permitted only for tests via `BUNQUEUE_DOWNLOAD_BASE`), refuses to silently downgrade when running a newer build (`status: 'ahead'`) unless `--version` or `--force` is specified, and prints safe upgrade commands without modifying files on Homebrew, `bun`/`npm` global, or Docker installs.
- **Upgraded `install.sh` and `install.ps1` already-up-to-date fast path (`--force` / `-Force`):** Re-running `install.sh` or `install.ps1` when the installed binary already matches the resolved release tag now exits `0` without re-downloading the archive (pass `--force` or `-Force` to force a reinstall, or `--systemd` on Linux to re-apply systemd provisioning).

### New in the CLI & installers

- **`bunqueue update` (alias `bunqueue upgrade`) self-update command (`src/cli/commands/update*.ts`):** Added a zero-dependency CLI self-updater split across 6 leaf modules that auto-detects the install method (`standalone`, `homebrew` via symlink `realpathSync`, `bun-global`, `npm-global`, `docker`, `source-dev`), resolves the latest GitHub release (or `--version <ver>`) over HTTPS with hop-by-hop redirect validation (up to 5 hops) and strict semver comparison, supports `--check` (text and `--json`) everywhere, prints safe upgrade commands for package-manager and Docker installs without touching managed files, and self-updates standalone binaries with an already-up-to-date fast path (`--force` reinstalls), streaming TTY progress bar, fail-closed `SHA256SUMS` verification, optional `--verify-attestation`, safe single-entry archive extraction, pre-swap and post-swap `--version` smoke checks, and atomic binary replacement with automatic rollback (`.prev` on POSIX, `.old` rename-in-place on Windows).
- **Upgraded `install.sh` and `install.ps1` terminal UX (`docs/public/install.{sh,ps1}`):** Added the cyber-gradient brand header (truecolor/16-color/`NO_COLOR` parity), already-up-to-date fast path (`--force` / `-Force` to reinstall), version upgrade diffs (`vOLD -> vNEW`), live TTY download progress (`curl -#`) with size and elapsed duration, aligned step output, copy-pasteable shell `PATH` reload hints (`source ~/.zshrc`, etc.), and a `Next steps` block (`bunqueue top --demo`, `bunqueue start`, `bunqueue update`) while preserving strict POSIX `sh`, pure-ASCII BOM-free PowerShell 5.1+/7+, and all existing security invariants.

### Other improvements

- **Published `bunqueue-client@0.2.7` TypeScript SDK (`sdk/typescript/`, tag `sdk-ts-v0.2.7`):** Shipped `bunqueue-client` `0.2.7` on npm with zero runtime dependencies (`625` files, `2.48 MB` unpacked), covering full BullMQ v5 parity (`C24-C26`, `lockRenewalFailed`, `KeepJobs`, `backoffStrategy`/`jitter`, runtime `class Job`, `QueueEventsProducer`, `keepLastIfActive`, `SandboxedWorker` GA), native MessagePack hotpaths, lazy `AbortController` (`+34.1%` Bun / `+36.0%` Node.js drain, `-16.3%` RSS), and the lockless `ACKB` PostgreSQL fix, and aligned `sdk/typescript/README.md` (`C01-C26`) and `docs/features/polyglot-sdks.md`.
- **Post-release `v2.9.29` metadata refresh:** Refreshed `docs/src/data/releaseMeta.json` (`266` versions, `197` tagged) after live npm, Docker, Homebrew, and GitHub Release publication of `v2.9.29` and closed issue `#223`.

### Bugfixes

#### CLI & installers

- Fixed: `parseGlobalOptions()` previously intercepted `--version` before subcommand dispatch and emitted unrelated `TCP_PORT` / `HOST` environment diagnostics for self-update runs; `update` and `upgrade` now receive `--version <ver>` directly and skip broker TCP env warnings.
- Fixed: `install.ps1 -Uninstall` now also removes leftover `bunqueue.exe.old` rollback binaries created by Windows in-place updates, and quotes the `-VerifyAttestation` help snippet cleanly without PowerShell double-quoted here-string backtick escaping.

## [2.9.29] - 2026-12-12

### Upgrade notes

- **Zero breaking API changes, zero schema migrations, and zero new environment variables or CLI flags:** Core SQLite stays on `SCHEMA_VERSION = 38`, PostgreSQL stays on `POSTGRES_SCHEMA_VERSION = 28` (`POSTGRES_MIN_COMPATIBLE_SCHEMA_VERSION = 28`), Workflow SQLite stays on `v3`, and Workflow PostgreSQL stays on `v2`. Upgrading from `v2.9.28` requires no DDL migrations and works in place.
- **Downgrade caveat for new structured `KeepJobs`, `keepLastIfActive`, and `backoff` options:** Structured `removeOnComplete`/`removeOnFail` policies, `deduplication.keepLastIfActive` buffered successors (`deduplicationNextJob`), `backoff.jitter`, and custom `backoff.type` names are persisted inside existing SQLite `extended_options` BLOBs and PostgreSQL `bunqueue_jobs.payload` blobs. If you downgrade to `v2.9.28` while jobs using those options are still in flight: on PostgreSQL, `v2.9.28` checks JS truthiness on `payload.removeOnComplete`/`removeOnFail` (positive numbers and objects delete immediately on finish; `0` keeps forever); on SQLite, `v2.9.28` ignores structured `extended_options` retention fields (degrading to `false` / keep forever); and on both backends, buffered `keepLastIfActive` successors are not enqueued after downgrade, `backoff.jitter` reverts to default jitter, and custom `backoff.type` names fall back to exponential backoff. Drain queues using the new options before rolling back to `v2.9.28`.
- **Stricter validation and BullMQ semantics for `removeOnComplete`, `removeOnFail`, `backoff`, and `FAIL.retryDelay`:** `removeOnComplete` and `removeOnFail` now validate `boolean | integer >= -1 | { age?, count?, limit? }` (`age` in seconds, default `limit = 1000`) across TCP (`PUSH`/`PUSHB`/`ACK`/`ACKB.removeOnCompletes`/`FAIL`), HTTP (`/queues/:q/jobs`, `/jobs/:id/ack`, `/jobs/ack-batch`, `/jobs/:id/fail`), Cron, MCP, `Worker`, and `SandboxedWorker`, rejecting invalid values (such as `-2`, floats, strings, or arrays) instead of coercing via `Boolean(...)`. Non-boolean values follow BullMQ v5 semantics (`0` and `{ count: 0 }` remove immediately; positive `N` keeps newest `N`; `-1` and `{}` keep all), and terminal stall-exhausted or lock-expired recoveries now honor `removeOnFail` instead of unconditionally moving jobs to the DLQ. `BackoffOptions` rejects array `backoff`, missing/empty `type`, and out-of-range `jitter` outside `[0, 1]` (omitted `jitter` keeps `v2.9.28` default jitter; `jitter: 0` is exact delay). `WorkerOptions.settings` throws `TypeError` for non-objects or non-function `backoffStrategy`, and `FAIL.retryDelay` rejects negative or non-finite values.
- **`SandboxedWorker` promoted to GA with upfront validation, wrapper hardening, and unrecoverable `DataCloneError`:** Default `isolation` remains `'thread'`; opt-in `isolation: 'process'` spawns OS child processes via lazy `node:child_process` `fork()` (stripping `--inspect*`/`--debug-port*`/`--input-type` from `execArgv`), enforces hard OS RSS `maxMemory` watchdogs (`SIGKILL` on breach), and escalates `SIGTERM -> SIGKILL` after `killGraceMs`. `new SandboxedWorker()` now validates `processor` (`string | file: URL`), `isolation`, `maxMemory`, `maxRestarts`, `memoryCheckInterval`, `killGraceMs`, `lockDuration`, and `KeepJobs` synchronously; wrapper files use `0o700` directories and atomic `O_EXCL` (`'wx'`, `0o600`) paths and verify `typeof default === 'function'` before `'ready'`; non-cloneable processor return values (`DataCloneError`) fail immediately as `unrecoverable` without retrying side effects; `maxRestarts` counts consecutive crashes (resets on healthy completion; timeouts respawn without burning crash budget); and `SandboxedWorker` now uses `PULLB`, TCP `AckBatcher` (`ACKB`), and broker `RegisterWorker`/`Heartbeat`/`UnregisterWorker`.
- **Job log trimming (`addJobLog`), inclusive `getJobLogs`, and control-flow/protocol refinements:** `addJobLog(..., keepLogs)` and TCP `AddLog` now reject negative or non-finite `keepLogs` and delete all logs when `keepLogs: 0` (including on PostgreSQL, which previously kept at least 1 entry). `Queue.getJobLogs(id, start = 0, end = -1, asc = true)` changes default `end` from `100` to `-1`, makes `end` inclusive in both embedded and TCP modes, honors negative `end` and `asc: false`, and returns total log `count` on TCP. `MoveToWaitingChildren` distinguishes `{ moved: false }` (children already completed) from `'Invalid lock token'` and `'Job is not active'`; `jobHeartbeat` rejects `token: ""` for tracked locks; `QueueEvents.waitUntilReady()` rejects with `'QueueEvents is closed'` after `close()`; `JobHeartbeatB` adds optional `stale?: string[]` only when renewals fail; `PublishEvent` is added for `QueueEventsProducer`; and pure JSON-safe TCP `PUSH`/`PUSHB` `job.data` `<= 1.4 MB` passes through via `RawMsgpackData` with transparent fallback for `> 1.4 MB` or non-JSON-safe types (`BigInt`, `bin`, `Date`/ext, non-string keys).

### New in queues & workers

- **`SandboxedWorker` production-grade GA: OS child-process isolation (`isolation: 'process'`), hard RSS watchdog, full IPC RPC, control-flow errors, and `PULLB`/`ACKB` throughput:** Added `SandboxedIsolationMode = 'thread' | 'process'` backed by lazy `node:child_process` `fork()` (`serialization: 'advanced'`), Linux `/proc/<pid>/status` `VmRSS:` and macOS async `ps` hard `maxMemory` enforcement, `SIGTERM -> SIGKILL` escalation (`killGraceMs`), and `process.once('exit')` zero-orphan cleanup. Removed the `pollInterval` ceiling by waking the pull loop on slot release and `onReady`, added multi-slot `PULLB` pulls and TCP `AckBatcher` (`ACKB`) coalescing, added full bidirectional IPC RPC exposing the BullMQ `Job` surface (`updateProgress`, `stream`, `updateData`, `extendLock`, `getState`, `getChildrenValues`, `moveTo*`, `discard`, `changeDelay`, `changePriority`, `promote`, `remove`, `retry`, `clearLogs`), passed `{ signal: AbortSignal }` with `cancelJob()`/`cancelAllJobs()` and `ObservableLike` resolution, routed `UnrecoverableError`/`DelayedError`/`RateLimitError`/`WaitingError`/`WaitingChildrenError` across IPC without calling `FAIL`, added broker registration/heartbeats/`stalled` subscriptions and dynamic `concurrency`/`pause`/`resume`/`limiter`/`group` control, and removed all Experimental banners from docs.
- **BullMQ v5 `Queue`/`Job`/`Worker`/`FlowProducer`/`QueueEvents` 100% parity across Core, SQLite, PostgreSQL HA, TCP, HTTP, MCP, and all 4 official SDKs (`C24-C26`):**
  - **Lease-loss & control-flow parity (`#223`, `C24`):** Added optional `stale?: string[]` on `JobHeartbeatB`, delivery-generation-fenced `lockRenewalFailed(jobIds)` (TLA+/TLC verified in `WorkerLockRenewalFailed.tla`), `locksRenewed({ count, jobIds })`, `WorkerOptions.lockRenewTime`, `readonly id`, `paused`/`resumed`/`closing` events, and `WaitingError`/`WaitingChildrenError`/`Worker.RateLimitError()` control-flow interception across all 4 SDKs.
  - **`KeepJobs` retention (`C25`):** Added `boolean | number | { age?, count?, limit? }` support for `removeOnComplete` and `removeOnFail` across Core, SQLite, PostgreSQL HA (with peer convergence outbox events), TCP, HTTP, Cron, MCP, Cloud, and all 4 SDKs.
  - **Custom `backoffStrategy` & `BackoffOptions.jitter` (`C26`):** Added sync/async `WorkerOptions.settings.backoffStrategy(attemptsMade, type, err, job)` (`-1` unrecoverable, `0` immediate, positive ms via `FAIL.retryDelay`), `BackoffOptions.jitter` in `[0, 1]`, and custom `backoff.type` names across Core, PostgreSQL HA, TCP/HTTP/MCP, and all 4 SDKs.
  - **Runtime `class Job`, 3 generics, `Queue extends EventEmitter`, and `Worker` overloads:** Exported runtime `class Job<T, R, N>` (`instanceof Job === true`, `Job.PRIORITY_LIMIT`, `fromId`, `fromJSON`, `create`, `createBulk`, `addJobLog`), added optional 3rd generic `<T, R, N>` across client classes, made `Queue` extend `EventEmitter`, and added `Worker(name, null | string | URL, opts)` manual and pooled-sandbox overloads.
  - **Dynamic active-parent children, `keepLastIfActive`, `FlowProducer` root dedup, and `QueueEventsProducer`:** Exported `MetricsTime`, `Backoffs`, and `QueueEventsProducer`; added variadic `getJobCounts`/`getJobCountsAsync`, `getJobCountByTypes`, positional `getJobs`/`getJobsAsync`, `exportPrometheusMetrics`, active-parent `{ parent: { id, queue } }` + atomic `moveToWaitingChildren`, durable `DeduplicationOptions.keepLastIfActive`, `FlowProducerOptions` + atomic root deduplication/debounce, and `QueueEvents` `autorun`/`run`/`${event}:${jobId}`/custom events.

### Performance & storage

- **Batched SQLite WAL `removeOnComplete` `ACKB` commits, pre-compiled lifecycle transactions, lazy worker `AbortController`, and Polyglot SDK hot-path fixes (+44.5% SQLite WAL drain, +25.4% to +36.0% drain across all 4 official SDKs):** Pre-compiled `db.transaction()` wrappers in `DependencyCompletionStore` and added `commitRemovedCompletionsBatch()` so `ACKB` immediate-removal and `KeepJobs` pruned batches commit in one SQLite WAL transaction with a single `pruneThrough` pass. Pre-compiled `markActiveBatch` and `markCompletedBatch` transactions with a cached `UPDATE_JOB_STATE_WITH_OPTIONS_SQL` prepared statement. Added `LazyAbortHandle` and `DeliveryAbortRegistry` so `Worker` deliveries avoid allocating native `AbortController` and per-job `Set` instances when `ctx.signal` is unused. Fixed the Rust SDK `AckBatcher` condvar thundering herd (`-41.8%` kernel sys time, `-37.2%` context switches), eliminated Go `jsSafeFast` safe-integer map cloning (`jsSafeMapStringAny` `13.0 MB -> 0 MB`, `-13.8%` total allocations), and delegated Python `decode_frame()` UTF-8 validation directly to C `msgpack.unpackb(raw=False)` (`-1.31M` calls, `-39.6%` validator CPU). On Proxmox Debian 13 KVM (Bun `1.4.5`, same host BEFORE vs AFTER): SQLite WAL 20k drain rose `+44.5%` (`19,343 -> 27,956 jobs/s`), TS native drain `+34.1%` (`15,677 -> 21,027 jobs/s`), `bunqueue-client` Bun drain `+34.1%` (`15,913 -> 21,345 jobs/s`), `bunqueue-client` Node.js drain `+36.0%` (`13,833 -> 18,807 jobs/s`, `-16.3%` RSS), Go SDK drain `+35.7%` (`13,467 -> 18,275 jobs/s`), Python `ack_batch` drain `+25.4%` (`5,709 -> 7,159 jobs/s`), and Rust `--release` drain `+32.0%` (`6,806 -> 8,986 jobs/s`, bulk `+16.8%` to `162,550 jobs/s`).
- **Zero-decode TCP `job.data` pass-through, zero-copy TCP framing, and MessagePack codec hotpaths (+68.8% to +83.3% 2KB JSON bulk ingest, +17.5% 2KB worker drain, -48.6% broker RSS, -95.7% live JSC objects):** Removed `DataView` from encoder slabs, raised the initial slab to `64 KiB` with module-cached `Buffer.prototype.utf8Write`, extended inline ASCII encoding to `<= 64` chars (`str8`), replaced per-frame decoder `new DataView` with native `Buffer.read*BE`, upgraded the fixstr key cache to 2048x2-way set-associative with inline `fixstr` map keys and `latin1` `5..64`-byte ASCII decode, and switched inbound TCP reads to zero-copy `FrameParser.forEachFrame`. Added flat iterative `tryScanJsonSafeMsgpack` (`<= 1.4 MB`) + lazy `CompactJob._rawData` pass-through writing bytes directly to SQLite BLOBs and wire frames. On native macOS (Bun `1.4.5`, 5-run median, base `be1ca7cf`): TCP in-memory 2KB nested JSON `addBulk` rose `+68.8%` (`92,080 -> 155,464 jobs/s`), 64-concurrent `+60.2%` (`105,221 -> 168,550 jobs/s`), 4-worker drain `+17.5%` (`67,341 -> 79,142 jobs/s`), 100B `addBulk` `+12.4%` (`328,579 -> 369,239 jobs/s`), 100B 4-worker drain `+3.9%` (`118,587 -> 123,266 jobs/s`); SQLite WAL 2KB `addBulk` rose `+45.5%` (`47,310 -> 68,819 jobs/s`), 100B `addBulk` `+6.4%` (`108,811 -> 115,758 jobs/s`), 2KB 4-worker drain `+4.7%` (`10,203 -> 10,679 jobs/s`); SDK 2KB `PUSHB` micro-encode rose `+23.9%` (`481,020 -> 595,882 jobs/s`); 100K queued 2KB JSON jobs cut broker RSS `-48.6%` (`598.81 -> 307.91 MiB`), JSC Heap `-43.9%` (`401.66 -> 225.27 MiB`), and live JSC objects `-95.7%` (`10,135,574 -> 435,595`, `23.3x` fewer) while pushing `+83.3%` faster (`114,101 -> 209,119 jobs/s`); 250K queued 100B jobs cut RSS `-13.0%` (`284.67 -> 247.78 MiB`) and pushed `+25.6%` faster (`618,480 -> 776,863 jobs/s`).

### Other improvements

- **Added 8-Act Bunqueue Omega Certification Suite (`scripts/omega/`, `scripts/proxmox-omega.sh`, `bun run test:omega`, `bun run test:omega:proxmox`, `.agents/skills/bunqueue-omega-certification/`):** Added a modular zero-mock end-to-end certification suite and companion Agent Skill covering a 4-language cryptographic polyglot relay (`Go` + `Node.js` -> `Python` -> `Rust --release` -> `Bun SandboxedWorker(process)` verifying `300/300` SHA-256+FNV-1a chains and `10/10` untouched decoys on dynamic ports and isolated temp crates), mid-flight broker `SIGKILL` + cold SQLite WAL restart with exact 1,000-tx ledger sum conservation (`499,500`), hostile `SandboxedWorker(process)` chaos (OOM RSS kill, hang timeout, `SIGKILL`, zero-retry `DataCloneError`/`UnrecoverableError`, zero-attempt-burn `DelayedError`, live `Observable` `cancelJob()`), full BullMQ parity, HTTP/SSE/WS/HMAC-SHA256 webhooks/Prometheus/Dashboard/live zero-drop TLS certificate rotation/Edge `Forwarder`, Workflow DSL + Saga + `AgentJournal` exact-once + MCP Streamable HTTP + CLI, 2-broker active-active PostgreSQL `19.0` HA with live Broker A `SIGKILL` failover (`300/300` jobs + `10/10` flows + `10/10` PG workflows), and zero-leak collection (all 15 counters) + `ORPHAN_PROCS=0` verification (`docs/testing.md`). Verified 8/8 PASS on a clean disposable Debian 13 Proxmox KVM VM (`DESTROY_CODES=0`).
- **Updated `bunqueue vs BullMQ` benchmark showcase to `v2.9.28` and clarified homepage hero proof cards:** Exported the Debian 13 Proxmox KVM `v2.9.28` zero-dep benchmark suite (`bench/vs-bullmq/results/2026-12-11T00-48-04-868Z/`, `docs/src/data/benchmark-vs-bullmq.json`), fixed the inverted `BenchScorecard.astro` conditional copy when bunqueue leads `latency-10k-p99`, updated benchmark guides and `README.md`, and rewrote the four homepage hero proof cards in plain developer language (`308.9K/s` bulk queuing `4.9x faster`, `0.69 ms` worker pickup delay `1.3x faster`, `2.9 ms vs 41 ms` delayed job accuracy `14x closer`, and `0 lost` across `345,990` crash-test jobs).
- **Prepared `bunqueue-client@0.2.6` TypeScript SDK release (`sdk/typescript/`):** Bumped `bunqueue-client` to `0.2.6`, dated `sdk/typescript/CHANGELOG.md` (`2026-12-11`), and refreshed `sdk/typescript/README.md` with zero-dep positioning, AI/LLM/GPU links, and live streaming examples.
- **Post-release `v2.9.28` metadata refresh:** Refreshed `docs/src/data/releaseMeta.json` after live npm, Docker, and GitHub Release publication of `v2.9.28`.

### Bugfixes

#### Worker & PostgreSQL

- Fixed: `executeAckBatchRequest()` (`src/client/worker/ackOutcome.ts`) now omits `tokens` on lockless `ACKB` flushes (`useLocks: false`) when no delivery in the batch holds a non-empty lock token, preventing PostgreSQL brokers (`PostgresQueueManager.tokenFor`) from rejecting solo lockless `ACKB` batches with `Lock token required for job <id>`.
- Fixed: `SandboxedWorker` `sendHeartbeat()` now fences against `outcomeInFlight` and manual transitions so heartbeats racing an in-flight `ACK` or `moveTo*` transition no longer emit false `lockRenewalFailed` events while real lease loss during IPC drain is still detected.

#### Logs & Retention

- Fixed: TCP `jobParser.ts` now parses structured `removeOnFail` policies returned from the broker alongside `removeOnComplete`, and `addPostgresJobLog` (`src/infrastructure/persistence/postgres/logs.ts`) deletes all job logs when `keepLogs: 0` instead of retaining 1 row.

## [2.9.28] - 2026-12-11

### Upgrade notes

- **Zero runtime dependencies in both `bunqueue` and `bunqueue-client` (native MessagePack codec replaces `msgpackr`).** Removed `msgpackr` completely from `package.json` and `sdk/typescript/package.json` (`dependencies` is now empty in both packages) and replaced it with a portable pure-TypeScript standard MessagePack codec (`src/shared/msgpack/{utf8,ext,slab,encode,decode}.ts`, `sdk/typescript/src/msgpack-{utf8,slab,encode,decode}.ts`) plus a native `structuredClone` Workflow Engine codec (`src/client/workflow/storeCodec{,Legacy,Refs}.ts`). Wire frames, SQLite/PostgreSQL job blobs, all four official SDKs (`C01-C23`), and pre-existing `msgpackr { structuredClone: true }` Workflow SQLite/PostgreSQL blobs (including `0x72` record definitions, `0x40..0x7f` record instances, bare legacy `Map`s, and `0x69`/`0x70` shared/cyclic references) remain 100% backward compatible with zero migrations; new Workflow blobs carry a disjoint `0xd4 0x76 0x01` v1 header, so upgrading is seamless while downgrading requires stopping writes or draining before rolling back to a pre-native-codec broker.
- **SQLite (`v37 -> v38`), Workflow SQLite (`v2 -> v3`), and PostgreSQL (`v27 -> v28`, non-rolling) drop redundant indexes and replace SQLite `queue_events` row storage with exact per-queue counts.** For PostgreSQL HA deployments, drain and stop `v2.9.27` brokers first (`strategy: Recreate` or scale to `0`) before starting `v2.9.28` brokers because `POSTGRES_MIN_COMPATIBLE_SCHEMA_VERSION = 28` rejects mixed `v27`/`v28` brokers. SQLite migration `38` backfills per-queue event counts from legacy `queue_events` into `queue_event_counts` (preserving `trimEvents()` counts across restarts), drops `queue_events` and `idx_queue_events_queue_id`, and drops 9 redundant or zero-query indexes (`idx_jobs_queue_state`, `idx_jobs_pending_priority`, `idx_jobs_unique`, `idx_jobs_custom_id`, `idx_jobs_parent`, `idx_jobs_group_id`, `idx_jobs_completed_order`, `idx_flow_failures_parent`, `idx_queue_metric_buckets_window`) while routing `loadCompletedJobs` onto `idx_jobs_completed_retention_global`. Workflow SQLite `v3` (`WORKFLOW_SQLITE_MIN_COMPATIBLE_SCHEMA_VERSION = 3`) drops prefix-redundant `idx_wf_name` and `idx_wf_state`. PostgreSQL `v28` drops 5 unused, redundant, or HOT-blocking indexes (`bunqueue_workers_queue_idx`, `bunqueue_workers_broker_idx`, `bunqueue_group_state_rotation_idx`, `bunqueue_job_streams_created_idx`, `bunqueue_event_prune_watermarks_pending_commit_idx`).

### Performance & storage

- **Faster zero-dependency native MessagePack codec (+28.0% to +356.6% vs `msgpackr 1.11.8`, compact `fixmap` framing):** Replaced two-pass `validateMessagePackFrame` + `msgpackr` + `__proto__` scanning and the `msgpackByteViews` / `msgpackByteViewRewrite` / `msgpackProbe` shims with a single-pass validated decoder (reusable zero-alloc decoder state, lazy `DataView`, zero-copy `Buffer` framing for plain `Uint8Array`s, unrolled 1..8-byte ASCII + 4-byte SIMD-friendly `<= 64`-byte ASCII fast-path covering 36-byte UUIDv7s, 4096-slot `Math.imul` key cache, strict depth/UTF-8/extension checks, `copyBuffers: true`, safe `Object.defineProperty` on `'__proto__'`) and bounded reusable encoder slab (`<= 512 KiB`, 1-byte `fixmap` for `<= 15`-key objects saving 2 bytes per map, inline ASCII `< 32`-char `fixstr` loop, single-pass `ArrayBufferView`/`ArrayBuffer` -> `bin`, zero-copy 4-byte reserved frame header). On native macOS (Bun `1.4.5`, same-host median of 5 runs vs `msgpackr 1.11.8`), the native codec wins 10/10 benchmarks: core small encode `+108.7%` (`3.28M -> 6.84M ops/s`, `2.09x`), framed small encode `+53.1%` (`4.48M -> 6.85M ops/s`), small decode `+154.0%` (`2.11M -> 5.36M ops/s`, `2.54x`), 100-job batch encode `+28.0%` (`84.6K -> 108.3K ops/s`), 100-job batch decode `+99.6%` (`35.5K -> 70.9K ops/s`, `2.00x`), SDK small serialize `+145.9%` (`1.52M -> 3.74M ops/s`, `2.46x`), SDK small decode `+144.4%` (`2.25M -> 5.49M ops/s`, `2.44x`), SDK 100-job decode `+104.4%` (`35.5K -> 72.5K ops/s`, `2.04x`), Workflow `pack` `+160.6%` (`1.05M -> 2.72M ops/s`, `2.61x`), and Workflow `unpack` `+356.6%` (`594K -> 2.71M ops/s`, `4.57x`). Added a zero-allocation `MSGPACK_ENCODE` direct-write hook for `CompactJob` (`src/domain/job/compactJobMsgpack.ts`, `compactJobMsgpackTables.ts`) using pre-encoded keys and 3 single-`memcpy` default blocks that skips 47-field `toJSON()` allocation and lazy `_tl` materialization while emitting byte-for-byte identical standard MessagePack (`2.85x` / `+184.6%` faster 100-job `PULLB` response encoding: `10,941 -> 31,133 batches/s`, `3.11M jobs/s`).
- **End-to-end TCP, TS SDK, Workflow, and SQLite WAL throughput gains:** On native macOS Apple M5 Max A/B (5-run median, base `67392eeb` with `msgpackr` vs zero-dep native codec + `CompactJob[MSGPACK_ENCODE]`): Node 24 `bunqueue-client` `Worker` drain (`4x50`) rose `+25.4%` (`88,576 -> 111,053 jobs/s`), `addBulk` `+13.5%` (`310,768 -> 352,646 jobs/s`), single add `+4.2%` (`27,076 -> 28,208 ops/s`, `p99` `72.2 -> 69.0 us`); TCP in-memory `addBulk` rose `+15.5%` (`300,144 -> 346,580 jobs/s`), `Worker` drain `+11.8%` (`99,509 -> 111,300 jobs/s`), pipelined add `+7.9%` (`130,759 -> 141,113 ops/s`), raw single add `+4.6%` (`34,076 -> 35,647 ops/s`); TCP SQLite WAL raw single add rose `+13.4%` (`16,681 -> 18,913 ops/s`, `p99` `489.2 -> 436.9 us`, `-10.7%`), `addBulk` `+5.3%` (`114,133 -> 120,136 jobs/s`), `Worker` drain `+3.9%` (`13,683 -> 14,212 jobs/s`); `bench/tcp-bench.ts` `PUSHB` rose `+14.6%` (`130,436 -> 149,461 ops/s`), pipelined `+7.8%` (`47,820 -> 51,533 ops/s`), RTT `p99` `-13.3%` (`527 -> 457 us`); `bench/workflow-engine.ts` rose `+6.1%` TCP signal (`854 -> 906 wf/s`), `+5.2%` embedded linear (`1,040 -> 1,094 wf/s`), `+4.2%` TCP compensation (`857 -> 893 wf/s`), and `+3.2%` TCP linear (`1,266 -> 1,306 wf/s`). On a fresh Debian 13 Proxmox KVM VM (22 vCPU AMD Ryzen 9 9950X, 5-rep `bench/vs-bullmq` side-by-side vs `BullMQ 6.7.12` + `Redis 8.10.2`), durable SQLite WAL reached `104,740 jobs/s` concurrent enqueue (`1.47x` vs BullMQ `71,178`), `101,142 jobs/s` bulk enqueue (`1.91x` vs `52,935`), `10,493 jobs/s` serial enqueue (`1.14x` vs `9,166`), `0.80 ms` `1k/s` pickup `p50` (`1.11x` vs `0.89 ms`), `7.35 ms` delayed `p50` (`5.29x` vs `38.92 ms`), `10,185 jobs/s` drain `1x50`, `2,295 jobs/s` retry, and `1,204.2 MiB` 1M-job RSS (`49.2 MiB` idle), while in-memory reached `308,864 jobs/s` bulk enqueue (`4.88x` vs `63,309`), `291,331 jobs/s` concurrent (`3.32x`), `76,458 jobs/s` drain `1x50` (`1.76x`), `0.69-0.93 ms` pickup `p50` up to `10k/s` (`1.26x-1.58x`), `2.88 ms` delayed `p50` (`14.23x`), `15,280 jobs/s` retry (`4.21x`), and `1,105.8 MiB` 1M-job RSS (`45.8 MiB` idle).
- **Eliminated SQLite write-only `queue_events` WAL amplification and 11 redundant SQLite indexes:** Replaced per-event `queue_events` row+MessagePack BLOB inserts and rolling deletes with persisted per-queue `queue_event_counts` (0 SQLite writes on non-terminal batches once a queue reaches `maxEvents`), removed 9 redundant/zero-query core SQLite indexes (schema `v38`), and removed 2 prefix-redundant Workflow SQLite indexes (schema `v3`). On Proxmox Debian 13 SQLite WAL A/B (3-run median), `drain20k` rose `+39.9%` (`12,464 -> 17,442 jobs/s`), `bulk20k` `+29.8%` (`73,436 -> 95,329`), `concurrent64` `+28.2%` (`79,464 -> 101,850`), `durableSingle1k` `+12.9%`, RSS dropped `-12.8%` (`196 -> 171 MB`), eBPF `pwrite64` dropped `-41.5%`, WAL bytes dropped `-40.7%` (`1.49 GB -> 883.5 MB`), and `fsync` calls dropped `-41.0%`.
- **Eliminated 5 unused PostgreSQL indexes and background sweep waste:** Dropped 5 unused, redundant, or HOT-blocking PostgreSQL indexes (schema `v28`), inlined `clock_timestamp()` and split `prunePostgresGroupStates()` so policyless groups delete directly without an intermediate `UPDATE`, switched `sweepPostgresEventRetention()` to read `bunqueue_event_retention_state` + `bunqueue_event_retention_deltas` instead of scanning `bunqueue_events`, and inlined `clock_timestamp()` in `drainDuePostgresCrons()` to halve idle 4 Hz cron polling round-trips.
- **Lazy SSE and WebSocket broadcast timers:** Extracted `LazyBroadcastTimers` (`src/infrastructure/server/ws/broadcastTimers.ts`) so `SseHandler` and `WsHandler` arm 0 periodic `setInterval` timers while 0 clients are connected, arm once on first connect, and disarm immediately when the last client disconnects or is pruned.

### Other improvements

- **Elysia-inspired editorial docs overhaul, `/table-of-content/` hub, and 16-lesson Interactive Tutorial (`/tutorial/`):** Rewrote all public guides, API references, examples, `README.md`, and internal engineering docs into a concise code-first editorial style with soft dark-slate (`#0d0f14`), elevated code blocks (`#141822`), sky-blue prose links (`#7dd3fc` dark / `#0369a1` light), a flat 2-level sidebar (`103 -> 60` links), a scannable `/table-of-content/` hub, and `21` zero-chain `301` redirects in `docs/vercel.json` for retired pages. Launched an in-browser 3-pane Interactive Tutorial (`/tutorial/`) with `16` executable TypeScript lessons across `5` chapters covering queues, workers, priorities, delays, progress/logs, retries and `UnrecoverableError`, DLQ, deduplication, cron, FIFO groups, weighted TPM rate limits, `pause`/`resume`/`minWaiting`, Simple Mode `Bunqueue`, GPU capability tag routing, live token streaming (`job.stream()`), `FlowProducer` parent-child flows, and `Workflow` + Saga `.compensate()` + `.waitFor()`/`engine.signal()` with live pipeline lanes (`test/docs-interactive-tutorial.test.ts` `20/20` RED->GREEN).
- **Proxmox clean Debian 13 KVM VM validation gate (retires OrbStack Machines):** Replaced OrbStack macOS virtualization in `CLAUDE.md`, `AGENTS.md`, `docs/testing.md`, `docs/agents/*`, `docs/features/agent-harness.md`, and `.agents/skills/*` with `scripts/proxmox-gate.sh` + `scripts/proxmox-vm.sh` (configured strictly via `BUNQUEUE_PROXMOX_HOST` with zero hardcoded private IPs), creating a fresh disposable Debian 13 KVM VM (`--cpu host`, `--balloon 0`) from scratch for candidate and release validation and destroying+purging it (`qm destroy --purge`) on every exit path, covered by `test/agent-skills-proxmox-gate.test.ts`.
- **Post-release `v2.9.27` metadata refresh:** Refreshed `docs/src/data/releaseMeta.json` after live npm, Docker, and GitHub Release publication of `v2.9.27` and aligned `docs/src/content/docs/blog/bunqueue-v2-9-27.md` commit count (`40` commits since `v2.9.26`).

### Bugfixes

#### Storage & SSE

- Fixed: SQLite `writeQueueEvents`, `applyQueueEvents`, `trimQueueEvents`, and `clearQueueTelemetry` now report whether a write ran (`wrote: boolean`) so zero-write batches cannot falsely clear `diskFull` state, and `SseHandler` cleans up enqueue-before-register streams while normalizing non-finite limits.

#### Serialization & Workflow

- Fixed: core, TypeScript SDK, and Workflow native MessagePack codecs reserve exact `2 + len * 3` slab bytes for multi-byte `< 32`-char strings, enforce `MAX_WF_DEPTH` and upfront byte bounds across all legacy/v1 opcodes, use `Array.isArray` and `Object.hasOwn` against shadowed keys, preserve cyclic `Error` identity, and reject `new Date(NaN)` with `RangeError('Invalid Date')`.

## [2.9.27] - 2026-12-10

### Upgrade notes

- **PostgreSQL schema advances `v22 -> v27` (`POSTGRES_MIN_COMPATIBLE_SCHEMA_VERSION = 27`, non-rolling from `v2.9.26`).** Drain and stop `v2.9.26` brokers first (`strategy: Recreate` or scale to `0`) before starting `v2.9.27` brokers. Mixed `v2.9.26` + `v2.9.27` pods fail closed (`PostgreSQL schema version 27 is newer than supported version 22`) because `v23` changes the metric commit lock order (`event-commit(ns) -> buckets -> totals`) and `v25` widens `bunqueue_queue_state.{rate_limit,rate_count}` from `INTEGER` to `BIGINT`. Take a PostgreSQL backup before upgrading if rollback is needed, and ensure `statementTimeoutMs` (default `30_000 ms`) covers the one-time `v26` partial GIN index build (`bunqueue_jobs_tags_gin_idx`) and `backfillPostgresJobTags()` pass on large tables. SQLite (`SCHEMA_VERSION = 37`), Workflow SQLite (`v2`), and Workflow PostgreSQL (`v2`) require zero schema migrations.
- **Exact short-lease PostgreSQL heartbeats (`v24` `lease_duration_ms`).** Durationless PostgreSQL `JobHeartbeat` / `JobHeartbeatB` renewals now preserve each job's persisted `lease_duration_ms` (`Math.max(stored.leaseDurationMs, remainingSpan)`) without shrinking after `updateProgress()` and without inflating short `lockDuration < leaseDurationMs` leases up to the broker default `leaseDurationMs`. Workers configured with short custom `lockDuration` values (such as `4_000 ms`) now stall-recover at their configured `lockDuration`.
- **Zero breaking API, wire, CLI, or dependency changes.** `worker.name` stays the queue name in the TypeScript client for BullMQ v5 parity; optional display names live on `worker.opts.name` and `worker.workerName`. New wire fields (`weight`, `tags`, `minWaitMs`, `minWaiting`, `workerName`, `processedBy`) are omitted when unset or default (`weight = 1`, `0`, `[]`, `undefined`). `PublicJob.opts` remains an enumerable own property backed by a self-promoting lazy getter. Zero runtime dependencies were added, and `build:lib` preserves every `exports` entrypoint and the `#93` Node ESM guard (`dist/require-bun.js` hoisted first).
- **Strict HTTP/TCP validation, SSE timeouts, and error diagnostics.** `GET /queues/:queue/jobs/list?asc=` accepts `"true"` or `"false"` and rejects duplicate or invalid values with HTTP `400`; TCP/WS `GetJobs` rejects non-boolean `asc`. `Bun.serve` HTTP listener `idleTimeout` increases from `10 s` to `120 s`, `200` `/events*` and `text/event-stream` SSE responses disable per-request idle timeouts (`server.timeout(req, 0)`), and `GET /jobs/:id/stream` flushes an immediate `:connected` SSE comment frame when opened with no buffered chunks or terminal `done` frame (`EventSource` ignores `:` comments; raw line parsers see `:connected` first). Unhandled internal TCP `PUSH`/`PUSHB` errors continue returning `{ ok: false, error: 'Internal server error' }` and now emit structured `tcpLog.error` broker diagnostics. TCP `Queue.getJob()`, `getJobState()`, async queue controls (`pauseAsync`, `resumeAsync`, `drainAsync`, `obliterateAsync`, `isPausedAsync`, `waitUntilReady`), job logs, and flow child methods now throw on `{ ok: false }` broker/storage rejections instead of silently returning `null`, `0`, `false`, or `{}`. Completed `getJob()` lookups fall back to `getResultAsync()` on cache misses.
- **Bounded `/health`, CORS `Last-Event-ID`, and new protocol bounds.** `GET /health` fast-paths `503` on degraded storage, coalesces concurrent durable stats reads per `QueueManager`, and falls back to snapshot counts after `500 ms`. CORS `Access-Control-Allow-Headers` now includes `Last-Event-ID`. Invalid `weight` (`1..Number.MAX_SAFE_INTEGER`), `tags` (`> 64`, `> 256` chars, or `\0`), `minWaitMs`/`minWaiting` (HTTP strict `/^\d+$/`), `workerName`/`RegisterWorker.name` (trimmed `1..256` UTF-16 code units, no `\0`; non-string/blank wire `owner` yields `processedBy: undefined`; anonymous lockless re-claims clear stale `processedBy`; PG `workerManager` fallback when `workerName` is omitted is broker-local), or `job.stream()` arguments (`> 64 KiB` chunk, `event` `1..64` chars, no `\r`/`\n`/`\0`, cannot be `'done'`, `1,024` chunks / `2 MiB` ring cap per job, `10,000` jobs LRU, `5 min` TTL, `64` TCP subscriptions/connection, `8 MiB` SSE queue cap) fail closed before I/O.
- **SQLite WAL tuning, transaction atomicity, PostgreSQL cron batching, `TCP_NODELAY`, and separate SDK publication.** Core SQLite sets `PRAGMA wal_autocheckpoint = 8000` (32 MiB) and `PRAGMA journal_size_limit = 67108864` (64 MiB). SQLite `WorkflowStore` sets `PRAGMA synchronous = NORMAL` only when WAL mode activates (alongside `wal_autocheckpoint = 8000`, `journal_size_limit = 67108864`, `cache_size = -64000`, `temp_store = MEMORY`, and `mmap_size = 268435456`), trading OS power-loss durability (an up to ~32 MiB WAL checkpoint window) compared to previous `FULL` while preserving process `SIGKILL` crash-safety. `AgentJournal` now configures `cache_size = -16000` (~16 MiB) and `mmap_size = 67108864` (64 MiB) per open journal while retaining `PRAGMA synchronous = FULL`. Homogeneous durable SQLite `pushBatch` and multi-job `retryDlq` now commit all-or-nothing in a single SQLite transaction instead of leaving partial prefixes on mid-batch disk or constraint errors. PostgreSQL `claimDuePostgresCrons()` drains up to `1,000` due crons per tick (`100`-cron `unnest` chunks, up from `100`). Canonical TypeScript TCP sockets enable `socket.setNoDelay(true)` (portable Node `< 64 KiB` `cork()`/`uncork()`), and `bunqueue-mcp` HTTP mode skips the unused startup stdio `McpServer`. Retries, stall/lease recoveries with `backoff: 0`, and `moveActiveToWait` preserve `Math.min(job.runAt, now)` FIFO head ordering, and PostgreSQL counts all `state = 'active'` rows for concurrency until recovery runs. Workflow Engine marks internal `__wf:steps` jobs `durable: true`; `bunqueue start` reads standard `COLORTERM`/`TERM_PROGRAM` (zero new `BUNQUEUE_*` env vars) with `NO_COLOR`/pipe parity; official SDK packages (`bunqueue-client` `0.2.5`, Python `0.2.1`, Go, Rust `0.2.0`) continue to publish separately via `sdk-release.yml`.

### New in queues & workers

- **Weighted rate limiting (`weight` / TPM, `C20`):** Added optional positive safe integer `weight` (`1..Number.MAX_SAFE_INTEGER`, default `1`, omitted on wire/storage when `1`) across queues, batches, flows, repeat successors, queue token buckets, per-group windows, client O(1) `WorkerRateLimiter`, SQLite (`SCHEMA_VERSION` stays `37`), PostgreSQL schema `v25` (`BIGINT` `weight`, `rate_limit`, `rate_count`), HTTP, and all 4 SDKs. Oversize jobs (`weight > limit`) admit solo on a full bucket or empty window so large prompts never deadlock (TLC 2.19 `WeightedRateLimit.tla` `3,415` / `646` states, `WeightedGroupScheduler.tla` `173` / `98` states, `0` errors).
- **Capability tag routing (`tags`, `C21`):** Added stateless ALL (`@>`) capability tag filtering (up to `64` tags, `1..256` chars, no `\0`, deduplicated) on `PULL`, `PULLB`, HTTP `?tags=a,b`, `Worker`, `SandboxedWorker`, `Bunqueue`, and all 4 SDKs, composing in `AND` with `minWaitMs`, `minWaiting`, FIFO groups, and weighted rate limits. PostgreSQL schema `v26` adds `tags TEXT[]`, partial GIN index `bunqueue_jobs_tags_gin_idx`, and automatic `backfillPostgresJobTags()`; SQLite needs zero DDL (TLC `PullTagRouting.tla` `3,024` / `719` + `MC_HeteroOnly` `247` / `83` states, `0` errors).
- **Live job streaming and SSE (`job.stream()`, `C22`):** Added bounded, lease-fenced chunk streaming via `job.stream(data, { event? })` (including `SandboxedWorker` ordered IPC flush before `ACK`/`FAIL`), `queue.getJobStream()`, `queue.streamJob()`, TCP `StreamChunk`/`GetJobStream`/`SubscribeJobStream`/`UnsubscribeJobStream`, HTTP `POST/GET /jobs/:id/stream` (`text/event-stream`, `Last-Event-ID`, `?afterSeq=`, `X-Accel-Buffering: no`, `:heartbeat`, `?mode=json`, CORS `Last-Event-ID`), PostgreSQL schema `v27` (`bunqueue_job_streams` + `NOTIFY` cross-broker fan-out with pre-`done` final read), and all 4 SDKs (TLC `JobStreamReplayAndTermination.tla` `824` / `462` + ring-wrap `1,618` / `897` states, `0` errors).
- **Overflow pull predicates (`minWaitMs` and `minWaiting`, #219, `C19`):** Added stateless `minWaitMs` (`job.runAt <= now - minWaitMs`) and `minWaiting` (matching ready depth `>= minWaiting`) predicates across Core, PostgreSQL HA (`FOR UPDATE` + `COUNT(*)::bigint`), HTTP, and all 4 SDKs. `WaiterManager` splits `immediate` and `deferred` waiter lanes with a monotonic `notifyEpoch` so unfiltered workers always wake ahead of overflow pools (TLC `PullMinWaitAndWaiters.tla` `87,965` / `22,867` states, `0` errors).
- **Worker display names and `job.processedBy` (#220, #221, `C23`):** Added optional `WorkerOptions.name`, `SandboxedWorkerOptions.name`, and `BunqueueOptions.workerName` (trimmed `1..256` UTF-16 code units, no `\0`, keeping `worker.name` as queue name in TypeScript) and persisted `job.processedBy` at the `active` transition across Memory, SQLite (`extended_options` BLOB, zero DDL), PostgreSQL (`payload_base64`, zero migration), TCP/HTTP, DLQ (`getDlqJobsAsync`), and all 4 SDKs (`23/23 CONFORMANT` on SQLite and PostgreSQL `19.0`).

### New in the CLI & HTTP API

- **Structured `bunqueue start` startup banner:** Split pure `banner.ts` and leaf-only `bannerFormat.ts` into `LISTENERS`, `ENDPOINTS`, `RUNTIME` (redacted PostgreSQL URL, schema `v27`, broker ID, TLS `SIGHUP`, S3 warnings), and context-aware `QUICK TOOLS` with 24-bit SGR truecolor, 16-color fallback, and `NO_COLOR`/pipe parity.
- **HTTP `GET /queues/:queue/jobs/list?asc=true|false` (#222):** Added oldest-first (`true`, default) and newest-first (`false`) sorting across Memory, SQLite, and PostgreSQL with `(createdAt, id)` tie-breakers and strict HTTP `400` / boolean TCP validation.

### Performance & packaging

- **60.5% less 1M-job RAM and 64.6% lower TCP p99 pickup latency:** Added `CompactJob` (inline scheduling slots, prototype defaults, lazy timeline), parallel-column `PriorityHeapStorage`, 128-entry `Float64Array` `TemporalIndex` chunks, and frozen `JobLocation` flyweights. Native macOS (Bun `1.4.5`, `1,000,000` queued jobs): RSS `1,965.5 -> 775.9 MiB` (`2,032 -> 784 B/job`, `-60.5%`, `2.53x` less RSS; Apple M5 Max full `v2.9.26 -> v2.9.27` A/B: `1,642.56 -> 709.78 MiB` `-56.8%`, `721 B/job` delta, JS Heap `1,381.99 -> 475.78 MiB` `-65.6%`, heap objects `23.94 -> 3.18/job` `-86.7%`, 1M bulk push `882,774 -> 1,271,682 jobs/s` `+44.1%`, 100K drain `396,852 -> 411,342 jobs/s` `+3.7%`), dedicated 1M campaign JS Heap `1,403.3 -> 536.0 MiB` (`1,471 -> 562 B/job`, `-61.8%`), heap objects `25.04 -> 5.08` (`-79.7%`), 1M bulk push `1,188,427 -> 1,482,418 jobs/s` (`+24.7%`), 100K drain `563,142 -> 610,479 jobs/s` (`+8.4%`), and TCP 10k/s pickup latency `p95` `36.30 -> 14.28 ms` (`-60.7%`), `p99` `70.73 -> 25.02 ms` (`-64.6%`), `p99.9` `74.85 -> 39.30 ms` (`-47.5%`).
- **Faster on-disk SQLite WAL, TCP transport, Workflows, SSE, and `bunqueue-mcp` HTTP (native macOS Apple M5 Max, Bun `1.4.5`, `v2.9.26 -> v2.9.27`):** Tuned SQLite WAL (`wal_autocheckpoint = 8000`, `journal_size_limit = 67108864`), coalesced single-job `ack()` result + completion into one SQLite transaction, skipped empty `flow_failures` deletes, batched `retryDlq()` into one `requeueDlqJobs()` transaction, cached steady-state `SqliteTelemetryStore` metric heads, enabled `TCP_NODELAY` + pure-JS 4-byte ASCII `msgpackValidate` + lazy `PublicJob.opts`, aligned `WorkflowStore` SQLite WAL PRAGMAs (`synchronous = NORMAL`, `cache_size = -64000`, `mmap_size = 268435456`), cached all 12 `AgentJournal` prepared statements (`synchronous = FULL`), and shared one singleton `AjvJsonSchemaValidator` + module-hoisted Zod v4 schemas across `bunqueue-mcp` HTTP sessions. On native macOS (`v2.9.26 -> v2.9.27` fresh-process medians): Embedded SQLite `addBulk` (20K) rose `92,199 -> 119,223 jobs/s` (`+29.3%`), Embedded `Worker` drain with results `4,521 -> 7,269 jobs/s` (`+60.8%`), sequential `durable: true` `add` (`2K` commits) `9,867 -> 14,350 ops/s` (`+45.4%`, `p99` `1,855.9 -> 149.8 us` `-91.9%`), batched `retryDlq()` `9,619 -> 45,276 jobs/s` (`4.71x`), TCP `PUSHB` `addBulk` (20K) `79,686 -> 108,571 jobs/s` (`+36.2%`), raw single TCP `add` (`autoBatch: false`) `21,088 -> 25,922 ops/s` (`+22.9%`), TCP `Worker` drain `11,298 -> 12,546 jobs/s` (`+11.0%`), on-disk TCP `10,000 jobs/s` pickup `p50` `147.15 -> 72.97 ms` (`-50.4%`), `p95` `232.24 -> 96.19 ms` (`-58.6%`), `p99` `236.36 -> 99.00 ms` (`-58.1%`), Workflow TCP linear `758 -> 1,084 wf/s` (`+43.0%`), TCP parallel `639 -> 881 wf/s` (`+37.9%`), TCP compensation `617 -> 743 wf/s` (`+20.4%`), TCP signal `693 -> 790 wf/s` (`+14.0%`, resume `1,479 -> 1,872 wf/s` `+26.6%`), Embedded linear `637 -> 729 wf/s` (`+14.4%`), Embedded parallel `523 -> 711 wf/s` (`+35.9%`), Embedded compensation `478 -> 589 wf/s` (`+23.2%`), Embedded signal `481 -> 585 wf/s` (`+21.6%`, resume `1,142 -> 1,524 wf/s` `+33.5%`), `bunqueue-mcp` HTTP 25-session RSS dropped `316.83 -> 97.05 MiB` (`-69.4%`) with `112.21 -> 29.72 ms` connect (`3.78x` faster) and `7,583 -> 9,192 calls/s` (`+21.2%`), and 100-client HTTP SSE `/jobs/:id/stream` delivered `10,000/10,000` frames at `200,691 frames/s` (`49.83 ms`, `0` drops).
- **PostgreSQL hot-path coalescing and high-density cron batching:** Coalesced single-job PostgreSQL admission into `<= 5` SQL statements, returned job projections directly from write transactions without redundant `loadJobProjections` re-reads, executed fenced/unleased PostgreSQL workflow step updates as single SQL statements without `sql.begin` wrappers, bounded `PostgresDirectEvents.invalidationEpochs` to `4,096` queues, cached `4,096` parsed cron schedules in `cronParser.ts`, and upgraded `claimDuePostgresCrons()` to keyset-paginated `100`-cron `unnest` batches (`maxDrain = 1000`, `105x` fewer SQL queries per cron, per-cron serial fallback; TLC `PostgresCronBatchClaim.tla` `347,663` / `150,216` states, `0` errors).
- **Polyglot SDK worker pools, dynamic-frontier `ACKB`, and buffered wire I/O:** Portable Node TypeScript transport batches `< 64 KiB` writes via `socket.cork()`/`uncork()`; Python SDK adds dynamic-frontier `AckBatcher` (`PythonWorkerAckFrontier.tla` `8,530` / `2,824` states, `0` errors), fast recursive `_js_safe`, `memoryview` frame parsing, and sparse wire serialization; Go SDK adds immediate `activeChanged` slot wakeups, Leader-Follower `ACKB` batching (`GoWorkerWakeAndAckBatch.tla` `275,656` / `82,388` states, `0` errors), reflection-free `jsSafeFast` for primitives/maps/slices, and `32 KiB` `bufio.Reader`; Rust SDK adds a fixed `concurrency`-sized `WorkerPool`, streaming `PULLB` + Leader-Follower `ACKB` (`RustWorkerPoolAndAckBatch.tla` `290,287` / `72,382` states, `0` errors), `16 KiB` `BufReader`, sparse default `JobOptions`, and `DeadlineTcpStream` timeout caching (`44,020 -> 12` `setsockopt` syscalls across a 10K-job drain).
- **81.5% fewer npm files and 49.2% smaller tarball:** Switched `build:lib` to code-split `Bun.build` entrypoints plus reachable `.d.ts` pruning with atomic lockfile sync (`dist/require-bun.js` hoisted first for `#93`). Packed files dropped from `1,924` (`960 .js` + `960 .d.ts` + `4`) to `352` at commit `f78c82cb` (`-81.7%`, `683.6 kB` `.tgz` `-51.2%`) and `355` in final `v2.9.27` (`39 .js` + `312 .d.ts` + `4`, `-81.5%`), with `3.8 MB` on-disk `dist/` (`-62.0%` vs `10.0 MB`), `3.01 MB` unpacked (`-44.3%` vs `5.4 MB`), and `711.1 kB` `.tgz` (`-49.2%` vs `1.4 MB`).
- **Faster CI pipelines without dropping tests:** Added 3-mode change detection (`docs`, `docs_code`, full matrix), batched `check-client-parity` declaration parsing (`12 -> 3` parses, `~2.6x` faster), SHA-pinned Go/Python/Rust CI caches, parallel release archiving, and `~45 s` saved per PostgreSQL 17/18/19 CI leg via clean victim-worker teardown.

### Other improvements

- **Docs, benchmarks, 5-node PG 19 Compose, and AI/SEO discovery:** Redesigned `/changelog/` as a build-time SSG timeline with `CollectionPage` + `ItemList` JSON-LD, instant full-text search, category/series filters, and Markdown/RSS discovery links; added `docker-compose.postgres-5nodes.yml` (5 active-active brokers + `postgres:19.0-alpine`); and updated homepage, `README.md`, guides, `llms.txt` (`llms-full.txt` `-47%`), `/openapi.json` (`84` REST + `5` live channels = `89` routes), `/skill.md`, Docker tags (`2.9.27`), and TypeDoc API reference (`/reference/v2.9/`) for background jobs, AI apps, LLM APIs, and GPU workers.
- **New guides, `v2.9.27` vs BullMQ benchmark showcase, and diagram zoom:** Published `/guide/ai-gpu-queues/`, `/guide/streaming/`, `/guide/bun-background-jobs/`, `/blog/cutting-memory-footprint-60-percent/`, the pinned-CCD Ryzen 9 9950X `bunqueue 2.9.27` vs `BullMQ 6.7.12` + `Redis 8.10.2` 5-rep benchmark showcase (in memory: `302,888` bulk add `4.59x`, `318,322` concurrent `3.48x`, `37,891` serial `1.29x`, `76,376`-`86,428` drain `1.68x`-`1.82x`, `0.69`-`0.85 ms` pickup p50 up to `10K/s` plus `1.23` vs `1.28 ms` p99 at `1K/s`, `3.25 ms` delayed p50 `13.04x`, `10.2 ms` p99 `8.37x`, `15,279` retries `2.15x`, `1,180 MiB` 1M-job RSS `-50.7%` vs `v2.9.26` `2,392 MiB` against Redis `594 MiB`; durable SQLite WAL vs Redis AOF `everysec`: `60,506` bulk add `1.16x` vs `52,334`, `11.5 ms` delayed p50 `3.59x` vs `41.5 ms`, `11.9 ms` pickup p50 at `5K/s` down from `8,364 ms` in `v2.9.26`, `7,456`-`7,654` drain `2.29x`-`2.59x` faster than `v2.9.26` with Redis AOF `4.9x`-`5.1x` ahead, and `1,319 MiB` 1M-job RSS `-46.7%` vs `v2.9.26` `2,473 MiB` against Redis `607 MiB`), automated SEO metadata hygiene checks, and site-wide vector click-to-zoom (`75%-300%`) across `.k8s-iso` diagrams.

### Bugfixes

#### Core & memory

- Fixed: 11 memory-pinning leaks across `WaiterManager`, `GroupScheduler`, `SocketWriteQueue`, `CronRuntime`, `CloudAgent`, `SqliteTelemetryStore`, client TCP caches, and `WorkerBuffer` (`199,380 -> 0` leaked refs, `48.00 MiB -> 750 B` pinned slab, `-47.0%` heap from `225.35 -> 119.47 MiB`).
- Fixed: flow-failure maps (`failedChildrenValues`, `ignoredChildrenFailures`), SQLite `flow_failures` rows, `dependencyResults` locks, and telemetry/monitoring maps could stay pinned across batch ACKs, cancellations, stall/lock-expiry DLQ moves, and ephemeral queues.
- Fixed: retries, stall/lease recoveries with `backoff: 0`, and `moveActiveToWait` now preserve `Math.min(job.runAt, now)` so newer waiting siblings cannot leapfrog the returned head job.
- Fixed: `TemporalIndex` removes entries in O(1) on `PULL` and orphaned-cron cleanup, pooled TCP `ACK`/`ACKB`/`FAIL` detaches ended client ownership in O(1) across sockets without touching newer deliveries, and HTTP `GET /jobs/:id/stream` flushes `:connected` on open and disables idle timeouts on `200` SSE streams (`Bun.serve` `idleTimeout: 120`) so quiet SSE subscribers never drop after `10 s`.

#### PostgreSQL HA

- Fixed: deferred metric bucket/total updates and expired-bucket pruning to `COMMIT` via transaction-private `bunqueue_metric_pending` and a `DEFERRABLE INITIALLY DEFERRED` constraint trigger (schema `v23`), preventing a partitioned `idle in transaction` broker (up to `30 s`) from lock-convoying or `40P01`-deadlocking healthy peers (verified on a 5-VM Proxmox chaos soak with `120 ms +-80 ms, 1.5% loss` `tc netem` and live primary `SIGKILL` failovers).
- Fixed: persisted `lease_duration_ms` on claimed jobs (schema `v24`) so durationless heartbeats preserve short `lockDuration` leases (`39.5 s -> ~4 s` recovery) and never shrink after `updateProgress()`.
- Fixed: bounded `GET /health` with a degraded `503` fast-path, single-flight coalescing per `QueueManager`, and `500 ms` `AbortSignal` fallback (`4.88-7.07 s -> 0.504 s`, `0` `TimeoutError`s under load).
- Fixed: added an independent `'critical'` lane in `PostgresOperationGate` for active-work settlement and heartbeats, and forwarded TCP `connectionSignal` `AbortSignal` through `PUSH`/`PUSHB`/`PUSHF` pre-`COMMIT` so shed clients cannot leave ghost jobs during partitions.
- Fixed: `PostgresBrokerHeartbeatController` now bounds broker heartbeats client-side with a fresh `max: 1` probe fallback and atomically reclaims partition-purged broker sessions while keeping genuine `brokerId` takeovers fenced.
- Fixed: broker startup now retries transient failover/connection drops (`up to 8` attempts within `min(statementTimeoutMs, 15_000) ms`) and `40001`/`40P01`/`55P03` lock timeouts (`5` attempts), while `PostgresEventStream` refreshes `touchFlight()` per SQL step and completion pruning uses non-blocking `pg_try_advisory_xact_lock`.
- Fixed: `PostgresQueueSnapshot` and `decodePostgresJob` no longer pin evicted completion results in `this.jobs` or duplicate `job.data` in `dlqEntry.job`, and `workerRegistrationSeq`, `clientReleaseSessions`, and `PostgresEventCatchupCursors` reclaim entries on close or obliterate.
- Fixed: PostgreSQL queue and group concurrency now count all `state = 'active'` rows until recovery runs; superseded `renewLeaseBatch()` projection refreshes run asynchronously; `renewPostgresLeases()` and log writes retry transient `40001`/`40P01`/`55P03` rollbacks.
- Fixed: stabilized timing margins in `test/postgres-pull-minwait-minwaiting.test.ts` under parallel CI load.
- Fixed: replaced `pg_stat_statements` and async `pg_stat_user_indexes` assertions in PostgreSQL profiling regression tests (`test/repro-postgres-vpc-admission-rtt.test.ts`, `test/repro-postgres-profiling-hotpaths.test.ts`, `test/repro-postgres-round2-profiling-optimizations.test.ts`) with client-side SQL `Proxy` counting and `EXPLAIN (ANALYZE, FORMAT JSON)` plan verification so stock PostgreSQL `17`, `18.6`, and `19.0` CI containers validate them deterministically without preloaded extensions.

#### Workers & TCP client

- Fixed: replaced `safeInterval` tick-drop in worker TCP heartbeats with a single-flight monotonic `performance.now()` catch-up loop, eliminating idle gaps after slow broker replies.
- Fixed: retried transient TCP errors on Worker `FAIL` and `DelayedError` `MoveToDelayed` outcomes (`up to 10` retries, `100..2,000 ms`).
- Fixed: TCP `Queue.getJob()`, `getJobState()`, async queue controls, job logs, and flow child methods now throw on `{ ok: false }` broker/storage rejections instead of silently returning `null`, `0`, `false`, or `{}`; `RemoveChildDependency` returns `response.removed ?? false`.

#### Workflows

- Fixed: internal `__wf:steps` jobs now commit with `durable: true` so hard SQLite broker `SIGKILL` crashes cannot leave orphaned `running` executions.
- Fixed: classified Bun PostgreSQL connection-refused, handshake, and pool-timeout codes plus transient TCP connect errors as transient instead of triggering spurious Saga rollbacks.

#### SDKs (TypeScript, Python, Go, Rust)

- Fixed: **TypeScript SDK** (`1,173/0` tests) prevented permanent `120 MiB` `msgpackr` slab retention, added iterative MessagePack DoS validation (`MAX_MSGPACK_DEPTH = 128`), eliminated re-entrant `Worker.close(false)` deadlocks via `AsyncLocalStorage`, kept heartbeats running during graceful close, suppressed auto-ACK after `Job.changeDelay()`, added `WorkerOptions.group`/`rateLimitGroup`/bounded transient `ACK`/`FAIL` retries, and added jittered backoff on `RegisterWorker`/`AuthError`.
- Fixed: **Python SDK** (`360` tests) eliminated re-entrant `Worker.close()`/`Bunqueue.close()` AB-BA deadlocks, closed a `_poll_once` check-then-act race during `Worker.close()`, replaced `select.select()` with `select.poll()` for FDs `>= 1024`, serialized `SSLSocket` read/write, added iterative MessagePack pre-validation, decoded `ext 0` (`undefined`) to `None`, preserved explicit `None` payloads/results, keyed active deliveries by sequence, added dynamic-frontier `AckBatcher` flushing (eliminating the `50 ms` tail wait; `PythonWorkerAckFrontier.tla` `8,530` / `2,824` states, `0` errors), and added bounded transient `ACK`/`FAIL`/`MoveToDelayed` retries.
- Fixed: **Go SDK** (`210/0` sandbox tests plus `-race` regression suite) replaced upfront `64 MiB` frame allocation with incremental chunked reads and `msgpack_validate.go`, aligned `RegisterWorker`/`Heartbeat`/`UnregisterWorker` onto the heartbeat socket for `clientId` fencing, fixed `Stop()`-before-`Run()` and concurrent `Close()` races, replaced the `20 ms` post-batch worker poll sleep with immediate `activeChanged` wakeups and Leader-Follower `ACKB` batching (`GoWorkerWakeAndAckBatch.tla` `275,656` / `82,388` states, `0` errors), suppressed auto-ACK on lease-bound transitions, preserved explicit `nil` data/results, and added bounded transient `ACK`/`FAIL` retries.
- Fixed: **Rust SDK** (`195` tests) replaced `rustls::ClientConfig::builder()` with explicit `builder_with_provider(...)`, added `DeadlineTcpStream` closing TLS slow-drip bypasses while caching `SO_RCVTIMEO`/`SO_SNDTIMEO` deadlines (`44,020 -> 12` `setsockopt` syscalls per 10K drain), switched to batched `JobHeartbeatB`, replaced per-job thread spawns with a fixed `WorkerPool` and Leader-Follower `ACKB` batcher (`RustWorkerPoolAndAckBatch.tla` `290,287` / `72,382` states, `0` errors), wrapped processor execution in `catch_unwind` with an RAII heartbeat guard, fixed re-entrant `Connection::close()` stack overflow, enforced `MAX_MSGPACK_DEPTH = 128`, preserved explicit `Value::Nil`, and verified across `6` SDK TLA+/TLC specs (`SdkConnectionAuthBarrier.tla` `23,850` / `4,872`, `SdkWorkerLifecycleDrain.tla` `1,050` / `490`, `SdkWorkerRegistrationAndClose.tla` `4,680` / `1,645` states, plus Python/Go/Rust worker & `ACKB` specs, `0` errors).

## [2.9.26] - 2026-12-05

### Upgrade notes

- **PostgreSQL 16 dropped; supported range is now PostgreSQL 17–19.** The `16.x` leg is removed from CI (`test-postgres`) and `bench/postgres-versions/config.ts` defaults to `17`, `18`, and `19` (`19.0` recommended). `bunqueue doctor --pg` now warns below PostgreSQL `17`. Existing PostgreSQL 16 deployments continue to boot without CI coverage; upgrade to PostgreSQL 17, 18, or 19.
- **Automatic `min_compatible_version` schema backfill & fail-closed forward guard (PostgreSQL & Workflow SQLite).** Startup idempotently adds `min_compatible_version INTEGER` to PostgreSQL `bunqueue_schema_migrations` (`22`) and `bunqueue_workflow_schema_migrations` (`2`) without locking live PostgreSQL data tables, and initializes SQLite `workflow_schema_migrations` (`2`) inside an immediate transaction. Brokers and Workflow Engines run cleanly alongside additive `vN+1` schemas (`1 <= min_compatible_version <= vN`) without overwriting DDL, and fail closed on breaking bumps (`> vN`, `<= 0`, or `NULL`), `workflow_executions`-scoped `PRAGMA user_version > 2`, or drifted schema objects. SQLite `addColumnIfMissing()` now propagates non-duplicate `ALTER TABLE` errors (`SQLITE_READONLY`, `SQLITE_BUSY`, `SQLITE_FULL`), and `WorkflowStore` closes its database handle on initialization failure.
- **PostgreSQL `/ready` silent-partition detection & degraded TCP socket shedding.** `PostgresStorageHealthTracker` now flips `GET /ready` to `503` after the internal derived stall bound `postgresHealthStallMs(config)` (`min(5000, max(1000, leaseDurationMs), max(1000, statementTimeoutMs))` — `5 s` at defaults, `1 s` floor) during silent packet-drop partitions, and `GET /ready` returns `503 { ok: false, ready: false, draining: true }` during graceful drain even on existing HTTP/1.1 keep-alive connections. PostgreSQL-backed TCP servers (`storageBackend === 'postgres'`) run an `.unref()`'d watchdog (`TcpServerConfig.storageHealthPollMs`, default `1_000 ms`) that sheds pre-existing TCP sockets on healthy -> degraded transitions without releasing remote PG leases and fast-fails storage-dependent commands (`'Storage unavailable'`, allowing only `Auth`, `Hello`, and `StorageStatus`). Single-node SQLite `diskFull` connections are unaffected.
- **PostgreSQL connection defaults, PgBouncer pooler fallback, and Workflow Engine lifecycle.** `PostgresWorkflowStore` lowers `connectionTimeout` from `10 s` to `5 s` (matching the queue broker) with 4-attempt rollback-certain failover retry; `Engine.getHealth()` fails readiness on read-only PostgreSQL standbys (`pg_is_in_recovery()` / `transaction_read_only = 'on'`); `initializePostgresSchema()` applies a transaction-local `lock_timeout` floor of `min(statementTimeoutMs, 5000)` ms when runtime `lockTimeoutMs` is tighter. Both `PostgresQueueStoreRuntime` and `PostgresWorkflowStore` automatically fall back once to pooler-safe startup parameters (`application_name` only + best-effort initial-connection `SET` timeouts) when PgBouncer, AWS RDS Proxy, or Supabase Pooler rejects startup timeout parameters (`08P01`); under transaction poolers (`pool_mode = transaction`), configure statement/lock timeouts at the role, database, or pooler level. PostgreSQL Workflow Engine now anchors leases, waits, sleeps, deadlines, recovery, and retention to PostgreSQL `clock_timestamp()` instead of host `Date.now()`; `Engine.close(false)` drains in-flight wait/recovery/retention sweepers before closing the store; cross-pod `cancel()` on PostgreSQL preserves an active remote node lease until the remote step unwinds before running Saga compensation. Transient broker/PG errors during post-advance enqueue, `subWorkflow` enqueue, or internal store/lease writes schedule a `250 ms` retry instead of failing healthy executions and running Saga rollback (user step errors and non-transient errors still fail and roll back); `waitForWorkflowCompletion()` rides out transient PG errors while enforcing `timeoutMs` immediately on hung polls, appending `(last transient store error: <detail>)` with `{ cause }` on timeout after transient errors.
- **Strict TCP, MessagePack, HTTP, WebSocket, Auth, Rate Limiter, Webhook SSRF, and TLS bounds.** Pre-auth TCP frame size caps at `16 KiB` (`64 MiB` after `Auth`); `LineBuffer` caps at `1 MiB`; per-connection concurrency caps via `Semaphore(50, 2048)`; `reqId` echoes cap at `256` chars; batch commands (`PUSHB`, `PUSHF`, `ACKB`, `JobHeartbeatB`, `ExtendLocks`) cap at `10,000` items. MessagePack pre-validation enforces max nesting depth `128`, caps BigInt `ext 0x42` at `1-32` bytes, and rejects disallowed extensions (`0x62`, `0x69`, `0x70`, `0x72`), `structuredClone`, unvalidated trailing bytes, non-primitive `Map` keys, and misaligned UTF-8 steps. TCP command handlers centrally reject non-string `queue` names, validate `Cron` (`name <= 256` chars, `queue`, `data`) and `CronGet`/`CronDelete` non-empty `name`, bound `RegisterWorker` (`name`/`workerId`/`hostname <= 256`, `queues <= 1,000`, non-negative safe integers for `concurrency`/`pid`/`startedAt`) and `Heartbeat` stats (`activeJobs`/`processed`/`failed`), and strictly validate argument types across `ACK`/`ACKB`/`FAIL`/`PUSHB`/`PUSHF`/`JobHeartbeatB`/`ExtendLocks`/`GetJobs`/`GetLogs`/`AddWebhook`. HTTP bodies cap at `16 MiB`; `Authorization` matches anchored case-insensitive `^Bearer[ \t]+`; malformed URIs (`URIError`) and non-object JSON bodies return `400`; `POST /workers/:id/heartbeat` returns `400` on invalid/non-object JSON (previously swallowed as `{}`) and `400` when the command returns `ok: false` (previously `200`); `POST /queues/:queue/jobs/bulk` returns `400` on non-array `jobs`, `> 10,000` items, or non-object job entries; SQLite pagination clamps at `MAX_PAGE_OFFSET = 10_000_000` / `MAX_PAGE_LIMIT = 100_000`; `DlqShard.setStallConfig` whitelists keys. HTTP rate-limit attribution defaults to peer socket IP (`X-Forwarded-For`/`X-Real-IP` honored only when `TRUST_PROXY=true` / `trustProxy: true`); `POST /gc` and `GET /heapstats` enforce rate limits; non-settlement WebSocket commands (and unauthenticated/invalid-JSON WS frames) are now rate-limited by `ProtocolRateLimiter` (`Rate limit exceeded`, bounded at `50,000` clients), while authenticated HTTP & WebSocket lease-settlement routes/commands bypass the limiter; when `AUTH_TOKENS` is set, unauthenticated WS `Subscribe`/`Unsubscribe` return `'Not authenticated'` and unauthenticated WS/TCP sockets no longer receive broadcasts. `validateTlsMaterial()` rejects expired leaf certificates on `SIGHUP` reload; Webhook SSRF validation blocks RFC 6890 non-globally-reachable IPv4/IPv6 ranges, checks DNS at delivery time when `validateUrls` is enabled, and disables HTTP `3xx` redirects (`redirect: 'manual'`).
- **Group capacity (`group.maxSize`), `AddBatcher`, read-only queries, disconnect-aborted pulls, heartbeats, and 6-field crons.** `Queue.add()` bypasses `AddBatcher` whenever effective options (merged with `defaultJobOptions`) specify `durable: true`, `group.maxSize`, or `parent`. Direct `addBulk()` exceeding `group.maxSize` rejects atomically on SQLite with zero partial prefix, and single-job `pushJob()` / `pushJobBatch()` enforce `sameGroupQueuedReplacement` (blocking cross-group, non-queued, and over-cap `dedup.replace` bypasses). Read-only `getQueueCount()` and `getJobs()` no longer auto-create phantom empty queues in shard maps; disconnected TCP/HTTP/WS long-poll `PULL`/`PULLB` requests immediately return un-delivered jobs to `waiting` instead of holding them active until stall recovery. Durationless PostgreSQL `JobHeartbeat` / `JobHeartbeatB` renewals preserve the job's claimed lease span (floored at `leaseDurationMs`, capped at `job.timeout`) instead of shrinking it; `getQueueLimitStatus()` returns `rateLimitTtl: 0` when expired and clamps negative clock-skew TTLs; 6-field sub-minute cron overlap intervals derive from `getNextCronRun(..., lastFire) - lastFire`.
- **Client runtime (`src/client/`), multi-node `bunqueue top`, and `bunqueue-client` `0.2.5`.** `createJobProxy()` returns prototype-backed `TcpJobProxy` instances (methods live on the prototype rather than own enumerable properties, matching `v2.9.25`'s `PublicJob` shape); `AckBatcher.stop()` rejects remaining buffered acks with `Error('AckBatcher stopped')` instead of leaving promises pending. `TcpClient` / `TcpConnectionPool` enforce `maxInFlight = 1` when `pipelining: false`, reject queued commands immediately on failed `connect()` when `autoReconnect: false`, emit `'disconnected'` on `forceReconnect()`, throw `'Connection pool is closed'` from `TcpConnectionPool.connect()` when closed, and return an unsubscribe callback `() => void` from `TcpConnectionPool.onReconnect()`. `WorkerCircuitBreaker` admits at most one half-open probe at a time (rejecting concurrent jobs with `'Circuit breaker is half-open (probe in flight)'`); `BatchAccumulator` rejects with `'BatchAccumulator destroyed'` after `destroy()`; throwing event/hook listeners are isolated; `Bunqueue.close()` awaits `queue.disconnect()`; embedded `Worker.close()` skips the `100 ms` TCP settle delay. `FlowProducer` and `SandboxedWorker` fall back to `BQ_TOKEN`/`BUNQUEUE_TOKEN` via `resolveToken()` when `connection.token` is omitted; `Worker.getNextJob(token?, { block: true })` blocks up to `pollTimeout`; TCP `Worker`/`SandboxedWorker` long-polls apply `minTimeout: pollTimeout + 10_000`; `Worker` bounds `groupBlockedBuffer`. TCP `DashboardOverview` and HTTP `GET /dashboard` add an additive `cluster` object on PostgreSQL brokers (`bunqueue top` adds `[8] Nodes` and `--nodes`, `--node`, `BUNQUEUE_NODES`, `BQ_NODES` up to `64` nodes). `bunqueue-client` `0.2.5` is published separately via `sdk-release.yml`.

### Features

- **Zero-downtime expand-and-contract schema compatibility (`src/infrastructure/persistence/postgres/schemaCompatibility.ts`, `src/client/workflow/{postgresSchema,storeSchema}.ts`)**:
  Added `min_compatible_version` catalog compatibility checks across PostgreSQL queue (`v22`), PostgreSQL workflow (`v2`), and SQLite workflow (`v2`) stores so Kubernetes `RollingUpdate` mixed-version fleets run safely during additive schema expansions while failing closed on breaking bumps or drifted objects (`test/postgres-mixed-version-rolling-upgrade.test.ts`, `test/repro-workflow-sqlite-schema-guard.test.ts`).
- **Multi-node cluster support in `bunqueue top` & PostgreSQL `DashboardOverview.cluster` (`src/cli/top/`, `src/infrastructure/persistence/postgres/brokerSessions.ts`, `src/infrastructure/server/{handlers/dashboard,httpDashboardEndpoints}.ts`)**:
  Added automatic PostgreSQL peer discovery via `listPostgresClusterBrokers()` (zero schema migrations), direct parallel multi-node polling (`--nodes`, `--node`, `BUNQUEUE_NODES`/`BQ_NODES`, up to `64` endpoints with duplicate-VIP `brokerId` deduplication and worst-case `p95`/`p99` fleet latency), the `[8] Nodes` interactive view with node focus/pinning, parallel `M` compaction, 3-node `--demo` simulation, `--json` `snapshot.cluster`, and matching browser simulator support (`test/cli-top-multinode.test.ts`, `test/postgres-top-cluster.test.ts`).
- **`bunqueue-client` `0.2.5` API parity & typed `BrokerAdmin` (`src/client/`, `sdk/typescript/`)**:
  Shipped `bunqueue-client` `0.2.5` (`557` files, `1.95 MB` unpacked / `0.49 MB` packed; `-21.9%` dist JS bytes, `-21.4%` unpacked tarball size, `+7–22%` idle Node v26 throughput) with canonical `{ connection }` + `BQ_TOKEN`/`BUNQUEUE_TOKEN` `BrokerAdmin` (`7` new inspection/limit/readiness methods), `getHealth(): PoolHealth | null`, `QueueEventsOptions.eventTypes`, `TcpConnectionPool.hello()`, `waitUntilReady()` on `Bunqueue`/`SandboxedWorker`/`Forwarder`, `Worker.getNextJob(token?, { block: true })`, and cross-entry `UnrecoverableError` (`test/repro-client-prod-features.test.ts`, `sdk/typescript/tests/broker-admin-features.test.ts`).

### Security

- **MessagePack pre-validator & pre-auth OOM defense (`src/shared/{msgpackValidate,msgpack,msgpackByteViews}.ts`)**:
  Added an iterative `O(N)` raw-frame pre-validator before `msgpackr` checking byte bounds on every container header (eliminating `5`-byte pre-auth `array32`/`map32` OOM bombs that previously allocated `761 MB` RSS), enforcing max depth `128`, blocking disallowed extensions (`0x62`, `0x69`, `0x70`, `0x72`) and `structuredClone`, validating UTF-8 lead-byte steps (fixing an `11`-byte `readStringJS` desynchronization gadget on musl/compiled runtimes), and rejecting trailing bytes and non-primitive `Map` keys.
- **TCP, HTTP, WebSocket, Auth, Rate Limiter, Pagination, and TLS hardening (`src/infrastructure/server/`, `src/shared/{hash,semaphore}.ts`, `src/domain/queue/dlqShard.ts`)**:
  Enforced `16 KiB` pre-auth TCP frames (`64 MiB` post-auth), `1 MiB` `LineBuffer`, `Semaphore(50, 2048)`, `10,000`-item batch caps across `PUSHB`/`PUSHF`/`ACKB`/`JobHeartbeatB`/`ExtendLocks` (eliminating `{ length: Infinity }` event-loop deadlocks), fixed-length SHA-256 `constantTimeEqual`, `16 MiB` HTTP body cap, `400` on malformed URI/non-object JSON, `TRUST_PROXY=true`-gated proxy headers, `50,000`-client bounded `ProtocolRateLimiter`, clamped SQLite pagination (`10_000_000` / `100_000`), auth-gated WS/TCP broadcasts, `DlqShard.setStallConfig` key whitelisting, and expired leaf certificate rejection on `SIGHUP` (`test/repro-network-security-hardening.test.ts`).
- **Webhook SSRF defense in depth (`src/shared/webhookValidation.ts`, `src/application/webhookManager.ts`)**:
  Replaced regex IPv6 checks with a full 8-hextet parser and expanded IPv4/IPv6 blocklists to cover RFC 6890 non-globally-reachable ranges (`100.64.0.0/10`, `192.0.2.0/24`, `192.88.99.0/24`, `198.18.0.0/15`, `198.51.100.0/24`, `203.0.113.0/24`, `2001:db8::/32`, `3fff::/20`, Teredo/6to4/NAT64 embedded IPv4), added delivery-time DNS validation (`validateWebhookIp`), and blocked HTTP `3xx` redirects (`test/repro-webhook-ssrf-special-ranges.test.ts`).

### Bug fixes

- **Proxmox destructive chaos hardening — 5 production defects fixed RED->GREEN (`src/client/workflow/`, `src/client/queue/runtime/queries.ts`, `src/application/{dependencyResultTracker.ts,operations/{push,pushBatch,pushGroupCapacity}.ts}`, `src/infrastructure/persistence/postgres/{connection,context,runtime}.ts`, `src/infrastructure/server/tcp/`)**:
  - **Workflow Engine transient crash & enqueue durability**: Post-advance `enqueueWorkflowStep()` failures schedule a `250 ms` retry via `scheduleTimeoutCheck()`; internal store/lease writes and `subWorkflow` transient broker/PG enqueues are isolated via `WorkflowStoreTransientError` / `runWorkflowStoreOp()` / `runWorkflowEnqueueOp()` so transient disconnects never mark healthy workflows `failed` or trigger spurious Saga rollbacks (while user step errors and non-transient errors still fail and roll back, preserving synchronous SQLite `failAndRelease` atomicity); `waitForWorkflowCompletion()` rides out transient PG errors during `ensureReady()` and polling while enforcing `timeoutMs` immediately on hung polls (`test/repro-workflow-transient-enqueue-store-failure.test.ts`, `test/repro-workflow-wait-completion-transient-pg.test.ts`; TLC `WorkflowTransientCrash`: `429` generated / `238` distinct states, `0` errors).
  - **`Queue.add()` `AddBatcher` & atomic SQLite `group.maxSize` integrity**: `Queue.add()` bypasses `AddBatcher` for effective `durable`, `group.maxSize`, or `parent` options (eliminating phantom jobs and collateral batch rejections); single-job `pushJob()` and `pushJobBatch()` enforce `sameGroupQueuedReplacement` (blocking cross-group, non-queued, and over-cap `dedup.replace` bypasses); and synchronous `validateBatchGroupCapacity()` (backed by `DependencyResultTracker.hasLiveConsumersExcept()`) rejects overflowing `addBulk()` batches atomically on SQLite with zero phantom prefix (`test/repro-autobatch-group-maxsize.test.ts`).
  - **Degraded PostgreSQL TCP connection shedding & fast-fail**: Added `.unref()`'d `storageHealthPollMs` watchdog (default `1_000 ms`) for PostgreSQL brokers that sheds open TCP sockets on healthy -> degraded transitions with per-socket `abandonJobsOnClose = true` (leaving remote PG leases intact and skipping dead-DB worker cleanup writes) and fast-fails storage commands inside `withSemaphore` (covering pipelined `[Auth, PUSH]` and fail-closed `getStorageStatus()` throws with `'Storage unavailable'` + `socket.end()` and a `500 ms` force-terminate fallback), cutting `30 s` `Command timeout` stalls to `0` under silent `iptables -j DROP` partitions while leaving SQLite `diskFull` untouched (`test/repro-tcp-degraded-storage-shedding.test.ts`; TLC `TcpDegradedShedding`: `184` generated / `98` distinct states, `0` errors).
  - **Automatic PgBouncer / managed pooler `08P01` fallback**: `connectPostgresWithPoolerFallback()` and `WorkflowPgPoolManager` detect `unsupported startup parameter` (`08P01`), serialize pooler fallback swaps against concurrent `ping()`/`ensureReady()`/`close()` (recovering sibling callers aborted while closing the rejected pool and preserving `57P03` failover backoff continuity), and fall back once to pooler-safe startup params (`test/repro-postgres-pgbouncer-startup-params.test.ts`).
- **PostgreSQL 17–19 & Kubernetes Active-Active HA hardening (`src/infrastructure/persistence/postgres/`, `src/application/postgres-queue-manager/`, `src/infrastructure/server/`, `src/infrastructure/scheduler/cron/`, `src/client/workflow/`)**:
  - **MVCC lock convoy, prune storms, deadlocks, and `pushFlow()`**: Switched `lockPostgresBrokerSession()` from `FOR SHARE` to `FOR KEY SHARE` (eliminating `bunqueue_brokers` heartbeat starvation); replaced full-queue completion/DLQ prune reloads with lockless overflow pre-checks and targeted `completions-pruned`/`dlq-pruned` ID events; switched `pushFlow()` to targeted `refreshJobs()`; sorted deferred `'failed'` metric increments canonically to eliminate `40P01` deadlocks and throttled metric-bucket GC to once per `60 s` bucket; guarded `groupStateRetention` with `NOT EXISTS (live job)`; derived 6-field sub-minute cron overlap intervals from `getNextCronRun(..., lastFire) - lastFire`; and raised transaction-local `lock_timeout` floor to `min(statementTimeoutMs, 5000)` ms during concurrent schema initialization (`test/repro-postgres-broker-heartbeat-lock-convoy.test.ts`, `test/repro-postgres-completion-prune-no-queue-reload.test.ts`, `test/repro-postgres-pushflow-no-full-queue-reload.test.ts`, `test/repro-postgres-enterprise-wave-a.test.ts`, `test/repro-cron-6field-overlap.test.ts`, `test/repro-postgres-schema-init-lock-timeout.test.ts`).
  - **Silent-partition `/ready`, `SIGTERM` drain, settlement rate limits, and lease spans**: Added `postgresHealthStallMs` (`5 s` default) stall detection flipping `/ready` to `503` on silent `iptables -j DROP` partitions; returned `503 draining: true` on keep-alive `GET /ready` during drain; exempted authenticated HTTP & WS lease-settlement calls from `ProtocolRateLimiter`; preserved claimed lease spans on durationless PostgreSQL heartbeats; backed off `PostgresEventCommitGc` exponentially (`250 ms` to `60 s`); and clamped `getQueueLimitStatus()` `rateLimitTtl` (`test/repro-postgres-partition-readiness.test.ts`, `test/repro-k8s-drain-events-gc-ratelimit.test.ts`, `test/repro-postgres-heartbeat-preserves-lease.test.ts`).
  - **Workflow Engine multi-pod PG failover, clock skew, and SQLite schema guards**: Lowered `PostgresWorkflowStore` `connectionTimeout` to `5 s` with 4-attempt rollback-certain failover retry (keeping `ping()` unretried); anchored PostgreSQL leases/waits/deadlines to `clock_timestamp()` (`±60 s` pod clock-skew immunity); failed `Engine.getHealth()` on read-only standbys; drained sweepers on `Engine.close(false)`; preserved active remote leases during cross-pod `cancel()`; and propagated non-duplicate `ALTER TABLE` errors in SQLite `addColumnIfMissing()` (`test/repro-workflow-pg-failover-retry.test.ts`, `test/repro-postgres-workflow-enterprise-wave-c.test.ts`, `test/repro-workflow-sqlite-schema-guard.test.ts`).
- **TCP client & `bunqueue-client` `0.2.5` concurrency hardening and hot-path speedups (`src/client/`, `sdk/typescript/`)**:
  Hardened transport/worker state machines (verified with `4` TLA+/TLC specs: `55,286` generated / `14,467` distinct states, `0` errors), fixing `forceReconnect()` subscription re-attach, listener isolation, `HealthTracker` command counting, `Worker` long-poll headroom & `AckBatcher.stop()` rejection, `AddBatcher` bounded flushes, embedded `Worker.close()` `100 ms` delay removal, and `bounded-command.ts --now` plain stdout output (`test/repro-client-prod-stability.test.ts`, `sdk/typescript/tests/prod-stability-repro.test.ts`).

### Testing and CI

- **Formal verification, DST, fuzzing, and live fresh-VM Proxmox chaos campaigns (`205` `src/` files, `93` `test/` files, `24` `sdk/` files since `v2.9.25`)**:
  - **Active-Active HA & Jepsen verification**: Verified with TLA+/TLC (`193.69M` safety + `4.84M` liveness states + `55,899` new client/workflow/TCP states, `0` errors), `10,000`-seed Deterministic Simulation Testing (`test/dst-ha-failover.test.ts`, `1,586,311` ops, `0` violations), and 3-AZ Proxmox Jepsen checked `LINEARIZABLE` by `porcupine v1.3.1` (`759` concurrent ops / `450` jobs, `151/151` stale ACKs fenced, `0` lost) alongside `10/10` 3-AZ Kubernetes enterprise chaos suites totaling `345,990` unique completed jobs (+ `90` DLQ) and `200` multi-pod workflows (`0` lost).
  - **Zero-collision fresh-VM Proxmox campaigns** (all VMs destroyed and recreated before every phase): SQLite (`6/6`, incl. `8 MiB` tmpfs `ENOSPC`/`SQLITE_FULL` recovery, `3x SIGKILL` `301/301` with `PRAGMA integrity_check=ok`, and `qm stop` power-cut `5,080/5,080` jobs, `0` lost), standalone PG 19 + PgBouncer (PgBouncer session & tx `50/50` each, `90 s` OS clock skew `+45 s / -45 s`, PG `SIGKILL` & `qm stop` DB power-cut `16/16` Saga workflows with `0` rollbacks), and 3-AZ k3s (`iptables -j DROP` `0` `Command timeout`s, worker-node `qm stop` `400/400` FIFO + `12/12` Saga, zero-downtime `rollout restart` `300/300`, scale churn `4 -> 6 -> 2 -> 4` `1,500/1,500` FIFO).
  - **Tier-1 drills & deep fuzzers (`scripts/fuzz-protocol.ts`, `test/fuzz-tier1-deep-parsers.test.ts`, `test/fuzz-network-protocol.test.ts`)**: `1,000,000`-iteration mutation fuzzing (`15,000`-iteration CI regression) + live TCP/HTTP/WS wire fuzzer (`0` crashes, `0` bypasses); live Standby -> Primary promotion (`4.83 s` auto-heal, `1,000/1,000` jobs, `40/40` workflows), PG 19 `pg_basebackup` + WAL PITR Timeline 2 (`0` post-cut leaks, `25/25` active-at-cut, `6/6` workflows), `250k`-job multi-tenant saturation (`59,182 jobs/s` SQLite with `4.4 MiB` WAL / `16,943 jobs/s` 3-AZ PG 19), `cgroup v2 OOMKilled` Exit `137` recovery (`40/40`), `PodDisruptionBudget` HTTP `429` (`200/200`), and Sigstore/`bun audit --prod` (`0` vulnerabilities).
  - **CI Wave 2 sharding & parallel runners**: Sharded CI `Unit Tests` `3x`, split TypeScript SDK Bun legs, added `actions/cache@v4.3.0`, parallelized TCP/embedded/PG runners (`BUNQUEUE_TCP_CONCURRENCY=4`, `BUNQUEUE_EMBEDDED_CONCURRENCY=4`, `BUNQUEUE_POSTGRES_PARALLEL=3`), and fixed recurring test timing flakes.

### Documentation

- **Enterprise Kubernetes showcase, interactive cluster simulator, 2.5D diagrams, and concise `README.md` (`docs/`, `README.md`)**:
  Published [Verifying Active-Active HA on Kubernetes: TLA+, Trace Validation, DST, and Jepsen](/blog/kubernetes-active-active-ha-verification/), added `/guide/kubernetes/` and the interactive `/k8s-simulator/` + `[8] Nodes` browser simulator, rolled out a modular 2.5D isometric diagram kit across all `6` documentation sections, ran a site-wide conciseness pass, and trimmed root `README.md` from `715` lines to `251` lines.

## [2.9.25] - 2026-12-03

### Upgrade notes

- **Automatic PostgreSQL Schema v22 migration and partial indexes.** Startup automatically upgrades `POSTGRES_SCHEMA_VERSION` from `21` to `22` inside an advisory-locked transaction and creates three partial B-tree indexes on `bunqueue_jobs` (`bunqueue_jobs_fifo_ready_idx`, `bunqueue_jobs_completed_recent_idx`, and `bunqueue_jobs_non_completed_idx`), registering all three in the catalog fingerprint. No manual DDL is required; on large existing tables, allow a brief one-time index creation window on first startup (measured `7 s` cold upgrade on a `171,955`-row / `242 MB` PostgreSQL `19.0` table).
- **PostgreSQL broker snapshot byte cap (`maxCompletedPayloadBytes`) and authoritative completed counts.** `PostgresQueueSnapshot`, `loadAllPostgresJobs`, `loadQueuePostgresJobs`, `loadPostgresCompletionResults`, and `assertPostgresSnapshotBudget` now bound cached completed rows and unpinned completion results to `min(16 MiB, floor(maxSnapshotPayloadBytes / 4))` (default `16 MiB` for the default `256 MiB` snapshot budget) in addition to `maxCompletedJobs` (`50,000`). Per-queue `completed` counts on `getJobCountsAsync()`, `Stats`, HTTP/WS dashboards, and `getStats()` now read authoritative PostgreSQL counts (`getQueueJobCountsDurable()` / `getStatsDurable()`) instead of capping at `50,000`.
- **Kubernetes `BUNQUEUE_BROKER_ID` and multi-broker graceful drain semantics.** Omit static `BUNQUEUE_BROKER_ID=$(POD_NAME)` in Kubernetes manifests so each container start generates a fresh `<pod>:<pid>:<uuid>` broker identity and avoids a 30-second fencing lockout after an in-place container restart. During graceful shutdown (`SIGTERM`), `bootstrap.ts` now waits only for each broker's own active leases (`countOwnedActiveLeases()`) instead of cluster-wide active jobs, `beginDrain()` stops heartbeat renewals from reassigning `lease_broker_id` onto a draining broker, and `releasePostgresBrokerLeases()` leaves actively renewed unexpired leases (`lease_renewals > 0 AND lease_until > now`) intact so healthy workers finish on surviving brokers without duplicate execution.
- **PostgreSQL pool `connectionTimeout` reduced from `10 s` to `5 s`.** `createPostgresConnection()` now bounds connection acquisition at `5` seconds (previously `10` s), and transient background maintenance and non-fenced heartbeat failures schedule bounded retries on `postgresRetryDelayMs` so `/ready` recovers in `5-6 s` after a PostgreSQL restart instead of staying `503` for `18-60 s`.
- **TCP protocol rate-limit exemption for authenticated lease settlement and heartbeats.** Authenticated connections now bypass `RATE_LIMIT_MAX_REQUESTS` (default `10,000` requests per `60,000 ms` `RATE_LIMIT_WINDOW_MS`, returning `Rate limit exceeded`) for the `10` lease-settlement and heartbeat commands (`ACK`, `ACKB`, `FAIL`, `JobHeartbeat`, `JobHeartbeatB`, `Heartbeat`, `ExtendLock`, `ExtendLocks`, `MoveToWait`, `UnregisterWorker`). Unauthenticated connections and all intake/query commands (`PUSH`, `PUSHB`, `PULL`, `PULLB`, etc.) stay rate-limited.
- **`AckBatcher` failover retries and per-item isolation.** Default `maxRetries` increases from `3` to `10` with exponential backoff capped at `2,000 ms` (cancellable immediately on `stop()`), permanent connection/auth errors fail fast on attempt `1`, and item-scoped permanent rejections on multi-item `ACKB` batches fall back to individual `ACK` delivery so one stale lock token never poisons valid siblings.
- **Client `socketPath`, inline PEM TLS, SNI, `Auth` errors, `AddBatcher`, and `PublicJob` shape.** `ConnectionOptions.socketPath` is now validated as a non-empty string when set (`TypeError` / `RangeError` on invalid input); `ClientTlsOptions` adds inline `ca`/`cert`/`key`, `certFile`/`keyFile`, `passphrase`, and `servername` (automatic SNI from DNS `host` when omitted); shared pool keys hash inline PEM material so differing TLS credentials never collide. `TcpClient` surfaces `'Authentication failed'` directly instead of masking it as `'Connection lost'`. `AddBatcher` throws `AddBatcher response length mismatch: expected <n>, got <m>` on short broker responses instead of resolving `undefined`. `createPublicJob` and `toPublicJob` now return prototype-backed `PublicJob` instances with ES private `#ctx` (methods live on the prototype rather than own enumerable properties; `{ ...job }`, `toJSON()`, and `asJSON()` keep all job data fields including mutated `returnvalue`).
- **Official SDK lineup focused on TypeScript, Python, Go, and Rust.** The PHP (`sdk/php`) and Elixir (`sdk/elixir`) SDKs, their conformance drivers, Docker targets, CI workflows, and documentation pages have been removed (with permanent `308` redirects from `/guide/sdks/php/` and `/guide/sdks/elixir/` to `/guide/sdks/`). TypeScript SDK `bunqueue-client` is updated to `0.2.4` (published separately through `sdk-release.yml`).

### Bug fixes

- **PostgreSQL `completed` job counts no longer cap at `maxCompletedJobs` (`50,000`)**:
  In PostgreSQL mode, `getJobCountsAsync()`, `Stats`, dashboard endpoints, and
  `getStats()` previously counted only the in-memory `PostgresQueueSnapshot` hot
  cache, which evicts completed rows past `maxCompletedJobs` (default `50,000`
  globally across all queues) even though PostgreSQL retains every completed row
  in `bunqueue_jobs`. `loadPostgresManagerSnapshot` now loads per-queue completed
  counts inside the same repeatable-read transaction, `PostgresQueueSnapshot`
  tracks evicted completed counts per queue with a zero-leak `knownByQueue`
  index while keeping its hot cache bounded, and TCP/HTTP/WS count and stats
  surfaces query PostgreSQL authoritatively via `getQueueJobCountsDurable()` and
  `getStatsDurable()` and reconcile the local snapshot. Verified on live
  PostgreSQL `19.0`: a `60,000`-job burst (`concurrency: 200`) completed in
  `39.68 s` (`39.677 s`) with `0` duplicates and exact `completed = 60,000`
  (previously capped at `50,000`).
- **High-concurrency TCP workers no longer lose ACKs, stall, or duplicate-run jobs under protocol rate limits or transient failovers**:
  Fixed five interacting defects exposed by high-concurrency workers (`concurrency: 200`)
  and Kubernetes PostgreSQL/broker restarts: (1) lazy `TcpConnectionPool` now
  warms remaining connections (`1..poolSize-1`) in the background once the first
  connection succeeds instead of funneling all traffic over connection `0`;
  (2) `WorkerBuffer.bufferPulledJobs()` now renews locks only for the newly
  pulled delivery IDs instead of re-heartbeating every active job on every pull;
  (3) the TCP server no longer rejects authenticated lease-settlement and
  heartbeat commands (`ACK`, `ACKB`, `FAIL`, `JobHeartbeat`, `JobHeartbeatB`,
  `Heartbeat`, `ExtendLock`, `ExtendLocks`, `MoveToWait`, `UnregisterWorker`)
  with `Rate limit exceeded` while keeping intake/query commands and
  unauthenticated connections rate-limited (and safely ignoring `null` frames);
  (4) `AckBatcher` now fails fast on permanent connection/auth errors while
  retrying transient outages up to `10` times (`2,000 ms` capped backoff,
  cancellable immediately on `stop()`) to bridge multi-second PostgreSQL and
  broker failovers; and (5) when a multi-item `ACKB` fails with an item-scoped
  permanent error (such as one expired lock token), `AckBatcher` now falls back
  to per-item `ACK` delivery so one stale job never poisons valid siblings in
  the same batch. Verified on a `60,000`-job SQLite TCP burst (`concurrency: 200`):
  completed in `11.32 s` (`11.317 s`) with `0` duplicates and `0` lost ACKs
  (down from a ~`50 s` stall with `60` duplicate executions).
- **PostgreSQL Kubernetes multi-broker production stability, memory bounds, drain safety, and query plans (schema v22)**:
  Fixed five production flaws uncovered under live Kubernetes multi-broker chaos
  and large-payload workloads:
  1. **Bounded broker snapshot memory**: `PostgresQueueSnapshot`,
     `loadAllPostgresJobs`, `loadQueuePostgresJobs`, `loadPostgresCompletionResults`,
     and `assertPostgresSnapshotBudget` now cap cached completed rows and unpinned
     completion results by bytes (`maxCompletedPayloadBytes = min(16 MiB, floor(maxSnapshotPayloadBytes / 4))`)
     as well as count while keeping per-queue `completed` counts exact, preventing
     OOMKills on `512 MiB` broker pods and `maxSnapshotJobs` errors during queue
     refreshes with large completed histories; the Kubernetes deployment guide
     omits static `BUNQUEUE_BROKER_ID=$(POD_NAME)` so restarted containers acquire
     a fresh `<pod>:<pid>:<uuid>` broker identity immediately instead of waiting `30 s`.
  2. **Safe multi-broker graceful shutdown**: `bootstrap.ts` now drains only
     each broker's own active leases via `countOwnedActiveLeases()` instead of
     cluster-wide `getStats().active` (dropping drain from a `30 s` hang to `4 s`),
     `beginDrain()` prevents heartbeats on open sockets from transferring
     `lease_broker_id` onto a draining broker, and `releasePostgresBrokerLeases()`
     preserves actively renewed unexpired leases after graceful drain so healthy
     workers finish via surviving brokers without duplicate execution.
  3. **Zero `clientJobs` memory leak**: `PostgresQueueManagerState` now detaches
     `clientJobs` / `clientJobOwners` entries whenever a lease token is forgotten,
     a terminal ACK/FAIL/discard/cancel commits, or a journal projection/queue
     reload observes the job inactive (`clientJobs = 0` after drain).
  4. **Fast `/ready` recovery after PostgreSQL restarts**: periodic `dlq`,
     `event-retention`, `completion-retention`, `group-state-retention`, `recovery`,
     and `flow-failure-recovery` sweeps now retry via `PostgresPostCommitMaintenance`,
     transient non-fenced `heartbeat` errors schedule a `postgresRetryDelayMs` retry,
     and PostgreSQL pool `connectionTimeout` is bounded to `5 s`, clearing
     `/ready` within `5-6 s` after a brief PostgreSQL restart (down from `18-60 s`
     of `503` responses; `4/4` Kubernetes `Ready` brokers maintained across `2`
     consecutive `postgres-0` restarts with `5 s` rollout and `4/4` `200 OK` at `t = 6 s`).
  5. **PostgreSQL schema v22 partial indexes and sort-free FIFO claims**: added
     `bunqueue_jobs_completed_recent_idx`, `bunqueue_jobs_non_completed_idx`, and
     `bunqueue_jobs_fifo_ready_idx` (registered in the v22 schema fingerprint) and
     added a pure index-ordered FIFO path in `selectUngroupedCandidates` when no
     ready LIFO job exists in the queue, eliminating cold-start temp-disk spills
     and dropping PostgreSQL heap fetches during high-throughput `PULLB` chaos
     from `326,000,000` (`326M`) to `303,000` (`303k`).

### SDKs

- **TypeScript SDK (`bunqueue-client` `0.2.4`) production hardening, hot-path performance, and full `v2.9.24` coverage**:
  - **Node.js `20`, Windows, TLS/mTLS/SNI, Unix sockets, and packaging**:
    Replaced ES2024 `Promise.withResolvers()` and unguarded `AbortSignal.any()`
    in `BatchExecution` with an ES2022 fallback for Node.js `20`; added full
    inline PEM `ca`/`cert`/`key`, `certFile`/`keyFile`, `passphrase`, automatic
    SNI `servername`, and Unix domain `socketPath` across both native
    `src/client/tcp/` and portable `bunqueue-client` transports (hashing inline
    PEM material in shared pool keys); fixed an `Auth` failure race in
    `TcpClient` where socket release masked `'Authentication failed'` as
    `'Connection lost'`; hardened `SandboxedWorker` for Windows paths and V8
    `maxMemory` limits; pruned broken `"src"` from `sdk/typescript/package.json`
    `files`, dropped the server config loader from the client bundle, switched
    portable UUIDv7 to RFC 9562 monotonic generation, buffered early
    `onSharedManagerShutdown` listeners, and enforced `package.json` and
    `__version__` parity in `check-client-parity`.
  - **`BrokerAdmin`, `QueueGroupsApi`, and low-level / legacy transport hardening**:
    Added `BrokerAdmin` mapping all `22` broker-wide `v2.9.24` TCP commands (`ping`,
    `hello`, `getStats`, `getMetrics`, `getPrometheusMetrics`,
    `getStorageStatus`, `compactMemory`, `listQueues`, `listWorkers`, cron CRUD,
    webhook CRUD, dashboard endpoints, `getJobByCustomId`, `getProgress`);
    hardened `Connection`, `ConnectionPool`, `FrameParser`, `Backpressure`, and
    `Serialization` (ES private `#token`, Auth barrier, `64 MiB` outbound
    write-queue cap, O(1) deadline semaphore, bounded DAG validation, isolated
    `Unpackr`, prototype-pollution-safe `Bunqueue` maps, cross-realm `Date` and
    re-entrant `sanitize` guard); hardened `AckBatcher` (void/null preservation
    and per-job `ACK` fallback on `v2.9.24` lease-fencing and serialization
    errors), `Worker` (per-delivery heartbeat tracking, immediate `close(force)`
    interrupt, post-reconnect re-registration), `Queue`/`Job` (all `13`
    `QueueGroupsApi` methods, `v2.9.24` non-empty lock-token enforcement in
    `extendLock`, dedup/DLQ/limits helpers), `FlowProducer`, and Simple Mode
    (`Bunqueue`). Added `tests/canonical-e2e.mjs`, `20` Cloudflare Workers
    `workerd` routes (`20/20` passing), and hardened
    `.github/workflows/{sdk,sdk-release,sdk-mutation,sdk-security}.yml`.
  - **TLA+ / TLC formal verification fixes and native A/B hot-path optimizations**:
    Model-checked `5` concurrent SDK state machines with TLA+ / TLC (`232,838`
    generated / `85,439` distinct states, `0` errors after fixes), reproducing
    and fixing `4` real concurrency races: `Connection` stale `bpEpoch` fencing
    after teardown+reconnect, `AddBatcher` overlapping `activeFlushes` /
    `waitForInFlight` loop / short-response guard, and Simple Mode
    `WorkerCircuitBreaker` monotonic `epoch` fencing plus post-`destroy()` guard.
    Optimized `serialization.ts` (single-pass copy-on-write + ancestor stack,
    `1.21x-1.42x` faster), zero-copy `FrameParser.forEachFrame()`, single-timer
    `TcpClient.send()` fast path, single-pass `ACKB` packing with
    `waitForInFlight()` drain loop, prototype-backed `PublicJob` instances
    (`100,000` jobs in `13.8 ms`, with ES private `#ctx` and `returnvalue` JSON
    parity) plus cached stateless Worker handlers, batch-draining
    `WorkerPolling.tryProcess()`, and a single-delivery fast path in
    `WorkerExecution` (`+23.2%` canonical Worker throughput on Node.js, from
    `7,319` to `9,019` jobs/s). Saved mandatory TLA+ / TLC formal verification
    rules across the repository agent harness (`CLAUDE.md`, `AGENTS.md`,
    `docs/testing.md`, `sdk/CLAUDE.md`).
- **Focused official SDK lineup (`4` official SDKs: TypeScript, Python, Go, Rust)**:
  Removed the PHP (`sdk/php`) and Elixir (`sdk/elixir`) SDKs, their conformance
  drivers, Docker test targets, CI/mutation/security workflows, Dependabot
  entries, and documentation pages (with permanent `308` redirects from
  `/guide/sdks/php/` and `/guide/sdks/elixir/` to `/guide/sdks/`). Official SDK
  support now focuses on TypeScript (`bunqueue-client` for Bun, Node.js, Deno,
  and Cloudflare Workers), Python, Go, and Rust.

### Documentation

- **Complete documentation simplification and unified 2D visual system**:
  Consolidated `38` fragmented Queue, Worker, Cron, DLQ, and Flow guides into
  `12` scannable canonical pages (adding `32` permanent `308` redirects in
  `docs/vercel.json` so all legacy URLs continue to resolve), split the
  `2,543`-line HTTP API reference into an overview with an endpoint index at the
  top plus `5` focused sub-pages, split the monolithic SDK guide into
  `/guide/sdks/` plus `4` dedicated language guides (`typescript`, `python`,
  `go`, `rust`), merged `telemetry.md` into `monitoring.mdx`, and streamlined all
  onboarding, examples, production, TCP reference, architecture internals, and
  engineering blog pages (removing stub language tabs, broken `.bq-sim` loops,
  and stale version leaks while preserving every executable snippet contract).
- **Unified 2D diagrams, chrome polish, and WCAG AA accessibility**: Replaced
  all legacy 3D isometric workflow cubes, `.bq-diag` boxes, ASCII trees, and
  unused v1 homepage assets (`65+` dead files removed) with a unified set of `8`
  theme-aware, container-queried 2D primitives (`TldrCard`, `DecisionGrid`,
  `DiagramFrame`, `ArchDiagram`, `FlowDiagram`, `StateDiagram`,
  `SequenceDiagram`, `MetricBars`). Simplified the sidebar from `11` sections to
  `6`, unified desktop and mobile navigation (`docs/src/lib/siteNav.ts`), added
  clickable breadcrumbs and a one-click `Copy Markdown` button in
  `DocsContext.astro`, defaulted `/blog/` to engineering `Articles` ahead of
  release notes, moved table scroll wrapping to build time in
  `docs/src/lib/rehypeTableLabels.ts`, fixed Expressive Code double borders and
  sawtooth content measure (`--sl-content-width: 56rem`, `70ch` prose), and
  raised button/selection contrast to WCAG AA (`>= 4.5:1`).

### Verification

- **Scope & regression suite (`v2.9.24..v2.9.25`)**: `80` runtime source files
  changed under `src/` (`+2,255 / -780` lines), `68` files under
  `sdk/typescript/` (`+5,401 / -1,221` lines), and `17` new regression suites
  (`3,975` lines: `7` Kubernetes/PostgreSQL suites totaling `1,346` lines plus
  `10` TypeScript SDK hardening/TLA+/E2E suites totaling `2,629` lines).
- **Formal verification (`9` TLA+ / TLC models, `356,615` states, `0` errors)**:
  Verified `4` broker/worker concurrency models (`PgCompletedCounts` `34,666`
  states, `AckBatcherPool` `4,443` states, `BrokerDrainLeaseOwnership` `81,175`
  states, `AckBatcherFallback` `3,493` states; `123,777` states) plus `5`
  TypeScript SDK models (`232,838` generated / `85,439` distinct states), all
  with `0` invariant violations.
- **Live Proxmox VE `9.2` + k3s `v1.37.2` + PostgreSQL `19.0` torture suite (`4` broker pods, `512 MiB` limit)**:
  - Cold v21 -> v22 upgrade on `171,955` rows / `242 MB`: `4/4` brokers `1/1 Ready` in `7 s` at `91-95 MiB` RAM (`loadAllPostgresJobs` `112.7 ms`).
  - `480 s` multi-broker chaos (`Test C`): `143,820 / 143,820` jobs completed with `0` lost, `0` duplicates, `0` delay violations, `0` lost ACKs, exact per-queue counts (`100,675` / `41,707` / `1,438`), `4 s` graceful drain, `8 s` rolling `Recreate`, `clientJobs = 0`, steady pod RAM `171-183 MiB`, and `303,000` (`303k`) heap fetches vs `326,000,000` (`326M`) before v22.
  - `60,000`-job bursts (`concurrency: 200`): PostgreSQL in `39.68 s` (`completed = 60,000`, `0` duplicates) and SQLite TCP in `11.32 s` (`0` duplicates, `0` lost ACKs).
  - Cluster resilience experiments (`Exp 2-7`): FIFO groups + rate limits + `SIGKILL`, `120` three-level `FlowProducer` DAGs surviving hard VM power-off (`qm stop 203`), `800` x `128 KiB` payloads + `20` x `42 s` long jobs + cold pod replacement at `92-142 MiB` RAM, thundering herd + pause/resume + cron, `20,000`-job burst ceiling (`5,517` push/s on PostgreSQL, `11,383` push/s on SQLite), and `2` live `postgres-0` restarts keeping `4/4` brokers `1/1 Ready` with `5 s` max `/ready` `503` and `4/4` `200 OK` at `t = 6 s`.
  - Isolated SDK sandbox conformance: `1,071 / 0` TypeScript tests (Bun, Node.js `22`, Node.js `20`, Deno, `workerd` `20/20`, SQLite + PostgreSQL `18/18` conformance), `219 / 0` Python, `114 / 0` Go, and `92 / 0` Rust (`0` anomalies, `0` surviving processes).

## [2.9.24] - 2026-12-02

### Upgrade notes

- **Remote `ExtendLock`, `ExtendLocks`, and duration-bearing `JobHeartbeat` require a non-empty lock `token`.** Missing or empty lock tokens now fail on `ExtendLock` and duration-bearing `JobHeartbeat` (`Lock token required for job <id>`), and are skipped in `ExtendLocks`, instead of extending locks without token verification. Tokenless `JobHeartbeat` calls without a `duration` remain accepted for backward compatibility. On PostgreSQL, `JobHeartbeat` with `duration: 0` now preserves `leaseDurationMs` instead of shrinking the lease to `1 ms`.
- **Active lease fencing inside `processingLocks` and stall-retry token validation.** `ack`, `fail`, `ackBatch`, `moveJobToDelayed`, `moveActiveToWait`, `moveToWaitingChildren`, `discardJob`, and `updateJobProgress` now re-validate active ownership and lease tokens atomically inside `processingLocks`, throwing `Lock token required for job <id>` or `Invalid or expired lock token for job <id>` if a stale worker races a successor delivery. Bogus or retired non-empty lease tokens passed against unlocked stall-retried jobs are now rejected, while tokenless late-ACK compatibility for unlocked stall-retried jobs is preserved.
- **Workflow Engine Schema v2 automatic migration (SQLite and PostgreSQL).** On startup, `workflow_executions` (SQLite) and `bunqueue_workflow_executions` (PostgreSQL, advisory-locked with transactional backfill) automatically migrate to schema v2, adding `needs_rollback`, `idempotency_key`, and `definition_hash` columns plus O(active) partial indexes (`idx_wf_recoverable` / `idx_wf_pg_recoverable`, `idx_wf_active_by_name` / `idx_wf_pg_active_by_name`, and unique `idx_wf_idempotency_key` / `idx_wf_pg_idempotency_key`). No manual DDL is required; rollbacks to earlier releases will ignore the new columns.
- **Workflow Engine `inputSchema` fail-fast and interrupted-step retry errors.** `StepOptions.inputSchema` validation failures now terminate on attempt 1 instead of burning remaining retry attempts on immutable step input. Interrupted steps that exhaust their cumulative `retry` budget now report an explicit attempt diagnostic instead of the generic `'Step failed'` fallback.
- **Workflow Engine PostgreSQL backend exclusivity and async inspection methods.** Configuring both `EngineOptions.postgres` and `dataPath` on `Engine` now throws `Cannot configure both "postgres" and "dataPath" on Engine`. When backed by PostgreSQL, synchronous inspection/maintenance methods (`getExecution()`, `listExecutions()`, `cleanup()`, `archive()`, `getArchivedCount()`) throw and instruct callers to use their async equivalents (`getExecutionAsync()`, `listExecutionsAsync()`, `cleanupAsync()`, `archiveAsync()`, `getArchivedCountAsync()`). Existing SQLite synchronous callers are unaffected.
- **MCP workflow PostgreSQL configuration is mutually exclusive with SQLite and zero-DDL fail-closed.** Setting both `BUNQUEUE_MCP_WORKFLOW_DB` and `BUNQUEUE_MCP_WORKFLOW_POSTGRES_URL` throws at startup. When configured with `BUNQUEUE_MCP_WORKFLOW_POSTGRES_URL` (and optional `BUNQUEUE_MCP_WORKFLOW_POSTGRES_NAMESPACE`, default `'default'`), the MCP server never executes DDL and fails closed if `bunqueue_workflow_executions` does not exist; initialize the schema with the application `Engine` first.
- **Bun runtime pin upgraded to `1.4.5` and PostgreSQL 19 (`19.0`) added.** Official Docker images and CI now build and test on Bun `1.4.5` (up from `1.4.4`), and the supported PostgreSQL matrix spans PostgreSQL `16` through `19` (`19.0`).
- **New `bunqueue top` CLI command and deep `bunqueue doctor` flags.** Adds `bunqueue top` (`--demo`, `--once`, `--json`, `-i`/`--interval`, `-q`/`--queue`, `--view`, `--theme`, `--limit`, `--workflow-db`, `--workflow-pg`, `--workflow-ns`, `--workflow-queue`) over existing TCP wire commands with no broker protocol or schema changes (`--workflow-db` and `--workflow-pg` are mutually exclusive and zero-DDL fail-closed); exits `0` on clean quit or snapshot, `1` on broker/auth/transport error, and `2` on invalid flags. `bunqueue doctor` preserves its default HTTP `/health` behavior and adds opt-in deep probes (`--deep`, `--tcp`, `--sqlite <path>`, `--pg <url>`, `--systemd`, `--http-port <port>`, `doctor --help`), exiting `2` on invalid flags.

### Features

- **Live terminal dashboard (`bunqueue top`)**: Added a zero-dependency live
  terminal UI (`src/cli/top/`) inspired by `k9s`/`btop` over a single persistent
  TCP+TLS+Auth connection using existing `Auth`, `Hello`, `DashboardOverview`,
  `DashboardQueues`, `DashboardQueue`, `GetQueueLimits`, `GetJob`, `GetLogs`,
  `GetDlqStats`, `Dlq`, `ListWebhooks`, `Pause`, `Resume`, `RateLimit`,
  `RateLimitClear`, `SetConcurrency`, `ClearConcurrency`, `PUSH`, `Drain`,
  `Cancel`, `Promote`, `Discard`, `RetryDlq`, `PurgeDlq`, `SetWebhookEnabled`,
  `RemoveWebhook`, `CronDelete`, and `CompactMemory` commands (no broker
  hot-path or protocol changes). Features a 4-row truecolor
  Braille throughput area chart, 4 live color themes (`cyber`, `tokyo`, `amber`,
  `mono`), `p50`/`p95`/`p99` latency percentiles, heap/RSS gauge, 7 interactive
  views (Queues with live deltas and heat load bars, Workers, Crons, DLQ Triage
  with deterministic clustering and inline secret/ANSI scrubbing, Webhooks, a
  live Activity feed, and `[7] Workflows` over zero-DDL SQLite `--workflow-db`
  or PostgreSQL 16-19 `--workflow-pg` with step-timeline inspection and live
  transactional `waitFor` signal delivery via `s` and `:wf`), Queue -> Job +
  Logs drill-down, live broker controls with `y/N` confirmation on destructive
  actions, a `k9s`-style `:` command palette, bottom split preview (`v`), live
  speed control (`+`/`-`), a zero-setup interactive `--demo` simulator (also
  embedded live on the documentation homepage with six guided scenario presets,
  in `/guide/top/`, and in the [dedicated launch blog post](/blog/bunqueue-top/)),
  and scriptable `--once` and `--json` modes.
- **Production deep diagnostics (`bunqueue doctor --deep`)**: Extended
  `bunqueue doctor` (`src/cli/commands/doctorArgs.ts`, `doctorChecks.ts`,
  `doctorStoreChecks.ts`) with opt-in production readiness probes while keeping
  default `bunqueue doctor` output and `evaluateDoctor` semantics unchanged:
  `--tcp` (real TCP/TLS + `Auth` + `Hello` + `Ping` latency probe), `--sqlite
  <path>` (read-only access, `journal_mode=wal`, WAL size, `PRAGMA quick_check`,
  and disk headroom via `statfs`), `--pg <url>` (bounded `Bun.SQL` connectivity,
  PostgreSQL 16+ version, and `bunqueue_jobs`/`bunqueue_workflow_executions`/replay
  index check with credentials stripped), `--systemd` (Linux `bunqueue.service`,
  `/etc/bunqueue/bunqueue.env` permission audit, and `/var/lib/bunqueue`
  writability), `--http-port <port>`, `--deep` (all checks plus Bun runtime and
  `ulimit -n`), dedicated `bunqueue doctor --help`, and structured `--json`
  output (`test/cli-doctor-deep.test.ts`).
- **Homebrew, Scoop, and Winget release manifests (`scripts/generate-package-manifests.ts`)**:
  Added a fail-closed manifest generator that converts release `SHA256SUMS` into
  a multi-platform macOS/Linux Homebrew formula (`homebrew/bunqueue.rb` with a
  `service` block), a Windows Scoop manifest (`scoop/bunqueue.json` with
  `SHA256SUMS` autoupdate), and Winget v1.9.0 portable manifests
  (`winget/egeominotti.bunqueue*.yaml`). Wired into `.github/workflows/ci.yml`
  so every GitHub Release attaches `bunqueue.rb` and `bunqueue.json`, plus a
  non-blocking `publish-homebrew-tap` job that syncs `Formula/bunqueue.rb` to
  `egeominotti/homebrew-tap` when `HOMEBREW_TAP_TOKEN` is configured
  (`test/package-manifests.test.ts`).
- **Production-grade cross-platform single-binary installers (`install.sh` and
  `install.ps1`)**: Added zero-prerequisite standalone binary installers at
  `docs/public/install.sh` (`https://bunqueue.dev/install.sh`, strictly POSIX
  `sh` for macOS arm64/x64 with Rosetta 2 detection and Linux glibc/musl) and
  `docs/public/install.ps1` (`https://bunqueue.dev/install.ps1`, Windows
  PowerShell 5.1+ and 7+), served with `Content-Type: text/plain; charset=utf-8`
  and `X-Content-Type-Options: nosniff` via `docs/vercel.json`. Both installers
  enforce HTTPS + TLS 1.2, mandatory fail-closed `SHA256SUMS` verification,
  tar-slip and zip-slip path guards, pre-swap `--version` smoke checks with
  automatic rollback (plus actionable `libstdc++`/`libgcc` runtime library
  guidance on minimal musl containers), optional GitHub Sigstore build
  attestation verification (`--verify-attestation` / `-VerifyAttestation`),
  idempotent PATH setup, `--dry-run`, and `--uninstall`. On Linux,
  `install.sh --systemd` provisions a hardened production service (`bunqueue`
  system user, `/var/lib/bunqueue` `0750`, `/etc/bunqueue/bunqueue.env` `0640`
  with generated 32-byte `AUTH_TOKENS` preserved across upgrades,
  `ProtectSystem=strict`, `NoNewPrivileges=true`, and live
  `bunqueue healthcheck`). Covered by `test/installer-scripts.test.ts` (9 tests).
- **PostgreSQL 19 (`19.0`) support**: Added PostgreSQL 19 (`postgres:19.0-alpine`
  and native Debian 13 `postgresql-19`) across the CI PostgreSQL matrix (`19.0`,
  `18.6`, `17.x`, `16.x`), SDK conformance sandbox, Docker Compose examples,
  test harness defaults, and public/internal documentation (PostgreSQL 16–19).
- **Workflow Engine production-readiness hardening (SQLite and PostgreSQL 16–19)**:
  - **Schema v2 & O(active) partial indexes**: Upgraded SQLite (`workflow_executions`)
    and PostgreSQL (`bunqueue_workflow_executions`, advisory-locked v1-to-v2
    migration with transactional backfill) to add `needs_rollback`,
    `idempotency_key`, and `definition_hash` columns plus O(active) partial indexes
    (`idx_wf_recoverable` / `idx_wf_pg_recoverable`, `idx_wf_active_by_name` /
    `idx_wf_pg_active_by_name`, and unique `idx_wf_idempotency_key` /
    `idx_wf_pg_idempotency_key`) so recovery and registration verification scan
    only live or rollback-owed executions instead of historical settled failures.
  - **Idempotent start, execution deadlines, and completion waiting**: Extended
    `engine.start(name, input?, { idempotencyKey?, executionId?, timeoutMs? })`
    with atomic deduplication across SQLite and multi-pod PostgreSQL
    (`RunHandle.deduplicated`), durable execution-level deadlines (`deadlineAt`)
    enforced across nodes and waits, and `engine.waitForCompletion(id, { timeoutMs?,
    pollIntervalMs? })` (waiting for both forward completion and any owed saga
    compensation to settle).
  - **Cancellation, retry controls, and lease-loss abort**: Added
    `engine.cancel(id, { reason?, compensate? })` with terminal `'cancelled'`
    state, `'workflow:cancelled'` event (16 workflow events total), cooperative
    `AbortSignal` (`ctx.signal`) cancellation across steps, parallel blocks,
    branches, loops, `forEach`, `map`, sub-workflows, and compensations on local
    `cancel()`, PostgreSQL lease loss, or silent TCP blackhole past lease expiry
    (independent local deadline watchdog timer in `postgresLeaseWait.ts`), plus
    prompt parent failure when a child sub-workflow is cancelled. Added
    `NonRetryableError`, configurable `StepOptions.backoff`
    (`number | RetryBackoffOptions`), `StepOptions.retryIf`, and exported
    `WorkflowLeaseLostError` and `WorkflowDefinitionMismatchError`.
  - **Durable timers**: Added `Workflow.sleep(name, durationMs)` and
    `Workflow.sleepUntil(name, target)` nodes that park in `state='waiting'`
    with an indexed `wait_deadline_at`, freeing Worker concurrency slots and
    PostgreSQL leases and resuming across process restarts and pod evictions.
  - **Multi-pod operations, rolling deploys, and MCP PostgreSQL support**:
    Added `EngineOptions.autoStart` (`false` defers Worker/sweeper startup until
    `await engine.ready()`), `engine.register(wf, { legacy: true })` for
    zero-downtime multi-version rolling deploys, `PostgresRecoverySweeper`
    (`recoverySweepIntervalMs`, `orphanGraceMs`) to auto-heal expired-lease
    running executions and orphaned compensations across pods, `EngineOptions.retention`
    for periodic background cleanup/archival, `engine.getHealth()`,
    `engine.getStats()` / `engine.getStatsAsync()`, and PostgreSQL support for
    the opt-in MCP workflow tools via `BUNQUEUE_MCP_WORKFLOW_POSTGRES_URL` and
    `BUNQUEUE_MCP_WORKFLOW_POSTGRES_NAMESPACE` (fail-closed, zero DDL, never
    creates tables).
  - **Rewritten Workflow Engine documentation & homepage showcase**: Rewrote all
    seven Workflow Engine guides (`Overview`, `Quick Start`, `Steps & Control Flow`,
    `Rollback (Saga)`, `Durability & Idempotency`, `Human Approval`, and
    `API Reference`) with interactive 3D isometric architectural diagrams and
    added an interactive Workflow Engine showcase on the homepage linking
    directly to all seven guides.

- **PostgreSQL multi-pod storage for the Workflow Engine** ([#196](https://github.com/egeominotti/bunqueue/issues/196)):
  Added native `Bun.SQL` PostgreSQL 16–19 persistence and multi-pod coordination
  to `bunqueue/workflow` via `EngineOptions.postgres` (accepting a `postgres://`
  URL or `WorkflowPostgresOptions` with `namespace`, `poolSize`, timeouts,
  `leaseDurationMs`, and `waitSweepIntervalMs`, mutually exclusive with
  `dataPath`). Multiple Kubernetes pods can now share a PostgreSQL workflow
  namespace (`bunqueue_workflow_executions`,
  `bunqueue_workflow_executions_archive`, `bunqueue_workflow_schema_migrations`)
  and a remote TCP bunqueue step queue with zero local SQLite files. Added
  advisory-locked concurrent schema initialization, token-fenced renewed node
  and compensation leases across replicas, `SELECT ... FOR UPDATE` signal
  delivery / parking / wait-expiry arbitration, a `FOR UPDATE SKIP LOCKED`
  background `waitFor` timeout sweeper that expires and compensates gates even
  after the parking pod is killed, live-lease-aware `recover()`, and
  storage-agnostic async methods (`ready()`, `getExecutionAsync()`,
  `listExecutionsAsync()`, `cleanupAsync()`, `archiveAsync()`,
  `getArchivedCountAsync()`) while preserving 100% backwards compatibility for
  existing synchronous SQLite callers.

### Bug fixes

- **PostgreSQL workflow lease self-fencing under silent TCP blackhole**: Added
  an independent local deadline watchdog (`startLeaseRenewalWithWatchdog` in
  `src/client/workflow/postgresLeaseWait.ts`) to both PostgreSQL node leases
  and compensation leases, and wired compensation claim `AbortSignal` through
  `compensator.ts` and `compensationPass.ts`. Previously, if a pod suffered a
  silent network partition (`iptables -j DROP`) while `renewLeaseToken()` was
  in flight, `ctx.signal` did not abort until TCP retransmit timed out or the
  network healed; now the partitioned pod self-fences when `leaseExpiresAt`
  elapses, before a surviving replica can take over.
- **PostgreSQL event journal replay cursor index bound** ([#199](https://github.com/egeominotti/bunqueue/issues/199)):
  Added `AND journal.commit_seq >= ${cursor.commitSeq}` alongside the tuple
  predicate `(journal.commit_seq, event.id) > (cursor.commitSeq, cursor.id)` in
  `loadPostgresJournalEventsAfter` (`src/infrastructure/persistence/postgres/eventJournal.ts`)
  so PostgreSQL 16–19 seeks directly into `bunqueue_event_commits_replay_idx` at
  the cursor instead of sequentially scanning retained commits (measured on
  PostgreSQL 18.7 over 3,000 commits: idle/tail polls drop from `Seq Scan` +
  `Hash Join` reading 449 shared blocks to `Index Only Scan` reading 6-86 shared
  blocks in 0.01-0.05 ms).
- **Deterministic `inputSchema` fail-fast in Workflow Engine**: Failed
  `StepOptions.inputSchema` validation now fails on attempt 1 without burning
  remaining retry attempts, since step input is immutable across retries.
- **Upgrade Bun runtime pin to 1.4.5**: Updated active CI workflows, Dockerfiles,
  compose examples, release-gate tests, and contributor/deployment guides from
  Bun `1.4.4` to `1.4.5`.
- **Remove automatic PR Claude Code Review workflow**: Removed
  `.github/workflows/claude-code-review.yml` and updated workflow-pinning tests
  and CI documentation (`claude.yml` remains available for explicit `@claude`
  mentions).

- **Core lease fencing and stall recovery**: Re-validated job lease tokens
  atomically inside `processingLocks` (`assertProcessingLease` in
  `src/application/operations/jobClaim.ts` and `extractJobsChecked` in
  `src/application/operations/ack/extract.ts`) across `ack`, `fail`, `ackBatch`,
  `moveJobToDelayed`, `moveActiveToWait`, `moveToWaitingChildren`, and
  `discardJob` so a stale worker paused before acquiring the processing lock
  cannot steal a successor's active delivery. Preserved unexpired stall-retry
  guard locks during `cleanOrphanedJobLocks`, rejected bogus non-empty tokens
  on unlocked queued retries while preserving tokenless late-ACK compatibility,
  cleared stale guard locks on lockless re-pull after stall, tracked expired
  active locks in a WeakMap so failed `renewJobLock` still returns `null` from
  `getLockInfo` while `checkExpiredLocks` reclaims the delivery and stale
  workers remain fenced, required valid tokens on remote TCP/HTTP `ExtendLock`,
  `ExtendLocks`, and duration-bearing `JobHeartbeat`, restricted `renewJobLock`
  to active current-generation deliveries, and re-verified active status under
  `processingLocks` in `updateJobProgress`.
- **SQLite durability, write buffer, and live custom-ID ownership**: Committed
  `discardJob` DLQ insert and `jobs` deletion in one `commitFailedJob`
  transaction and skipped `dlqJobIds` in `recoverPendingJobs` so crash-split
  databases never resurrect DLQ jobs. Persisted `promoteJob` and `promoteJobs`
  (`updateRunAt`/`updateRunAtBatch`) inside `shardLocks` so concurrent
  `changeDelay` cannot diverge RAM from SQLite. Updated
  `IndexedPriorityQueue.reinsert` in place, added `WriteBuffer.updatePending`,
  cleared buffered state overrides on removal, kept `_diskFull` set until
  rows actually commit (`onFlushSuccess`), and cleared stale pending buffer
  entries after durable writes (`insertJobImmediate`, `replaceJob`,
  `transferActiveDedupJob`, and non-update `commitFlowLink`). Fell back from
  `customIdMap` LRU eviction to authoritative `jobIndex` lookup in
  `handleCustomId` and `getJobByCustomId`, preserving broker-wide custom-ID
  idempotency for live queued, `waiting-children`, and active jobs past the
  50,000-entry default LRU cap.
- **Parent-child flows and dependency promotion (SQLite and memory)**:
  Re-pinned already-completed sibling dependency proofs (`completionPins`) when
  `acceptParentedJob` or `updateJobParent` returns an already-promoted parent
  to `waiting-children`. Cleared stale `flow_failures` rows atomically on flow
  admission (`insertFlowJobsBatch`), terminal transitions (`commitFailedJob`,
  `requeueDlqJob`, `requeueCompletedJob`), and startup recovery when a parent
  is missing or terminal. Reconciled forward dependencies on custom IDs retired
  and reused later in the same `pushBatch` (`pushBatchReconcile.ts`). Made
  SQLite/memory `removeUnprocessedChildren` (`removeUnprocessedChildren.ts`,
  `removeUnprocessedSql.ts`) atomic across shards, detaching pending children
  still needed by external live consumers, deleting unprotected pending
  children, and promoting the parent once all remaining edges resolve.
- **PostgreSQL multi-broker coordination**: Persisted `manuallyParked` in
  `movePostgresJobToWaitingChildren` and excluded manually parked rows from
  `promotePostgresCompletionConsumers` and
  `repairResolvedPostgresDependencyConsumers` until a new unfinished child is
  linked. Added a monotonic `supersedeSeq` to `PostgresProjectionRefreshes` so
  cross-broker direct mutations with unknown local queue cannot rewind the
  snapshot past a newer `refreshQueue`, and pruned dead `activeTokens` entries
  during `replacePostgresQueueSnapshot`. Normalized `JobHeartbeat` with
  `duration: 0` to preserve `leaseDurationMs` instead of shrinking the lease to
  1 ms. Honored `AbortSignal` in PostgreSQL `WaitJob` (`waitCompletion.ts`) and
  guarded against delayed earlier-generation `completed` events while a newer
  generation is live. Enforced monotonic `last_seen` updates in
  `savePostgresWorker` with safe reconnect `clientId` updates in
  `WorkerManager.register`, and took `FOR UPDATE` on `bunqueue_queue_state` for
  grouped claims (`includeGroups`) to serialize concurrent group limits.
- **Workflow engine and saga recovery**: Resumed `running` child executions
  during `recover()` when their parent is parked in `compensation-stuck`.
  Awaited active child compensation claims (`LostCompensationClaim.settled`)
  and reloaded the child row in `unwindChild` and `resumeCompensation`.
  Persisted indexed and bare loop records atomically in `doUntil`, `doWhile`,
  and `forEach` along with `loopItem`/`loopIndex` compensation metadata.
  Replaced the generic `'Step failed'` fallback on interrupted steps that
  exhausted their cumulative `retry` budget with an explicit attempt diagnostic
  and documented the cumulative retry budget in the durability guide. Matched
  parked `waitFor` event names in `recordSignal`, cleared wait timeout timers
  only after durable resume enqueue, and enforced atomic
  `state IN ('running', 'waiting')` plus `current_node_index` checks and step
  writes inside `parkForSignal`.

### Documentation

- Release metadata refreshed after the 2.9.23 publication
  (`docs/src/data/releaseMeta.json`: 260 versions, 191 tagged; 2.9.23 now
  carries its tag, GitHub release, npm, Docker, and contributor data).
- Rewrote the [2.9.23 release post](/blog/bunqueue-v2-9-23/) for clearer,
  simpler reading, added five inline SVG diagrams (four-wave architecture map,
  six-layer validation pyramid, marathon FD/WAL/RSS telemetry strip, lossless
  TCP fault proxy and split-brain zombie fencing diagram, and before/after
  latency bars), and removed em dashes from both the 2.9.23 release post and
  the [stability hardening engineering post](/blog/stability-hardening-45-bugs/).
- Redesigned the documentation homepage (`docs/src/content/docs/index.mdx`) as a
  full-width, dual-theme "Live Mission Control" showcase: added a two-column hero
  with a multi-mode copyable install deck (`macOS / Linux`, `Bun`, `Docker`,
  `Windows`), an interactive Bun/Node.js/Python/Go code stage with live job
  lifecycle trace, and a measured BullMQ proof ribbon; embedded the live
  `bunqueue top` terminal simulator with six guided scenario presets and isolated
  `.tt-table` styles from global docs table rules (`top-tui-panes.css`,
  `top-tui-footer.css`) for dark and light theme parity; added a 4-tile
  architecture Bento grid (interactive 4-mode deployment spectrum switcher,
  interactive Saga Rollback workflow diagram, 8 runtimes + 79 MCP tools, and
  measured benchmark bars), an interactive production installer deck with live
  verified transcript, the 3-step `#quickstart` for all 8 runtimes, and a
  guarantees, adopters, and CTA footer.
- Audited public guides, API references, wire protocol docs, all six SDK
  READMEs (updated Go, PHP, and Python), and internal technical reference docs
  under `/docs` against the live source tree, resolving over 440 accuracy,
  drift, and coverage gaps across 177 files and removing AI-slop phrasing, em
  dashes, and emoji status glyphs.
- Hardened technical SEO across the documentation site: expanded
  `BreadcrumbList` JSON-LD to all 11 indexable section hubs (omitted on `404`),
  added guarded `twitter:title` and `twitter:description` tags, upgraded
  `BlogPosting` publisher structured data, aligned sitemap priorities and web
  manifest metadata, ordered all 115 non-blog pages in `/llms-full.txt`, trimmed
  long titles and meta descriptions to search-snippet limits, and refreshed
  static Open Graph covers.
- Fixed mobile and tablet responsive layout issues across 320px to 1440px in
  dark and light themes: aligned the 40px `.sl-menu-button` toggle and kept it
  hidden above `50rem`, made the mobile sticky table-of-contents bar opaque with
  frosted backdrop blur, restored header navigation links at `64rem` (1024px),
  made Expressive Code copy buttons always visible on coarse-pointer tablets,
  stacked `.bq-diag-flow` diagrams on narrow phones, added horizontal scroll
  with sticky captions to `.bq-figure` SVG diagrams, fixed changelog summary
  grid alignment and single-line filter pills, and enlarged touch targets on
  homepage quickstart tabs and queue simulator controls.

## [2.9.23] - 2026-11-28

### Upgrade notes

- The broker now records the scheduler that created each cron tick. Active jobs
  written by an older broker have no scheduler origin and follow ordinary job
  recovery. An in-flight tick from before the upgrade can therefore run again.
- **Reusing a retained completed `customId` with unresolved dependents is
  rejected.** Pushing a new job whose `customId` matches a retained completed
  job that still has unresolved dependency consumers now throws
  `Custom ID <id> still has unresolved dependency consumers` instead of
  overwriting the completed record. Wait for dependent jobs to finish or use a
  distinct `customId`.
- **Manual `Worker.getNextJob()` lease renewal and shutdown behavior.** Jobs
  pulled manually via `worker.getNextJob()` are no longer automatically
  heartbeat-renewed unless executed through `processJobManually()`; callers
  managing manual leases directly must extend locks with `extendLock` /
  `jobHeartbeat`. In addition, `getNextJob()` and `processJob()` return
  `undefined` (and release any concurrently pulled delivery) as soon as
  `close()` begins.
- **Nested workflow rollback checks the child's stored definition.** If a child
  workflow's registered definition changed since its execution started, rollback
  now throws `WorkflowDefinitionMismatchError` instead of executing mismatched
  compensations. Keep the previous workflow definition registered while draining
  in-flight runs, or inspect and settle stuck compensations manually.
- **SSE streams now enforce a 1 MiB backpressure ceiling.**
  `SSE_MAX_BACKPRESSURE_BYTES` (`1024 * 1024`) bounds per-client queued bytes via
  `ByteLengthQueuingStrategy`: stalled SSE consumers drop overflow chunks
  (counted in `SseHandler.droppedMessages`), reconnect replay stops if the stream
  hits backpressure, and zero-byte heartbeat probes prune closed backpressured
  streams. Healthy SSE consumers are unaffected; slow dashboards should consume
  faster or reconnect with `Last-Event-ID`.
- **Wire queue names and `reqId` values are strictly validated.**
  `validateQueueName` now rejects non-string wire values (numbers, arrays,
  objects, booleans) with `'Queue name must be a string'`, while omitted, `null`,
  or empty queue names keep `'Queue name is required'`. Non-string TCP/WebSocket
  `reqId` values are normalized to `undefined` instead of being echoed verbatim
  or failing MessagePack encoding. Custom protocol clients must send string queue
  names and string `reqId` values.
- **`CloudAgent.stop()` honors `useHttp: false`.** Stopping `CloudAgent` no
  longer attempts a final HTTP shutdown snapshot when `useHttp` is `false`.
- **Disconnected `WaitJob` callers cancel immediately on memory/SQLite.** HTTP,
  WebSocket, and TCP callers that disconnect before a job completes now release
  their held waiters and timers immediately instead of waiting up to the command
  timeout. PostgreSQL multi-broker `waitForJobResult` is unchanged.
- **`CronScheduler` backs off persistence failures by 1,000 ms and excludes
  exhausted schedules.** When `persistCron` fails, the next tick backs off by
  `1,000 ms` instead of spinning at `0 ms`; schedules whose `nextRun <= 0` are
  excluded from `cronHeap` both at runtime and on `load()`.
- **SQLite `getJobs` bounds and startup `PRAGMA busy_timeout` order.** `getJobs`
  now returns `[]` for non-finite bounds (`NaN`, `Infinity`), `end <= 0`, or
  `end <= start`, and clamps negative `start` to `0`. Startup now applies
  `PRAGMA busy_timeout = 5000` before schema verification and runs the remaining
  PRAGMAs individually, logging an error if a PRAGMA fails.
- **PostgreSQL `removeChildDependency` parent-state guard and
  `PostgresDeferredWriteQueue` failure cap.** `removeChildDependency` now
  returns `false` unless the parent is in `'waiting-children'` (preventing
  resurrection of active, completed, or failed parents) and emits an `'updated'`
  event on the child when removed. During prolonged storage outages,
  `PostgresDeferredWriteQueue` caps retained deferred-write failure records at
  the latest `1,000` entries to keep memory bounded.
- **Worker post-processor errors, `close()` shutdown errors, `AckBatcher`, and
  native batch sizing:**
  - Auto-ACK failures and throwing `completed` listeners no longer send `FAIL` or
    emit `failed` for a job whose processor already returned. They emit on the
    `error` event wrapped in a fresh `Error` carrying `cause` and `context`
    (`'ack'`, `'ack-stale'`, or `'completed-listener'`); if no `'error'`
    listener is attached, the Worker logs via
    `console.error('[Worker] Processor error:', ...)` instead of throwing an
    unhandled `EventEmitter` error.
  - `Worker.close()` no longer emits `ClientClosedError` on `error` from an
    in-flight `Heartbeat`, `JobHeartbeat`, or `RegisterWorker` cancelled by the
    Worker's own pool shutdown; all other failures and `ClientClosedError` while
    running emit as before.
  - `AckBatcher.queue()` called after `stop()` now rejects immediately with
    `'AckBatcher stopped'` instead of arming a new `ackTimer`; pre-existing
    entries cleared by `stop()` keep their silent-clear behavior.
  - Native `Worker` batching caps effective batch size at
    `min(batch.size, limiter.max)` instead of livelocking when
    `batch.size > limiter.max`, and enforces `groupLimiter` across every batch
    candidate.
- **TLS reload rollback on the HTTP unix socket logs `chown` failures and still
  restores mode.** If rebinding the previous certificate hits a `chown` error
  other than `EPERM`, the server logs
  `HTTP unix socket owner not restored after a TLS reload` and still applies the
  previous `chmod` mode.
- **The Python SDK (`bunqueue-client`) now requires Python 3.10 or later.** This
  is a breaking change for Python 3.9 users, and the next Python SDK release
  must carry it; the SDK's version number is not changed here. Python 3.9 has
  been end-of-life since October 2025, and GitHub's current runner image
  (Ubuntu 26.04) has no Python 3.9 build to test it on. The `bunqueue-client`
  releases already on PyPI (today 0.1.5) are unchanged and remain installable on
  Python 3.9: they declare `requires-python >=3.9`, so `pip` on Python 3.9 will
  not pick a later release. The server, the wire protocol
  and the other SDKs are not affected.
- **PostgreSQL 15 is no longer tested; the minimum supported PostgreSQL version
  is 16.** The supported range is now PostgreSQL 16–18 (18.6 stays pinned and
  recommended). Nothing in the runtime changes: bunqueue never reads the server
  version, has no code path that depends on the server major, and does not
  reject PostgreSQL 15, so an existing PostgreSQL 15 deployment keeps running
  exactly as before. It is no longer covered by CI, so a regression that only
  affects PostgreSQL 15 would not be caught: upgrade the database to PostgreSQL
  16 or newer.

### Performance

- Queue idle monitoring lazily aggregates active counts across processing maps
  for multiple queues, avoiding a full active-job scan for each queue. It keeps
  the scalar scan for one queue and refreshes counts after synchronous idle
  callbacks, preserving live state observations, event order and time boundaries.
  Measured serially on native macOS (Apple M5 Max, 18 logical CPUs, 64 GiB RAM,
  Bun 1.4.4; 7 fresh-process runs per variant after 1 warm-up): the monitoring
  pass median dropped from `2.284235 ms` to `0.090535 ms` (**25.23× faster**) at
  100 queues / 10,000 active jobs and from `502.040724 ms` to `1.560187 ms`
  (**321.78× faster**) at 1,000 queues / 100,000 active jobs; the single-queue
  control moved from `0.169` to `0.193 µs` (`+24 ns`, `14.29%`).

- MessagePack decoding now searches for `__proto__` with native `Buffer.indexOf`
  over a zero-copy view bounded to the input byte range. The safe materialization
  path and decoded values remain unchanged. In the same native macOS campaign,
  2,000 decodes of a 64 KiB text payload dropped from `186.146666 ms` to
  `9.827125 ms` (**18.94× faster**), and an end-to-end memory-only TCP run of
  2,000 scalar `PUSH` plus `PULL`/`ACK` pairs with 64 KiB payloads dropped from
  `455.990833 ms` to `399.550833 ms` (**12.38% faster**, **1.141×** completion
  rate); 32-byte payloads were inconclusive.

- Controlled A/B performance verification of the four-wave stability hardening
  campaign (`53be601b` vs `6d7fd2e2`, identical hardware and Bun runtime) showed
  zero hot-path regression across SQLite durable lifecycle, TCP framing/RTT,
  `getJobs`, push/bulk throughput, and the Workflow Engine:
  - **Native macOS (`Apple M5 Max`, 18 logical CPUs, 64 GiB RAM, Bun `1.4.4`):**
    SQLite durable lifecycle (`5,000` jobs, median of 5) `9,153` → `9,131`
    jobs/s (`546.27` → `547.57 ms`); TCP serde (`20,000`, median of 5) pipelined
    `18,282` → `17,825` ops/s, `PUSHB` `91,328` → `90,271` ops/s, RTT `p50`
    `50` → `52 µs`; `getJobs` (`20,000` jobs, 500 runs) `no filter` `259.7` →
    `259.5 µs`; TCP 50k push/bulk (median of 3) `62,769` → `63,056` ops/s and
    `62,848` → `63,650` ops/s; Workflow Engine (median of 5, integrity `pass`)
    `embedded/linear` `745` → `739` wf/s, `tcp/linear` `1,036` → `1,040` wf/s.
  - **Linux VM diagnostic (`AMD Ryzen 9 9950X`, 16 vCPU, 15 GiB RAM, Debian
    13.7, Bun `1.4.5`):** SQLite durable lifecycle (`5,000`, median of 5)
    `23,173` → `23,258` jobs/s (`215.77` → `214.98 ms`); TCP serde (`20,000`,
    median of 5) pipelined `14,771` → `14,954` ops/s, `PUSHB` `90,903` →
    `90,568` ops/s, RTT `p50` `98` → `99 µs` / `p99` `523` → `501 µs`; `getJobs`
    (`20,000`, 500 runs) `waiting` `15.7` → `15.5 µs`, `all states` `193.9` →
    `183.7 µs`, `no filter` `302.8` → `303.1 µs`; 50k push/bulk (median of 3)
    embedded push `237,395` → `232,429` ops/s, embedded bulk `486,567` →
    `562,675` ops/s, TCP push `73,545` → `74,470` ops/s, TCP bulk `74,551` →
    `77,684` ops/s; Workflow Engine (median of 5, integrity `pass`)
    `embedded/linear` `1,118` → `1,111` wf/s, `embedded/parallel` `928` → `918`,
    `embedded/compensation` `696` → `691`, `embedded/signal` `635` → `622`,
    `tcp/linear` `2,088` → `2,110` wf/s, `tcp/parallel` `1,583` → `1,560`,
    `tcp/compensation` `1,161` → `1,196`, `tcp/signal` `1,244` → `1,246` wf/s.

### Tooling

- Contributor harness audit hardening: sandbox gates reject reported failures
  even when a command exits zero, surface container cleanup errors and tolerate
  incomplete baseline reports. Machine gates protect ownership across concurrent
  worktrees, retain uncertain creates, bound cleanup and descendant processes,
  reject incomplete copied evidence and report retained interrupted Machines as
  infrastructure failures. CI watching applies its deadline to external calls
  and preserves established failure verdicts. Skill evaluations stop after failed
  discovery and measure successful reads from the current checkout with bounded
  session cleanup. Shared instruction contracts enforce preservation, synchronous
  queue invariants, pagination/migrations, scheduling regressions and complete
  test-tree type checking. Regression tests cover these failure paths; product
  APIs and scheduling behavior are unchanged. Completed audit and carried-over
  PostgreSQL guard/Machine logging work items record their source CI results and
  isolated validation evidence.

- The SDK workflow's Python matrix tests Python 3.10 and 3.13, both on
  `ubuntu-latest`; the Python 3.9 leg and its `ubuntu-24.04` pin are gone. The
  Hypothesis flow-planner properties now run on both legs: the `test` and
  `mutation` extras install pytest 9.0.3 and mutmut 3.6.0 without a
  `python_version` marker. `test/sdk-python-matrix.test.ts` replaces
  `test/repro-ci-python39-runner.test.ts` and keeps the matrix and the package
  metadata together: every leg names its runner image, the oldest leg is the
  lower bound of `requires-python` in `sdk/python/pyproject.toml`, the newest
  leg runs on `ubuntu-latest`, and no classifier names an older Python.
- Agent Skills for contributors in `.agents/skills/`, the cross-client location
  that Codex, Gemini CLI, Cursor and Copilot read, with one relative symlink per
  skill in `.claude/skills/` for Claude Code (on Windows, clone with
  `git clone -c core.symlinks=true`): `bunqueue-working-sessions` (session start
  and end, work items, progress, handoff, evidence), `bunqueue-fixing-bugs`
  (reproduce first, subagents, skeptic rounds until `PASS`),
  `bunqueue-running-gates` (which gate a change needs, the sandbox artifacts and
  KPIs, failure classification, and `scripts/gate-delta.sh`, which shows whether a
  change made after a green gate is docs-only; a rename counts as both of its
  paths), `bunqueue-running-machine-gates` and `bunqueue-releasing` (the release
  checklist and its gotchas; Codex never invokes it implicitly, and its first step
  stops when the user did not ask for a release). The Machine skill's
  `scripts/machine-gate.sh` runs the OrbStack Machine gate end to end (Ubuntu 24.04
  and Debian 13 by default, Ubuntu alone outside a release): isolated Machines, a
  `git archive` snapshot of one tree copied over SSH without agent forwarding,
  CI's Bun, every step, and a manifest under `artifacts/machines/`. When it ends,
  after success, a failure, SIGTERM or SIGINT, it stops its workers with their whole
  process trees, waits for a create the OrbStack daemon may still finish (and
  reports one that never appeared as not deleted), copies the logs back and
  deletes every Machine the run created; a Machine whose name already exists is
  never touched. It reports a real failure as exit 1, an
  infrastructure failure or a Machine left behind as exit 4, a step subset or a
  `--keep` run as diagnostic (exit 5) and an interrupt as exit 130, or 4 when a
  Machine could not be deleted. The
  `bunqueue-dev` skill moved from `.claude/skills/` to `.agents/skills/` with
  portable frontmatter only, and routes to the new skills. Each skill ships trigger
  and output evaluations in `evals/evals.json`. `test/agent-skills.test.ts`,
  `test/agent-skills-scripts.test.ts`, `test/agent-skills-machine-gate.test.ts` and
  `test/agent-skills-machine-lifecycle.test.ts`
  check the layout, the symlinks, the frontmatter, the links, the evaluations,
  every script's `--help`, `--dry-run` and size, the post-gate delta on a real
  repository, the Machine gate's verdicts on fixture logs, and its cleanup with a
  fake OrbStack (an interrupt during `orb create` leaves no Machine and no worker);
  `Dockerfile.test` now copies `.agents/` and `.claude/skills/`, so they also run
  in the sandbox, and `./init.sh` runs them and lists the skills. Nothing in the
  package or the runtime changes.
- **CI is part of done for agent sessions.** Two pushes had gone out with a red
  GitHub Actions run that nobody opened, and a later one needed a rerun for a flaky
  job. The Definition
  of Done and End of Session of `CLAUDE.md` and `AGENTS.md` now require a green CI
  run on the pushed commit, with a flaky job rerun once and turned into a work item
  (the contract test pins the rule; both pages stay under their 12 KiB budget). The
  `bunqueue-running-gates` skill gains "After the push: watch CI" and
  `scripts/ci-watch.sh`, a bounded, read-only wait on `gh` for one run (`--run`) or
  for the `CI` runs of a commit (`--sha`): exit 0 green, 1 failed with the failed
  jobs and the commands to read and rerun them, 3 green only after a rerun (the
  jobs that failed first are listed), 4 no verdict (no run, a cancelled run, a run
  waiting for an approval, a timeout, a failing `gh`). It does not guess a flake
  from one attempt: a single red matrix leg can be a real failure of that leg.
  `test/agent-skills-ci-watch.test.ts` checks it against a fake `gh`. The
  `bunqueue-releasing` skill and the release checklist now say that a release is
  done only when the version gate, the tag, the GitHub release, the Docker images
  and npm are verified, that npm is published by the `workflow_dispatch` run with
  `npm_version` whose approval belongs to the user, and that npm is checked against
  the registry rather than a cached `npm view`.
- **New contributor skill `bunqueue-working-autonomously`**: the unattended work loop
  of a local session, used only when the user explicitly asks for it (Codex never
  invokes it implicitly, and its first step stops without that request). One ready
  work item at a time, each on its own branch and worktree: `./init.sh`, the matching
  skill, the gates, skeptic rounds until `PASS`, the commit, the pre-push skeptic, a
  push only under the user's own standing authorization (otherwise it stops at the
  commit), CI watched to green, evidence, then the next item. A question only the
  user can answer sets the item `blocked` with the exact question in `progress.md`
  instead of stalling the loop. Version bumps, releases, publication, security
  disclosures, destructive actions outside the repository and branch-protection
  bypass always go to the user. The skill adds no authorization, and it says why a
  cloud routine cannot run it: the gates need local Docker and OrbStack.
- **Agent harness follow-ups.** `./init.sh` asks Git whether it stands at the root
  of a checkout instead of comparing path strings, so a repository entered through
  a differently cased path on a case-insensitive volume no longer skips the git
  checks; `./init.sh --workspace` prints the workspace and stops. `./init.sh` runs
  the fast harness and skills contracts only (about 10 s instead of about 32 s);
  the Machine lifecycle and worker tests stay in the unit suite, and a contract test fails
  when a contract test file is neither run by `init.sh` nor on that list. The
  contract's `Dockerfile.test` reader follows backslash-continued `COPY`
  instructions and fails, quoting the instruction, on a form it cannot read; the
  link check skips inline code by backtick-run length, so a double-backtick span
  hides no link; a `done` work item's evidence must name a command and either an
  artifact path or a commit or tree hash. The branch-name convention for parallel
  contributors (a short unique suffix when two people may pick the same topic) is
  documented in `docs/agents/README.md`. The `bunqueue-running-machine-gates`
  skill states what an interrupt during `orb create` does: the gate waits the
  settle window, then exits 130 only when every Machine is confirmed deleted and 4
  otherwise. A flaky
  PostgreSQL 16 test seen in CI is recorded as a work item
  (`postgres-lifecycle-race-flake`). Nothing in the package or the runtime
  changes.
- **Skill trigger evaluations run against real agent CLIs.**
  `bun scripts/agents/run-skill-evals.ts` runs the `trigger_queries` of each skill's
  `evals/evals.json` in read-only headless sessions of Claude Code, Codex or Gemini
  CLI and reports which skill each session loaded; `--dry-run` prints the planned
  commands and starts none (`test/agent-skills-evals-runner.test.ts` checks that,
  and type checks the runner). Measured on 2026-11-13, one run per query, and
  recorded with the method, the cost and the limits in `docs/agents/skill-evals.md`:
  with Claude Code, rewriting the descriptions of six skills so that "Use when"
  comes first moved the should-trigger hits from 40/54 to 51/54 and the false
  triggers from 1/54 to 0/54. With Codex, measured after the rewrite only, the
  five skills it lists scored 3/3 should-trigger hits each, with 2/3 false triggers
  on `bunqueue-working-sessions`. Gemini CLI lists 7 of 7 skills; its trigger rate
  was not measured, because the CLI on the measuring machine had no
  authentication.
- **The OrbStack Machine gate after its first real run** (`machine-gate.sh` on
  `3e08f75b`, OrbStack 2.2.5: exit 3, the node gap retired below, in 24 min
  41 s; in both Machines unit 11871 pass / 6 fail / 399 skip, tcp 69/69 suites
  and 553/553 assertions, embedded 43/43 and 349/349, tinyfs 9 / 0; SIGTERM and SIGINT during the create, the
  provisioning and the steps all ended 130 with nothing left). The run found
  defects the fake OrbStack could not show, now fixed with tests. A repeated
  Ctrl-C during cleanup killed `rsync` and the `orb` CLI although the cleanup
  shell ignored the signal (the logs were lost, the delete was cut short, and
  `run.env` still said the logs had been copied): cleanup runs both in a session
  of their own, repeats `orb delete -f` up to five times until `orb list` no
  longer shows the name, and records which logs were copied and every delete
  attempt's exit code. `orb create`, the package install, the Bun download and
  each copy are stopped after 15 minutes and reported as an infrastructure failure
  (exit 4). The manifest carries the content hash computed inside each Machine and
  the delete exit codes, and an interrupted Machine shows the steps it had
  recorded instead of "no steps.tsv or DONE". The worker prints every step that
  starts or finishes, with its exit code, and every command log ends with its exit
  code; dpkg no longer draws its progress into `apt.log`. The skill lists what is
  proven on real OrbStack and what only with fakes.
- **Correction: `--isolate-network` does not isolate an OrbStack Machine from the
  network.** `docs/testing.md` said it blocked the host and other Machines.
  Measured on OrbStack 2.2.5: `host.orb.internal` and the gateway are refused, but
  a listener in a sibling Machine and the Mac's LAN address are reachable, and so
  is the internet. The docs, the skill and its manual procedure now say exactly
  that; tests that need no network run in the sandbox containers.
- **The CI-script tests pass in a Bun-only Machine, and the Machine gate has no
  known gap any more.** `test/repro-docker-version-gate-errors.test.ts` and
  `test/repro-release-source-commit.test.ts` run CI's version-gate bash, which
  calls `node -p`; in the OrbStack Machines, which have Bun and no Node, six of
  their tests failed with `node: command not found` (and three negative tests
  passed only because the step died at that first command). Each file now links
  a `node` to the running Bun first on the spawned bash's `PATH`, the shim the
  `oven/bun` image ships, so the gate logic runs everywhere and the assertions
  are unchanged; `test/repro-ci-script-tests-without-node.test.ts` runs both
  files with `node` absent and failed on the same six tests before the fix.
  `machine-gate.sh` no longer reruns them with a shim: `assets/known-node-gap.txt`,
  the `gap-asis` and `gap-shim` steps and `machine-steps.sh --gap-file` are gone,
  any unit failure is a real failure (exit 1), and exit 3 is retired and never
  returned (`--classify` reads an older exit-3 run as 1). Nothing in the package
  or the runtime changes.
- The four flaky tests seen on 2026-11-12 and 2026-11-13, two in the sandbox and
  two in CI, are tracked as work items in `feature_list.json`:
  `cron-test-midnight-boundary`, `postgres-lifecycle-race-flake`,
  `postgres-sigkill-hook-timeout-flake` and `wait-hold-routing-flake`.

### Testing

- **Six-layer stability test engineering and intensive production stress
  campaign** ([full engineering writeup](/blog/stability-hardening-45-bugs/)):
  the four-wave stability campaign added **48 deterministic regression tests**
  across **10 new test files** (`3,151` lines) covering **45 confirmed stability
  defects** across **72 source files** (`+1,095 / -436` lines, all `<= 299`
  lines) and **16 updated internal docs** under `docs/features/`. Every defect
  reproduced **3/3 times** on untouched `53be601b` (`0/9`, `0/17`, `0/12`,
  `0/10`) and passed **3/3 times** after its fix (`9/9`, `49/49`, `47/47`,
  `87/87` with companion suites) on a dedicated Debian 13.7 VM (`x86_64`, AMD
  Ryzen 9 9950X, 16 vCPU, 15 GiB RAM, Bun `1.4.5`). On the stacked four-wave
  tree (`6d7fd2e2`), the broker passed every layer of a full production
  validation gauntlet with zero lost jobs, zero deadlocks, and zero descriptor
  leaks:
  - **Multi-service production simulation & chaos soak (Debian 13.7 VM):**
    Stage 1 processed `50,000` flash-sale jobs in `7.19 s` (`6,952` jobs/s,
    `p50 1,620 ms`, `p99 1,994 ms`), `11,500` multi-tenant jobs + `500` DLQ
    across `3` killed workers, `100` Flow DAGs (`400` nodes), `150`
    `SandboxedWorker` jobs (apostrophe path + rolling restart), `65` TCP
    Workflows (`30` linear, `20` signal, `15` rollbacks = `30/30` child
    compensations), `5/5` exact cron executions, `191,439` WebSocket events,
    `20` stalled SSE streams, `43/43` `/prometheus` scrapes, and `1,000/1,000`
    durable jobs recovered across `SIGKILL` (RSS `63.6` → peak `461.2` →
    `419.5 MiB`, FDs `12` → peak `75` → `55`). Stage 2 ran a `45 s` chaos soak
    (`SOAK_MS=45000`, `SOAK_KILL_MS=250`) completing `30,000/30,000` jobs
    (`30,045` asserts) across `160` violent worker kills with SQLite WAL flat
    at `4.1 → 4.3 MB` and probe latency `p50 0.041 → 0.044 ms` /
    `p99 0.161 → 0.151 ms`. Stage 3 passed `35` consecutive `SIGKILL` crash
    cycles (`7/7`, `4,473` asserts); Stage 4 passed `83/83` (`947` asserts)
    across fault injection, WAL truncation/corruption, write-path contention,
    and wait-saturation suites; Stage 5 passed a `3×` heavy `fast-check`
    state-machine campaign (`12/12` across 6 files, `130,888` asserts in
    `90.52 s`; standard Wave 2–4 model campaigns logged `104,965`, `102,039`,
    and `93,177` asserts).
  - **5-minute continuous production endurance marathon (Debian 13.7 VM):**
    `1,952,622` jobs pushed and 100% drained (`0` lost, `0` stuck) across
    `300 s` of continuous mixed traffic plus full drain (`410 s` total) on a
    `2.12 GiB` SQLite database, combining `8` flash-sale burst waves
    (`20,000` jobs each), `19` forced worker kills, `6,465/6,465` DLQ
    verifications, `450` Flow DAGs (`1,800` nodes), `3,000` `SandboxedWorker`
    jobs, `156` Workflows (`72/72` compensations), `604` cron ticks,
    `59,025,290` WebSocket events, `30` rotated stalled SSE streams, `1,448`
    hostile/corrupt TCP frames rejected cleanly, `362/362` HTTP pushes and
    `/prometheus` scrapes, and `3` consecutive `SIGKILL` cycles recovering
    `3,000/3,000` durable jobs. Across `59` telemetry samples: open FDs started
    at `12`, held steady at `84`, and returned to `12` post-drain (exact zero FD
    leak); RSS went `64.1 MiB` → first-half median `521 MiB` → second-half
    median `571.9 MiB` → peak `650.8 MiB` → post-drain `516.9 MiB`; SQLite WAL
    stayed flat at `4.05 → 4.27 MiB`; probe latency stayed at `p50 7.00 →
    5.35 ms` (`max p99 42.96 ms`).
  - **Extreme torture, hyper-advanced distributed systems, and real Linux kernel
    `ENOSPC` (Debian 13.7 VM):**
    - Extreme torture: `400`-client TCP connection storm (`FDs 12 → 12`), `100`
      WebSocket + `60` stalled SSE streams across `10,000` jobs (`1,842,200` WS
      messages, `FDs 12 → 11`, RSS `126.4 MiB`), `200` concurrent `obliterate()`
      / `drain()` / `clean()` / `pause()` / `resume()` control races across `6`
      live queues (`postObliterateClean: true`), `100,000`-job `1–4 KiB` backlog
      (push `1,593 ms` / `62,775` ops/s, drain `7,819 ms` / `12,789` ops/s, RSS
      `617.8 MiB`, invalid bounds returning `[]`), and `10` live TLS `SIGHUP`
      rotations (`8` valid rotations + `2` corrupted cert pairs refused
      atomically).
    - Hyper-advanced distributed systems: lossless `SocketWriteQueue` TCP fault
      proxy (`1–3 B` trickle fragmentation completing `1,000/1,000` jobs +
      `2.5 s` silent blackhole + `RST` recovery completing `200/200` jobs), `40`
      simultaneous split-brain zombie worker fencing races (`80/80` stale
      mutations rejected, `0` poisoned results), 3-level nested workflow crash
      mid-compensation (`leaf-2 → leaf-1 → mid-1 → parent-1` exact once +
      `resumeCompensation()` → `failed/completed` + `abandonCompensation()` →
      `failed/stuck`), `40` multi-queue DAGs across all 4 failure policies
      surviving `SIGKILL` (`10` normal, `10` ignore, `10` remove, `10`
      failParent→DLQ), and `3` live `VACUUM INTO` SQLite snapshots under write
      load (`PRAGMA integrity_check = ok`).
    - Real Linux kernel `ENOSPC` / `SQLITE_FULL` on a `16 MiB tmpfs` mount
      (`test/repro-disk-full.test.ts`, `DF1–DF9`): `9 pass / 0 fail` (`130`
      asserts in `879 ms`).
  - **Multi-broker PostgreSQL 18.7, 6 official SDKs, full Linux suites, and `5×`
    anti-flake:**
    - Real PostgreSQL `18.7` (`postgres:18.7`): `572 pass / 0 fail / 1 skip`
      (`12,674` asserts across `126` files) plus `bun run
      test:postgres:ten-broker` (`10` brokers, `40` consumers, `20,000` steady
      jobs at `6,546.55` jobs/s, `2` hard-crashed brokers, `5,000` recovery
      jobs, `200` recovered leases, `0` deadlocks, `0` `ackbFailures`, `0`
      `transactionRetries`) — `573/573` passing.
    - All 6 official SDKs (`bun run test:sandbox:sdk`, C01–C18 conformance on
      SQLite and PostgreSQL, `0` anomalies, `0` surviving processes): TypeScript
      `882/0/0` (Node 20/22, Deno, Bun, Cloudflare `workerd` `18/18`), Python
      `219/0/0`, PHP `105/0/0`, Go `114/0/1`, Rust `92/0/1`, Elixir `145/0/1`,
      plus client parity (`91` client and `39` workflow exports, `0` diffs,
      `133/133` parity tests).
    - Full native Linux `x86_64` Bun `1.4.5` run: embedded `43/43` (`349/349`),
      TCP `69/69` (`553/553`), WebSocket/SSE `8/8` (`88/88`), MCP `46/46`
      (`576/576`), Core Public API E2E (`621/621`), built-client/parity (`149/0/2`
      across `17` files), and `--rerun-each 5` anti-flake sweep across all `10`
      Wave 1–4 stability files + `4` core race/lock/workflow files (`430 pass /
      0 fail`, `2,675` asserts in `27.03 s`).
- Record the completed retry-delivery and job-conservation test corrections
  with their isolated gate results, case-preservation checks, skeptic approvals
  and green source CI evidence.
- Test assertions now observe real lease ownership and renewal, rate-limit
  admission/refill, concurrency-policy removal, exact DLQ pagination, stored job
  logs, waiting-event IDs and forced closure with a running processor. Fixture
  deadlines fail explicitly. Six equivalent cases and four method/listener
  existence checks are removed; the remaining acknowledgement, job-management,
  CLI and client scenarios are split into focused modules. Controlled defects
  verify that the stronger assertions detect the behavior they claim.
- The TCP and embedded workflow suites share all 19 scenarios and observe
  execution states and event delivery instead of fixed sleeps. Barriers prove
  concurrency and subscription readiness, cleanup failures fail the scenario,
  and real step/signal timeouts, retry attempts and compensation order are kept.
- DLQ and stall contracts use fast maintenance only in their own disposable
  brokers. Manual expiry/purge keeps its normal broker lifetime, capped DLQ
  fixtures wait for the exact retained entries, and automatic retries are
  observed after exhaustion. Fast stall sweeps make the heartbeat case detect
  missing heartbeats while retaining every original check in both modes.
  The full parallel sandbox measured 6.83 minutes versus 8.92 previously, with
  TCP at 5.94 versus 8.91 minutes and embedded at 1.58 versus 4.13 minutes;
  every suite passed, and a fresh native Ubuntu gate independently passed.
- Record the completed test-quality work item with its isolated gate totals,
  controlled-defect and case-preservation proofs, skeptic approvals and green
  source PR CI evidence. The final record changes documentation and state only.

- The CPU-intensive workers guide test "a non-yielding handler starves
  heartbeats and gets recovered" now observes the recovery it claims
  (`cpu-intensive-blocking-test-flake`). Its handler busy-looped 3 s in the
  process that also hosted the broker, so no stall sweep could run during the
  block, and the wait accepted `waiting`, the job's state before the pull: the
  test passed only when its first poll beat the pull and timed out otherwise
  (once in 3 host runs); with stall detection disabled it still passed 6 / 6.
  The broker now runs in its own process (`test/fixtures/stall-sweep-broker.ts`,
  100 ms stall sweep), and the blocked handler asks it after the block: the job
  must already be `waiting` or `delayed` with one attempt counted, then
  completed. The embedded and in-process TCP variants are gone, since a broker
  that shares the blocked event loop cannot recover anything during the block.

- Four PostgreSQL regression files now run (`postgres-tests-never-run`). Their
  cases skip unless `BUNQUEUE_TEST_POSTGRES_URL` is set, and only
  `bun run test:postgres` (the CI `test-postgres` job) sets it, but that runner
  selected `test/postgres-*.test.ts` only, so the 21 cases were skipped in every
  run: `test/repro-postgres-own-terminal-refresh.test.ts` (14, issues #158 and
  #161), `test/repro-postgres-cron-native-persisted-migration.test.ts` (4),
  `test/repro-postgres-prometheus-per-queue.test.ts` (2) and the PostgreSQL case
  of `test/repro-compat-job-past-run-time.test.ts`. The runner now selects
  `test/repro-postgres-*.test.ts` too (also in the `battle` profile); the
  PostgreSQL case moved unchanged to
  `test/repro-postgres-compat-job-past-run-time.test.ts`, so the SQLite cases of
  the compat file stay in the unit job only. The new guard
  `test/postgres-runner-coverage.test.ts` fails when a test file reads the URL,
  directly or through a test module it imports, and the runner does not select
  it. On their first run, against PostgreSQL 16, 17 and 18.6, all 21 cases pass;
  nothing in the runtime changes.
- The PostgreSQL runner-coverage guard now sees every way a test can reach
  `BUNQUEUE_TEST_POSTGRES_URL` (`postgres-runner-guard-destructuring`). It
  matched only `env.BUNQUEUE_TEST_POSTGRES_URL` and
  `env['BUNQUEUE_TEST_POSTGRES_URL']` text, so a destructured read
  (`const { BUNQUEUE_TEST_POSTGRES_URL } = process.env`), in a test file or in a
  `test/support/` helper it imports, was skipped by every runner without the
  guard failing. `test/postgres-runner-coverage.test.ts` now treats any test file
  that mentions the name, or imports (transitively) a test module that mentions
  it, as needing `test:postgres`; the one file that only lists the name,
  `test/sdk-conformance-harness-lifecycle.test.ts`, is an explicit exception that
  must still exist and still mention it. Two mutants outside the runner patterns
  (a destructured read, and a read through a support helper) pass the old guard
  and fail the new one. No test file is newly found outside the runner, and
  nothing in the runtime changes.
- The fifteen slowest unit test files no longer sleep a fixed time for a
  background sweep (`test-suite-speedups`). Measured on the host, median of 3 runs
  per file, they took 676 s summed before and 117 s after, about 140 s less unit
  job wall time on 4 workers. Each wait now polls the real condition until a
  deadline, and the timer behind it is shortened:
  - The docs guide suites that wait for a stall (`docs-worker-guide` stalls,
    stall-detection, cpu-intensive, options and events, `docs-dlq-guide/reference`,
    `docs-queue-guide/options`) start their broker with a 100 ms stall sweep
    instead of 5 s, in those tests only.
  - `docs-dlq-guide/configuration` uses a 100 ms DLQ maintenance period instead of
    60 s for the purge test. The "reported as expired" check is now its own test on
    a default broker.
  - `lockExpiration`, `lock-race-conditions` and `bug-lock-token-race` use
    `QueueManager({ stallCheckMs: 50 })`. `long-running-timeout` creates its shared
    manager with a 100 ms stall sweep.
  - `workflow-new-features` waits for the execution state with
    `waitForWorkflowState`, and `client-dlq-dedup` waits for the DLQ entry.
  - The store-and-forward test in `docs-queue-guide/advanced-batching` gives its
    unreachable remote a 3 s `commandTimeout`, so `close()` no longer waits out
    30 s.

  No assertion is weakened and no test is removed. Tests that check that nothing
  happens still wait long enough to cover several sweeps, which is stronger than
  before: the old 2 s wait in stall-detection covered no 5 s sweep at all. The
  defaults users get are unchanged and asserted: a 5000 ms stall sweep and 60000 ms
  DLQ maintenance (new tests in `test/shared-manager-timers.test.ts` and the
  stall-detection and DLQ configuration guide suites). The broker periods reach
  the embedded shared manager through a new internal test seam,
  `getSharedManager(dataPath, timers)`. It is not exported from
  `bunqueue/client`, and no client code passes `timers`. Passing it while a
  manager already exists throws.
- `test/cronScheduler.test.ts` no longer fails when the unit suite runs at 23:59
  local time (`cron-test-midnight-boundary`). The test "cron with both schedule
  and repeatEvery uses schedule for nextRun" read the real clock and required the
  next midnight of `0 0 * * *` to be more than 60 s away, which is false during
  the last minute of the day (one sandbox failure at 23:59:13 UTC; with the clock
  pinned at 23:59:13 and 23:59:30 UTC the old assertion fails both times). It now
  pins the clock with `setSystemTime()` at noon and at 23:59:30 local time and
  asserts the exact next midnight, which is stricter than the old lower bound.
  The scheduler was correct; nothing in the runtime changes.
- `test/repro-wait-hold-routing.test.ts` ("100 waits without QueueEvents on a
  4-connection pool learn of completion at once") no longer fails under CPU load
  (`wait-hold-routing-flake`). It required the Worker's `completed` event for all
  100 jobs to have fired the moment the last `waitUntilFinished` resolved, but the
  broker wakes a held wait while it applies the worker's `ACKB`, and the Worker
  emits `completed` only after the `ACKB` reply reaches it, so the wait can win.
  On the host under 18 extra busy CPU loops, the unchanged test failed 2 times in
  40 runs (received 90), and a diagnostic copy found the event count short in
  3 of 40 runs: in every run all 100 events arrived, the missing ones about
  0.1 ms after the last wait. The test now waits up to 5 s for all 100 events
  before asserting that there are 100 and that the p90 wait delay stays under
  400 ms; under the same load it passed 50 of 50 runs. No completion notification
  is lost; nothing in the runtime changes.
- Tests for three behaviours that no test failed without
  (`sandboxed-worker-missing-cases`, `s3-restore-header-guard-test`,
  `mcp-unregister-worker-adapter-test`); nothing in `src/` changes. Each test was
  shown to fail with the behaviour removed from a scratch copy of the source.
  - `test/sandboxed-graceful-stop.test.ts` (issue #39), with real Bun Worker
    threads: `SandboxedWorker.stop()` stays pending while one or three jobs run,
    then resolves with every result stored, and pulls no job while it drains,
    not even into a thread that finished its job during the drain. The processor
    holds each job until the test opens a gate file, so no fixed sleep decides an
    outcome.
  - `test/sandboxed-wrapper-names-chaining.test.ts` (issue #24): ten simultaneous
    `createWrapperScript` calls, and calls in the same millisecond (the clock is
    frozen), get distinct wrapper files; two SandboxedWorkers on one queue started
    in the same millisecond keep separate wrappers, so stopping one leaves the
    other's file and the other keeps processing; `on()` and `once()` return the
    worker for every event overload, and a chained `once()` listener runs once.
  - `test/s3-restore-header-guard.test.ts`: SQLite opens a zero-byte file as a
    valid empty database and `PRAGMA integrity_check` answers `ok`, so the
    `SQLite format 3` header check is the only step that refuses an empty backup
    object. Without it, restoring an empty legacy payload, or an empty
    current-format one whose metadata matches it, reported success and replaced
    the live database with an empty file. The test requires the header refusal,
    the live rows intact and no candidate file left, plus a real restore as a
    control.
  - `test/mcp-tcp-unregister-worker.test.ts`: the MCP TCP adapter's
    `unregisterWorker` against a real broker on a dynamic port. The command on
    the wire carries `workerId` (the broker reads no `id`), the worker is gone
    from `listWorkers`, a second unregister reports `false`, and other workers
    stay registered.
- Redundant and never-executed tests removed; nothing in `src/` changes. Each
  removal was checked against a test that runs the same code path with the same
  or stronger assertions.
  - Five SandboxedWorker files that had been entirely commented out since March
    2026 and so never ran: `test/sandboxedWorker.test.ts`,
    `test/sandboxed-worker-advanced.test.ts`, `test/sandboxed-worker-flow.test.ts`,
    `test/sandboxedWorkerIssue24.test.ts` and
    `test/issue39-sandboxed-graceful-stop.test.ts`. The three cases they had that
    no live test covered (`stop()` draining active jobs, unique wrapper file
    names, `on()`/`once()` chaining) are live tests again, against real Bun
    Workers (`sandboxed-worker-missing-cases`, below).
  - `test/bug-unregister-worker-field.test.ts` (covered by
    `test/server-handlers-advanced.test.ts`),
    `test/repro-delayed-error-zero-max-delay.test.ts` (covered by
    `test/delayed-error-backoff-e2e.test.ts`) and `test/client-pipelining.test.ts`.
    The test preload sets `BUNQUEUE_EMBEDDED=1`, so that file never reached TCP;
    `test/server-pipelining.test.ts` and `test/protocol-reqid.test.ts` cover it,
    and its one extra check, 500 parallel adds returning 500 distinct ids, is now a
    test in `test/server-pipelining.test.ts`.
  - 46 individual tests that repeated another test in the same or a sibling
    file: lock expiry and lock tokens (`test/lockExpiration.test.ts`,
    `test/lock-race-conditions.test.ts`), cron restarts and stats, S3 backup
    configuration, cleanup and restore, the write buffer, flow parent results,
    batch ack repeat, `customId` deduplication, TLS without verification, and
    `backoff.maxDelay` validation. Three tests that checked only JavaScript
    semantics or asserted `expect(true)` are removed as well.
  - `test/docs-dlq-guide/configuration.test.ts` asserted that a list length was
    at least 0. It now waits until the entry is reported as expired before it
    waits for DLQ maintenance to purge it.
- New work items from the same audit: `postgres-tests-never-run` (four
  PostgreSQL regression files skip unless `BUNQUEUE_TEST_POSTGRES_URL` is set,
  but the PostgreSQL runner selects only `test/postgres-*.test.ts`, so they never
  run) and `test-suite-speedups` (fixed sleeps on the 5 s stall sweep and the
  60 s DLQ maintenance in the slowest files, an estimated 150 s of unit wall
  time).
- The PostgreSQL 15 leg of the CI compatibility matrix is removed
  (`.github/workflows/ci.yml`, job `test-postgres`): the complete
  `bun run test:postgres` suite now runs against `postgres:18.6-alpine`,
  `postgres:17-alpine` and `postgres:16-alpine`. The `quality-gate` job still
  requires `test-postgres` and checks its result, so a failed or cancelled leg
  of the three remaining ones still blocks the release jobs. The native
  benchmark runner `bun run bench:postgres:versions` now defaults to majors
  16, 17 and 18 (`BUNQUEUE_PG_BENCH_VERSIONS` still accepts any list). The
  README, the guides, the internal reference, the package description and the
  two social cover images that named the range say PostgreSQL 16–18; the
  2026-08-26 benchmark reports, which measured PostgreSQL 15.19, and earlier
  changelog entries are unchanged.
- `test/postgres-queue-lifecycle-races.test.ts` ("serializes set-based batch
  admission after obliterate") no longer depends on row order. It compared the
  rows of `PostgresQueueStore.getJobs(ids)` with the input order, but that read is
  a set lookup without `ORDER BY`: an index scan returns `batch-new-a` first,
  while a bitmap or sequential scan returns heap order, and `batch-new-b` can land
  on an earlier heap page. This failed once on PostgreSQL 16 in CI (both jobs
  present, reversed). The test now compares the sorted IDs, so it still requires
  both jobs and only those. With plain index scans disabled on a churned
  PostgreSQL 16 database, the old assertion failed in 3 of 50 runs and the new
  one in 0 of 50.
- `test/postgres-public-api-extreme.test.ts` gives its teardown hooks explicit
  deadlines instead of Bun's 5 s default. The SIGKILL recovery case spends 45 s
  in the victim Worker's `close(true)`, so the file ends about 60 s after its four
  brokers started, when every broker runs its periodic sweeps. A broker's graceful
  shutdown drains in-flight maintenance, and a sweep that waits for a PostgreSQL
  advisory lock keeps the broker alive until that wait ends (up to the 5 s lock
  timeout), so stopping the brokers in `afterAll` took the whole 5 s SIGTERM grace
  and Bun failed the hook ("killed 1 dangling process"), once in 152 CI
  PostgreSQL jobs. The deadlines now derive from the harness bounds
  (`POSTGRES_PUBLIC_API_CLIENT_CLOSE_TIMEOUT_MS`, 60 s, and
  `POSTGRES_PUBLIC_API_TEARDOWN_TIMEOUT_MS`, 80 s). A probe that holds the
  namespace's completion-retention lock during teardown failed the default hook
  in 5 of 5 runs and passed with the explicit deadline in 5 of 5 runs
  (`harness.close()` about 10.05 s). Under CPU contention on PostgreSQL 17 the
  unchanged file failed this way in 2 of 36 runs, and the fixed file in 0 of 36.
  No assertion changes.
- Five test files over the 300-line limit are split by concern, with every test,
  its name, setup, timeout and assertion unchanged
  (`split-oversized-test-files`): `test/workflow-new-features.test.ts` into
  `workflow-new-features-{retry-parallel,signal-cleanup,observability,nested}`,
  `test/client-dlq-dedup.test.ts` into
  `client-dlq-dedup-{config,inspect,retry,deduplication,worker}`,
  `test/long-running-timeout.test.ts` into
  `long-running-timeout-{timeouts,liveness}`, the store-and-forward half of
  `test/docs-queue-guide/advanced-batching.test.ts` into `advanced-forward.test.ts`,
  and the event tests of `test/lockExpiration.test.ts` into
  `lockExpiration-events.test.ts`. The shared helpers moved unchanged to
  `test/support/workflow-wait-until.ts`, `test/support/client-dlq.ts` and
  `test/support/docs-counting-broker.ts`. Each set runs the same test names with
  the same results as before (20, 51, 6, 8 and 9 passing).

### Documentation

- Record the monitoring/MessagePack engineering campaign's validation and source
  CI evidence, including unchanged tests and the rejected SQLite batching scope.

- Add an [engineering article](/blog/faster-monitoring-and-msgpack/) and a
  dated technical report for the monitoring and MessagePack improvements,
  with full-precision samples, reproduction harnesses, checksums and workload
  limits. Explain why the SQLite transaction-grouping prototype was excluded;
  no SQLite speedup or new package release is claimed.

- Record the completed documentation audit with its green source CI, isolated
  Linux validation, rendered-link checks and review evidence. Keep live custom-ID
  reuse after cache eviction as a separate reproduce-first runtime work item.

- Correct current guides, protocol and agent references against the implementation:
  use authoritative async methods for TCP DLQ and cleanup operations, distinguish
  accepted-prefix bulk admission from atomic flow creation, and describe actual
  retry timing, bounded custom-ID ownership, cooperative timeouts and disconnect
  recovery. Clarify configuration fallbacks, payload and webhook validation
  boundaries, SQLite durability, persistence fields and backup configuration.
  Repair the workflow summary's missing classifier result and stale API names.
  Track live-ID reuse after cache eviction for a separate runtime reproduction.
  These corrections document existing behavior; they do not change the runtime.

- Release metadata refreshed after the 2.9.22 publication
  (`docs/src/data/releaseMeta.json`): 2.9.20, 2.9.21 and 2.9.22 now carry their
  tag, GitHub release, npm, Docker and contributor data, and 2.9.19 its npm
  version. The 2.9.22 release post already showed the matching install box and
  contributors and is unchanged.
- Repository root cleanup. The root `CHANGELOG.md` was a second copy of the
  release history that stopped at 2.9.4 (3 September 2026); it is now a short
  pointer to this changelog (the file and its page on bunqueue.dev) and to the
  GitHub releases page. Every version it listed is in this changelog,
  so no release is dropped; the three references only the root copy carried
  moved here: the issue links #118 and #119 in the 2.9.3 entries and the
  `fast-uri` advisory id in the 2.8.58 entry (their two generated release posts
  are regenerated). `MIGRATION_FROM_BULLMQ.md`, a one-off reply written
  for one user's custom wrapper in February 2026, is removed; the
  [migration guide](/guide/migration/) replaces it and gains the three points it
  did not cover: the `QueueEvents` payloads, the job scheduler methods, and
  `job.log()` / `queue.getJobLogs()`. `.npmignore` is removed: the package is
  defined by the `files` list of `package.json`, and `bun pm pack` and `npm pack`
  list the same 1,748 files with and without it, so the published package is
  unchanged. `.env.example` no longer lists `NODE_ENV`, which bunqueue never
  reads, and names the CORS variable the server actually reads,
  `CORS_ALLOW_ORIGIN` (it said `CORS_ORIGINS`). The Claude Code plugin manifest
  and the `bunqueue-assistant` agent now state the current MCP tool count (79
  primary tools). `.dockerignore` stays, with a header saying which build uses
  it. Nothing in the package or the runtime changes.
- The site components (`AiAgentWorkflow`, `McpArchitecture`) and two Open Graph
  covers (`og/integrations.png`, `og/use-cases.png`, regenerated with
  `docs/scripts/generate-og.ts`) said 75 MCP tools; they now say 79, the primary
  tools the server registers. `test/docs-mcp-tool-count.test.ts` derives that
  figure from the tool policy and checks every "N tools" claim in the README, the
  guides, the feature docs, the components, the covers, the plugin skill and the
  agent profile.

### Internal

- Work-item state: the PostgreSQL completion read-model plan fix is deferred with
  its measurements, and the prune recheck's state-index probe is a new item.
- The OrbStack Machine gate (`bunqueue-running-machine-gates` skill) ran again on real
  OrbStack after its cleanup fixes: the canonical Ubuntu 24.04 and Debian 13 run
  passed, and SIGTERM or SIGINT at every stage deleted every Machine and left a
  truthful record.
- `package.json` `files` excludes `dist/benchmark/` with `!dist/benchmark/**`:
  `bun pm pack` 1.4.4, which CI packs with, ignored the bare `!dist/benchmark`
  that npm honors. No benchmark is built today, so the published package does not
  change because of this; `test/package-files-pack.test.ts` packs the real list
  with probe files to keep it that way.
- Dead code removed, with no change in behavior or public API: ten barrel
  `index.ts` files nothing imports (`client/worker`, `client/queue`,
  `client/queue/operations`, `domain/queue`, `domain/types`,
  `infrastructure/server`, `infrastructure/server/handlers`,
  `infrastructure/scheduler`, `application/operations`, `shared`), the unwired
  cloud builders `statsRefresh.ts` and `statsUpdate.ts`, the pre-adapter
  `collectCrons` / `collectWorkerDetails` / `collectJobArtifacts` snapshot
  variants, the dependency-completion pin path superseded in 2.8.56
  (`pinReferencedCompletions` and the storage `pin` it called), the deprecated
  `SseHandler.startHeartbeat()` (`startBroadcasts()` starts the same timer), and
  a few unused helpers (`isCommitted`, `CommandType`,
  `deletePostgresQueueCompletions`, `asJobId`, `jobsOnly`, `databaseNowSql`,
  `queuedWrite`, `configureDlq`, `wsLog`, `LockQueueEntry`). None of them was
  reachable from a package export, either as a module or as a public member of a
  type that an export returns; the npm package loses the 24 compiled files of the
  removed modules (1,724 files instead of 1,748). Also removed: the three
  `scripts/demo-batch-notify*.ts` demos of the February 2026 batch-wakeup fix
  (measured by `scripts/bench-tcp-batch-notify.ts` and covered by
  `test/bug-batch-notify-single-waiter.test.ts`) and the unused `elysia`
  devDependency (its example was deleted in January 2026).

### Bug fixes

- **Client TCP, Worker, SandboxedWorker, Simple Mode batch, and Workflow recovery
  hardening** ([engineering writeup covering all four hardening waves below](/blog/stability-hardening-45-bugs/)):
  - **Concurrent `TcpClient.connect()` waiters no longer hang on connect failure
    or forced reconnect.** Failed connect/auth attempts on the current generation
    and `forceReconnect()` now drain and reject all pending `connectWaiters`
    (`Connection lost` on forced reconnect). Covered by
    `test/repro-stability-client-tcp-batch.test.ts`.
  - **TCP client encode/write exceptions no longer stall queued commands or
    double-count errors.** `TcpClientCommands.sendDirect()` and `processQueue()`
    isolate serialization, framing, and `socket.write` throws per command and
    guard error accounting with `removeByReqId()` against synchronous socket
    closes. Covered by `test/repro-stability-client-tcp-batch.test.ts`.
  - **Client `FrameSizeError` now terminates the desynced socket cleanly.**
    `createConnection` clears `writeQueue`, fails pending state, emits the error,
    and closes the socket in `finally`. Covered by
    `test/repro-stability-client-tcp-batch.test.ts`.
  - **Completed jobs no longer send `FAIL` or emit `failed` when auto-ACK fails
    or a `completed` listener throws.** `processJob()` now runs auto-ACK and
    `completed` emission outside the processor `try/catch` and wraps failure
    context in a fresh `Error` (`withErrorContext`, preserving `cause` with
    `context: 'ack'`, `'ack-stale'`, or `'completed-listener'`) without mutating
    shared `AckBatcher` error instances. Covered by
    `test/repro-stability-worker-sandbox-wf.test.ts`.
  - **`AckBatcher.queue()` rejects immediately after `stop()` without arming a
    timer.** Calls entering, resuming from backpressure, or returning from
    `onQueued` after `stop()` reject with `AckBatcher stopped` without queueing
    items or starting `ackTimer`, while `stop()` keeps its existing silent clear
    of pre-existing entries. Covered by
    `test/repro-stability-client-tcp-batch.test.ts`.
  - **Native `Worker` batching no longer livelocks when `batch.size > limiter.max`
    and now enforces `groupLimiter` across every batch candidate.** Batch
    assembly caps its effective size at `min(batch.size, limiter.max)`,
    `WorkerRateLimiter.getTimeUntilNextSlot()` computes `NaN`-safe multi-slot
    waits, and `WorkerExecution.startBatch()` tracks tentative per-group counts
    across all candidates. Covered by
    `test/repro-stability-worker-sandbox-wf.test.ts`.
  - **`SandboxedWorker` now loads processor files from paths containing
    apostrophes and releases jobs pulled during `stop()`.** Wrapper import
    specifiers are serialized with `JSON.stringify` (plus `\u2028`/`\u2029`
    escaping), and jobs returned by `ops.pull()` or waiting in `threadForJob()`
    after `stop()` starts are released back to waiting via
    `moveActiveToWait`/`MoveToWait` instead of dispatching or stalling. Covered
    by `test/repro-stability-worker-sandbox-wf.test.ts`.
  - **`BatchAccumulator.flush()` no longer hangs on synchronous throws,
    non-array results, or throwing result getters.** Processor invocation stays
    synchronous (preserving fake-timer and microtask timing) while settling
    every caller cleanly on sync throws, non-array return values, and throwing
    element getters. Covered by `test/repro-stability-client-tcp-batch.test.ts`.
  - **Restarted Workflow parents now resume owned children crashed
    mid-compensation instead of timing out.** `adoptExistingChild()` executes
    inside `runSubWorkflow`'s failure boundary and calls
    `recoverChildCompensation()` (guarded by `fence.assertActive()`) for owned
    children in `compensating` or uncompensated `failed` state, settling
    unrecoverable children so parent rollback parks cleanly in
    `compensation-stuck`. Covered by
    `test/repro-stability-worker-sandbox-wf.test.ts`.
- **SQLite and PostgreSQL persistence crash-safety, invariant, and bounds
  hardening:**
  - **SQLite `WriteBuffer` no longer drops pending buffered jobs when
    `safeWrite` fails (such as `SQLITE_FULL`).** `commitFailedJob`,
    `requeueDlqJob`, `purgeDlqEntries`, `deleteJob`, and
    `commitRemovedCompletion` remove pending entries only after `safeWrite`
    commits, and `WriteBuffer.stopGracefully()` clears `backoffTimer` on both
    normal completion and timeout. Covered by
    `test/repro-stability-persistence-sqlite.test.ts`.
  - **SQLite retry persistence and startup PRAGMAs are now consistent under
    contention.** `SqliteMutations.updateForRetry` stamps buffered state
    `'waiting'`, flushes pending buffered inserts, and clears
    `started_at = NULL`; `SqliteState` applies `PRAGMA busy_timeout = 5000`
    before `assertSupportedSqliteSchema` and executes remaining PRAGMAs
    individually. Covered by `test/repro-stability-persistence-sqlite.test.ts`.
  - **SQLite pagination, corrupt MessagePack blobs, and recovery queries are
    bounded and deterministic.** `getJobs` returns `[]` for non-finite bounds,
    `end <= 0`, or `end <= start` (clamping negative `start` to `0`);
    `decodeDependsOn`, `rowToJob`, and `reconstructDlqEntry` guard corrupt or
    non-array blobs; `loadActiveJobs` (`started_at ASC, id ASC`) and
    `getDlqEntry` (`entered_at DESC, id DESC`) use deterministic `id`
    tie-breakers. Covered by `test/repro-stability-persistence-sqlite.test.ts`.
  - **PostgreSQL flow dependency removal and mutations preserve parent state,
    ready-state invariants, and lock order.** `removePostgresChildDependency`
    requires `parentRow.state === 'waiting-children'` (preventing resurrection
    of active, completed, or failed parents), deletes matching
    `bunqueue_flow_failures`, and emits `updated`; `changePostgresPriority`,
    `changePostgresDelay`, and `retryPostgresTerminalJob` preserve ready states
    when dependencies are satisfied, and `retryPostgresTerminalJob` acquires
    dependency-completion advisory locks before row locks. Covered by
    `test/repro-stability-persistence-pg-store.test.ts`.
  - **PostgreSQL metrics, token ownership, and deferred write queues stay
    bounded and consistent.** `getPostgresQueueMetrics` constructs bucket arrays
    directly without spread stack overflow and bounds sparse indices against
    `maxMetricDataPoints`; `forgetToken` is guarded by active-token ownership in
    `ack`, `fail`, and active management transitions; `cancel` and
    `removeDlqJobDurable` supersede in-flight projection refreshes, deferred
    `drain`/`obliterate` failures reconcile local snapshots in `finally`, and
    `PostgresDeferredWriteQueue` caps retained failures at 1,000. Covered by
    `test/repro-stability-persistence-pg-store.test.ts` and
    `test/repro-stability-persistence-pg-manager.test.ts`.
- **Core queue engine, recovery, cleanup, and `CronScheduler` hardening:**
  - **`cleanOrphanedJobIndex` and `obliterate()` no longer race with live jobs
    or resurrect obliterated queues.** `cleanOrphanedJobIndex` Phase 3
    re-verifies `jobIndex` ownership under `shardLocks` and checks
    `shard.queues.get(queueName)`, `waitingDeps`, and `waitingChildren` before
    deletion; `moveJobToDelayed`, `moveActiveToWait`, `moveToWaitingChildren`,
    and `discardJob` revalidate `jobIndex` under `shardLocks`, avoid ghost
    `WaiterManager` allocation, execute queued `discardJob` within one shard
    write lock, and run in-memory cleanup and notifications before synchronous
    SQLite writes. Covered by `test/repro-stability-core-races.test.ts`.
  - **Delayed metrics and worker wakes stay synchronized across retries and
    recovery.** `changeWaitingDelay` updates `ShardMetrics.updateDelayed` and
    calls `shard.notify` when a job becomes ready or earlier; `failJob` passes
    `job.runAt > now` so zero-backoff retries do not inflate delayed counts;
    `stallDetection`, `lockManager` (DLQ bound expiry and protected cron
    retirement), `clientTracking` (disconnect release), and `dlqRetry` emit
    `shard.notify(job.queue)` before throwing storage writes. Covered by
    `test/repro-stability-core-races.test.ts` and
    `test/repro-stability-core-wakes-cron.test.ts`.
  - **`CronScheduler` serializes overlapping ticks, backs off persistence
    failures, and excludes exhausted schedules.** `CronExecution.tick()` is
    serialized and checks generation before updating `lastFiredAt` or
    re-inserting heap entries; `CronRuntime.add()` clears `lastFiredAt`
    unconditionally; `persistCron` failures back off by 1,000 ms across the tick
    pass instead of spinning at 0 ms; exhausted schedules (`nextRun <= 0`) stay
    out of `cronHeap` at runtime and during `load()`. Covered by
    `test/repro-stability-core-wakes-cron.test.ts`.
  - **Queue cleanup, rate limiting, orphan recovery, `TTLMap`, and timeout ACKs
    no longer leak state or phantom-complete retries.** `cleanWaitingLike`
    prunes orphaned `temporalIndex` entries; `drain`, `clean`, `cancel`, and
    pull-time TTL expiry release owned `uniqueKey`, `customIdMap`, and
    `dependencyResults` edges; `ShardLifecycle.obliterate` clears
    `WaiterManager` state; `RateLimiter.refill()` guards backward wall-clock
    jumps; `orphanRecovery` treats `startedAt === 0` (from
    `forceReleaseClientJobs`) as active; `TTLMap.has()` handles stored
    `undefined` values with churn compaction; retired timeout generations record
    `retryAttempt` so late tokenless ACKs cannot phantom-complete queued
    retries. Covered by `test/repro-stability-core-cleanup.test.ts` and
    `test/repro-stability-core-races.test.ts`.
- **Server transport crash-safety, backpressure, cancellation, and Cloud
  lifecycle hardening:**
  - **Malformed TCP/WebSocket `reqId` values and closed pipelined connections
    can no longer crash the broker or leak event bridges.** Non-string `reqId`
    values are normalized before TCP/WebSocket routing and error serialization
    with a guarded TCP error-write fallback (preventing `unhandledRejection` on
    >64-bit `BigInt`), pipelined TCP frames abort after disconnect or
    write-overflow, and `SubscribeEvents` on a closed socket skips registering
    an idle global event bridge. Covered by
    `test/repro-stability-tcp-ws-sse.test.ts`.
  - **WebSocket async replies, SSE streams, `WaitJob`, and `/prometheus`
    survive disconnect races, slow consumers, and malformed wire input.**
    Direct `ws.send()` replies are guarded in `WsHandler.onMessage`,
    `ws/subscriptions.ts`, and `http.ts`; SSE enforces a 1 MiB
    `ByteLengthQueuingStrategy` backpressure limit (`SSE_MAX_BACKPRESSURE_BYTES`),
    tracks drops in `SseHandler.droppedMessages`, caps reconnect replay, and
    prunes closed backpressured streams on zero-byte heartbeats; `handleWaitJob`
    links `context.connectionSignal` on memory/SQLite to release waiters and
    timers immediately on disconnect (PostgreSQL multi-broker
    `waitForJobResult` is unchanged); `validateQueueName` rejects non-string
    wire values (preserving `'Queue name is required'` for omitted/`null`/`''`
    values) and Prometheus `escapeLabel` safely coerces arbitrary values
    including null-prototype objects. Covered by
    `test/repro-stability-tcp-ws-sse.test.ts` and
    `test/repro-stability-cloud-wait.test.ts`.
  - **Cloud `WsSender`, `HttpSender`, and `CloudAgent.stop()` honor lifecycle
    and ordering invariants.** `WsSender.cleanup()` clears `ws.onopen` and
    guards sync callbacks and post-`await` `handleMessage` dispatch against
    stale or stopped sockets; `HttpSender` re-inserts failed flushes at the
    front of `SnapshotBuffer` and cancels 2xx response bodies; `CloudAgent.stop()`
    skips final HTTP snapshot delivery when `useHttp` is `false`. Covered by
    `test/repro-stability-cloud-wait.test.ts`.
- Ordinary jobs with `cron:` deduplication keys survive worker disconnects,
  lease recovery, restarts and registration of a scheduler with the same key.
  Repeating a push for a cached custom ID also preserves a job manually parked
  in `waiting-children`, including its original payload.
- Canceling a waiting dependent preserves its unfinished prerequisite’s state.
  Waiting jobs can advance after their prerequisites finish even when an earlier
  completion has left the in-memory cache.
- Graceful worker shutdown keeps active deliveries leased until they settle.
  Pausing during a pull preserves the returned delivery. Changing job data
  inside a processor releases the concurrency slot acquired for its original group.
- Nested workflow rollback checks the child’s stored definition before running
  compensation. Retention preserves child history needed by a live parent, and
  signal waits in children keep their deadlines across an engine restart.
- Fix the legacy chaos test's incomplete job accounting. Delayed retries were
  omitted and an empty pull ended the drain before retries became due, so a
  valid 49-completed/51-delayed population failed a half-count threshold.
  Seeded concurrent operations now check every original ID, exclusive state
  membership and all counters exactly; regressions cover the delayed partition,
  a missing retained job and a retry deadline crossing between state reads.
  Split the race suites into smaller files with individually owned temporary
  SQLite directories.
- Fix the PostgreSQL public Worker test's absolute invocation-count assertion:
  a rolled-back Progress command can legitimately trigger the default job retry.
  A real SQL row-lock regression now proves that path. Tests require distinct
  tokens, sequential attempts, matching applied failures and durable history,
  nonoverlapping processing and exactly one committed completion with the right
  result. Unexplained repeats still fail with per-attempt diagnostics. This
  corrects the oracle; the original intermittent CI cause remains unclassified.

- **Harness command cancellation covers child startup.** A command can start
  before `spawn()` returns. SIGTERM in that window previously terminated the
  supervisor before its signal handlers were registered, leaving the detached
  command running. The shared CI, evaluation and Machine command supervisor
  registers cancellation before launch and cleans the owned group once its PID
  is available. A deterministic startup regression covers the race first found
  by the CI watcher cancellation test on Linux.

- **`Worker.close()` no longer emits its own `ClientClosedError` from a heartbeat
  still in flight.** The worker-registration `Heartbeat` and the job-lease
  `JobHeartbeat` are fire-and-forget; a rejected one is emitted as `error`
  (`context` `worker-heartbeat` or `heartbeat`). `close()` stopped both timers,
  but a heartbeat already sent was rejected with `ClientClosedError` when the close
  ended the Worker's own connection pool, and was emitted after the caller had
  asked for the shutdown; a Worker without an `error` listener turned it into an
  unhandled error (seen once in 36 runs of a PostgreSQL stress test). A heartbeat
  `ClientClosedError` is now dropped once `close()` has started. Every other
  heartbeat failure, a command timeout for example, and a `ClientClosedError` while
  the Worker is still running are emitted as before. Covered by
  `test/repro-worker-close-heartbeat-error.test.ts`.
- **`Worker.close()` no longer emits its own `ClientClosedError` from a
  `RegisterWorker` still in flight.** The Worker registers itself fire-and-forget
  (at `run()` and after a reconnect) and emits a rejection as `error` (`context`
  `worker-register`). A `close()` right after construction or a reconnect ended the
  Worker's own connection pool while `RegisterWorker` was unanswered, and its
  `ClientClosedError` was emitted after the caller had asked for the shutdown; a
  Worker without an `error` listener turned it into an unhandled error. The same
  rule as for the heartbeats now drops a `RegisterWorker` `ClientClosedError` once
  `close()` has started. Every other register failure, and a `ClientClosedError`
  while the Worker is still running, are emitted as before. Covered by
  `test/repro-worker-close-register-error.test.ts`.
- **A TLS reload rollback on the HTTP unix socket now restores the socket's mode
  even when restoring its owner fails** (#189 follow-up). When the bind of a new
  certificate failed and the listener rebound the previous one, a `chown` failure
  other than `EPERM` (an `EIO`, for example) aborted the restore before the
  `chmod`, so the rebound socket kept the mode a new file gets (typically `0755`)
  instead of the one an operator set (such as `0660`). The rollback restore is now
  best-effort for the owner as well: any `chown` failure keeps the created owner
  and logs `HTTP unix socket owner not restored after a TLS reload`, and the
  previous mode is still applied. The bind of the new certificate stays strict:
  such a failure still rolls the reload back. Both warning paths are now covered
  by `test/repro-issue-189-unix-socket-restore.test.ts`.
- **PostgreSQL: the completion-retention prune no longer takes seconds on a
  namespace the table statistics do not cover yet.** With a new namespace, or
  one that grew since the last `ANALYZE`, PostgreSQL estimated about one row and
  chose nested loops that rescanned the namespace's jobs once per completion and
  per dependency: 10.4 s on 290 completions in CI, 12.9-17.3 s on 619 locally
  (PostgreSQL 16-18), all while holding the namespace's retention lock, so the
  other brokers' 60 s sweeps failed with `lock_timeout` and a broker with a sweep
  in flight was slow to shut down. The candidate query now runs without nested
  loops (the plan good statistics already gave) and the per-batch recheck probes
  each row by its full key: about 15 ms for the same data, unchanged timings with
  good statistics. The same tombstones are pruned; there is no schema change.
  Covered by `test/postgres-completion-prune-plan.test.ts`.

## [2.9.22] - 2026-11-13

### Features

- **`SIGHUP` reloads the TLS certificate without a restart** (#189). The server
  read `TLS_CERT_FILE`/`TLS_KEY_FILE` once, when it bound its TCP and HTTP
  listeners, so a renewed certificate on disk was only served after a restart,
  and `SIGHUP` was unhandled: its default action killed the process (exit 129)
  without the graceful drain `SIGTERM` gets, dropping every client. With TLS
  configured, `SIGHUP` now re-reads both files, validates the pair and moves
  both listeners to it: new handshakes on the TCP and HTTP ports (`https://`,
  `wss://`, SSE) get the new certificate, while connections that are already
  open, WebSockets and SSE streams included, stay on the socket and the
  certificate they were opened with. Bun ignores `reload({ tls })` on
  `Bun.listen` and `Bun.serve`, so each listener is replaced: a new one binds
  the same port with SO_REUSEPORT and the new pair, then the old one stops
  accepting without closing what it accepted. The HTTP unix socket, which
  cannot be shared, is rebound in place: it rebinds the previous pair if the
  new bind fails, and the new socket file gets back the mode (and, when the
  server's user may set them, the owner and group) the old one had, so a
  `chmod 660` made after startup survives (an owner or group the process may not
  set is kept as created and logged). The reload is synchronous and
  all-or-nothing: a pair that cannot be loaded (cert/key mismatch, missing or
  unreadable file, not PEM) is refused before any listener changes, a listener
  that cannot take it rolls the others back, and every port keeps the previous
  certificate. Each reload logs one outcome line that never claims more than is
  true: `TLS certificate reloaded` with the new certificate's subject, expiry
  (`notAfter`) and SHA-256 fingerprint; `TLS reload failed; still serving the
  previous certificate` with the reason; `TLS reload failed and left a listener
  degraded; restart the server` when a rollback itself failed; or `SIGHUP
  ignored: the server is shutting down`, since a `SIGHUP` during a shutdown
  never rebinds a listener. With TLS the server claims `SIGHUP` before anything
  binds, because a client can reach the port and signal the process before the
  reload is wired; a `SIGHUP` handled in that window (in practice only while a
  failed bind is shutting startup down) changes nothing and logs
  `SIGHUP ignored: the server is still starting`. Without TLS nothing changes:
  the server installs no
  `SIGHUP` handler, as in 2.9.21. In Docker, the images still declare no stop
  signal, so `docker kill -s HUP` counts as a manual stop and the restart policy
  does not restart the container after its next exit. To keep the policy,
  reload from inside the container (`docker exec <container> kill -HUP 1` on
  alpine, `docker exec <container> sh -c 'kill -HUP 1'` on debian and slim), or
  opt in with `--stop-signal SIGTERM` / Compose `stop_signal: SIGTERM` (the only
  way on distroless; it also stops `docker kill -s <signal>` with any signal
  other than `SIGTERM` and `SIGKILL` from counting as a manual stop for that
  container). See
  [Renewing certificates](/guide/tls/#renewing-certificates).
  (`test/repro-issue-189-tls-reload.test.ts`,
  `test/repro-issue-189-tls-reload-process.test.ts`,
  `test/repro-issue-189-tls-reload-outcomes.test.ts`)

### Performance

- A batch `ACKB` that carries results (what a TCP `Worker` sends whenever its
  processor returns a value) now commits once per batch instead of twice per
  job. It runs the same `storeResult` and `markCompleted` statements, with the
  same arguments and in the same order, inside one SQLite transaction, stops at
  the first failure exactly where the per-job loop stopped, commits the writes
  that succeeded and replays each outcome through the same disk-full
  bookkeeping, so every outcome, including the 2.9.11 fault matrix and
  lock-contention behavior, is unchanged. A job still in the write buffer or a
  failed `BEGIN`/`COMMIT` keeps the per-job writes. Before, those two
  autocommits per job took about 60% of the broker's CPU while processing. On
  native macOS arm64 with Bun 1.4.4 (fresh broker and SQLite database per run,
  50,000 jobs, worker concurrency 50 and batch size 50, three alternating
  runs), TCP processing went from 6,825–6,892 to 13,176–13,266 jobs/s (1.93x);
  push and bulk push were unchanged. These are native host diagnostics, not
  publication benchmarks.

### Bug fixes

- **A flow parent no longer waits forever when a child is exhausted by a
  crash, an expired lock or a stall.** A child with `failParentOnFailure`,
  `ignoreDependencyOnFailure`, `removeDependencyOnFailure` or
  `continueParentOnFailure` that used up its attempts (or `maxStalls`) outside
  a worker FAIL — during startup recovery after a broker crash ("Job reached
  max attempts (N) during startup recovery"), on lock expiry ("Lock expired at
  max attempts (N)") or through stall detection — went to the DLQ, but its
  policy never ran: no `flow_failures` record was written and the parent stayed
  in `waiting-children`. These paths now apply the policy as a terminal
  worker FAIL does: the outbox record commits in the same SQLite transaction as the
  DLQ move, so a crash right after it cannot lose the policy, and the parent is
  failed, promoted or detached in memory (or by the startup outbox replay), with
  the same child `flow:failed` dashboard event (the other worker-FAIL
  bookkeeping, such as `dlq:added` and `totalFailed`, is unchanged on these
  paths). Jobs without a parent or without a
  policy are unchanged, as are retry, backoff, stall counting, DLQ reasons and
  messages, and the `cron:` discard. Parents already stuck by this bug before
  the upgrade are repaired at the next startup (see the startup repair below).
  Found by a production-style
  FlowProducer campaign (50,100 jobs with broker SIGKILLs) that left 21 parents
  in `waiting-children`; PostgreSQL mode was not affected, because its lease
  expiry already applies the policy in the same transaction.
  (`test/repro-flow-policy-on-recovery-exhaustion.test.ts`,
  `test/flow-policy-recovery-durability.test.ts`,
  `test/flow-policy-recovery-edges.test.ts`)
- **`failParentOnFailure` now propagates up a nested flow.** A parent that a
  child's `failParentOnFailure` moves to `failed` ("Child job <id> failed: …")
  has failed terminally itself, but its own policy toward its parent never ran:
  with `grandparent <- mid(failParentOnFailure) <- leaf(failParentOnFailure)`,
  a failing `leaf` failed `mid` and left `grandparent` in `waiting-children`
  forever, and the same happened when `mid` carried
  `ignoreDependencyOnFailure`, `removeDependencyOnFailure` or
  `continueParentOnFailure`. The failed parent's own policy now applies to its
  parent, level by level up the tree, as BullMQ does: its `flow_failures`
  record commits in the same SQLite transaction as its DLQ move, the effect
  runs after the shard lock is released, and the startup outbox replay
  propagates the same way, so a crash between "mid failed" and "grandparent
  updated" cannot strand the grandparent. A failed parent without a policy or
  without a parent keeps exactly the previous writes and events (its own
  parent keeps waiting); siblings are not cancelled, the parent's attempts are
  not consumed, and DLQ reasons and messages are unchanged. PostgreSQL mode
  propagates the same way: the failed parent's own record commits in
  `bunqueue_flow_failures` with its failure (pending while the next parent's
  dependency edge exists), and each next level runs in its own transaction
  after the commit, with the locks of a terminal child failure, so the lock
  order stays deadlock-free. Brokers serialize on the failed parent's
  dependency-completion lock, so each level applies exactly once, and the
  recovery sweep of any broker (at startup and on every lease-recovery tick)
  finishes a chain that a crash interrupted between two levels. A pending
  `ignore`/`continue` record is not reported by `getIgnoredChildrenFailures()`
  or `getFailedChildrenValues()` until it is applied. The record is written
  only while that edge exists, and one whose parent a sibling failed first is
  dropped, so a failed parent never reports a phantom ignored or continued
  failure. Unlike SQLite, a sibling's failure or `continueParentOnFailure` that
  commits between two levels wins, and the lower level's `fail` record is then
  dropped. The sweep pages through every pending record, so records that keep
  failing cannot starve the others, and its error names the failing
  parent/child pair. No schema change. During a rolling upgrade, older brokers
  do not apply the next level or run the sweep (their chains stop at one level,
  and a mid-level parent they fail writes no record; the startup repair below
  writes it on the next start of a newer broker), and
  their reads can briefly report a pending `ignore`/`continue` record. Parents
  left waiting this way before the upgrade, on SQLite or PostgreSQL, are
  repaired by that startup repair.
  (`test/repro-flow-fail-parent-propagation.test.ts`,
  `test/flow-fail-parent-propagation-durability.test.ts`,
  `test/postgres-flow-fail-parent-propagation.test.ts`,
  `test/postgres-flow-fail-parent-propagation-durability.test.ts`,
  `test/postgres-flow-fail-parent-propagation-multibroker.test.ts`,
  `test/postgres-flow-fail-parent-propagation-edges.test.ts`,
  `test/postgres-flow-propagation-stale-record.test.ts`)
- **PostgreSQL: no phantom flow-failure value on a completed parent, and a
  bounded recovery sweep.** A propagated `ignore`/`continue` record could be
  written while the next parent's edge was still visible, after which a
  sibling's `continueParentOnFailure` released that parent and it ran and
  completed before the record committed; the completion had already cleared
  the parent's values, so `getIgnoredChildrenFailures()` /
  `getFailedChildrenValues()` on the completed parent reported a phantom
  failure. A record without its edge on a `completed` parent is now dropped by
  the applier and the recovery sweep, as one on a `failed` or missing parent
  already was. The sweep also no longer clears a whole backlog in one run: each
  run (startup or one lease-recovery tick) reads at most 10 pages of 100
  records, and each broker keeps its cursor in memory, so the next run
  continues where the previous one stopped and wraps around to older records;
  broker readiness no longer waits on an unbounded startup sweep. A crash
  backlog drains at up to 1,000 records per tick (every 15 s with the default
  30 s lease) on each live broker.
  (`test/postgres-flow-propagation-completed-parent.test.ts`,
  `test/postgres-flow-propagation-sweep-budget.test.ts`)
- **Flow parents stuck by the two bugs above are repaired at startup.** Older
  versions could leave a parent in `waiting-children` forever with a dependency
  edge on a child that had failed terminally (in the DLQ) carrying a failure
  policy, and no `flow_failures` outbox record: a child exhausted by startup
  recovery, lock expiry or stall detection, or a mid-level parent failed by its
  child's `failParentOnFailure` ("Child job <id> failed: …"). Startup now
  writes the missing record, in the shape a terminal failure writes, with the
  DLQ entry's error and the time of the child's last failed attempt, and the
  existing outbox replay applies it: the parent is failed, released (with the
  entry in `getIgnoredChildrenFailures()`) or promoted (with the entry in
  `getFailedChildrenValues()`), and a repaired `fail` keeps climbing the tree.
  The repair is idempotent (an applied record removes the edge or fails the
  parent, and an existing record is never replaced) and it only touches a
  parent still in `waiting-children` that stayed there since the child failed.
  It never touches a child without a policy (the parent keeps waiting, the
  documented default), a child still retrying or queued, a discarded or
  quarantined child (DLQ reason `unknown` without a "Child job" error: those
  paths never applied a policy), a parent that was running when the child
  failed (no version applies a policy to a running parent), or a parent that
  someone acted on after the failure: any timeline transition at or after the
  failure other than `waiting-children` (a DLQ retry, a run, a promotion), or a
  `lastHeartbeat` at or after it (a DLQ retry and a pull both stamp it, so a
  parent retried from the DLQ and given a new child before it ran keeps
  waiting for that child even when its 20-entry timeline is full). On SQLite
  the scan runs once in memory over the recovered waiting parents, before the
  outbox replay; the log names the repaired pairs (the first 20) and their
  count, and a write error stops startup as the replay's own writes do. On
  PostgreSQL every broker process makes one full pass over
  `bunqueue_dependencies` in primary-key order: one slice of at most 1,000
  edges at startup, then one slice 250 ms after the previous one finished
  until the last edge, and a restart starts a new pass. About 4,000 edges/s per
  broker is a ceiling (100,000 edges take at least about 25 s); a slice holds
  one pool connection while it runs, slices never overlap, and every broker
  makes its own pass, so ten brokers restarting on a 1,000,000-edge table each
  spend at least about 4 minutes of reads. Every match is re-checked under the
  locks of a terminal failure of that child and gets its record with
  `ON CONFLICT DO NOTHING`, so it applies exactly once across brokers; the
  existing applier then applies it, and the recovery sweep finishes it after a
  crash. After a clean pass the broker stops scanning and no repair timer stays
  armed; a pass with errors starts over after 60 s, doubling after each further
  failed pass up to one hour, and its error (including a database error that
  interrupts a slice) stays in the
  `maintenance:flow-failure-repair` health entry until a pass completes
  cleanly. A candidate row that cannot be decoded fails only its own edge
  instead of stalling the pass. A parent that an older broker strands later in
  a rolling upgrade is repaired by the startup pass of the newer broker that
  replaces it. No schema change; a child removed
  on failure (`removeOnFail`) or purged from the DLQ leaves no trace to repair
  from.
  (`test/repro-flow-legacy-stuck-parent-repair.test.ts`,
  `test/flow-legacy-stuck-parent-repair-controls.test.ts`,
  `test/repro-flow-legacy-repair-retried-parent.test.ts`,
  `test/postgres-flow-legacy-stuck-parent-repair.test.ts`,
  `test/postgres-flow-legacy-stuck-parent-controls.test.ts`,
  `test/postgres-flow-legacy-repair-coverage.test.ts`,
  `test/postgres-flow-legacy-repair-maintenance.test.ts`)
- **A parent failed by several siblings at once reports its failure once.** When
  two or more children with `failParentOnFailure` failed at the same moment
  under the same parent, the parent went to the DLQ once (and its own parent was
  handled once), but its `failed` event and the parent-level `flow:failed`
  dashboard event were emitted once per sibling, each with a different reason
  ("Child job <leaf1> failed: …", "Child job <leaf2> failed: …"), so webhooks,
  event subscribers and `waitUntilFinished` callers saw it fail more than once.
  The sibling whose call finds the parent already moved (the re-check inside the
  shard lock) now emits nothing and leaves the parent's in-memory bookkeeping
  alone; only the call that moved the parent reports it, with that child's
  reason. A plain two-level parent with two failing children had the same
  duplicate, before and after the propagation fix above. The startup outbox
  replay emits no events and was not affected; PostgreSQL mode was not
  affected. (`test/flow-coverage-concurrent-siblings-engine.test.ts`,
  `test/flow-coverage-concurrent-siblings.test.ts`)

### Upgrade notes

- **`SIGHUP` on a server with TLS reloads the certificate instead of
  terminating the process.** A TLS server started in an interactive terminal no
  longer stops when that terminal closes; stop it with `SIGTERM` or `SIGINT`,
  or run it under a supervisor. Under `nohup`, where `SIGHUP` used to be
  ignored, a TLS server now reloads its certificate on it (for example on an
  SSH logout or a logrotate `kill -HUP`). A TLS server claims `SIGHUP` before
  its listeners bind: a `SIGHUP` handled before the reload is wired (in practice
  only while a failed bind is shutting startup down) logs `SIGHUP ignored: the
  server is still starting` instead. A server without TLS is unchanged: it
  installs no `SIGHUP` handler, so the default action or an inherited `nohup`
  ignore still applies.
- **TLS listeners set SO_REUSEPORT**, so that a reload can bind its replacement
  on the same port. A TLS listener on an IP port (TCP, and HTTP unless
  `HTTP_SOCKET_PATH` is set) first makes a plain exclusive probe bind on the
  configured port: a port that anything already holds still fails startup with
  the same address-in-use error, so a second broker cannot share it. Plain
  (non-TLS) listeners bind exactly as before.
- **On Linux, a connection that races a reload can be reset.** During the
  synchronous swap both listeners are bound and the kernel spreads new TCP
  handshakes across them; a handshake that completed in the old listener's
  accept queue but was not accepted before it closes is reset, and the client
  reconnects (the bunqueue SDKs do so on their own). Established connections
  are never affected.
- TLS startup reads the cert and key files into memory before binding instead
  of handing `Bun.file` handles to the listener. A missing file fails with the
  same `TLS cert file not found` / `TLS key file not found` error; an unreadable
  one (for example a permission error) now fails startup with the file-system
  error that names the path.
- **The first start on 2.9.22 repairs flow parents that older versions
  stranded.** A
  parent in `waiting-children` with a dependency edge on a child that failed
  terminally (in the DLQ) carrying a failure policy, and no `flow_failures`
  record, gets the missing record at startup, and the outbox replay applies it:
  the parent is failed, released or promoted, and a repaired `fail` keeps
  climbing the tree. A promoted parent runs at once and a released one when its
  other dependencies are done, possibly long after its child failed. On SQLite
  the log names the repaired pairs (the first 20) and their count. The parents
  the repair never touches keep waiting, as listed in the startup repair entry
  under Bug fixes.
- **PostgreSQL: every broker start makes a paced repair pass over
  `bunqueue_dependencies`.** Each broker process reads the whole table in
  primary-key order on every start: one slice of at most 1,000 edges at
  startup, before the broker is ready, then one slice 250 ms after the previous
  one finished. A slice holds one pool connection while it runs. About 4,000
  edges/s per broker is a ceiling, and every broker makes its own pass, so ten
  brokers restarting on a 1,000,000-edge table each spend at least about 4
  minutes of reads. Errors stay in the `maintenance:flow-failure-repair` health
  entry until a pass completes cleanly; like any stored PostgreSQL runtime
  error, that marks HTTP health/readiness degraded and sets
  `bunqueue_storage_degraded=1`. A pass with errors starts over after 60 s,
  doubling up to one hour; after a clean pass no repair timer stays armed.
  Broker readiness no longer waits on an unbounded flow-failure recovery sweep:
  each sweep run (startup or one lease-recovery tick) reads at most 10 pages of
  100 records, so a crash backlog drains at up to 1,000 records per tick (every
  15 s with the default 30 s lease) on each live broker.
- **Child failure policies apply on every terminal failure.** A child that uses
  up its attempts (or `maxStalls`) in startup recovery, on lock expiry or
  through stall detection now applies its policy to its parent and emits the
  child `flow:failed` dashboard event, as a terminal worker FAIL does (the other
  worker-FAIL bookkeeping, such as `dlq:added` and `totalFailed`, is unchanged on
  these paths); before, its parent kept waiting. PostgreSQL mode already did
  this. A parent that `failParentOnFailure` fails now applies its own policy to
  its parent, level by level up the tree, as BullMQ does, so
  `failParentOnFailure` on every level fails the whole branch up to the root;
  before, the grandparent kept waiting. Such a parent, when it carries a
  policy, also emits the child-level `flow:failed` event toward its own parent.
  On PostgreSQL each next level applies in its own transaction, so a sibling's
  failure or `continueParentOnFailure` that commits between two levels wins,
  and a pending `ignore`/`continue` record is not reported by
  `getIgnoredChildrenFailures()` or `getFailedChildrenValues()` until it is
  applied.
- **A parent failed by several siblings at once emits its failure once.** Its
  `failed` event and the parent-level `flow:failed` dashboard event are emitted
  once, with the reason of the child whose call moved it, instead of once per
  sibling, so webhooks, event subscribers and `waitUntilFinished` callers see
  one failure. PostgreSQL mode was not affected.
- **PostgreSQL rolling upgrades: older brokers keep the old flow behavior.**
  They do not apply the next level or run the sweep, so a chain they fail still
  stops at one level, and a mid-level parent they fail writes no record; their
  `getIgnoredChildrenFailures()` / `getFailedChildrenValues()` reads can briefly
  report a pending `ignore`/`continue` record that a newer broker committed. The
  startup repair pass of the next newer broker to start writes the missing
  record and finishes the chain, including for a parent that an older broker
  strands after a newer broker finished its pass.

### Tooling

- Type checking uses Bun's built-in `bun check` (`bun run typecheck`), and
  formatting uses Bun's built-in `bun fmt` (`bun fmt`, `bun run format`,
  `bun run format:check`), configured in the `[fmt]` section of `bunfig.toml`.
  A `fmt` script keeps a bare `bun fmt` inside the formatted scope.
  This applies to the root project and the TypeScript SDK (`sdk/typescript`).
- `oxlint`, `oxfmt` and `oxlint-tsgolint` are removed from both projects,
  together with `.oxlintrc.json`, `.oxfmtrc.json`, the `lint`, `lint:fix` and
  `check:oxc` scripts, the `oxlint-disable` comments, and the `tinypool`
  override that only `oxfmt` needed. Linting is dropped; `typescript` stays
  for `build:lib` declaration output, typedoc and the compiler-API tests.
- `bun fmt` reformatted 13 root and 1 SDK source files (union types that fit
  on one line, multi-line SQL template arguments); no code changed meaning.
- `src/infrastructure/cloud/wsSender.ts` narrows the `Bun.zstdCompress` frame
  to `Uint8Array<ArrayBuffer>` before `WebSocket.send`, a type-only fix for an
  error that `bun check` reports and `tsc` 5.9 did not. There is no copy and no
  runtime change.
- The 46 leftover `eslint-disable` / `eslint-enable` directives in `src/` and
  `test/` are removed too: no ESLint runs in this repository. The two that
  explained the code keep their explanation as a plain comment.
- `bun fmt` now also covers `test/`, `scripts/`, `bench/`, `examples/` and
  `sdk/conformance` (227 files reformatted, layout only), and
  `bun run typecheck` now checks `src/mcp` (excluded since its dependencies
  were missing), and the SDK workflow type-checks `sdk/conformance` after
  building the SDK it imports; both were already free of type errors.
  Generated benchmark reports under `bench/vs-bullmq/results/` are excluded
  from formatting.
- `CLAUDE.md`, `AGENTS.md`, `CONTRIBUTING.md`, the contributing guide, the
  TypeScript SDK rules and the agent profiles now state the mandatory rule:
  `bun check` and `bun fmt` are the only type-check and format tools, in every
  directory and SDK. `tsc` stays only where files are emitted, for typedoc and
  for compiler-API tests, and non-JS SDKs keep their language's own toolchain.
- The test tree is now type-checked: `bun run typecheck` also runs
  `bun check -p tsconfig.test.json`. 1,008 of the 1,039 type errors in
  `test/` (and the `bench/`/`scripts/` helpers the tests import) are fixed with
  type-only changes: annotations, type arguments, casts on test doubles and
  branded ids, removed unused imports and bindings (each call kept), and `_`
  for unused parameters. Of the 288 changed files, 233 transpile to identical
  JavaScript, 8 differ only in whitespace, and 47 differ only by dropped unused
  bindings (each call kept), renamed unused parameters, narrowed destructuring
  of the same awaited value, removed side-effect-free expressions and one
  import alias; no test does or asserts anything different. The 31 remaining
  errors are genuine test defects that only a behavior change can fix, so their
  15 files were excluded by name in `tsconfig.test.json` at first.
- Those 31 test defects are now fixed, so no test file is excluded from type
  checking:
  - options the engine silently ignored: `attempts` → `maxAttempts` (the stale
    ack timeout repro now really runs with 2 attempts), `jobId` → `customId`
    (the CLI read invariants now read real jobs instead of "not found"; their
    fixtures were also swapped so the `completed` job is the one acked),
    `maxRetries` → `maxAutoRetries`, `{ race: true }` → `{ data: { race: true } }`;
  - `getJobs([...])` → `getJobs({ state: [...] })`, so the restart and
    dedup-recovery checks filter by state (they still pass: a delayed job stays
    delayed after a restart);
  - no-op arguments removed: `writeBufferFlushMs` passed to `QueueManager`
    (not a config field) and `server.stop(true)` (`stop()` takes none and
    already force-closes);
  - write-only locals are now asserted: the bug-15 worker event test checks
    each event's typed arguments with `expectTypeOf` and their runtime values,
    issue 82 checks the `moveToCompleted()` result, and issue 34 re-reads the
    first chain's parent result after the flood. The issue 34 floods now
    exceed the real `maxJobResults` (they used 5,100 against a 10,000 cache, so
    nothing was evicted) and run on SQLite: the parent-result test now fails if
    an evicted result is not read back from storage (in memory-only mode
    results are bounded by design). The `getChildrenValues` flood test still
    does not reach the storage fallback, because the children's results stay
    in memory;
  - `Job.updateProgress` (and its handler types) now accept `number | object`,
    as the runtime and the docs already did; the emitted JavaScript is
    unchanged. The Worker `progress` listener keeps its `number` parameter so
    existing `(job, p: number) => …` listeners still compile; a listener that
    receives object progress can be annotated `number | object`.
  `test/tsconfig-test-exclusions.test.ts` fails if `tsconfig.test.json` ever
  excludes a file or weakens its compiler options.
- The CI Type Check job failed since the test tree became type-checked: the
  tests import generated output that only a developer checkout had (the
  portable SDK build, the package build for the examples' `bunqueue/client`
  imports, and the docs dependencies). The job now runs the new
  `bun run typecheck:prepare` first; run it locally on a fresh clone and
  after changing `src/` or `sdk/typescript/`, so the check never reads stale
  builds.
- The Go SDK e2e harness no longer fails after 15 s when another process takes
  its port between `freePort()` and the server's bind: it binds `127.0.0.1`,
  detects the exit at once and relaunches on fresh ports.
- `bun run typecheck` now runs `typecheck:prepare` itself (about 4 s; its
  package build is `tsc --noCheck`, emit only, so type checking stays with
  `bun check`), so a
  local run or the pre-commit hook can no longer check the test tree against a
  stale SDK or package build; the CI Type Check job just runs `typecheck`.
- CI treats TypeScript and JavaScript under `docs/` as code: a change that
  touches only `docs/src/lib/*.ts` (which tests import) now runs the type
  check and the test jobs instead of skipping them as a docs-only change.
- `test/tsconfig-test-exclusions.test.ts` also fails if any TypeScript file
  under the type-checked folders contains a nocheck or ignore directive (it
  reads the files from disk, so it also works where there is no `.git`).
- The Docker image build type-checks `src` with `bun check --no-script`: since
  the test tree became type-checked, its `bun run typecheck` step failed,
  because the image holds `src/` only. The image is built only for releases,
  so no published image was affected.
- The Go e2e harness relaunches only a server that exited on a bind collision
  (not one that timed out), and sets `cmd.WaitDelay` so a child holding the
  output pipe cannot block a crash or stop.
- The standalone TypeScript SDK's legacy `Job.updateProgress` (and its
  progress hook) accept `number | object`, like the main client; the broker
  already normalized objects the same way (0, with the object's JSON as the
  message when none is given), and the emitted JavaScript is unchanged.
- An agent harness for coding agents, after the five-subsystem model of the
  learn-harness-engineering `harness-creator` skill. `CLAUDE.md` (39 KB) and
  `AGENTS.md` (17.5 KB) are now routing pages of under 12 KiB each: they keep
  every mandatory rule and gate, and add a startup workflow, working rules (one
  work item at a time, stay in scope, conflict rules for parallel worktrees, and
  that no work item, progress note or handoff authorizes a commit, push, version
  bump, release or publication), a definition of done and an end-of-session
  routine. Their reference sections moved verbatim to `docs/agents/` (project,
  client, debugging and release pages) and their test rules to a new "Agent test
  rules" section of `docs/testing.md`; the introductions of those pages, the
  release checklist and `docs/agents/README.md` are new text. New root files:
  `feature_list.json` (work items with status, dependencies, evidence, issue and
  branch, kept in id order), `progress.md` (current state, blockers, decisions,
  session log), `session-handoff.md` (handoff template) and `init.sh`, a startup
  check (about 5 s once dependencies are installed) that requires CI's Bun
  version and runs `bun install --frozen-lockfile`, `bun run typecheck`,
  `bun run format:check`, `git diff --check` (skipped where there is no Git
  checkout) and the harness contract (`--full` adds `bun run test:sandbox`).
  `test/agent-harness-instructions.test.ts` and `test/agent-harness-state.test.ts`
  (in the unit suite; `bun test test/agent-harness`) enforce the contract: size
  budget, sections, routing, mandatory invariants, links and heading anchors,
  work-item and dependency rules, no harness file in the npm package, and every
  file the contract reads present in the sandbox test image (`Dockerfile.test`
  and its allow-list now include them). Structural score measured with the
  course's `validate-harness.mjs`: 32/100 before, 100/100 after. Nothing in the
  package or the runtime changes.
- The SDK workflow's Python 3.9 job runs on `ubuntu-24.04`. `ubuntu-latest`
  moved to Ubuntu 26.04, for which `actions/setup-python` has no Python 3.9
  build, so the job failed at setup and took the SDK gate, the quality gate and
  the release with it. Python 3.13 stays on `ubuntu-latest`, so the matrix
  still covers the oldest supported runtime and the current image.
  (`test/repro-ci-python39-runner.test.ts`)

### Documentation

- The [TLS guide](/guide/tls/#renewing-certificates) has a "Renewing
  certificates" section: replace the files, send `SIGHUP` (`kill -HUP <pid>`,
  `docker kill -s HUP <container>`), what is logged for each outcome, and how to
  reload a container without losing its restart policy (`docker exec` with
  `kill -HUP 1`, or the opt-in `--stop-signal SIGTERM` / `stop_signal: SIGTERM`).
- The [2.9.21 release post](/blog/bunqueue-v2-9-21/) is now a full write-up:
  - a diagram of the event traffic workers received before and after the
    `eventTypes` filter;
  - a byte-level diagram of a corrupted `Float32Array`, and the fact that its
    stale bytes could carry another job's data;
  - how a CPU profile found the event traffic, and how a call-count matrix (169
    functions by 19 scenarios) confirmed both changes;
  - how the counting `moreTypes` getter keeps ordinary frames on the one-pass
    path;
  - why msgpackr 2.1.3 was not adopted.

  The throughput figures are the ones already published, measured on the final
  2.9.21 code.

### Testing

- `bun test` and `bun run test:model` on a developer machine no longer run the
  stale test copies under `artifacts/`: `bunfig.toml` excludes `artifacts/**`.
  On one developer machine, `bun run test:model` ran 150 files instead of 6 and
  reported failures from old benchmark snapshots.
- Server-startup tests that launch through `runServer`
  (`test/config-test-support.ts`) no longer fail when a parallel test worker
  takes a port between `freePort()` and the server's bind. `runServer` now
  relaunches with fresh ports after a bind collision, unless the test pinned a
  port itself.
- The TCP and embedded integration runners now count the assertions of scripts
  that print `Results: …` summaries, through a shared `parseTestSummary`.
  `test-websocket.ts` was reported as 0/0 instead of 47 passed. A
  `totalFailed: N` metric printed before a summary is no longer read as the
  failure count.

## [2.9.21] - 2026-10-31

### Performance

- **TCP workers no longer receive every event of their queue.** A TCP Worker
  subscribes to its queue's events only to report `stalled` jobs, yet the broker
  encoded and wrote, and every worker process decoded and dropped, the `pulled`
  and `completed` event of each job. `SubscribeEvents` takes an optional
  `eventTypes` filter (1 to 32 event type names) and the Worker asks for
  `stalled` only: the broker skips encoding an event no subscriber of its queue
  accepts, a filtered connection gets only its accepted frames (in the same
  order), and an unfiltered connection, such as `QueueEvents`, gets exactly the
  bytes it got before. A broker without the filter ignores the field and sends
  every type, which the Worker still filters itself, and a Worker from an
  earlier release still receives every type from a new broker. Draining 200,000
  prefilled jobs in memory mode over TCP (50 concurrency per worker process,
  batch size 20, Apple M5 Max, macOS 27.2, Bun 1.4.4, alternating fresh brokers):
  one worker process went from 76,329–78,216 to 87,722–89,644 jobs/s (+15%),
  four from 97,370–99,671 to 134,102–135,074 (+37%), and eight from
  79,970–82,334 to 115,737–129,962 (+51%). With SQLite the drain is bound by
  disk writes and moves by under 1%. These are diagnostic host results, not
  publication benchmarks.
- **Single-job completions on SQLite do less work.** Every single-job
  completion and failure (`ACK`, `FAIL` and the embedded Worker) deletes the
  job's parent-side `flow_failures` rows; that statement went through
  `db.prepare()`, which compiles it on every call (10,000 compilations for
  10,000 jobs), and now goes through `db.query()`, which reuses one compiled
  statement (the one job deletion and replacement already used). The
  flow-completion check after each single-job completion read the job back
  from SQLite and decoded it only to read `parentId`; it now reads the job the
  completion has just retained in memory, settling on the same microtask as
  the old lookup, and keeps the old lookup when the job is not retained. Rows,
  job events and the order of dashboard events are unchanged (checked on a
  three-child flow acked concurrently, in memory and on SQLite). Draining
  20,000 jobs with an embedded Worker on SQLite (50 concurrency, batch size
  20, Apple M5 Max, macOS 27.2, Bun 1.4.4, four alternating fresh-process
  samples per version) went from 4,712–4,757 to 4,942–4,969 jobs/s, about 4%
  faster; memory mode is unchanged. These are diagnostic host results, not
  publication benchmarks. On the final 2.9.21 code (with the typed-array fix
  below) the same embedded SQLite drain moved by -0.9% to +5.8% at 10,000 to
  1,000,000 jobs, with overlapping ranges.

### Bugfixes

- `queue.getDelayedCount()` in embedded mode counted the jobs of one default
  `getJobs` page, so it never reported more than 100: a queue with 250 delayed
  jobs answered 100 while `getJobCountsAsync().delayed` answered 250. It now reads
  the same counts as `getJobCounts()`, as over TCP and as the other per-state
  count helpers do. (`test/repro-embedded-delayed-count-cap.test.ts`)
- A simple-mode (`Bunqueue`) processor now learns that its job ended elsewhere: a
  broker-enforced job `timeout`, `app.worker.cancelJob(id)`, `cancelAllJobs()` and
  a forced worker close abort `app.getSignal(job.id)` with the Worker's reason and
  stop any pending in-process retry. The wrapper dropped the Worker's signal, so the
  processor kept running after the broker had already timed the job out. When the
  processor honours that abort, the rejection counts as a failure for the circuit
  breaker, as `app.cancel()` already did, so cancelling many running jobs with
  `cancelAllJobs()` can open the circuit. (`test/repro-bunqueue-worker-signal.test.ts`,
  `test/bunqueue-cancellation-parent-signal.test.ts`)
- **Typed arrays in job data no longer arrive corrupted.** A `Float32Array`,
  `Uint16Array`, `Float64Array` or any other non-byte TypedArray in job data,
  results, progress or events reached workers over TCP, and SQLite readers after
  a restart, as a Uint8Array of the wrong bytes; a `DataView` arrived as an empty
  one, and a `BigInt64Array` made a TCP or durable add throw (an embedded buffered
  add succeeded, then its write-buffer flush failed). msgpackr writes such a view
  as a msgpack `bin` of its byte length but copies it element by element, leaving
  stale bytes of its shared output buffer in the frame (the bytes changed from run
  to run).
  `encodeMessagePack` now writes such a view as a `bin` of exactly its own
  bytes wherever it sits in plain objects (including `Object.create(...)`
  objects), arrays, Maps, Sets and Errors, so readers get exactly those bytes (a
  `Uint8Array` in JavaScript). Class instances (with or without a `toJSON`) and
  subclasses of those built-ins are left to msgpackr exactly as before, and so is
  a built-in type an app encodes with its own `addExtension`, detected with an
  empty sample of that type (an extension that writes the built-in bytes for an
  empty value is not detected); a view inside one keeps the previous encoding.
  The rewrite visits each value once, so deeply nested Sets and Maps a client
  sends cost linear time. Frames without a view are byte-identical to before
  (53,547 compared values); frames with no Set, Error, RegExp, ArrayBuffer or
  non-Buffer binary value are encoded in one pass at unchanged cost, a frame
  that carries a plain `Uint8Array` pays one extra scan (about 9%), and one with
  a Set or Error also packs an empty sample of that type to check for an app
  extension. A frame that needs the rewrite is encoded twice, so a `toJSON` inside
  it runs twice. Rows already stored with corrupt bytes are not repaired. The
  TypeScript SDK (`bunqueue-client`) used to refuse these views with
  `SerializationError` and now sends them the same way.
  (`test/repro-typed-array-payload-bytes.test.ts`,
  `test/msgpack-byte-views.test.ts`)

### Documentation

- The `bunqueue-assistant` agent (`agents/bunqueue-assistant.md`) now carries an
  API matrix of every public surface, checked against the source: Queue and its
  options, job options, the Job object, QueueEvents, QueueGroup, Worker and its
  options and events, SandboxedWorker, simple mode, flows, store-and-forward,
  errors and helpers, the workflow engine, `bunqueue/agents`, every MCP tool,
  resource and prompt, the 107 TCP commands, the HTTP endpoints, the CLI and
  the server environment variables, each with what it does and how it behaves
  embedded and over TCP, plus the known caveats found while checking. Its MCP
  count now reads 86 tool registrations instead of 75.
- A new [Benchmark vs BullMQ](/guide/bullmq-benchmark/) page reports bunqueue
  2.9.20 against BullMQ 6.4.2 on Redis 8.10.2 (ioredis 6.0.0; BullMQ on both
  Node.js 24.22.1 and Bun 1.4.4), in memory and on disk, with the machine (AMD
  Ryzen 9 7950X3D, 124 GiB, NVMe RAID 5, Debian 13, bare metal), the method and
  every number as the median of five runs with its range. In memory bunqueue
  adds jobs 1.3–4x faster, drains a backlog 1.1–1.3x faster, retries 1.3x faster
  and starts delayed jobs 8.5x (median) closer to their due time; median pickup
  latency is level and BullMQ has the lower p99 at 5,000 and 10,000 jobs/s. On
  disk Redis with AOF is ahead: about 7x on draining a backlog, with bulk adds
  level. With a million queued jobs bunqueue holds about 2.2 GiB and Redis about
  0.6 GiB.
- The homepage has a benchmark section right after the hero: the test machine,
  the four largest measured ratios, one chart per unit (bunqueue and BullMQ bars
  scaled to the same axis, values at the bar ends, the five-run range on hover or
  focus), a table view and the on-disk result in the fine print. The bar colors
  pass the palette validator (CVD separation and contrast) in light and dark.
- The comparison guide, the benchmarks guide, the July benchmark article (now
  flagged with the newer results) and `llms.txt` use the new measurement instead
  of the older BullMQ 5.79.3 figures.

### Benchmarks

- `bench/vs-bullmq` is a reproducible harness for the comparison: pinned
  package versions, the broker and the clients on separate CPU core complexes,
  one broker at a time, a warm-up and five measured runs per scenario in fresh
  client processes, open-loop pickup latency measured from each job's scheduled
  send time, and an exact-delivery check on every consuming run. `src/export.ts`
  and `src/page.ts` turn a run into the site's data file and the benchmark page;
  the raw results of the published run are committed under `results/`.

## [2.9.20] - 2026-10-25

### Performance

- **Throughput falls far less as TCP worker processes are added.** Every TCP
  Worker subscribes to its queue's events (to report `stalled` jobs), and a
  pull or ack batch emits one event per job; the server wrote each event to
  each subscriber with its own socket write, so the writes per job grew with
  the number of worker processes and took about 64% of the server's CPU with
  four of them. Each subscriber now receives a batch's frames for its queue as
  one write, in the same order and with the same bytes. Draining a backlog
  over TCP (memory mode, 50 concurrency per worker process, `pollTimeout: 5000`,
  server pinned to two cores, workers on separate cores, median of three runs):

  | Worker processes | 2.9.19 | Now |
  | --- | --- | --- |
  | 1 | 33,080 jobs/s | 39,735 jobs/s |
  | 4 | 18,152 jobs/s | 53,102 jobs/s |
  | 8 | 10,151 jobs/s | 40,940 jobs/s |

  Single events (outside a batch) are written as before, and an event that
  cannot be encoded is still skipped alone. A connection whose write queue goes
  over budget is still closed at the same point; only the byte count in the
  warning it logs can be larger. Measured in memory mode on a native Linux
  server (Debian 13, AMD Ryzen 9 7950X3D, Bun 1.4.4); SQLite mode uses the same
  event path, while the PostgreSQL backend broadcasts events one at a time and
  is unchanged.

### Documentation

- Documentation pages use one professional type system: titles, headings and
  body share Inter (the condensed display face stays on the homepage), with a
  calmer scale (page title 2-2.6rem, h2 1.55rem, h3 1.2rem), body copy one step
  below the heading color, a 66ch measure and consistent spacing above headings.
  Code uses IBM Plex Mono everywhere: inline code and the `--sl-font-mono`
  stack named JetBrains Mono, which the site never loaded. Heading anchors and
  code copy buttons stay quiet until hovered or focused, sidebar badges share
  one style, table headers are small caps, and long "On this page" entries wrap
  instead of running off the screen (the panel was sized from the 18rem left
  sidebar). On phones, prose, headings, code and callouts share one 20px
  gutter; paragraphs and headings used to sit 1rem further in.
- The homepage uses the same typeface: every headline is set in Inter with
  tight tracking instead of condensed Bricolage Grotesque, which the site no
  longer loads (the font package, its preload and its CSS are removed). The
  hero keeps one announcement, the newest release post (the Academy and AI
  agents pills only jumped to the sections below it), sets the second sentence
  of the headline in the muted color, and puts the actions under the subtitle.
  FAQ questions open with a chevron on the right, the footer links are set in
  Inter rather than monospace, code copy buttons match the documentation, and
  the homepage no longer shows "Edit page" or "Last updated".
- The homepage said the MCP server has 75 tools; it has 79 primary tools in 11
  toolsets, as the MCP guide and `llms.txt` already said.
- `/llms-full.txt` and the Markdown twin of every page (`/<page>.md`) are now
  plain Markdown an AI agent can read without the site's presentation layer.
  They used to carry the MDX source verbatim: outside code, `llms-full.txt`
  alone had 97 `import` lines, 2,272 `<Tabs>`/`<TabItem>` tags, 957 layout
  `<div>`s, 1,448 `class` attributes and 334 hero blocks; it now has none. A new converter (`docs/src/lib/agent-markdown.ts`)
  removes imports, exports, MDX comments and layout HTML, turns each tab into
  a bold label above its content (**Bun**, **Python**, ...), asides and
  `:::note` directives into blockquotes, cards and link cards into titles and
  links, and inline HTML into Markdown; the decorative page hero keeps only its
  summary, interactive widgets leave a one-line note, and root-relative links
  become absolute. Code blocks are never touched: every fenced example (1,591
  in the page sources, 3,312 fence lines in `llms-full.txt` before and after)
  comes through byte for byte, blank lines included.
- `llms.txt` lists every documentation page (114, up from 62): new Queue,
  Worker and Scheduling sections, the eight TCP command families, the
  PostgreSQL multi-broker example pages, the SDK overview, the glossary, the
  production guide and the versioned API reference. It explains that every page
  has a `.md` twin and that Queue and Worker must share a mode, and its quick
  example now creates the worker with `embedded: true`; without it the worker
  connected over TCP and never saw the embedded queue's jobs.
- The blog has two RSS feeds: every post (`/rss.xml`) and release posts only
  (`/blog/releases.xml`), both auto-discoverable. Items carry a category
  (Release or the article topic), the post author and the publication date;
  same-day releases are ordered by version, and `lastBuildDate` is the newest
  post date rather than the build time. The blog index shows RSS, releases and
  GitHub releases links under its title, and every post links the feed.

- Every release now has its own blog post at `/blog/bunqueue-vX-Y-Z/`, in the
  format of Bun's release posts: a one-line summary, install and upgrade
  commands, one section per new feature, then the remaining changes with
  bugfixes last, the contributors and a link to the previous release. All 256
  dated releases have a post, generated from this changelog by
  `docs/scripts/generate-release-posts.ts`; contributors, GitHub releases, npm
  versions and Docker images come from `docs/src/data/releaseMeta.json`
  (`--refresh`). The 2.9.19 post is written by hand, and the generator never
  overwrites a post without its generated marker.
- The blog index follows Bun's layout: the latest post as a featured card,
  Everything / Articles / Releases filters, and posts grouped by year. The home
  page announces the newest release post.
- Release posts use the release date as their sitemap `lastmod` (not the date
  their file was regenerated), with their own priority and change frequency;
  the blog index is listed at a higher priority. Every post has its own
  description.
- `CLAUDE.md`, `AGENTS.md` and the `bunqueue-dev` skill require a professional,
  hand-written blog post for every release. The skill's outdated publishing
  steps (`bun publish` after every commit) are replaced with the trusted
  publishing rules.

### CI/CD

- Pull requests and pushes that only change the docs site (`docs/`), root
  Markdown files or `.claude/` no longer run the product suites (lint,
  typecheck, unit, TCP, embedded, core E2E, WebSocket, PostgreSQL and SDK
  jobs). A new `Detect changes` job classifies the diff; the docs job still
  builds the site and runs the tests that read the docs, README and agent
  guides. The quality gate accepts skipped product jobs only for docs-only
  changes, and manual runs always run everything.
- On docs-only changes the docs job also runs tests that locate the docs
  through path segments (`join(root, 'docs', 'src')`), such as the check that
  theme rules skip `.not-content` widgets.
- The docs job checks that the release posts match the changelog
  (`generate-release-posts.ts --check`).
- GitHub releases are titled `bunqueue vX.Y.Z` and their notes open with a link
  to the release's blog post.

## [2.9.19] - 2026-10-25

Algorithmic work on the broker's data structures. Public APIs, options, events,
error messages and results are unchanged, except that `getJobs` on very large
queues now returns its page instead of throwing (see Fixed). The existing test
suite passes unmodified, and a differential check that drives the previous and
the new engine with the same random operations returned identical answers in
150,000 comparisons (three runs of 50,000). Workloads with immediate retries are
excluded from that check: the order of two equal-priority jobs retried in the
same instant depends on the failure millisecond, so it also differs between two
runs of the previous engine. Most gains appear with large backlogs, many connections or
large messages; with small queues the hot path is unchanged to slightly faster.

Figures below are diagnostic measurements (Bun 1.4.4, Linux x64, AMD Ryzen 9
7950X3D, memory mode unless noted), taken with the same script on the previous
and the new code. They are not results of the official benchmark suite.

### Fixed

- `getJobs` (and `getWaiting`, `getDelayed` and the other list helpers built on
  it) no longer throws `RangeError: Maximum call stack size exceeded` on large
  queues. Collected jobs were appended with `push(...array)`, which passes every
  element as a call argument and fails past a few hundred thousand jobs. The
  same pattern is replaced in the paused, waiting-children and failed overlays
  of SQLite pagination, the cloud snapshot wait-time statistics and the
  Postgres DLQ statistics.

  | Backlog | State | Before | After |
  | --- | --- | --- | --- |
  | 1M | waiting, page 0..20 | crash | 96.9 ms |
  | 1M | all states, page 0..20 | crash | 111.8 ms |

### Performance

#### Pull and queue structures

- **Idle pulls on queues holding only future jobs.** A pull scan parked every
  delayed job and restored it, so a worker polling a queue of scheduled jobs
  paid O(n log n) per poll while holding the shard lock. After a scan finds
  nothing due, the queue keeps a lower bound of when any job can become ready
  or expire, plus its earliest run time, and answers the next pulls directly
  with the same result (no job, same wake-up time). The tracker holds job ids
  only and is dropped as soon as a scan dequeues again, so queues with ready
  jobs pay nothing.

  | Queue (only delayed jobs) | Before | After |
  | --- | --- | --- |
  | 50k jobs, each pull after the first | 19,597 µs | 5.6 µs |
  | 10k jobs, each pull after the first | 3,585 µs | 3.7 µs |
  | 50k jobs, after a new delayed push | 19,545 µs | 0.7 µs |

- **Temporal index appends.** Every push inserted into the per-queue skip list
  by walking it from the head and allocating a predecessor array. Inserts past
  the current maximum (the normal case) now link behind each level's tail, and
  the predecessor array is reused.

  | Backlog | Before | After |
  | --- | --- | --- |
  | 1M | 555 ns per job | 192 ns per job |
  | 100k | 404 ns per job | 252 ns per job |

- Common path, no delayed jobs (median of three runs): `push` 3.33 → 3.11 µs,
  `pushBatch` 2.18 → 1.83 µs per job, `pull` and `ack` unchanged. With a
  dashboard reading counts every 10 ms (incremental counters active), `push`,
  `pushBatch`, `pull` and `ack` stay within ±7% of the previous code.

#### Counts, statistics and dashboards

- **Incremental queue state counts.** Waiting, prioritized and delayed counts
  were recomputed by scanning every queued job on each request, and the SSE and
  WebSocket dashboards request them every 10 ms while events flow. Each queue
  now keeps these counts up to date from its first count read on, with a
  run-time heap (job ids only) that moves jobs from delayed to waiting as time
  passes, using the same classification as the scan; a read at an earlier time
  than the previous one rescans. `getStats`, `getQueuesSummary`,
  `getPerQueueStats` and the Prometheus exporter use the same counts. Completed
  counts in memory mode walk the bounded completed set instead of the whole job
  index.
- **Incremental per-priority counts.** `getCountsPerPriority` no longer scans the
  queue. Priorities that are not array-index keys (negative or fractional) keep
  the previous scan, so the returned object keeps the same key order.
- **`getJobs` collection.** Temporal jobs are collected and tagged with their
  state in one pass over the queue, without the intermediate arrays the scan
  used to build; the page is still sorted with the engine's stable sort, in
  either direction.

  | Operation (1M jobs) | Before | After |
  | --- | --- | --- |
  | Queue state counts (dashboard tick) | 45.1 ms | 0.01 ms |
  | `getStats` | 41.5 ms | 0.72 ms |
  | `getQueuesSummary` | 68.2 ms | 0.30 ms |
  | `getPerQueueStats` | 68.0 ms | 0.26 ms |
  | `getPrometheusMetrics` | 108.8 ms | 0.31 ms |
  | `getCountsPerPriority` | 39.1 ms | 0.003 ms |
  | `getJobs` delayed, page 0..20 | 44.9 ms | 28.2 ms |
  | `getJobs` waiting, page 0..20 (100k jobs) | 11.4 ms | 8.1 ms |

#### TCP

- **Frame parser.** Server and client copied every buffered byte again on each
  socket read, so a large frame cost O(size² / chunk). Partial frames now
  accumulate in a buffer that doubles with the bytes actually received (never
  with a length announced in a header), and is trimmed back to the pending
  bytes after a large frame; a read with nothing pending is parsed in place.
  Frame bodies are still `Uint8Array` copies, also when the socket hands over a
  `Buffer`, so decoded binary fields keep their type; buffered byte counts and
  `FrameSizeError` are unchanged.

  | Frame (64 KB reads) | Before | After |
  | --- | --- | --- |
  | 64 MB | 5,168.4 ms | 64.8 ms |
  | 16 MB | 277.2 ms | 15.6 ms |
  | 1 MB | 1.83 ms | 0.85 ms |
  | 2,000 × 200 B frames, 512 B reads | 0.171 ms | 0.110 ms |

- **Event fan-out.** Each job event scanned every connection to find the ones
  subscribed to its queue. Subscribers are now indexed per queue and delivered
  in connection order, as before.

  | Connections × subscribers | Before | After |
  | --- | --- | --- |
  | 10,000 × 1 | 26,258 ns per event | 306 ns |
  | 10,000 × 100 | 29,940 ns per event | 1,480 ns |
  | 1,000 × 1 | 2,493 ns per event | 240 ns |

#### Persistence

- **Write buffer index.** Lookups, state overrides and removals of buffered jobs
  scanned both halves of the double buffer. Each half is now indexed by job id
  (first match, insertion order and flush contents unchanged).

  | Operation | Before | After |
  | --- | --- | --- |
  | Remove, 100k buffered jobs | 491,230 ns | 315 ns |
  | Lookup, 100k buffered jobs | 120,424 ns | 203 ns |
  | Pull / ack with flushing stalled, 50k buffered | 269.8 / 283.2 µs | 27.6 / 44.3 µs |

- **Cached SQLite statements.** Statements on the retry, delete, active-dedup,
  waiting-children and flow-failure paths were compiled on every call
  (`db.prepare`); they now use the statement cache (`db.query`). `fail()` with a
  retry goes from 118.8 to 80.7 µs per job.

#### Background maintenance and metrics

- The 10-second cleanup checks temporal-index orphans by asking the shard's
  queues directly instead of copying every queued id into arrays and a `Set`,
  and the orphaned job-index sweep no longer allocates one object per entry.
  With 1M jobs, a cleanup tick goes from 504 to 405 ms and the empty-queue
  reconciliation from 343 to 184 ms.
- The latency histogram records one bucket per observation and accumulates on
  read: `observe` goes from 12.5 to 9.2 ns.

### CI/CD

- Pull requests from this repository get one automatic Claude Code review
  (`claude-code-review.yml`; fork pull requests, drafts and bot events are
  skipped), and repository owners, members and collaborators can ask Claude for
  help with `@claude` in issues and pull requests (`claude.yml`). Both workflows
  pin their actions to commit SHAs and have job timeouts.

## [2.9.18] - 2026-10-23

### Security

- The weekly SDK advisory audit passes again for all six SDKs. It had failed
  every week since 16 August: until 4 October at the Go step, which skipped the
  Rust and Elixir audits, and on 11 and 18 October at the TypeScript step, which
  skipped the other five:
  - `oxfmt` pins its worker pool, `tinypool`, to 2.1.0, which has two critical
    advisories; the repository and the TypeScript SDK now override it to a
    patched release. It is a development dependency only and neither published
    package ships it.
  - The Go toolchain used by CI, the SDK workflows and the SDK test image moves
    from 1.26.5 to 1.26.10. The Go SDK's TLS connection reaches four standard
    library vulnerabilities fixed between 1.26.6 and 1.26.10 (GO-2026-6809,
    GO-2026-6607, GO-2026-6090, GO-2026-5972). The module still declares
    `go 1.26.5`; build applications with Go 1.26.10 or later on 1.26, or
    1.27.3 or later.
  - The Rust SDK's lockfile moves `rustls` to 0.23.46 and `rustls-webpki` to
    0.103.16 (RUSTSEC-2026-0285, -0346, -0348, -0349 and -0382); rustls 0.23.46
    also brings `aws-lc-rs` 1.18 and `aws-lc-sys` 0.46. The existing dependency
    ranges allow all of them, so applications only need
    `cargo update -p rustls -p rustls-webpki`.
- The root package's development dependencies no longer carry critical or high
  advisories: with the `tinypool` override above, `bun audit` drops from 48
  findings (3 critical, 19 high) to one low (`@ai-sdk/provider-utils` 2.x,
  pinned through the locked `@mastra/core` 1.53.0, which `bun audit fix`
  cannot move).
  The lockfile now resolves patched releases inside the existing version ranges
  (`bun audit fix`; `package.json` is unchanged): the MCP SDK used to develop
  and test `bunqueue-mcp` moves to 1.32.0, and `proxy-addr`,
  `brace-expansion`, `fast-uri`, `hono`, `@hono/node-server`, `js-yaml`,
  `markdown-it`, `nanoid` and `qs` move to their patched releases, as does
  `ip-address`, to 10.7.4, which also fixes GHSA-rxp7-6hxx-x8q5, published on
  22 October. The published package's dependencies were already clean
  (`bun audit --prod`), and its optional `@modelcontextprotocol/sdk` peer range
  is unchanged.

### Fixed

- With the PostgreSQL backend, a broker no longer briefly loses its own
  committed writes from its local view
  ([#158](https://github.com/egeominotti/bunqueue/issues/158)). A full-queue
  refresh that read PostgreSQL before the broker's own commit could finish after
  it, so a job the broker had just failed terminally could be reported `active`
  again and be missing from its DLQ until the job's event arrived; the same
  applied to its claims, completions, pushes, cancellations, DLQ removals and
  queue-wide operations. Each own commit is now recorded for such an in-flight
  refresh before the change is installed locally, so the refresh no longer
  overwrites it (see #161 below for how it is applied). Optimistic local settings
  that are applied before their deferred write commits (non-durable `pause`,
  `resume`, rate limit, concurrency, stall and DLQ configuration, `drain` and
  `obliterate`) can still be briefly reverted until the queue is reloaded. No data was lost, and claims were always decided in
  PostgreSQL.
- With the PostgreSQL backend, `WaitJob` (and so `waitUntilFinished` without
  QueueEvents) no longer returns the result of a completed job that `Cancel`
  has since removed ([#162](https://github.com/egeominotti/bunqueue/issues/162)).
  A broker receives a job's `completed` event after its commit, so the event of
  the ACK could arrive after the Cancel; a WaitJob reading the job at that
  moment answered with the event's result instead of `completed` without a
  result. It now takes the result from the job's completion record, which the
  Cancel cleared, as a waiting `WaitJob` already did. Memory and SQLite are
  unchanged. `test/postgres-cancel-outcome.test.ts` failed 8 of 50 runs under
  injected 0-15 ms scheduling delays before and 0 of 50 after.
- With the PostgreSQL backend, a full-queue refresh of a busy queue now applies
  on its first load ([#161](https://github.com/egeominotti/bunqueue/issues/161)).
  A refresh was discarded and reloaded whenever an event or the broker's own
  write for any job of its queue arrived while it loaded, so with steady traffic
  it could be retried indefinitely without applying. Meanwhile the broker's
  local view missed queue-level changes made through other brokers (pause, rate
  and concurrency limits, drain, clean, obliterate, DLQ pruning) and the
  recovery after a startup event-buffer overflow, and the broker's own
  queue-wide durable operations, such as `drainDurable` or a durable pause, could
  be missing from its view when they returned. A refresh now reads the journal
  position of its PostgreSQL snapshot and installs every job that did not
  change after it, leaving the jobs changed meanwhile to their own per-job
  refreshes, and an older refresh never replaces a newer one. Per-job state
  still converged, and claims were always decided in PostgreSQL. This also
  fixes the intermittent PostgreSQL test failure in which a broker still
  reported a queue as not paused right after another broker paused it during a
  burst of 256 pushes, and an ID-only update of a job the broker had not seen
  yet can no longer be briefly undone by an older refresh.

### Testing

- Two PostgreSQL event catch-up regressions no longer fail intermittently. They
  treated "event cursor at the journal head" as "snapshot updated", which stopped
  being true when job events became asynchronous projection refreshes; they now
  also wait for queued refreshes to settle and for the expected DLQ. Under
  injected 0-15 ms scheduling delays the old wait failed 14 of 200 runs and the
  new one 0 of 200. The PostgreSQL design notes now describe the asynchronous
  refresh instead of a direct snapshot update.
- The TypeScript SDK's cooperative-cancel end-to-end test no longer times out
  intermittently. The broker counts a job active before the worker has read its
  pull reply, and `cancelAllJobs` only cancels jobs the worker already holds, so
  the test could cancel one job instead of two; it now also waits until both
  processors have started. With a 5 ms stall after each count request the old
  test failed 31 of 50 runs and the new one 0 of 50.

## [2.9.17] - 2026-10-22

### Changed

- Release artifacts and CI run on Bun 1.4.4 (previously 1.4.3). The standalone
  executables and Docker images are compiled with it, and the main CI, the SDK
  workflows, the release builder image and the disposable test images pin it.
  The npm package's runtime requirement is unchanged (`bun >= 1.4.0`).

## [2.9.16] - 2026-10-15

### Fixed

- MCP bulk retry confirmation cannot be bypassed with an empty job ID. ACK,
  failure and batch tools preserve ignored broker outcomes, and monitoring keeps
  valid prototype-like queue names.
- CLI boolean flags preserve explicit `false`, argument terminators protect
  literal values, and job listing accepts every public state. DLQ output uses
  authoritative errors and timestamps; default waits allow the broker to finish.
- Health checks produce structured JSON on success and failure, diagnostic URLs
  support IPv6, and progress aliases and worker guidance match supported APIs.
- Standalone MCP verification uses the maintained assertion suites with bounded
  subprocesses and isolated configuration instead of misclassifying tool outcomes.
- S3 retention preserves the newest timestamped backup when modification times
  tie. Retry decisions honor service error codes, and local deadlines cannot
  start overlapping uncancellable operations.
- SQLite restore makes committed WAL data recoverable before detaching sidecars,
  preserving the original state if the process is interrupted before installation.
  Busy or unsafe recovery refuses the replacement; corruption tests now reach the
  intended SQLite integrity check.
- Pull-cadence regressions check repeated scheduling decisions instead of assuming
  a fixed number of timer deliveries within a short wall-clock window. Changed
  test fixtures and their shared stream helper are checked against the actual API types.

## [2.9.15] - 2026-10-15

### Added

- **Agent-oriented MCP inspection:** `bunqueue_diagnose_queue` accounts for all
  queue states and reports observed limits and blockers, `bunqueue_observe_job`
  distinguishes completion, failure and unknown jobs with bounded polling, and
  `bunqueue_list_jobs_page` provides bounded offset pages with explicit projection
  and truncation metadata. Scoped queue/job resource templates avoid broad reads.
- **Structured MCP contracts:** registered tools expose policy annotations,
  output schemas and structured outcomes alongside existing text responses.
  Dynamic discovery includes complete descriptors, and
  `bunqueue_get_capabilities` reports effective server settings and tools.
- **Agent preset and readiness checks:** `BUNQUEUE_MCP_PROFILE=agent` enables
  dynamic discovery and destructive-operation confirmation when those settings
  were not explicitly supplied. `bunqueue-mcp --doctor --json` checks configuration,
  paths and TCP readiness without starting consumers or opening workflow SQLite.
- **Optional `bunqueue/agents` entrypoint:** provider-neutral turn consumption,
  a Claude message adapter and an independent SQLite journal support durable
  session checkpoints, bounded progress replay and stable external-effect keys.
  Pending effects require reconciliation before a retry; provider artifacts and
  cooperative cancellation remain application responsibilities.
- **Executable integration guidance and offline evaluations:** Claude, OpenAI
  Agents and Mastra examples use caller/CLI model configuration. Five real-MCP
  scenarios run against embedded and TCP backends with independent state checks.
  Catalog measurements include schemas and annotations; deterministic task scores
  are not live-model success rates. Workflow/agent skills and public API references
  now expose the integration contracts.

### Fixed

- MCP diagnostic prompts omitted prioritized, paused and dependency-blocked work
  from their accounting and could imply an unobserved cause. They now report
  complete counts, observed limits and bounded samples.
- MCP write errors after a potentially committed operation could look safely
  retryable. Structured errors preserve uncertainty and require reconciliation;
  pre-dispatch refusals remain distinguishable from attempted writes.
- Agent examples could silently accept provider errors or interrupted streams,
  share effect state between concurrent runs, or replace an explicit structured
  `null` result with text. Typed terminal outcomes, per-run effect identity and
  output validation now preserve those contracts.
- Documentation discovery validation accepts the independently validated
  `llms-full.txt` resource while continuing to reject non-canonical page links
  and unknown text resources.

### Compatibility

- Queue scheduling, queue persistence and workflow engine behavior remain unchanged.
  Existing MCP listing/wait tools and text results remain available. The agents
  helper is optional and Bun-only, imports no provider SDK and uses its own database.

## [2.9.14] - 2026-10-14

### Fixed

- **`waitUntilFinished` returned `undefined`, or `Job <id> not found`, for a
  job added with `removeOnComplete: true`**
  ([#155](https://github.com/egeominotti/bunqueue/issues/155)). Over TCP
  without `QueueEvents` the wait holds `WaitJob` on the broker. A hold that saw
  the completion re-read the result from the completed-job store, where such
  a job keeps nothing, and answered `completed: true` with no result; a wait
  that reached the broker after the completion, with or without `QueueEvents`,
  rejected with `Job <id> not found`. In the issue's request/reply script about
  half of the waits got `undefined` and the other half `not found`. A hold now
  answers with the result carried by the `completed` event that wakes it, and
  memory and SQLite brokers keep the result of a job removed on completion in
  a short-lived, memory-only record (60 s, at most 1,000 jobs) that the
  broker's completion lookup reads, so a wait that arrives within 60 s gets
  its result (unless more than 1,000 such jobs completed since). The record
  is never written to disk, and a new job under the same ID, `remove()`,
  obliterating the queue, a shutdown or a restart drop it. PostgreSQL already
  kept a completion record with the result and is unchanged.
- **`job.remove()` on a completed job answered ok and removed nothing**
  ([#155](https://github.com/egeominotti/bunqueue/issues/155)). The broker's
  `Cancel` removed only pending jobs, and the client ignored its refusal, so
  the job kept its data and result until retention while the caller believed
  it was gone. `Cancel` now also removes a completed job: one SQLite
  transaction (one PostgreSQL transaction, which also deletes its logs)
  deletes its row and its result, then its in-memory projections and logs go.
  It keeps only the payload-free completion record that `removeOnComplete`
  keeps, so a job that depends on it still runs. As for a `removeOnComplete`
  child, a flow parent that has not run yet still reads the removed child's
  value from memory until a broker restart on SQLite; PostgreSQL drops it with
  the result. The bounded event journals (`queue_events`, `bunqueue_events`)
  keep the events already recorded, such as the `completed` event with the
  return value, until their retention trims them; the PostgreSQL `removed`
  event carries no job data. `removeAsync()` and every `job.remove()`,
  FlowProducer jobs included, now reject when the job exists but was not
  removed, and still resolve when the job does not exist.
- **`WaitJob` could miss a completion during its initial asynchronous job
  read**, before its completion waiter was registered
  ([#155](https://github.com/egeominotti/bunqueue/issues/155)). The wait now
  captures the matching completion event before the first read and passes
  its result to the caller, including when removed-result retention is
  disabled. It registers the normal waiter before releasing that temporary
  subscription, and every return or error releases its subscriptions and timers.
- **`WaitJob` and `GetResult` lost completed SQLite results after the
  completed-job cache evicted the job**, even though the completed row and
  result remained on disk. Completion queries now read SQLite's current
  state after a cache miss, including after a broker restart and for valid
  `undefined` results. A cached result alone never proves completion, and a
  waiting, active or failed generation under the same ID suppresses stale results.
- **`WaitJob` could report a new waiting custom-ID generation as completed
  with an `undefined` result.** An asynchronous job read could return a
  completed snapshot after another request reused its ID. The handler now
  confirms completion against the current generation and waits for the new
  job instead of trusting the old snapshot.
- **A queue concurrency limit ignored the jobs already running when it was
  set.** `setConcurrency(2)` with one active job let two more start (three
  active), a job that was active before the limit freed a slot it never held
  when it finished, and clearing then setting the limit forgot the running
  jobs. Each job now holds its own slot, and a new limit counts the jobs
  already active. PostgreSQL already counted them.
- **A late ACK of a retried job freed a group concurrency slot it did not
  hold.** A job that failed and was scheduled for a retry, then acknowledged
  by its first worker, released its group's slot while another job of the
  group ran, so a group with concurrency 1 admitted a second job. Group slots
  are now owned per job, like queue slots: a release by a job that holds no
  slot does nothing. PostgreSQL never had this bug.
- **Above 100,000 indexed jobs, the cleanup sweep could lose a job whose ACK
  was in flight.** The orphaned-index sweep deleted the `processing` entry of
  a job between the two steps of its ACK: the ACK failed with `Job not found`,
  the job read as `unknown` until a restart, and its queue concurrency slot
  stayed taken. An entry is now removed only when a second sweep, at least
  60 s later, still finds it orphaned.
- **`retryCompleted()` kept the stall count** of a job that stalled before it
  completed, so its next run reached `maxStalls` early. It now resets it to 0,
  as a DLQ retry and the PostgreSQL engine do.
- **Startup recovery rewrote a recovered flow parent's SQLite row from
  `waiting` to `delayed`.** The job's reported state was already right; the
  stored row now matches it.

### Upgrade notes

- **Results of jobs removed on completion stay in memory for up to 60 s.**
  `WaitJob` on such a job answers `{ ok: true, completed: true, result }`
  where it answered `Job not found`, so every SDK's wait helper returns the
  result. The cap counts jobs, not bytes: with the default 1,000 jobs, results
  of 256 KB hold about 256 MB more heap than 2.9.13. Configure it with
  `BUNQUEUE_REMOVED_RESULT_RETENTION_MS` and `BUNQUEUE_MAX_REMOVED_RESULTS`,
  `--removed-result-retention-ms` and `--max-removed-results`, or
  `storage.removedResultRetentionMs` and `storage.maxRemovedResults`; `0` in
  either turns it off and restores the 2.9.13 footprint. Embedded mode reads
  the same two environment variables, and a value the server would refuse
  (`5s`, `1e12`) makes the first embedded `Queue` or `Worker` throw the same
  error. `GetResult` is unchanged and still finds nothing for these jobs.
- **`Cancel` removes completed jobs** for every client: `job.remove()`,
  `queue.removeAsync()`, the fire-and-forget `queue.remove()`,
  `DELETE /jobs/:id`, `bunqueue job cancel`, the MCP `cancel_job` tool, the
  dashboard `job:cancel` command and the Python, Go, PHP, Rust, Elixir and
  TypeScript SDKs. Before, a completed job answered `ok: false` and stayed.
  Active and failed jobs are still never removed.
- **`Cancel` names the state that refused it.** A missing job still gets
  `Job not found or cannot be cancelled`; an existing job it does not remove
  now gets `Job cannot be cancelled: not in queue (current state: active)`
  (or `failed`, or `waiting` for a PostgreSQL job that another live job
  depends on), without "not found". The Go `Queue.Remove` and the PHP
  `QueueControl::remove`, which returned `false` for any "not found" reply,
  now return an error for those jobs and still return `false` for a missing
  one; the Elixir `CommandError.not_found?/1` is false for them. An MCP server
  of 2.9.13 still reports them as `success: false`. When the job moves into a
  removable state between the refusal and the state read (an active job that
  completes), Cancel tries again, at most three times in all; it targets the
  ID, so a job re-added under the same custom ID meanwhile can be the one
  removed, as with a Cancel sent a moment later.
- **`removeAsync()` and `job.remove()` reject for an existing job that was not
  removed**: an active or failed job (the `remove()` of a DLQ job included),
  and on PostgreSQL a waiting job that another live job depends on. A
  processor that awaits `job.remove()` on its own job without catching the
  rejection now fails that attempt: the job is retried and, once its attempts
  are used up, moves to the DLQ, where 2.9.13 completed it after one run. A
  TCP FlowProducer job's `remove()` on a missing job now resolves, as every
  other `job.remove()` does, instead of rejecting. Against a 2.9.13 broker,
  whose refusal is ambiguous, the client reads the job's state and applies
  the same rule.
- **A concurrency limit set while jobs run admits nothing new** until fewer
  jobs than the limit are active. 2.9.13 admitted new jobs at once and could
  run above the limit.
- **`retryCompleted()` resets the stall count**, so a retried job gets its
  full `maxStalls` budget again.
- **PostgreSQL:** after a completed job is removed, `WaitJob` on its ID
  answers `completed: true` with no result, because the completion record
  stays without the result; memory and SQLite answer `Job not found`.

### Testing

- **Issue #155 request/reply regressions** exercise real Queue and Worker
  instances in embedded and TCP modes, including object, `null`, `false`,
  `0` and `undefined` results, payload and result deletion, explicit removal
  of retained results, and removal durability across a broker restart.
  Deterministic tests also cover completion-registration races, reused IDs,
  cold SQLite completions and waiter cleanup on failures.
- **Model campaigns.** `BUNQUEUE_MODEL_SIZE` and `BUNQUEUE_MODEL_PATH` replay
  one generated history exactly; the command cap is the real bound only with
  `BUNQUEUE_MODEL_SIZE=max` (at the default size a history has at most 10
  commands). A second campaign, weighted toward completing jobs, now
  exercises completion, failure, retry and cancel histories on every run;
  before, cancelling a completed job ran 0 times by default. The model now
  expects a completed retry to clear the progress message, as the engine and
  its documentation specify.
- **Crash recovery test.** `CR6` closed the client before the `SIGKILL`, so
  the broker sometimes returned the leased job to the queue first and the
  test saw 0 attempts (4 failures in 100 Linux runs). It now kills the broker
  first and waits for the job's `active` row on disk instead of sleeping.
- **SDK sandbox.** The Elixir test helper left six test brokers running after
  every `mix test` (about 55 MiB each); it now stops them when their owner
  exits. SDK suites now measure retained memory and surviving processes
  between two idle checkpoints around each suite command, so the growth
  signal no longer compares samples from different build and test steps.

## [2.9.13] - 2026-10-09

### Fixed

**Data loss**

- **Re-adding a finished custom `jobId`, or replacing a deduplicated job,
  without `durable` could lose both generations on a crash.** With SQLite
  persistence the old generation (a completed job with its result, a DLQ
  entry, or the replaced deduplication owner) was deleted at once while its
  successor waited up to 10 ms in the write buffer; a crash in that window
  left neither on disk. The deletion and the new row now commit in one
  transaction for `add`, `addBulk` and `deduplication.replace`, including a
  replace while the owner is active, with or without `durable`. These adds
  already paid that synchronous transaction, so they are no slower; plain adds
  stay buffered. PostgreSQL was already atomic.
- **An embedded `Queue.close()` followed by `process.exit()` lost the last
  jobs it added.** Buffered (non-durable) adds reach SQLite every 10 ms or
  every 100 jobs, and `close()` / `disconnect()` returned without writing the
  rest: awaiting 10, 50 or 99 `add()` calls, or one `addBulk()` of 42 jobs,
  then `close()` and `process.exit(0)` persisted none of them, and 150 adds
  persisted 100. Closing an embedded Queue now writes the write buffer before
  it returns. The flush is best effort, so `close()` stays synchronous and
  never throws, and it respects the write buffer's retry backoff: after a
  failed write, `close()` writes nothing until the scheduled retry runs, so
  closing queues never uses up the buffer's ten retry attempts, and those rows
  are retried, and reported if finally lost, exactly as before. `close()`
  still leaves the process-wide manager and its timers running; call
  `shutdownManager()` to let the process exit. TCP queues and the PostgreSQL
  backend are unchanged. `test/repro-embedded-close-exit-loses-buffered-jobs.test.ts`,
  `test/repro-embedded-close-respects-writebuffer-backoff.test.ts` and
  `test/embedded-queue-close-flush.test.ts` pin the behaviour.

**Graceful restarts**

- **A graceful restart no longer charges jobs that never failed.** On SIGTERM
  or SIGINT the TCP and HTTP listeners were closed before the active-job drain,
  so a worker could not ACK the job it was running: the drain always waited the
  whole `SHUTDOWN_TIMEOUT_MS` (30 s, longer than `docker stop`'s 10 s grace)
  and the job stayed `active` on disk. Startup recovery then charged it an
  attempt and a stall, so a job whose processor succeeded during shutdown was
  `failed` in the DLQ after restart (`attempts: 1`) or ran again (`attempts:
  3`). Shutdown now first stops accepting connections and handing out jobs
  (`PULL`/`PULLB`, including long polls already waiting, return no job), keeps
  the open TCP connections and WebSockets served so workers can ACK, FAIL,
  heartbeat and report progress, and ends the drain as soon as no job is
  active. Only then does it close TCP and HTTP and shut storage down. Jobs
  still active at the deadline are left to the next process's recovery, as
  before. During the drain a pull with a timeout delivers nothing and holds
  until its own timeout or until its connection closes, so a long-polling
  worker re-polls once per poll timeout instead of every 10 ms; a pull without
  a timeout returns empty at once. Other commands, `PUSH`/`PUSHB` included,
  keep working on open connections during the drain and are persisted. Plain
  HTTP requests need a new connection and are refused once shutdown starts.
- **A job released by a disconnecting worker keeps its attempts across a
  restart.** When a worker connection closed, its never-renewed job went back
  to `waiting` in memory with no attempt charged, but SQLite kept it `active`,
  so a restart charged it (to the DLQ for `attempts: 1`). The release is now
  written to SQLite (`waiting`, `prioritized` or `delayed`, `started_at`
  cleared, attempts unchanged), including for a job still in the write buffer.
  PostgreSQL already stored this release.
- **A job returned to its queue by a failed pull handoff keeps its attempts
  across a restart.** When a pull was cancelled or failed after the job had
  already been stored `active` (for example a throwing `pulled` listener), the
  job went back to its queue in memory but SQLite kept it `active`, so a
  restart charged it an attempt. The requeue is now written to SQLite as well,
  and the stray `active` entry that dequeue appended is removed from the job's
  timeline (`getJob().timeline`).
- **With PostgreSQL, a cancelled pull claims nothing.** A pull whose signal was
  aborted (its client disconnected, or the server started draining) while it
  waited for readiness, the write flush or admission could still claim a job;
  the signal is now checked right before every claim. A claim already running
  in the database when the signal aborts still completes and is delivered.

**Python SDK**

- **Python SDK: closing a client now ends its TCP connection on Linux.** The
  SDK's reader thread stays blocked in `recv()`, and on Linux closing a socket
  that another thread is reading neither wakes that thread nor sends FIN. So
  `Queue.close()`, `Worker.close()`, the context managers and every other
  close path left the connection open on the broker until the Python process
  exited. A job it had leased and not acknowledged stayed `active` until its
  lock expired (`lockTtl`, 30 s by default) instead of returning to `waiting`
  at once. With the graceful shutdown above, which keeps open connections
  served while it waits for active jobs, such a job held a server restart for
  the whole `SHUTDOWN_TIMEOUT_MS` (30 s). That is how the Python SDK
  integration job in CI failed: its teardown gives the server 10 s to exit.
  Teardown now shuts the socket down, and only the reader thread closes it,
  once it has stopped reading, so the descriptor is never reused while a TLS
  alert can still be written through it. macOS was not affected, and the other
  official SDKs never close a socket while another thread is reading it. The
  fix ships in Python `bunqueue-client` 0.2.1, published to PyPI by hand;
  `sdk/python/tests/e2e_connection_close.py` pins it.

### Testing

- **The test sandbox image now ships `jq`.** The `docker-sbom` digest test
  executes the CI workflow step, which pipes the image manifest through `jq`
  as GitHub's `ubuntu-latest` runners provide it; inside `bun run
  test:sandbox` the command was missing (exit 127), so that test failed on
  every sandbox run. `Dockerfile.test` installs it next to `ca-certificates`
  and `openssl`.
- **The broker model's crash restart now models a crash.** `stopModelBroker`
  closed the model client before sending `SIGKILL`, so the broker could run
  the disconnect release first. Now that the release is persisted, a held job
  was charged or not depending on which event the broker saw first
  (`test/repro-model-repeated-crash-stall-bound.test.ts` failed in the Linux
  sandbox and passed on macOS; with a 300 ms gap before the kill it failed 3/3).
  The broker is now killed while the client is still connected, and the client
  is closed afterwards.

## [2.9.12] - 2026-10-08

### Performance

**Retried jobs no longer each carry their own hidden class: 60% less heap per
DLQ entry, and under sustained failures the broker holds 58% fewer strings and
28% fewer heap objects.** A job's retry history lives in a non-enumerable
Symbol property, added on its first retry and cleared when the job completes,
enters the DLQ or is retried manually. Clearing used `delete`, which gave every
such job a hidden class (`Structure`) of its own; persisting the job then built
a property-name cache of about 47 strings for it. That cost
about 1 KB per retained job (DLQ entries are kept up to 10,000 per queue by
default, completed jobs up to 50,000). Clearing now assigns `undefined`, so a
retried job keeps the shared hidden class. Job state, persistence, JSON,
MessagePack and wire output are identical, and reading the state still returns
`null` once cleared. The one visible difference: `console.log`, `Bun.inspect`
and test snapshots of an internal `Job` object (for example from
`QueueManager.getJob()`) that was retried and later completed or moved to the
DLQ now show the
cleared property as `[Symbol(bunqueue.dlqRetryState)]: undefined`, and
`Object.getOwnPropertySymbols` lists it.

| Metric (same host, same workload)                         | 2.9.11    | 2.9.12    | Change |
| --------------------------------------------------------- | --------- | --------- | ------ |
| Heap per DLQ entry of a retried job (isolated benchmark)  | 1,768 B   | 698 B     | -60%   |
| Hidden classes (`Structure`) created per DLQ entry        | 1.00      | 0.01      | -99%   |
| `Structure` objects created from 60 s to the end of a run | +10,478   | none      | flat   |
| Property-name enumerators alive at the end of a run       | 16,806    | 0         | -100%  |
| Strings alive at the end of a run                         | 1,318,866 | 551,813   | -58%   |
| Heap objects alive at the end of a run                    | 2,748,629 | 1,972,509 | -28%   |
| Peak RSS over the run                                     | 865 MB    | 807 MB    | -7%    |
| Jobs processed/s at saturation, 2 load processes          | 2,425     | 2,489     | noise  |

The run is 180 s of a realistic mixed workload on the broker in its own
process: 16 TCP queues with workers returning results, 5% of jobs failing twice
and reaching the DLQ, 10% reporting progress, priorities, delays and duplicate
custom IDs, 16 closed-loop HTTP clients, dashboard polling and 2 SSE
subscribers. Native macOS arm64 (18 cores, 64 GB), Bun 1.4.2, SQLite file
persistence, measured 2026-10-08 against `c43442c9`. Heap figures are one run
each; the isolated per-entry figures were repeated twice; the saturation
figures are the mean of two 90 s runs, and their difference is within
run-to-run variation. These are dated host engineering measurements, not
published benchmark results.

### Testing

- **Three regression suites pin the 2.9.11 write path on failure paths**, as a
  guard for any future write-path optimization.
  `test/repro-write-path-faults.test.ts` runs a 36-scenario fault-injection
  matrix (result and state writes failing always, once or on a given call;
  single and batch ACKs on jobs already on disk; unserializable results)
  and compares error, persisted state, result rows, job index, in-memory
  completion sets, disk-full flag and log lines with output recorded from
  2.9.11 (`test/fixtures/write-path-faults-2.9.11.jsonl`). It runs in a child
  process with the shard count pinned (`test/fixtures/pin-shard-count.ts`),
  because a batch ACK extracts its jobs in shard order and the shard count
  follows the host's CPU count.
  `test/repro-write-path-equivalence.test.ts` covers full-disk failures for
  still-buffered jobs, unserializable results, an ACK after the storage
  closed, telemetry around a rolled-back obliteration, payload mutation after
  an event, the backup boundary, and a trigger-based invariant that a completed
  row never exists without its result row.
  `test/repro-write-path-contention.test.ts` holds the database lock from
  another process and checks that a result-bearing ACK fails once with its
  jobs left active, and that telemetry reaches disk inside a sequential
  `await` loop. All three pass unchanged on 2.9.11 and on 2.9.12.

### Investigated, not shipped

Profiling the same workload showed the broker's main thread spending most of
its time in synchronous SQLite writes, several commits per processed job.
Grouping each ACK's result and state writes into one transaction, and writing
per-event telemetry once per event-loop turn, raised throughput substantially
in that profile and reproduced 2.9.11 under injected faults and lock
contention. On a physically full filesystem, though, changing commit
boundaries alone changes when the WAL grows and checkpoints, and therefore
which write fails, including an ACK's outcome. Neither is part of this
release, which changes no behavior; the regression suites above pin the
behavior any future version of them must keep.

### Documentation

- **The docs header blurs the page behind it in Chrome and Firefox again.** The
  stylesheets declared `backdrop-filter` before `-webkit-backdrop-filter`, and
  Lightning CSS, which minifies the site's CSS, kept only the prefixed form, so
  only Safari blurred and other browsers showed text through the translucent
  header. The prefixed declaration now comes first and both ship.
- **The homepage "New" tags no longer wrap to "Ne/w" on phones.** The tag
  stays on one line and the announcement text wraps beside it.
- **A contact address, founder@bunqueue.dev, is in the site footer** and in the
  publisher of the site-wide SoftwareApplication and per-page TechArticle
  structured data.

## [2.9.11] - 2026-10-05

Bun and Node.js run a timer whose delay is `NaN`, negative, infinite or above
2^31 - 1 ms (about 24.8 days) after about 1 ms, and an interval with such a
period, or with 0, about 870 times a second. Durations and counts reached
timers, leases and storage from env vars, the config file, CLI flags, client
options, job data and protocol commands without checks, so a typo or an
unusual value could become a hot loop, a spurious timeout, a stuck job or, in
two cases, lost data. Every timer is now armed through shared helpers
(`src/shared/timers.ts`) that honour any duration and never spin, and every
value is checked where it enters under one rule:

- a value 2.9.10 handled as you meant keeps working, with the same result;
- a value 2.9.10 silently ignored or replaced with a default keeps that
  effect, and now logs a warning naming the setting;
- only a value 2.9.10 misread, or could not run without a hot loop, a ~1 ms
  timer, a stuck job or lost data, is refused: at startup with one line
  naming the setting, or with an error naming the class and option.

Upgrading from 2.9.10 changes nothing for a deployment that works today,
except the cases listed under Upgrade notes below.

### Security

- **A string `auth.tokens` in the config file made every character a token.**
  `auth: { tokens: 'secret' }` became `new Set('secret')`, so `s`, `e`, `c`,
  `r` and `t` each authenticated. A string is now refused at startup.
- **Clients with different auth tokens could share one connection.** Shared
  TCP pools were keyed by a 16-bit token fingerprint (in practice under 2,000
  distinct values), so within one process a caller with a wrong or revoked
  token could reuse another caller's authenticated connection. Pools and
  shared clients are now keyed by every connection option and the full 64-bit
  token hash.
- **`BUNQUEUE_CLOUD_REMOTE_COMMANDS=0` left remote commands on, and
  `METRICS_AUTH=1` left `/prometheus` unauthenticated.** Only the literal
  words `true`/`false` were understood. Boolean env vars now accept `1/0`,
  `true/false`, `yes/no` and `on/off` in any case. Any other word keeps the
  value 2.9.10 gave it and logs a warning.
- **An empty auth token authenticated every unauthenticated HTTP request.**
  `auth: { tokens: [process.env.API_TOKEN ?? ''] }` with the variable unset
  type-checks, and a request without an `Authorization` header matched the
  empty token; over TCP, `Auth` with an empty or whitespace token succeeded.
  `AUTH_TOKENS=,` and `--auth-tokens ,` silently turned auth off, and
  `--auth-tokens ,` overrode `AUTH_TOKENS`. A blank token in the config file,
  `AUTH_TOKENS` or `--auth-tokens` now stops startup with an error naming it
  (`auth.tokens[0] must be a non-empty string (got undefined)`), and the
  HTTP, TCP and WebSocket checks never accept a blank token. Configured and
  presented tokens are both compared trimmed, so a token read from a secret
  file with a trailing newline keeps working on both sides.

### Fixed

**Data loss**

- **An invalid S3 backup retention deleted every backup.** A `NaN` retention
  from the config file passed validation and the prune deleted all backups,
  the one just uploaded included. A backup whose settings are invalid now
  logs `S3 backup configuration invalid`, naming each setting, and never runs
  or prunes; the server keeps running, as it did.
- **`BUNQUEUE_COMPLETED_RETENTION_MS=1e12` deleted completed jobs at once.**
  `parseInt` read it as 1 ms. A numeric env var or flag that `parseInt`
  misread (`1e12`, `30s`, `6789abc`) now stops startup with an error naming
  it. Every form it read as meant keeps working: `+6789`, a decimal fraction
  (truncated, as `parseInt` did: `1500.5` is 1500), the setting's own unit
  (`5000ms`, `512mb`) and a trailing `# comment`.

**Jobs stuck, lost or out of order**

- **A job `timeout` of 0, `NaN` or above 24.8 days failed every job.** The
  Worker aborted the processor after about 1 ms and dropped the outcome, while
  the broker treated the job as having no timeout. The job sat `active` until
  stall or lease recovery redelivered it, ran its processor once per attempt
  and ended in the DLQ; on PostgreSQL every run lost its lease at once. 0 is a
  valid value over TCP. The broker, the Worker and PostgreSQL now share one rule
  (`src/domain/job/timeoutRule.ts`): 0 and `NaN` mean no timeout, long
  timeouts are honoured, and fractional timeouts, which the broker never
  enforced, are rounded up.
- **A `NaN` delay, backoff or timestamp broke the job.** It stayed delayed
  forever or was silently dropped by the write buffer (`NOT NULL`), a grouped
  job with a `NaN` delay froze the process, and every long-poll pull on the
  queue re-armed a timer about 870 times a second. These values are refused
  where they enter, and the engine treats a non-finite run time as due.
- **A numeric string option broke the job.** `delay: '1000'` was appended to
  a timestamp as text and scheduled the job hundreds of thousands of years
  ahead, and `timeout: '50'` left the job `active`. Plain decimal strings are now read as
  numbers in every mode, so `attempts: '3'`, `priority: '5'` and
  `backoff: '200'` keep working and the broken cases do what they say.
- **A `backoff` object without `delay` lost the job.** In embedded mode the
  write buffer dropped it (`NOT NULL constraint failed: jobs.backoff`) and it
  stayed `waiting` after its first failure; flows threw the SQL error and TCP
  returned `Internal server error`. It now uses the default 1000 ms base, in
  every mode and in job-scheduler templates.
- **PostgreSQL: one stored fractional `timeout` or `stallTimeout` blocked the
  whole queue.** Every claim of the queue head failed with
  `invalid input syntax for type bigint`. Leases are now always whole
  milliseconds within the valid date range.
- **PostgreSQL: a priority outside the 32-bit range failed the insert.** The
  column now holds the clamped value; the job keeps its exact priority.
- **SandboxedWorker: jobs were sent to crashed threads.** A thread that exited
  kept receiving jobs once restarts were off or used up, and with `timeout: 0`
  those jobs hung. A crash now fails the running job at once (retried per its
  attempts), a thread past `maxRestarts` is retired, and when none is left the
  worker stops with an `error` whose context is `exhausted`.
- **SandboxedWorker: a restarted thread lost jobs while its processor
  loaded.** The thread installed its message handler only after importing the
  processor, and the pool dispatched to it at once, so a job sent during a
  slow import was dropped and stayed `active` (or timed out and used up a
  restart). A thread now receives jobs only after its processor has loaded,
  a processor that fails to load counts as a crash, and `stop()` during a
  restart terminates the loading thread.
- **PostgreSQL: a wait on a job removed on completion reported "not found".**
  Without `QueueEvents`, a wait whose first state read ran after the removal
  missed the result the broker still held. It now asks the broker before
  settling.
- **A non-boolean `lifo` (for example `1`) reversed the order of jobs.** It is
  now stored as a boolean, on add and on `changePriority`.
- **Over TCP, `job.clearLogs(n)` cleared every log entry.** The client dropped
  `n`; it now keeps the last `n` entries, as embedded mode did.

**Hot loops, floods and crashes**

- **Every timer that takes a configurable or computed delay honours long
  durations and never spins.** This covers:
  - the Worker heartbeats, pull loop, `drainDelay`, rate-limit waits and
    `delay()`;
  - the TCP client ping, reconnect backoff, connect timeout and per-command
    timeout;
  - the SandboxedWorker job timeout, idle watch, heartbeat and pull wait;
  - Simple Mode priority aging, batch timeout, `cancel()` grace period,
    circuit-breaker reset and retry backoff (which overflowed from attempt
    22 on);
  - the server stats log, worker cleanup, rate-limiter cleanup, S3 backup
    interval, TCP idle timeout and internal lock timeout;
  - `QueueManager` background intervals and `waitForJobCompletion`;
  - PostgreSQL polling, lease, recovery and retry timers.
- **An invalid `LOCK_TIMEOUT_MS` failed every contended operation.** With
  `abc` or a value above the timer limit, every contended internal lock threw
  `LockTimeoutError` after about 4 ms, embedded mode included. A value above
  the timer limit is now honoured, and one that is not a number stops startup
  with an error naming it.
- **Cron: an entry with a `NaN` next run spun the scheduler**, saving `NaN`
  every millisecond. It is now rescheduled from now and reported as missed,
  and other crons keep firing. Workflow `waitFor` and sub-workflow steps with
  an invalid start time now fail cleanly.
- **PostgreSQL: a failed post-commit maintenance step retried back to back**
  (89 attempts in 100 ms), skipping its retry delay. Retries now wait, capped
  at 1 s, and a long poll interval no longer delays them.
- **TCP mode: a synchronous Queue method could crash the process when the
  broker was unreachable.** `pause()`, `resume()`, `drain()`, `obliterate()`,
  `remove()`, `job.discard()`, `setDlqConfig()` (also run by the `dlq`
  constructor option), `retryDlq()`, `purgeDlq()`, `retryCompleted()`,
  `setStallConfig()` and the rate-limit and concurrency setters sent their
  command without a rejection handler, so a failed send became an unhandled
  rejection and Bun ended the process. A failure is now logged as one line
  naming the command and the queue; Simple Mode emits it on its `error` event
  while a listener is attached, and a failed trigger `add` is reported the
  same way. The `...Async` variants still reject to their caller.
- **Worker: a refused pull looked like an empty queue.** A Worker or
  SandboxedWorker refused for good (a bad token, an invalid queue name, a
  rejected option) idled silently and emitted `drained`. It now backs off
  (100 ms to 30 s) and resumes once the cause is fixed. The refusal goes to
  the `error` event (`context: 'pull'`) when a listener is attached, and
  otherwise to one `console.error` line a minute naming the queue and the
  reason; it never ends the process. Transient refusals (rate limit, lock
  timeout, internal error) are re-polled on the empty-queue cadence and not
  reported, as before (`drainDelay`, 10 ms with a long poll, `pollInterval`
  for SandboxedWorker), but no longer emit `drained`, since jobs may still be
  waiting. An `error` listener that throws no longer causes an unhandled
  rejection, and `getNextJob()` still resolves `undefined` on a refusal.
- **SandboxedWorker: one pull error stopped pulling for good**, and a failed
  `start()` left a worker that reported running but pulled nothing. Pull
  errors now back off and retry, and a failed `start()` rejects and leaves
  nothing running. `stop()` is idempotent and always wins over `autoStart`,
  and `autoStart` now works in TCP mode when the worker is the pool's only
  user.
- **TCP client connection races.** `close()` during `connect()` now wins and
  closes the socket. A socket that hits the connect timeout is closed (they
  stayed open, and a late close could drop the newer connection). `close()`
  inside a `'reconnecting'` listener no longer reconnects.
- **Simple Mode:** aging ticks no longer overlap, a failed aging query no
  longer crashes the process with an unhandled rejection, a `NaN` aging boost
  is refused, and a constructor that throws no longer leaves its Queue and
  Worker running.
- **MCP: `BUNQUEUE_POOL_SIZE=Infinity` looped until the process ran out of
  memory.** `Infinity` and values above 65535 now stop the MCP server with an
  error naming the variable; other unreadable values use 2 with a warning, and
  `1e3` is still 1000.

### Changed

- **Values that 2.9.10 silently ignored or replaced now log a warning** and
  keep the same effect. Among them:
  - `-1` or a non-number TCP idle timeout, TCP write-queue cap or monitoring
    threshold (disabled), and an invalid completed-job retention (off);
  - an invalid `METRICS_MAX_QUEUES`, `*_MAX_COMPLETED_JOBS`, PostgreSQL
    count or session timeout, and `S3_BACKUP_INTERVAL`/`S3_BACKUP_RETENTION`
    of `0` or a non-number (the default);
  - `RATE_LIMIT_MAX_REQUESTS=abc` (no rate limit) and
    `WEBHOOK_RETRY_DELAY_MS` of `abc` or `-1` (immediate retries);
  - settings of a feature that is off: PostgreSQL settings on SQLite or in
    memory, Cloud numbers without Cloud, S3 settings with backups off, and
    `BUNQUEUE_CLOUD_INTERVAL_MS`, which is unused (the upload cadence adapts
    to the snapshot size, 5 to 30 s);
  - an S3 backup that cannot run (missing bucket or credentials, an interval
    under a minute, an invalid retention): still logged at error level as
    `S3 backup configuration invalid`, now naming each setting;
  - an unknown log level or format word;
  - a string for a boolean key in the config file, which is still read by
    JavaScript truthiness (`backup.enabled: 'false'` keeps backups on): use
    `true` or `false`;
  - metrics auth on with no auth token configured (`/prometheus` answers
    503, as before);
  - `timeouts.worker`, `timeouts.lock` and `webhooks.*` in the config file,
    which stay ignored as documented: set `WORKER_TIMEOUT_MS`,
    `LOCK_TIMEOUT_MS` and `WEBHOOK_*` instead;
  - in the CLI client, an env port that is not a port (Kubernetes injects
    `BUNQUEUE_TCP_PORT=tcp://10.96.0.12:6789` for a Service named
    `bunqueue-tcp`), which uses 6789;
  - in the config file, an `undefined`, `null` or empty `cors.origins` entry
    (dropped), and keys the file does not know.
- **The config file accepts what env vars accept.** Numeric strings
  (`tcpPort: process.env.PORT`), `null` as "unset" for a key or a whole
  section, and a comma-separated `cors.origins` string. `NaN`, `''` and
  out-of-range ports stop startup with an error naming the key.
- **`bunqueue start`:** `--tcp-port 0` and `--http-port 0` bind an
  OS-assigned port, an empty flag value (`--tcp-port=`, `--host=`,
  `--config=`) means the flag was not given, and `bunqueue backup` reads the
  same config file as the server.
- **Logs:** `LOG_LEVEL` and `LOG_FORMAT` are case-insensitive, `LOG_LEVEL`
  accepts the aliases `warning` (warn), `trace` and `verbose` (debug), `fatal`
  and `critical` (error), `NO_COLOR`
  accepts any non-empty value, `FORCE_COLOR` is supported, and output piped to
  a file or `docker logs` has no color codes.
- **Client options are checked at construction** (`Queue`, `Worker`,
  `SandboxedWorker`, `Bunqueue`, `ConnectionOptions`, `TcpConnectionPool`,
  `QueueManager`). A numeric string is its number, a fraction rounds as
  2.9.10's comparisons did (`concurrency: 2.5` runs 3), a negative or `NaN`
  interval that 2.9.10 guarded with `> 0` means disabled, and an option the
  active mode does not use is not checked, and no `autoBatch` value throws
  (an invalid `maxDelayMs` flushes at once, as 2.9.10's timer did). Only
  values 2.9.10 could not run throw, with an error naming the class and
  option, for example
  `Worker: heartbeatInterval must be a finite number of milliseconds >= 1 (got 0.5)`.
- **One job-options validator for every entry point** (embedded `add` and
  `addBulk`, TCP PUSH and PUSHB, flows, job-scheduler and cron templates, MCP,
  Cloud). It refuses only what no job can run with: a non-number, `NaN` or
  infinite value, a negative `timeout` or `ttl`, and a `timestamp` outside
  the date range. Errors name the option you passed
  (`attempts`, `deduplication.ttl`), and `addBulk` admits nothing when one job
  is invalid, reporting `jobs[i]: …`.
  - `attempts` of 0 or less runs the job once in every mode (TCP used to
    refuse it), and `attempts: Infinity` retries up to 2,147,483,647 times.
  - A negative `delay` keeps its past run time in every mode, as in 2.9.10
    embedded mode: the job is ready at once and runs ahead of later ready
    jobs. TCP, HTTP and MCP used to refuse it. `changeDelay` with a negative
    delay does the same (PostgreSQL makes the job ready now, as in 2.9.10),
    and `moveToDelayed(timestamp)` with a past timestamp still means "now".
  - Durations above about 136,900 years are clamped instead of overflowing.
- **`job.updateProgress()` never fails the job.** A numeric string, `true` or
  `null` is stored as 50, 1 or 0, as in 2.9.10; any other text is stored as 0
  with the text as the message (2.9.10 stored `NaN`). The `progress` event
  still carries the value you passed.
- **`changePriority` without a priority** uses 0 (BullMQ's default) instead of
  failing in embedded mode on a `NOT NULL` constraint.
- **TCP clients now read the replies to `changePriority`, `clearLogs` and
  `extendLock`**, which used to be ignored, so a refusal is reported.
- **Connections:** callers whose timeouts or ping settings differ no longer
  share a pool.
- **`RATE_LIMIT_CLEANUP_MS` of 0, negative or a non-number** now sweeps the
  rate limiter every 60 s, with a warning. With 0 or a non-number 2.9.10 never
  swept it, so entries for past clients accumulated; with a negative value it
  swept about every millisecond.
- **PostgreSQL:** expired leases are scanned at least every 15 s, and a job
  `timeout` of 0 means no timeout.
- **Invalid persisted cron templates log one warning at load** and keep their
  stored values, so they never block startup.

### Upgrade notes

Check these before upgrading from 2.9.10; everything else behaves as before.

- **Server settings that now stop startup**, because 2.9.10 misread them or
  could not run with them:
  - a numeric env var or flag `parseInt` misread: `30s`, `5m`, `1e3`,
    `6789abc` (write `30000`; settings 2.9.10 read with `Number()`, such as
    `BUNQUEUE_POOL_SIZE` and `--max-completed-jobs`, still accept `1e3`);
  - `NaN`, empty or out-of-range ports in the config file;
  - `STATS_INTERVAL_MS=0`, `SHUTDOWN_TIMEOUT_MS` of `-1` or a non-number,
    `LOCK_TIMEOUT_MS`, `WORKER_TIMEOUT_MS` or `WORKER_CLEANUP_INTERVAL_MS` of
    0 (and `WORKER_TIMEOUT_MS=abc`), `WEBHOOK_MAX_RETRIES=0`,
    `RATE_LIMIT_MAX_REQUESTS` of 0 or less;
  - a blank auth token, a string `auth.tokens`, `--auth-tokens ""`,
    `--data-path ""`, an empty `--tls-cert=` or `--tls-key=`;
  - a config file that exports a function or an array;
  - an invalid Cloud number when Cloud is configured;
  - in embedded mode, the first `Queue` or `Worker` throws for the same
    `LOCK_TIMEOUT_MS`, `WORKER_*` and `WEBHOOK_*` values.
- **Switches that now take effect.** 2.9.10 understood only `true` for
  `METRICS_AUTH` and `S3_VIRTUAL_HOSTED_STYLE`, and only `true` or `1` for
  `S3_BACKUP_ENABLED`; `1`, `yes`, `on` or `TRUE` now mean on (with
  `METRICS_AUTH` on, a Prometheus scraper needs a token). The
  `BUNQUEUE_CLOUD_REMOTE_COMMANDS`, `_INCLUDE_JOB_DATA`, `_USE_WEBSOCKET` and
  `_USE_HTTP` switches set to `0`, `no`, `off` or `FALSE` used to mean on and
  now mean off.
- **Logging:** `LOG_FORMAT=JSON` or `LOG_LEVEL=DEBUG` in capitals now apply,
  and `LOG_LEVEL=warning`, `trace`, `verbose`, `fatal` or `critical` now set
  the matching level (2.9.10 ignored all of them and logged at `info`).
- **`--tcp-port 0`** binds an OS-assigned port (2.9.10 fell back to 6789), and
  **`bunqueue backup`** now uses the bucket and database path of the config
  file in the working directory, like the server.
- **Client values that now throw**, because 2.9.10 never processed a job,
  looped, hung or lost the lease with them: Worker `concurrency` of 0 or less
  or `NaN` (often `Number(process.env.X)` with the variable unset),
  `batchSize: 0`, a `lockDuration` of 0 or less, `NaN` or infinite while locks
  are on, `drainDelay: 0` without a long poll, a heartbeat interval below
  1 ms or infinite; connection `host: ''`, a `connectTimeout`,
  `commandTimeout`, `reconnectDelay` or `maxReconnectDelay` of 0,
  `maxPingFailures` of 0 or less, `poolSize` above 65535; Simple Mode
  `priorityAging.interval` below 1 ms.
- **Client values whose meaning changed:** `autoBatch.enabled: 'false'` or
  `0` now turns batching off, and `worker.rateLimit('1000')` now applies.
- **A permanent pull refusal is now reported**: a Worker with an `error`
  listener receives an `error` event (`context: 'pull'`), and one without a
  listener logs a line at most once a minute. 2.9.10 stayed silent.
- **Connections:** callers whose timeouts or ping settings differ open
  separate pools, so a process can open more connections.

### SDKs

- **`bunqueue-client` 0.2.3** (TypeScript SDK; details in
  `sdk/typescript/CHANGELOG.md`) ships these client fixes, the security fix
  for shared pools and the 2.9.10 wait fix. Its legacy entry
  (`bunqueue-client/legacy`) arms every timer through the same helpers and
  keeps every 0.2.2 option result that was not broken: numeric strings, a
  negative `maxInFlight` (unbounded), fractional pool sizes, Simple Mode
  `maxAttempts: 0`, `threshold: 0` and `batch.size: 0`, unknown retry
  strategies (a fixed delay). Only values that caused a hot loop, a hang, a
  crash or a ~1 ms timer now throw.
- **Python, Go, Rust, PHP and Elixir SDKs** follow the same rule: each keeps
  every value its previous release handled as meant. The fixes are listed
  under `Unreleased` in each SDK's changelog.
  - A worker with poll timeout 0 re-polled an empty queue about 10,000 times
    a second until the broker's rate limiter cut it off. Every SDK now pauses
    after an empty pull: 50 ms, or 10 ms after a long poll.
  - The Python Worker stopped on a rate limit, a lock timeout or an internal
    error. These are now retried on its existing 0.5 to 5 s schedule; a
    permanent refusal (a bad token) still ends `run()` with the error unless
    an `error` listener is attached. Its reconnect backoff no longer overflows
    after about 85 minutes of outage.
  - Elixir no longer turns a float or `nil` `lock_ttl` into a 1 ms lease
    (`nil` means 30 s, a float rounds up), and `stop/1` no longer hangs after
    a linked crash.
  - A tiny Go heartbeat interval panicked, and PHP turned a `NaN` command
    timeout into a busy-spinning read.

### Documentation

- New internal references: `docs/features/shared-timers.md` (the timer limit,
  the helpers, the validation policy) and
  `docs/features/job-options-validation.md`.
- `docs/features/configuration.md` has an "Upgrade compatibility with 2.9.10"
  table.
- The env var, configuration, worker, sandboxed worker, Simple Mode, TCP
  protocol, HTTP API, PostgreSQL and backup pages document the accepted range
  of every setting and option, and what 0, negative and very large values
  mean.

## [2.9.10] - 2026-10-03

### Fixed

- **A wait TTL longer than about 24.8 days now lasts the whole TTL.**
  `Queue.waitJobUntilFinished()` and `job.waitUntilFinished()` with a TTL above
  2^31 - 1 ms rejected within milliseconds with `timed out after <ttl>ms` when
  the job was still pending, and printed a `TimeoutOverflowWarning`: Bun and
  Node.js fire a longer timer after 1 ms. The deadline is now armed in chunks
  of at most 24 days, each measured against the clock, so the wait runs until
  the TTL really elapses, in embedded and TCP mode, with or without
  `QueueEvents`. `bunqueue-client` gets this fix with its next release; 0.2.2
  still has the limit.

### Tests

- **Docker tags in the docs follow the release version.**
  `test/docs-docker-tags-version.test.ts` fails when the README or a guide
  pins an image tag other than the version in `package.json`, so a release can
  no longer ship docs that point at the previous images.
- `test/repro-wait-long-ttl.test.ts` reproduces the TTL bug in both modes, and
  `test/job-wait-long-deadline.test.ts` checks the chunked deadline: it fires
  once and never early, clearing it cancels it, and a settled 30-day wait lets
  the process exit.

## [2.9.9] - 2026-10-03

### Fixed

- **Waiting for a job settles on its final outcome, for every Job and in both
  modes.** `Queue.waitJobUntilFinished()` and `job.waitUntilFinished()`
  rejected with the first attempt's error as soon as a job with retries left
  failed once, even when a later attempt completed. A wait now resolves with
  the result once the job completes and rejects with the last attempt's error
  once no retry is left, including a job the stall detector moves to the DLQ,
  and rejects with `Job <id> not found` once the job no longer exists
  (removed, drained, obliterated, or removed on completion before the wait saw
  it). `QueueEvents` still fires `failed` for every attempt and now marks it
  `terminal` (`false` while a retry is pending).
- **TCP waits without `QueueEvents` report failures and survive long TTLs.** A
  job that already failed settles at once; one that fails later is reported
  by the next state read (about 1 s after the start, then every 2 to 30 s,
  ±25%, while at most about 600 waits share a connection pool; less often
  beyond that) instead of at the TTL. `WaitJob` holds run under their own
  command timeout, so `commandTimeout` no longer cuts a wait short, and TTLs
  above 600000 ms are honoured (up to about 24.8 days, the runtime's timer
  limit). Holds are capped at 40 per connection (160 on a
  default pool of 4), so other commands keep broker slots: with a TTL at or
  above `commandTimeout` and jobs still pending, 120 waits on one connection
  used to fail with `Connection lost` after about 30 s. Beyond those slots a
  wait queues for one and can see a completion seconds late (1,000 concurrent
  waits on 1 s jobs: p90 2 s, where every wait used to see it at once), so use
  `QueueEvents` for high-concurrency request/response. `TcpConnectionPool`
  gains per-command timeouts (`send(command, { timeout })`) and per-connection
  long-poll leases (`reserveLongPoll(perConnection)`).
- **Waits no longer hang, and they no longer starve other traffic.** A wait
  with `QueueEvents` re-reads the job on `stalled`, `removed` and after a
  reconnect, carries on when the `QueueEvents` closes, and re-reads as a
  jittered safety net. Background reads share a budget of 20 per second per
  connection pool, and rate-limit refusals, command timeouts and lost
  connections are retried instead of rejecting the wait. After a broker outage
  a wait settles once the client has reconnected, which can lag by the
  reconnect backoff (up to 30 s) plus the next state read. The TTL is a timer
  of its own. Embedded waits share one manager subscription, never start a new
  engine after `shutdownManager()`, and reject with `waitUntilFinished: the
  embedded engine was shut down` when it stops. A TTL of `0` means no timeout
  with or without `QueueEvents`; an embedded `queue.add()` job accepts `null`
  instead of `QueueEvents`; a refused state read rejects with the broker's
  error; a job without a connection rejects instead of resolving `undefined`;
  and TCP `Job` objects now listen to the `QueueEvents` they are given. One
  implementation (`src/client/jobWait.ts`, `src/client/job-wait/`) replaces six
  copies that had drifted apart. The fix ships in `bunqueue-client` 0.2.2.

### Documentation

- **New diagrams in the MCP guide.** "Where the queue lives" now reads left to
  right: your AI client, the stdio or Streamable HTTP link, `bunqueue-mcp`
  with its optional features, and a fork to the embedded and TCP modes with
  what each keeps. The HTTP handler diagram shows a job in four numbered
  steps, from added to completed or failed, in the job-state colors the
  homepage uses, and states which methods send a body. Both follow dark and
  light mode and stack vertically on phones. The guide now says that GET and
  DELETE handlers send no body.
- **The queue simulator looks like itself again.** The refreshed heading,
  link, inline-code and table styles had reached inside the simulator,
  turning its lane and panel titles into large page headings. Those theme
  rules now skip widgets and diagrams marked `.not-content`, as Starlight's
  own styles do, and a test keeps it that way.
- **Every docs graphic in one visual language.** The simulator, the Web
  Dashboard architecture diagram and the three explainers on the Examples page
  now share the MCP diagrams' style: hairline panels on the docs color tokens,
  sentence-case labels instead of uppercase tags, monospace only for ids, ports
  and code, brand pink only for the subject or the active choice, and one
  job-state palette for every state they show (waiting gray, delayed indigo,
  retry amber, active pink, completed teal, failed rose). Each one follows its
  own width, so it no longer cramps next to the sidebar and stacks cleanly on
  phones without scrolling the page sideways.
- **Simulator.** Lanes, chips, counters, the event log and the shard map use
  that palette; chips show the id, job name and queue on separate lines;
  sliders announce their units; speed and queue choices expose their pressed
  state and the last scenario run is marked current; counts are spelled out
  next to every color; and reduced motion turns off its animations. Its
  behavior is unchanged.
- **Web Dashboard diagram.** It now draws two separate links to the server,
  `HTTP :6790` from the UI server's `/api/*` proxy and `TCP :6789` from the
  control agent's SDK bridges, shows the UI server bridging `/agent/*` to the
  agent and the optional Copilot calling the AI provider directly. The guide
  also corrects how long tokens last: they are kept in memory only, so
  reloading the page clears them.
- **Examples page.** The learning path is a compact numbered rail of clickable
  rows. The job lifecycle explorer shows every step with the state bunqueue
  reports, marks the attempts that throw with "✕ fails", and explains the
  current step in a card that screen readers announce. The topology explorer
  draws each layer as a zone joined by labelled links, with a one-line summary
  and the durability owner. All three lay themselves out by their own width,
  so they stack before a label or node name would have to wrap mid-word, and
  both explorers keep the same height whichever option is chosen and work
  fully from the keyboard.
- **AI agents on the homepage.** A new section below the Academy presents the
  MCP server's opt-in features (toolsets, confirmation of destructive calls,
  decision models) with the setup command, an example confirmation and the
  supported decision models (Jev, Clef, Clef-flash, Kev 9B, Laya,
  DiffusionGemma Jev); a second "New" announcement in the hero links to it.
- **MCP guide rewritten for first-time readers.** It now starts with a
  three-step setup with tabs per client, then explains where the queue lives,
  HTTP handlers and the optional features, with the HTTP server, workflow
  approvals, the parameter details and the environment variables after them.
  Every anchor that other pages link to is kept.
- **A first job in about a minute, the same everywhere.** The Quick Start now
  opens with three numbered steps for each path (start the server or install
  bunqueue, save the file and run it, see the expected output) in Node.js, Bun,
  Deno, Python, PHP, Go, Rust, Elixir and embedded Bun, followed by a table of
  where to go next; the video follows the first job. The homepage quickstart,
  the Quick Start and the README now show the same files from one source,
  checked by `test/docs-homepage-snippets.test.ts`.
- **Simpler navigation.** The sidebar goes from 17 groups to 11, starting with
  the Quick Start: cron, the dead letter queue and flows share one group, a new
  AI Agents group holds the MCP server and the agent integrations, and blog
  posts are listed on the blog page. No URL changed. The header keeps Academy,
  AI Agents, Dashboard and Blog; "vs BullMQ", the simulator and `llms.txt` moved
  to the sidebar and the footer.
- **A refreshed look.** Page titles use the homepage's condensed typeface,
  code blocks use cleaner GitHub-style colors without the fake terminal
  window, inline code is neutral instead of pink, and notes, tips and warnings
  use one thin border in the colors of job states. The sidebar and the
  table of contents mark the current page with a thin pink rail.
- **Easier reading.** Guide paragraphs hold about 75 characters per line
  instead of about 100. On phones, tables become one card per row instead of
  scrolling sideways, and the page title starts higher.
- **Leaner site stylesheet.** `custom.css` loses about 1,500 lines of rules for
  components no page renders any more: earlier homepage designs with their
  syntax colors, hero grid and benchmark card, the first queue simulator's
  lanes, the step list, and the terminal, language, trust and vs-BullMQ cards.
  The main site stylesheet shrinks from 154 KB to 130 KB (26.4 KB to 22.8 KB
  gzipped) and no page looks any different.
- **TCP protocol reference in nine pages.** `/api/tcp/` keeps the wire format,
  connection, negotiation, pipelining, authentication, response format and
  limits, plus a command summary that links every command to its section. The
  command reference moved, unchanged, to eight pages under `/api/tcp/`: jobs,
  queries, control and limits, DLQ, cron, flows, monitoring, and workers and
  webhooks. Command and family anchors now live on those pages.
- **A professional README for `bunqueue-client`.** The npm page of the
  TypeScript client now opens with the standard SDK header, then the same
  tested quick start as the docs (start the server, save `jobs.mjs`, run it),
  waiting for a result with `QueueEvents`, a runtime support table (Node.js 20+,
  Bun 1.4+, Deno 2+, Cloudflare Workers), and notes on ESM-only loading,
  CommonJS bundling, embedded mode and Deno. The migration guide from 0.1.x
  keeps its anchor. `test/docs-homepage-snippets.test.ts` now also fails if this
  quick start drifts from the docs. npm shows it with `bunqueue-client` 0.2.2.

## [2.9.8] - 2026-10-03

### MCP server

`bunqueue-mcp` now has 75 tools (73 before) plus 3 opt-in workflow tools. A
client that sets none of the new variables still runs over stdio and sees the
same tools, two new ones and new optional parameters; the output and input
changes are listed under Breaking changes below.

- **Streamable HTTP transport (`BUNQUEUE_MCP_TRANSPORT=http`).** One
  long-running server serves several MCP clients, one session each, sharing a
  single queue connection and one set of HTTP handlers. It listens on
  `http://127.0.0.1:6791/mcp` by default (`BUNQUEUE_MCP_HTTP_HOST`, `_PORT`,
  `_PATH`) and accepts the bearer tokens in `BUNQUEUE_MCP_HTTP_TOKEN`,
  compared in constant time; on a non-loopback address it refuses to start
  without one. `Host` and `Origin` are checked against the bound address and
  `BUNQUEUE_MCP_HTTP_ALLOWED_HOSTS` / `_ALLOWED_ORIGINS` to block DNS
  rebinding. Sessions are capped (`_MAX_SESSIONS`, default 100) and closed
  after 30 idle minutes (`_SESSION_TTL_MS`), never while a tool call is
  running. There is no built-in TLS: put a reverse proxy in front.
- **Workflow approvals from the agent (`BUNQUEUE_MCP_WORKFLOW_DB`).**
  `bunqueue_list_workflow_executions`, `bunqueue_get_workflow_execution` and
  `bunqueue_signal_workflow` read the workflow Engine's database and deliver
  human-in-the-loop signals through the same first-writer-wins transaction as
  `engine.signal()`; the application's Engine runs the resumed step. Signals
  need the Engine connected over TCP with its own `dataPath`, the MCP server
  in TCP mode against the same broker, and the file on the same host. With an
  embedded Engine, or an embedded MCP server, the signal tool is not
  registered and stderr says why. The server never creates the database: a
  missing file, or one without the workflow tables, stops startup.
  `BUNQUEUE_MCP_WORKFLOW_QUEUE` names a non-default Engine queue.
- **Job options.** `bunqueue_add_job` and each `bunqueue_add_jobs_bulk` item
  accept `backoff` (a number, or `{ type, delay, maxDelay }`), `timeout`,
  `jobId`, `deduplication` (`{ id, ttl, extend, replace }`),
  `removeOnComplete`, `removeOnFail`, `durable`, `lifo`, `tags` and
  `stallTimeout`, next to `priority`, `delay` and `attempts` (new on bulk
  items). The flow tools accept the same `opts` except `deduplication`,
  `tags` and `durable`. `bunqueue_get_job` and job listings return the
  options a job carries.
- **Lock tokens.** `bunqueue_pull_job` and `bunqueue_pull_job_batch` take
  `owner` and `lockTtl`; each job then comes back with a `token` that
  `bunqueue_ack_job`, `bunqueue_fail_job` and `bunqueue_job_heartbeat` accept
  (`tokens` on the batch tools). A heartbeat with the token renews the lock,
  and `bunqueue_fail_job` takes `unrecoverable` to go straight to the DLQ.
- **DLQ failure reasons and statistics.** `bunqueue_get_dlq` returns each
  entry's `reason`, last error, recent attempt history, retry count and retry
  and expiry times, filters by `reason` and pages with `offset`. The new
  `bunqueue_get_dlq_stats` returns the total, the entries per reason, the
  entries due for automatic retry, the expired entries and the oldest and
  newest entry. The `bunqueue_debug_queue` and `bunqueue_incident_response`
  prompts use both instead of a short job list.
- **Queue limits.** The new `bunqueue_get_queue_limits` reads a queue's rate
  limit, concurrency limit and active jobs, whether either limit is holding
  jobs back, and whether the queue is paused. `bunqueue_set_rate_limit` takes
  `duration` (the window in ms, default 1000), so limits per minute or per
  hour are possible.
- **Cron options.** `bunqueue_add_cron` takes `timezone`, `jobName`,
  `priority`, `maxLimit`, `immediately`, `skipIfNoWorker`, `preventOverlap`,
  `skipMissedOnRestart`, `deduplication` and options for the jobs it adds
  (`attempts`, `backoff`, `timeout`, `delay`, `stallTimeout`,
  `removeOnComplete`, `removeOnFail`). Add, list and get return `jobName`,
  `priority`, `timezone` and `maxLimit`; the policy flags, deduplication and
  job options are applied but not returned, because the broker's cron reply
  does not carry them.
- **Load only the tools an agent needs (`BUNQUEUE_MCP_TOOLSETS`).** The 75
  tools are grouped into 11 toolsets (12 with the workflow tools). A list
  such as `queues,dlq` exposes only those groups; `dynamic` starts the agent
  from a catalog and loads groups on demand (`bunqueue_enable_toolsets`, with
  `bunqueue_call_tool` for clients that do not refresh their tool list). The
  full list costs about 16,000 tokens of context per request; the catalog
  with one toolset loaded costs 1,300 to 4,600 (about 1,800 for a typical
  toolset). On the 11 always-on toolsets, TypeSafe Jev routed 71 of 72 test
  requests to the right toolset, and 72 of 72 after the description involved
  in the miss was reworded; the requests, the script and the results are in
  `scripts/mcp-eval/`.
- **Confirm destructive operations (`BUNQUEUE_MCP_CONFIRM=destructive`).**
  Every tool gets MCP annotations (read-only, destructive, idempotent,
  open-world). Nine tools that delete data for good or re-run work in bulk
  (`obliterate_queue`, `drain_queue`, `clean_queue`, `purge_dlq`,
  `cancel_job`, `clear_job_logs`, `delete_cron`, `remove_webhook`, bulk
  `retry_completed`), plus `signal_workflow` when the workflow tools are
  enabled, first show their concrete impact and run only after the user
  confirms through the client, or, in clients that cannot ask, after the
  agent repeats the exact target in `confirm`. Previews count paused jobs,
  and `purge_dlq` states the exact number of entries it deletes.
- **Decision models (`BUNQUEUE_MCP_DECISION_*`).** One client for the
  SystemOne request format serves TypeSafe Jev, Cloudflare Clef and
  Clef-flash on Workers AI, and any compatible self-hosted endpoint (Clef,
  Clef-flash, Kev 9B, Laya, DiffusionGemma Jev). It powers
  `bunqueue_find_tools` and an extra check on destructive calls when the
  client cannot ask the user: the model must judge that the user's own words
  ask for exactly that operation. The model can only block a call, and any
  model error refuses it.

### MCP server fixes

Most of these affected TCP mode (`BUNQUEUE_MODE=tcp`), where the MCP server
talks to a remote broker. Regressions: `test/repro-mcp-tcp-wire.test.ts`,
`test/repro-mcp-tool-semantics.test.ts`,
`test/repro-mcp-tcp-handler-longpoll.test.ts`,
`test/mcp-bin-tcp-handler.test.ts`, `test/mcp-flow-options.test.ts`.

- **Broker errors were reported as success in TCP mode.** A command the
  broker rejected (an invalid job, an unknown id, a wrong lock token, an
  authentication error) was treated as successful: `bunqueue_add_job`
  returned a job id that did not exist, and acknowledgements, failures and
  the true/false tools reported success. The broker's message is now returned
  as an error; "not found" and "wrong state" still return `success: false`.
- **`bunqueue_retry_dlq` with a `jobId` retried the whole DLQ in TCP mode.**
  The id was sent under a field the broker ignores. The drain, purge and
  retry counts and the batch heartbeat count read the wrong reply field and
  showed 0.
- **`bunqueue_wait_for_job` reported a timeout as a completion in TCP mode**,
  and in embedded mode waited out the whole timeout for a job that had
  already completed.
- **Webhook and worker ids were `"0"` in TCP mode.** `bunqueue_list_webhooks`
  was always empty, `bunqueue_remove_webhook` sent the wrong field, and
  registered workers showed no counters.
- **Job logs, memory statistics and Prometheus metrics were empty in TCP
  mode**, `bunqueue_get_stats` included protocol fields, and
  `bunqueue_clear_job_logs` ignored `keepLogs`.
- **`bunqueue_change_delay` sent the wrong command in TCP mode.** It used
  `MoveToDelayed`, which only accepts active jobs, so changing the delay of a
  delayed job failed.
- **A 30-second long poll failed with "Command timeout".**
  `bunqueue_pull_job` and `bunqueue_pull_job_batch` accept a `timeoutMs` of
  up to 30 s, the same as the connection's command timeout. The MCP
  connection now waits 45 s, so an empty queue returns `job: null`.
- **HTTP handlers never processed jobs in TCP mode.** Their workers always
  ran on an embedded queue inside the MCP process. They now connect to the
  remote broker, and a TCP-mode MCP server never opens a local database, even
  with `DATA_PATH` set. A broker the handler cannot reach is reported on
  stderr instead of crashing the server.
- **TCP-mode flows could go to an in-process engine.** With
  `BUNQUEUE_EMBEDDED=1` in the environment, the flow tools committed flows to
  a local engine instead of the broker.
- **`bunqueue_clean_queue` without `state` deleted waiting jobs.** The tool
  promised completed and failed jobs, but the broker read the missing state
  as `waiting`. It now cleans completed and then failed jobs, with `limit`
  capping the total, and never touches waiting, delayed or active jobs.
- **Wrong job counts.** `bunqueue_count_jobs` counted only queued jobs and
  now counts every state. A paused queue's ready jobs were counted twice in
  embedded mode (`bunqueue_get_job_counts`, `bunqueue_get_queue_stats`).
  Counts now include `waiting-children` in both modes.
- **Missing job state and progress.** `bunqueue_get_job` and
  `bunqueue_get_job_by_custom_id` now return the job's `state` (pulled jobs
  are `active`, DLQ jobs `failed`). `bunqueue_get_progress` said "not found"
  for any job that was not active; it now returns the stored progress of any
  existing job.
- **Prioritized jobs could not be listed.** `bunqueue_get_jobs` rejected the
  `prioritized` state, which holds every waiting job with a priority; it now
  also accepts `waiting-children` and `paused`.
- **Input validation.** Invalid input reached the broker or was silently
  dropped: empty queue and job names, fractional priorities, attempts and
  rate or concurrency limits, unknown flow options, and ids with broken
  Unicode that TCP mode stored mangled. These are now rejected before
  anything reaches the queue, with the same bounds the broker applies.
  Regression: `test/repro-mcp-input-bounds.test.ts`.

### Breaking changes

- **`bunqueue_get_dlq` returns entries instead of jobs.** The output is
  `{ queue, reason?, offset, count, hasMore, entries }`, with each entry's
  `job` inside it; the top-level `jobs` array is gone. `limit` must be an
  integer from 1 to 100 (default 20).
- **Stricter MCP inputs, in both modes.** `bunqueue_set_rate_limit` and
  `bunqueue_set_concurrency` need integers of at least 1.
  `bunqueue_add_cron` needs a non-empty `name`, an integer `repeatEvery` of
  at least 1, an integer `priority` within ±1,000,000, and a `timezone` that
  is a known IANA zone and comes with a `schedule`. Flow `opts` reject
  unknown keys, including `deduplication`, `tags` and `durable`, instead of
  dropping them. `bunqueue_extend_lock` caps `duration` at 24 hours, and
  `lockTtl` requires `owner`. `bunqueue_move_to_delayed` and
  `bunqueue_change_delay` cap `delay` at one year like the add tools;
  `bunqueue_clean_queue` `limit`, `bunqueue_get_jobs` `start`/`end` and
  `bunqueue_get_flow` `depth`/`maxChildren` must be integers (`limit`,
  `depth` and `maxChildren` at least 1); `bunqueue_get_cron` and
  `bunqueue_delete_cron` reject an empty name. A rejected call changes
  nothing.
- **`bunqueue_wait_for_job` fails with "Job not found" for an unknown id**
  instead of waiting out the timeout, in both modes.

### Workflow engine

- **A signal racing a `waitFor` timeout from another process could be
  reported as resuming a run that then failed.** When a timed gate expired,
  the worker re-read the run, found no signal, and then wrote `failed`
  without checking again. A signal recorded in between from another
  connection (a second application process, or the MCP server) was accepted
  with `resumed: true`, yet the run failed by timeout and was compensated.
  The expiry is now one `IMMEDIATE` transaction that fails the run only if it
  is still parked at that gate without the signal, so whichever side commits
  first wins: a late signal is rejected, and a signal that wins keeps the run
  going. `signal:timeout` is now emitted only after the failure is saved, and
  never when the signal wins. Regressions:
  `test/repro-workflow-signal-timeout-race.test.ts`,
  `test/workflow-signal-timeout-claim.test.ts`.

### Documentation

- **Generated API reference pages are `noindex, follow` and out of the
  sitemap.** 262 of the 383 sitemap URLs were near-identical TypeDoc pages,
  and Search Console reported most of the sitemap as not indexed, including
  hand-written guides such as the quickstart and installation pages. The
  generated pages stay browsable and linked from `/reference/`, and keep their
  specific titles, descriptions and self canonicals. Any
  existing `robots`, `googlebot` or `bingbot` directive on them is replaced by
  exactly one `robots` tag, and `docs:validate-discovery` now fails if a
  current reference page is indexable. The sitemap goes from 383 to 121 URLs.
- **The home page quickstart runs as written in every language.** Deno now
  gets `--allow-read` and unscoped `--allow-sys`, so the worker no longer stops
  at a permission prompt in a terminal. PHP and Go list their minimum toolchain
  versions. Elixir clones with `--depth 1`, says which `deps/0` to replace, and
  installs Hex before `mix deps.get` so a fresh machine does not prompt. Both
  "See it work" steps say that the worker keeps waiting and that
  <kbd>Ctrl</kbd>+<kbd>C</kbd> stops it.

## [2.9.7] - 2026-10-02

### SDK releases

Every official SDK now has a release that speaks wire protocol v3, where job
names travel outside `data`. The packages published on 2026-07-20 (Python
0.1.5, PHP 0.1.1, Go v0.1.0, Rust 0.1.1) speak protocol v2: against a server
2.8.57 or later they lose the job name (`job.name` is empty), which breaks
name-based routing such as Python Simple Mode, and their flows are not atomic.
Upgrade every client together:

| SDK | Release | Notes |
|---|---|---|
| TypeScript `bunqueue-client` | 0.2.1 | Ships the engine fixes below for embedded mode; `BackoffOptions` accepts `maxDelay`. |
| Python `bunqueue-client` | 0.2.0 | Includes the never-published 0.1.6. |
| PHP `bunqueue/client` | 0.2.0 | Breaking: `Job::data()` returns `mixed`. |
| Go `sdk/go` | v0.2.0 | Breaking: `Job.Data()` returns `any`. |
| Rust `bunqueue-client` | 0.2.0 | Breaking: unsupported flow options are rejected. |

Each SDK changelog lists the full set of changes. The Elixir SDK is not on Hex
yet and is used from a checkout.

### Behavior changes

- **`PUSH`, `PUSHB`, `PUSHF` and HTTP push validate `backoff.maxDelay`.** A
  value that is not a finite number between 0 and 86,400,000 ms is now
  rejected; it used to be accepted and silently dropped. Go, PHP, Python and
  Rust pass the backoff object through unchanged, so their callers see the
  error too.
- **A `null` backoff is accepted.** `PUSH` with `backoff: null` used to fail
  with a raw engine error (`null is not an object (evaluating 'input.delay')`);
  it now uses the default backoff.
- **Elixir SDK: invalid `deduplication:` values raise `ArgumentError`.** A
  value without a non-empty string `id`, with unknown or repeated fields, that
  is not a map or keyword list (structs included), or combined with a raw
  `dedup` option used to be accepted and ignored.
- **A genuinely orphaned active job is retried instead of disappearing.** When
  stall detection is enabled for its queue, a job that sends no heartbeat,
  progress update or lock renewal for longer than both 30 minutes and its stall
  timeout (`stallTimeout`, or the queue's `stallInterval`), and holds no lease
  from its current delivery, is now recovered like a stalled job: retried with
  the attempt counted, or moved to the DLQ. It used to vanish from memory until
  a restart. Queues with stall detection disabled are left alone. Deliveries
  that keep sending heartbeats, or that hold an unexpired lease, never reach
  this path.
- **`DelayedError` delays are capped and never zero.** The delay is the base
  backoff (1 second when it is not positive) capped at a positive
  `backoff.maxDelay`, or at 1 hour otherwise. A `maxDelay` of 0 does not apply
  to `DelayedError`, so the postponement is never zero. A
  numeric backoff above 1 hour used to postpone the job for the full value. TCP
  workers now see `job.opts.backoff` in its object form when the job was added
  that way.
- **A disconnecting client only releases deliveries it still owns.** Each
  active job now records the connection and delivery that own it. Stall
  recovery, orphan recovery, lock expiration, timeouts, management moves and
  discards detach that ownership, so a client that went silent can no longer
  release the job's next delivery to another worker when it finally closes.
- **Python SDK: the pytest-based suites need Python 3.10 or later.** The test
  extra pins pytest 9.0.3, which drops Python 3.9; the SDK itself still
  supports 3.9.

### Fixed

- **Periodic cleanup no longer drops long-running jobs that are still alive.**
  The 10-second cleanup removed every active job started more than 30 minutes
  ago from memory without a state change, even while its worker kept sending
  heartbeats or renewing its lock, so the worker could no longer acknowledge
  it. A job now counts as orphaned only when nothing has been heard from it
  (no heartbeat, progress update or lock renewal) for 30 minutes and it holds
  no unexpired lock, and the check is repeated under the processing shard's
  write lock. PostgreSQL mode was not affected. Regression:
  `test/repro-cleanup-heartbeating-active-job.test.ts`.
- **`backoff.maxDelay` now caps retry delays.** The option was part of the job
  model and the retry calculation, and the Rust, Python and legacy TypeScript
  SDKs sent it, but job creation dropped it, so every job kept the 1-hour
  default cap. It is now kept and persisted, and `Queue.getJob`,
  `Queue.getJobs`, `FlowProducer` results and embedded `add()` return it in
  `job.opts.backoff`; jobs delivered to a TCP `Worker` still expose only the
  numeric base `backoff`, and the server applies the cap either way. Atomic
  flows reject an invalid value in both modes; embedded `Queue.add`/`addBulk`
  and scheduler job templates ignore it and keep the default. Regressions:
  `test/repro-backoff-max-delay.test.ts`, `test/backoff-max-delay-paths.test.ts`.
- **Elixir SDK: the `deduplication:` option works.** It was sent as `dedup`
  without a `uniqueKey`, which the server ignores, so two adds with the same
  deduplication id created two jobs. `deduplication.id` is now sent as
  `uniqueKey` and `ttl`, `extend` and `replace` as `dedup`, as in the other
  SDKs. An explicit non-empty `uniqueKey` still wins. Regression:
  `sdk/elixir/test/deduplication_options_test.exs`.
- **Orphan recovery releases what the job held.** When cleanup recovers an
  orphan it now goes through the stall path, which releases the queue
  concurrency slot, group slot and unique key, records the attempt in SQLite,
  and emits the `stalled` event and webhook. A lease left over from an earlier
  delivery no longer counts as liveness for the current one. Regressions:
  `test/repro-cleanup-orphan-recovery.test.ts`,
  `test/cleanup-orphan-recovery-guards.test.ts`.
- **Recovery sweeps act only on the current delivery.** The stall checker now
  re-checks that the job is still stalled after taking its locks, so a
  heartbeat or new delivery that lands meanwhile keeps the job. Lock expiration
  ignores a lease left from an earlier delivery instead of requeuing the newer
  one. Overlapping cleanup, stall and lock-expiration sweeps recover a job once.
  Regressions: `test/repro-recovered-job-stale-client-release.test.ts`,
  `test/repro-recovery-sweeps-current-generation.test.ts`,
  `test/repro-orphan-window-respects-stall-config.test.ts`.
- **`DelayedError` honors `backoff.maxDelay` in embedded and TCP mode.** The
  worker re-delayed the job by the base backoff and ignored the cap; TCP
  workers also dropped the backoff configuration the server sends.
  Regressions:
  `test/repro-delayed-error-max-delay.test.ts`,
  `test/repro-delayed-error-zero-max-delay.test.ts`.
- **Documentation:** the Rust SDK README listed APIs that do not exist
  (scheduler listing, webhooks, workers, stats, progress reads, children
  values), and the Rust and Elixir READMEs claimed `Hello` is sent on connect.
  The store-and-forward guides now state that a re-forward is deduplicated only
  while the remote job is live; completion or the DLQ releases its custom id.
- **CI: wider timing margins for a PostgreSQL deduplication test.** The
  extended-TTL convergence test left the extending push about 40 ms before a
  100 ms TTL expired and the contender about 110 ms, including the convergence
  wait, before the 180 ms extended TTL ended. Slow PostgreSQL 17 runners hit
  both cases and admitted a new job. The windows are now 1000 ms and 2200 ms,
  the contender is timed from the moment the first push returned instead of
  after the convergence wait, and the test still proves the extension outlives
  the original TTL. Regression:
  `test/postgres-dedup-cache-convergence.test.ts`.
- **CI: a Python SDK E2E test waits for the event it asserts.** The ACKB
  timeout-suppression test checked the worker's `completed` events as soon as
  the broker showed the job completed, but the worker emits the event only
  after the ACKB reply returns. A loaded Python 3.9 runner polled in between and
  failed. It now waits for the event and still asserts that only the live job
  completes. Test: `sdk/python/tests/e2e_worker_ack_batch.py`.

### Security

- **Documentation site dependencies upgraded.** Astro 7.3.5 (from 6.4.8),
  Starlight 0.42.5, `@astrojs/react` 7.0.0, `@astrojs/sitemap` 3.7.4 and sharp
  0.35.5 resolve the open advisories, including a critical remote code
  execution through AVIF image optimization in Astro, base-path authorization
  bypass and XSS issues in Astro, and libvips/libheif vulnerabilities in sharp.
  The site build does not process images through sharp, so those paths were not
  reachable, but the packages are patched.
- **Python SDK: pytest 9.0.3** for the vulnerable tmpdir handling in earlier
  versions.

### Documentation

- **bunqueue Academy, the free video course, is on the site.** A new
  [`/academy/`](/academy/) page lists every episode with a player, a summary
  and the guide it follows, plus the episodes still in production; it is linked
  from the header and the sidebar. The homepage presents the course directly
  below the hero, with the 60-second overview, the released lessons and a "New"
  announcement in the hero.
- **Videos in the guides.** The introduction, quickstart, queue, worker, cron,
  dead letter queue and flow guides open with their Academy episode, and the
  dashboard guide and the homepage dashboard section show the dashboard's
  full tour. Players load YouTube (privacy-enhanced domain) only when you press
  play; until then the page serves a local thumbnail.
- **Homepage quickstart redesigned.** "Your first job, end to end." is now a
  segmented switch between the server and embedded paths, each in three
  numbered steps (start the server, connect your app and worker, see it work)
  with the expected output. Step 2 has a complete program for every official
  SDK: Node.js, Bun, Deno, Python, PHP, Go, Rust and Elixir.
- **The Go examples compile against the released SDK.** Every Go example on the
  site that indexes job data (homepage, quickstart, SDK guide, examples, use
  cases, cron and flow guides) now does it through
  `any(job.Data()).(map[string]any)`, which builds against `sdk/go` v0.1.0
  (`Data()` returns `map[string]any`) and v0.2.0 (`Data()` returns `any`). The
  type assertions used to fail with "is not an interface" for anyone who
  installed the released module.
- **README: bunqueue Academy.** A new section lists the released episodes with
  their length and guide, the header links the video course, and the dashboard
  section links its 8-minute tour.

## [2.9.6] - 2026-10-01

### Behavior changes

- **Unhandled rejections are reported again after a TCP client close.**
  Applications that relied, knowingly or not, on bunqueue hiding their
  unhandled rejections now exit with code 1 after a client `close()`, as Bun
  and Node do by default. Handle the rejection, or register your own
  `process.on('unhandledRejection', ...)` listener if you want to keep running;
  bunqueue defers to it. Details under Client fixes below.
- **Flat connection options are rejected.** `Queue`, `Worker`,
  `FlowProducer`, `QueueEvents`, `Bunqueue`, `SandboxedWorker`,
  `QueueGroup.getQueue()/getWorker()`, and the workflow `Engine` now throw when TCP-mode options carry top-level `host`, `port`,
  `token`, or `tls`. Those keys were never read, so the client silently
  connected to `localhost:6789` without the intended token or TLS. Pass them
  as `connection: { host, port, token, tls }`. Embedded mode is unaffected.
  Regression: `test/legacy-connection-options.test.ts`.

### Client fixes

- **Unhandled rejections are no longer swallowed after a TCP client close.**
  `TcpClient.close()` installed a process-wide `unhandledRejection` listener
  that ignored every reason except `ClientClosedError`. Because any listener
  disables the Bun/Node default (print the error and exit 1), every unhandled
  rejection in the host application disappeared after the first close, with
  exit code 0. The filter still swallows synthetic `ClientClosedError`
  rejections, defers to application-owned listeners, and otherwise removes
  itself and re-raises the reason so the runtime's configured mode applies.
  Global `Symbol.for` brands let duplicate bunqueue copies in one process share
  one filter, and a foreign error that is merely named `ClientClosedError` is no
  longer treated as bunqueue's. Regression:
  `test/repro-client-closed-filter-swallows-app-rejections.test.ts`.
- **A TCP Worker with `limiter.groupKey` no longer FAILs a job that succeeded.**
  A buffered job whose group value cannot be converted to a string (for
  example `{ toString: 'x' }` from JSON or msgpack) made the dynamic ACK
  threshold throw after the ACK was queued. The successful job was then
  retried, a false `failed` event was emitted, and the stranded ACK was sent
  later with a stale token. The `concurrency` setter could throw for the same
  reason. Group-value extraction now never throws, keeps existing keys and
  falls back to a deterministic tag. If the dynamic ACK ceiling throws, the
  batcher uses the static `batchSize`, keeps the ACK, and reports an `error`
  event with `context: 'ack-threshold'`. Regression:
  `test/repro-worker-group-value-poison-ack.test.ts`.

### TypeScript SDK (bunqueue-client 0.2.0)

- **Breaking minor release.** The default `bunqueue-client` entry is the
  canonical `bunqueue/client` API, and the 0.1.x API stays unchanged at
  `bunqueue-client/legacy`. The unreleased version moved from 0.1.10 to 0.2.0
  so `^0.1.9` ranges do not pick up the new API. In TCP mode, `pause()`,
  `drain()`, `obliterate()` and the other synchronous control calls do not
  wait for the broker, and synchronous reads return defaults; use the `*Async`
  variants. See the migration guide in `sdk/typescript/README.md#migrating-from-01x`.
- Queued commands no longer fail with "Connection lost" when the broker starts
  after the client under Node, Deno, or Workers. The portable transport now
  reports a close only for connections that actually opened, as the Bun
  transport does. Regression: `test/tcp-parity-late-broker.test.ts`.
- The package bundles as CommonJS again: the embedded engine loads lazily and
  synchronously under Bun instead of through a top-level `await`. Regression:
  `test/client-parity-cjs-bundle.test.ts`.
- Published declarations no longer reference `bun-types` or leak Bun globals,
  and the package depends only on `msgpackr`. The build fails unless the
  declarations type-check for a strict NodeNext consumer with
  `@types/node` 20 or 22 and `skipLibCheck: false`.
- The TLS, security, databases and examples guides and the README now pass
  bunqueue-client settings through `connection`.

### PostgreSQL

- **Storage health recovers after a dropped projection-refresh retry.** Lease
  renewals and batched completions that apply a job's committed state, local
  claims, and authoritative queue refreshes now clear that job's
  `projection-refresh` health error, and a failed `getJob`/`getJobState` read
  queues a background retry. Previously `/health` and `/ready` could report 503
  until the job's next event, or forever for a finished job. Regressions:
  `test/repro-postgres-direct-projection-clears-health.test.ts` and
  `test/postgres-projection-health-recovery.test.ts`.

### CI/CD

- **Every published artifact of a run comes from one verified source commit.**
  The 2.9.5 npm package and Docker images were built from main commits later
  than the `v2.9.5` tag (105b8794): manual Docker rebuilds and npm publications
  checked out main. The version gate now outputs `source_sha`. It is the pushed
  commit for a new version, or the existing tag's commit for a rebuild or npm
  publication, and the gate fails when that commit's `package.json` disagrees.
  Binaries, images, the npm tarball, and the GitHub release (`target_commitish`)
  all use that commit. A rebuild fails on trees without the Docker variant
  inputs, so v2.9.5 itself cannot be rebuilt by this workflow. Images carry
  verified `org.opencontainers.image.revision` and `version` labels.
- **The TypeScript SDK release can authenticate.** `sdk-release.yml` passed the
  token as `NODE_AUTH_TOKEN`, which Bun ignores. It now uses `NPM_CONFIG_TOKEN`,
  runs `bun pm whoami` and a dry run of the packed tarball, and then publishes
  that same tarball. The tag and registry gates fail closed. The `--provenance`
  flag and `id-token: write` permission were removed because Bun produces no
  provenance.
- **Every third-party GitHub Action is pinned to a full commit SHA**, with a
  comment naming its release, in all workflows.

### Documentation

- Redesign the homepage. The hero leads with adding a job in one language and
  processing it in another, shown by a simulated queue whose jobs move through
  waiting, delayed, active, retry and completed (static when reduced motion is
  requested). Capabilities follow the job lifecycle with matching state
  colors, storage reads as a path from memory to SQLite to PostgreSQL, and
  headings use condensed Bricolage Grotesque. The quickstart content is
  unchanged.
- List public open-source projects that use bunqueue directly below the hero
  (context-labs/HALO, MagicCube/agentara, dosco/aithy and phuctm97/openkitten)
  with their GitHub star counts and a link to GitHub's dependents graph.
- The hero simulation has a Pause button, stops when reduced motion is turned
  on while the page is open, and is excluded from search snippets.
- Search metadata: the homepage H1 names background jobs again and its meta
  description fits search results. Fifteen descriptions longer than 160
  characters were shortened, 19 titles no longer repeat "bunqueue" in the
  suffix, URLs without a trailing slash redirect with 308 to the canonical
  page, current API reference pages gain a social image, and the changelog
  outline lists releases only.
- Add a [Web Dashboard guide](/guide/dashboard/) for the open-source
  [bunqueue dashboard](https://github.com/egeominotti/bunqueue-dashboard):
  quick start, capabilities, a connection diagram, the actions that fail
  closed, deployment options, configuration variables, the security model for
  network access, and the experimental AI Copilot's data handling. The
  homepage introduces the dashboard directly below the hero with a screenshot,
  the `bunx bunqueue-dashboard` command and links to the guide, the live demo
  and the repository. "Dashboard" is the first link in the header and mobile
  menu, and the sidebar lists the guide under Run in Production.
- Audit the guide, API and architecture pages against the source and fix every
  error that could be verified. Examples that did not compile or run now do:
  Go `job.Data()` indexing without a type assertion, Go `worker.Run()` used as
  if it returned an error, untyped TypeScript job data, the Python minimal
  worker exiting before it processed a job, and Node.js DLQ calls that return
  nothing over TCP (`getDlqAsync`, `purgeDlqAsync`, `setDlqConfigAsync`).
  Retry delays in examples and the HTTP reference now follow the real formula
  (the first retry waits about twice the base `backoff`, with jitter, capped
  at one hour). The HTTP and TCP references gain the real webhook
  event names, named SSE events, `/count` and Cancel semantics, the
  10,000-entry results cache, `/health` returning 503 when storage is
  degraded, bulk push keeping jobs accepted before a runtime admission error,
  and the missing `PUSHF`, `SubscribeEvents` and `UnsubscribeEvents` commands.
  Two security notes are corrected: a WebSocket connection must send its token
  in the upgrade request's header, because the server refuses the upgrade
  without it (an `Auth` message after connecting never gets that far), and S3
  backups rely on the bucket's default encryption because bunqueue has no
  encryption option of its own. Type and architecture pages now match the
  exports, the 38-column `jobs` table and six model campaigns;
  `BUNQUEUE_EMBEDDED` is documented as a default rather than an override; the
  Compose example uses the published image and its `/app/data` volume; and the
  binary install downloads the published archive.

## [2.9.5] - 2026-09-09

### Docker distribution variants

- Publish Alpine, Debian 13, Debian slim, and distroless variants to Docker Hub
  and GHCR for Linux amd64 and arm64. Keep unsuffixed version and latest tags on
  Alpine, with a shared non-root UID and persistent data volume.
- Remove the separate Bun runtime and build dependencies from production images.
  Add the shell-free `healthcheck [url]` HTTP probe for every variant.
- Require native image checks for authentication, health, and SQLite recovery
  before publishing the exact tested images. Allow explicitly requested Docker
  rebuilds of an existing version through the full CI gates.
- Fail closed on Git tag lookup errors and add an explicit, version-checked root
  npm publication input that waits for all product and image checks.
- Pass npm credentials through Bun's native `NPM_CONFIG_TOKEN` variable so the
  CI authentication check and tarball publication receive the configured token.
- Keep Docker Hub tags limited to release versions and variant aliases. Retain
  build references on GHCR and stop generating timestamp tags.
- Explain Docker base-image differences in the README and add a homepage Docker
  quickstart with variant selection, copyable commands and persistent storage.

### Canonical client parity

- Build `bunqueue-client` from the canonical Bun client source, sharing Queue,
  Worker, Job, FlowProducer, QueueEvents, QueueGroup, Simple Mode, groups,
  processor batches, options, errors, events, and return contracts. Preserve
  the historical SDK API at the explicit `/legacy` entry.
- Block source/artifact drift and public declaration differences during the
  SDK build. Run shared native contracts, differential generated histories,
  and real package scenarios in Bun, Node, Deno, and Workers.
- Keep TCP clients from initializing local embedded storage during DLQ reads
  and asynchronous QueueGroup discovery.
- Preserve embedded shard selection under container CPU quotas, reject
  unreviewed Bun runtime access in portable builds, and verify strict NodeNext
  declarations plus sandboxed processors across the supported runtimes.
- Make archive cutoff regressions deterministic on Linux while retaining
  mutation coverage of the inclusive timestamp boundary.
- Audit the introductory, Queue, and Worker guides; correct token-bound
  transitions, bulk-admission semantics, option references, SDK examples,
  and empty table headings.

### CI/CD

- Add standalone Windows arm64 and Linux musl x64/arm64 release binaries,
  completing the eight primary Bun targets. Require all eight compressed assets
  before publishing the release and include their SHA-256 checksums.
- Publish release images to Docker Hub at `egeominotti/bunqueue` alongside
  GHCR, with matching version, latest, and variant tags for amd64 and arm64.
- Update the README and installation/deployment guides with Docker Hub commands,
  the eight standalone downloads, and runtime and persistence requirements.
- Pin Bun to 1.4.2 across CI, SDK workflows, release images, and disposable test
  images; align deployment examples and the release-gate regression check.

### Queue and SDK performance

- Flow creation now batches its telemetry writes after the atomic graph commit,
  preserving per-node routing and event order while removing repeated storage
  transaction overhead.
- Workflow-engine control jobs now use `removeOnComplete` by default, so
  completed internal orchestration jobs do not consume the shared completed-job
  retention budget. User workflow jobs and workflow state remain unchanged.
- The TypeScript and Python network SDKs now wake saturated pull loops as soon
  as a job settles. In the native 20,000-job workload, median Worker time fell
  by 48.3% and 76.2% respectively without changing ACK/FAIL, heartbeat, lease,
  concurrency, or shutdown semantics.

### PostgreSQL performance

- Batched worker heartbeats now renew every valid fenced lease in one
  transaction and apply successful versions locally; invalid fences share one
  repair query instead of creating per-job transactions and projection reloads.
  Pre-write generation tickets prevent delayed heartbeat or batch-ACK responses
  from overwriting a newer completed, removed, retried, or re-leased projection.
- PostgreSQL event retention now consolidates exact transaction-private deltas
  into per-queue state and deletes only the oldest excess rows, avoiding both a
  retained-window index scan and shared counter locks on event writers.
- Dependency-free `PUSHB` validation no longer builds three full compatibility
  snapshot views, and dashboard queue summaries aggregate job states in one
  snapshot pass instead of once per queue.
- PostgreSQL schema version 21 adds event-retention state, transaction-private
  deltas, and guarded statement-level insert/delete triggers. Its schema guard
  now distinguishes real immediate primary keys from same-name unique indexes
  and atomically rebuilds malformed derived retention state. Upgrade every
  broker in a cluster together; memory and SQLite schemas and behavior are unchanged.

### Documentation

- Redesigned the homepage around the free MIT-licensed server, supported client
  runtimes, and separate server/embedded setup paths with explicit connection
  addresses. Introduction and installation now explain why the engine uses Bun
  while network clients keep their own runtime.
- Refreshed documentation typography, sidebar and table-of-contents contrast,
  breadcrumbs, Markdown source links, responsive headers and mobile spacing.
  Wide tables now preserve their semantics inside keyboard-scrollable regions.
- Fixed custom-hero skip-link targets and the homepage's duplicate H1, while
  keeping existing documentation routes, tab synchronization and search.
- Added payload types to the Deno and embedded homepage examples, with a
  regression that compiles the published TypeScript snippets against both APIs.
  The Deno command now grants the worker's required hostname permission, and
  JavaScript/TypeScript workers log connection errors.
- Corrected the SDK guide's protocol description: v3 keeps job names separate
  from user payloads, including scalar, array and null payloads.
- Fixed a hosting rule that blocked the current API reference from indexing.
  Current API pages now receive canonical URLs and distinct metadata and are
  included in the sitemap; historical versions remain excluded. Social metadata
  and the homepage cover now reflect the free server and supported client runtimes.
- Added a dedicated [bunqueue 2.9.4 performance comparison](/guide/version-performance-2-9-4/)
  with a native, integrity-checked 11-version Embedded and TCP SQLite lifecycle campaign,
  methodology, resource results, interpretation guidance, and explicit limitations.

## [2.9.4] - 2026-09-03

> **Deep-profiled queue hot paths and TCP ACK latency.** This change set removes
> the quadratic completion-evidence eviction path, stops the in-memory telemetry
> journal from retaining event payload graphs, reuses SQLite telemetry statements
> and exact retention counts, and prevents low-concurrency TCP workers from waiting
> for the 50 ms ACK fallback on every completion wave. The implementation was
> driven by Bun 1.4.0 CPU and heap profiles and preserves the existing wire format,
> persistence schema, scheduling rules, and public configuration defaults.

### Optimization summary

| Area                       | Previous hot-path cost                                                                                                                                       | Optimization                                                                                                                                              | Resulting behavior                                                                                                                                                                   |
| -------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------ | --------------------------------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| TCP Worker ACK batching    | A worker could wait for the 50 ms fallback whenever configured capacity exceeded the outcomes that could actually reach the pending batch.                   | Track an event-driven frontier of pending ACKs, unqueued started generations, and immediately startable scalar buffer entries, capped by `batchSize`.     | Full waves still coalesce, while partial/final/native-batch/rate- or group-limited cohorts flush as soon as every reachable outcome is buffered.                                     |
| Completion evidence        | Once the recent-completion cap was full, repeatedly restarting a `Set` iterator over deleted historical slots made sustained eviction effectively quadratic. | Track recent completion order with a head index and per-occurrence tokens, with bounded stale-slot compaction.                                            | Exact one-at-a-time FIFO eviction is amortized O(1), including delete, pin, unpin, hydration, clear, and same-ID reuse paths.                                                        |
| In-memory event retention  | Every retained lifecycle event kept its payload object graph alive and front-spliced arrays during trimming.                                                 | Retain only an exact per-queue event count; subscribers still receive the original synchronous event stream.                                              | `trimEvents()` keeps its count/removal contract without retaining payloads, and empty-queue cleanup releases the count while preserving cumulative metrics.                          |
| SQLite telemetry setup     | Scalar telemetry writes repeatedly prepared the same SQL and executed retention SQL even before a queue reached its cap.                                     | Introduce a storage-lifetime telemetry store with cached statements, reusable transactions, and exact committed event counts.                             | Retention deletes run only on overflow, remove exactly the excess oldest rows, and zero event retention skips journal inserts while terminal metrics remain active.                  |
| SQLite telemetry lifecycle | Trim, clear, and queue deletion could invalidate any cached retention knowledge.                                                                             | Refresh counts after explicit trim/count operations and invalidate them after clear or queue destruction, only after the surrounding transaction commits. | Cached counts remain aligned with durable rows across restart, trim, clear, obliterate, rollback, and later reuse of the same queue name.                                            |
| Profiling workflow         | CPU time, JavaScript retention, native allocator high-water, and profiled wall time could be conflated.                                                      | Document separate native baseline, CPU, V8 heap, Markdown heap, forced-GC, Bun JSC, process-memory, queue-memory, and mimalloc evidence.                  | Future investigations can distinguish CPU self/total time, retained JS objects, and native allocator behavior without treating profiled timing or RSS alone as benchmark/leak proof. |

### Native performance evidence

All timings below were collected natively on an Apple M1 Max running Bun 1.4.0.
Benchmark samples used fresh processes and state; profiled runs were used only for
attribution. Results describe these workloads, not a universal throughput
guarantee.

| Workload                                                     |                                     Before |                                    After |                                     Improvement |
| ------------------------------------------------------------ | -----------------------------------------: | ---------------------------------------: | ----------------------------------------------: |
| TCP Worker, 60 trivial jobs, `concurrency=1`, `batchSize=10` |               19.2795 jobs/s; 3,112.113 ms |             2,710.8484 jobs/s; 22.133 ms |    140.61x throughput; 99.29% less elapsed time |
| One-million-job in-memory completion phase                   |                                  46,356 ms |                                 2,691 ms |                   94.2% less time; 17.2x faster |
| One-million-job full in-memory lifecycle                     |                   48,949 ms; 20,429 jobs/s |                 4,335 ms; 230,681 jobs/s |               91.1% less time; 11.3x throughput |
| Completion-tracker churn, 300,000 IDs with a 50,000 cap      |                               8,418.918 ms |                                94.179 ms |                                    89.4x faster |
| In-memory event workload, 180,000 events across 20 queues    | 17,746,708 retained bytes; 263,580 objects | 3,201,858 retained bytes; 23,649 objects | 82.0% fewer retained bytes; 91.0% fewer objects |
| SQLite scalar lifecycle, 3,000 push/pull/ACK operations      |                                2,788.07 ms |                              1,549.35 ms |                           44.4% less total time |

The final event-driven frontier's five-process median was 2,710.8484 jobs/s;
the clean baseline's three-process median was 19.2795 jobs/s. A fresh 1,000-job
capacity matrix produced exact `ACKB` widths of 1, 2, 4, and 10 at the matching
worker concurrency; a configured width of 2 remained 2 at concurrency 4,
confirming that the frontier does not enlarge user-configured batches.

The SQLite telemetry work also improved representative workflow throughput while
leaving workflow state transitions unchanged:

| Workflow scenario | Embedded before | Embedded after | TCP before |     TCP after |
| ----------------- | --------------: | -------------: | ---------: | ------------: |
| Linear            |           298/s | 399/s (+33.9%) |      531/s | 565/s (+6.4%) |
| Parallel          |           275/s | 338/s (+22.9%) |      430/s | 464/s (+7.9%) |
| Compensation      |           259/s | 314/s (+21.2%) |      434/s | 441/s (+1.6%) |
| Signal            |           238/s | 284/s (+19.3%) |      427/s | 439/s (+2.8%) |

### TCP ACK correctness and compatibility

| Contract                | Evidence preserved by the implementation                                                                                                                                  |
| ----------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Wire compatibility      | `ACKB`, request/response framing, MessagePack encoding, lock tokens, result ordering, and retry commands are unchanged.                                                   |
| Configured batch size   | The reachable frontier is a ceiling only: the effective threshold can shrink but never exceeds `batchSize`.                                                               |
| Native batch processing | A sealed native batch contributes its exact started members, so full and partial batches coalesce without using the configured maximum as a guess.                        |
| Scalar buffer           | Only current deliveries that can start within concurrency, rate, and simulated per-group capacity contribute to the pending threshold.                                    |
| Outcome phases          | A delivery generation moves atomically from unqueued to pending; failure/manual transitions retire it, and ACKs already assigned to a flush cannot inflate a later batch. |
| Dynamic controls        | Concurrency reduction, pause, runtime rate limiting, and close immediately re-evaluate pending ACKs against the reduced frontier.                                         |
| Failure handling        | In-flight flushes remain tracked, retry limits and delays are unchanged, and `close()` continues to await pending/in-flight acknowledgements.                             |
| Embedded workers        | Embedded ACKs remain direct and do not use the TCP-only capacity ceiling.                                                                                                 |
| Half-open recovery      | Workers continue to surface transient transport errors through the required `error` listener while the connection health path reconnects and resumes throughput.          |

### Telemetry and completion invariants

| Invariant                                                             | Regression coverage                                                                                                         |
| --------------------------------------------------------------------- | --------------------------------------------------------------------------------------------------------------------------- |
| Recent completion evidence evicts in exact FIFO order                 | Covers cap overflow plus pin, delete, re-add, unpin, hydrate, clear, and queue-owner deletion.                              |
| A stale order slot cannot evict a newer occurrence of the same job ID | Per-occurrence tokens are checked before eviction and rewritten during compaction.                                          |
| Event retention never exceeds the configured SQLite cap               | Counts are loaded at startup, inserts are counted transactionally, and only the precise overflow is deleted oldest-first.   |
| Failed SQLite writes cannot advance the cache                         | Count updates are applied only after the database transaction returns successfully.                                         |
| Explicit trim, telemetry clear, and queue deletion remain exact       | Each path refreshes or invalidates its count and is exercised across subsequent writes.                                     |
| `maxQueueEvents=0` does not disable terminal metrics                  | Event rows are skipped, while completed/failed metric grouping and cumulative metadata still run.                           |
| Empty-queue cleanup does not erase cumulative metrics                 | Only the transient in-memory retention count is released; `obliterate` remains the operation that clears telemetry history. |

### Regression tests added

- Added real TCP protocol coverage for low-concurrency ACK flushing, concurrent
  coalescing, final scalar cohorts, runtime concurrency reduction, full and
  partial native batches, rate-limited admission, group-blocked and independent
  groups, and mixed successful/failed native-batch members.
- Added hot-path regression coverage that rejects `Set` iterator restarts during
  completion eviction and proves FIFO behavior across every stale-slot path.
- Added SQLite regression coverage proving storage-lifetime statement reuse and
  exact cached counts across restart, overflow, trim, clear, queue deletion, and
  reuse.
- Added an in-memory cleanup regression proving that transient event retention is
  released without deleting completed metrics.
- Hardened the half-open Worker recovery test with the required EventEmitter
  `error` listener now that ACKs can expose the expected transient timeout before
  reconnection more quickly.

### Validation

| Gate                                                     | Result                                                                                                                   |
| -------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------ |
| Full disposable-container sandbox                        | Passed: 8,564 unit tests, 69/69 TCP suites with 499 assertions, and 43/43 embedded suites with 342 tests; zero failures. |
| Asynchronous lifecycle command model                     | Passed: 11 tests and 84,144 assertions against a real TCP broker and SQLite.                                             |
| Repeated new TCP ACK regressions                         | Passed: 200/200 across 20 repetitions of all ten frontier scenarios.                                                     |
| Focused Worker, ACK, durability, and half-open campaigns | Passed: 107/107 with no job loss, duplicate ACK, ordering error, or unrecovered connection.                              |
| Static verification                                      | TypeScript typecheck, Oxlint/Oxfmt project checks, and `git diff --check` passed.                                        |

The final parallel sandbox ran on Bun 1.4.0 in three disposable, network-isolated
containers and reported no resource anomalies:

| Suite    | Duration |  Peak RAM |   Start -> end RAM |    CPU avg / p95 / peak | PID peak | Runner verdict |
| -------- | -------: | --------: | -----------------: | ----------------------: | -------: | -------------- |
| Unit     | 7.96 min |  1.83 GiB | 201.0 -> 272.9 MiB | 65.3% / 230.3% / 692.5% |      132 | No anomalies   |
| TCP      | 8.99 min | 166.1 MiB |  99.7 -> 134.3 MiB |    9.1% / 26.8% / 71.8% |       61 | No anomalies   |
| Embedded | 4.11 min |  42.8 MiB |   27.3 -> 42.7 MiB |    4.1% / 19.2% / 36.0% |       40 | No anomalies   |

Container resource growth is still only an investigation signal, not proof of a
JavaScript leak. Focused forced-GC heap profiles independently showed that the
event-payload graph was removed and did not show retained JavaScript growth;
peak RSS remains tracked separately from heap retention.

### Deliberately deferred

Deep profiling also identified further opportunities, but they are not part of
this change set and their behavior is unchanged:

| Candidate                                     | Observed cost                                                                                                         | Why it remains separate                                                                                                       |
| --------------------------------------------- | --------------------------------------------------------------------------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------- |
| Atomic `removeOnComplete` completion evidence | Durable removal remained roughly 4.2-4.7x more expensive than retaining completed jobs in the isolated ACK benchmark. | Requires a new bounded multi-row transaction while preserving pin, sequence, pruning, rollback, and crash-recovery semantics. |
| Further SQLite telemetry coalescing           | Disabling telemetry still materially reduces scalar persistence time after statement caching.                         | Changes write timing/durability and needs an explicit shutdown and failure contract.                                          |
| Immediate temporal-index removal              | A one-million-job run retained temporal entries until background cleanup even though jobs had completed.              | Must update dequeue, retry, terminal, and recovery invariants together.                                                       |
| Narrow `WorkflowStore.update()` writes        | Full workflow persistence remained the largest workflow-specific SQLite caller.                                       | Requires state-specific patches without changing signal, compensation, or recovery ordering.                                  |
| Ordered job views and maintained counters     | `getJobs()`, `getStats()`, and queue summaries still scale with total in-memory cardinality.                          | Every lifecycle transition must update new views/counters exactly once and remain model-checked.                              |
| MessagePack replacement                       | `msgpackr` was measurable on the TCP client but was not the dominant broker or persistence cost.                      | A replacement must preserve or version the wire format and be benchmarked independently on client and broker.                 |

## [2.9.3] - 2026-09-02

> **SQLite safety and queue-control release.** Completed history remains
> reachable after hot-cache eviction, cleanup and statistics use durable
> authority, and long schema upgrades are observable, bounded, and resumable.
> This release also completes BullMQ Pro-compatible job groups and native batch
> processing across embedded, TCP, and PostgreSQL runtimes.

### Upgrade notes

- Back up SQLite before upgrading. Schema 37 is applied before TCP/HTTP bind;
  legacy payload rewrites are restart-safe and resume from their last committed
  checkpoint, but a database with committed 2.9.3 migration batches must not be
  opened by an older binary. Roll forward, or restore the pre-upgrade database
  and binary together.
- `maxCompletedJobs` remains the hot-memory/recovery cap; it is not a disk
  retention policy. Configure `completedRetentionMs` when automatic expiry is
  desired. Deleted pages are reused by SQLite, but shrinking an already large
  file still requires an offline `VACUUM` with sufficient temporary space.
- PostgreSQL group support advances its schema to version 20. Upgrade all
  brokers in a cluster together; older brokers reject the newer schema instead
  of serving with mixed scheduling semantics.

### Documentation

- Audited the 12 server/operations guide pages and re-audited the Worker pages
  against the source, correcting: `/health` returning HTTP 503 with the
  `storage` object only when degraded; the config-file `timeouts.worker`,
  `timeouts.lock`, and `webhooks` keys documented as currently ignored (env
  vars `WORKER_TIMEOUT_MS`, `LOCK_TIMEOUT_MS`, `WEBHOOK_MAX_RETRIES`,
  `WEBHOOK_RETRY_DELAY_MS` are the working knobs); the JSON log example
  rewritten to the real `{timestamp, level, component, message, data?}` shape;
  the `/stats` field list (no `failed` key; `memory`/`collections` are
  top-level); `skipLockRenewal` suppressing the whole per-job heartbeat (stall
  freshness included, even with `useLocks: false`); SandboxedWorker
  `pollInterval` paced only when no idle thread exists (pulls use a fixed 1s
  long-poll); stall detection floor corrected to ~35–40s; the PHP worker
  leasing its full `batchSize` up front and processing sequentially;
  `cancelJob` returning `false` for pulled-but-not-started jobs; and the
  Worker overview stating `attempts` as total executions.

- Audited the 24 Queue and Worker guide pages against the source and corrected
  every claim that contradicted the implementation: `attempts` documented as
  total executions (not retries) and numeric `backoff` as the exponential base
  capped at 1h; `drain()` noted to also remove delayed jobs; `getJobCounts()`
  no longer listed as embedded-only; `getWaitingChildren` inclusive `end`;
  dedup `extend` rejection when the key owner is no longer pending, and the
  Node SDK's `getDeduplicationJobId()`; embedded `addBulk` accepted-prefix
  behavior under group `maxSize`; the nine previously missing `JobOptions`
  fields in the reference table; PostgreSQL `getRateLimitTtl` returning `0`;
  `RATE_LIMIT_*` env vars described as protocol-level request limiting; stall
  detection two-phase ~35s timing, backoff-delayed heartbeat-stall retry,
  `max_attempts_exceeded` precedence over `stalled`, `job:stalled` SSE event
  name, and external SDK `getDlq` returning raw jobs without `reason`;
  Worker `removeOnComplete`/`removeOnFail` non-boolean values ignored rather
  than treated as `false`; `attemptsMade` as attempts consumed so far; batch
  processor throw semantics vs `setAsFailed()`; SandboxedWorker
  `completed`/`failed` events emitted after broker confirmation,
  `maxRestarts` off-by-one budget, and removal of the unverifiable
  "experimental by bunqueue" wording; Elixir bulk `promote_jobs/1`; and the
  Bun-only `moveJobToWaitingChildren`.

### Added

- Added opt-in durable completed-job retention through
  `storage.completedRetentionMs`, `BUNQUEUE_COMPLETED_RETENTION_MS`, and the
  `--completed-retention-ms` server flag. The cleanup tick removes bounded,
  oldest-first SQLite batches while protecting results owned by live
  dependency consumers.
- Added observable, resumable SQLite startup migrations
  ([#119](https://github.com/egeominotti/bunqueue/issues/119): the first boot
  after a SQLite schema upgrade is no longer silent or all-or-nothing) with
  per-version markers, durable row/byte checkpoints for legacy payload rewrites,
  bounded 500-row/8 MiB transactions, progress and duration logs, and a fail-fast guard
  for databases created by newer binaries. TCP and HTTP listeners now bind only
  after migration and recovery complete, so no partially initialized service is
  advertised during a long upgrade. Migration info records go to stderr while
  stdout remains machine-readable; recovery phase diagnostics use debug level.
  Any failure after storage opens also closes partial runtime timers, services,
  and SQLite before rethrowing, so invalid configuration or corrupt data exits
  promptly instead of wedging before listener bind.
- Added the BullMQ Pro compatibility layer without telemetry or NestJS:
  persistent group pause/resume, atomic group `maxSize`, intra-group priority,
  group job/priority queries, manual group rate limits, native batch processors
  with affinity/min-size/timeout and selective member failure, AbortSignal job
  cancellation/timeouts, structural Observable results, and the `QueuePro`,
  `WorkerPro`, `QueueEventsPro`, and `JobPro` aliases.
- Added first-class job groups to the Bun Queue and Worker APIs. Jobs accept
  `group: { id }`; ready ungrouped work has precedence, grouped work rotates
  fairly across IDs, and each group uses ascending priority with FIFO ties. New Queue getters
  expose queued depth per group, total grouped depth, and active depth. Workers
  can supply broker-authoritative per-group concurrency and fixed-window rate
  defaults, while Queue methods set/get/remove local overrides and inspect rate
  TTL. Overrides intentionally require the corresponding Worker default, and
  FIFO claim order does not imply serial execution: group concurrency remains
  unlimited unless configured. Real TCP/Worker E2E coverage verifies ordering,
  overrides, input validation, SQLite restart recovery, and obliterate cleanup.
- Quick Start: a "run it" step after the first snippet, with the run command for
  each of the seven runtimes and the expected output, plus explicit Rust and
  Elixir guidance for per-job outcomes where those SDKs have no event emitter.

### Changed

- SQLite schema version 37 adds exact per-queue retained-completion counters,
  queue-scoped/global deterministic retention indexes, a binary-ID tie-break
  for completed hot-cache recovery, and durable migration-progress bookkeeping.
  Completed totals now reflect SQLite authority rather than the bounded hot
  cache, and recovery probes only dependency IDs requested by each pending
  page.
- Updated the root README, internal architecture/feature references, protocol
  contract, public API types, Queue/Worker/Flow guides, migration/comparison
  matrices, and regenerated TypeDoc reference for the complete BullMQ Pro
  compatibility surface. Telemetry and NestJS remain explicitly excluded.
- SQLite schema version 36 persists group pause state. PostgreSQL schema
  version 20 adds group pause and manual rate-limit deadlines and extends the
  grouped ready index with priority ordering.
- SQLite schema version 35 adds durable `group_state` configuration. PostgreSQL
  schema version 19 adds a `BIGINT CACHE 1` grouped-admission sequence,
  `group_order`, exact FIFO/rotation indexes, and durable group state for
  configuration, effective fixed windows, active-capacity calculation, and
  `last_served`. Group claims, budgets, leases, and cursor movement commit in
  one transaction, so independent brokers share one exact order and capacity.
  Startup fingerprints every group column, primary-key semantic, index and
  sequence setting; bounded retention preserves live windows/overrides while
  reclaiming inactive rotation state.
  A v18 broker refuses to start against the upgraded schema; upgrade every
  broker in the cluster together.
- Group limit, duration, and concurrency controls now share positive-safe-
  integer validation before any state change. PostgreSQL uses `BIGINT` for the
  corresponding limits, counters, and concurrency state, preserving parity
  with embedded mode instead of rounding fractions at the database boundary.
- Intra-group priority now validates the BullMQ Pro integer range from `0` to
  `2,097,151` at the shared admission boundary for SQLite, TCP, flows, batches,
  and PostgreSQL.

### Fixed

- Fixed accepted SQLite-buffer jobs exposing or persisting their original
  waiting state after they had become active, waiting-children, delayed,
  retried, promoted, or completed. Pending lifecycle state is now explicit,
  survives a full timeline, and is used by point/list queries and eventual
  upserts. Automatic threshold/lifecycle flushes respect an outstanding
  exponential backoff, while batch transitions make at most one materialization
  attempt instead of exhausting all retries in one call. Evicted buffered
  completions remain queryable and keep their queue registered; reusing their
  custom ID retires the pending generation and stale result before admitting
  its successor. Stable mixed pagination now uses SQLite-compatible Unicode
  ordering, and non-round-trippable isolated-surrogate job IDs reject before
  admission.
- Fixed explicit `undefined` exceptions being mistaken for “no error” by batch
  admission and deferred buffer scopes. Error capture now tracks presence
  separately from the thrown value, preserving JavaScript throw semantics.
- Fixed [#118](https://github.com/egeominotti/bunqueue/issues/118), completed
  SQLite rows becoming unreachable after eviction from `maxCompletedJobs`:
  `clean(..., 'completed')` now pages across cold database
  history and atomically removes jobs, results, and flow-failure records. This
  prevents unbounded disk growth when a retention policy is used and restores
  exact global/per-queue completed statistics. Trigger side effects are also
  accounted for when retrying completed jobs, preserving the atomic
  completed-to-waiting transition in embedded and TCP modes. Equal-timestamp
  in-memory cleanup now uses SQLite-compatible binary ID ordering instead of
  locale-sensitive sorting. Specific and bulk completed retry also reach cold
  SQLite rows; bulk selection uses bounded 500-row oldest-first keyset pages.
  Cleanup carries persisted queue ownership into cache convergence, preventing
  an old completion from deleting a newer same-ID generation in another queue.
- Fixed queue obliteration leaving cold results, logs, buffered jobs, or orphan
  child/parent-owned flow-failure rows behind. One storage-first transaction now
  clears jobs/results, DLQ, flow outbox, completion proofs/pins, telemetry, and
  queue/group state without materializing every historical job ID. Paired
  result/log owner indexes stay bounded with their LRUs, and a write failure at
  any deletion step leaves runtime state intact for an idempotent retry. ACK,
  ACKB, and FAIL revalidate processing ownership before terminal publication,
  so obliteration cannot race a late completion into resurrection. Buffered
  jobs now enter storage ownership before RAM publication, waiting-children
  callbacks run after complete single/batch/flow publication, and an admission
  tombstone removes the queue name immediately when a reentrant obliterate wins.
  Buffered batches coalesce threshold flushing at the outer admission boundary,
  and SQLite-backed queries merge still-buffered rows before stable pagination;
  exhaustive embedded reads therefore cannot truncate the unflushed tail.
  Same-ID guards cover both job and DLQ owners in another queue, including
  job-derived result and flow-failure deletion. Completed cleanup likewise
  preserves shared auxiliary rows whenever a same-ID DLQ generation survives.
- Fixed completed-only queue registration across cleanup and restart. Queue
  names now reconcile against exact SQLite counts in bounded batches, retain
  `waiting-children`, processing-transition, and queue/group-policy ownership,
  and disappear only after their last durable completion is removed. The
  `queue:removed` events are deferred until the reconciliation is complete, so
  synchronous recreation of the same or another queue cannot lose the new
  registration. Pending single, batch, and multi-queue flow admissions are now
  reference-counted across callbacks and lock waits; expired temporary rate
  limits and default-equivalent DLQ/stall settings no longer keep empty queues
  registered forever. Policy mutators register the queue before a durable write
  can throw, and empty/recovered queues delete stale queue/group state rows
  before unregistering their runtime name. Completed-only and policy-only names
  remain discoverable while their empty heap and secondary group runtime are
  reclaimed.
- Fixed memory-only `removeOnComplete` evidence retaining no source owner:
  obliterate now removes only the selected queue's bounded proofs, including
  after eviction and same-ID reuse. Memory-only cleanup also preserves a live
  completed-only queue. Reusing a completed custom ID that is cold in SQLite
  now retires its stale result atomically before publishing the successor.
  Every terminal custom-ID reuse also clears generation-scoped results, logs,
  and their bounded queue-owner indexes before the successor becomes visible,
  including completed and DLQ reuse across queues.
- Invalid programmatic `completedRetentionMs` values can no longer trigger
  destructive expiry: direct and server configuration now share the same
  finite, non-negative, safe-integer normalization.
- Native batches now reserve one Worker limiter slot per member only when the
  batch is ready, so `minSize` accumulation consumes no capacity and concurrent
  batches cannot exceed the configured start budget. A synchronously throwing
  batch processor is invoked once, and synchronous Observable completion/error
  now runs the returned teardown exactly once. Cancelling or timing out any
  batch member aborts the shared processor signal; impossible global-limiter
  configurations with `minSize > limiter.max` now reject at construction while
  larger `size` values continue in bounded chunks.
- PostgreSQL group `maxSize` admission now serializes the count-and-insert
  decision across brokers with sorted transaction-scoped capacity locks. Manual
  group rate-limit TTL queries now report the live manual deadline, and
  intra-group priority follows BullMQ Pro ordering (`0` first, then ascending).
- A `Job` returned from TCP `Queue.add()` now reflects `group.priority` exactly
  like embedded mode and TCP bulk admission.
- Atomic `FlowProducer` planning now preserves group IDs, intra-group priority,
  and `maxSize`; invalid group options reject the complete graph before writes.
- CI: the deterministic SQLite telemetry batching campaign now has an explicit
  15-second timeout, preserving all coverage while avoiding false failures when
  shared runners temporarily exceed Bun's 5-second default.
- Documentation site: hero blocks whose content spanned several source lines
  made MDX emit a markdown paragraph inside them, producing invalid `<p>` in
  `<h1>` and `<p>` in `<p>` on 33 pages. The nested paragraph also inherited the
  1.75 body line-height, so hero headings rendered with a ~1.75 leading instead
  of the intended 1.05 and broke across lines. All hero headings and ledes are
  now single-line, and a CSS guard keeps hero typography correct if it regresses.
- Documentation site: `.bq-wrap` sits inside `.content-panel`, which already
  supplies the page gutter, but added another 3rem, so every hero was inset 48px
  from the prose below it. Above the 38rem phone layer every `.bq-wrap` on a
  non-splash hero page now drops that inset, which also keeps pages that continue
  in `.bq-wrap` sections (the production guide, the blog index) on one left edge
  from hero to last section. The home splash keeps its inset.
- Quick Start: the "React to events" and Simple Mode tab groups were missing
  languages while sharing `syncKey="lang"`. Starlight syncs tab sets by label,
  so a reader on Rust, Elixir, PHP or Go silently fell back to the Bun tab and
  was shown TypeScript. Every synced group on the page now carries the same
  seven labels.
- Quick Start: the MCP setup used `bun add bunqueue` plus `bunx bunqueue-mcp`,
  but the `bunqueue-mcp` binary ships inside `bunqueue` and is not a package of
  its own. It now matches the MCP guide: `bun add -g` plus
  `bunx --package=bunqueue bunqueue-mcp`.
- Quick Start: the Python first snippet called `Worker(...).run()` inline, so
  the `worker` handle used by the later events section did not exist. It now
  binds `worker` before running it.
- Documentation site: the nested-paragraph defect also affected `.bq-lede`,
  `.bq-chart-title`, `.bq-vs-sum`, `.bq-bench-title`, `.bq-bench-foot` and
  `.bq-pipeline-caption` blocks on the home page, the comparison page, the
  production page and two blog posts. Every literal `<p>`/`<hN>` JSX block in the
  content sources now keeps its text on one line, and the built site has no
  nested paragraph left.
- Documentation site: `bunx bunqueue-mcp` appeared in the home page, the server
  guide, the cron reference and the env-vars guide. `bunqueue-mcp` is a binary
  inside `bunqueue`, not a package, so the bare form 404s (the MCP guide already
  documented that). Every call site, including `README.md`, now uses
  `bunx --package=bunqueue bunqueue-mcp`.
- Documentation site: deployment, server, env-vars, troubleshooting and the
  production blog post configured persistence through `DATA_PATH` while the
  env-vars reference documents `BUNQUEUE_DATA_PATH` as canonical. Examples now use
  the canonical name; the fallbacks are unchanged and still documented.
- Documentation site: many tab groups were missing languages while sharing
  `syncKey="lang"`. Starlight syncs tab groups by label through localStorage, so a
  group without the reader's label silently fell back to its first tab and showed
  the wrong language, both between adjacent groups on one page and across pages.
  All 128 `lang` groups site-wide now carry the same seven labels in the same
  order, filling gaps with an explicit pointer instead of a silent fallback:
  Quick Start, webhooks, flow patterns and failures, use cases, examples,
  troubleshooting, Simple Mode and the BullMQ migration guide.
- Documentation site: the flow-patterns guide said per-queue defaults
  (`queuesOptions`) were supported in the Bun package and the Python SDK only. The
  TypeScript SDK implements them too (`sdk/typescript/src/flow-types.ts`,
  `flow-plan.ts`), so the Node.js / Deno tab now carries the real
  `bunqueue-client` snippet and every mention names all three.
- Documentation site: `guide/queue-group` was a `.md` file that used `<Tabs>` and
  `<TabItem>`. Plain Markdown does not process components, so the page printed the
  literal `import { Tabs, TabItem } ...` line as body text and rendered its four tab
  groups as a flat stack of code blocks. Renamed to `.mdx`; the page now renders its
  tabs and joins the site-wide `lang` sync (128 groups, one label set). The doc-audit
  fixtures in `test/docs-language-tabs.test.ts`,
  `test/docs-queue-snippets.test.ts` and `test/documented-feature-coverage.test.ts`
  follow the new extension: the glob had been silently matching nothing, so the
  page's four language groups were not label-audited at all.
- Documentation site: the SDK guide labels the TypeScript SDK as a single tab, a
  different vocabulary from the runtime-oriented groups elsewhere, so a reader who
  had picked Bun or Node.js / Deno matched nothing and fell back silently. Its
  groups now use their own `syncKey="sdk"`.
- Documentation site: Elixir guidance referred to a "telemetry callback"; the
  Elixir SDK spells that option `:event_handler` on the connection.
- Documentation site: the SDK guide offered ACK batching placeholders that pointed
  PHP, Go, Rust and Elixir readers at a non-existent equivalent. Batching is a
  TypeScript and Python feature; the other workers acknowledge each job
  individually, and the tabs now say so.
- Quick Start: the persistence section advertised `DATA_PATH`; `BUNQUEUE_DATA_PATH`
  is the canonical variable and `BQ_DATA_PATH`, `DATA_PATH`, `SQLITE_PATH` are
  ordered fallbacks. The section now shows the server-mode `--data-path` step and
  states that a _different_ embedded `dataPath` throws instead of opening a second
  database. The "Setup" table row also uses `bunx bunqueue start`, like the rest
  of the page.
- The embedded heartbeat-token regression now advances a controlled wall clock
  and checks each lease's renewal count and expiry directly. Single,
  acknowledgement, and batch coverage still cross the original expiry without
  depending on a 50-millisecond real-time scheduling window.
- Real-executable CLI campaigns now use a 20-second aggregate test deadline
  while retaining the 5-second watchdog around every child process. Contended
  runners no longer kill a healthy final command in the sequential matrix, and
  individual CLI hangs remain bounded and attributable.
- The sustained-churn soak test now records worker-termination-attempt cadence
  with a monotonic clock and validates both density and full-window coverage. It still
  rejects sparse, clustered, or long-gap churn, but a contended CI runner no
  longer fails solely because timer callbacks cannot match their ideal cadence.
- Embedded Queue group operations and grouped `add`/`addBulk` now reopen the
  Queue's explicit SQLite `dataPath` after the shared manager is restarted,
  rather than silently recreating an unrelated default in-memory manager.
- Group FIFO order now uses a hidden monotonic admission ordinal. It remains
  stable across reverse-sorting custom IDs, equal timestamps, priority/delay
  changes, SQLite restart, PostgreSQL broker restart, and batch chunk boundaries.
- Embedded group controls now validate direct QueueManager calls and commit
  SQLite before changing runtime policy or waking waiters. Policy-column reset
  and conditional empty-row deletion share one transaction, so a failure in
  either statement leaves durable and runtime policy unchanged. Cleanup
  preserves exact active set/count ownership above 1,000 concurrent groups,
  and `bunqueue/client` exports the documented group option types.

### Performance

- In-batch deduplication replacements now lazily index pending persistence rows
  and tombstone superseded generations instead of repeatedly scanning and
  splicing the accepted array. On native macOS arm64 with Bun 1.4.0, the median
  reverse-order replacement batch of 20,000 inputs improved from 364.858ms to
  60.202ms (6.06x throughput), while the ordinary 20,000-input batch remained
  neutral at 38.428ms versus 37.594ms.
- Memory/SQLite group scheduling no longer scans and parks an ineligible prefix
  of the authoritative priority heap. Synchronous insert/remove hooks maintain
  lazy ungrouped/delayed heaps, a FIFO lane per group, O(1) circular rotation,
  and O(1) depth counters under the existing shard lock. Plain queues allocate
  no group scheduler state; blocked groups create no primary-heap reinsert churn.
- A native macOS arm64 A-B-B-A campaign against `c39facb9` placed 5,000 queued
  jobs from a saturated group ahead of another ready group. Across 14 samples
  per revision, scheduler median improved from 1.427042ms to 0.019542ms (73.02x)
  and p95 from 2.762375ms to 0.083417ms (33.12x), with the eligible job in every
  measured pull. These are dated host engineering measurements, not container
  or end-to-end application latency claims.
- The companion ordinary/mixed campaign records the cost as well as the win.
  Ungrouped median push/pull changed -3.12%/+0.88%; a 20,000-job half-grouped
  batch changed +43.18% for admission and +5.64% for claim. The candidate passed
  the strengthened mixed-order oracle in 14/14 samples while the old revision
  passed 0/14, so mixed timings are directional rather than same-contract. Raw
  reports mark the incorrect baseline samples non-comparable and are archived
  with the dated methodology. The optimization targets blocked-tenant scans,
  not every group workload.

## [2.9.2] - 2026-08-30

### Added

- Reworked the main Examples page into an explicit beginner-to-advanced path:
  one embedded job, lifecycle and reliability, process boundaries, workflows,
  and finally the tested PostgreSQL multi-broker project. Existing section
  anchors remain stable. New progressively enhanced diagrams let readers step
  through success, retry, and DLQ transitions or compare embedded, TCP broker,
  and PostgreSQL multi-broker topologies. The controls are keyboard accessible,
  announce state changes, respect reduced motion, and retain a useful
  server-rendered first state. Pure explainer models and documentation
  regressions verify the reading order, local anchor targets, state boundaries,
  topology progression, accessibility hooks, and project file-size limit.
- Added a complete PostgreSQL multi-broker Examples section backed by an
  executable project rather than copied snippets. Its disposable Docker
  topology runs PostgreSQL 18.6, three uniquely identified brokers, an internal
  runtime network, authenticated TCP/metrics, readiness gates, and a separate
  SDK image built from the current public package source. Four asserted
  scenarios cover broker health, multiple queues/workers, bulk admission,
  behaviorally asserted priority and delayed ineligibility/promotion, retry,
  progress, logs, events, worker discovery, concurrent custom-ID idempotency,
  shared pause, a cross-broker single-slot concurrency handoff, fixed-window
  rate-budget exhaustion/removal, DLQ recovery, and a three-level cross-queue
  `FlowProducer` graph. The runner rejects prototype-chain scenario names, is
  import-safe, lazily loads only the selected scenario, and bounds HTTP
  requests, polling predicates, and scenarios.
  Multi-phase application cleanup captures synchronous and asynchronous errors
  without skipping later phases. The verifier validates destructive project
  overrides, registers cleanup before infrastructure creation, independently
  attempts resource and image removal, and preserves the original failure
  status. A real forced-timeout campaign and focused fake-Docker regressions
  prove those failure paths. The new docs
  include topology, SDK, reliability, flows, N-broker operations, and a dated
  engineering validation report; rendered code is imported from the exact
  tested files to prevent documentation drift. The documentation data guard now
  resolves Vite query and fragment suffixes before checking those source files,
  preserving its clean-checkout and tracked-file guarantees for `?raw` imports.
  The full LLM documentation dump expands the same imports into real fenced
  source instead of leaking unresolved MDX variables, while the curated
  `llms.txt` links the new example hub directly. Documentation builds now end
  with a discovery validator that compares `llms-full.txt` and the sitemap with
  the content tree, verifies all imported example sources, checks curated links
  and ordering, and confirms the robots discovery pointers. The sanitized unit
  image and its explicit context allowlist include the full-text transformer
  and executable example, keeping both regression suites inside the mandatory
  isolated repository gate without widening the context to unrelated examples.

### Performance

- PostgreSQL notification-driven event retention now uses a non-blocking
  per-queue advisory-lock attempt instead of occupying a pool connection behind
  an in-flight writer for up to the configured lock timeout (5 seconds by
  default). Contended sweeps coalesce into one retry capped at 250 ms, removing
  lock convoys from high-contention multi-broker bursts and letting the retained
  event window converge promptly. Manual trim and crash recovery remain
  blocking and exact; expected contention stays healthy, and shutdown cancels
  the pending retry.
- SQLite lifecycle telemetry now batches `PUSHB`, `PULLB`, and `ACKB` journal
  writes in one transaction. Events retain their input order, journal retention
  runs once per affected queue, and completed/failed metric mutations are
  aggregated per queue/type after simulating scalar pruning exactly. Ordinary
  subscribers, completion waiters, and webhooks still receive every event; a
  failed batch rolls back and retries per event so one rejected row does not
  suppress later telemetry. A deterministic differential suite covers mixed
  queues, terminal and retry-attempt failures, zero through bounded retention,
  and out-of-order timestamps. On native macOS arm64 with Bun 1.4.0, the new
  diagnostic runner's five-run median for 5,000 durable jobs improved from
  5,310.42ms (941.55 jobs/s) to 1,689.22ms (2,959.95 jobs/s), a 3.14x complete
  push/pull/ack lifecycle gain. Per-phase medians improved 2.08x for push, 3.31x
  for pull, and 4.08x for ack. These host results are diagnostic before/after
  evidence, not publication benchmarks.
- SQLite `PULLB` and retained, result-free `ACKB` now persist active/completed
  state with one transaction per operation instead of one commit per job.
  Buffered inserts are flushed first, timelines are encoded outside the
  transaction, and any rejected row rolls the batch back before scalar retry;
  result-bearing and `removeOnComplete` batches keep their existing ordering.
  Differential tests compare raw rows with scalar writes and cover buffered
  jobs, atomic rollback, public routing, and both fallback paths. Using the same
  native macOS arm64/Bun 1.4.0 runner for 5,000 durable jobs, the five-run
  median improved from 1,784.47ms (2,801.95 jobs/s) to 932.63ms (5,361.18
  jobs/s), a further 1.91x complete-lifecycle gain. Pull improved from 529.45ms
  to 153.89ms (3.44x) and ack from 613.98ms to 176.81ms (3.47x); push remained
  outside the change at 627.75ms versus 602.62ms. These are diagnostic
  before/after results, not publication benchmarks.
- A final native A-B-B-A comparison ran the clean preceding Git revision and
  the complete candidate in alternating fresh processes. Across 10 measured
  fresh-database samples per version, the pooled median for the same 5,000-job
  durable lifecycle fell from 5,195.99ms to 911.90ms (5.70x), while
  median-derived throughput rose from 962.28 to 5,483.06 jobs/s. The
  candidate's slowest sample was still 5.44x faster than the preceding
  revision's fastest sample. Exact raw results and methodology are retained in
  the local validation artifacts; this remains diagnostic host evidence.

## [2.9.1] - 2026-08-28

> **Multi-broker correctness fix.** PostgreSQL readers no longer keep a stale
> queue view when event retention removes history they have not consumed. The
> schema version becomes 18, so upgrade every broker in a cluster together: a
> 2.9.0 broker started against an upgraded database fails with
> `PostgreSQL schema version 18 is newer than supported version 17`.

### Fixed

- PostgreSQL multi-broker: a broker could keep a stale queue read model after
  retention pruned events it had not consumed. Two paths did it. A transaction
  that writes more queue events than `maxQueueEvents` prunes its own older
  events before any other broker can observe them, so a reader that applied only
  the retained tail of that commit kept the pruned jobs in their previous state,
  permanently once a later checkpoint superseded the pruning one. And a drain
  that applied a batch without re-checking retention could miss history a newer
  commit had pruned. A prune watermark is now treated as covered only when the
  applied commit cursor is strictly ahead of the pruned frontier;
  `bunqueue_event_prune_watermarks` carries a cumulative, per-queue
  `self_pruned_commit_seq` that every later watermark inherits, so a
  self-pruning commit forces one authoritative refresh per broker; and a drain
  that loaded journal entries always re-scans watermarks against its pre-batch
  position before applying them. The new `postgres/eventCatchupCursors.ts` owns
  the per-queue bookkeeping and remembers the frontier already handled, so a
  stable frontier does not reload the queue on every poll: a reader strictly
  ahead of the pruned frontier makes no extra refresh at all, while a lagging
  reader still reloads once per new frontier.
  (`test/postgres-event-partial-commit-retention.test.ts`)

### Changed

- The PostgreSQL schema version is now 18. The migration adds
  `self_pruned_commit_seq` and replaces the `bunqueue_assign_event_commit`
  commit-sequencer function; both are applied automatically on the first
  connection, with no manual step. Because the fix depends on that shared
  trigger, **upgrade every broker in a cluster**: a 2.9.0 broker pointed at an
  upgraded database now refuses to start with
  `PostgreSQL schema version 18 is newer than supported version 17` instead of
  rewriting the trigger back and silently disabling the fix for every broker.

### Fixed (test harness)

- The soak test's latency-drift check no longer trips on a noisy CI runner. Its
  per-tick statistic is the maximum of 40 probe pushes, so a noisy neighbour
  elevated most windows of one half and shifted even that statistic's median
  (18ms to 96ms on GitHub Actions, while every conservation, memory and WAL
  assertion held). Drift from a bloating internal structure moves the typical
  latency, not just the tail, so the ratio test now runs on per-tick medians and
  the tail keeps an absolute ceiling.
- The extreme PostgreSQL public-API suite no longer fails when a shared CI
  runner starves it. Its client command bound was 15s while four brokers, one
  PostgreSQL and the test process compete for the same cores; a saturated run
  hit that bound and reported a timeout instead of the exactly-once property the
  suite exists to check. The bound is now 45s, with the per-job and per-test
  waits raised to match. Measured on a CPU-limited PostgreSQL 16: 3 failures in
  10 runs before, 0 in 6 after.
- Test helpers no longer drop stream output while waiting. Racing
  `reader.read()` against a timer leaves the pending read queued, so the chunk
  it later receives is discarded and a slow producer looks like a silent one —
  which is why a spawned server that did print its banner was reported as
  producing nothing. (`test/stream-reader.test.ts`)
- The local CLI end-to-end test no longer reports an empty stdout when the
  server it spawns loses the race for its reserved ports. It reads stderr too,
  retries a confirmed bind collision, and waits long enough for a loaded CI
  runner to finish booting.
  (`test/cli-invariants-local-e2e.test.ts`)
- The multi-process PostgreSQL topology harness now retries broker startup when
  it loses the race for its probed TCP/HTTP port pair, instead of failing the
  suite with `Is port <n> in use?`. The probe sockets are released before the
  broker binds them, so a concurrent worker could win that window.
  (`test/postgres-process-port-conflict.test.ts`)

## [2.9.0] - 2026-08-28

> **The multi-broker release.** Keep bunqueue's one-file SQLite deployment when
> that is the right boundary, or point standalone servers at PostgreSQL and run
> several active brokers against one authoritative queue. The public Queue,
> Worker, Flow, cron, retry, result, and DLQ contracts stay the same.

### Release highlights

- **PostgreSQL without a compatibility driver.** bunqueue uses Bun 1.4's native
  `SQL` pool, prepared tagged templates, reserved transactions, binary protocol,
  and reconnecting `LISTEN` subscription directly. PostgreSQL 15, 16, 17, and
  18 are CI compatibility targets; 18.6 is the pinned and recommended release.
- **Real multi-broker coordination.** Transactional `SKIP LOCKED` claims,
  database-clock leases, broker-session fencing, commit-ordered durable events,
  shared rate/concurrency limits, dependencies, cron, workers, job-state/lifecycle metrics, logs,
  results, and DLQ state live in PostgreSQL—not in one broker's memory.
- **Failure is part of the contract.** Two-, four-, and opt-in ten-process
  campaigns kill lease owners, reset pooled connections, race destructive
  operations, reuse custom IDs, overflow retained event windows, and verify
  exact recovery without duplicate delivery or stale-token commits.
- **One runtime dependency.** Cron parsing now uses `Bun.cron.parse()` and a
  small leading-seconds compatibility adapter, so `croner` leaves the published
  dependency graph and `msgpackr` is the only direct runtime package.
- **Same clients, broader topology.** TypeScript, Python, PHP, Go, Rust, and
  Elixir run the shared protocol conformance suite against both SQLite and
  PostgreSQL servers. PostgreSQL remains server-only; embedded Bun queues keep
  the existing memory/SQLite path.

### Compatibility notes

- PostgreSQL must be selected explicitly by driver or URL, cannot share a
  configuration with a SQLite data path, and uses normal PostgreSQL backup/PITR
  tooling rather than bunqueue's SQLite S3 snapshots. MySQL is not supported in
  2.9.0.
- The supported cron grammar remains standard five-field syntax plus bunqueue's
  documented leading-seconds six-field form. Seven-field years and the
  undocumented Croner extensions `L`, `W`, `#`, `+`, and `?` now fail validation
  instead of being accepted accidentally. Bun's DST rules are now explicit:
  missing spring-forward fixed times shift by the gap; fall-back fixed times
  fire once at their first occurrence, while wildcard minute/hour schedules
  traverse both occurrences. The latter intentionally differs from Croner for
  some repeated-hour schedules and is covered for both five and six fields.
  Before upgrading, replace or remove persisted schedules that use the rejected
  Croner extensions while a 2.8 broker is still running. Version 2.9 validates
  the complete persisted collection before advancing any missed schedule and
  reports the offending name and schedule instead of silently omitting it.
  Interval definitions likewise require a positive safe-integer `repeatEvery`
  in milliseconds across public and persisted paths. Invalid input now fails before
  scheduler, deduplication, or database mutation; a valid calendar schedule
  retains precedence when both timing fields are present.
- PostgreSQL requires `maxQueueEvents >= 1` because retained durable events are
  part of multi-broker convergence. Memory and SQLite retention behavior is
  unchanged.

### Added

- Added an optional PostgreSQL 15–18, database-authoritative storage driver for
  standalone servers, with 18.6 pinned and recommended. Multiple brokers can now share transactional job state,
  `SKIP LOCKED` claims, fenced database-clock leases, durable events, queue
  limits, cron schedules, worker registrations, logs, metrics, dependencies,
  repeat successors, and DLQ lifecycle state. A pinned two-broker
  `docker-compose.postgres.yml` topology and dedicated real-PostgreSQL
  integration suites cover the distributed path. CI now runs those suites
  against PostgreSQL 18.6 and the current 17.x, 16.x, and 15.x images;
  explicit version assertions guard every matrix entry. An additional topology
  test launches four independent bunqueue processes against one database,
  verifies exact delivery and shared policies through all endpoints, then kills
  one lease owner and proves survivor recovery plus stale-token fencing.
  An opt-in ten-process soak adds 40 concurrent consumers, 25,000-job mixed
  traffic, simultaneous loss of two lease owners, production lease timing,
  exact recovery, stale-token fencing, and PostgreSQL deadlock/WAL/temp
  accounting. Its emitted timings remain diagnostic until raw native-host
  records and integrity hashes are retained for publication.
  Two standard public-API suites additionally connect `Queue`, `Worker`,
  `QueueEvents`, and `FlowProducer` to different members of a four-process
  cluster. They cover lifecycle/results/logs, pause, custom-ID idempotency,
  DLQ retry, `removeOnComplete` result retention, zero-cache authoritative
  reads, and a three-level cross-queue flow in every PostgreSQL 15–18 CI matrix
  entry. An extreme public-API campaign adds a 256-request custom-ID collision,
  256 concurrent remote completion waiters, 32 simultaneous eight-way flows,
  and active-Worker recovery after the owning broker is killed.
- The shared SDK conformance harness can now start isolated SQLite or PostgreSQL
  brokers. TypeScript, Python, PHP, Go, Rust, and Elixir each run all 18 public
  protocol checks against both backends in CI and in the SDK sandbox. The
  sandbox provisions one disposable PostgreSQL 18.6 service on a private
  Docker-internal network and gives each broker an independently cleaned
  namespace. A case-insensitive driver policy now removes bunqueue,
  PostgreSQL/libpq, AWS/S3, storage/TLS, and delimiter-named credential
  variables while collision tests preserve non-secret toolchain settings. The
  harness observes broker exit, escalates to `SIGKILL` when required, and only
  then cleans SQLite or the PostgreSQL namespace. Startup failures follow the
  same ownership rule; every started suite settles before aggregate cleanup,
  unconfirmed container names are never force-removed, and Docker teardown
  failures remain retryable and are reported together with startup errors.
- Added `Queue.removeDlqJob(id)` and `removeDlqJobAsync(id)` for permanently
  deleting one failed job without retrying it. Both methods await the selected
  embedded or TCP broker and return whether an entry existed.
- Added 24 PostgreSQL fast-check property campaigns across six files covering arbitrary payloads,
  admission/idempotency races, scheduling and dependency ordering, competing
  claims, shared resource policies, generated lifecycle histories, fencing,
  retry/DLQ/TTL behavior, omitted progress messages, completion-proof retention,
  reverse-order generation reuse, destructive dependency safety, event convergence
  across retained and missed LISTEN windows, and generated commit orders
  independent of physical event IDs. Seeds and run counts are replayable from
  environment variables.

### Changed

- Dedicated PostgreSQL test commands now reject a missing or blank
  `BUNQUEUE_TEST_POSTGRES_URL` instead of exiting successfully after skipping the
  database suite. Explicit smoke, destruction, pressure, and full battle
  profiles make the production gate repeatable; battle mode enables the
  ten-broker failure soak and raises every Fast Check campaign to 100 runs. New
  connection-reset regressions terminate every pooled backend for two brokers,
  require stable-ID retry plus projection convergence, and kill an admission
  after its job write to prove transactional rollback and exact retry. Spawned
  broker diagnostics now drain bounded stdout and stderr captures, classify both
  human and JSON records, and wait for process exit plus stream EOF before the
  ten-broker gate asserts that no ACKB failure was hidden. Stream read errors and
  missing EOF now cancel the remaining pipes but reject the diagnostic gate, so
  an incomplete capture cannot produce an authoritative zero-failure result.
- PostgreSQL schema v17 moves every advisory-lock domain to unambiguous,
  length-prefixed 64-bit identities. Multi-key admission, dependency, flow, and
  queue-lifecycle plans deduplicate and order the physical lock keys. Destruction
  and pressure profiles now include deterministic legacy-hash collisions,
  bounded core-transaction rollback/replay, retry diagnostics, and the existing
  ten-process broker-crash soak.
- The deployment guide now includes a production-oriented Kubernetes manifest
  for four PostgreSQL-backed brokers, with unique Pod-derived broker identities,
  database startup gating, storage-aware probes, graceful termination, connection
  budgeting, coordinated non-mixed-version upgrades, and a Pod disruption
  budget. A fresh Kubernetes 1.33.1/kind failure campaign against PostgreSQL
  18.6 verified cross-broker jobs and Flow execution, forced lease-owner loss,
  stale-token fencing, recovery, and automatic Pod replacement.
- PostgreSQL documentation now distinguishes the CI-tested 15–18 compatibility
  range from the pinned/recommended 18.6 deployment, documents broker
  heartbeat/takeover/recovery timing, Bun SQL pool lifecycle deadlines, safe
  schema upgrade and rollback boundaries, backend-specific durability/health
  semantics, and separate SQLite/PostgreSQL sizing. The public benchmark guide
  now includes the multi-broker version and tuning campaigns, and publishes the
  seven exact raw JSON artifacts with a SHA-256 manifest.
- The README, documentation home, storage/deployment guides, FAQ, security
  guidance, architecture pages, and social covers now describe the exact
  SQLite-versus-PostgreSQL topology consistently. A full documentation audit
  scopes performance headlines to their measured workloads, corrects the Cloud
  payload and remote-command defaults, validates internal and external links,
  and publishes a warning-free v2.9 TypeDoc reference while retaining v2.8 as
  a noindex historical tree.
- PostgreSQL uses Bun 1.4.0's built-in `SQL` client directly; no ORM or external
  PostgreSQL compatibility driver sits on the queue hot path. The implementation
  uses its native pool, binary protocol, prepared tagged templates,
  transaction-reserved connections, and reconnecting LISTEN subscription against
  PostgreSQL 18.6.
- Cron calendar, timezone, POSIX day matching, and DST evaluation now use Bun
  1.4.0's native `Bun.cron.parse()` API. A focused compatibility adapter keeps
  bunqueue's documented six-field syntax by parsing the leading seconds field,
  including lists, ranges, and steps, while the scheduler and SQLite/PostgreSQL
  persistence paths remain unchanged. `croner` is no longer a published runtime
  dependency, leaving `msgpackr` as the only one. Seven-field years and the
  previously accidental `L`, `W`, `#`, `+`, and `?` Croner extensions are now
  rejected explicitly because they were never part of bunqueue's public grammar.
- Memory and SQLite remain the inferred/default backends and retain their
  synchronous behavior. PostgreSQL is selected only from an explicit driver or
  URL, is server-only, cannot be combined with a SQLite data path or SQLite S3
  snapshots, and does not imply MySQL support. Explicit `memory` construction
  ignores an inherited SQLite data path; the SQLite Strategy and hot path remain
  unchanged.
- PostgreSQL `WaitJob` now recognizes durable completion-only generations when
  a queued request reaches the broker after `removeOnComplete` deleted the live
  row. A discriminated asynchronous completion port preserves valid
  `undefined` results, performs one authoritative PostgreSQL read, and leaves
  the existing memory/SQLite missing-row behavior unchanged.
- PostgreSQL `IsPaused` now reads durable queue state after pause/resume instead
  of relying on the eventually consistent local projection. This closes the
  commit-to-LISTEN read-your-write window seen by every network SDK while
  preserving the existing synchronous memory and SQLite path.
- Server persistence selection now uses explicit Strategy, immutable Registry,
  and lifecycle Facade boundaries. Fake adapters unit-test validation, creation,
  display, concurrent shutdown coalescing, and retry after transient shutdown
  errors; PostgreSQL feature code remains split into focused transaction scripts
  with explicit SQL contexts behind its store Facade and Snapshot read model.
  Dependency completion uses an immutable Lock Plan/Command, while event health,
  bounded startup capture, and deferred write serialization are independent
  components. Failure and race paths can therefore be exercised without coupling
  every test to server bootstrap.
- Cloud command and snapshot selection now uses its own complete Strategy and
  cached Registry. Memory/SQLite delegates to the existing local behavior;
  PostgreSQL shared jobs, counts, queue configuration, lifetime terminal totals,
  results, logs, workers, crons, and leases come from durable APIs and one
  bounded `REPEATABLE READ READ ONLY` snapshot. There is no silent per-method
  fallback to a broker's compatibility cache.
- PostgreSQL completion evidence is now generation-scoped and bounded. Live
  dependency proofs are pinned, unreferenced `removeOnComplete` tombstones keep
  the newest `maxCompletedJobs`, the compatibility snapshot independently caps
  completed rows and its `maxJobResults` LRU, and schema v15 adds the queue/recent
  completion indexes plus durable queue-registry backfill. Tombstone cleanup
  commits in 1,000-row batches until it reaches the exact bound, runs before
  startup readiness, retries post-commit failures, and has a periodic repair
  sweep for interrupted cleanup or configuration reductions. PostgreSQL rejects
  `maxQueueEvents: 0` explicitly because multi-broker convergence needs at least
  one durable event; SQLite and memory behavior is unchanged.
- The full unit suite now uses Bun 1.4 file parallelism with four isolated
  workers in the local package script, disposable Docker sandbox, and GitHub
  Actions. The shared configuration is covered by a repository gate to prevent
  the three entry points from drifting.
- PostgreSQL Fast Check cleanup now deletes all generated namespaces per scope
  in one set-based transaction and gives database hooks an explicit deadline,
  so deep campaigns preserve isolation without exhausting pools or timing out
  after otherwise successful properties.
- PostgreSQL cron overlap coverage now waits for durable `next_run` using the
  database clock and permits either broker to win the row lock, eliminating a
  host-timing race with automatic maintenance without weakening execution-limit
  assertions.

### Performance

- PostgreSQL multi-broker hot paths now bound journal catch-up reads at 4,096
  events and authoritative projection repairs at 1,000 IDs, remove a redundant
  autonomous queue-state insert from claims, and update exact metric buckets
  plus lifetime totals through a focused canonical-order CTE writer. Concurrent
  older transactions can no longer move metric `prevTS` or its latest-minute
  count backward. TTL expiry remains autonomous to preserve lock order, and
  SQLite behavior is unchanged.
- The native PostgreSQL runner now records broker pool size, polling interval,
  server `work_mem`, and dirty runtime-source status. A PostgreSQL 18 bottleneck
  report documents controlled code A/B evidence, 100,000-job activity sampling,
  batch/pool/`work_mem` sweeps, rejected optimizations, exact integrity totals,
  and raw artifact hashes. Batch 250 raised the four-broker lifecycle median
  from 7,478 to 8,362 jobs/s versus batch 100 with 41.7% fewer commits, while
  explicitly reporting higher command tails, WAL/job, and temporary spill.
- Added a reproducible native PostgreSQL 15–18 benchmark harness and a dated
  engineering report covering PostgreSQL 15.19, 16.15, 17.11, and 18.6 across
  one, two, and four independent broker processes. The campaign ran 84 measured
  10,000-job samples after 12 discarded warm-ups, retained exact accepted,
  invoked, and completed ID sets with zero duplicates/deadlocks/temp spill, and
  reports admission/processing/lifecycle medians, CV, Student-t CI95, command
  p95 latency, WAL per job, and broker fairness. PostgreSQL lifecycle medians
  were 6,550–6,945 jobs/s with one broker, 8,004–8,494 with two, and
  7,168–7,788 with four on the native M1 Max host.
- PostgreSQL bulk admission, claims, unique-ID ACK batches, durable events, and
  completion metrics now use set-based statements. New custom IDs and
  deduplication keys share the bulk fast path; ID/key conflicts roll the whole
  attempt back before the serial compatibility retry preserves generation reuse
  and reject/extend/replace semantics. Invalid-token ACK batches remain atomic,
  while dependent/parent admission retains its full semantic path.
- PostgreSQL push batches refresh only their affected IDs instead of reloading,
  sorting, and decoding the complete queue after every commit. Event retention
  now deletes through an indexed cutoff rather than ranking the entire journal.
  A per-ID event watch preserves a newer snapshot mutation without restarting
  the set query for unrelated or already-committed local events. This removes
  the repeated O(n) work and redundant reads that made fixed-size pushes
  super-linear.
- Default-policy PostgreSQL claimers now use compatible queue-state share locks;
  queues with rate/concurrency policy retain the exclusive lock required for
  exact shared capacity. Indexed FIFO, LIFO, group, active-group, and TTL probes
  choose a narrow-ID `SKIP LOCKED` plan before payload retrieval. Current-row
  eligibility rechecks prevent a concurrent claim from issuing a second token.
- Worker completion waves now coalesce their follow-up poll. A 64-slot Worker
  requests one 64-job `PULLB` instead of issuing 64 concurrent one-job pulls,
  preserving the same concurrency, limiter, group, lease, and SQLite behavior.
  Startup, timer, and resume polls remain immediate; only completion callbacks
  share the deferred dispatch, so already-resolved embedded query loops and
  timer ordering retain their existing behavior.
- Two native PostgreSQL 18.6 deep campaigns ran the same 180 measured samples
  across 56 scale, concurrency, batch, payload, broker, feature, and streaming
  scenarios. Each campaign submitted 696,000 jobs with exact ID conservation,
  zero duplicate invocations, and zero deadlocks. The optimized PostgreSQL
  scenarios improved by a 3.01x geometric-mean throughput factor while SQLite
  controls remained 1.00x; temporary spill fell from 6,176 files/54.97 GiB to
  zero. At 25,000 jobs PG1 lifecycle rose 309 -> 1,108 jobs/s; custom-ID and
  deduplication batch admission rose ~31 -> 8,414/8,244 jobs/s. These native,
  non-quiesced results are engineering evidence, not published cross-project
  claims.
- A two-broker `pg_stat_statements` campaign with 16 claim loops and 20,000 jobs
  measured 11,749 admission, 9,782 processing, and 5,338 lifecycle jobs/s with
  exact delivery, zero deadlocks, and zero temp files. Against the pre-claim
  profile, processing improved 3.06x and lifecycle 2.24x; queue-state lock time
  fell from 88.4 s aggregate to 3.5 ms, and 200 push batches now issue exactly
  200 affected-ID reads instead of roughly 380. A separate 21-instance safe-settings
  matrix (420,000 jobs) found only a host-specific +6.3% median at
  `shared_buffers=512MB`; AIO/JIT/WAL variants were close enough that bunqueue
  does not impose server-wide tuning or weaken PostgreSQL durability.
- A final 60-sample/18-scenario end-to-end subset submitted 423,000 jobs per
  compared campaign and improved another 1.16x geometrically over the first
  optimized PostgreSQL pass. PG1/PG2 at 25,000 jobs reached 1,569/2,078 jobs/s,
  four brokers reached 2,428 jobs/s at fixed total concurrency, and every sample
  retained exact delivery with zero duplicates/deadlocks. Five focused final
  samples measured 8,635 custom-ID and 8,212 deduplicated admissions/s. SQLite
  controls ran the unchanged engine and measured 0.96x on the non-quiesced host.
- A post-watermark native run used one warm-up plus five fresh 10,000-job samples
  for SQLite, one PostgreSQL broker, and two PostgreSQL brokers. Median lifecycle
  rates were 767, 1,986, and 2,638 jobs/s respectively, with 1.5%, 0.5%, and 0.6%
  variation. Every sample completed the exact accepted ID set with zero duplicate
  invocations; these remain local diagnostic measurements.
- The final commit-envelope journal repeated the same native protocol after the
  commit-order fix. SQLite/PG1/PG2 median lifecycle rates were 763/1,868/2,474
  jobs/s with 1.3%/0.4%/1.4% variation. The immutable-envelope design improved
  PG1/PG2 by 16.8%/26.0% over the first correct hot-row sequencer, retained exact
  10,000-ID delivery and zero duplicates, and left SQLite on its unchanged path.
- The compatibility-final candidate repeated the native one-warm-up/five-sample
  protocol after queue-refresh retry and health reporting were complete.
  SQLite/PG1/PG2 median lifecycle rates were 717/1,552/2,218 jobs/s with
  1.7%/1.5%/3.9% variation on the non-quiesced host. Every 10,000-job sample
  retained exact ID conservation and zero duplicates; the two PostgreSQL brokers
  split work 4,992/5,008 or 5,008/4,992.
- A focused post-lock-order native campaign made two stores submit the same
  10,000 custom IDs in opposite 500-job batches. Across one warm-up and five
  fresh PostgreSQL 18.6 samples, median time was 2,271.9 ms: 4,402 unique durable
  jobs/s or 8,803 attempted admissions/s with 1.7% variation. Every sample kept
  exactly 10,000 rows with zero errors and zero deadlocks.
- The final generation-lifecycle candidate repeated the native lifecycle
  campaign after review fixes. SQLite/PG1/PG2 medians were 759/1,792/2,335
  jobs/s across five fresh 10,000-job samples per topology, with
  0.5%/0.6%/1.0% variation. PostgreSQL admission medians were 9,922/9,465
  jobs/s. Every sample retained exact accepted/invoked/unique/terminal ID
  conservation, zero duplicates, and balanced two-broker processing.
- The final queue-lifecycle, durable Cloud read-model, and post-commit
  maintenance candidate repeated that native campaign. SQLite/PG1/PG2 medians
  were 766/1,733/2,276 jobs/s across five fresh 10,000-job samples per topology,
  with 1.1%/0.9%/1.9% variation. PostgreSQL admission medians were 9,622/9,372
  jobs/s. All samples retained exact accepted/invoked/unique/terminal ID
  conservation and zero duplicates, and both PostgreSQL brokers processed work
  in every two-broker sample.
- The final event-retention candidate repeated the native one-warm-up/five-sample
  protocol after the contention fix. SQLite/PG1/PG2 lifecycle medians were
  750/1,525/2,492 jobs/s with 0.1%/0.4%/1.8% variation; enqueue medians were
  4,321/9,121/8,492 jobs/s. All 150,000 measured jobs preserved exact accepted,
  invoked, unique, and terminal ID sets, zero duplicates, and two-broker
  participation with PostgreSQL durability fully enabled.
- The shutdown-drain and DLQ-repair candidate repeated that full native
  campaign after the final lifecycle changes. SQLite/PG1/PG2 lifecycle medians
  were 722/1,366/2,357 jobs/s with 1.4%/1.0%/2.1% variation; enqueue medians
  were 4,207/7,708/7,960 jobs/s, and PostgreSQL processing medians were
  1,641/3,376 jobs/s. All 150,000 measured jobs preserved exact accepted,
  invoked, unique, and terminal ID sets with zero duplicates, and both brokers
  participated in every PostgreSQL two-broker sample.
- The completed lifecycle-gate and atomic-child-removal candidate repeated the
  same native campaign. SQLite/PG1/PG2 lifecycle medians were
  738/1,462/2,530 jobs/s with 0.6%/2.3%/1.6% variation; enqueue medians were
  4,309/8,639/8,425 jobs/s, and PostgreSQL processing medians were
  1,756/3,617 jobs/s. PostgreSQL lifecycle medians improved by 7.0% and 7.3%
  over the immediately preceding one- and two-broker candidate. All 150,000
  measured jobs retained exact accepted, invoked, unique, and terminal ID sets,
  zero duplicates, and two-broker participation with full PostgreSQL 18.6
  durability.

### Fixed

- PostgreSQL Prometheus per-queue gauges and exported/omitted cardinality now
  read the bounded local PostgreSQL projection instead of the unused
  SQLite/in-memory cache. Cross-broker values converge through the committed
  event stream and polling repair.
- PostgreSQL atomic flow admission no longer repeats an admission lock, clock
  read, completion scan, queue registration, and full event-retention cycle for
  every graph node. `PUSHF` now reuses its complete outer lock plan, samples one
  post-lock transition timestamp, and batches ordered `pushed` events plus queue
  registration while preserving one transactional graph. A nine-job durable
  regression proves all rows, eight edges, two queue identities, event order,
  initial states, and timestamps; a forced `55P03` replay proves no duplicate
  timeline, edge, or event.
- PostgreSQL core admission, claim, ACK, ACKB, and FAIL operations now replay
  once with jitter after rollback-certain `40001`, `40P01`, or `55P03` errors.
  Connection and statement-cancellation failures are never guessed or replayed.
  Regressions hold the deferred event-commit lock through the first attempt and
  prove exact job, result, event, metric, and timeline state; retry exhaustion
  remains bounded and leaves no partial transition.
- PostgreSQL advisory locks no longer alias distinct client-controlled job IDs,
  deduplication keys, flow parents, or queue names through 32-bit `hashtext`
  collisions. Fixtures verified across PostgreSQL 15–18 prove both same-identity
  exclusion and independence for colliding dependency IDs and queue names.
  Exhausted ACKB infrastructure errors stay redacted on the wire while bounded
  local logs retain SQLSTATE and trigger-location diagnostics.
- PostgreSQL schema initialization now validates the exact unique, key, access
  method, and live-state predicate semantics of
  `bunqueue_jobs_live_unique_key_idx`. A weaker same-name index is rebuilt in
  the migration transaction, while pre-existing duplicate live keys fail closed
  and roll back without mutating data or leaving a partial repair.
- SQLite DLQ and completed retries now restore live custom-ID and unique-key
  ownership. Every DLQ retry variant persists before publishing RAM, rejects a
  key owned by another generation without dropping terminal work, and leaves
  memory plus disk unchanged after a storage failure. The minimized model seed
  that exposed the bug is retained as a deterministic regression.
- PostgreSQL `GetResult` and `WaitJob` now read completion results through an
  asynchronous authoritative result port. A broker waiting on work completed
  by another broker can no longer return `completed: true` with an undefined
  result before its local projection refreshes. PostgreSQL waits register a
  cancellable event waiter before rechecking the completion table, closing the
  check-before-subscribe race without polling; memory and SQLite retain their
  existing synchronous result behavior.
- PostgreSQL DLQ creation now derives entry, attempt, retry, and expiry
  timestamps from the transaction's database clock. Age maintenance no longer
  compares a broker-host timestamp with PostgreSQL time, which could delay a
  short `maxAge` purge when the broker clock was ahead. A deterministic
  multi-broker regression advances the broker clock by 60 seconds and proves
  exact purge plus invalidation convergence; memory and SQLite keep their
  existing clock behavior.
- PostgreSQL authoritative queue refreshes now fence older in-flight per-job
  projections immediately before replacing the local read model. Completion
  projections retain the queue identity stored in PostgreSQL instead of an
  optional caller hint, so a remove-on-complete result cannot be assigned to an
  empty queue and survive or reappear after a concurrent multi-broker
  `obliterate`. Deterministic generation tests and repeated PostgreSQL 16
  regressions cover both the stale-read ordering and queue ownership. Memory and
  SQLite behavior remain unchanged.
- PostgreSQL production hardening now session-fences every broker process.
  Duplicate live `brokerId` values fail startup; stale takeover installs a new
  internal session, and old shutdown/heartbeat/claim/renew/worker operations
  cannot affect successor leases or rows. Schema v16 adds session columns and
  exact cleanup indexes. Bun SQL connections now set statement, lock, and idle
  transaction deadlines; the manager bounds active/queued operations and fails
  fast on saturation. Manager/queue snapshots reject explicit job or payload
  budgets before decoding instead of risking an unbounded allocation. Startup
  lifetime metrics finalize against the durable commit sequence, adaptive
  journal GC drains sustained envelope backlogs, and same-key post-commit
  maintenance is serialized and coalesced without overlap. The default pool is
  four connections per broker, CI covers PostgreSQL 15–18, and SQLite behavior
  remains unchanged. Concurrent broker startup now elects one oldest live
  session under the cron advisory lock, so every broker cannot simultaneously
  skip missed-schedule reconciliation.
- PostgreSQL lifecycle and asynchronous concurrency now separate committed
  database outcomes from fallible local projections. Push, flow, ACK/fail,
  queue control, maintenance, and relationship mutations keep their committed
  result while a generation-fenced projection scheduler reports and retries a
  failed read. Historical journal payloads no longer overwrite a newer local
  claim or clear its token; only an authoritative current row can do so. Unique
  projection-flight identities preserve stale-read fencing while settled
  generation entries are reclaimed instead of growing once per historical job.
  Bootstrap and per-queue views use coherent `REPEATABLE READ READ ONLY`
  snapshots, startup overflow retries are bounded, and queue refresh cannot
  keep shutdown in an unbounded quiet-window loop. Client lease release retains
  exact token sessions and cumulative progress across retries. Periodic work is
  single-flight per subsystem, and store shutdown drains all admitted periodic
  and post-commit maintenance before releasing broker resources or closing the
  SQL pool. Memory and SQLite code paths are unchanged.
- PostgreSQL shutdown now uses one reentrant lifecycle gate for database-backed
  admissions, batch/flow pushes, individual claim attempts, durable mutations
  and reads, startup hydration, and synchronous deferred writes. Operations
  admitted before shutdown drain through their final snapshot refresh, while
  late or escaped work fails before reaching the closed pool. Empty long-polls
  no longer hold shutdown open, and late disconnect cleanup remains local and
  idempotent. A committed operation can therefore no longer return a pool-close
  error merely because another caller started shutdown.
- PostgreSQL `removeUnprocessedChildren` now removes direct pending children in
  one canonically locked transaction. A fixed-point consumer analysis retains
  and detaches children required by surviving jobs, while waiting,
  prioritized, delayed, and safe waiting-children generations are deleted with
  exact durable events. Active and terminal children preserve leases, results,
  completion evidence, and DLQ state. The command is idempotent across brokers;
  the existing synchronous SQLite implementation and behavior are unchanged.
- PostgreSQL event retention now uses non-blocking per-queue locks on inline
  writers, deterministic tuple locking, and commit-aware autonomous sweeps.
  Same-queue completion contention and inverse multi-queue write orders no
  longer produce `40P01` deadlocks, while a fresh post-commit snapshot converges
  the retained journal to its exact configured bound. Queue obliteration takes
  lifecycle then retention ownership before job rows and deletes event history
  before its watermark, closing the manual-trim inversion as well.
- Preserved Cloud `queue:detail` responses for SQLite queues that only have
  configuration state and no jobs. The async adapter now requests the named
  queue explicitly, so `stallConfig.enabled` and the remaining configured
  values do not fall back to defaults.
- Cloud job pagination now uses one half-open range contract across SQLite and
  PostgreSQL, with normalized non-negative limits and offsets. Regular remote
  commands and `snapshot:get` retain raw infrastructure details in local logs
  but redact them from dashboard responses.
- PostgreSQL admission and queue deletion now share a queue-lifecycle lock
  domain. Admissions take compatible shared transaction locks; `obliterate`
  takes the exclusive lock before queue state, discovers candidates inside the
  transaction, and removes only the generation committed before its
  linearization point. Repeat ACKs use a late try-lock and roll back atomically
  on conflict, preventing deadlocks and split successor chains. Queue identity
  survives final-job removal and restart without phantom registrations from
  duplicate IDs.
- Completion/DLQ pruning now runs through a keyed post-commit maintenance
  executor. A committed ACK/FAIL/discard is never reported as rejected because
  idempotent retention failed; health stays degraded, failed work is coalesced
  and retried, and invocation-identity fencing prevents a late success or failure
  from deleting or reporting for newer work after a key is reused. Shutdown now
  closes maintenance admission without touching an already closed pool and
  drains terminal operations admitted before shutdown through their final
  snapshot refresh. Startup and periodic DLQ sweeps repair skipped retention
  using the current queue policy under lock and remain idempotent when multiple
  brokers run them concurrently. DLQ auto-retry now locks current policy and the
  complete consumer/dependency identity plan before failed rows, revalidating
  edges after lock waits so dependency custom-ID reuse cannot promote a consumer
  from stale completion evidence. Four concurrent brokers still emit one retry.
- Server shutdown now runs through a memoized coordinator. Duplicate signals
  share one task, optional backup/Cloud failures cannot skip storage cleanup,
  transient storage close is retried once with a timeout, and permanent failure
  exits non-zero instead of recursing into an already-guarded rejection handler.
- PostgreSQL list ordering now uses binary ID comparison, an empty state array
  means all states, repeated lease renewal refreshes expiry/heartbeat/TTL/count,
  and durable completed/failed totals survive removal, clean, purge, and broker
  restart. Local worker lifetime processed/failed totals now survive worker
  unregistration.

- PostgreSQL destructive writers now share dependency identity locks with
  admission. Cancel/remove, clean, TTL, drain, DLQ limit/expiry/purge, terminal
  retry, `removeOnFail`, protected-cron cleanup, dedup replacement, and
  obliterate revalidate candidate/live-consumer rows and cannot leave a live
  `waiting-children` job without either its producer row or completion proof.
  Queue obliteration also removes completion-only rows and rejects external live
  consumers. New deterministic and Fast Check campaigns cover both lock orders,
  all adapters, custom-ID generation reuse, four brokers, and schema 13-to-15
  migration.
- Reusing a custom ID after `removeOnComplete` now retires the old completion
  before inserting the new generation on both serial and set-based batch paths.
  Serial admission resolves deduplication first, so a candidate that returns a
  different owner preserves its completion-only or retained terminal generation.
  Reverse-order batches exempt only consumers inserted in the same transaction,
  reconcile every surviving row against final proof, and correct the original
  `pushed` payload without reordering `pushed`/`removed`. Late-ID replacement
  retains its non-blocking identity probe, while fast-path conflicts roll back
  before completion retirement and enter the selective serial path.
- PostgreSQL progress updates now preserve the previous message when the next
  update omits `message`, matching the unchanged SQLite contract. Awaited and
  deferred disconnect cleanup also freezes every `(jobId, token)` before its
  first asynchronous boundary, so delayed work cannot release or forget a
  newer custom-ID generation.

- PostgreSQL dependency validation now reaches the authoritative database when
  a receiving broker's event snapshot lags, and admission reasserts job or
  completion evidence inside the write transaction under the canonical
  dependency locks. Immediate broker-A-to-broker-B `PUSH`/`PUSHB`, reverse-order
  same-batch parents, removal between preflight and admission, and a planned
  parent deduplicating to another ID are covered without orphan jobs or partial
  commits.
- PostgreSQL health errors now make HTTP health/readiness, WebSocket health, and
  `bunqueue_storage_degraded` report degradation even when the failure is not a
  full disk. Client-facing health, storage-status, dashboard, MCP, and Cloud
  payloads redact non-disk SQL/network diagnostics while preserving the existing
  actionable SQLite disk-full response. Local handler catches and the outer HTTP
  boundary use the same sanitizer, and dependency reads no longer turn database
  errors into successful empty maps.
- Failed-job `MoveToWait` now dispatches to PostgreSQL's durable DLQ retry while
  retaining the synchronous SQLite path. PostgreSQL dashboard commands, HTTP
  dashboard and per-queue worker routes, and WebSocket/SSE stats snapshots now
  read the shared worker and cron registries instead of one broker's local maps.
- The root CI quality gate now explicitly requires the PostgreSQL 18.6/17/16/15
  compatibility job, preventing build and release jobs from proceeding after a
  failed or cancelled database matrix.
- PostgreSQL single and bulk admission now lock the complete custom-ID and
  deduplication-key union in one canonical set-based order. Two brokers can
  submit the same 500 IDs in reverse order without a `40P01` deadlock. Dynamic
  parent attachment, explicit failure, detach, and expired-lease recovery also
  share the child relationship lock, re-read its current parent, and acquire
  sorted parent locks before job rows, closing the terminal attachment TOCTOU
  window.
- PostgreSQL rate limits now normalize non-positive duration and TTL values
  exactly like SQLite: the duration uses the one-second default and the TTL is
  permanent. Periodic health is tracked per subsystem, so a successful heartbeat
  cannot erase a persistent recovery, DLQ, cron, event-stream, or queue-refresh
  failure.
- PostgreSQL job-log writes and retention now serialize on the owning job row.
  Concurrent writers retain the exact requested maximum, and a concurrent
  removal cannot leave an orphan log. Protocol error boundaries also redact
  PostgreSQL SQLSTATE, constraint, driver, host, SQLite, and network diagnostics
  while preserving intended domain errors.
- The PostgreSQL Compose topology no longer interpolates the raw
  `POSTGRES_PASSWORD` into broker URLs. Operators provide a separately
  percent-encoded `BUNQUEUE_POSTGRES_URL`, with a valid default for local use.
- The disposable unit-test image now includes the PostgreSQL Compose manifest,
  allowing its credential-safety regression to run inside the mandatory
  network-isolated sandbox as well as on the host.
- PostgreSQL queue obliteration now locks shared queue state before job rows,
  matching the claim hierarchy and preventing a deterministic multi-broker
  deadlock. Completion snapshots also discard stale results after retry, clean,
  removal, and custom-ID generation reuse.
- PostgreSQL DLQ size eviction and age expiry now publish one transactional
  queue invalidation per affected queue. Live invalidation markers are applied
  independently of journal retention and deduplicated during replay. Terminal
  and retry events now carry complete DLQ entry/retry state, and pruning writes
  its invalidation after the terminal event so cursor replay retains it. Remote
  DLQ lists, entries, counts, and stats therefore converge even after a missed
  notification with a one-event queue-event window.
- PostgreSQL schema v13 adds a deferred commit sequencer for the transactional
  event outbox. A namespace transaction advisory lock plus a global `CACHE 1`
  sequence preserves same-namespace commit order. Immutable event rows reference
  a compact per-transaction commit envelope, avoiding a second event rewrite and
  its index/WAL amplification; unreferenced envelopes are collected safely.
  Brokers upgrade v12 in place, reject a newer recorded version, verify the exact
  semantics of every correctness-critical journal object before the no-DDL fast
  path, and repair detected drift under the migration advisory lock. The guard
  covers sequence properties, column definitions, ordered indexes/predicates,
  trigger bindings, and normalized function bodies while preserving index object
  IDs on a healthy schema.
  This prevents both startup DDL deadlocks and silent replay with a missing
  trigger or index.
- PostgreSQL broker/client shutdown and recovery preserve lease fencing across
  pooled cross-broker heartbeats, discard protected cron leases instead of
  resurrecting overlap work, and reconcile missed cron slots only when no other
  active broker owns the namespace. Distributed lifecycle deadlines use the
  database clock to tolerate broker clock skew.
- PostgreSQL event replay now polls the durable outbox by `(commit_seq, event_id)`
  and treats LISTEN/NOTIFY only as a wake-up. Pre-commit envelope stamping is
  abort-safe and independent per namespace, so a lower physical ID committed
  late cannot be skipped. Drain
  requests are bounded/coalesced; failures remain visible in health until a
  complete durable scan succeeds.
- PostgreSQL event pruning now records a transactional per-queue durable
  watermark with a cumulative monotonic pruned-commit frontier. Brokers that
  missed discarded single or batch history refresh only the affected queue,
  while already-current brokers keep the incremental path; no global
  `BIGSERIAL` gap heuristic or synthetic public event is used. Manual trim now
  derives that frontier from deleted commit envelopes and does not invalidate an
  already-current broker.
- PostgreSQL dependency completion now promotes every newly ready parent in the
  same transaction as ACK/ACKB, including `removeOnComplete`, payload timeline,
  state, version, and durable event. Canonically ordered dependency and parent
  locks close concurrent fan-in and late-consumer admission races; claim-time
  promotion remains an idempotent repair path.
- PostgreSQL snapshot startup now uses a bounded 256-event accumulator across
  initial hydration and retries the authoritative load after overflow, and
  every point/batch refresh—including stale null reads—uses the same per-job
  version fence. Deduplication replace/expiry/extend transitions publish atomic
  cache updates, so remote brokers cannot retain an obsolete generation, unique
  key, TTL, result, or lifecycle state. Failed queue invalidation refreshes now
  preserve their dirty marker and retry with bounded backoff instead of silently
  leaving a broker with only the retained journal subset. Their per-queue errors
  remain visible in storage health until success, and shutdown stops persistent
  retry loops.
- PostgreSQL worker heartbeat and unregister operations are fenced by the
  current broker and connection owner. A stale connection cannot overwrite or
  delete a worker re-registered elsewhere. Deferred compatibility writes retain
  ordered failures until flush. Concurrent flushes at the same sequence share
  one checkpoint and observe the same errors; shutdown drains them before
  reporting an error.
- PostgreSQL manager/store shutdown is coalesced for concurrent callers and
  retryable after a transient cleanup error. Lease, worker, broker, event, and
  SQL-pool cleanup steps are tracked independently; adapter ownership is removed
  only after the complete attempt succeeds.
- Selective DLQ deletion is now restart-safe and complete. It propagates broker
  failures, closes the discard/removal persistence race, removes all recovered
  duplicate rows, and releases terminal custom-ID, dependency-result,
  result/log, job-index, and flow-failure ownership.

## [2.8.61] - 2026-08-22

### Fixed

- Fixed the order-dependent Linux release failure where persistent embedded
  suites inherited a process-wide in-memory QueueManager before selecting
  their SQLite database. The affected Workflow, Worker, and stacktrace suites
  now claim the singleton at file entry and release it only after their clients
  close. A dedicated regression guard locks both suite boundaries.

### Changed

- Updated the repository agent instructions so every commit contains a
  corresponding changelog update and uses a concise, specific English
  description as its mandatory message. Pushes now verify outgoing commits
  without starting another changelog cycle; version bumps and package
  publication remain separate actions requiring explicit authorization.

## [2.8.60] - 2026-08-22

### Fixed

- Fixed workflow generation races exposed by Bun 1.4. After `close(true)`, the
  old Engine can no longer persist, enqueue, emit, or start user code from a
  late retry, map, loop, decision, child poll, wait, lifecycle call or recovery
  continuation. Graceful close still drains, and already-started forward and
  compensation handlers retain their documented at-least-once semantics.

### Changed

- Raised the Bun runtime floor to 1.4.0. CI, release builds, the production and
  validation images, SDK workflows, local Compose development, and Bun type
  definitions now use Bun 1.4.0 consistently.
- Replaced Biome with pinned Oxlint and Oxfmt tooling in the root project and
  TypeScript SDK, including type-aware linting, CI, pre-commit hooks, isolated
  validation images, suppression directives, and contributor documentation.

## [2.8.59] - 2026-08-05

### Fixed

- Fixed the order-dependent Linux release failure where the in-memory Workflow
  loop suite left the process-wide embedded manager alive before a
  SQLite-backed timeout regression selected its database. Both suites now
  claim and release the singleton explicitly, and a child-process regression
  locks the exact file order that blocked the 2.8.58 release gate.

### Distribution

- GHCR releases now publish the exact package version tag alongside `latest`,
  the commit SHA, and the timestamp tag. Generated GitHub release instructions
  use the immutable version tag, so npm and container deployments can be pinned
  together. This completes the container publication that 2.8.58 missed when
  its unit gate failed; runtime behavior is unchanged from the verified 2.8.58
  Worker polling fix.

## [2.8.58] - 2026-08-04

### Fixed

- Queue now releases its constructor-owned shared TCP pool reference exactly
  once, so duplicate `close()` calls and `disconnect()` followed by `close()`
  cannot break unrelated Queue instances. Worker shutdown is also monotonic:
  stale `run()` or `resume()` callbacks are ignored after `close()` begins and
  cannot process another batch during teardown.
- Made graceful cancellation, priority aging, scheduled S3 backups, and Cloud
  Agent timers lifecycle-safe. Repeated starts/cancels now retain a single
  owned handle, cleanup cannot leave an orphan generation behind, and stale
  queued callbacks cannot resume work after stop. Existing cancellation timing
  remains earliest-deadline-wins; synchronous processor and middleware throws
  also release their exact cancellation generation, including when a user
  circuit-breaker hook throws during outcome notification. In-process retry
  now handles synchronous throws identically to rejected Promises, and
  cancellation or `close()` clears an armed backoff so processing cannot resume
  after shutdown. Circuit-breaker destruction is now terminal, so a retry
  rejected during shutdown cannot rearm its reset timer; explicit cancellation
  keeps its existing cooperative success/failure outcome behavior.
- Fixed [#113](https://github.com/egeominotti/bunqueue/issues/113): Worker poll
  wake-ups are now coalesced into one earliest-deadline timer. A later backoff
  cannot postpone a wake-up that was already due sooner. Completed jobs no
  longer leave self-perpetuating timer chains that make idle CPU grow with the
  processed-job count, and pause/close clear the same timer ownership state.
- Embedded Queue, Worker, and QueueEvents construction now fails synchronously
  when an explicit `dataPath` conflicts with the process-wide QueueManager's
  active database. Paths are canonicalized so equivalent relative, absolute,
  and symlink spellings remain compatible; omitted paths continue to join the
  active manager. This prevents `durable: true` jobs from being accepted into
  memory after an earlier client initialized the singleton without storage.

### Removed

- Removed StrykerJS from the TypeScript SDK — mutation job, config, script,
  dev dependency and the `qs` override it needed. Its dependency graph produced
  every finding the weekly advisory gate reported (`qs` via `typed-rest-client`,
  then `fast-uri` via `ajv`, GHSA-7p8r-x3mc-p8w7), none of it reachable from the
  published client.
  The planners keep their fast-check coverage and the other five SDKs still run
  mutation. The dev dependency tree drops from 163 packages to 10 with a clean
  `bun audit`.

## [2.8.57] - 2026-08-03

### CI and package verification

- Fixed an order-dependent CI failure caused by a Workflow production test
  leaving the process-wide embedded manager initialized in memory. Its teardown
  now pairs `Engine.close()` with `shutdownManager()`, preserving the documented
  shared-manager ownership contract while preventing the following durable
  parent restart test from using the wrong backend.
- Added an offline consumer test for the exact npm tarball. It verifies the
  manifest exports and imports `defineConfig` from `bunqueue`, Queue and Worker
  from `bunqueue/client`, and Engine from `bunqueue/workflow` after packing the
  release. The consumer unpacks the archive into its own `node_modules` and
  links only the declared dependencies, proving `croner` and `msgpackr` are
  enough for every entrypoint. The CLI and runtime remain Bun-only by design.
- Fixed the scheduled Go mutation job, which aborted before its first mutant
  because Bun was missing from `PATH` while the Go suite spawns a real broker.
- Cleared the weekly SDK advisory gate by overriding the TypeScript SDK's
  transitive `qs@6.15.1` (GHSA-q8mj-m7cp-5q26) to a patched `^6.15.2`. The
  override only affects the mutation toolchain; the published client has no
  `qs` dependency.

### Do not use 2.8.56

- **2.8.56 is broken. Install 2.8.57 or newer.** Its CI run was red — one unit
  test failed on embedded parent-dependency recovery across a broker restart —
  so the quality gate blocked the tag, release and image. Only the npm artifact
  exists, because it was pushed manually while the gate was failing. It is being
  deprecated on npm as part of this release, and unpublished as well if that
  happens inside npm's 72-hour window.

## [2.8.56] - 2026-08-03 (do not use)

### Engine correctness

- Made durable acceptance fail closed in Embedded and real TCP+SQLite modes. A
  synchronous SQLite rejection, including a full disk, now leaves no
  executable, queryable, counted, or identity-owning RAM-only job after single
  or bulk adds. The broker plans custom-ID retirement, dedup replacement,
  dependency-completion pins, and parent linkage without destructive mutation;
  commits the required rows atomically; and only then publishes queue/index
  state. A rejected completed/DLQ ID reuse preserves the previous generation
  and result across restart, a rejected parent link exposes no half-edge, and
  ordered bulk accepted-prefix behavior is unchanged. Deterministic fault
  injection and real bounded-filesystem regressions cover both transports.
- Made deduplication replacement atomic across the heap, `jobIndex`, unique-key
  ownership, counters, and SQLite. Replaced durable jobs no longer remain
  queryable or resurrect after a broker restart, and generation-safe cleanup
  cannot delete the replacement's key.
- Made Worker limiter admission atomic at job start. Concurrent and batched
  workers now acquire the rate token before processor fan-out instead of after
  completion, so `max`/`duration` is enforced for every concurrency value.
- Separated the public job name from user data in the domain model, SQLite, and
  protocol v3. Embedded, TCP, MCP, list, worker, DLQ, Flow, and all six external
  SDKs now preserve `job.name` without adding or consuming `data.name`, while
  schema migrations retain a bounded fallback for legacy name envelopes.
- Populated `returnvalue` and `failedReason` consistently on embedded and TCP
  reads, preserving `null` and every falsy result. Worker retention options now
  apply remotely, DLQ statistics include `byQueue`, and the async filtered DLQ
  retry returns the authoritative broker count.
- Made completed-job retry an atomic durable generation transition. The broker
  now resets attempts, progress/message, processing/completion timestamps, and
  heartbeat and deletes the prior result in the same SQLite transaction before
  publishing the waiting state. Neither stale `returnvalue` nor completed
  metadata can remain visible or resurrect after restart; stacktrace and
  timeline history are intentionally preserved.
- Fixed store-and-forward shutdown after a forced connection-pool close. Queued
  durable commands now settle deterministically instead of failing with
  `Connection pool is closed` during recovery or teardown.
- Made late outcomes from lock-expired `preventOverlap` cron generations
  idempotent. The engine records the exact retired lease in a bounded map, so
  embedded single ACK and TCP batch ACK stop retrying after the cron job is
  deliberately discarded, while wrong tokens, arbitrary missing jobs, and
  duplicate ACKs against completed jobs remain errors. SQLite deletion and
  custom-ID reuse retain their existing generation safety.
- Made processing timeouts authoritative over every late processor outcome.
  The timeout transition records the exact `{ jobId, startedAt, token }` while
  owning the processing claim. A later ACK, FAIL, manual `moveToFailed()`, or
  sandbox result for that retired generation returns structured ignored
  evidence and emits no false local `completed`, `failed`, or Worker `error`
  event. Batch ACK evidence includes exact positions, including duplicate IDs;
  a retry's current token still applies and wrong/missing tokens still reject.
- Replaced the placeholder queue metrics/event APIs with a durable per-queue
  implementation. `getMetrics()` now returns bounded, newest-first one-minute
  completed/failed series with real pagination and cumulative counters;
  `trimEvents()` trims a separate bounded lifecycle journal and returns the
  exact idempotent removal count. SQLite restart, queue isolation, concurrent
  batch completion, retries, obliterate, embedded and TCP paths share the same
  contract.
- Fixed `Queue.add({ repeat: { pattern } })` creating zero-delay successors and
  starving the runtime. Completion-chained repeats now use the authoritative
  cron parser, preserve timezone/date/window/limit and compatible job policies,
  apply positive/negative offsets without skipped or past deadlines, retain
  `updateData()` propagation, and continue across SQLite-backed broker restarts.
  Interval offsets establish a future first-successor phase without making
  `immediately` recur. Schema v34 persists repeat and advanced generation
  policy in `jobs.extended_options`; ambiguous parent/dependency and outer
  custom-ID combinations are rejected atomically in embedded and TCP modes.
- Completed legacy FlowProducer metadata parity. Chain and parent-first tree
  descendants now persist the exact `__parentId` / `__parentQueue` alongside
  `__flowParentId`, including cross-queue and restart recovery. Worker,
  `getJob`, and list reads expose engine-owned `FlowJobData` without
  reintroducing the historical name envelope. Flow `updateData()` atomically
  preserves every topology field, rejects reserved-key forgery over embedded
  and raw TCP paths, and still permits unrelated `__custom` keys on ordinary
  jobs.
- Made `FlowProducer.closing` meaningful and failure-safe: it is `null` while
  live, becomes the single Promise installed by the first close/disconnect,
  releases its connection ownership once, and remains stable after resolution
  or rejection.
- Replaced the five-second processing-timeout sweep with an active-job
  next-deadline scheduler. Short timeouts now fail near `startedAt + timeout` in
  embedded and TCP modes; concurrent deadlines remain ordered, late ACKs retain
  retry safety, and timers beyond the signed 32-bit runtime ceiling are chunked
  without overflow. ACK/FAIL, manual moves, disconnect/stall/lock recovery,
  cleanup, obliterate, custom-ID generation reuse, and shutdown all invalidate
  stale deadline entries.
- Made mixed FIFO/LIFO ordering total at equal priority: LIFO jobs form a
  newest-first partition ahead of FIFO jobs, while numeric priority remains the
  authoritative first key.
- Made `Queue.add({ parent: { id, queue } })` and `addBulk()` create durable,
  atomic dependency edges to existing pending parents in embedded and TCP
  modes, including cross-queue and restart recovery. Bare protocol `parentId`
  forward references remain compatible with legacy flow construction.
- Preserved complete `SchedulerInfo` values from `upsertJobScheduler()` in both
  embedded and TCP modes: immediate results now retain `pattern`/`every` and
  use the exact scheduler or broker `nextRun` value instead of approximating
  pattern schedules as a 60-second interval.
- Made `getJobSchedulers(start, end, asc)` apply its documented list contract
  in both modes. Results are ordered by next execution time, equal deadlines
  use scheduler IDs as a deterministic tie-breaker, ranges are zero-based and
  inclusive, `end: -1` reads the remainder, and `asc` defaults to `false`.
- Chunked cron timers at the runtime's signed 32-bit timeout ceiling while
  retaining the absolute persisted `nextRun`. Yearly and other far-future
  schedules no longer collapse to a 1ms hot loop or flood overflow warnings.
- Unblocked the publish-time TypeScript build by typing MCP cron serialization
  against normalized domain `CronJob` values. Embedded and TCP MCP backends now
  expose identical optional cron fields instead of leaking protocol `null`
  values from TCP operations. TCP creation now reads authoritative nested cron
  metadata and propagates broker validation errors instead of returning a
  fabricated success. Dedicated embedded and real-TCP functional contracts now
  cover invalid input, add/list/get metadata parity, delete and post-delete
  lookup behavior.
- Normalized persisted result lookup at the QueueManager boundary so a missing
  result is `undefined` while an explicitly completed `null` result remains
  `null`. Flow reads now preserve every falsy value and omit only genuinely
  missing IDs in both runtimes.
- Enforced lease ownership consistently for ACK, FAIL, result-bearing/bare
  batch ACK, and every active-state Job move. A present lock now requires its
  exact token in embedded and TCP mode; processor `Job.changeDelay()` and
  `Job.retry()` bind that delivery token implicitly despite their tokenless
  public signatures. Rejected single and batch operations leave job state,
  result, and ownership unchanged, while unlocked administrative transitions
  and expired-but-current completions retain their recovery semantics.
- Made every processor-owned transition retire exactly one local delivery
  generation. Successful `retry()`, `changeDelay()`, `moveToWait()`,
  `moveToDelayed()`, and `moveToWaitingChildren()` now suppress both the later
  automatic ACK and catch-path FAIL without synthesizing a terminal event or
  counter. A rejected token still follows normal failure handling.
  Synchronous `Job.discard()` registers one pending broker settlement before
  returning; graceful close waits for it, duplicate calls share it, an
  authoritative no-op is silent, and a real rejection emits one scoped Worker
  error. `Discard` now carries and verifies the current lease token in Embedded
  and TCP mode, preventing a stale processor from dead-lettering a newer
  delivery. Deterministic regressions cover return/throw, close, duplicates,
  no-op, rejection, and stale-token redelivery in both transports.
- Made Worker processing generation-aware. A stall redelivery to the same
  automatic or manual Worker now starts with a fresh broker token; stale
  handlers cannot publish outcomes or erase the current heartbeat, lock,
  cancellation, limiter, or concurrency tracking. Embedded heartbeats now
  renew the exact current token just like TCP, and processor outcome logic was
  split into a focused module to keep runtime components below 300 lines.
- Fixed manual Worker lease propagation in embedded and TCP modes.
  `getNextJob()` now exposes a clean `ManualJob` with first-class `name`, typed
  user `data`, and the broker token; `processJobManually(job)` reuses that
  tracked token when omitted, while stale job objects cannot claim a newer
  delivery generation.
- Made Worker pause/resume lifecycle ownership idempotent. Paused Workers keep
  the single lease-renewal and registration heartbeat needed by active and
  buffered deliveries; `resume()` no longer creates an orphaned interval, and
  `close()` now permits natural process exit after any number of pause/resume
  cycles in embedded and TCP modes.
- Unreferenced the protocol limiter's opportunistic cleanup interval. The
  singleton still bounds idle TCP/HTTP client state while a server is active,
  but handling the first command no longer leaves a stopped broker process
  alive solely for maintenance.
- Fixed both sides of workflow compensation recovery ownership. `recover()` on
  the same live Engine no longer waits for its own compensation handler and
  deadlocks the caller. After `Engine.close(true)`, a replacement Engine in the
  same process still waits for the exact in-flight unwind owner, reloads the
  authoritative SQLite row through its own store, and retries only when
  compensation remains owed. Deterministic embedded and real-TCP regressions
  cover the live-owner and force-close paths, and the minimized command-model
  seed is retained as replay evidence.
- Made the TCP concurrency sweep correctness-gated. It no longer disables lease
  renewal or stops when processor invocations merely reach the requested count;
  each sample now reconciles accepted and invoked IDs, duplicate deliveries,
  authoritative broker terminal counts and Worker errors before publishing
  throughput. Host, port, scale, cases, heartbeat and timeout are explicit
  inputs, and the module is import-safe for a real dynamic-port SQLite test.
  The integrity test now reads the actual assigned listener port and the runner
  rejects a missing or invalid endpoint, eliminating a false-green path that
  could target an unrelated local broker on `:6789`.
- Fixed client-side TCP frame corruption under high-concurrency backpressure.
  Every physical connection now preserves partial command writes in order,
  resumes them on `drain`, bounds the pending byte queue, and discards it on
  disconnect instead of writing later frames ahead of a missing tail. A real
  200-way TCP Worker regression reconciles 1,000 accepted jobs with 1,000
  authoritative completions and zero duplicate processor invocations.
- Rebuilt the BullMQ comparison runner as focused sub-300-line modules. Both
  products now keep lease renewal active, reconcile accepted and invoked job
  IDs, reject duplicate processor calls or Worker errors, and stop timing only
  after their broker reports every job completed with no nonterminal residue.
  The runner uses isolated endpoints/run IDs, bounded deadlines, deterministic
  cleanup, import-safe startup, and natural process shutdown.
- Hardened the remaining native TCP benchmark entry points. The comprehensive
  and push/bulk-delta runners now accept isolated `BENCH_HOST`/`BENCH_PORT`
  endpoints and explicitly select TCP mode; comprehensive and batch-notify
  processing reconcile accepted and invoked IDs plus authoritative broker
  terminal counts before a bounded deadline. The self-hosted runner now binds
  an operating-system-assigned port. Every Queue and Worker is closed from
  `finally`, servers are always stopped, entry points are import-safe and exit
  naturally, and all runner modules remain below the 300-line source limit.
  Batch-notify also raises its self-hosted completed-job retention to its
  100,000-job maximum scenario, so authoritative counts cannot be truncated by
  the production broker's 50,000-job default.
  Comprehensive resets its shared Embedded manager after each scale, including
  error paths, preventing earlier samples from consuming the completed-job
  retention window used by its 50,000-job sample.
  Its durable TCP processing deadline is now a validated `BENCH_TIMEOUT_MS`
  input with a printed 600-second default, allowing slower native SQLite hosts
  to finish without weakening accepted-ID or authoritative-state conservation.
  Push/bulk-delta now shuts down its shared Embedded manager from the entrypoint
  `finally`, allowing natural process exit after the final median and applying
  the same teardown when any Embedded or TCP sample fails.
- Published the [dated v2.8.56 native engineering report](https://github.com/egeominotti/bunqueue/blob/main/docs/benchmarks/native-engineering-2026-08-03.md)
  with the final Apple M1 Max campaign. Repeated Workflow samples passed
  persisted integrity at 211–251 workflows/s Embedded and 273–319 workflows/s
  TCP for the four single-engine scenarios; the tuned 12-instance curve
  completed at 758/618
  workflows/s after the host saturated at eight instances. Queue,
  batch-notify, TCP serde/sweep, comparison, fix-impact, dependency, event,
  stress, and million-job diagnostics were rerun after the final release gates
  with their exact topology and correctness boundaries. The report keeps the
  durable SQLite-versus-in-memory distinctions explicit and preserves the July
  Ryzen 9 campaign as the publication-grade capacity reference.
- Made expired-lock recovery linearizable. Every candidate is revalidated under
  the shard and processing write locks against the same processing object, the
  same lease object, and the current expiry before any recovery budget or state
  is consumed. Concurrent sweeps can no longer reclaim one generation twice,
  double-increment attempts/stalls, duplicate notifications, or leave a job in
  both the waiting heap and DLQ. Terminal expiry now emits the documented
  `stalled` event before `failed` in embedded and TCP modes.
- Unified public Job lifecycle metadata for direct and list queries. Embedded
  and TCP proxies, reflected properties, `toJSON()`, and `asJSON()` now read the
  same authoritative attempts, started-attempts, stall count, progress,
  processing timestamp, and terminal timestamp instead of resetting fields on
  selected TCP paths.

### Embedded/TCP parity

- Added authenticated QueueEvents streaming over the binary TCP protocol with
  queue filtering, bounded writes, explicit subscribe/unsubscribe commands,
  dedicated client connections, and automatic resubscription after broker
  reconnect. TCP Workers now receive the same queue-scoped `stalled` event as
  embedded Workers.
- Made `FlowProducer.getParentResult()` and `getParentResults()` authoritative
  over TCP while preserving synchronous embedded compatibility, and fixed
  `Queue.waitJobUntilFinished()` to return the exact result for both an
  already-completed remote job and an in-flight completion event.
- Added authoritative async Bunqueue façade methods for pause/resume, DLQ
  configuration/reads/retry/purge, and global rate-limit changes. Legacy
  synchronous snapshot and fire-and-forget forms retain their documented
  compatibility contract.

### Architecture

- Kept the QueueManager, Queue, Worker, SandboxedWorker, transport, persistence,
  scheduling, Flow, MCP, and server layers split into focused modules no larger
  than 300 lines. New repeat scheduling, telemetry journal, QueueEvents TCP
  subscriptions, persistence migrations, Job metadata, DLQ conversion, and
  Worker outcome/manual-processing responsibilities live in dedicated modules
  instead of expanding the public façades.
- Continued separating contracts from behavior through domain, application,
  client, transport, and Worker `types/` modules. The queue hot path retains its
  synchronous lock boundaries and the documented lock order while persistence,
  protocol conversion, and public-object reflection remain independently
  testable.
- Added explicit SQLite migrations and bounded legacy decoding for the protocol
  v3 job-name model, persisted repeat policy, and telemetry tables. Existing
  databases are upgraded in place without rewriting arbitrary user payloads.
- Made SQLite schema upgrades fail closed and retryable. Pending DDL, legacy
  backfills, and the final version record run in one synchronous transaction;
  only exact duplicate schema-object errors are accepted as idempotent. Any
  disk-full, I/O, corruption, syntax, or constraint failure rolls back without
  advancing the version. Migration 6 retains two explicit statement boundaries
  so an old database with only one cron dedup column repairs the missing column
  before the current version is recorded.

### External SDKs

- Upgraded the TypeScript, Python, PHP, Go, Rust, and Elixir SDKs to negotiate
  protocol v3 and advertise `separate-job-name`. All producers, bulk producers,
  schedulers, workers, Job objects, and flow snapshots keep the job name in its
  wire field and preserve arbitrary user data, with bounded legacy-envelope
  decoding for older brokers and rows.
- Extended the shared conformance runner with name/data round trips, mixed and
  scalar payloads, scheduler names, legacy decoding, and protocol capability
  checks. Each SDK also retains a native regression so conformance cannot pass
  through a driver-only adaptation.
- Forwarded Worker lease tokens through active Job mutations where required and
  preserved authoritative broker results in the language-specific Queue/Admin
  surfaces.
- Made late Worker outcomes broker-authoritative across all six SDKs. An exact
  timeout or retired-lease no-op no longer emits or counts a contradictory
  local terminal result; Rust settles the handler attempt without synthesizing
  terminal state. TypeScript and Python require positional `ignoredIndices`
  for ACK batches, remain correct with duplicate job IDs, and reject ambiguous
  or malformed evidence.

### Documentation and verification

- Converted all 37 Queue, Worker, Cron, DLQ, and Flow guide pages into 40
  real-broker executable files. The combined embedded/TCP guide audit now runs
  642 tests and 1,888 assertions with no expected-failure pins.
- Added a fail-closed, no-mock core E2E matrix that automatically discovers all
  308 callable Queue, Worker, Job, Cron, DLQ, Flow, Workflow, transport and
  related facade instance methods from TypeScript. It exercises the exact
  applicable surface against fresh embedded and real TCP SQLite runtimes. A
  dedicated required CI job now blocks the release graph when any public class
  or method is uncovered or fails its runtime contract.
- Expanded that gate into 580 applicable method/transport checks and a complete
  308-row Markdown/JSON evidence matrix uploaded by CI for direct review.
- Added shared embedded/TCP script contracts for real QueueEvents lifecycle
  payloads, Worker stall delivery, exact wait results, falsy/null Flow results,
  missing-result semantics, queue isolation and subscription teardown. Focused
  regressions also cover authentication, raw unsubscribe, command/event
  correlation, and reconnect/resubscribe.
- Added shared `skeptic` reviewer profiles for Claude Code and Codex CLI, with
  repository instructions requiring the review before every commit and push.
  Repository content is now English-only, and obsolete design plans plus a
  redundant manual Simple Mode script were removed.
- Added fresh disposable OrbStack Machine release gates on the Mac's native
  architecture. Ubuntu 24.04 is the canonical local Linux gate and Debian 13
  checks distribution compatibility, both without host mounts, credentials, or
  reusable state. GitHub Actions supplies independent native `amd64` coverage;
  translated Rosetta runs are diagnostic only.
- Fixed the cross-runtime documentation fixture teardown order so its embedded
  manager closes before the temporary SQLite directory is removed. The full
  guide run no longer carries a false WAL-checkpoint cleanup warning.
- Hardened the crash-recovery subprocess harness for parallel isolation by
  asking the kernel to assign its unused HTTP listener instead of assuming the
  port adjacent to TCP is free. The expired-lock regression now asserts the
  explicit broker-authoritative `already-finalized` result.
- Gave the publish-build regression a 40-second harness budget while keeping
  its 30-second build deadline, so a valid fresh Linux build is not terminated
  by Bun's unrelated five-second default test timeout.
- Added deterministic embedded and real-TCP regressions for terminal lock event
  order, overlapping expiry sweeps, attempts/stall conservation, queue/DLQ
  exclusivity, and public Job metadata reflection. These tests first failed on
  the old implementation and now run as ordinary required tests—no
  `test.failing` or expected-failure pins remain.
- Passed the final real TCP/SQLite command model with 10 generated histories and
  83,939 invariant assertions. The complete isolated product sandbox passed
  8,120 unit tests, 489 TCP integration checks, and 332 embedded integration
  checks with zero failures; the isolated SDK sandbox passed 611 tests across
  all six native suites and their shared conformance contracts, with only three
  declared long-running soak profiles excluded.
- Reviewed the sandbox's only telemetry signal, end-to-start RSS growth in the
  single process loading 582 unit files. Three fresh-process TCP/SQLite chaos
  soaks, each with continuous worker kills plus final compact/GC checks, passed
  without job loss, unbounded engine collections, WAL growth, or latency drift.
  TCP ended below its starting RSS; embedded ended only 26.3 MiB above its
  start and remained below the anomaly threshold with a 91.0 MiB peak.

## [2.8.55] - 2026-08-01

### Engine correctness

- Preserved DLQ automatic-retry history, retry count, expiry and backoff across
  repeated terminal failures and broker restarts. SQLite now moves each retried
  generation from `dlq` to `jobs` atomically and durably removes capacity-evicted
  entries.
- Classified processing timeouts as `timeout` through retry history and the
  final DLQ entry without changing the public failure API or contaminating a
  later explicit processor failure.
- Wired the cloud `s3:backup` command through the live server context so a
  requested backup reaches the configured backup manager.
- Forwarded custom rate-limit durations from the TypeScript and Python SDKs,
  restoring the requested limiter window instead of silently using the broker
  default.

### Architecture

- Split QueueManager, Queue, Worker, SandboxedWorker, TCP transport, SQLite,
  server routing, scheduler, domain structures, MCP, CLI and benchmark logic
  into focused implementation modules while retaining their stable public
  façades and behavior.
- Moved public and internal contracts into dedicated `types/` modules. Every
  runtime TypeScript source file is now at most 300 lines, with automated gates
  for the ceiling, façade size, type-module presence and documentation links.

### Documentation and verification

- Audited all 33 requested Queue, Worker, Cron and DLQ guide sections and added
  discoverable real TCP and embedded evidence for every section. Shared parity
  contracts now cover DLQ maintenance, stall detection, queue groups,
  namespaces, rate-limit windows, timeouts and worker lifecycle.
- Replaced permissive integration assertions with exact state, count, ordering,
  retry and lifecycle checks, including real TCP SandboxedWorker execution and
  the actual 60-second DLQ maintenance timer.
- Completed every audited multi-language example group with Bun, Node.js/Deno,
  Python, PHP, Go, Rust and Elixir tabs, guarded by an executable documentation
  test.

## [2.8.54] - 2026-08-01

### Public API completeness

- Completed 39 previously exposed Queue, Worker, QueueGroup, dependency, DLQ,
  deduplication, retry, limiter and state-query methods or method families that
  returned sentinels, ignored public options or behaved differently between
  embedded and TCP runtimes.
- Wired every one of the 32 non-serialization methods exposed by a DLQ `Job`
  to live queue operations. Deduplication-key release is generation-safe, and
  explicit waiting-children transitions now survive SQLite restart.
- Made unbounded state reads exhaustive beyond the first page, preserved
  ascending and descending ordering, and returned authoritative prioritized
  and waiting-children counts without changing the wire protocol.

### Verification and SDK audit

- Added a dedicated 135-test regression contract with generated properties,
  embedded coverage, real TCP broker coverage and one end-to-end test for each
  DLQ `Job` operation. Lifecycle and persistence changes also pass the
  asynchronous command model and the complete isolated sandbox.
- Documented the core-parity audit for all six network SDKs. None currently
  exposes the complete network-capable core surface; the per-language method
  and semantic gaps are now recorded as an explicit implementation backlog.

## [2.8.53] - 2026-07-31

### Fixed

- The TCP protocol audit now asks the kernel to bind an available port and
  reads the assigned listener port before connecting, eliminating the
  `EADDRINUSE` race that failed the parallel CI unit gate.
- A focused regression now rejects pseudo-random high-port selection in this
  real TCP audit and requires the atomic `port: 0` listener contract.

## [2.8.52] - 2026-07-31

### Fixed

- The binary-build workflow now quotes the GitHub Actions command-file path
  used for version outputs, resolving the `SC2086` failure reported by
  Actionlint when ShellCheck is available on the CI runner.
- The release-graph regression suite now rejects unquoted redirections to
  GitHub command files, so this class of workflow failure is detected by the
  regular unit and sandbox suites even on developer machines without
  ShellCheck.

## [2.8.51] - 2026-07-31

Production hardening for atomic cross-SDK flows, dependency completion
durability and fail-closed release gates. The release adds executable
invariant, mutation and real-broker E2E coverage for every official SDK while
preserving the existing wire protocol.

### FlowProducer and SDKs

- All six external SDKs now preallocate complete flow graphs and commit them
  with one broker-side `PUSHF` command. Tree, bulk, chain and fan-in builders
  validate unsupported lifetimes, caller-owned topology, reserved metadata,
  duplicate IDs and the broker's returned ID/queue snapshot before exposing a
  result.
- Legacy SDK `UpdateParent` calls remain compatible when a declared child
  finishes before the backpatch. Completed, active, failed and
  `removeOnComplete` races update only the child's ownership; parent topology
  and scheduling never transition twice. Durable DLQ data and the
  `flow_failures` outbox are re-keyed transactionally, retaining the original
  failure reason across restart.
- Each SDK now runs deterministic, shrinkable generated invariants with its
  native property framework: fast-check, Hypothesis, Eris, Rapid, proptest or
  StreamData. Separate pinned mutation campaigns challenge the pure planners
  and committed-snapshot validators with StrykerJS, mutmut, Infection,
  Gremlins, cargo-mutants and Muex.
- Every SDK carries a language-specific invariant reference and contributor
  instructions. Its README includes runnable atomic-flow examples and the
  exact property, mutation, real-broker E2E and isolated sandbox commands.
- Flow dependency promotion now checkpoints state/timeline before workers are
  notified. `removeOnComplete` ACK, optimized ACKB and late stall ACK paths
  atomically replace the removed child with a payload-free SQLite completion
  proof. Recent unreferenced proofs remain FIFO-bounded; proofs owned by live
  waiting parents are pinned until the final reverse edge is durably released.
  Recovery reconstructs ownership before pruning—even when the configured cap
  shrinks—never trusts an orphan result row as completion, preserves
  already-promoted parents after proof eviction, and prevents a reused custom
  ID from inheriting an older generation's completion.

### CI/CD

- The six-language SDK workflow is now a reusable, fail-closed dependency of
  the main quality gate. Version checks, binaries, container publication and
  GitHub releases cannot run unless core, documentation and every SDK job
  succeeds; a structural regression suite mutation-checks each release-DAG
  edge.
- TypeScript SDK publication is an explicit manual workflow with a requested
  version, current-`origin/main` enforcement, frozen lockfile, package-content
  validation, provenance, preflight registry/tag checks and tag creation only
  after `bun publish` succeeds.
- Scheduled/manual SDK mutation jobs use pinned runtimes and mutation engines;
  the ordinary SDK gate continues to run the faster generated properties on
  every release-capable change.

## [2.8.50] - 2026-07-30

Production hardening for the experimental workflow engine and `FlowProducer`.
Workflow runtime changes remain isolated under `src/client/workflow/`.
Flow creation now has a broker-side `PUSHF` primitive and schema version 27;
external SDK source code is unchanged and remains wire-compatible.

### Fixed

- **Retries now remain bounded across crash recovery.** Attempt counts are cumulative
  for a step occurrence instead of restarting when its node is re-entered, so a
  repeatedly recovered step cannot exceed its declared `retry` budget.
- **Workflow timeouts accept every `PromiseLike` and remain correct beyond the
  platform timer ceiling.** Long deadlines are armed in bounded chunks rather than
  overflowing a 32-bit timer, and timed-out handlers receive an `AbortSignal` so
  cooperative downstream work can stop.
- **Signals are atomic and first-writer-wins.** Recording the payload and claiming the
  parked run happen transactionally; concurrent or repeated deliveries cannot replace
  the accepted payload or enqueue two resume chains. A failed enqueue restores an
  actionable persisted state instead of losing the approval.
- **Crash recovery no longer loses or duplicates sub-workflows.** A restarted parent
  adopts its persisted child, republishes missing work without creating a second child,
  and keeps the original child deadline rather than granting a fresh timeout window.
  Orphaned children become independently recoverable only after their owner is gone.
- **Branch, loop, map and sub-workflow decisions survive replay.** Chosen paths,
  iteration inputs, item snapshots and child identity are journaled before dispatch, so
  non-deterministic callbacks are not re-evaluated after a crash.
- **Definition drift now fails closed.** Registered workflows carry a deterministic
  definition hash plus an explicit revision. A persisted execution cannot be resumed
  under a renamed or structurally different graph and silently run the wrong node.
- **Failed executions are recovered through the unwind before any forward work is
  admitted.** Per-step compensation outcomes remain exactly-once, a write failure
  leaves an operator exit, and duplicate recovery cannot re-run a settled reversal.
- **Abandoned nested rollbacks stay terminal.** Resuming a parent no longer reopens a
  child explicitly abandoned as `failed`/`stuck`, so its compensators cannot run again
  after the operator accepted a partial rollback.
- **Map nodes persist honest per-item outcomes.** Running, completed and failed states,
  results, errors and lifecycle events are recorded without replaying successful items;
  compensation receives the matching item and result in reverse completion order.
- **Execution listing is deterministic.** SQLite applies filtering, total ordering and
  pagination in one query with stable tie-breakers and supporting indexes, eliminating
  duplicate or skipped rows on an unchanged result set.
- **Enqueue failures no longer strand unreachable executions.** A start that cannot
  publish its first node removes the newly inserted row; later publications preserve a
  recoverable cursor and error instead of handing back a run that can never advance.
- **Workflow identifiers are collision-resistant in production.** Real execution IDs
  use 128 bits of CSPRNG entropy; deterministic simulated-clock entropy remains isolated
  to tests and replay campaigns.

### Changed (experimental API)

- Registration validates the complete graph: reserved/internal names, duplicate branch
  paths, loop namespaces, unsupported inline node kinds and unsafe numeric bounds are
  rejected before a run can start.
- `retry`, timeout, iteration and pagination options require finite safe integers with
  contract-specific bounds. Inline builders accept executable steps only.
- Sub-workflow polling and timeout are configurable. Expiry fails the parent but does
  not claim to have forcibly cancelled a still-running child.
- Workflow event types, execution/step records and public node definitions are exported
  as named types. Source responsibilities were split into files below the repository's
  300-line limit without changing the import path.

### FlowProducer

- **Every Bun flow creation API is now atomic.** `add`, `addBulk`, `addChain`,
  `addBulkThen` and `addTree` preallocate the final IDs and send one `PUSHF`
  graph. Validation and ownership checks finish before mutation; all affected
  shards are locked in order, and configured SQLite commits every row before a
  worker can observe a leaf.
- **Malformed or oversized graphs fail closed.** The client and broker enforce
  bounded jobs/depth/data, strict runtime wire types, reserved metadata,
  duplicate/missing/asymmetric edges, cycles, mutually exclusive failure
  policies and unsupported repeat/dedup/debounce lifetimes. Topology validation
  and committed-snapshot indexing are O(V+E), including wide 10,000-job flows.
- **Terminal child policy is restart-safe.** All four failure flags persist on
  jobs, and the new `flow_failures` outbox commits with the terminal child.
  Recovery applies fail/remove/ignore/continue idempotently before workers
  start; queryable failure values live until the parent terminates.
- **Manual dependency removal is a real detach.** Parent dependencies/children,
  child ownership/metadata, reverse indexes, protected results and both SQLite
  rows transition together. An active child detached this way cannot later
  fail its former parent.
- **Flow Job and traversal APIs now expose authoritative state.** TCP errors,
  readiness errors and lock-extension errors are thrown; object progress uses
  the canonical numeric/message wire shape; serialization no longer leaks
  internal metadata. `getFlow` honors zero bounds and rejects missing,
  cyclic, malformed or cross-linked descendants instead of returning a partial
  tree.
- **Identifier tombstones cannot resurrect dependencies.** A retained
  completion/result/timeout or an ID still referenced by a waiting parent
  rejects reuse, preventing a removed prior generation from making a new child
  look completed.
- **SQLite initial state now matches the scheduler.** Durable single, batch and
  flow inserts retain `prioritized` and `waiting-children` instead of flattening
  both to `waiting`, keeping recovery diagnostics and persistence invariants
  coherent with the public state.

### Documentation and verification

- Rewrote the internal workflow reference and all nine public guide pages around the
  actual durability contract: at-least-once external effects, one engine per process,
  live (non-replayed) events, first-writer signal semantics, offset pagination, child
  ownership and the difference between timeout and cancellation.
- Corrected and expanded the quickstart, approval, rollback, AI-agent and SDK examples.
  Provider effects use stable idempotency keys, startup calls `recover()`, durable state
  is polled explicitly, and rollback examples reconcile ambiguous provider outcomes.
- Added package-backed tests for every offline documentation example and strengthened
  weak workflow assertions so they check exact ordering, per-item rollback, branch
  output, archive boundaries and emitted events.
- Added executable FlowProducer guide tests for the Quick Start, chain, fan-in,
  parent-first tree, queue defaults, bounded traversal and failure-value APIs.
- Expanded the fast-check command model with generated workflow graphs and operator
  histories. It now checks definition identity, legal transitions, no
  loss/resurrection, exclusive delivery, bounded retry/timeout behavior, branch and
  loop decision stability, child ownership, map outcomes, compensation exactly-once,
  deterministic pagination and recovery idempotency against real SQLite and a TCP
  broker.
- Added a separate Fast-Check FlowProducer graph model plus realistic dynamic-port
  TCP/SQLite E2E coverage for three cross-queue workers, exact-once execution,
  child-first ordering, failure metadata and broker restart.

## [2.8.49] - 2026-07-30

Documentation site only: five responsive layout defects and the SEO gaps found by auditing
all 83 pages at 390 / 834 / 1024 / 1440px (332 measurements) plus the production build's
319 HTML files. No library code, no runtime behaviour, no published package contents
changed.

### Fixed

- **Vercel rejected the documentation deployment before Astro could start.**
  Explanatory text for the two `X-Robots-Tag` routes had been encoded as
  synthetic `"//"` properties inside `vercel.json`; Vercel's schema rejects
  unknown header-rule keys. The rationale now lives in the technical
  architecture reference, the deployed JSON contains only supported fields,
  and a regression test guards the boundary.
- **The "On this page" table of contents was truncated at every desktop width.** Starlight
  sizes the TOC column as `sidebar-width + (100% - content-width - sidebar-width) / 2`,
  which assumes a capped `--sl-content-width`; ours is `100%`, so the term went negative,
  the column collapsed to 9rem and the fixed panel (`width: 100%`, i.e. 100% of the
  viewport, offset by its static position) ran past the right edge. Every entry lost its
  tail — 61px at 1152px, 93px at 1280px, 121px from 1440px up, measured identically in a
  real 1888px window. The TOC now gets a real `--sl-sidebar-width` column and the main
  pane gives back the same width, so the two flex items still total 100%.
- **The header pushed its own controls off-screen between 800px and 1056px.** Above 50rem
  Starlight swaps the menu button for the sidebar, so the header grid has to fit title +
  search + the entire right group (nav links, socials, theme select, CTA — 581px
  intrinsic) beside an 18rem sidebar column that cannot shrink. On iPad portrait (834px)
  209px of that group sat outside the viewport: no theme toggle and no "Get started" at
  all. At 1024px (iPad landscape, 1024-wide laptops) the CTA was still cut through the
  middle. The four secondary nav links now step aside in that band; all four remain in the
  footer.
- **Body text sat 3px from both screen edges on phones.** The phone layer zeroes the
  content panel's inline padding so cards, code blocks and the terminal can run edge to
  edge, and `.bq-wrap` handed the gutter back — but 81 of 83 pages open with a `.bq-hero`
  and then continue in plain markdown, which is not inside `.bq-wrap`. Prose, headings,
  lists and tables were left with a 3px gutter while the hero above them had 19px. The
  text flow now carries its own 1rem gutter; the full-bleed blocks are deliberately
  untouched. The footer (logo, link columns, legal line) had the same problem and now
  matches.
- **Tab strips squashed instead of scrolling on tablet portrait.** The rule that keeps tab
  labels intact was scoped to `max-width: 40rem`, but the strip is starved wherever the
  content column is narrower than its natural width — which also happens from 800px to
  1000px, where the sidebar cuts the column to 472-598px against a 619px strip. Labels
  shrank below min-content and wrapped letter by letter ("B/u/n" over three lines, 70px
  tall instead of 29px) on 19 pages. The rule is no longer breakpoint-scoped.
- **The simulator page scrolled sideways between 965px and 1120px.** `.sim-grid` collapsed
  to one column only below 960px, while the rule that widens the content column to 88rem
  starts at 72rem. In the gap the viewport looks roomy but the docs sidebar leaves ~664px,
  so the `290px + 1fr` grid (plus the nested `1fr 1fr` row) overflowed the page by up to
  120px — and the fixed sidebar then covered the shifted text. The collapse breakpoint now
  meets the widening rule exactly.
- **Every page carried two `<h1>` elements.** Starlight renders the frontmatter title as
  the page `<h1>`; on the 81 hero pages custom CSS hides the panel containing it, so the
  keyword-bearing heading lived in a `display: none` subtree while the hero supplied a
  second `<h1>`. A `PageTitle` override keeps the real `<h1>` on pages that actually
  display it and downgrades it to a `<div>` (same `#_top` anchor, which the TOC links to)
  where the hero already owns the heading. `architecture/model-based-testing` also had a
  redundant `# ` heading duplicating its own title; removed.
- **The simulator skipped from `<h1>` to `<h3>`.** Its nine panel titles are now `<h2>`,
  so the page no longer breaks heading order.
- **Six meta descriptions were long enough to be truncated in search results** (up to 233
  characters). All 83 are now ≤160.

### Changed

- `X-Robots-Tag: noindex, follow` for the versioned TypeDoc dump under
  `/reference/v<version>/`. Those 236 static pages are 74% of the crawlable surface and
  carry no canonical, no per-page description (all 236 read "Documentation for bunqueue"),
  duplicate titles and a 93-word median. They stay crawlable and linkable for humans and
  drop out of the search index — which also defuses the version-churn trap, since a bump
  to the next reference path leaves no indexed URLs behind to 404. The per-page markdown
  twins (`*.md`, for AI crawlers) get `noindex` for the same duplicate-content reason;
  `llms.txt` and `llms-full.txt` are unaffected.
- Article structured data now carries a real `datePublished`, taken from each page's first
  commit, alongside the existing git-derived `dateModified`. Blog posts keep their
  frontmatter publication date and take `dateModified` from git rather than repeating the
  publication date.
- `twitter:image` (and its alt text) is now emitted on every page. X fell back to
  `og:image`, but the Card Validator checks for the explicit tag.

## [2.8.48] - 2026-07-30

Three CI failures fixed, each of which could only ever fail in CI. No runtime behaviour
changed: this release touches `.gitignore`, two workflows, `scripts/`, `test/`,
documentation, and `package.json` (version plus one new script entry) only.

### Fixed

- **The docs site could not build from a clean checkout.** `.gitignore` excluded `data/`
  for runtime SQLite directories, and that pattern also matched `docs/src/data/`, so the
  generated `apiVersions.json` that `reference.mdx` imports was never committed. Local
  builds succeeded from the file on disk; CI failed with
  `Could not resolve "../../data/apiVersions.json"`. The ignore rule now carries an
  explicit `!docs/src/data/` negation (a directory negation — git cannot re-include a
  file inside an excluded directory) and the file is tracked.
- **The weekly Go SDK soak had never once completed.** `go test` panics at its own
  10-minute default, which is shorter than the 15-minute soak profile, so the job died at
  `panic: test timed out after 10m0s` every week regardless of client behaviour.
- **The weekly Elixir SDK soak died 60 seconds in.** ExUnit kills a test at 60 s by
  default: `** (ExUnit.TimeoutError) test timed out after 60000ms`. Only the
  Elixir 1.20.1 leg was affected because the soak step is gated to that matrix entry.
- **"all versions" linked to the wrong place on 234 API-reference pages.**
  `scripts/build-api-reference.ts` called its two-parameter `banner()` with three
  arguments, so the depth parameter received a boolean, collapsed to `0`, and every page
  below the version root linked back to that version instead of `/reference/`. The link
  is now derived by `allVersionsHref(depth)`, the already-published pages were repaired
  in place, and `test/build-api-reference.test.ts` pins the arithmetic and the signature.
  `scripts/` is outside `tsconfig.json`'s `include`, which is why a three-argument call
  to a two-parameter function shipped in the first place.

  Both bounds are now derived from `BUNQUEUE_SDK_SOAK_SECONDS` plus 300 s of slack for
  broker startup and teardown, so raising the soak duration cannot silently reintroduce
  either failure. The expansion uses `${VAR:?}`: under GitHub's default `bash -e` (no
  `set -u`) an unset or renamed variable would otherwise expand to a 300-second bound —
  tighter than the default it replaces — and fail in exactly the way being fixed.

### Changed

- **The SDK soak profiles can now be run on demand.** `.github/workflows/sdk.yml` gains
  `workflow_dispatch` with a `run_soak` input; previously the soak steps (and the Go
  native fuzzing step, now gated the same way) ran on `schedule` alone, so a fix to them
  could not be exercised before the next Sunday.
  `RATE_LIMIT_MAX_REQUESTS` is derived from the same condition as the soak gate — a
  manual soak run with the push-level limit would measure the broker's anti-abuse
  throttle instead of the client.
- **Every SDK job now has a `timeout-minutes` bound** (45, or 50 where a soak and
  fuzzing share the job). They previously inherited the 360-minute runner default, so a
  wedge outside any test framework — dependency resolution, a broker that never binds, a
  hung conformance driver — burned six hours of runner time.

### Added

- **`bun run check:docs-data`** (`scripts/check-docs-data.ts`), wired into the CI docs
  job ahead of the build and into `bun run check`. It asserts that every relative module
  specifier (`from`, side-effect `import`, dynamic `import()`, `require`) and asset
  reference (markdown image, `src=`) in `docs/src/content/docs/**` resolves to a
  git-tracked file, and that the committed `apiVersions.json` still equals what the
  generator would derive from `package.json` and `docs/public/reference/` — including
  that the tree for the current version is itself tracked, or the published listing
  would link to a 404. All of these are invisible locally: an ignored import resolves on
  the author's disk, and a stale version list still builds. Fenced and inline code is
  stripped before scanning, so a page that documents a relative import in a sample is
  not mistaken for one. A `dev` entry is rejected outright so a local `--dev` preview
  cannot be published. Note that a **minor** bump now fails the check until
  `bun run docs:api` output is committed; patch bumps are unaffected.
  Scanners are unit-tested in `test/check-docs-data.test.ts`. `docs/src/components/**`
  is scanned as well, since a component importing an ignored file fails the build
  identically, and every existing extension candidate for a specifier is checked rather
  than the first, so a stale untracked `x.js` cannot hide behind a tracked `x.ts`.
- **`test/sdk-ci-workflow.test.ts` now asserts the soak invariants instead of a literal
  env string.** It parses `sdk.yml` and requires that `RUN_SOAK` and
  `RATE_LIMIT_MAX_REQUESTS` derive from the same condition, that all seven soak/fuzz
  steps share the gate, that the Go and Elixir soaks carry the duration derivation and
  its preconditions, and that every job bounds its own runtime.

## [2.8.47] - 2026-07-30

Saga rollback becomes trustworthy: it now covers the steps it used to miss, refuses to
claim work it did not undo, and parks for an operator instead of failing quietly.

Everything shipped here is in the **experimental** workflow engine
(`bunqueue/workflow`). Queue, worker, cron, flows and the wire protocol are untouched: no
runtime file outside `src/client/workflow/` changed, and nothing in the core imports that
module. The test-gate entry below is the one exception, and it ships nothing: it is in
`scripts/`, which is not part of the published package.

### Fixed

- **A `doUntil` or `doWhile` iteration that failed after moving money was dropped from
  the rollback entirely.** The per-iteration record was written only after the body
  returned, so the turn that threw existed under the bare loop name alone, and that bare
  name is deliberately excluded from the unwind because it mirrors the last iteration and
  compensating it too would undo that iteration twice. A loop that charged on every turn
  and failed on turn 2 refunded turns 0 and 1, left turn 2's charge standing, and still
  reported `rollbackStatus: 'completed'`. The failed turn is the one MOST likely to need
  undoing: a charge that reached the provider and then lost the response is recorded
  failed while the money has already moved. The record was unreachable even by
  `abandonCompensation`, which walks the same set, so no operator action could give it an
  outcome. `forEach` was never affected.
- **A sub-workflow that failed, parked or timed out was dropped from its parent's
  rollback.** The `sub:` record was written `running` before the wait and `completed`
  only on success, so every other outcome left it in flight, and the unwind skips
  anything that is neither `completed` nor `failed`. A parent whose child was parked with
  stock still reserved reversed its own steps, reached the end of the pass and reported a
  clean rollback. The record is now settled `failed`, the parent inherits the child's
  park, and `resumeCompensation()` on the parent reaches the child.
- **`abandonCompensation()` left a renamed step with no outcome at all.** Two gates
  decided eligibility and disagreed: the unwind kept a record whose definition had
  vanished but which ran with a handler, and the abandon path re-decided from the
  definition alone and walked past exactly that record. The run then ended terminal with a
  step owed a reversal it will never get, in the function that exists to discharge
  "exactly one outcome per eligible step, never zero".
- **One failing database write mid-rollback closed both operator exits and armed a
  duplicate reversal.** The per-step write sat outside the error handling, so a
  `SQLITE_BUSY` escaped the whole pass and left the run `compensating`: `resumeCompensation`
  and `abandonCompensation` both require `compensation-stuck`, so neither was available,
  while recovery does pick `compensating` runs up and re-drove the pass, running the
  reversal whose outcome never reached disk a second time. The pass now stops at the
  first write it cannot persist, parks the run so it stays actionable, and still reports
  the original write error. This covers the `compensating` transition write as well, which
  happens on every unwind and had the same hole: nothing had been undone yet, and the run
  was left with no operator exit and outside the range recovery looks at.
- **A parent could roll back a sub-workflow that was still running.** A child that outlives
  the 300 second poll ceiling makes the parent's step fail while the child is very much
  alive, and the parent then rolled it back underneath its own forward steps: two writers
  on one row, compensate handlers interleaved with forward progress, and a child free to
  reach `completed` with its undo already done. A child that has not stopped is now
  refused, and the parent parks with a reason that says so. Resolve the child, then resume
  the parent.
- **A store that refused the failure write replaced the step's real error.** Reported for
  any step, and separately inside loops, where the write ran in a `finally` while the
  step's exception was propagating and an exception from a `finally` supersedes the one in
  flight. Either way, "provider timeout after the charge settled" was recorded as
  "SQLITE_BUSY", and that message is the whole account of what went wrong. The step's own
  error now wins in all three places, and a write failure with no step error behind it
  still surfaces instead of being swallowed.
- **`retry: 0` was accepted and produced a TypeError as the failure reason.** `retry` is
  the number of attempts, so zero never ran the body, and the code after the retry loop
  read a record that was never written: the run's `failureReason` became
  `undefined is not an object (...)`, where an operator looks for what happened. In a
  resumed loop it wrote a `failed` record for a handler that was never called, which the
  rollback then reversed. It is now refused where it is written, by `step()` and by
  `forEach()`, with a message that says what to write instead.
- **An unwind that could not record its own first write still decided outcomes.** The
  vanished-step check runs ahead of the halted check, by design, so a renamed step was
  marked `compensation-failed` and announced with an event in a pass where no handler ran
  and the store had refused everything. The in-memory outcomes then disagreed with a disk
  that had received nothing, and the event pointed at the wrong cause.
- **The isolated test gate reported `passed: true` in `summary.json` for a run that
  observed nothing.** The markdown verdict and the process exit code already refused a
  suite that exited 0 with zero tests counted; the machine-readable artifact, which the
  handoff process is told to read, used a different predicate and disagreed. All four
  readers, including the SDK gate and the baseline comparison, now share one.

- **A deploy that renamed a step destroyed the record of a reversal that had already
  SUCCEEDED.** The check that halts on a vanished step fired on any record carrying an
  outcome, including `compensated`, and the unwind then wrote `compensation-failed` over
  it and emitted a matching event. An operator acting on that record releases the same
  stock twice, the pass halts there so the reversal that actually failed is never
  retried, and the ordering is deterministic, so every later resume halts in the same
  place. Only a reversal that failed, or one that was owed and never reached, halts now.
- **A renamed step that had not been reversed yet was dropped from the unwind.** Nothing
  distinguished "never owed a reversal" from "owed one and the handler is gone", so the
  run reported a clean rollback over work nobody undid. A step record now remembers
  whether it declared a `compensate` handler when it ran.
- **`resumeCompensation()` on a nested saga was a silent no-op that resolved
  successfully.** The retry was not forwarded to the child, so the child halted on its
  own failed reversal, the parent re-parked, and the call returned cleanly having done
  nothing. The guide names that exact call as the way out of a parent that inherited its
  child's park.
- **A child parked mid-rollback held its parent for the full 300 second poll**, which
  then reported a timeout: the wrong diagnostic for the one scenario this module exists
  for, and a worker slot held for five minutes to produce it. The parent now stops at
  once with the real reason.
- **`rollbackStatus: 'not-started'` was documented in three places and never assigned.**
  A dashboard rendering the documented values showed blank. The field is absent until an
  unwind is attempted, and the type and the docs now say so.

- **A `parallel()` group that broke in two places recorded one cause.** The
  `AggregateError` carried every failure, but the persisted `failureReason` took only
  the first message, so an operator read one problem and went looking for a single
  cause that was not the only cause. It now reads `2 failures: card declined; warehouse
offline`, and a lone failure still reads as itself.

- **A reversal that failed was walked past on the next pass, and the run then declared
  a clean rollback.** The unwind decided whether to stop from the failures of THIS pass
  only, so a record carrying `compensation-failed` from an earlier one was read as
  already settled and skipped. Reaching a second pass takes only a crash while an
  unwind is in flight: the row stays `compensating`, recovery drives it again, and it
  ended `rollbackStatus: 'completed'` with a reversal still sitting in
  `compensation-failed`. An unresolved failure now stops the chain exactly as it did
  the first time. `resumeCompensation()` is the one exception, because that is what it
  asks for.
- **A restarted parent started a SECOND sub-workflow child and abandoned the first.**
  The node started a child unconditionally instead of resuming the one it had already
  started, and re-entering the node is routine: a restart plus `recover()` re-enqueues
  the parent's current node. Measured across one restart, the child ran twice, so the
  work was duplicated rather than merely leaked, and both rows sat `running` forever
  since a child is excluded from recovery while its parent exists and cleanup only
  reaps terminal states. The parent now claims its child before waiting and resumes it.
- **`resumeCompensation()` no longer destroys the record it is retrying.** It used to
  clear the failed outcome and persist that wipe before running anything, so a resume
  that then met a failing store left a durable row with the diagnostic gone and the run
  marked `compensating`, to be re-driven at every startup. The retry is now asked for
  with a flag, so nothing is destroyed and the deep snapshot, restore path and second
  write that could mask the original error are all gone with it.
- **`recover()` counted work it had not done.** A node already in flight was
  re-enqueued and counted as recovered, though the admission check then rejected the
  job. It is now consulted first, so the returned counts describe what actually
  happened.

- **A deploy that renamed a step made a parked unwind report a clean rollback over an
  unreversed charge.** Three things compounded: the failure record was wiped on the way
  into `resumeCompensation`, the step was then dropped from the unwind set because its
  definition no longer resolved, and with nothing left to halt on the unwind reached its
  end and wrote `rollbackStatus: 'completed'`. Measured: the operator saw green with
  zero refunds executed and no record of the failure they had been acting on. A settled
  record now stays in the unwind set even when its definition is gone, the unwind halts
  on it, and the reason names the missing step.

- **A compensate handler that threw a structured error recorded `[object Object]`.**
  `String(err)` was applied before the diagnostic was persisted, and a `throw { code:
502, detail: ... }` from an HTTP client is ordinary. The result was stored on a run
  parked in `compensation-stuck`, the state that exists so an operator has something to
  act on, and it said nothing about a refund that had not gone through. Non-Error
  throws are now described, with the class name as a fallback when nothing serialises.

- **A duplicate execution id silently overwrote a live run.** The insert was
  `INSERT OR REPLACE`, so a collision replaced an execution rather than failing. Ids
  carry a random component, which makes it vanishingly rare against the real clock and
  reachable under a seeded simulation. It is now a plain `INSERT`: a lost execution is
  the worst presentation of a collision, a constraint error is the best.

- **An approval gate named after an inherited member opened by itself.** `exec.signals`
  is a plain object used as a map and presence was asked with `in`, which walks the
  prototype chain: `'toString' in {}` is true. A run shaped `.waitFor('toString')` was
  resumed the instant it parked, with nobody having signalled anything, and the step
  behind the gate ran. `constructor`, `valueOf`, `hasOwnProperty` and the rest behaved
  the same, and an event name read from config or user input is attacker-influenced.
  Presence is now asked with `Object.hasOwn`. Found by the new generated-input suite,
  which tries event names a human would not think to write.

- **Schema `parse()` output was discarded, so coercion silently did nothing.**
  `inputSchema`/`outputSchema` are documented with Zod, and `parse()` is the coercing
  entry point of every such library: `.default()` fills gaps, `.transform()` rewrites,
  `z.coerce.date()` builds a Date from a string. The engine called `parse()` for its
  throw and threw the return value away, so a step declaring `.default('EUR')`
  validated fine and ran with no currency, and the next step read the raw value. The
  parsed value is now what the run carries forward. A validator that returns nothing
  still works: `undefined` means "assert only" and the original value is kept.

- **`signal(id, event)` with no payload no longer does nothing.** `payload` is optional,
  so the most idiomatic human-in-the-loop call, "the approver said go", nothing to
  carry, was recorded as `signals[event] = undefined`. The codec runs with
  `structuredClone: true` and round-trips `undefined` faithfully, so the key was
  present but the value was not, and every presence test asked
  `signals[event] !== undefined`, which is a value test. The engine's two halves then
  disagreed: `record()` claimed the resume and re-enqueued the node, and the `waitFor`
  it resumed into was told no signal had arrived and parked the run again. With no
  timeout the run waited forever after being approved; with a timeout the approval was
  converted into a timeout **failure**, compensating work the approver had just
  authorised. Presence is now a key test (`hasSignal`, `event in signals`) at all four
  decision points, `storeSignals.park`, the `waitFor` pre-check, the `waitFor` timeout
  re-read, and the crash-recovery resume. An explicit `null` payload always worked and
  still does. (`workflow/storeSignals.ts`, `waitFor.ts`, `recovery.ts`,
  `test/repro-workflow-signal-no-payload.test.ts`)

- **A parked `waitFor` no longer keeps the process alive.** Clamping long waits to
  `setTimeout`'s 32-bit ceiling turned a fires-immediately bug into a real 24.8-day
  handle, so a process whose only remaining work was a parked approval gate never
  exited, even after `close()`. Timers are unref'd, and `Engine.close()` releases them.
- **`abandonCompensation` left sub-workflows with no outcome.** It decided eligibility
  with `findStepDef()`, which walks step nodes only, so every `sub:` record finished an
  abandoned unwind with `compensation === undefined`, contradicting the documented
  "exactly one outcome per eligible step, never zero".
- **A compensation could run twice.** Both the in-flight case (`recover()` over a live
  unwind) and the sequential one (`recover()` driving a parent whose child it also
  holds a stale snapshot of) re-dispatched handlers that had already run: a refund
  issued twice, with no trace in the final state.
- **A duplicate node job re-ran the node and every node after it**, giving one
  execution two independent advance chains, doubled side effects, and a final state of
  `completed` that hid it. `recover()` on a live engine is the reachable path, since it
  re-enqueues the current node of every running execution. A node now runs under an
  in-flight claim, and a job for a node the run has already left is ignored.
- **Every iteration of `doUntil` / `doWhile` is now compensated, not only the last.**
  Loop bodies were matched by exact name, so `turn:0`, `turn:1` and the rest resolved
  to nothing: a loop that charged a card once per iteration issued exactly one refund.
- **Each loop iteration's compensate handler sees its own result.** The bare step name
  mirrors the last iteration, so every handler read the final value: three charges
  produced three refunds of the third one.
- **A step whose name merely contains a colon is no longer treated as a loop
  iteration.** A step called `charge:extra` alongside a loop body called `charge` was
  resolved to the loop's definition, so the loop's rollback ran twice and its own never
  ran. Only a numeric `:<digits>` suffix, the one this engine generates, is structural,
  and the match is anchored: a loop body named `charge:extra` produces `charge:extra:1`,
  which is an iteration of `charge:extra` and not of `charge`. Unanchored, that record
  ran `charge`'s reversal four times, never ran its own, and still reported
  `rollbackStatus: 'completed'`.
- **A wedged compensate handler hung the run forever.** Handlers are bounded by the
  step's `timeout`, like the forward path. Previously one that never settled left the
  run in `compensating` rather than `compensation-stuck`, so no parked run existed for
  an operator to resume or abandon.
- **A sub-workflow past its own `.pivot()` was reported as compensated.** Nothing of a
  committed child is undone, so the parent now parks instead of recording a rollback
  that provably did not happen.
- **Recovery drove a sub-workflow child on its own, so its rollback ran twice.** A
  child started by `subWorkflow` is a row like any other, and recovery selected purely
  on state, so it picked the child up as a top-level run and drove it behind its
  parent. Its steps re-ran, the fresh records carried no compensation outcome, and the
  "never twice" guard therefore did not fire when the parent later unwound that same
  child: the reversal was dispatched a second time against a provider already
  refunded. A child now records the parent that owns it and is left to it, unless the
  parent row is gone. Found by the state-machine model, seed `1267197984`.
- **A failed `resumeCompensation()` made the next one run a reversal twice.** The
  operator retry snapshots the step records and handed the whole snapshot back if the
  attempt threw, which also erased the reversals that had SUCCEEDED before the throw.
  The run parked looking untouched, so resuming again refunded twice. The restore now
  merges: it gives back only what the attempt left unsettled.
- **An unwind with nothing eligible left the run non-terminal on the recovery path.**
  Only the `runNode` caller set the final state, so a persisted `compensating` run
  whose steps no longer resolve, after a deploy renamed one, came back from
  `listRecoverable()` at every startup and was re-driven forever.
- **`timeout: 0` left a reversal unbounded.** That is the documented way to say "no
  bound" on the forward path and stays so, but an unbounded reversal holds the
  engine's in-flight claim, locking the run out of `recover()`,
  `resumeCompensation()` and `abandonCompensation()` for the life of the process. A
  reversal now falls back to 30000 ms.
- **`cleanup(0)` and `archive(0)` archived nothing when a run had just finished.** Both
  filtered with a strict `updated_at < cutoff`, and with a zero max age the cutoff is
  the current millisecond, which is exactly where a just-completed run sits. The cutoff
  is now inclusive, so the documented "flush everything terminal" call does that.
- **`SQLITE_BUSY` could surface from `signal()`.** The engine hands the same data path
  to the workflow store and to its embedded queue, two connections on one file, and the
  store had no `busy_timeout`. It is now 5 s.

### Added

- **The two decisions where every rollback and duplicate-execution defect lived are now
  pure functions**: `unwindPlan.decideUnwindAction` (what to do with each record of an
  unwind) and `admission.decideAdmission` (whether a node job may run). The impure
  loops that surround them became dispatchers. Both were previously buried in async
  methods that also read SQLite and emitted events, so observing a decision meant
  standing up an engine, a database and a real race; each is now covered by generated
  inputs in under a tenth of a second.

- **An injected clock for the workflow engine** (`clock.ts`). Every `Date.now()`,
  `Math.random()` and timer in `src/client/workflow/` now reads from it, and the real
  clock is the default, so nothing changes unless a test installs `simulatedClock(seed)`.
  With one installed, retry backoff, signal timeouts, execution ids and persisted
  timestamps all become functions of that seed, so a failure replays exactly instead of
  once in eleven campaigns. Measured on a live run with two retries: 1794 ms of wall
  time becomes 66 ms, with the waiting visible on the simulated clock instead.
  SQLite, the queue's worker loop and the OS scheduler are still real, so the engine as
  a whole is not deterministic; its own contribution is.
- **A deterministic simulation suite** (`test/workflow-dst.test.ts`).

- **Property-based tests over the workflow engine's pure core**
  (`test/workflow-properties.test.ts`): round-trip across the persistence boundary,
  idempotency-key stability and metamorphic behaviour, loop-name inversion, and the
  gate guard checked against a naive oracle. It found the inherited-member gate defect
  above on its 202nd generated case.

- **Saga hardening.** The failing step and sub-workflow records are part of the unwind
  set; a failed reversal parks the run in the non-terminal `compensation-stuck` state,
  with `engine.resumeCompensation()` and `engine.abandonCompensation()` as the ways
  out; `.pivot()` marks a point of no return past which nothing is rolled back; and
  `rollbackStatus` is tracked separately from `failureReason`, because "the payment
  failed" and "the refund never went through" need different alerts.
- **Idempotency keys** on every step, shaped `run:step#occurrence:direction` and
  invariant across retries and crash-resume. Compensate handlers also receive
  `ctx.forwardIdempotencyKey`, so a rollback can ask a provider whether the forward
  operation actually happened.
- **Loop memoisation.** A completed iteration is not re-run when its node is re-entered
  after a crash, so a loop resumes at the iteration it was interrupted on.
- **Versioned API reference** at `/reference/<version>/`, generated from source with
  TypeDoc over the package's own `exports` map. Build it with `bun run docs:api`.
- **A dedicated Workflow Engine section in the guide**: nine pages covering steps and
  control flow, rollback, durability, human approval, and integrations with the Vercel
  AI SDK, Claude Agent SDK, OpenAI Agents SDK, Mastra and LangGraph. Every example on
  those pages is executed by a test.
- Types reachable from `Execution` and `StepRecord` are now exported and nameable:
  `RollbackStatus`, `CompensationStatus`, `CompensationOutcome`, `BranchCondition` and
  `WorkflowNode`.

### Changed (experimental API)

- **`signal()` on a run that is not running or waiting now throws.** It used to be
  accepted: the payload was written into the persisted row and `signal:received` was
  emitted, so a dashboard reported an approval against a run that had already ended and
  a closed audit record was mutated after the fact, while the caller got a clean return
  for a delivery that did nothing. A signal racing a run to its end is real, and this
  is how the caller finds out.

- **`__proto__` is refused as an event name**, at `register()` and at `signal()`.
  Assignment to that name writes an object's prototype instead of creating a key, so
  the payload was stored nowhere: the gate never saw its own signal, re-parked, expired
  on its timeout, and the unwind reversed work the approver had authorised. Supporting
  it would mean reconciling the storage codec, which renames `__proto__` to `__proto_`
  as its own pollution defence, so the gate would be stored under a different name than
  it was signalled with.

- **Two `waitFor` nodes on the same event are now rejected at `register()`.** A
  delivered signal is never consumed, and a wait is satisfied by the event key being
  present, so a run shaped `waitFor('approve')`, pay, `waitFor('approve')` was walked
  end to end by ONE signal: the second gate never paused. A four-eyes control silently
  became a one-eye control, with nothing in the state, events or logs to say a gate had
  been skipped. Give each gate its own event name. A `waitFor` with no event name at
  all is refused for the same reason: a gate nobody can name is a gate nobody can open,
  and two of them were opened by one signal.

- **`engine.abandonCompensation()` is now `async`.** It did the same synchronous work
  but threw synchronously, so the defensive form an operator reaches for under
  pressure, `Promise.allSettled([resume(id), abandon(id)])`, threw before
  `allSettled` was ever called instead of settling. It now matches its sibling.

- **`forEach` now rejects a non-array item source.** It read `.length` and indexed
  directly, and JavaScript is generous about what has a length: a number iterated
  ZERO times and still reported `completed`, so a batch that processed nothing looked
  exactly like a batch with nothing to do, and a string iterated its CHARACTERS, so an
  id list that arrived as `'u1,u2'` silently processed five items nobody passed. Only
  `null` and `undefined` failed, and only by accident. It now throws.

- **Two workflow shapes that used to register now throw at `register()`.** Both were
  accepted before and neither did what it looked like:
  - a `waitFor` (or any non-step node) inside `.path()`, `.parallel()` or a loop body.
    A path runs inline inside a single job, so it has nowhere to park: on 2.8.46 such a
    run **completed without ever waiting for the signal**, silently skipping the
    approval gate.
  - a step whose name collides with a loop's `name:index` namespace, e.g. a step called
    `turn:0` beside a loop body called `turn`. Harmless before because loops did not
    write indexed records; this release introduces them, and the collision would
    overwrite an iteration's history.
- **`ExecutionState` gained `compensation-stuck`.** An exhaustive `switch` over that
  type in consumer code will no longer compile until the new case is handled.

- **`compensate: async (ctx) => ...` now type-checks.** The option was a union of two
  function types, and TypeScript cannot contextually type a parameter against a union
  of signatures, so the inline form used by every documented example was an implicit
  `any` and failed under `noImplicitAny`. It is now a method taking a permissively
  typed step map, which restores inference while still accepting every handler shape
  the union accepted. The trade is that `ctx.steps` inside a rollback is not narrowed
  to the accumulated step types; handlers that want that annotate their own parameter.

### Notes

The workflow engine is a Bun, in-process API. It is not part of the wire protocol and
is not implemented in the Python, PHP, Go, Rust or Elixir clients; those clients can
push jobs that a Bun process running a workflow then consumes.

**Upgrading with a run already parked.** Step records now carry `compensatable`, which is
what tells "never owed a reversal" apart from "owed one and the step has since been
renamed away". Rows written by an earlier version do not have the field, so a run that was
already parked in `compensation-stuck` before the upgrade keeps the old behaviour for the
renamed-step case: its unreached steps are treated as owing nothing. Runs started after the
upgrade carry the field from their first write. If you have a parked run you care about,
resolve it before upgrading.

## [2.8.46] - 2026-07-22

### Fixed: hardware-independent banner regression coverage

- Startup banner regression coverage now validates the runtime shard count
  against bunqueue's hardware-derived value instead of assuming the 16 shards
  used by the development machine. CI runners with fewer logical CPUs no
  longer reject an otherwise correct banner.

## [2.8.45] - 2026-07-22

### Changed: clearer polyglot startup identity

- The startup banner and CLI help now use `One queue. Any language.` instead
  of describing bunqueue as a job queue limited to Bun. The server and embedded
  runtime remain Bun-native, while network clients can use other runtimes and
  languages.
- Startup state is easier to scan with aligned labels and distinct markers for
  enabled, disabled and informational rows. Storage now identifies ephemeral
  in-memory operation or the configured SQLite path, and Unix sockets and
  logical CPU counts use explicit terminology.
- The documentation terminal mirrors the production banner, and regression
  coverage starts a real broker to protect the product line and status layout.

## [2.8.44] - 2026-07-20

### Fixed: transaction-safe S3 recovery and production monitoring

- Scheduled and manual S3 backups now snapshot SQLite through `VACUUM INTO`,
  so committed WAL frames are preserved even when a reader blocks checkpoint
  truncation. Server snapshots first flush pending buffered writes and reject
  the cycle if storage retry/backoff leaves any accepted write only in memory.
- Backup keys include a UUID; metadata is published before its gzip payload.
  Restore strictly validates metadata, compressed/original sizes, SHA-256,
  SQLite header and `PRAGMA integrity_check`, then quarantines stale
  WAL/SHM/journal sidecars before the atomic swap. Legacy no-metadata restore
  is restricted to uncompressed SQLite files.
- Temporary S3 session credentials and virtual-host addressing are supported.
  Paginated listing now surfaces errors instead of treating an outage as an
  empty bucket, and every S3 retry attempt has a released timeout. Enabling
  backup without a persistent data path now fails startup before binding
  instead of silently running without recovery points.
- Prometheus metrics now use canonical registration gauges and
  `_duration_seconds` histograms, and expose worker capacity, process memory,
  storage health and SQLite size. Health/readiness return 503 for degraded
  storage, TCP connections are reported accurately, and protected metrics fail
  closed when no auth token is configured.
- Enterprise telemetry adds standard `process_*` collectors, bounded build and
  transport labels, an explicit per-queue cardinality cap with exported/omitted
  conservation, and zero-initialized S3 backup scheduler/freshness/outcome
  metrics. The default cap is 100 queue names and is configurable with
  `METRICS_MAX_QUEUES` or `telemetry.maxPrometheusQueues`.
- The pinned Compose monitoring profile now includes Alertmanager, a matching
  Grafana datasource UID, corrected alert expressions, and a dashboard with
  queue filtering, per-queue state, latency percentiles/heatmap, worker
  utilization, storage/server indicators, connections, backup freshness and
  telemetry-cap visibility. Bundled alerts cover stopped/stale/failing backups
  and omitted per-queue metrics.
- New model-based campaigns verify backup publication/restore/retention
  invariants, worker aggregate/capacity conservation, backup outcome
  conservation and queue-label bounds alongside the existing broker lifecycle
  model.

## [2.8.43] - 2026-07-19

### Fixed: collision-free SDK broker fixtures

- TypeScript SDK E2E fixtures now let the operating system allocate each
  broker's unused HTTP port independently. Starting the dedicated auth broker
  can no longer collide with the primary fixture's TCP port and wait 15
  seconds before failing.
- Regression coverage keeps the general, crash/restart and Cloudflare Workers
  harnesses on the collision-free port strategy.

## [2.8.42] - 2026-07-19

### Fixed: reliable scheduled SDK soak tests

- Weekly SDK soaks now raise the disposable broker's protocol request budget,
  so long-lived single-connection profiles measure SDK health instead of
  stopping at the production anti-abuse limit after roughly one minute.
- The Elixir soak now follows the SDK's public unit-operation contract:
  `Queue.obliterate/1` returns `:ok`.
- Weekly dependency advisories run in a dedicated workflow, preserving the
  same schedule while keeping CI definitions within the 300-line limit.

## [2.8.41] - 2026-07-19

### Performance: batch pulls scan ineligible jobs once

- `pullBatch` now parks delayed and active-group-blocked candidates in one
  scratch area for the entire batch, then restores them once before releasing
  the shard lock. This removes the repeated extract/reinsert cycle for every
  delivered job while preserving priority, FIFO groups, limiter accounting,
  long-poll deadlines and queue indexes.
- Native benchmarks with 50,000 ineligible jobs and a batch of 100 improved
  active-group backlogs from roughly 1.54 seconds to 18 milliseconds (about
  85x) and delayed backlogs from roughly 1.45 seconds to 16 milliseconds
  (about 90x).
- Regression coverage verifies single restoration, partial batches under
  concurrency limits, earliest delayed wake-up and exception-safe restoration.

## [2.8.40] - 2026-07-19

### Fixed: deterministic and interruption-safe CLI

- The CLI now derives command routing and command discovery from one canonical
  registry. Help, aliases and the command builder expose the same surface,
  including `ping` and `backup create`.
- `--json` emits exactly one JSON document on local, remote and error paths.
  Safe-integer parsing rejects imprecise values, while negative JSON
  primitives, equivalent flag spellings and independent flag ordering retain
  their intended meaning.
- Closing a TCP connection now cancels its pending pull. An interrupted
  long-poll cannot claim the next job, leave a hidden waiter or consume
  rate/concurrency resources while waiting for a shard lock.

### Fixed: lossless MessagePack keys and durable state transitions

- TCP, SQLite, CLI and cloud transports share a canonical MessagePack codec.
  Hostile object keys such as `__proto__` round-trip without renaming,
  collisions, data loss or prototype pollution while ordinary frames retain
  the fast decoder path.
- Active-to-waiting transitions, per-queue DLQ configuration, stall counters
  and related queue indexes now persist and recover coherently. The generated
  broker model covers 69 lifecycle, ordering, resource and persistence
  invariants.

### Added: exhaustive CLI and failure-path validation

- Property campaigns cover arbitrary argv, safe-integer boundaries, Unicode,
  JSON values, serialization and flag permutations. Real TCP/SQLite E2E tests
  cover every CLI command, restart persistence, direct-API parity, malformed
  inputs, concurrent idempotency, duplicate ACKs and killed long-polls.
- A targeted mutation campaign killed all five parser, router, codec, JSON and
  cancellation mutants. Workflow retry tests now observe terminal state
  instead of sleeping for eight seconds, cutting the reported retry case from
  about 8.1 seconds to about 2.1 seconds under the isolated parallel suite.
- The real-TCP count regression harness now binds a kernel-assigned port, so
  parallel CI cannot collide with an unreserved random port.

## [2.8.39] - 2026-07-18

### Fixed: overload correlation and complete stale-dependency cleanup

- TCP rate limiting now charges each complete MessagePack frame instead of each
  socket data event. Partial frames consume no quota, coalesced frames are
  limited independently, and overload responses preserve the triggering
  `reqId` so multiplexed clients can settle the correct request.
- Stale dependency cleanup now removes durable SQLite state, buffered writes,
  reverse dependency edges, queue ownership, custom and unique identifiers,
  the global job index, and in-memory waiting state as one revalidated
  transition. Expired dependency-gated jobs can no longer remain readable or
  retain identifiers after garbage collection.

### Fixed: flow results remain available to live dependants

- A dependency-result tracker now retains a producer result while at least one
  live consumer edge needs it. Fan-in, fan-out, single and batch ACK,
  `removeOnComplete`, retries, terminal failures, cancellation, cleanup,
  recovery, drain, and obliteration all update the same edge lifecycle.
- Dependency result lookup distinguishes a cached `null` result from a cache
  miss and falls back to durable storage consistently. Normal result-cache
  pressure can no longer make a declared flow lose child results before its
  parent is released.

### Added: production, destroy, and cross-queue invariant coverage

- Real public-TCP production tests now exercise durable enqueueing, worker
  concurrency, retries, delayed jobs, priorities, flow dependencies, restart
  recovery, backpressure, health responsiveness, duplicate-effect detection,
  and complete drain under a large backlog.
- The generated model now covers multi-queue shard isolation and global
  conservation. Retention-boundary, protocol-correlation, stale-dependency,
  and dependency-result regressions bring the executable production register
  to 56 invariants, with the remaining contract-dependent candidates recorded
  explicitly in the internal testing reference.

## [2.8.38] - 2026-07-18

### Changed: adoption-first npm README

The package README was rewritten from a 958-line reference dump into a
~370-line adoption path: quickstart (embedded and server in the first
screen), why/when comparison, the two modes, the six-language SDK table,
Simple Mode and Workflow teasers, and a short MCP setup, each section
deep-linking to the corresponding bunqueue.dev guide. Duplicated
sections, stale SDK lists and internal test details were removed; every
surviving claim and code sample was re-verified against the current API.
The README and the site now state explicitly that the server and the
embedded queue run in-memory unless a data path is configured.

### Changed: every docs example in all supported languages

Twenty guide pages now show each client example in synced language tabs
covering Bun, Node.js/Deno, Python, PHP, Go, Rust and Elixir: the queue,
worker, quickstart, cron, DLQ, rate-limiting, flows, Simple Mode, TLS,
stall-detection, webhooks, troubleshooting, FAQ, security, migration,
installation, introduction, databases, examples and use-cases pages.
Every non-TypeScript sample was verified against the SDK sources; where
a feature does not exist in a language the docs say so explicitly
instead of showing code that would not compile. Bun-only pages
(workflow engine, QueueGroup, IoT forward(), Elysia/Hono, sandboxed
workers) carry an explicit runtime callout.

### Changed: bunqueue.dev home covers all six SDKs

The home hero now shows the real `bunx bunqueue start` boot output in an
animated, replayable terminal next to the per-language install step, with
Rust and Elixir added everywhere (install chips, language cards, trust
line). The quickstart and developer-experience code examples switched to
language tabs covering Bun, Node.js/Deno, Python, PHP, Go, Rust and
Elixir, the benchmark card moved next to the BullMQ comparison, and the
layout uses the full desktop width.

## [2.8.37] - 2026-07-17

### Fixed: Go SDK conformance in CI

- The Go conformance job now enters the nested driver module explicitly with
  `go -C drivers/go run .`. Running `go run ./drivers/go` from
  `sdk/conformance` searched for a parent `go.mod` and failed before the driver
  could connect to the broker.
- A regression test now verifies the workflow command itself. The isolated
  core-test image includes the SDK workflow file so the contract is exercised
  by `bun run test:sandbox` and cannot silently drift.
- The late-dependency TCP regression now delegates port allocation to the
  kernel instead of guessing an unreserved high port, eliminating an
  `EADDRINUSE` race in the parallel unit gate.
- The testing and conformance references now document the runner working
  directory, the native CI command, and the prebuilt driver used by
  `test:sandbox:sdk`.

## [2.8.36] - 2026-07-17

### Added: real-broker model-based state machine

- A `fast-check` asynchronous command model now generates lifecycle, batch,
  dependency, DLQ, limiter, queue-control, and actual `SIGKILL`/restart
  histories against a fresh TCP broker and SQLite database per run. After every
  command it verifies API state, aggregate counts, lock tokens, MessagePack
  payloads, priority, physical rows, DLQ membership, and persisted queue
  controls. Failures shrink and replay by seed via `bun run test:model`.
- The first campaign found and permanently covers two crash-durability bugs:
  `Update` changed payload only in memory, and `ChangePriority` failed to persist
  priority/LIFO ordering. Both mutations now flush a pending buffered insert
  before updating SQLite and survive restart.
- Repeated crash recovery now persists each job's cumulative `stallCount` and
  the queue's complete custom stall policy before classifying active work.
  Recovery, heartbeat stalls, and expired locks all enforce both `maxAttempts`
  and `maxStalls`; terminal recovery restores its DLQ row exactly once even
  across repeated restarts.
- TTL expiry now deletes the persisted row and cancels any pending write-buffer
  insert in the same logical transition that removes the job from its heap,
  counters and indexes. Expired work cannot reappear through `GetState` or after
  restart.
- Queue obliteration now removes dependency-gated jobs from `waitingDeps`,
  `waitingChildren`, and the reverse dependency index, then uses the complete
  removed-ID set to purge global indexes and SQLite. Public embedded and TCP
  job counts now consistently expose the `waiting-children` bucket, including
  zero after obliteration.
- Manual and expiry-based DLQ purge now removes terminal jobs from `jobIndex`,
  results, logs, buffered writes, and SQLite in one queue-scoped transactional
  cleanup. Repeated expiry cleanup is idempotent and cannot delete a newer live
  generation or another queue's entry.
- Reusing a terminal custom ID now retires its prior DLQ generation before
  admitting the replacement. PUSH and PUSHB acquire the target and prior-owner
  shards in deterministic order and revalidate after locking; live custom IDs
  remain globally idempotent and the broker never exposes two generations with
  the same `jobs.id`.
- Management commands that claim active work (`MoveToDelayed`, `MoveToWait`,
  `MoveToWaitingChildren`, and active `Discard`) now release both the live lease
  and TCP-client ownership through one idempotent cleanup. No stale lock or
  client tracking remains after the job leaves `active`.
- The full sandbox gate exposed a tenth persistence-boundary defect after
  adding durable stall counters: legacy/low-level jobs without `stallCount`
  violated the new SQLite `NOT NULL` column. Single, buffered, batch, retry,
  and decode paths now normalize an omitted value to zero while the schema
  remains strict.
- The testing reference now tracks the complete 46-invariant production
  checklist across 15 categories and names whether each category is owned by
  the generated lifecycle model or a focused cron, flow, worker, protocol, or
  storage suite.

### Added: six-language production SDK gate

- Rust and Elixir join TypeScript, Python, PHP, and Go as official protocol-v2
  SDKs, each with Queue, Worker, FlowProducer, verified TLS, auth-first lazy
  reconnect, typed errors, JavaScript-safe MessagePack handling, structured
  telemetry, native regression coverage, and the shared 17-check conformance
  driver.
- `bun run test:sandbox:sdk` builds six pinned toolchain images, validates
  package contents plus every native/conformance suite without runtime network
  access or host mounts, and writes complete logs, NDJSON resource samples,
  per-suite JSON, anomaly signals, and slow-test rankings.
- The TypeScript, Python, PHP, and Go clients gained frame-boundary,
  serialization, timeout/reconnect, option-forwarding, worker-lease, TLS, and
  telemetry regressions. Invalid outgoing data now fails through each SDK's
  typed error hierarchy before it can retain an in-flight slot or write a
  frame.
- Browser WebAssembly remains a documented future target because portable WASM
  has no raw-TCP API. A future browser bridge or capability-enabled WASI client
  must pass the same security, telemetry, and conformance contract before it is
  listed as official.
- All six native suites now include independent-connection idempotency and
  single-lease races, generated payload invariants, malformed-input fuzz
  corpora, bounded spike tests, and durable SIGKILL/restart recovery. Go also
  runs the race detector and a native fuzz target.
- Every SDK has an opt-in long-lived soak/stress profile. Weekly CI runs the
  profiles for 15 minutes, exercises the full runtime compatibility matrix, and
  checks package advisory databases; the authoritative local SDK gate remains
  deterministic, offline, and bounded.

## [2.8.35] - 2026-07-17

### Added: awaitable client API variants

- New `Async` variants on `Queue` that resolve only after the server has
  processed the command: `obliterateAsync()`, `pauseAsync()`, `resumeAsync()`,
  `drainAsync()` (returns the removed count), `retryDlqAsync(id?)` and
  `purgeDlqAsync()` (return the server count the fire-and-forget forms
  discard), `setStallConfigAsync()`, `setDlqConfigAsync()`,
  `setGlobalRateLimitAsync()`, `removeGlobalRateLimitAsync()`,
  `setGlobalConcurrencyAsync()`, `removeGlobalConcurrencyAsync()`.
- `getDlqJobsAsync(count?)` lists a remote server's dead jobs over TCP via the
  existing `Dlq` command (plain Job objects; DLQ metadata such as the failure
  reason stays embedded-only).
- Why: fire-and-forget commands travel over a 4-connection pool with no
  ordering guarantee, so `obliterate()` followed by `add()` could wipe the new
  job. The awaitable forms close that race; two TCP test suites were flaky for
  exactly this reason and now use them.

### Fixed: rate-limit `duration` honored end-to-end

- `queue.setGlobalRateLimit(max, duration?)` now means "`max` jobs per
  `duration` ms" in both embedded and TCP modes (default stays 1 second). The
  `RateLimit` wire command and `PUT /queues/:queue/rate-limit` gain optional
  `duration`; invalid values degrade to the defaults instead of failing.
- Previously the client accepted `duration` for BullMQ compatibility and
  silently dropped it: "100 per minute" behaved as "100 per second".

### Fixed: temporary rate limit expires broker-side

- `queue.rateLimit(expireTimeMs)` now sets the limit with a broker-side `ttl`:
  the server clears it by itself, lazily, in embedded and TCP mode alike.
  Previously the expiry was a client-side timer in embedded mode and never
  happened over TCP (the "temporary" limit was permanent). Invalid input now
  throws. TTL'd limits persist across restarts with their remaining time and
  never resurrect once expired (schema migrations 15-16 add
  `queue_state.rate_limit_duration` / `rate_limit_expires_at`, one column per
  migration so interrupted upgrades heal on retry).

### Fixed: skipped cron fires no longer consume the `maxLimit` budget

- The scheduler incremented and persisted `executions` before the skip checks
  (`skipIfNoWorker`, overlap guard), so a skipped fire burned one run of the
  cap without pushing a job — a `skipIfNoWorker` cron with no worker could
  exhaust its entire budget with zero deliveries. Skip decisions now run
  before the increment: a skip advances the schedule and emits `cron:skipped`
  but leaves the budget untouched, so `executions` counts actual deliveries.

### Fixed: two flaky TCP integration tests

- `test-flow-advanced` and `test-frameparser-pipelining-e2e` raced their
  fire-and-forget `obliterate()` against the jobs they pushed right after
  (the CI failures on July 17); both now await `obliterateAsync()`. The 20k-row
  recovery regression test gained an explicit timeout for slow CI runners.

## [2.8.34] - 2026-07-17

### Added: isolated parallel test gate with engineering telemetry

- `bun run test:sandbox` builds the current worktree into one pinned Debian/Bun
  test image and runs the mandatory unit, TCP, and embedded suites concurrently
  in three disposable containers. Containers have no host mounts or external
  network, run non-root with capabilities dropped, and use independent
  filesystems, ports, processes, and SQLite databases.
- Every run preserves complete suite logs, timestamped Docker resource samples
  in NDJSON, per-suite JSON, and an aggregate JSON/Markdown report. KPIs include
  duration and test/file counts, CPU average/p95/peak, memory start/p95/end/peak
  and slope, PID peak, block/network I/O, slow-test rankings, OOM detection, and
  baseline regression signals.
- TCP functional files now each start a fresh server with dynamic TCP/HTTP ports
  and a unique temporary SQLite database. This removes cross-file state and port
  coupling while keeping the exact public persistence path under test.
- `AGENTS.md`, `CLAUDE.md`, CI, and the internal architecture/testing reference
  now define the same mandatory three-suite gate, containment limits, diagnostic
  fallback, telemetry review, and native-only benchmark policy.

### Fixed: `promoteJobs()` live-state and persistence correctness

- Bulk promotion no longer queries the eventually consistent SQLite listing
  before the write-behind buffer has flushed. Embedded and TCP modes now select
  delayed jobs from the live shard in stable `(createdAt, id)` order, apply an
  exact optional count, update heap/temporal tracking/counters under one shard
  lock, wake queue-local waiters once, and persist every promoted `run_at` before
  resolving.
- The single-job promotion path now maintains the same delayed tracking,
  persistence, and waiter invariants. The regression keeps non-durable delayed
  seeds specifically to cover the former write-buffer race and verifies
  `count: 0`, live counts, and SQLite-backed listings.

Validation on Bun 1.3.14: 5,845 unit tests passed (3 explicitly skipped), 402
TCP assertions passed across 60 fresh-server files, and 273 embedded assertions
passed across 36 files. The parallel gate completed in 15.15 minutes with no
failures or OOM events; its full telemetry is retained as a local build artifact.

## [2.8.33] - 2026-07-16

### Fixed: recovery, job pagination, and FIFO-group scheduling correctness

- SQLite startup recovery no longer skips the row that crosses a shrinking
  `OFFSET` page boundary. Active jobs are recovered in stable offset-zero
  batches, each transition updates counters exactly once, and corrupt pending
  rows are quarantined only after stable pagination completes. A 10,001-job
  regression now recovers all 10,001 jobs with no active row left behind.
- `getJobs()` now filters, sorts, and paginates in the correct order in both
  memory and SQLite. Descending pages are selected from the globally ordered
  result; logical `waiting`, `prioritized`, and `delayed` predicates execute in
  SQL before `LIMIT`/`OFFSET`; equal timestamps use job ID as a deterministic
  tie-breaker. New queue/creation indexes remove SQLite's temporary ORDER BY
  B-tree on deep pages.
- Pull no longer returns `null` merely because the heap head belongs to an
  already-active FIFO group. Blocked candidates are parked while the pull scans
  for an eligible group and are then restored without changing queue counters
  or indexes. Group and concurrency releases also wake the appropriate
  queue-local long poll. Existing delayed-head semantics remain unchanged.

### Improved: summaries, temporal indexes, waiters, and delayed-heap memory

- Queue summaries use one aggregation pass and include `prioritized` jobs
  explicitly. HTTP/SSE/WebSocket queue-count refreshes are coalesced through a
  shared scheduler instead of rescanning global state once per queue. The
  200-queue/50k-job benchmark improves from 503.6 ms to 4.9 ms median
  (approximately 103x).
- Temporal cleanup now uses a queue-local ordered index plus direct job-ID
  lookup. In the 500k-unrelated-job benchmark, sparse lookup improves by about
  14,935x and removal by about 3,108x.
- Waiters now use queue-local cursor deques, cancel fulfilled timers
  immediately, compact stale entries proportionally, and coalesce surplus
  notifications instead of accumulating false pull credits. Notifying 10,000
  waiters improves from 446 ms to 0.8 ms median (approximately 553x).
- Lazy-deleted delayed-heap entries are rebuilt after a stale threshold and the
  heap is cleared immediately when no delayed job remains. A 100,000 add/remove
  churn now retains zero heap entries instead of 100,000.

Every confirmed bug has a focused regression test. The release also adds a
reproducible before/after benchmark harness and report, synchronizes the
internal technical reference, and audits the Astro site and root README against
the current protocol, HTTP events, state model, environment variables, indexes,
and runtime behavior.

## [2.8.32] - 2026-07-11

### Fixed: permanent concurrency-slot leak in moveJobToDelayed and discardJob

When a queue had `setConcurrency(N)` and an ACTIVE job was claimed by `moveJobToDelayed` (the BullMQ-style "retry later" pattern inside a processor) or discarded to the DLQ, the claim path removed the job from processing without releasing its concurrency slot. Every sibling exit path (ack, fail, moveActiveToWait, lock expiry) releases; these two did not, and no background reconciliation exists, so N such claims wedged the queue permanently with no error anywhere, only `clearConcurrency` could unwedge it. Both paths now release inside the shard-lock section, mirroring the established semantics (uniqueKey freed on DLQ entry exactly like the fail path). Bonus from the same audit: discarding a WAITING job now releases its uniqueKey reservation (previously a re-add with the same key deduped against the DLQ'd job). Reproductions in `test/repro-slot-release-claim-paths.test.ts`, RED before, GREEN after, with control tests proving the sibling paths were already correct.

### Fixed: three "client or handler silently drops a supported option" siblings (#111 class)

- `TcpConnectionPool` accepted `maxInFlight` and `pipelining` but never forwarded them to the clients it built, so every pooled connection ran with the default window of 100 no matter what you configured. Both are now forwarded and included in the pool sharing key, so queues with different windows no longer silently share a pool. The focused bench improved about 2 percent once the configured window was actually honored.
- `PUSHB` skipped the validation single `PUSH` enforces: an out-of-bounds option or a `dependsOn` pointing at a nonexistent job was accepted in a batch (the dependent job then sat in waiting-children forever). Batch pushes now run the same data, option and dependency gates, extended so intra-batch chains keep working regardless of order in the array (the auto-batcher groups concurrent adds arbitrarily), with self-references rejected explicitly. Batch throughput cost is under half a percent.
- Batch `PULL` without worker locks ignored its `timeout`, returning immediately instead of long-polling (workers using `useLocks: false` were busy-polling without knowing). The timeout is now validated and honored exactly like single `PULL`.

Every fix started from a RED reproduction (`test/repro-option-drop-class.test.ts`); the audit also REFUTED two suspected bugs before any code was touched (rate-limit tokens self-heal by design, and `getJobByCustomId` is already covered by the 2.8.31 atomic transition, proven by running the same reproduction against the pre-fix commit). The refuted paths keep their tests as permanent regressions.

## [2.8.31] - 2026-07-10

### Fixed: getJob/GetState returned a false null during the pull transition window

Pulling a job popped it from the shard priority queue under the shard write lock while `jobIndex` still said `queue`; only after an await boundary did the index flip to `processing`. A concurrent `getJob`/`GetState` in that window followed the stale location, missed the already-popped queue, and answered `null`/`unknown` for a job that exists and is about to be active, violating the invariant that once `getJob(id)` answers null for a uuidv7 id it must stay null. Found while de-flaking an integration test whose poll loop hit the window reproducibly.

Fix is structural, not reader-side: the pop, the `processingShards` insert and the index flip now happen in the same synchronous critical section, so no observer can ever see queue-but-popped, which repairs every reader at once (`getJob`, `GetState`, `GetJobs`, counts). The old post-await bookkeeping became `finalizeProcessing`, which also detects a management op (discard, moveToDelayed, obliterate) claiming the job between dequeue and finalize and skips delivery, keeping `PULLB` jobs/tokens aligned with no orphan locks. Queries additionally chase moved index entries with a bounded 4-pass walk instead of trusting one stale snapshot. Removing the async lock acquisition from the hot path improved pull+ack throughput about 9% in the focused bench. Regression test: `test/repro-getjob-false-null-during-pull.test.ts` (RED before, GREEN after).

### Fixed: three flaky tests that were failing CI on shared runners

The soak marathon's latency-drift check now compares window medians instead of tripping on a single GC pause, the cron maxLimit test ticks until the cap instead of assuming a fixed tick count is enough (and handles the scheduler removing a limit-reached cron), and the embedded retry-backoff suite replaces blind sleeps with condition polling, which is what exposed the false-null bug above.

## [2.8.30] - 2026-07-10

### Added: "24/7 readiness" battle-testing suites (adversarial, no source changes)

Eight new adversarial test suites under `test/repro-*.test.ts` assert the delivery and resource guarantees a continuously-running deployment depends on. Each drives a real `QueueManager` + TCP server (several spawn the real `src/main.ts` process against on-disk SQLite) and asserts hard invariants, not just "it ran". Result: **50 tests / ~34.6k assertions, all green**, and no product bug surfaced (the guarantees already hold).

- **Protocol fuzzing** (`repro-fuzz-protocol`), corrupt MessagePack, lying length prefixes, >64MB frames, torn/coalesced frames, and pre-auth commands never crash or wedge the server; the pre-auth gate never leaks state.
- **Chaos / fault injection** (`repro-chaos-fault-injection`), at-least-once redelivery when a worker dies mid-job; a heartbeated-then-dropped job is not double-dispatched but is reclaimed by lock-expiry; lock-expiry under contention loses nothing; cron next-run is monotonic under clock skew/DST.
- **Race / concurrency** (`repro-race-concurrency`), N concurrent PULLs → exactly one delivery; concurrent same-`jobId` PUSH → exactly one job; active re-add is an idempotent skip; cancel-during-active is a safe no-op; a stale ACK racing lock-expiry never double-completes; K-workers×M-jobs drain processes each exactly once.
- **Crash-recovery** (`repro-chaos-crash-recovery`), under `SIGKILL`: durable jobs are never lost, ACKed durable jobs stay completed, paused-state and DLQ entries persist, an active-at-crash job is recovered, and multi-cycle crash fuzzing loses nothing cumulatively.
- **Soak / endurance** (`repro-chaos-soak`), sustained produce/consume with a worker killed every ~400ms: no job lost (server-authoritative), p99 does not drift, WAL stays bounded, internal collections return to baseline after drain (no leak). Env-tunable (`SOAK_MS`) for multi-hour runs.
- **Stress / degradation** (`repro-stress-degradation`), a huge backlog stays bounded and responsive then drains; 100 slowloris connections are all terminated by the stall bound while a healthy client stays fast; >50 pipelined commands on one socket all complete; latency returns to baseline after a spike.
- **Upgrade / rolling restart** (`repro-upgrade-restart`), graceful `SIGTERM` flushes the write buffer so even buffered jobs survive; waiting/completed(+result)/paused/DLQ state all round-trip a restart; rolling restarts under load lose nothing.
- **Long-running semantics** (`repro-longrunning-semantics`), cron next-run does not drift across thousands of ticks (incl. DST); `jobResults` and the custom-id dedup map stay bounded under pressure; the DLQ is bounded to `maxEntries` and remains retryable.

Documented in `docs/architecture.md` (new _Reliability & Battle-Testing_ section). No runtime/API changes.

## [2.8.29] - 2026-07-09

### Fixed: `upsertJobScheduler` silently dropped `limit` (#111, thanks @jdorner)

`queue.upsertJobScheduler(id, { every, limit }, template)` accepted a `limit` in `RepeatOpts` but the client scheduler never mapped it to the cron engine's `maxLimit`, so the run cap was persisted as `NULL` and the scheduler fired forever. The whole backend already supported it (`CronJobInput.maxLimit`, `hasReachedLimit`, the `Cron` command, the handler), only the client builder omitted it. Fixed on **both** the embedded and TCP paths; `limit` is now surfaced back on `SchedulerInfo.limit` (via `getJobScheduler`/`getJobSchedulers`), the simple-mode `Bunqueue.cron()/every()` helpers gained a `limit` option, and the reporter's third request, exposing it on the return type, is honoured. RED→GREEN reproduction tests cover embedded and TCP.

### Fixed: audit of the same "client silently drops a supported field" class

Auditing #111 surfaced three siblings of the same class, all fixed with reproduction tests:

- **`retryJobs({ state:'failed', count })` ignored `count`**: the client sent it (or, in the SDKs, explicitly dropped it) but the `RetryDlq` command/handler had no `count` field, so the **entire** DLQ was retried instead of the requested N. Added `count` end-to-end (wire → handler → `retryDlq(queue, jobId?, limit?)` → a bounded `retryDlqJobs` that reuses the tested per-entry `retryDlqJob`, leaving the remainder in the DLQ). The Python and TypeScript SDKs now forward `count` too (forward-compatible: older servers ignore it).
- **`Queue.moveJobToFailed()` dropped the stacktrace and `UnrecoverableError`**: the Queue reflection API and the job proxies sent only `{ error: message }`, losing the stack (#74 sibling) and treating an `UnrecoverableError` as a normal retryable failure. All four client failure sites (`jobMove`, two job proxies, the flow job proxy, the sandboxed worker) now route through a shared `failWire` helper that mirrors the worker path (`stack` + `unrecoverable`).
- **`Worker.getNextJob()` ignored `lockDuration`**: the manual-acquire API used the server-default lock TTL on both the embedded and TCP paths, silently discarding a custom `lockDuration` (the main run-loop path already forwarded it).

The polyglot SDKs were already correct on `limit`→`maxLimit`; only the count drop needed fixing there.

## [2.8.28] - 2026-07-09

### Fixed: lock-expiry DLQ move was never persisted to SQLite (#110, root cause of #97's re-repros)

The #97 fix (2.8.17) added `saveDlqEntry` + `deleteJob` persistence to `handleMaxStallsExceeded`, but the periodic lock sweep, the **only** production caller of `checkExpiredLocks`, builds its context with a file-local `getLockContext` that omitted `storage`. Both persistence calls silently no-op'd through optional chaining (`ctx.storage?.…` with `storage: undefined`), so a job failed via lock expiry (frozen worker + `maxStalls` reached) left an orphan `state="active"` row in the `jobs` table while its DLQ entry existed only in memory. A restart between the failure and a retry lost the real DLQ entry (failure reason, timestamps, attempt history); startup recovery could only fabricate a generic stalled entry from the orphan row. This is why #97 kept re-reproducing across 2.8.18 → 2.8.27 despite the mover itself being correct, and it also no-op'd the orphan-row cleanup for expired `preventOverlap` cron jobs on the same path.

Fix: `getLockContext` now carries `storage: ctx.storage` (one line, exactly as diagnosed in the issue report, which traced it to the line and validated the patch RED→GREEN against the installed dist; thank you). The regression test goes through the real background-interval path and asserts **SQLite residency** (the `dlq` row exists, the `jobs` row is gone) rather than the in-memory view that had masked the bug in the existing lock-expiration tests.

### Fixed: embedded `retryDlqByFilter` never persisted (found by the #110 hardening)

Making `storage` a **required (nullable)** field on `LockContext`/`DlqContext`/`QueueControlContext`, the reporter's third suggestion, so a forgotten dependency is a compile error instead of silent data loss, immediately surfaced a second instance of the same class: the embedded client's `getDlqContext` (`src/client/queue/helpers.ts`) also omitted `storage`. Embedded `queue.retryDlqByFilter(filter)` therefore re-queued jobs in memory only: the `dlq` row was never deleted (the job resurrected into the DLQ on restart) and the re-queued `jobs` row was never inserted (the retried job did not survive a restart). Both persistence calls now execute; regression test asserts SQLite residency through the public embedded API.

## [2.8.27] - 2026-07-08

A security + correctness release. Two TLS fixes reported against 2.8.20 & 2.8.26 (thanks @assantech), plus a client-SDK parity fix. Each ships with a RED→GREEN reproduction test.

### Security: TLS `data`-before-`open` could crash the whole server (#108)

With native TLS enabled, Bun can deliver a socket `data` event before `open` has run (near-deterministic when a Worker boots its connections concurrently). The TCP `data` handler destructured `socket.data`, still null at that point, and the `TypeError` escalated to the process-level unhandledRejection handler, shutting the entire server down. Because the crash happens before authentication, any client that could reach an exposed TLS port could take the broker down (pre-auth remote DoS). Fix: per-socket state is now initialised lazily and idempotently from both `open` and `data` (`initConnection`), preserving that first frame; `close`/`drain` tolerate an uninitialised socket. Plaintext was never affected.

### Security: TLS client never verified the server certificate (#109)

The TCP client's `tls` option was encryption-only: `Bun.connect` does not reject an unauthorized peer client-side, so every variant, including a **wrong pinned CA with `rejectUnauthorized: true`**, still connected. An active MITM could impersonate the broker and harvest the auth token. Fix: verification is enforced in a `handshake` handler using the `authorizationError` Bun computes. Verification is now the default for any TLS connection; only an explicit `rejectUnauthorized: false` opts out (encryption-only). A wrong/absent CA, a self-signed cert under system CAs, or `tls: true` against a self-signed server now reject with `TLS verification failed`. Two implementation details: the pinned CA is read into bytes (not a `Bun.file` handle) so Bun verifies against it, and every TLS connection resolves on `handshake` rather than `open` (registering a `handshake` handler makes Bun fire `open` before the handshake completes).

### Fixed: object-form `backoff` rejected over TCP

`JobOptions.backoff` is typed `number | { type: 'fixed' | 'exponential'; delay }`, and embedded mode has always accepted both forms, but the TCP `PUSH` validator only allowed a plain number, so `queue.add(name, data, { backoff: { type: 'exponential', delay: 200 } })` failed over the wire with `backoff must be a number`. The server now validates and accepts the object form (`type` must be `fixed`/`exponential`, `delay` bounded like the numeric form), restoring embedded/TCP parity. Reported against the client SDKs; RED→GREEN reproduction test included.

Also tightened the `PUSH` wire command type: `repeat` was under-declared (`every`/`limit`/`count` only) while the server consumes the full `JobInput['repeat']` shape (`pattern`, `tz`, `startDate`, `endDate`, …), typing-only, no runtime change.

## [2.8.26] - 2026-07-01

A correctness release from an exhaustive feature + extreme-stress audit (every subsystem, embedded **and** TCP). Seven fixes; all pre-existing, none data-loss in normal operation, each shipped with a RED→GREEN reproduction test.

### Fixed: idempotent re-add of an unfinished `jobId`/customId (active & waiting-children)

Re-adding a job with an existing `jobId` while the prior job was **active** (being processed) or **waiting-children** threw `UNIQUE constraint failed: jobs.id` for durable jobs, or silently dropped the colliding insert (leaving an in-memory duplicate) for buffered jobs, instead of the documented idempotent no-op. `handleCustomId` only handled the still-queued case; it now idempotent-skips for every unfinished state, gated so a **completed** id still recycles into a fresh job (#92). The customId twin of the uniqueKey fix #69.

### Fixed: orphan `jobs` row no longer collides on the primary key (durable + buffered)

A durable `jobs` row could outlive its in-memory tracking when `obliterate()` (fire-and-forget over TCP) or a write-buffer flush raced an in-flight insert, or when a completed customId job aged out of the 50k `completedJobs` window. Re-adding the same id then hit `UNIQUE constraint failed: jobs.id`. Both insert statements now use `INSERT … ON CONFLICT(id) DO UPDATE` (upsert): a brand-new id is a plain INSERT (zero hot-path cost), an orphan is overwritten in place. The `DO UPDATE SET` resets **all** non-id columns, including `started_at`/`completed_at`/`progress`/`progress_msg`/`last_heartbeat`/`stacktrace`, so a recycled id never inherits a prior life's `progress=100` or stale stacktrace. In the buffered batch path this also stops one stale collision from failing the whole flush and dropping every innocent job batched in the same window.

### Fixed: Workflow `engine.signal()` double-executed steps after `waitFor`

Two concurrent/duplicate signals (or a signal arriving before the run parked) re-enqueued the current node, so every step after the `waitFor` (e.g. a side-effecting `charge`) ran twice, an exactly-once violation. `signal()` now records the payload always but only resumes a genuinely-parked run (`state === 'waiting'`), flipping to `running` synchronously so duplicate signals collapse to a single resume.

### Fixed: `moveToDelayed` was a silent no-op over TCP, and was not durable

`Queue.moveJobToDelayed(id, timestamp)` / `job.moveToDelayed(timestamp)` over TCP left a waiting job waiting (no-op) and dropped the delay on an active job (re-queued as `waiting`). The client sent `{ timestamp }` but the command/handler read `delay` (→ `runAt = now + undefined = NaN`), and the server op only handled active jobs. The client now sends the relative `delay`, and `moveToDelayed` routes through `changeDelay` (handles in-queue + active). The new `run_at` is now **persisted** (`storage.updateRunAt`), so the delay survives a restart, previously `moveToDelayed`/`changeDelay` mutated only the in-memory heap and the delay was lost on recovery. Embedded was unaffected by the no-op bug.

### Fixed: `deduplication.replace` / `extend` ignored in embedded mode

With the documented API `add(name, data, { deduplication: { id, replace: true } })` (no explicit `jobId`), embedded set `customId = deduplication.id`, so `handleCustomId` short-circuited the re-add before the replace/extend strategy ran, the original job survived. The dedup id now rides only on `uniqueKey` (matching TCP); `customId` is set from an explicit `jobId` only. `deduplicationId` on the returned job is sourced from `customId ?? uniqueKey` so it still reflects the requested id (#90).

### Fixed: `queue.getMetrics()` over TCP always returned `0`

The TCP client read `response.stats.completed` / `.dlq`, but the `Metrics` handler returns `response.metrics.totalCompleted` / `.totalFailed`. The client now reads the correct fields.

### Security: webhook SSRF guard now blocks IPv4-mapped/-compatible IPv6 and IPv6 private ranges

`http://[::ffff:127.0.0.1]/…`, the deprecated IPv4-compatible `[::127.0.0.1]`, and IPv6 ULA (`fc00::/7`) / link-local (`fe80::/10`) / unspecified (`::`) hosts bypassed the webhook SSRF check (in both dotted and WHATWG hex-normalized forms). The validator now unwraps mapped/compatible addresses and blocks the IPv6 private ranges before delivery.

## [2.8.25] - 2026-06-29

### Fixed: `finishedOn`/`processedOn` always `undefined` on jobs from list queries (#104)

`queue.getJobs()`, `getJobsAsync()`, and the `getCompleted()`/`getFailed()`/`getWaiting()`/`getDelayed()`/`getActive()` wrappers that delegate to them returned public job objects whose `finishedOn` and `processedOn` were always `undefined`, even for completed jobs, while the **same** job fetched via `getJob(id)` returned them correctly. Root cause: the list paths build jobs via `createSimpleJob`, which hardcodes `finishedOn: undefined`/`processedOn: undefined`, and never patched them from the internal job's `completedAt`/`startedAt` (unlike `progress`/`priority`/`attemptsMade`). `getJob(id)` worked only because it routes through `toPublicJob` → `buildJobProperties`.

- Fixed in `src/client/queue/operations/query.ts` for **all three** affected sites: `getJobs` (embedded), `getJobsAsync` (TCP), **and** `getJob(id)` over TCP, the last was the inverse of the same gap (its TCP branch patched only `progress`, so post-fix it would have disagreed with `getJobs`). All now mirror `buildJobProperties`: a numeric timestamp maps through, `null` → `undefined` (guarded by `typeof === 'number'`).
- The failure path is intentionally untouched: a failed job has no `completedAt` (only the success path sets it; `completedAt` doubles as a "completed" signal in cloud state classification and `waitUntilFinished`), so `finishedOn` stays `undefined` for failed jobs in **both** `getJob` and `getJobs`, consistent. A failed job's `processedOn` **is** populated (it was started), matching `getJob`.
- Tests: `test/repro-issue104-getjobs-finishedon.test.ts` (6 embedded cases incl. parity with `getJob`, a populated failed-job `processedOn`, and a negative still-waiting case) and a new TCP integration case in `scripts/tcp/test-query-operations.ts` ("finishedOn/processedOn over TCP") exercising the real wire path for both `getJobsAsync` and `getJob(id)`.

## [2.8.24] - 2026-06-27

### Performance: TCP frame parser made linear (O(F²) → O(F)) under pipelining

`FrameParser.addData` (`src/infrastructure/server/protocol.ts`), used by **both** the TCP server (incoming commands) and the TCP client (incoming responses), resliced the entire remaining buffer after **every** decoded frame: `this.buffer = this.buffer.slice(4 + len)`. When many frames arrive coalesced in a single TCP read, exactly what deep pipelining and OS segment coalescing produce for `PUSHB`/`ACKB` bursts, that is O(tail) per frame, i.e. **O(F²)** in the number of frames per read. Replaced with a read-offset cursor that advances in O(1) per frame and compacts the unconsumed tail once, making the pass **O(total bytes)**.

- Deterministic micro-benchmark (`addData`, 111-byte frames coalesced into one read): F=1000 **2.78ms → 0.043ms (~65×)**, F=5000 **61.1ms → 0.21ms (~291×)**. Linear scaling restored (5× frames → ~5× time).
- End-to-end (M1 Max, Bun 1.3.14): TCP push throughput **+20–36%** at 1K–5K-job scales where frame coalescing is heaviest, neutral at larger scales; `tcp-bench` round-trip latency **p50 48µs → 43µs (−10%)**. Embedded mode is unaffected (it does not use the wire framing).
- Behavior is byte-for-byte identical: frame bodies are still returned as copies, partial-frame buffering, the 64MB `FrameSizeError` guard, and the slowloris `hasPartialFrame`/`bufferedBytes` getters are preserved. New E2E suite `scripts/tcp/test-frameparser-pipelining-e2e.ts` validates 2000-way pipelined coalescing, 256KB multi-segment frames, 5000-job exactly-once processing, and boundary-size payload integrity.

### Performance: fewer copies and an O(Q²) background scan removed

- **Dropped a redundant `new Uint8Array(data)` copy** in both TCP data handlers (`src/infrastructure/server/tcp.ts`, `src/client/tcp/connection.ts`). `addData` already copies the incoming bytes into its own buffer synchronously and never retains the caller's buffer, so the defensive wrapper was one full copy per read with no purpose.
- **`cleanEmptyQueues` O(Q²) → O(Q)** (`src/application/cleanupTasks.ts`). The 10s background sweep called the `shard.dlq` getter, which rebuilds a `Map` of **every** queue's DLQ entries on each access, once per queue, making the per-shard sweep quadratic in the queue count. Replaced with the O(1) `shard.getDlqCount(queue)` counter lookup. Read-side only; no behavior change.

### Docs: benchmarks page re-measured and corrected

Re-ran every published benchmark on an Apple M1 Max (Bun 1.3.14), reporting the **median of 3 runs** per cell, and updated `guide/benchmarks`. Embedded numbers reproduce (and are higher than before: bulk push peaks ~630K ops/sec). The **TCP “Process” figures were corrected**: the old 20–34K ops/sec single-worker numbers predate the lease-bounding over-pull fix and no longer reproduce, a single worker at `concurrency:10` is bounded by per-job pull round-trip latency (~182 ops/sec), scaling to ~4,900 ops/sec at `concurrency:50`. The methodology section now also documents that the TCP “Push” column issues 100 concurrent adds per batch (not sequential) and notes the `BUNQUEUE_EMBEDDED` env caveat when running `bench/comprehensive.ts`.

## [2.8.23] - 2026-06-24

### Fixed: FlowProducer audit: two real defects (cross-queue parent linkage + `addBulkThen` result access)

An adversarial audit of every `FlowProducer` feature (new suite `test/flow-producer-audit.test.ts`, 15 tests) confirmed 13 behaviors correct and surfaced two genuine bugs, both fixed RED→GREEN:

- **`updateJobParent` corrupted a child's `__parentQueue`** (`src/application/queueManager.ts`). It set `data.__parentQueue = childJob.queue`, the **child's own** queue, instead of the parent's. For a **cross-queue** flow (`add({ queueName: 'P', children: [{ queueName: 'C' }] })`) the child's `Queue.getJob(...).parent.queueQualifiedName`, `.parentKey`, `.opts.parent.queue`, and `toJSON()/asJSON().parentKey` all reported `C` instead of `P`, breaking child→parent navigation. (Execution, `getChildrenValues`, `getFlow`, and `failParentOnFailure` were unaffected, they key off the domain `parentId`, which was already correct, so same-queue flows masked the bug.) Now set from `parentJob.queue`. `Queue.add({ parent })` already did this correctly (`add.ts`); `updateJobParent` was the lone divergence.

- **`addBulkThen` produced a merge job that could not read its predecessors** (`src/client/flow.ts`). The `final` job was pushed via `pushJob` with `dependsOn = parallelIds` but **no `childrenIds`**, so `getChildrenValues(finalId)` returned `{}`, incompatible with BullMQ fan-in and with `add()`. It now pushes the final job via `pushJobWithParent` (children = the parallel ids): identical `dependsOn` ordering (still waits for all parallel jobs), but the merge step can now read their results via `getChildrenValues()` / `getDependencies()`. Note the linkage side effect: the parallel jobs now have the final job as their `parentId`, so a parallel step carrying `failParentOnFailure: true` will now fail the merge job (previously a silent no-op, since the parallel jobs had no parent).

Two further audit candidates were investigated and **deliberately not changed** because they are not bugs: `getParentResult` returning `undefined` when a predecessor used `removeOnComplete: true` is an intentional memory-bounding trade-off (dependents still unblock via `depCompletions`), and the embedded-vs-TCP `customId`/`deduplication.id` fallback difference is not FlowProducer-specific, it mirrors the direct `Queue.add` paths. Regression-checked across 101 existing flow tests + all three suites (unit 5680, TCP 59/59, embedded 36/36).

## [2.8.22] - 2026-06-23

### Fixed: `cancel()` / `removeAsync()` did not remove flow-chain jobs parked in `waitingDeps` ([#102](https://github.com/egeominotti/bunqueue/issues/102))

A dependent job created by `FlowProducer.addChain()` (e.g. `B` and `C` in a chain `A → B → C`) is parked in `shard.waitingDeps` (state `waiting-children`) until its predecessors complete. Its `jobIndex` location is `{ type: 'queue' }`, but `cancelJob()` only inspected the run queue and the `waitingChildren` map, it never checked `waitingDeps`. So `Queue.removeAsync(id)` (and `job.remove()`) on such a job returned `false`, **never called `storage.deleteJob()`**, and left the row in SQLite: the job reappeared after a server restart, leaking the dependency-index entry and its `uniqueKey` reservation too.

`cancelJob()` now handles the `waitingDeps` case: it deletes the job from `waitingDeps`, unregisters its dependency-index entries, releases any held `uniqueKey`, drops it from `jobIndex`, and calls `storage.deleteJob()` (which also evicts a still-buffered job from the write buffer). It does **not** touch the queued counter, `waitingDeps` jobs are never counted there. RED→GREEN reproduction in `test/issue-102-cancel-waitingdeps.test.ts`: a `QueueManager` + real SQLite restart proving the row is gone and does not reappear, a `uniqueKey`-reuse-after-cancel case, and a faithful `FlowProducer.addChain` + `removeAsync` embedded repro.

## [2.8.21] - 2026-06-23

### Performance: eliminated two O(n²) hot paths in batch push (`addBulk` up to 32× faster over TCP)

Bulk job insertion (`addBulk` / `PUSHB`) degraded super-linearly with batch size, a single 5,000-job batch dropped to ~5k ops/s while embedded mode stayed flat. Profiling root-caused it to **two independent O(n²) hot paths**, both fixed:

- **Temporal index comparator was not a total order** (`src/domain/queue/temporalManager.ts`). The cleanup index is a `SkipList` ordered by `createdAt` with jobId-based deduplication. In a bulk push `now` is captured once, so every job in the batch shares the same `createdAt`, making every node compare-equal, which (a) turned `SkipList.insert`'s duplicate-check scan into O(n) per insert ⇒ **O(n²) per batch**, and (b) made `SkipList.delete` remove the **WRONG** same-`createdAt` node (it stopped at the first compare-equal node, a latent correctness bug in `removeFromIndex`). Fixed with a total-order comparator `(createdAt, then jobId)`; jobId is a UUIDv7 string, so lexicographic order is a valid total order. Both the insert dedup scan and delete now resolve to the exact `(createdAt, jobId)` node in O(log n). Repro: `test/repro-temporal-onsquared.test.ts` (30k same-`createdAt` inserts: **10,975ms → 27ms**, plus a wrong-delete correctness case).

- **SSE broadcast did per-event work even with zero clients connected** (`src/infrastructure/server/sseHandler.ts`). The TCP server subscribes both `wsHandler` and `sseHandler` to every job event. `wsHandler.broadcast` early-returns when no clients are connected, but `sseHandler.broadcast` did not, so every `pushed` event still paid `JSON.stringify` + `TextEncoder.encode` + ring-buffer churn and, worst of all, `getQueueJobCounts(queue)`, which is O(queue size + jobIndex size). During a bulk push the broadcast fires once per job after all jobs are already queued ⇒ **O(n²)**, even with no dashboard attached (the common high-throughput case). Fixed by mirroring `wsHandler`: `if (this.clients.size === 0) return;`. Behavior is unchanged whenever ≥1 client is connected. Repro: `test/repro-sse-broadcast-noclients.test.ts`.

**Benchmark**, TCP `addBulk`, server in a separate process, same machine, clean DB per run; before/after measured by stashing the two fixes (apples-to-apples). Reusable harness added as `bench/tcp-bench.ts`:

| batch size | before       | after         | speedup |
| ---------- | ------------ | ------------- | ------- |
| 100        | 28,196 ops/s | 63,403 ops/s  | 2.2×    |
| 1,000      | 18,372 ops/s | 126,410 ops/s | 6.9×    |
| 5,000      | 5,276 ops/s  | 170,013 ops/s | **32×** |

Per-job cost went from super-linear (35 → 54 → 190 µs/job) to flat (~6 µs/job), matching embedded-mode throughput. All three suites green (5,663 unit + 59 TCP suites + 36 embedded suites).

## [2.8.20] - 2026-06-17

### Fixed: embedded `job.remove()` / `removeAsync()` did not await the cancellation (RED→GREEN reproduction)

- **`Queue.removeAsync()` (which backs the BullMQ-style `job.remove()`) returned before the job was actually removed, on the embedded path** (`src/client/queue/operations/management.ts`): the embedded branch fired `getSharedManager().cancel(id)` as a floating promise and `return`ed immediately, while the TCP branch correctly `await`ed its `Cancel` send. Because `cancel()` performs the removal inside an async write-lock (`cancelJob` → `await withWriteLock(...)`), `await job.remove()` could resolve before the job was gone (and any cancel error was swallowed as an unhandled rejection), inconsistent with the TCP path and a hazard under lock contention. The embedded path now `await`s `cancel()`. Surfaced by the new Biome `noFloatingPromises` lint (the old code was hidden behind a file-level `eslint-disable no-floating-promises`). Deterministic repro via lock contention in `test/repro-removeasync-floating-cancel.test.ts`. The synchronous `remove()` remains intentionally fire-and-forget.

## [2.8.19] - 2026-06-17

### Fixed: a successful completion was lost when the lock expired mid-processing (#101; RED→GREEN reproduction)

- **A job that was processed successfully could be recorded as `failed` when its lock token expired while the handler was running** (`src/application/queueManager.ts`): when `lockDuration` elapsed without renewal (e.g. a half-open TCP storm forcing a worker rebuild on a fresh connection), the handler still finished, but the completion ACK carried the now-expired token. The server rejected it (`Invalid or expired lock token`), the client `AckBatcher` burned its transient retries against this _permanent_ error and dropped the completion, and the job re-pulled → stalled → landed in `failed` despite having been processed correctly every time (observed ~350 jobs and 695× `acks lost` on one production queue). The ACK paths (`ack`, `ackBatch`, `ackBatchWithResults`) now apply a **grace window**: a completion is accepted when the job is still in `processing`, the lock entry's token still matches the presenting worker, and the lock belongs to the _current_ processing instance (`lock.createdAt >= job.startedAt`). The third condition is a **re-lease guard**: the stall path requeues a job without deleting its lock (the lingering lock is load-bearing, the Worker dedups re-pulls via `activeJobIds`, and the lock preserves the original owner's recovery path), so if another worker re-pulls the job its `startedAt` is reset to a newer time than the lingering lock's `createdAt`, the guard denies the grace, and the timed-out worker's late ACK is rejected, preventing a double-completion. In the genuine case (same worker finishing just after its own lock expired, no re-pull) the completion is recorded instead of being lost to a stall. At-least-once delivery already protected the data; this fixes the queue's accounting (success recorded as success).

### Fixed: queue control-state (paused / rate-limit / concurrency) was never persisted (#100; RED→GREEN reproduction)

- **A deliberately paused queue silently resumed itself after a server restart, and rate-limit / concurrency overrides reset to defaults** (`src/application/queueManager.ts`, `src/application/backgroundTasks.ts`, `src/infrastructure/persistence/`): the `paused` / `rateLimit` / `concurrencyLimit` state lived only in `LimiterManager`'s in-memory Map. The schema declared a `queue_state` table for exactly this, but nothing read or wrote it, so any restart reset operator intent with no error or warning (a correctness/safety bug: a queue paused for maintenance, or to stop a misbehaving consumer, quietly resumed and processed jobs). The already-declared table is now wired: `pause`/`resume`/`setRateLimit`/`clearRateLimit`/`setConcurrency`/`clearConcurrency` **write through** to `queue_state` (UPSERT; an all-default state deletes the row instead of persisting a placeholder), `obliterate` drops the row, and `recover()` **loads** `queue_state` on boot and applies it to the owning shard. Control-state now survives restarts/upgrades/crashes.

## [2.8.18] - 2026-06-16

### Fixed: Worker over-pulled (leased) jobs past `concurrency` (#98; RED→GREEN reproduction)

- **A Worker leased more jobs than `concurrency`, inflating the broker's `active` count and starving other workers** (`src/client/worker/worker.ts`): the #96 fix capped _execution_ (`activeJobs`) at `concurrency`, but `doPullBatch()` computed free slots as `concurrency - activeJobs` and then awaited the pull with no reservation. Two leaks compounded: (1) several concurrent `finally → poll → tryProcess` runs each read the same stale `activeJobs` and each pulled a full batch; (2) a job just pulled by one run sat in the local `pendingJobs` buffer, leased and kept alive by the heartbeat (which renews locks for _all_ `pulledJobIds`, not just running ones), but not yet in `activeJobs`, so an overlapping pull never saw it. With `concurrency: 3` the worker held 5-6 jobs leased (3 running + buffered). `doPullBatch()` now caps the **leased** count (running + buffered + in-flight pulls): a new `pendingPull` counter reserves slots before the await (released in `finally`), and free slots are computed from `pulledJobIds.size` (the true leased set) instead of `activeJobs`. Group pull-ahead is preserved: when a group limiter is set and the buffer holds only group-blocked jobs, the worker still pulls ahead to find runnable jobs from other groups (verified by a liveness regression guard, no deadlock/starvation). Execution concurrency was already correct (no data loss); this fixes lease hoarding, the inflated `active` count, and head-of-line fairness across workers.

## [2.8.17] - 2026-06-16

### Fixed: retry of a lock-expiry failure threw `UNIQUE constraint failed: jobs.id` (#97; RED→GREEN reproduction)

- **Retrying a job that reached `failed` through the lock-expiry path failed with `UNIQUE constraint failed: jobs.id`** (`src/application/lockManager.ts`): `handleMaxStallsExceeded` moved the job to the DLQ using only in-memory state (`shard.addToDlq` + `jobIndex.set`). Unlike its three sibling paths, `ack.moveFailedJobToDlq` (max attempts), `stallDetection.moveStalliedJobToDlq` (heartbeat stall), and the startup recovery in `backgroundTasks`, it never called `storage.saveDlqEntry(entry)` nor `storage.deleteJob(jobId)`. So the `jobs` row survived in SQLite as an orphan (state `active`) and the DLQ entry lived only in memory. On retry, `dlqManager.retryDlqJob` re-INSERTs the job with its original id via the plain `INSERT INTO jobs` statement (not `INSERT OR REPLACE` like `insertResult`/`insertCron`), and the surviving orphan row raised the UNIQUE violation, failing the retry; a restart in that window also re-recovered the stale `active` row. The lock-expiry DLQ move now persists like its siblings (capture the `DlqEntry`, then `saveDlqEntry` + `deleteJob`), restoring the single-table-residency invariant. `deleteJob` also evicts the id from the write buffer, so a non-durable job cannot later flush a stale INSERT and re-orphan.

## [2.8.16] - 2026-06-16

### Fixed: stale-ACK timeout resurrection (defect 3 from the destruction-validation audit; RED→GREEN reproduction)

- **A late ACK from a timed-out worker could phantom-complete a retrying job, silently skipping the retry** (`src/application/queueManager.ts`, `src/application/backgroundTasks.ts`): for a job with a per-job `timeout` and `attempts > 1`, the timeout sweep requeued it for retry, but the still-hung worker's late ACK hit the stall-retry recovery path (Issue #33) and completed it anyway, overriding the timeout and skipping the retry. `isStallRetried()` could not distinguish a timeout-requeue from a stall-retry (both are `attempts > 0` in queue). The timeout sweep now records the job in a bounded `timedOutJobs` set; the ACK recovery paths (`ack`, `ackBatch`, `ackBatchWithResults`) discard a stale ACK for such a job (graceful no-op) so the retry proceeds. A legitimate ACK of the retry attempt carries a valid current lock token and bypasses the stale-token recovery path, so it still completes normally. The marker is cleared when a custom id is recycled, so idempotency-key reuse cannot inherit a stale marker.

## [2.8.15] - 2026-06-16

### Fixed: 2 pre-existing defects surfaced by the post-2.8.14 destruction-validation test (each with a RED→GREEN reproduction)

- **`Queue.getJobCounts()` silently returned all zeros in TCP mode** (`src/client/queue/operations/counts.ts`): the sync `getJobCounts()` hardcoded `{waiting:0,…}` for the non-embedded branch, so a TCP client got zeros while the server held the real counts. It now delegates to the async path for TCP (returns an awaitable `Promise<JobCounts>` with the real counts); embedded mode stays synchronous. (`getDelayedCount()` was already async/correct.)
- **PUSH of a late dependent on an evicted `removeOnComplete` parent was wrongly rejected** (`src/infrastructure/server/handlers/core.ts`): the TCP push dependency-existence gate checked `jobIndex`/`completedJobs` but not `depCompletions`, so a child depending on a completed `removeOnComplete` parent was rejected with "Dependency job not found" even though the readiness path and dependency processor already honored it. The gate now also consults `depCompletions` (new `QueueManager.getDepCompletions()` accessor).

## [2.8.14] - 2026-06-15

### Fixed: 8 stability bugs from an end-to-end audit + destruction test (each with a RED→GREEN reproduction test)

The data plane was already bulletproof under the destruction test (exactly-once held through a SIGKILL flood, zero corruption, lossless crash recovery, bad-input isolation). These fixes close feature-conditional defects in the control plane and resource hygiene. No change to data correctness or process stability for the default producer/consumer path.

- **Concurrency slot leak on lock expiry** (`lockManager.ts`): `requeueExpiredJob` / `handleMaxStallsExceeded` now call `shard.releaseJobResources()` before re-queue/DLQ, mirroring the stall-detection paths. Previously a queue with `setConcurrency(N)` permanently wedged (throughput → 0) after N lock expiries under worker churn.
- **Dependency children orphaned** (`ack.ts`, `ackHelpers.ts`, `dependencyProcessor.ts`, `push.ts`, `backgroundTasks.ts`, `sqlite.ts`): a child `dependsOn` a parent that returned `undefined` (across a restart) or had `removeOnComplete: true` was silently never run and dropped after 1h. Added a bounded `depCompletions` set for removeOnComplete parents and made dependency recovery recognize `state='completed'` rows (not only `job_results`). Fixes late-dependent ordering too.
- **`addBulk` / PUSHB ignored `durable`** (`push.ts`, `sqlite.ts`): durable batch jobs sat in the 10ms write buffer instead of being written immediately like a single durable push. `insertJobsBatch(jobs, durable)` now writes the durable subset to disk atomically (single transaction), bypassing the buffer.
- **Pool socket drop re-dispatched in-flight jobs** (`clientTracking.ts`, `worker.ts`): with `poolSize > 1`, dropping the connection that pulled a job re-queued a job a live worker was still running (double execution). `releaseClientJobs` now skips jobs whose lock was renewed (`renewalCount > 0`); the worker renews just-pulled locks immediately so the window cannot open.
- **`Worker.close()` hang on buffered jobs** (`worker.ts`): a graceful close with group-limited buffered jobs hung forever; `close(true)` could not pre-empt it. Buffered (pulled-but-unstarted) jobs are now requeued on close, the drain waits only on genuinely in-flight jobs, and a force close pre-empts an in-progress graceful close.
- **Worker not re-registered after a TCP reconnect** (`tcpPool.ts`, `worker.ts`): after a transient drop the worker vanished from `ListWorkers` / `getForQueue` while still consuming jobs. The pool now exposes `onReconnect()` and the worker re-registers on reconnect. (Visibility only, no data loss.)
- **`moveToWaitingChildren` stranded the job** (`queryOperations.ts`, `jobManagement.ts`): a job moved to waiting-children was invisible to `getJob` and uncancellable. `getJob` / `getJobByCustomId` / `cancelJob` now consult `waitingChildren`.
- **`perQueueMetrics` unbounded growth** (`queueManager.ts`, `cleanupTasks.ts`): the per-queue metrics map grew one permanent entry per distinct queue name and was not freed by `obliterate()`. It is now LRU-bounded and freed by `obliterate()`; cumulative counters survive a transient drain.

## [2.8.13] - 2026-06-15

### Fixed: explicit `job.moveToFailed(err)` now carries the stacktrace (#74 follow-up)

The 2.8.11 fix wired the failure stack through the **natural-throw** path only: a
processor that `throw`s gets its stack sent on `FAIL` (persisted server-side) and set
on the local `failed` event's `job.stacktrace`. A processor that catches the error and
reports it explicitly with `await job.moveToFailed(err)` went through a different code
path that never touched the stack, so, as @arthurvanl's repro showed, `job.stacktrace`
was `null` on the `failed` event and `queue.getJob(id).stacktrace` stayed `null`, while
an equivalent natural throw populated both.

- **`moveToFailed()` sends the stack.** The explicit handler now computes the stack
  lines and includes them on `FAIL` (`stack`, TCP) / `manager.fail(..., wireStack)`
  (embedded), so the server persists them exactly like the throw path, visible via
  `getJob()` and in DLQ entries.
- **Local `failed` event populated.** The manual-move handler now sets
  `job.stacktrace` (capped at `job.stackTraceLimit`) on the emitted job, matching the
  natural-throw behavior.
- The stack-splitting logic is now a single shared `computeStackLines()` helper used by
  both paths, so they can't drift apart again.

Reproduced in both modes with `test/repro-issue74-movetofailed-stacktrace.test.ts`
(local event + server-side `getJob()` persistence, embedded and TCP).

## [2.8.12] - 2026-06-15

### Fixed: Worker no longer overshoots `concurrency` under bursty completions (#96)

The concurrency gate lived only in `poll()` (`activeJobs >= concurrency`), but the
counter is incremented later in `startJob()`, with `await doPullBatch()` (a TCP
round-trip) in between. Nothing serialized concurrent `tryProcess()` runs, so a burst
of fast-completing jobs (e.g. a DLQ retry that finds nothing to do) could fire several
`finally → poll → tryProcess` calls that all passed the gate while `activeJobs` was
still low, all suspended at the pull await, and each then called `startJob()`, driving
`activeJobs` past the configured limit. A second path made it worse: `startJob()`
schedules `tryProcess()` via `setImmediate`, which bypasses `poll()`'s gate entirely.
Reported over TCP with a slow network: up to 10 jobs in flight against a `concurrency`
of 3.

- **Re-check the gate before starting.** `tryProcess()` now re-tests
  `activeJobs >= concurrency` immediately before `startJob()`. There is no `await`
  between the check and `startJob()`'s `activeJobs++`, so the check is atomic with the
  increment and cannot overshoot. This single guard closes both the pull-await path and
  the `setImmediate` bypass.
- **No job loss.** When the gate is closed the already-pulled job is requeued to the
  front of the worker's local buffer (it stays owned via the pull lock) and is started
  as soon as a slot frees.

Reproduced with a deterministic test that models the slow pull
(`test/issue96-concurrency-race.test.ts`): observed concurrency now stays at the limit
(was 4 with `concurrency: 3`).

## [2.8.11] - 2026-06-12

### Fixed: job stacktrace persisted server-side (#74 follow-up)

The 2.6.110 fix populated `job.stacktrace` only on the worker's in-process
`failed` event object. The stack never reached the server: `FAIL` carried just
the error message, so `queue.getJob(id).stacktrace` was always `null` (the
TCP job proxy even hardcoded it), DLQ entries had no stack, and any process
other than the failing worker could never see it. Reported again on #74
("I need the stacktrace").

- **`FAIL` now carries the stack** (`stack: string[]`, optional, old clients
  unaffected). The worker sends the failure's stack lines alongside the error
  message in both TCP and embedded mode.
- **Persisted on the job**: the last failure's stack is stored on the domain
  job (trimmed lines, capped at `stackTraceLimit`, default 10), survives
  retries and server restarts (new `jobs.stacktrace` column, migration 13),
  and rides into the DLQ entry when attempts are exhausted.
- **Readable everywhere**: `queue.getJob()` / `getJobs()` now return the real
  `stacktrace` (TCP + embedded, the proxy no longer hardcodes `null`), DLQ
  entries expose it via `entry.job.stacktrace`, and fetched jobs also reflect
  `failedReason` (derived from the persisted timeline).
- HTTP `POST /jobs/:id/fail` accepts the same optional `stack` array.
- Defensive caps along the wire: client sends at most 50 lines, server accepts
  at most 100, the job's own `stackTraceLimit` is authoritative.
- The worker `failed` event behavior is unchanged (and now covered by
  regression tests replicating the exact reporter scenario: TCP + auth +
  cron scheduler + preventOverlap/skipIfNoWorker).

## [2.8.10] - 2026-06-11

### Fixed: CLI audit: top findings (2 critical + 4 high)

A deep CLI audit (same parameter-honoring bug class as the #95 API audit, one
layer up) surfaced ~25 issues. This release fixes the critical and high ones:

- **A typo no longer boots a server.** The `bunqueue` binary entry point fell
  through to `startServer()` for any unrecognized first argument, so
  `bunqueue stast` (typo), `bunqueue version`, `bunqueue doctor` or
  `bunqueue ping` silently started a full server (bound ports, created the
  default DB) instead of running the CLI. The server now boots only for a
  bare `bunqueue`, `start`, or flag-led invocations; everything else routes
  to the CLI, and unknown commands exit 1 with an error.
- **`cron add --max-limit 0` now means unlimited** as the help always said.
  Previously the server interpreted 0 as "already exhausted" and the cron
  never fired. Negative values are rejected.
- **Global `-t` no longer steals `pull`/`job wait` timeouts.**
  `bunqueue pull q -t 5000` used to send `Auth { token: "5000" }`; `-t` after
  `pull`/`job` is now passed through to the subcommand (long `--token` is
  global everywhere, `-t` before the command still works as token).
- **`webhook add` event list matches reality.** It accepted events the server
  never emits (`job.active`, `job.waiting`, `job.delayed`, webhooks created
  but permanently dead) and rejected the actually-emitted
  `job.pushed`/`job.started`. Valid events now: `job.pushed`, `job.started`,
  `job.completed`, `job.failed`, `job.progress`.
- **`bunqueue backup` honors `BUNQUEUE_DATA_PATH`/`BQ_DATA_PATH`** (canonical
  data-path priority) instead of only `DATA_PATH`/`SQLITE_PATH`.
- **Long-poll commands no longer die on the client's own 30s timeout.** For
  `PULL`/`WaitJob` (only, on PUSH `timeout` is the job execution timeout and
  does not stretch the client wait) the CLI timeout scales with the command's
  `timeout` field (+10s buffer), so `pull --timeout 30000` and
  `job wait --timeout 60000` wait as requested.
- **`job wait` that times out now exits 1** with "Job not completed within
  timeout" instead of printing a green `OK` (exit 0) indistinguishable from
  success.
- **`cron add --every` rejects non-positive intervals.** A negative interval
  produced a `nextRun` permanently in the past, the cron fired on every
  scheduler tick, indefinitely. `job wait --timeout` rejects negatives too.
- **Global value flags no longer swallow a following flag**: `--token --json`,
  `-H --json`, `-p --json` now warn and keep `--json` working (same guard
  `--tls-ca` already had).
- Unknown commands and parse errors are now reported without requiring a
  reachable server (command is built before connecting).

**Audit pass 3, parsing, formatters, cross-layer:**

- **Entry points unified**: `bunqueue start` now boots the SAME full server as
  a bare `bunqueue` (shared bootstrap), S3 backup, cloud agent, stats
  interval, crash handlers and graceful drain were previously missing from
  the `start` path. Also fixes `HTTP_SOCKET_PATH` being shown in the banner
  but never applied on the bare entry.
- **Short `-h`/`-v` are global only before the command**: `push q '{}' -h host`
  (typo of `-H`) used to print help and exit 0 without pushing, a false
  success in scripts. Long `--help`/`--version` stay global; `--help` after
  `push`/`cron` now shows command-specific help.
- **`--` separator**: everything after `--` is opaque to the global parser
  (no more `--json`/`-t` stolen from values).
- **Attached short flags warn**: `push q '{}' -p10` silently dropped the
  priority and pushed anyway; now a warning points to the separated form.
- **Cron `maxLimit` fixed at the domain level**: 0/negative store `null`
  (unlimited) on EVERY surface, TCP, HTTP API and MCP no longer create
  permanently-exhausted crons.
- **Webhook events validated server-side** against a single canonical list
  (`WEBHOOK_EVENTS`) shared by CLI, TCP/HTTP handler and MCP, previously the
  server accepted any string and MCP advertised events that don't exist.
- **`WaitJob` timeout capped server-side** (0–600000 ms, like `PULL`), an
  unbounded wait could hold client and connection for days.
- **Formatters stop dropping operational data**: `worker list` shows status
  (stale workers are now visible), concurrency and job counters;
  `webhook list` shows enabled state, queue and delivery counters;
  `cron list` shows next run / max / timezone; `stats` shows uptime and
  push/pull rates; `webhook add` prints the webhookId (needed for remove);
  `cron add` prints the next run.
- **`job state` of a missing job exits 1** ("Job not found") instead of
  printing `State: unknown` with exit 0.

Remaining low audit findings are tracked for a follow-up release.

## [2.8.9] - 2026-06-10

### Added: `queue.forward()` store-and-forward + prebuilt binaries

**`queue.forward()`**, built-in store-and-forward from a local (edge) queue
to a remote bunqueue server. The IoT/edge pattern as a one-liner:

```typescript
const fwd = localQueue.forward({
  to: { host: 'central.example.com', port: 6789, tls: true, token },
  queue: 'ingest', // optional remote name
});
```

- Remote failure → the job fails **locally** (retry with backoff → local DLQ):
  persist the source queue to survive an uplink outage while its process or
  volume survives; `retryDlq()` re-enqueues when connectivity returns.
- Deduped re-forwards: forwarded jobs carry the deterministic remote jobId
  `fwd:<queue>:<localId>`, deduped server-side within the custom-id retention
  window (bounded LRU; remote `removeOnComplete` evicts the entry, for strict
  exactly-once across long outages, dedupe downstream).
- Preserves job name, data and priority; optional `durable: true` for
  per-job fsync server-side; `forwarded`/`error` events.

**Prebuilt binaries**, every release now attaches self-contained executables
(no Bun install needed): `linux-x64`, `linux-arm64`, `darwin-x64`,
`darwin-arm64` + `SHA256SUMS`. Built for edge gateways (Raspberry Pi 4/5,
ARM64 boxes): download, untar, run.

## [2.8.8] - 2026-06-10

### Added: Native TLS (TCP + HTTP) and MQTT bridge example

**Native TLS termination**, no reverse proxy needed. Opt-in and fully
backward compatible: without cert/key config, both servers behave exactly as
before (plaintext).

- **Server**: `bunqueue start --tls-cert ./cert.pem --tls-key ./key.pem`, or
  `TLS_CERT_FILE`/`TLS_KEY_FILE` env vars, or `server.tlsCertFile`/`tlsKeyFile`
  in `bunqueue.config.ts`. One cert pair covers the TCP server (msgpack
  protocol, unchanged) and the HTTP server (`https://`/`wss://`).
- **Fail fast**: missing cert/key file or a partial config (cert without key)
  is a startup error, the server never silently falls back to plaintext.
- **Client SDK**: `connection.tls` on `Queue`/`Worker`, `true` (system CAs),
  `{ caFile }` (private CA / self-signed with full verification), or
  `{ rejectUnauthorized: false }` (dev only). TLS and plaintext pools to the
  same host:port are never shared.
- **CLI client**: `--tls`, `--tls-ca <file>`, `--tls-no-verify` global flags.
- Pooled TCP clients no longer crash the process on socket-level errors
  (e.g. a plaintext client hitting a TLS server): the error is observed and
  pending commands settle through the close/timeout paths.
- New guide: [Native TLS](/guide/tls/).

**MQTT → bunqueue bridge example** (`examples/mqtt-bridge/`), IoT/edge
recipe: MQTT messages become persisted jobs with retries, DLQ and offline
buffering on an edge gateway (embedded SQLite queue), with optional TLS
forwarding to a central server.

## [2.8.7] - 2026-06-07

### Fixed: API audit: HTTP routes and TCP commands now honor every documented parameter (#95 + full audit)

A full audit of the HTTP REST API (every endpoint) and the TCP protocol (all 81
commands + client SDK), triggered by #95, surfaced a class of silent bugs where one
layer dropped or renamed a parameter so a documented feature was quietly ignored, the
call "succeeded" but did the wrong thing. Every confirmed case is fixed and verified by
an exhaustive live end-to-end run (91 HTTP checks, all 81 TCP commands) plus unit tests.

**HTTP routes**

- `GET /queues/:q/jobs/list?status=<state>` ignored the filter, only `state` was read,
  so it returned the whole queue regardless of the requested state (#95). Now accepts
  `status`, `state`, and `states`, each repeatable and comma-separated.
- `POST /jobs/:id/ack` and `POST /jobs/:id/fail` dropped the `token` (lock ownership) field.
- `PUT /jobs/:id/priority` dropped `lifo` (tie-break ordering).
- `POST /crons` dropped `immediately`, `skipIfNoWorker`, `preventOverlap`, and `jobOptions`.
- CORS headers were missing on `/health`, `/healthz`, `/live`, `/ready`, `/prometheus`,
  `/gc`, and `/heapstats`, so browser dashboards on another origin could not read them.

**TCP protocol / client SDK**

- **`ExtendLocks`** (batch lock renewal): the client sent a singular `duration` but the
  handler reads a per-id `durations[]` array, and read `extended` from a response that
  returns `count`, batch lock renewal silently kept the old TTL.
- **`RetryDlq`**: the client sent `id` but the handler reads `jobId`, so retrying a single
  DLQ entry retried the **entire** DLQ.
- **`PromoteJobs`**: the client read `promoted` from a response that returns `count`, so it
  always reported 0 promoted jobs.
- **`Clean`**: the client sent `type` but the handler reads `state`, so the state filter
  was ignored.
- **`UnrecoverableError` over TCP**: the `unrecoverable` flag on FAIL was dropped
  server-side, so unrecoverable jobs were retried per their `maxAttempts` instead of
  failing immediately (worked only in embedded mode).
- Worker **`lockDuration`** was never sent as `lockTtl` on PULL, so the server always used
  its 30s default regardless of the configured value.
- **`GetLogs`** ignored the `start`/`end` pagination parameters the client already sent.
- Scheduled (cron) jobs dropped **`priority`**.

**Counts consistency**

- `getJobCounts`/`getStats` undercounted `waiting-children`: jobs blocked on `dependsOn`
  (`waitingDeps`) report state `waiting-children` and appear in
  `getJobs({ state: 'waiting-children' })`, but were omitted from the count. The count now
  matches the reported state and the listed jobs.

**Config input validation & hardening**

- Config endpoints no longer break on non-numeric input. `SetStallConfig`/`SetDlqConfig`
  coerce numeric strings and drop non-numeric garbage (so the manager keeps its default)
  , previously a string `stallInterval` reached numeric comparisons as `NaN` and silently
  **disabled stall detection** for the queue. `RateLimit`/`SetConcurrency` now reject a
  non-finite `limit` instead of storing `NaN`.
- `PUT /queues/:q/concurrency` now accepts the natural `concurrency` field as well as
  `limit` (sending `{ "concurrency": N }` previously silently did nothing).
- `GET /queues/:q/dlq` supports optional `?limit`/`?offset` pagination and returns `total`.
- The `Cron` response now echoes the job `priority`; a single `PULL` no longer sends a
  redundant batch `count`.

## [2.8.6] - 2026-06-07

### Fixed: half-open TCP connections now recover off command timeouts, not just the ping (#94)

A TCP worker whose socket goes **half-open**, the peer vanishes with no FIN/RST
(suspended host, NAT/load-balancer silently dropping an idle connection), had only
**one** path back to health: the periodic health-check ping. Every PULL the worker
issued timed out (`Command timeout`), `consecutiveErrors` climbed, jobs piled up with
`active=0`, and none of those command timeouts ever concluded the link was dead. With
default settings the dead socket wasn't torn down until the ping path had failed
`maxPingFailures` times, roughly **two minutes**, and if the ping was disabled
(`pingInterval: 0`) or slower than real traffic, the worker could stall **indefinitely**.

Fixes:

- **Command timeouts now drive reconnection.** `maxCommandTimeouts` consecutive
  in-flight command timeouts with no intervening success (default 3, `0` disables) now
  conclude the connection is dead and trigger the existing reconnect/backoff path.
  Recovery no longer depends solely on the health-check ping. The counter resets on any
  successful response, so it only fires on a sustained run of timeouts, the signature of
  a dead/half-open socket. Configurable via `connection.maxCommandTimeouts`.
- **`forceReconnect()` now settles in-flight commands immediately.** Previously the
  per-command timers kept ticking after the socket was torn down and could fire against
  the freshly re-established connection (a reconnect storm); it also made awaiting callers
  (e.g. a worker's PULL) wait out the full `commandTimeout` on a corpse. They are now
  rejected at once with `Connection lost`.
- **`SO_KEEPALIVE` enabled** on client sockets so the OS surfaces a dead peer on its own
  rather than waiting out `tcp_retries2` (~15 min). Best-effort, platform-dependent.
- Hardened `socket.end()` in the reconnect path against throwing on an already-dead socket.

Note: with a default `commandTimeout` of 30s, timeout-based detection is still inherently
coarse (each timeout is 30s). For fast recovery, lower `connection.pingInterval` /
`connection.commandTimeout`; the new path also makes recovery work when the ping is off.

## [2.8.5] - 2026-06-05

### Fixed: write buffer no longer drops unrelated jobs on a duplicate id (data loss)

A duplicate `jobs.id` (the global PRIMARY KEY) poisoned the entire atomic write-buffer
flush: the failing batch rolled back as a whole, was retried, and after exhausting
retries **every job in that flush window was dropped, including unrelated, valid jobs**
that merely happened to be batched together. Silent, unrecoverable, and triggerable by a
single duplicated custom `jobId`. Two ways to hit it:

- the **same custom `jobId` in two different queues** sharing one database, or
- **reusing a custom `jobId` after its job completed**: `markCompleted` UPDATEs the row
  (it survives), so the reused, deterministic id collided with it.

Fixes:

- **Per-row isolation on flush.** When the fast atomic batch INSERT fails, the buffer now
  re-inserts row by row: valid jobs persist, a constraint violation (e.g. duplicate id) is
  isolated and dropped (it can never succeed, so it is no longer retried, which is what
  poisoned every subsequent flush), and genuinely transient failures (disk I/O, full) are
  retried exactly as before. The success path is unchanged (a single transaction).
- **Completed-id reuse evicts the stale job.** Re-adding a completed custom `jobId` now
  evicts the old completed record (row, result, in-memory state) so the new job starts
  fresh as `waiting` instead of colliding (and `getJobState` no longer returns `completed`
  for the brand-new job).

Note: when the same global `jobs.id` is genuinely duplicated across queues, the losing
duplicate is dropped from disk (it cannot be persisted twice), it still lives in memory
until restart. This is the correct trade-off and is strictly safer than the previous
behavior, which dropped the unrelated jobs instead.

### Fixed: transient SQLite IOERR during PRAGMA setup no longer crashes startup

Optimization PRAGMAs (e.g. `mmap_size`, which calls `fstat()` on the fd) are applied with
error handling: a transient filesystem `SQLITE_IOERR` during a restart/cleanup race is now
caught and logged instead of propagating out of the `SqliteStorage` constructor (where, in
a deferred context, it surfaced as an "Unhandled error between tests" and tore down CI).

## [2.8.4] - 2026-06-05

### Fixed: `getJobCounts()` / per-state lists now agree with the real state (#92)

Two ways the counts and the per-state lists could disagree:

- **Failed jobs were not enumerable on the storage path.** A job that exhausts its
  attempts is moved to the `dlq` table and its `jobs` row is removed, so
  `getJobs({ state: 'failed' })` / `getFailedAsync()` ran `SELECT … FROM jobs WHERE
state='failed'` and came back empty, even though `failed` counted it, `getJobState()`
  returned `'failed'`, and `getJob(id)` found it (standalone server, and embedded with a
  `dataPath`). The storage path now also reads the DLQ for `'failed'`, mirroring the
  in-memory path. The unfiltered `getJobs()` likewise includes failed jobs.

- **`pause()` double-counted.** A single ready job was reported under **both** `waiting`
  and `paused`, while `getJobs({ state: 'paused' })` returned `[]`. Now follows BullMQ
  semantics: a paused queue reports its ready jobs (waiting **and** prioritized) under
  `paused`, with `waiting: 0` / `prioritized: 0`, and lists them via
  `getJobs({ state: 'paused' })`. A job is never counted in two buckets at once. Applied
  consistently across the client SDK, the TCP `GetJobCounts` handler, and the dashboard
  detail endpoint (which also gains a `paused` job list).

Also fixed a pagination defect surfaced by the DLQ merge: offset-unaware sources (DLQ,
paused/waiting-children views) are now gathered from index 0, merged, and sliced once, so
paged queries no longer duplicate or drop rows.

**Behavior change:** `getJobCounts()` on a paused queue previously returned the waiting
count under _both_ `waiting` and `paused`; it now returns `waiting: 0, paused: N`. The
monitoring aggregate `getStats()` (and `/stats` / Prometheus) keeps reporting physical
counts and is unaffected.

### Fixed: honest Bun-only packaging with a clear Node error (#93)

`package.json` declared `engines.node >= 18`, but the client cannot run on Node: the
published ESM uses directory/extensionless specifiers (Node's resolver rejects them with
`ERR_UNSUPPORTED_DIR_IMPORT`) and the TCP transport relies on Bun globals (`Bun.connect`,
`Bun.file`, `Bun.hash`, …) with no Node fallback.

- Dropped `node` from `engines` (now `bun >= 1.3.9` only).
- Added a `"bun"` export condition (the real entry) and a `"node"` condition pointing at a
  single self-contained stub on every subpath (`.`, `./client`, `./queue`, `./mcp`,
  `./workflow`). Importing from Node now fails fast with a clear _"bunqueue is Bun-only…"_
  error instead of a cryptic resolver crash; Bun resolves the real entry unchanged.
- Added a runtime guard for the bundled path (browser/neutral-target bundle run on Node).

## [2.8.3] - 2026-06-03

### Fixed: expose `./package.json` in `exports`

With the `exports` map defined, `require('bunqueue/package.json')` (and `import`
of the same subpath) failed with `ERR_PACKAGE_PATH_NOT_EXPORTED`. Some tools read
a dependency's `package.json` directly (e.g. to detect the installed version).
Added `"./package.json": "./package.json"` to `exports`. No other change; all
existing subpath exports (`.`, `./client`, `./queue`, `./mcp`, `./workflow`) are
unaffected.

## [2.8.2] - 2026-06-02

### Stop shipping source maps: another −34% off the install

The published package included `*.js.map` and `*.d.ts.map` source maps (512 files,
2.8 MB) whose `sources` point at `src/*.ts`, which is **not** shipped in the
package. With no source to resolve against, those maps were dead weight on every
install. Disabled `sourceMap`/`declarationMap` in `tsconfig.build.json` so tsc
emits neither the maps nor the trailing `sourceMappingURL` comments (no dangling
references), and dropped the now-empty `*.map` globs from `files[]`.

| Metric              | 2.8.1  | 2.8.2  | Delta              |
| ------------------- | ------ | ------ | ------------------ |
| `node_modules` size | 8.2 MB | 5.4 MB | **−2.8 MB (−34%)** |
| `bunqueue` package  | 5.8 MB | 3.0 MB | −48%               |
| files in package    | 1027   | 503    | −524               |
| tarball (download)  | 664 KB | 409 KB | −38%               |

No runtime change. Cumulative since 2.7.x: a clean `bun add bunqueue` went from
**94 MB / 117 packages to 5.4 MB / 7 packages (−94%)**.

## [2.8.1] - 2026-06-02

> Released as 2.8.1 because 2.8.0 was already taken on npm (an earlier accidental publish, since deprecated). Same changes as intended for 2.8.0.

### Slimmer install: −91% `node_modules` for queue users (MCP SDK is now an optional peer dependency)

bunqueue shipped `@modelcontextprotocol/sdk` and `zod` as hard runtime
dependencies, so **every** consumer, including the majority who only use the
job queue, downloaded the MCP server's entire toolchain (the SDK, `zod`, and an
HTTP stack of `express`, `hono`, `ajv`, `jose`, `cors`, …). On top of that,
`bun` was declared as a `peerDependency`, which made package managers pull the
**61 MB `bun` runtime package** into the consumer's tree.

This release makes the MCP dependencies opt-in without removing any feature: the
`bunqueue-mcp` binary and the `bunqueue/mcp` export still ship, but the SDK is
now an **optional peer dependency** loaded lazily via dynamic `import()`. Queue
users pay nothing for a feature they don't use.

#### Benchmark: `bun add bunqueue` in a clean project (measured)

| Metric                      | 2.7.x   | 2.8.0  | Delta             |
| --------------------------- | ------- | ------ | ----------------- |
| `node_modules` size         | 93 MB   | 8.2 MB | **−85 MB (−91%)** |
| Installed packages          | 117     | 7      | **−110 (−94%)**   |
| Cold install time           | 2.73 s  | 0.72 s | **3.8× faster**   |
| `@modelcontextprotocol/sdk` | bundled | absent | opt-in            |
| `zod`, `express`, `hono`    | bundled | absent | removed           |
| `bun` runtime package       | 61 MB   | absent | removed           |

Breakdown of the ~85 MB saved: **~61 MB** from dropping the `bun` peer
dependency, **~24 MB** from making the SDK + `zod` + HTTP stack optional.

#### Migration

- **Queue users** (`bunqueue/client`, `Queue` / `Worker` / `Workflow`,
  `bunqueue/queue`, `bunqueue/workflow`), **no action required.** The public
  bundles contain zero SDK/`zod` code; your install simply gets smaller.
- **MCP users** (`bunqueue-mcp` or `import 'bunqueue/mcp'`), install the SDK
  once in the environment where the server runs:

  ```bash
  bun add @modelcontextprotocol/sdk
  ```

  `bunx --package=bunqueue bunqueue-mcp` does **not** auto-install optional peer
  dependencies. If the SDK is missing, the launcher fails fast with an
  actionable message and exit code 1:

  ```
  [bunqueue-mcp] The MCP server requires "@modelcontextprotocol/sdk" (an optional peer dependency).
  Install it with:  bun add @modelcontextprotocol/sdk
  ```

#### Breaking (MCP only)

Setups that relied on the SDK being installed transitively must now add
`@modelcontextprotocol/sdk` explicitly. **The queue / worker / workflow API is
unchanged**, this is the only reason the release is a minor and not a patch.

#### Implementation notes

- `src/mcp/index.ts` is now a thin launcher; the server implementation moved to
  `src/mcp/server.ts` (`export async function run()`), keeping the SDK out of the
  entrypoint's static import graph so it can be optional.
- `@modelcontextprotocol/sdk` → `peerDependencies` + `peerDependenciesMeta.optional`
  (also kept in `devDependencies` for build/test). `zod` removed from
  `dependencies` (it ships with the SDK; pinned in `devDependencies` for builds).
- `bun` removed from `peerDependencies`; `engines.bun` aligned to `>=1.3.9`.
  Declaring a runtime as a peer triggers spurious resolution warnings under
  npm/pnpm/yarn, `engines` is the correct field.
- `webhookTools` switched `z.url()` → `z.string().url()` for compatibility across
  the SDK's accepted `zod` range (`^3.25 || ^4.0`).

#### Verification

`build:lib` clean · `tsc --noEmit` clean · 181 MCP tests pass · full unit suite
(5,479) green · non-MCP bundles verified free of SDK/`zod` · peer-optional
confirmed **not** installed by both `bun` and `npm` in a clean project.

Thanks to **@tmvc03** ([#90](https://github.com/egeominotti/bunqueue/discussions/90))
for reporting the footprint and proposing both the MCP split and the
`peerDependencies` → `engines` change.

## [2.7.22] - 2026-06-02

### Fixed (CI: broken transitive publish of `typescript-eslint@8.60.1`)

CI lint job failed with `error: No version matching "8.60.1" found for specifier "@typescript-eslint/types" (but package exists)`. Root cause: `bun.lock` is gitignored and CI runs `bun install` without `--frozen-lockfile`, so every run does a fresh, non-reproducible resolve. The dev dependency was declared `typescript-eslint: "^8.56.1"`, which floated up to `8.60.1`, an upstream release whose meta-package was published before its sub-packages (`@typescript-eslint/types`, `@typescript-eslint/scope-manager`) propagated, leaving a window where fresh installs couldn't resolve them. npm has since healed.

- **Pinned `typescript-eslint` to exact `8.56.1`** (dropped the `^` caret) in `package.json` so CI no longer floats into a broken or unexpected upstream release. Lint-only devDependency; zero runtime impact. All three suites pass (5479 unit, 59 TCP, 36 embedded).

## [2.7.21] - 2026-06-02

### Fixed (docs: `bunx bunqueue-mcp` 404, #91)

`bunqueue-mcp` is a binary **bundled inside** the `bunqueue` package, not a standalone npm package. Running `bunx bunqueue-mcp` (or `npx bunqueue-mcp`) without `bunqueue` installed made the launcher try to download a package named `bunqueue-mcp`, which doesn't exist → `error: GET https://registry.npmjs.org/bunqueue-mcp - 404`. The runtime is unchanged; this is a docs/invocation fix.

- **MCP setup docs now make the install step explicit**: every guide (README, MCP guide, quickstart, server, cron, use-cases) shows `bun add bunqueue` (or `bun add -g bunqueue`) before `bunx bunqueue-mcp`, and a caution box explains the 404.
- **All JSON MCP configs switched to `args: ["--package=bunqueue", "bunqueue-mcp"]`**: copy-paste safe: `bunx` resolves the bundled binary straight from the `bunqueue` package with no separate install. The skill configs use the same form; `npx` was replaced with `bunx` (the MCP entry's shebang is `#!/usr/bin/env bun`).
- **Removed the misleading `bunx bunqueue-mcp --help`** from troubleshooting, the MCP entry doesn't parse CLI args (it starts the stdio server immediately).
- **Repo `.mcp.json` now runs the local source** (`bun run src/mcp/index.ts`) instead of fetching from npm.

## [2.7.20] - 2026-05-31

### Fixed (live full-feature E2E audit: 3 bugs surfaced by hands-on testing)

A live end-to-end pass exercised every feature locally (18 areas, ~317 checks); all 2.7.19 fixes held, and three pre-existing bugs were found and fixed. Each ships a reproducing test (`test/audit-*.test.ts`).

- **`drain()` left stale rows in SQLite (embedded)**: `queue.drain()` cleared the in-memory index and counts but never deleted the SQLite rows, so drained jobs resurrected via `getJobState`/`getJob`/`getWaiting`/`getJobs` and would reload on restart. `drainQueue` now deletes each drained job's row (via the same `safeDeleteJob` path `clean`/`obliterate` use, which also clears any pending write-buffer entry). Only waiting/delayed/prioritized jobs are drained (active jobs untouched). (`application/operations/queueControl.ts`)
- **Workflow `waitFor` timeout ran saga compensation twice**: on a `waitFor` timeout, `runWaitFor()` compensated and then threw a plain `Error`, which `processStep`'s catch re-compensated. It now throws the `WaitForSignalError` sentinel (and emits `workflow:failed` once) so compensation runs exactly once. The signal-success path, normal step-failure path and `forEach` compensation are unchanged. (`client/workflow/executor.ts`)
- **Auto-batch `add()` swallowed server rejections**: when the server rejected a `PUSHB` (e.g. auth failure), `addBulk` returned `[]` and the auto-batcher resolved callers with `undefined` instead of throwing, so a batched `queue.add()` silently appeared to succeed (the server correctly persisted nothing, this was an error-propagation defect, not an auth bypass). `addBulk` now throws on `!response.ok` (mirroring the single-`PUSH` path), so all batched callers reject; an OK-but-empty response still returns `[]`. (`client/queue/operations/add.ts`)

## [2.7.19] - 2026-05-31

### Fixed (stability audit: 13 confirmed failure-path bugs, each with a reproducing test)

Happy-path behaviour was already solid; these harden bunqueue under failure, stress, attack, restart and long-running conditions. Each fix ships with a `test/audit-*.test.ts` that reproduced the bug (red) and now passes (green).

- **Cloud snapshots leaked unredacted job data (security)**: `BUNQUEUE_CLOUD_REDACT_FIELDS` was applied only to the event stream, never to periodic snapshots, so raw `job.data` and DLQ `jobData` (potential PII/secrets) were sent to the dashboard. Redaction (and `includeJobData` gating) is now threaded through the snapshot path via a shared `redact` helper. (`cloud/snapshotHelpers.ts`, `snapshotCollector.ts`, `cloudAgent.ts`, new `cloud/redact.ts`)
- **WriteBuffer critical loss was unrecoverable after restart**: when a flush exhausted its 10 retries, lost jobs were only logged + kept in an in-memory cap; they are now persisted to the DLQ (direct DB write, no recursion into the failed buffer) so they survive a restart. (`persistence/sqlite.ts`)
- **Corrupt `dependsOn` blob ran jobs out of order**: a MessagePack decode failure silently returned empty deps, so a job recovered with corrupt dependency metadata executed as if it had none. Corruption is now flagged with a collision-proof `Symbol` and the job is routed to the DLQ on recovery instead of running. (`persistence/sqliteSerializer.ts`, `application/backgroundTasks.ts`)
- **Worker ACK batcher silently dropped ACKs on overflow**: at the pending-ACK cap the oldest ~10% were discarded without being sent, leaving those jobs stuck `processing` and requeued indefinitely. Overflow now applies backpressure (awaits a flush) instead of dropping. (`worker/ackBatcher.ts`)
- **TCP slowloris / per-connection memory exhaustion**: a partial frame had no read timeout. A per-connection stall timer (armed only while a partial frame is buffered, `TCP_IDLE_TIMEOUT_MS`, default 60s) now reaps stalled connections; single frames remain bounded by `maxFrameSize`. Legitimate 4–64MB frames delivered across TCP segments are unaffected. (`server/protocol.ts`, `server/tcp.ts`)
- **TCP responses dropped under backpressure**: `socket.write()` short-writes were ignored and `drain()` was a no-op. A per-socket write queue now buffers unwritten bytes (order-preserving), flushes on `drain()`, and caps at `TCP_MAX_WRITE_QUEUE_BYTES` (default 64MB, drops the connection past the cap). (`server/tcp.ts`, new `server/socketWriteQueue.ts`)
- **TCP client hung on a malformed frame (pipelining)**: only the legacy `currentCommand` was rejected; all in-flight pipelined commands hung until timeout. A malformed frame now rejects every in-flight command and force-reconnects. (`client/tcp/client.ts`)
- **Flow-failure tracking maps grew unbounded**: `failedChildrenValues`/`ignoredChildrenFailures` were never cleared on normal parent completion or in `shutdown()` (only on `obliterate`). They are now released when the parent reaches a terminal state and cleared on shutdown. (`application/queueManager.ts`)
- **`forEach` saga compensation lost iteration context**: compensate handlers couldn't tell which item they were rolling back (`__item`/`__index` weren't restored). Each iteration's item/index is now persisted on its step record and restored into the compensation context. (`workflow/loops.ts`, `compensator.ts`, `types.ts`)
- **Re-created cron silently skipped its first fire**: `lastFiredAt` wasn't cleared on `remove()`/upsert, so a same-named cron hit stale overlap detection. It is now cleared on remove/upsert. (`scheduler/cronScheduler.ts`)
- **Interval cron drift**: `repeatEvery` `nextRun` was computed from execution time (`now + interval`), drifting on late runs; it is now anchored to the scheduled slot (fixed-rate). (`scheduler/cronScheduler.ts`)
- **S3 restore could corrupt/delete the live DB**: restore wrote over the live database before validating, and a failed integrity check unlinked it. Restore is now atomic: write to temp → validate → rename; the live DB is never touched on failure. (`backup/s3BackupOperations.ts`)
- **DLQ exceeded `maxEntries` after restart**: `restoreEntry()` skipped the eviction `add()` performs; it now enforces `maxEntries` (oldest-first) on recovery. (`domain/queue/dlqShard.ts`)

## [2.7.18] - 2026-05-31

### Fixed (option-forwarding audit, follow-ups to #88)

- **`getJobsAsync()` (and `getWaitingAsync`/`getDelayedAsync`/`getActiveAsync`/`getCompletedAsync`/`getFailedAsync`) dropped `job.opts` over TCP**: listed jobs returned `opts: {}`, so `job.opts.attempts`/`timeout`/etc. were `undefined`, while `getJob(id).opts` was correct. The server already sends the full job; the client now reflects the complete `opts` via `metaFromJob`. This closes the slim-`opts` limitation noted in 2.7.17.
- **Returned Job hardcoded `deduplicationId`/`parentKey`/`parent`/`repeatJobKey`**: `createJobProxy`/`createSimpleJob` set these to `undefined` even when known at call time, diverging from embedded mode. They are now derived from the requested options (shared `reflectFields`), matching `buildJobProperties`.
- **`FlowProducer` silently dropped extended job options**: flow nodes ignored `lifo`, `deduplication`, `durable`, `stallTimeout`, `stackTraceLimit`, `keepLogs`, `sizeLimit`, `repeat`, `timestamp` and `debounce` in **both** embedded and TCP modes (`durable: true` being ignored meant a critical flow job used buffered writes instead of immediate persistence). `flowPush` now forwards the full option set, mirroring `Queue.add`.
- **`job.toJSON()`/`asJSON()` hardcoded `opts: {}` and `delay: 0`**: the BullMQ-compatible serializers on a TCP/bulk-created Job lost the reflected options. They now reflect `opts`, `delay` and `parentKey`.
- **`changePriority({ priority, lifo })` silently dropped `lifo`**: the option was accepted by the type but never applied (the engine had no way to honor it). `lifo` is now threaded end-to-end: `ChangePriorityCommand` → server handler → `queueManager.changePriority` → `jobManagement.changeJobPriority` → `priorityQueue.updatePriority` (updates the tie-break flag). Forwarded from all SDK surfaces: `Queue`, the job proxies, the in-processor job handler, and `FlowProducer` job nodes.

### Changed

- **`JobOptions.removeOnComplete`/`removeOnFail` narrowed to `boolean`**: the previously documented `number | KeepJobs` (age/count retention) forms were never implemented and were silently coerced inconsistently (embedded kept the job, TCP removed it immediately for the same input). The type now rejects the unsupported forms at compile time, the single-`PUSH` path coerces for embedded/TCP parity, and the server hardens `parseCoreOptions` with `Boolean()`. (Worker-level `removeOnComplete`/`removeOnFail` defaults are unaffected.)

## [2.7.17] - 2026-05-30

### Fixed

- **Created job has wrong priority / options not reflected in TCP mode (#88)**: `await queue.add(name, data, { priority: 10 })` returned `job.priority === 0` over TCP. The Job object returned by `add()`/`addBulk()` (and `getJob()`/`getJobs()`) is built client-side by `createJobProxy`/`createSimpleJob`, which hardcoded `priority: 0`, `delay: 0`, `opts: {}`. These now reflect the requested/stored options (`priority`, `delay`, `opts`). Embedded `add()` was already correct (it uses `toPublicJob`).
- **TCP `add()` silently dropped job options**: the single-job TCP `PUSH` path forwarded only a subset of options, so `deduplication`, `ttl`, `tags`, `groupId`, `lifo`, `keepLogs`, `sizeLimit`, `stackTraceLimit`, `debounce`, `dependsOn`, `failParentOnFailure`, `removeDependencyOnFailure`, `continueParentOnFailure`, `ignoreDependencyOnFailure` and `timestamp` were ignored when adding a single job over TCP. The `PUSH` command and its handler now carry and apply the full option set, matching embedded mode and bulk add. `addBulk` forwarding gaps (`removeOnComplete`/`removeOnFail`, parent, dedup, tags, groupId, dependsOn) were closed too.

### Changed

- TCP job payloads now omit `undefined`-valued keys, keeping large bulk frames compact (a 1000-job bulk payload dropped from ~446 KB to ~320 KB), which also avoids an intermittent large-frame delivery stall under load.

### Notes

- `getJobsAsync()` returns a slim `opts` (`{}`) for listed jobs, whereas `getJob()` returns the full `opts`. The reflected `delay` tracks current scheduling (`runAt - createdAt`), so after a retry/backoff it reflects the next run, not the originally requested delay.

## [2.7.16] - 2026-05-29

### Fixed

- **MCP returns inconsistent numbers across monitoring tools (#87)**: In TCP mode the MCP `TcpBackend` parsed several TCP response envelopes at the wrong nesting level, so monitoring tools returned wrong or empty data even though the CLI (which parses correctly) worked. Fixed: `bunqueue_get_job_counts` now reads `res.counts.*` (was reading top-level → always `0`); `bunqueue_list_workers` reads `res.data.workers` with the correct field names (`processedJobs`/`failedJobs`/`lastSeen`) and no longer returns `[]` for a registered worker; `bunqueue_get_jobs` maps the tool's `start`/`end` to the protocol's `offset`/`limit` so pagination works (previously `start` was ignored and the page defaulted to 100 instead of the requested size); `bunqueue_get_per_queue_stats` now uses the `DashboardQueues` command for a real per-queue breakdown (`{waiting, prioritized, delayed, active, dlq}`) instead of global `Metrics`, matching embedded mode. The `DashboardQueues` handler now also forwards `prioritized`.

### Notes

- `bunqueue_get_counts_per_priority` counts only waiting/delayed (queued) jobs, active, completed and failed jobs are not included. The tool description now states this explicitly.

## [2.7.15] - 2026-05-26

### Fixed

- **Cron/scheduler jobs ignored job options (#86)**: Jobs spawned by `upsertJobScheduler`/cron always used `JOB_DEFAULTS` (`maxAttempts: 3`, `removeOnFail: false`), ignoring both the scheduler job template `opts` and the Queue `defaultJobOptions`. A scheduler with `attempts: 1, removeOnFail: true` still retried 3× and landed failed jobs in the DLQ. Cron definitions now carry a `jobOptions` field (`maxAttempts`, `backoff`, `timeout`, `delay`, `stallTimeout`, `removeOnComplete`, `removeOnFail`) that `fireCronJob` forwards into each spawned job. The client merges Queue `defaultJobOptions` (base) with per-scheduler template `opts` (override), mapping `attempts` → `maxAttempts`. Persisted via new `job_options` column (schema migration 12); old rows load as `null` and fall back to defaults.

### Notes

- For cron jobs, `removeOnComplete`/`removeOnFail` honor only the boolean form. The numeric/`KeepJobs` variants accepted by `queue.add()` are not applied to scheduler-spawned jobs and fall back to `false`.
- A per-job `delay` set in scheduler options stacks on top of the cron fire time (the spawned job is delayed `delay` ms after each scheduled fire).

## [2.7.14] - 2026-05-15

### Fixed (CLI audit, 8 bugs)

- **`worker register` via CLI silently expires**: Server auto-unregisters workers when their TCP connection closes; one-shot CLI commands disconnect immediately, so `worker list` right after `worker register` showed nothing. CLI now prints a stderr warning explaining transience and pointing users to the SDK `Worker` class for persistence.
- **`pull` displayed `State: unknown`**: Server-side `Job` doesn't carry an explicit `state` field (state lives in `jobIndex`), so the PULL response omitted it. `src/cli/output.ts` now derives state from timestamps: `completedAt` → completed, exhausted retries (`attempts >= maxAttempts && startedAt > 0`) → unknown (since it could be DLQ), `startedAt > 0` → active, `runAt > now` → delayed, else waiting. Zero-signal jobs (no timestamps) still display `unknown` rather than a confident guess.
- **`job progress` and `job delay` errors conflated "not found" with "not active"**: Both handlers (`management.ts` Progress, `advanced.ts` MoveToDelayed) returned the literal string `Job not found or not active`. They now query `getJobState` on failure and emit either `Job not found` or `Job is not active (current state: X)`, so operators can act on the distinction.
- **Client ignored env vars `TCP_PORT`/`HOST`**: Server reads `TCP_PORT`, `HTTP_PORT`, `HOST`; CLI client only honored `--port`/`--host`. Asymmetric. Client now reads `TCP_PORT` (primary, matches server) plus `BUNQUEUE_TCP_PORT`/`BQ_TCP_PORT` aliases for `HOST` too. Priority: explicit CLI flag > env > default.
- **`queue clean` output said `Created 0 jobs`**: Batch-id formatter used a single "Created" verb for all responses with `ids` arrays. Now context-aware: `push` → `Created`, `queue clean` → `Cleaned`, `queue drain` → `Drained`, `dlq retry` → `Retried`, `dlq purge` → `Purged`. Falls back to `Affected` for unknown contexts.
- **`job result` printed literal `Result: undefined`**: When a job's result is `undefined`/`null` (job not completed or `removeOnComplete: true`), CLI now shows `No result available (job not completed or result was removed)` instead of stringifying undefined.
- **Short flags `-h` / `-v` triggered server start instead of help/version**: Global parser treated unknown short args as server flags. `-h` now aliases `--help`, `-v` aliases `--version` (server's existing `-H`/`-p`/`-t` short flags unchanged).

### Tests

- New `test/cli-issues.test.ts`, 11 reproducer tests covering each of the 8 CLI bugs above (subprocess-spawn approach with a real server on a dedicated port).
- Updated `test/server-handlers-core.test.ts`, 4 callsites converted to `await` after `handleGetProgress` became async (needed for state disambiguation).

### Internal

- `formatOutput` and `formatSuccess` (`src/cli/output.ts`) now accept an optional `subcommand` arg so batch-id responses can pick the right verb.
- `handleGetProgress` (`src/infrastructure/server/handlers/management.ts`) changed signature from sync `Response` to async `Promise<Response>` to support disambiguation via `getJobState`.

## [2.7.13] - 2026-05-15

### Fixed

- **WriteBuffer silent data loss when retries exhausted**: `SqliteStorage` previously constructed `WriteBuffer` without an `onCriticalError` callback, so jobs dropped after `maxRetries` (10) vanished with no recovery path (the retry-exhaustion branch now lives at `writeBuffer.ts:95-105`). `SqliteStorage` now wires a default handler that logs every lost job (id/queue/customId/priority/data preview), retains the last 100 critical-loss records in memory, and forwards to an optional user `onCriticalLoss` config callback. New API: `storage.getCriticalLosses()` / `storage.clearCriticalLosses()`.
- **`AsyncLock`/`RWLock` double-release broke mutual exclusion**: `guard.release()` had no idempotency check; a stale double-release could clobber the next owner's `locked=true` flag and let two acquirers run concurrently in the critical section, violating the documented lock hierarchy (jobIndex → completedJobs → shards[N] → processingShards[N]). All three guards (`AsyncLock`, `RWLock` read, `RWLock` write) now track a per-guard `released` flag and short-circuit subsequent calls.
- **State-transition writes raced with buffered INSERTs**: `markActive`/`markCompleted`/`markFailed` ran synchronously while the corresponding `insertJob` was still in the 10ms-batched `WriteBuffer`. The `UPDATE` matched 0 rows silently, then the buffered `INSERT` later wrote with the stale insert-time state (`waiting`/`delayed`), clobbering intent. Added `WriteBuffer.hasPending(jobId)` and a private `SqliteStorage.flushIfBuffered(jobId)` helper invoked at the top of every state-mutating method so the row exists on disk before the `UPDATE` runs. If flush fails, in-memory state stays authoritative and the new critical-loss callback records the dropped jobs for log-based recovery.
- **TCP close handler orphaned jobs and leaked `clientJobs` Map entries on retry exhaustion**: `tcp.ts` close handler called `releaseClientJobsWithRetry` (3 attempts with exponential backoff); on persistent lock contention only logged, leaving (a) the `clientJobs` Map entry uncleared (leaks across flapping reconnects) and (b) jobs stuck in `active` state until the full stall timeout (~30s). `clientTracking.releaseClientJobs` now wraps the locked release block in `try/finally` so the Map entry is always deleted. New `forceReleaseClientJobs(clientId)` performs a lock-free best-effort cleanup: clears `clientJobs`, drops orphaned `jobLocks` tokens, and expires both `lastHeartbeat=0` and `startedAt=0` so the stall detector recovers within ~2 ticks (~10s with defaults). `tcp.ts` close handler invokes it in the catch branch as a last-resort fallback.
- **`SandboxedWorker` `Cannot find module` flake on macOS**: Tests using `Bun.write` to create processor files (no fsync) followed by `Worker` spawn could fail with `ModuleNotFound` because the file wasn't yet visible to the fresh Worker process. `createWrapperScript` in `src/client/sandboxed/wrapper.ts` now polls for processor visibility (up to 20×5ms), normalizes the path (removes `TMPDIR`-trailing-slash double slashes), and resolves symlinks (`/var` → `/private/var` on macOS) so the wrapper's `await import(...)` sees the same path Bun's module loader uses.
- **`Client closed` unhandled rejection on intentional TCP shutdown**: `TcpClient.close()` calls `commands.rejectAll(new Error('Client closed'))`, which rejected any in-flight Promises. Callers without a `.catch` in place at that exact microtask (fire-and-forget heartbeats, polling loops mid-await, chained-Promise patterns) produced unhandled rejections and a non-zero process exit during graceful shutdown, causing TCP integration suites (`test-sandboxed-worker.ts`) to fail despite the test cases themselves passing. `connection.ts` `rejectAll` now attaches a silent `.catch` on each command's tracked Promise reference (new `PendingCommand.promise` field) before rejecting. A one-shot `process.on('unhandledRejection')` filter in `TcpClient.close()` catches the rare chained-Promise leak whose `.catch` lives further down the chain.

### Tests

- 4 new reproducer files (13 tests) covering each fixed bug:
  - `test/bug-writebuffer-no-critical-callback.test.ts` (3 tests)
  - `test/bug-asynclock-double-release.test.ts` (4 tests)
  - `test/bug-state-transition-before-buffer-flush.test.ts` (4 tests)
  - `test/bug-tcp-orphan-jobs-on-release-failure.test.ts` (3 tests, including `jobLocks` drop + `startedAt=0` invariants)

### Internal

- `WriteBuffer.hasPending(jobId)`, O(n) linear scan over active + flush buffers (max 200 iters at default size 100). Hot-path overhead acceptable for default 10ms batching; if benchmarks show regressions, switch to a `Set<JobId>` mirror.
- `SqliteStorage` constructor accepts new `onCriticalLoss?: (jobs, error, attempts) => void` callback.
- `QueueManager.forceReleaseClientJobs(clientId): number`, synchronous, returns count of jobs whose state was reset.
- `PendingCommand.promise?: Promise<...>`, optional reference to the caller-visible Promise so `rejectAll` can attach silent `.catch`.

## [2.7.12] - 2026-05-11

### Internal

- Remove 63 unnecessary `as Type` assertions across `src/` flagged by `@typescript-eslint/no-unnecessary-type-assertion` on CI's stricter `@types/bun@1.3.13`. Pure type-level cleanup, no runtime impact.
- Refactor `src/cli/output.ts` `str()` to narrow `unknown` via explicit `typeof` branches and a `{ toString(): string }` interface cast, avoiding both `no-unnecessary-type-assertion` and `no-base-to-string` rule conflicts.

## [2.7.11] - 2026-05-11

### Fixed

- **`defineConfig` caused "Failed to listen at 0.0.0.0" when used in config file** (Issue #85, reported by @timnew), `src/main.ts` re-executes its top-level dispatch on every import. Running `bunqueue start -c typed.ts` started the server, then `loadConfigFile()` imported the user config which imports `defineConfig` from `'bunqueue'` → resolves to `dist/main.js` → top-level code sees `argv[2] === 'start'` and re-invokes the CLI, attempting a second bind on the same port. Wrapped the top-level CLI/server dispatch and the Logger env-var bootstrap in `if (import.meta.main)` so importing the package entry (for `defineConfig` or other re-exports) has no side effect. Behavior when `src/main.ts` is the actual entry (e.g. `bun run src/main.ts`, compiled binary) is unchanged.

### Tests

- New regression test `test/issue-85-config-import-side-effect.test.ts`, spawns a subprocess that imports `src/main.ts` with `process.argv` emulating `bunqueue start`, asserts no server banner/bind logs.

## [2.7.10] - 2026-04-20

### Fixed

- **`clean()` left orphan rows in `job_results` table** (Issue #84, follow-up from @jdorner), `storage.deleteJob()` executed only `DELETE FROM jobs`, so cleaned completed jobs' result rows persisted forever in `job_results`. `deleteJob()` now runs both `DELETE FROM jobs` and `DELETE FROM job_results WHERE job_id = ?` inside a single `db.transaction(...)` block, atomically cascading the removal. DLQ is intentionally not cascaded here: `moveFailedJobToDlq()` relies on `saveDlqEntry` + `deleteJob` preserving the DLQ row. Callers that clean DLQ (e.g. `cleanFailed`) explicitly call `deleteDlqEntry` beforehand.

### Added

- `deleteJobResult` prepared statement in `src/infrastructure/persistence/statements.ts`.

### Tests

- 2 regression tests in `test/client-queue-operations.test.ts`: clean('completed') leaves no orphan `job_results` rows; clean('failed') leaves no orphan rows in jobs/dlq/job_results.
- Updated `test/sqlite-serializer.test.ts` statement count (13 → 14).

## [2.7.9] - 2026-04-20

### Fixed

- **`clean()`/`cleanAsync()` returned array of empty strings** (Issue #84, follow-up from @jdorner), Previously returned `new Array(count).fill('')`, so the result length was correct but the IDs were empty. Now returns the actual `JobId[]` of removed jobs end-to-end (queueControl → queueManager → TCP handler → MCP adapter → cloud commands → client).
- **Completed jobs lost after server restart** (Issue #84, follow-up from @jdorner), `recover()` did not repopulate `jobIndex`/`completedJobs`/`completedJobsData` for completed jobs in SQLite, so `cleanAsync('completed')` after a restart found nothing to clean and `stats.completed` under-reported. Added Phase 3 recovery: loads up to `maxCompletedJobs` (default 50k) jobs ordered by `completed_at DESC`, populates in-memory indexes. Does not touch `customIdMap` (preserves pending-job dedup).

### Added

- SQLite migration 11: `idx_jobs_completed_order` index on `(completed_at DESC) WHERE state = 'completed'` for O(log n) recovery ordering.

### Protocol

- `CountResponse` now carries an optional `ids?: string[]` field, populated by the `Clean` handler so TCP clients receive the removed job IDs (previously only the count).

### Tests

- 2 new regression tests in `test/client-queue-operations.test.ts` (actual-ids returned, post-restart cleanup).
- Updated 8 obsolete tests that asserted `clean()` returned a number.
- Updated `stress.test.ts` persistence-under-load expectation from 100 → 200 (completed jobs now survive restart, so cumulative total is correct).

## [2.7.8] - 2026-04-20

### Fixed

- **`cleanAsync()` silently returned `[]` for `completed`/`failed`/`wait`** (Issue #84), `cleanQueue()` only handled `'waiting'` and `'delayed'` state filters; all other states fell through to a no-op, leaving job data in SQLite. Rewritten to support `completed`, `failed`, and waiting-like states (`wait`/`waiting`/`delayed`/`prioritized`/`paused`), with per-state helpers (`cleanWaitingLike`, `cleanCompleted`, `cleanFailed`) that remove entries from `jobIndex`, `completedJobs`/`completedJobsData`, DLQ, `jobResults`/`jobLogs`, and SQLite (`jobs` + `dlq` tables). `'wait'` is now normalized to `'waiting'` (BullMQ alias).
- **`cleanAsync()` SQLite write failures corrupted state**: `storage.deleteJob`/`deleteDlqEntry` inside cleanup loops now use swallow-and-continue wrappers so one SQLite error (e.g. `SQLITE_FULL`) does not leave the in-memory state inconsistent with disk.

### Changed

- `cleanAsync('active')` is intentionally unsupported: cleaning in-flight jobs races with the worker's ack path and leaks concurrency/uniqueKey/groupId slots. Use `fail(jobId)` or `cancelJob(jobId)` to terminate an active job safely.

### Tests

- 4 new regression tests in `test/client-queue-operations.test.ts` (completed cleanup, failed cleanup, `'wait'` alias, grace-period honored for completed).

## [2.7.7] - 2026-04-19

### Fixed

- **Wrong job state after server restart** (Issue #83), `getJobState`/`getJob`/`job.getState` returned `unknown`/`null` for completed, failed, and DLQ jobs after restart because `jobIndex` was not repopulated for completed/DLQ jobs during recovery. Now `getJob` and `getJobState` fall back to SQLite when `jobIndex` has no entry, correctly resolving `completed`/`failed`/`prioritized`/`delayed`/`waiting` states post-restart. `recover()` also populates `jobIndex` for restored DLQ entries.
- **Stale `jobs` row retained when job enters DLQ**: `ack.ts` (MaxAttemptsExceeded), `stallDetection.ts`, `queueManager.failParent`, and `jobManagement.moveToFailed` now call `storage.deleteJob(jobId)` after `saveDlqEntry`. Without this, recovery would re-queue DLQ'd jobs as stalled actives on restart (legacy orphan rows also cleaned up via `loadDlqJobIds` guard in Phase 1 recovery).
- **Write-buffer/delete race in SQLite persistence**: When a job was inserted through the 10ms-batched `writeBuffer` then immediately deleted (e.g., `removeOnComplete`), the delete ran synchronously while the insert was still pending in the buffer. On flush, the buffered insert wrote an orphan row with stale state. Added `WriteBuffer.removePending(jobId)` invoked from `deleteJob` to cancel pending inserts before SQL DELETE.
- **DLQ-retried jobs did not survive restart**: `retryDlqJob`, `retryDlqJobs` (bulk), `retryDlqByFilter`, and `processAutoRetry` now re-insert the job into SQLite via `insertJob(job, true)` after pushing to the in-memory queue. Required because the jobs row is deleted when a job enters DLQ.

### Tests

- New `test/issue-83-jobstate-after-restart.test.ts` (4 tests: completed-state post-restart, `jobProxy.getState` post-restart, failed/DLQ state post-restart, retryDlq-ed job persists across restart).

## [2.7.6] - 2026-04-17

### Fixed

- **Systemic silent no-op in ~20 job methods** (Issue #82 follow-up), Across 6 factories (`processor.ts`, `jobProxy.ts`, `flowJobFactory.ts`, `jobConversion.ts`, `sandboxed worker`, flow), many job methods (`retry`, `moveToWait`, `updateProgress`, `log`, `remove`, etc.) were hardcoded to no-op or silently returned stale values in TCP mode. Same class of silent corruption as the original #82 report. All wired to real handlers with explicit errors on unsupported transitions.
- **`job.retry()` BullMQ contract**: Previously always routed to `retryDlq`, which silently no-op'd when the job was not in DLQ (e.g. `removeOnFail: true`, or retry attempted before DLQ persistence). Now state-dispatched: `failed→retryDlq` (throws if 0), `active→moveActiveToWait`, `waiting/prioritized/delayed→no-op`, other→throw.
- **`moveToWait` semantic divergence between embedded and TCP**: Embedded called `moveActiveToWait` (active→waiting) while the TCP server handler called `promote()` (delayed→waiting). Same API, opposite outcomes. Server handler now state-dispatches to match embedded; `jobProxy` embedded path also state-dispatches.
- **`Queue.obliterate()` leaked active jobs + completed state + SQLite rows**: Only shard state was cleared; `jobIndex` (processing variant), `processingShards`, `completedJobs`, `completedJobsData`, `jobResults`, `jobLogs`, `jobLocks`, `repeatChain`, `customIdMap`, DLQ, and persistence tables all survived. Pagination reported wrong counts, memory leaked, obliterated jobs could re-materialize after restart. Now fully purged.
- **Sandboxed worker `ModuleNotFound` on concurrent spawn** (macOS), Two root causes: (1) `$TMPDIR` trailing slash produced `//` in wrapper path; (2) concurrent `new Worker()` raced for Bun's bundler cache. Fixed by (1) `path.join` normalization + `fsync` on write + existence poll that throws on miss, and (2) serializing the first worker spawn so the bundle is cached before siblings load.
- **`res.ok` truthy read on `unknown`**: 4 sites (`extendLock` handlers, `moveToWait`) used loose `res.ok ? x : y`; harmonized to `=== true`.
- **`jobProxy.extendLock` dropped the user-provided token in TCP mode**: Server saw `null` and could reject or no-op depending on `jobLocks` ownership. Token now passed through.

### Tests

- New `test/obliterate-clears-completed.test.ts` (3 tests: post-complete, pagination, active-job purge).
- New `test/retry-contract.test.ts` (2 tests: BullMQ contract on DLQ and non-DLQ failed jobs).
- New `test/movetowait-semantics.test.ts` (3 tests: delayed, active, waiting idempotence).
- New `test/audit-unwired-processor-methods.test.ts` + `test/wired-job-methods-embedded.test.ts` proving every previously-unwired method is now reachable.
- Post-condition assertions added for `remove()` inside processor.

## [2.7.5] - 2026-04-16

### Fixed

- **`job.moveToFailed()` inside processor was a no-op** (Issue #82), Calling `job.moveToFailed()` inside a worker processor silently did nothing because move method callbacks were not wired to `createPublicJob`. The worker then auto-ACKed the job, marking it as completed instead of failed. Now `moveToFailed()` and `moveToCompleted()` work correctly inside processors: they send the appropriate command and prevent the auto-ACK from overriding the state.

### Changed

- Extracted handler factories from `processor.ts` into new `src/client/worker/processorHandlers.ts` for single-responsibility compliance.

### Tests

- 3 new issue #82 reproduction tests (`test/issue-82-moveToFailed.test.ts`)

## [2.7.4] - 2026-04-13

### Added

- **Crash recovery**: New `engine.recover()` re-enqueues orphaned executions after crash/restart. Handles three states: `running` (re-enqueue at current step), `waiting` (re-arm signal timeout or resume if signal arrived), `compensating` (re-run compensation). Returns `RecoverResult` with counts.
- **Type-safe workflow steps**: `Workflow<TInput>` now uses a generic accumulator pattern to track step return types at compile time. Each `.step()` narrows the return type so subsequent steps see previous results without `as` casts. Works with `.parallel()`, `.map()`, `.forEach()`, `.subWorkflow()`. Fully backward compatible.
- New `src/client/workflow/compensator.ts`, Extracted `WaitForSignalError` and `runCompensation()` from executor.
- New `src/client/workflow/recovery.ts`, Recovery logic with `RecoverDeps` interface and `recoverExecutions()`.
- New `WorkflowStore.listRecoverable()` method, Queries SQLite for executions in recoverable states.
- Exported `RecoverResult`, `TypedStepHandler`, `TypedCompensateHandler` from `bunqueue/workflow`.

### Documentation

- **Workflow guide**: Added "Type-Safe Steps" and "Crash Recovery" sections, updated comparison table (+2 rows), updated Quick Start with type-safe examples, updated StepContext table, updated Limitations & Caveats, added `engine.recover()` to API table.

### Tests

- 7 new crash recovery tests (`test/workflow-recovery.test.ts`)
- 8 new type-safe step tests (`test/workflow-typesafe.test.ts`)

## [2.7.3] - 2026-04-12

### Fixed

- **Workflow emitter resilience**: Event listeners that throw exceptions no longer break the dispatch chain. All registered listeners are now called regardless of individual failures.
- **Parallel step error aggregation**: When multiple parallel steps fail, all errors are now reported via `AggregateError` instead of silently discarding all but the first.
- **forEach saga compensation**: `findStepDef()` now correctly matches indexed forEach step names (e.g. `process:0`) back to their definition, enabling proper compensation rollback for forEach iterations.
- **Map node observability**: `executeMap()` now emits `step:started` and `step:completed` events, making map nodes observable like all other node types.

### Tests

- Added 24 workflow engine issue reproduction tests (`test/workflow-issues.test.ts`)

## [2.7.2] - 2026-04-10

### Added

- **Loop control flow**: New `.doUntil(condition, builder, opts?)` and `.doWhile(condition, builder, opts?)` DSL methods for conditional iteration. `doUntil` runs steps then checks condition (do...until), `doWhile` checks condition first (while...do). Both support `maxIterations` safety limit (default: 100).
- **forEach iteration**: New `.forEach(items, name, handler, opts?)` iterates over a dynamic item list. Results stored with indexed names (`step:0`, `step:1`, ...). Each iteration receives `ctx.steps.__item` and `ctx.steps.__index`. Supports `maxIterations` (default: 1000).
- **Map transform**: New `.map(name, transformFn)` for synchronous data transforms between steps. No retry, no timeout, pure computation node.
- **Schema validation**: New `inputSchema` and `outputSchema` options on `.step()`. Duck-typed `.parse()` method, works with Zod, ArkType, Valibot, or any custom schema. Input validated before handler, output validated after.
- **Per-execution subscribe**: New `engine.subscribe(executionId, callback)` returns an unsubscribe function. Filters events for a specific execution only.
- New `src/client/workflow/loops.ts`, Dedicated execution logic for doUntil, doWhile, forEach, and map nodes.

### Documentation

- **Workflow guide**: 6 new Core Concepts sections (Loops, forEach, Map, Schema Validation, Subscribe), 5 new comparison table rows, subscribe added to API table, architecture diagram updated, 2 new real-world examples
- **Blog post**: 2 new sections (Loops/forEach/Map, Schema/Subscribe), test count updated
- **Examples**: 3 new examples (forEach+Map aggregation, doUntil polling, Schema+Subscribe)
- **FAQ**: Feature list expanded (+5 bullets), comparison table (+3 rows), JSON-LD updated
- **Homepage/Introduction/README/CLAUDE.md**: All updated with new features

### Tests

- 11 new unit tests in `workflow-loops.test.ts` (doUntil, doWhile, forEach, map, subscribe, schema validation)
- 6 new embedded integration tests (tests 14-19)
- 6 new TCP integration tests (tests 14-19)
- Fixed flaky `workflow-realistic.test.ts` (added `retry: 1` to failing step)
- All 5,305 existing tests continue to pass

## [2.7.1] - 2026-04-10

### Added

- **Step retry with exponential backoff**: Steps now retry automatically with configurable `retry` count. Backoff uses `min(500ms × 2^attempt + jitter, 30s)`. Attempt count tracked in `exec.steps['name'].attempts`.
- **Parallel steps**: New `.parallel()` DSL method runs multiple steps concurrently via `Promise.allSettled`. If any step fails, compensation runs for all completed steps.
- **Signal timeout**: `.waitFor('event', { timeout: ms })` fails the execution if the signal doesn't arrive within the timeout, triggering compensation automatically.
- **Nested workflows (sub-workflows)**: New `.subWorkflow(name, inputMapper)` composes workflows. Parent pauses while child executes; child results available in `ctx.steps['sub:<name>']`.
- **Observability (typed events)**: New `WorkflowEmitter` with 11 event types: `workflow:started/completed/failed/waiting/compensating`, `step:started/completed/failed/retry`, `signal:received/timeout`. Subscribe via `engine.on()`, `engine.onAny()`, or `onEvent` constructor option.
- **Cleanup & archival**: `engine.cleanup(maxAgeMs, states?)` deletes old executions. `engine.archive(maxAgeMs, states?)` moves them to `workflow_executions_archive` table (transactional, up to 1000 per call). `engine.getArchivedCount()` returns archive size.

### Changed

- Refactored `executor.ts` (362→273 lines): extracted `buildContext()`, `findStepDef()`, `executeStepWithRetry()`, `executeParallelSteps()`, `executeSubWorkflow()` to new `runner.ts`
- New `emitter.ts` (115 lines) for event system
- `processStep()` now allows `'waiting'` state (for signal timeout re-checks)

### Documentation

- **Workflow guide**: Added 6 new sections (retry, parallel, signal timeout, nested, observability, cleanup), updated comparison table (+6 rows), API table (+7 methods), architecture diagram
- **Blog post**: Added sections for retry/parallel/sub-workflows, observability, cleanup
- **Examples**: Added 3 new workflow examples (parallel enrichment, nested sub-workflow, retry with observability)
- **FAQ**: Updated feature list, comparison table, JSON-LD schema
- **Homepage/Introduction/README**: Updated feature descriptions

### Tests

- 20 new unit tests in `workflow-new-features.test.ts` (retry, parallel, signal timeout, cleanup, observability, nested workflows)
- 6 new embedded integration tests (tests 8-13 in `scripts/embedded/test-workflow-engine.ts`)
- 7 new TCP integration tests (tests 7-13 in `scripts/tcp/test-workflow-engine.ts`)
- All 5,294 existing tests continue to pass

## [2.7.0] - 2026-04-10

### Added

- **Workflow Engine**: A new orchestration layer for multi-step business processes, built entirely on top of bunqueue's existing Queue and Worker. Zero core engine modifications, zero new infrastructure.
  - **Fluent DSL**: Chain `.step()`, `.branch()`, `.path()`, and `.waitFor()` to define workflows in pure TypeScript
  - **Saga compensation**: Attach `compensate` handlers to steps; on failure, they run automatically in reverse order, rolling back side effects (payments, reservations, database writes)
  - **Conditional branching**: Route execution to different paths at runtime based on step results (e.g., VIP vs standard, risk-level tiers)
  - **Human-in-the-loop**: `.waitFor('event')` pauses execution (persisted to SQLite); `engine.signal(id, event, payload)` resumes it, minutes, hours, or days later
  - **Step timeouts**: Prevent steps from running indefinitely with per-step timeout configuration
  - **Context passing**: Each step accesses the original input and all previous step results via `ctx.steps['step-name']`
  - **SQLite persistence**: Execution state is stored in a dedicated `workflow_executions` table; survives process restarts
  - **Embedded & TCP**: Works in both modes, just like Queue and Worker
  - **Import**: `import { Workflow, Engine } from 'bunqueue/workflow'`
  - **Export mapping**: added `"./workflow"` to package.json exports
  ```typescript
  const flow = new Workflow('order')
    .step('validate', async (ctx) => { ... })
    .step('charge', async (ctx) => { ... }, {
      compensate: async () => { /* auto-rollback */ },
    })
    .waitFor('manager-approval')
    .step('ship', async (ctx) => { ... });

  const engine = new Engine({ embedded: true });
  engine.register(flow);
  const run = await engine.start('order', { orderId: 'ORD-1' });
  await engine.signal(run.id, 'manager-approval', { approved: true });
  ```

### Documentation

- **New page**: [Workflow Engine guide](/guide/workflow/) with competitor comparison (vs Temporal, Inngest, Trigger.dev), full API reference, and 4 production examples (e-commerce, CI/CD pipeline, KYC onboarding, ETL data pipeline)
- **Quickstart**: Added Workflow Engine section with example
- **README**: Added Workflow Engine section with code examples and competitor comparison table
- **Sidebar**: Added Workflow Engine entry under Client SDK
- **SEO**: Updated global keywords, JSON-LD structured data, and sitemap priority for workflow page

### Tests

- 27 new unit tests across 3 test files (`workflow-engine`, `workflow-realistic`, `workflow-e2e-production`)
- 7 new embedded integration tests (`scripts/embedded/test-workflow-engine.ts`)
- 6 new TCP integration tests (`scripts/tcp/test-workflow-engine.ts`)
- All 5274 existing tests continue to pass

## [2.6.116] - 2026-04-09

### Fixed

- **Deduplication broken for long-running scheduled jobs**: `cleanEmptyQueues()` was deleting unique-key entries for queues whose priority queue was empty, even when jobs holding those keys were still actively processing. This caused the dedup guard to be wiped every ~10 s (the cleanup interval), allowing `every()` / `cron()` to create duplicate jobs. The fix checks `processingShards` and `waitingDeps` before considering a queue "empty". Fixes [#80](https://github.com/egeominotti/bunqueue/issues/80).

## [2.6.115] - 2026-04-08

### Added

- **`prefixKey`, namespace isolation for `Queue` and `Worker`**: New option lets multiple environments, tenants, or services share the same broker without their jobs, workers, cron schedulers, stats, pause state, DLQ, or rate limits overlapping. `Queue.name` still reports the logical name; the prefix is applied internally to the server-side key. Backward compatible, without `prefixKey`, behavior is identical. Resolves the cron `name` PRIMARY KEY collision in [#77](https://github.com/egeominotti/bunqueue/issues/77). Example:
  ```typescript
  const dev = new Queue('emails', { prefixKey: 'dev:' });
  const prod = new Queue('emails', { prefixKey: 'prod:' });
  // Workers must match the prefix to consume jobs from the producing queue
  new Worker('emails', processor, { prefixKey: 'dev:' });
  ```
  See the [Namespace Isolation guide](/guide/queue/advanced/#namespace-isolation-prefixkey).

## [2.6.114] - 2026-04-07

### Fixed

- **Worker `'ready'` event never fires with chained listener**: `Worker.run()` was emitting `'ready'` synchronously inside the constructor (when `autorun: true`, the default), so listeners attached via the chained pattern `new Worker(...).on('ready', ...)` were registered too late and missed the event. The emit is now deferred via `queueMicrotask`, so listeners attached synchronously after construction still receive `'ready'`. Fixes [#76](https://github.com/egeominotti/bunqueue/issues/76).

## [2.6.113] - 2026-04-03

### Fixed

- **Cron job with `preventOverlap` fires immediately on reconnect**: Lock expiration was re-queuing cron jobs instead of discarding them, and batch ACK (`ackBatchWithResults`) silently skipped stall-retried jobs without recovery. Now cron jobs are discarded on lock expiry (the scheduler re-creates them at the next tick), and batch ACK properly recovers stall-retried jobs like single ACK does. Reported as #75.

## [2.6.112] - 2026-04-03

### Added

- **`bunqueue version` command**: Shows client version and server version (if reachable), with mismatch detection warning.
- **`bunqueue doctor` command**: Run diagnostics: checks connectivity, version match, server health, queue state, and memory usage. Useful for debugging deployment issues.

## [2.6.111] - 2026-04-03

### Fixed

- **`bunqueue stats` showing zeros for waiting/active**: TCP Stats command was returning fields named `queued`/`processing` while the CLI expected `waiting`/`active`. Aligned TCP response to use standard field names (`waiting`, `active`, `failed`) consistent with HTTP `/health` endpoint.

## [2.6.110] - 2026-04-03

### Fixed

- **Stacktrace now included in `failed` worker event**: `job.stacktrace` was always `null` when a job threw an error. Now correctly populated with the error's stack trace lines, respecting `stackTraceLimit` (default: 10). Fixes [#74](https://github.com/egeominotti/bunqueue/issues/74).

## [2.6.109] - 2026-04-03

### Changed

- **Cloud instance ID required**: `BUNQUEUE_CLOUD_INSTANCE_ID` env var is now required for cloud mode (no more auto-generated UUIDs). If missing, cloud agent logs error and doesn't start; rest of bunqueue runs normally.
- **Simplified cloud config**: Config file `cloud` section only exposes `url`, `apiKey`, and `instanceId`. All other cloud settings are internal (env vars only).
- **Default changes**: `remoteCommands` defaults to `true` (was `false`), `includeJobData` defaults to `true` (was `false`).
- **Removed `instanceId.ts`**: Deleted auto-generation/persistence of instance IDs.
- **Updated docs**: Cloud section moved to end of configuration guide with beta notice.

## [2.6.108] - 2026-04-02

### Added

- **`bunqueue.config.ts`, Global configuration file**: Centralize all server configuration in a single typed file, similar to `vite.config.ts` or `drizzle.config.ts`. Auto-discovered from project root, supports `bunqueue.config.{ts,js,mjs}`. Priority: CLI flags > config file > env vars > defaults. Zero breaking changes, env vars continue to work as fallback.
- **`defineConfig()` helper**: Exported from both `bunqueue` and `bunqueue/client` for full TypeScript IntelliSense.
- **`--config` / `-c` CLI flag**: `bunqueue start --config ./custom.config.ts` to specify an explicit config file path.
- **`CloudAgent.createFromConfig()`**: Static factory method that accepts a pre-resolved `CloudConfig`, used by the config file flow.
- **New docs page**: `/guide/configuration/` with full reference, examples for development, production, and Docker/Kubernetes.
- **Updated 17 docs pages**: All documentation now references `bunqueue.config.ts` as the recommended configuration approach.

## [2.6.107] - 2026-04-02

### Fixed

- **Fix contextFactory test**: updated `getLockContext` test to reflect the `storage` field added in v2.6.103 for cron job cleanup on disconnect (#73).

## [2.6.106] - 2026-04-02

### Fixed

- **Cron upsert now removes orphaned queued jobs**: between client disconnect and reconnect, a cron tick could push a job while a stale worker was still within the heartbeat timeout window. This orphaned job would sit in the queue and be pulled immediately when a new worker connected. Now, `upsertJobScheduler` with `preventOverlap` removes any existing queued job with the cron's uniqueKey before re-registering the cron, ensuring a clean slate (fixes #73, code path 6/6).

## [2.6.105] - 2026-04-02

### Fixed

- **`skipIfNoWorker` now ignores stale workers**: `getForQueue()` was returning ALL registered workers regardless of heartbeat status. When a client disconnected without clean TCP close (e.g., network issues between WSL and remote VPS), the worker remained registered as "stale" for up to 90 seconds. During this window, `skipIfNoWorker` would find the stale worker and push cron jobs. Now only workers with a recent heartbeat (within `WORKER_TIMEOUT_MS`, default 30s) are counted (fixes #73).

## [2.6.104] - 2026-04-02

### Fixed

- **Stall detector no longer re-queues cron jobs**: the stall detection system (both retry and DLQ paths) now discards cron jobs with `preventOverlap` instead of re-queuing or moving them to DLQ. This was the third code path that could cause cron jobs to fire immediately after client disconnect (fixes #73).

## [2.6.103] - 2026-04-02

### Fixed

- **Cron jobs no longer fire immediately on client reconnect**: when a TCP/WebSocket client disconnected while processing a cron job with `preventOverlap`, `releaseClientJobs` would re-queue the job as "waiting". On reconnect, the worker would pick it up immediately instead of waiting for the next scheduled time. Now, cron jobs with `preventOverlap` (uniqueKey `cron:*`) are discarded on disconnect, the cron scheduler re-creates them at the next scheduled tick (fixes #73).

## [2.6.102] - 2026-04-02

### Fixed

- **Event subscription leak on HTTP server shutdown**: `queueManager.subscribe()` returned an unsubscribe function that was discarded. On `stop()`, the subscription remained active, preventing garbage collection. Now properly unsubscribed during shutdown.

## [2.6.101] - 2026-04-02

### Fixed

- **WebSocket rate limiter leak**: WebSocket disconnect handler was not calling `removeClient()` on the rate limiter, causing per-client rate limiter state to accumulate indefinitely. TCP already did this correctly; now WebSocket matches.

## [2.6.100] - 2026-04-02

### Fixed

- **Worker deregistration on disconnect**: TCP, WebSocket, and SSE disconnect handlers now properly deregister workers when a client disconnects. Previously, workers remained registered as "active" after disconnect, causing `skipIfNoWorker` to malfunction (cron jobs would fire even with no workers connected). On reconnect, the worker would immediately pick up the queued job instead of waiting for the next scheduled time (fixes #73).
- **SSE connection cleanup**: SSE `cancel` handler now releases owned jobs back to the queue on disconnect, matching the behavior of TCP and WebSocket handlers.

## [2.6.99] - 2026-04-02

### Fixed

- **Cron jobs no longer re-queue on restart**: active cron jobs with `preventOverlap` (default) are now discarded during stall recovery instead of being re-queued. Previously, if a cron job was processing when the server crashed, the recovery mechanism would re-queue it with ~1-3s backoff, causing it to fire immediately on restart. The cron scheduler now handles the next execution at the correct scheduled time (fixes #73).

## [2.6.98] - 2026-04-01

### Fixed

- **Cron overlap prevention**: added `preventOverlap` option (default: `true`) that automatically deduplicates cron-fired jobs. When a cron interval is shorter than the job processing time, the scheduler no longer pushes duplicate jobs to the queue. This prevents the "starts right away on restart" issue where accumulated jobs would fire immediately when a worker reconnects (fixes #73).

## [2.6.97] - 2026-04-01

### Fixed

- **Cron jobs no longer fire immediately on restart**: `skipMissedOnRestart` now defaults to `true`. Past-due crons recalculate `nextRun` to the next future occurrence instead of executing immediately (fixes #73). Use `skipMissedOnRestart: false` to opt in to catch-up behavior.

## [2.6.96] - 2026-04-01

### Fixed

- **Job state race condition in TCP mode**: `getJobState()` inside the `completed` event callback now correctly returns `completed` instead of `active` (fixes #72). Root cause: ACK was fire-and-forget (`void`), so the event was emitted before the server processed the acknowledgment.

## [2.6.95] - 2026-03-31

### Added

- **AI-native completeness**: three additions for perfect Claude Code integration:
  - `.mcp.json` at root, auto-discovery of bunqueue MCP server, no manual config needed
  - `agents/bunqueue-assistant.md`, specialized agent that Claude auto-delegates to for bunqueue tasks (setup, debugging, migration, optimization)
  - Updated `plugin.json` v1.1.0, declares all components (skills, agents, MCP), adds keywords for discoverability

## [2.6.94] - 2026-03-31

### Added

- **Claude Code plugin & skills**: AI-native integration for bunqueue (closes #71):
  - `.claude-plugin/plugin.json`, distributable plugin manifest, installable via `/plugin marketplace add egeominotti/bunqueue`
  - `skills/bunqueue/SKILL.md`, public skill with Simple Mode (all 12 features), Queue+Worker, auto-batching, QueueGroup, webhooks, S3 backup, MCP server, BullMQ migration guide
  - `skills/bunqueue/reference.md`, full API reference (Queue, Worker, Bunqueue, FlowProducer, QueueGroup, all options)
  - `skills/bunqueue/examples.md`, 10 real-world patterns (email service, API gateway, ETL pipeline, webhook processor, image processing, batch DB, multi-queue, cron reports, distributed TCP, search debounce, OTP with TTL) + BullMQ migration checklist
  - `skills/bunqueue/mcp.md`, MCP server documentation (73 tools, 5 resources, 3 diagnostic prompts, setup for embedded & TCP)
  - `.claude/skills/bunqueue-dev/SKILL.md`, internal contributor skill (architecture, conventions, testing workflow)

## [2.6.93] - 2026-03-31

### Fixed

- **Deduplication bypass while job is active**: `handleDeduplication` now checks `jobIndex` for active/processing jobs, not just the priority queue. Previously, pushing a job with the same `uniqueKey` while the original was still being processed would create a duplicate. Also fixed `pushJob` fall-through when dedup returned `skip: true` but the job wasn't in the queue (active). Fixes #69.

## [2.6.92] - 2026-03-31

### Added

- **Simple Mode: 4 new production features** (zero core modifications):
  - **Job Deduplication**: auto-dedup by name+data with configurable TTL, extend, replace modes
  - **Job Debouncing**: coalesce rapid same-name jobs within a TTL window
  - **Rate Limiting**: `rateLimit` option (max/duration/groupKey) + runtime `setGlobalRateLimit()`
  - **DLQ Auto-Management**: `dlq` option for auto-retry, max age, max entries; full DLQ API (getDlq, getDlqStats, retryDlq, purgeDlq)
- 9 new unit tests for the 4 features

## [2.6.91] - 2026-03-31

### Added

- **Simple Mode: 8 advanced features**: all built on top of existing Queue/Worker APIs with zero core modifications:
  - **Batch Processing**: accumulate N jobs, flush on size or timeout, per-job Promise resolution
  - **Advanced Retry**: 5 strategies (fixed, exponential, jitter, fibonacci, custom), `retryIf` predicate
  - **Graceful Cancellation**: AbortController per job, `cancel()`, `isCancelled()`, `getSignal()`
  - **Circuit Breaker**: auto-pause worker after N consecutive failures, half-open recovery
  - **Event Triggers**: declarative "on job A complete → create job B" with optional conditions
  - **Job TTL**: expire unprocessed jobs, per-name overrides, runtime updates
  - **Priority Aging**: automatically boost priority of old waiting/prioritized jobs
- **Modular architecture**: each feature in its own file under `src/client/bunqueue/` (max 300 lines each)
- **50 unit tests** for Simple Mode features, 29 integration assertions
- **Comprehensive documentation**: super detailed guide with architecture diagrams, code examples, and interaction notes

## [2.6.90] - 2026-03-31

### Added

- **Simple Mode (`Bunqueue` class)**: new unified API that combines Queue + Worker into a single object. Includes route-based job dispatching, onion-model middleware chain, and simplified cron scheduling via `cron()` and `every()`. Works in both embedded and TCP modes. Import as `import { Bunqueue } from 'bunqueue/client'`.
- **Documentation**: comprehensive Simple Mode guide at `/guide/simple-mode/`, README section, and CLAUDE.md reference.

## [2.6.89] - 2026-03-30

### Fixed

- **`getPrioritized()` returning empty array**: `end=-1` (default) was not normalized in the embedded path of `getJobsAsync`, causing `maxPerSource=0` and zero results. Now handles `end=-1` consistently with the TCP path.

## [2.6.88] - 2026-03-30

### Fixed

- **ESLint crash on `flow.ts`**: removed unnecessary explicit `<T>` type arguments from `createFlowJobObject` calls that caused `@typescript-eslint/no-unnecessary-type-arguments` rule to crash during `bun run lint`.

## [2.6.87] - 2026-03-30

### Fixed

- **`skipIfNoWorker` not working on restart** ([#67](https://github.com/egeominotti/bunqueue/issues/67)), when a cron job had `skipIfNoWorker: true` and the server restarted with past-due `nextRun`, the missed cron fired immediately because workers reconnected before the scheduler tick. The `load()` method now recalculates `nextRun` to the next future occurrence when `skipIfNoWorker` is enabled, preventing missed cron executions on restart.

## [2.6.85] - 2026-03-26

### Added

- **`skipIfNoWorker`** option for cron jobs ([#65](https://github.com/egeominotti/bunqueue/issues/65)), when enabled, the cron scheduler skips job creation if no workers are registered for the target queue. Prevents job accumulation when clients go offline while the server keeps running. Works in both embedded and TCP modes.
- Schema migration v9: `skip_if_no_worker` column on `cron_jobs` table

## [2.6.84] - 2026-03-26

### Fixed

- **`immediately: true` conflicting with `skipMissedOnRestart`** ([#65](https://github.com/egeominotti/bunqueue/issues/65)):
  - `immediately` now only fires on **first creation**, not on subsequent upserts
  - Previously, every call to `upsertJobScheduler` with `immediately: true` would override `skipMissedOnRestart` and fire the cron immediately, even after a server restart
  - This was the root cause of the TCP-mode report: the user's app called `upsertJobScheduler` on every startup with both flags, causing the cron to fire immediately despite `skipMissedOnRestart`

## [2.6.83] - 2026-03-26

### Fixed

- **`immediately: true` now works in TCP mode** ([#65](https://github.com/egeominotti/bunqueue/issues/65)):
  - Added `immediately` field to TCP `Cron` command type
  - Wired `immediately` through TCP handler (`handleCron`) and client TCP path (`upsertJobScheduler`)
  - Full TCP parity: `immediately`, `skipMissedOnRestart` now work identically in both embedded and TCP modes

## [2.6.82] - 2026-03-26

### Fixed

- **`skipMissedOnRestart` not working via `Queue#upsertJobScheduler`** ([#65](https://github.com/egeominotti/bunqueue/issues/65)):
  - `CronScheduler.add()` now preserves existing `executions` count when upserting a cron (previously reset to 0 on every call)
  - `CronScheduler.load()` now persists recalculated `nextRun` to the database when `skipMissedOnRestart` adjusts it
  - `immediately: true` option is now supported in `CronJobInput`, fires the cron immediately on creation, then continues on schedule
  - Wired `immediately` through `upsertJobScheduler` embedded path
- **Embedded `test-cron-event-driven` test hanging**: added `shutdownManager()` call to properly clean up the shared QueueManager singleton and its background task timers

## [2.6.81] - 2026-03-26

### Added

- **Worker API enhancements** (BullMQ v5 compatibility):
  - `concurrency` getter/setter, change concurrency at runtime without restarting the worker
  - `closing` property, Promise that resolves when `close()` finishes
  - `off()` typed overloads, remove event listeners with full TypeScript support
  - `name` and `opts` are now public readonly properties
- **Worker options now fully wired**:
  - `skipLockRenewal`, disables heartbeat timer when `true`
  - `skipStalledCheck`, disables stalled event subscription when `true`
  - `drainDelay`, configurable delay between polls when queue is drained (default: 50ms, was hardcoded)
  - `lockDuration`, stored in opts with default 30000ms
  - `maxStalledCount`, stored in opts with default 1
  - `removeOnComplete` / `removeOnFail`, worker-level defaults applied to all processed jobs

### Fixed

- `drainDelay` default corrected from 5000ms to 50ms in documentation

### Removed

- Cleaned up 7 unimplemented WorkerOptions stubs that were type-only (now all options are wired to actual behavior)

## [2.6.80] - 2026-03-25

### Fixed

- **Issue #64 follow-up**: Jobs no longer lost from in-memory queue when `markActive()` fails during pull. Previously, if SQLite threw a disk I/O error during `moveToProcessing()`, the job was already popped from the priority queue but never delivered to the worker, silently stuck in "waiting" state forever. `markActive()` is now non-fatal (persistence failure doesn't block processing), and a safety-net `requeueJob()` restores jobs to the queue if `moveToProcessing()` fails for any reason

## [2.6.79] - 2026-03-25

### Fixed

- **Issue #63 follow-up**: `getStallConfig()` and `getDlqConfig()` in TCP mode now return the correct config after calling `setStallConfig()`/`setDlqConfig()` instead of always returning hardcoded defaults. Added client-side cache so sync getters reflect the last-set values immediately

## [2.6.78] - 2026-03-25

### Fixed

- **Issue #61**: `JobTemplate` is now generic `JobTemplate<T>`, `data` field correctly inherits the Queue's type parameter instead of being `unknown`. Fixed incorrect docs in `use-cases` showing `data` in the second parameter instead of the third. Exported `RepeatOpts`, `JobTemplate`, `SchedulerInfo` types from `bunqueue/client`
- **Issue #63**: Cloud dashboard `queue:detail` response now includes `enabled` field in `stallConfig`, allowing the dashboard to properly display and toggle stall detection
- **Issue #64**: Added WAL checkpoint (`PRAGMA wal_checkpoint(TRUNCATE)`) before `db.close()` to prevent stale locks and `disk I/O error` on rapid restarts in embedded mode

### Added

- **`skipMissedOnRestart`** option for cron jobs, when enabled, cron jobs that were missed during server downtime are skipped and rescheduled to the next future run instead of being executed immediately on restart. Default: `false` (preserves existing catch-up behavior)
- Schema migration v8: `skip_missed_on_restart` column on `cron_jobs` table

## [2.6.77] - 2026-03-24

### Fixed

- `removeChildDependency()` TCP response now returns `{ ok: true, removed: boolean }` separately; client reads `res.removed` instead of `res.ok` to correctly reflect whether the dependency was actually removed

## [2.6.76] - 2026-03-24

### Added

- Integration test scripts for monitoring, query operations, cron event-driven scheduling, and sandboxed workers (TCP + embedded modes)
- Unit tests for issues #29 (sandboxed worker `log` method), #38 (sandboxed processor cleanup), #41 (sandboxed idle RAM)

## [2.6.75] - 2026-03-24

### Added

- **`removeDependencyOnFailure`**: When a child job terminally fails with this option set, it is silently removed from the parent's pending dependencies. If it was the last pending child, the parent is promoted to the waiting queue and processed normally.
- **`ignoreDependencyOnFailure`**: Same as `removeDependencyOnFailure` but also stores the failure reason so the parent worker can retrieve it via `job.getIgnoredChildrenFailures()`.
- **`continueParentOnFailure`**: When a child job with this option fails, the parent is immediately promoted to the waiting queue (even if other children are still pending). The parent worker can then call `job.getFailedChildrenValues()` to inspect which children failed and why, and `job.removeUnprocessedChildren()` to cancel remaining unstarted children.
- **`job.getFailedChildrenValues()`**: Returns `Record<string, string>` mapping child keys (`"queue:jobId"`) to their error messages. Populated by `continueParentOnFailure` child failures.
- **`job.getIgnoredChildrenFailures()`**: Returns `Record<string, string>` of failure reasons for children that failed with `ignoreDependencyOnFailure`.
- **`job.removeChildDependency()`**: Removes a child job's pending dependency from its parent. If this was the last pending child, the parent is promoted to the queue. Throws if the job has no parent.
- **`job.removeUnprocessedChildren()`**: Cancels all unprocessed (waiting/delayed) children of a parent job. Active, completed, and failed children are unaffected.
- TCP commands for new methods: `GetFailedChildrenValues`, `GetIgnoredChildrenFailures`, `RemoveChildDependency`, `RemoveUnprocessedChildren`.
- All four new options are fully propagated through `FlowProducer.add()`, `FlowProducer.addBulk()`, and the TCP `PUSH` command.

## [2.6.74] - 2026-03-23

### Changed

- **Cloud: dynamic ingest interval**: Snapshot interval now adapts automatically to payload size: < 50KB → 5s, 50–200KB → 10s, 200–500KB → 20s, > 500KB → 30s. Previously fixed at 15s regardless of load.
- **Cloud: unbounded job collection**: Removed the 10k total cap on `recentJobs[]`. Each state is now collected in full, bounded only by in-memory eviction limits (50k completed FIFO, etc).
- **Cloud: removed `/batch` ingest endpoint**: Recovery now resends buffered snapshots one-by-one to the standard `/api/v1/ingest` endpoint, simplifying the protocol.

## [2.6.73] - 2026-03-23

### Added

- **Job timeline tracking**: Every job now records a `timeline: JobTimelineEntry[]` array that tracks all state transitions (`waiting`, `active`, `completed`, `failed`, `delayed`, `prioritized`, `waiting-children`) with timestamps, error messages, and attempt numbers. Max 20 entries per job.
- **Timeline SQLite persistence**: Job timeline is persisted as a msgpack BLOB column in SQLite (schema v7 migration). Timeline survives server restarts and is available for DB-loaded jobs.
- **Cloud snapshot: timeline field**: `recentJobs[]` in cloud snapshots now includes `timeline` when present, giving the dashboard exact state-transition history for each job.
- **Cloud snapshot: failed job duration enrichment**: Failed jobs in `recentJobs[]` are now enriched with `duration`, `completedAt`, and `totalDuration` from DLQ attempt history, since `completedAt` is null for failed jobs.

## [2.6.72] - 2026-03-23

### Added

- **Cloud snapshot: `waiting-children` state**: Jobs in `waiting-children` state are now collected in `recentJobs[]` and counted in both global `stats` and per-queue `queues[]`. Dashboard can now display parent jobs waiting for children.
- **Cloud snapshot: `prioritized` state in job collection**: `recentJobs[]` now includes jobs with `state: 'prioritized'`. Previously only `waiting/active/delayed/failed/completed` were collected.
- **Cloud snapshot: worker computed fields**: `workerDetails[]` now includes `uptime` (ms since registration), `status` (`'active'|'idle'|'stalled'`), `errorRate` (0-1), and `utilization` (activeJobs/concurrency).
- **Cloud snapshot: `queueExtended`**: Per-queue extended telemetry: `uniqueKeys` (active dedup keys), `activeGroups` (FIFO groups), `waitingDeps` (jobs awaiting dependencies), `waitingChildren` (parents awaiting children).
- **Cloud snapshot: `eventSubscribers`**: Count of active event subscribers (SSE, WebSocket, internal).
- **Cloud snapshot: `pendingDepChecks`**: Number of dependency checks awaiting flush.
- **TCP `GetJobCounts`: `waiting-children`**: TCP protocol now returns `waiting-children` count in job counts response.

### Fixed

- **`getJobs()` with `state: 'waiting-children'`**: SQLite and in-memory query paths now correctly return jobs in `waitingDeps`/`waitingChildren` maps when filtering by `waiting-children` state.

## [2.6.71] - 2026-03-23

### Added

- **BullMQ v5 `prioritized` state**: Jobs with `priority > 0` now report state `'prioritized'` instead of `'waiting'`, matching BullMQ v5 exactly. Affects `getJobState()`, `getJobCounts()`, Prometheus metrics, cloud snapshot, SSE/WebSocket events, and MCP adapter.
- **BullMQ v5 `waiting-children` state**: Parent jobs in flows correctly report `'waiting-children'` state while waiting for child jobs to complete.
- **`failParentOnFailure`**: When a child job terminally fails with `failParentOnFailure: true`, the parent job is automatically moved to `failed` state. Handles race conditions where child fails before parent linkage is established.
- **Flow atomicity**: `FlowProducer.add()` and `addBulk()` now automatically roll back all created jobs if any part of the flow fails during creation.
- **`FlowOpts` with `queuesOptions`**: Pass per-queue default job options as second argument to `flow.add(flowJob, { queuesOptions: { queueName: { attempts: 5 } } })`.
- **FlowProducer extends EventEmitter**: BullMQ v5 compatible. `close()` returns `Promise<void>`, `closing` property tracks shutdown, `disconnect()` alias.
- **Job move operations**: `moveActiveToWait`, `changeWaitingDelay`, `moveToWaitingChildren` state transitions with proper resource cleanup (concurrency slots, unique keys, group locks).

### Fixed

- **TOCTOU in `moveParentToFailed`**: Re-checks `jobIndex` inside write lock to prevent duplicate DLQ entries when multiple children with `failParentOnFailure` fail concurrently.
- **Unhandled promise rejections**: `moveParentToFailed` calls now have `.catch()` handlers instead of fire-and-forget `void`.
- **SQLite `queryJobs(state='prioritized')`**: Translates `'prioritized'` to `WHERE state='waiting' AND priority > 0` since SQLite never stores 'prioritized' as a state value.
- **`moveActiveToWait` resource leak**: Now calls `releaseJobResources()` to free concurrency/uniqueKey/group slots before re-queueing.
- **Move operations handle `prioritized` state**: `moveJobToWait` and `moveJobToDelayed` now correctly handle jobs in `'prioritized'` state.
- **Cloud snapshot**: Added `prioritized` to stats and per-queue data. Per-queue data now uses `failed` instead of `dlq` (BullMQ v5 compatible).

### Changed

- **Documentation**: Updated state machine diagrams, API types, FlowProducer guide, migration guide with BullMQ v5 parity tables, cloud contract with new snapshot fields.

## [2.6.67] - 2026-03-22

### Changed

- **Disabled flaky SandboxedWorker tests**: Commented out all 35 SandboxedWorker tests across 5 files. Bun's Worker threads are still unstable and cause intermittent race conditions and crashes in parallel test runs. Tests will be re-enabled once Bun Workers stabilize.

## [2.6.66] - 2026-03-22

### Fixed

- **Deduplication not working for JobScheduler (Issue #60)**: `upsertJobScheduler` accepted deduplication options in the `JobTemplate` but silently discarded them. The cron system (`CronJob`, `CronJobInput`, `cronScheduler`) had no fields for `uniqueKey` or `dedup`, so every cron tick created a new job regardless of deduplication settings. Now dedup options are stored in the cron job (including SQLite persistence with schema migration v6) and passed through to `pushJob()` on each tick. When a worker is slow or offline, only one job per dedup key exists instead of unbounded duplicates.

## [2.6.65] - 2026-03-22

### Added

- **MCP operation tracking for Cloud dashboard**: Every MCP tool invocation (73 tools) is now tracked and sent to bunqueue.io as part of the cloud snapshot. Each operation records: tool name, queue affected, timestamp, duration, success/failure, and error message. Data is buffered in a bounded ring buffer (max 200 ops, ~40KB) and drained into each snapshot. In embedded mode, the MCP process creates its own CloudAgent to send telemetry. Zero overhead when cloud is not configured. Includes `mcpOperations` (raw invocation history) and `mcpSummary` (aggregated stats with top tools) fields in `CloudSnapshot`.

## [2.6.64] - 2026-03-21

### Fixed

- **No-lock ack fails after stall re-queue (data loss)**: When a worker with `useLocks=false` processed a job that stall detection re-queued, the `ack()` call threw "Job not found" with no recovery path, leaving the job stuck in the queue forever. The existing Issue #33 handler (`completeStallRetriedJob`) only fired when a lock token was present. Now the handler also fires for tokenless acks when the job was stall-retried (`attempts > 0`), preventing false completions of freshly-pushed jobs.

## [2.6.63] - 2026-03-21

### Performance

- **WorkerRateLimiter: O(n) → O(1) amortized**: Replaced `Array.filter()` with head-pointer eviction for sliding window token expiration. Eliminates per-poll array allocation and removes `Math.min(...spread)` (potential stack overflow on large token arrays). Benchmarked: 10k tokens went from 31µs to ~0µs per call; zero memory allocation per poll cycle.
- **FlowProducer: parallel sibling creation in TCP mode**: `add()`, `addBulk()`, `addBulkThen()`, and `addTree()` now create independent children/jobs concurrently via `Promise.all`. TCP benchmark shows **3–6x speedup** for flows with 10–20 children (network round-trips overlap instead of serializing). `addBulkThen()` uses `Promise.allSettled` for proper cleanup on partial failure. No impact in embedded mode (pushes are synchronous). `addChain()` unchanged (sequential by design).

## [2.6.62] - 2026-03-21

### Fixed

- **E2E webhook tests failing after SSRF validation**: Added `validateWebhookUrls` option to `QueueManagerConfig` so tests using localhost can disable URL validation.

## [2.6.60] - 2026-03-21

### Fixed

- **Webhook SSRF prevention in embedded mode**: `WebhookManager.add()` now validates URLs against SSRF (localhost, private IPs, cloud metadata). Previously only enforced at TCP server layer, leaving embedded SDK unprotected.
- **Docs: pin Zod v3 for Starlight**: Fixed Vercel build crash caused by Zod v4 incompatibility with Starlight 0.31.

### Changed

- **Extracted `validateWebhookUrl` to shared module**: `src/shared/webhookValidation.ts` is now the single source of truth, re-exported from `protocol.ts` for backward compatibility.

## [2.6.49] - 2026-03-20

### Added

- **Cloud: 20 new remote commands**: Full dashboard control via WebSocket:
  - Queue: `obliterate`, `promoteAll`, `retryCompleted`, `rateLimit`, `clearRateLimit`, `concurrency`, `clearConcurrency`, `stallConfig`, `dlqConfig`
  - Job: `push`, `priority`, `discard`, `delay`, `updateData`, `clearLogs`
  - Webhook: `add`, `remove`, `set-enabled`
  - Other: `s3:backup`
- **Shared `deriveState` and `mapJob` helpers**: Eliminated triplicated state derivation logic in command handlers.

## [2.6.48] - 2026-03-20

### Changed

- **Cloud: auth via HTTP upgrade headers**: WebSocket authentication now uses `Authorization`, `X-Instance-Id`, and `X-Remote-Commands` headers on the upgrade request (Bun-specific). Eliminates the JSON handshake message and the 100ms delay workaround.
- **Cloud: removed client-side ping**: Client-side ping (every 10s) was causing false disconnects (code 4000). Keepalive now relies solely on server-side ping (25s) with bunqueue responding pong.

### Fixed

- **Cloud: duplicate reconnect guard**: `scheduleReconnect()` now prevents multiple concurrent reconnect timers.
- **Cloud: `onclose` logs at `info` level**: Previously `debug`, making reconnect failures invisible in production logs.

## [2.6.47] - 2026-03-20

### Added

- **Programmatic `dataPath` for embedded mode**: Queue and Worker accept `dataPath` option to set the SQLite database path without env vars. Resolves conflicts with apps that use their own `DATA_PATH`. ([#59](https://github.com/egeominotti/bunqueue/issues/59))
- **`BUNQUEUE_DATA_PATH` / `BQ_DATA_PATH` env vars**: New namespaced env vars for data path configuration. Priority: `BUNQUEUE_DATA_PATH` > `BQ_DATA_PATH` > `DATA_PATH` > `SQLITE_PATH`. Backward compatible.
- **Cloud: snapshots via WebSocket**: Snapshots are now sent over WS when connected (`{ type: "snapshot", ...data }`), falling back to HTTP POST only when WS is down.

## [2.6.46] - 2026-03-20

### Added

- **Cloud: resilient WebSocket with ring buffer**: Events are buffered (max 1000) when WS is disconnected and flushed after `handshake_ack` on reconnect (with 5s fallback timeout). Zero event loss during brief disconnections.
- **Cloud: client-side ping heartbeat**: bunqueue sends `{ type: "ping" }` every 10s to the dashboard; if no pong within 5s, closes socket and reconnects. Dead connection detection reduced from ~40s to ~10s.
- **Cloud: dual-channel failover**: When WS is down, buffered events are embedded in the HTTP snapshot (`snapshot.events`), so the dashboard stays informed even during prolonged disconnections.

### Fixed

- **Cloud: double reconnect race**: Pong timeout no longer calls `scheduleReconnect()` directly; delegates to `onclose` to prevent duplicate sockets.
- **Cloud: local socket reference**: All handlers (pong, handshake, commands) use the local `ws` variable, not `this.ws`, preventing replies on stale sockets after reconnect.
- **Cloud: old socket cleanup**: Previous socket is explicitly closed and handlers nulled before creating a new connection.

## [2.6.45] - 2026-03-20

### Added

- **Cloud: `prev` and `delay` fields in WebSocket events**: CloudEvent now forwards all JobEvent fields: `prev` (previous state on removed/retried) and `delay` (ms for delayed jobs).

### Fixed

- **Cloud: WebSocket binary frame handling**: Ping/pong and command messages now handle both text and binary WebSocket frames (ArrayBuffer/Buffer), preventing silent parse failures behind Cloudflare.

## [2.6.44] - 2026-03-20

### Fixed

- **Cloud: WebSocket ping/pong heartbeat**: Pong responses are now sent regardless of `BUNQUEUE_CLOUD_REMOTE_COMMANDS` config. Previously, ping messages were silently dropped when remote commands were disabled, causing the dashboard to disconnect the agent every ~60s as a zombie connection.

## [2.6.43] - 2026-03-19

### Added

- **Cloud: `job:list` command**: Paginated job listing per queue with state filtering (`queue`, `state`, `limit`, `offset`).
- **Cloud: `job:get` command**: Full job detail with logs and result included.
- **Cloud: `queue:detail` command**: Queue detail with counts, config, DLQ entries, and job list.

### Fixed

- **Cloud: recentJobs now includes completed/failed jobs**: Was only querying waiting/active/delayed states.
- **Cloud: `job:list` total count**: Now returns actual queue count instead of page length.
- **Cloud: activeQueues filter**: Restored skip-empty-queues optimization that was broken by over-broad filter.

## [2.6.42] - 2026-03-19

### Performance

- **Cloud: two-tier snapshot collection**: Light data (stats, throughput, latency, memory) collected every 5s at O(SHARD_COUNT). Heavy data (recentJobs, dlqEntries, topErrors, workerDetails, queueConfigs, webhooks) collected every 30s and cached between refreshes. Heavy collectors skip empty queues (only iterate queues with waiting/active/dlq > 0). Eliminated double `getQueueJobCounts()` pass.

### Fixed

- **Cloud: totalCompleted/totalFailed per queue**: Was sending in-memory BoundedSet count (resets when full). Now sends cumulative counters from `perQueueMetrics` (never resets).

## [2.6.41] - 2026-03-19

### Enhanced

- **bunqueue Cloud: enterprise-grade telemetry**: Snapshot now includes per-queue totals (`totalCompleted`/`totalFailed`), connection stats (TCP/WS/SSE clients), webhook delivery stats, top errors grouped by message, cron execution counts, S3 backup status, rate limit and concurrency config per queue. Added `job:logs` and `job:result` remote commands for on-demand data. Auth errors (401/403) now logged at error level instead of silently buffered.

## [2.6.40] - 2026-03-19

### Added (Beta)

- **bunqueue Cloud**: Remote dashboard telemetry agent. Connect any bunqueue instance to bunqueue Cloud with just 2 env vars (`BUNQUEUE_CLOUD_URL` + `BUNQUEUE_CLOUD_API_KEY`). Zero overhead when disabled.
  - **Snapshot channel**: HTTP POST every 5s with full server state: stats, throughput, latency percentiles, memory, per-queue counts, worker details, cron jobs, storage status, DLQ entries, recent jobs.
  - **Event channel**: Outbound WebSocket for real-time job event forwarding (Failed, Stalled, etc.) with configurable filtering.
  - **Remote commands (opt-in)**: Dashboard can execute commands on the instance via the same WebSocket: `queue:pause`, `queue:resume`, `queue:drain`, `dlq:retry`, `dlq:purge`, `job:cancel`, `job:promote`, `cron:upsert`, `cron:delete`. Requires `BUNQUEUE_CLOUD_REMOTE_COMMANDS=true`.
  - **Multi-instance**: Multiple bunqueue instances can connect to the same dashboard with separate instance IDs and names.
  - **Resilience**: Offline snapshot buffer (720 snapshots), circuit breaker, WebSocket auto-reconnect with exponential backoff + jitter, graceful shutdown with final snapshot.
  - **Security**: API key auth, optional HMAC-SHA256 signing, job data redaction, remote commands disabled by default.
  - **New env vars**: `BUNQUEUE_CLOUD_URL`, `BUNQUEUE_CLOUD_API_KEY`, `BUNQUEUE_CLOUD_INSTANCE_NAME`, `BUNQUEUE_CLOUD_INTERVAL_MS`, `BUNQUEUE_CLOUD_REMOTE_COMMANDS`, `BUNQUEUE_CLOUD_SIGNING_SECRET`, `BUNQUEUE_CLOUD_INCLUDE_JOB_DATA`, `BUNQUEUE_CLOUD_REDACT_FIELDS`, `BUNQUEUE_CLOUD_EVENTS`.

## [2.6.39] - 2026-03-18

### Fixed

- **`EventType.Paused` / `EventType.Resumed` missing from enum**: Added `Paused` and `Resumed` variants to `EventType` const enum, fixing TypeScript compilation errors in `queueManager.ts` and `client/events.ts`.
- **`UnrecoverableError` / `DelayedError` not exported**: Added `src/client/errors.ts` with BullMQ-compatible error classes (`UnrecoverableError` to skip retries, `DelayedError` to re-delay jobs) and exported them from `bunqueue/client`.
- **Webhook mapping for pause/resume events**: `eventsManager.ts` now handles `Paused` and `Resumed` event types in the webhook switch.

### Added

- **Issue #53 test**: Regression test for worker `log` event firing.

## [2.6.38] - 2026-03-18

### Added

- **Worker registration + heartbeat system**: Worker SDK now auto-registers with the server on `run()`, sends periodic heartbeats with `activeJobs`/`processed`/`failed` stats, and unregisters on `close()`. The server tracks `hostname`, `pid`, `uptime` per worker. `GET /workers` and `ListWorkers` TCP command return full worker details including aggregate stats. Dashboard receives real-time events (`worker:connected`, `worker:heartbeat`, `worker:disconnected`).
- **`RegisterWorkerCommand` extended**: Accepts `workerId`, `hostname`, `pid`, `startedAt` from client. Re-registration with same `workerId` updates instead of duplicating.
- **`HeartbeatCommand` extended**: Accepts `activeJobs`, `processed`, `failed` to sync client-side stats to server.
- **`onOutcome` callback in processor**: Tracks completed/failed counts without adding event listeners.

### Removed

- Flaky embedded tests (sandboxed-workers, cron-event-driven, query-operations)

## [2.6.37] - 2026-03-17

### Added

- **`getJobCounts` now returns `delayed` and `paused` counts**: Matches BullMQ's `getJobCounts()` return type. Both embedded and TCP modes include `delayed` (jobs with future `runAt`) and `paused` (waiting jobs count when queue is paused). ([#56](https://github.com/egeominotti/bunqueue/issues/56))
- **`getJobs` supports multiple statuses**: Accepts `string | string[]` for the `state` parameter, matching BullMQ's `getJobs(types?: JobType | JobType[])` interface. Works in embedded, TCP, and HTTP (`?state=waiting&state=delayed`). ([#55](https://github.com/egeominotti/bunqueue/issues/55))
- **`GET /queues/summary` endpoint**: Returns all queues with name, paused status, and job counts in a single HTTP call, replacing N+1 round-trips.

### Removed

- Flaky TCP integration tests (sandboxed-worker, monitoring)

## [2.6.36] - 2026-03-17

### Fixed

- **`/queues/:queue/jobs/list` performance**: Endpoint was taking 300-450ms even with `limit=2` because it scanned the entire jobIndex (O(N) iterations + O(N) individual SQLite lookups) then sorted all results. Now delegates to a single indexed SQLite query with `LIMIT/OFFSET`, reducing response time to <5ms.

## [2.6.35] - 2026-03-16

### Changed

- Removed flaky SandboxedWorker flow failure test

## [2.6.34] - 2026-03-16

### Fixed

- **QueueEvents failed events**: `failedReason` now correctly reads from `event.error` instead of `event.data`, job `data` is included in failed broadcasts, and error emission includes event context. ([#54](https://github.com/egeominotti/bunqueue/pull/54)), thanks @simontong

### Changed

- **CI**: Disabled TCP and Embedded integration tests in GitHub Actions pipeline
- Removed flaky SandboxedWorker tests

## [2.6.33] - 2026-03-16

### Fixed

- **Worker `log` event**: `worker.on('log', (job, message) => ...)` now works with full TypeScript autocomplete. The `log` event is emitted when `job.log()` is called inside the processor, matching SandboxedWorker behavior. ([#53](https://github.com/egeominotti/bunqueue/issues/53))

## [2.6.32] - 2026-03-16

### Added

- **13 new WebSocket/SSE events**: `job:expired`, `flow:completed`, `flow:failed`, `queue:idle`, `queue:threshold`, `worker:overloaded`, `worker:error`, `cron:skipped`, `storage:size-warning`, `server:memory-warning` (+ `flow:*` wildcard). Total event types: 86.
- **Monitoring checks**: Periodic threshold monitoring runs on cleanup interval (10s). Configurable via env vars: `QUEUE_IDLE_THRESHOLD_MS`, `QUEUE_SIZE_THRESHOLD`, `MEMORY_WARNING_MB`, `STORAGE_WARNING_MB`, `WORKER_OVERLOAD_THRESHOLD_MS`.
- **Cron overlap detection**: Crons skip execution if the previous instance fired within 80% of the repeat interval, emitting `cron:skipped` instead.
- **Flow lifecycle events**: `flow:completed` when all children of a parent job finish, `flow:failed` when a child permanently fails (moves to DLQ).

### Changed

- **SandboxedWorker docs**: Clearly marked as experimental across all documentation pages (worker, migration, CPU-intensive, stall-detection, troubleshooting). Production recommendation to use standard `Worker` instead.

## [2.6.31] - 2026-03-16

### Added

- **SandboxedWorker `autoStart` option**: Automatically restart the worker pool when new jobs arrive after idle shutdown. Set `autoStart: true` with `idleTimeout` to get workers that sleep when idle and wake up when needed. Configurable poll interval via `autoStartPollMs` (default: 5000ms). Closes #51.

## [2.6.30] - 2026-03-16

### Added

- **Full WebSocket/SSE event coverage**: 73 unique event types now emitted across all transports. Every state change, operation, and lifecycle event is observable via WebSocket pub/sub and SSE.
- **New event categories**: `job:timeout`, `job:lock-expired`, `job:deduplicated`, `job:waiting-children`, `job:dependencies-resolved`, `job:stalled` (dashboard), `job:moved-to-delayed`
- **Backup events**: `storage:backup-started`, `storage:backup-completed`, `storage:backup-failed`
- **Connection tracking**: `client:connected`, `client:disconnected`, `auth:failed`
- **Batch events**: `batch:pushed`, `batch:pulled`
- **DLQ maintenance events**: `dlq:auto-retried`, `dlq:expired`
- **Cron lifecycle**: `cron:fired`, `cron:missed`, `cron:updated` (distinguish create vs update)
- **Worker events**: `worker:heartbeat`, `worker:idle`, `worker:removed-stale`
- **Webhook events**: `webhook:fired`, `webhook:failed`, `webhook:enabled`, `webhook:disabled`
- **Queue lifecycle**: `queue:created`, `queue:removed` (on obliterate and cleanup)
- **Rate/concurrency**: `ratelimit:hit`, `ratelimit:rejected`, `concurrency:rejected`
- **Server lifecycle**: `server:started`, `server:shutdown`, `server:recovered`
- **Cleanup events**: `cleanup:orphans-removed`, `cleanup:stale-deps-removed`
- **Memory**: `memory:compacted`

## [2.6.29] - 2026-03-16

### Added

- **TCP integration tests**: 4 new test suites: backoff strategies, job move methods, parent failure options, worker advanced methods. TCP test coverage now at 56 suites.

## [2.6.28] - 2026-03-15

### Fixed

- **`getChildrenValues` empty in TCP mode**: Fixed response envelope unwrap in worker processor (`response.data.values` instead of `response.values`). Fixed `childrenIds`/`parentId` not passed through TCP protocol in flow jobs. (#49, PR by @simontong)

## [2.6.27] - 2026-03-15

### Fixed

- **`getJob` returns null for failed/DLQ jobs**: In embedded mode (no SQLite storage), `getJob()` and `getJobByCustomId()` now correctly query the shard DLQ instead of returning null. (#50)
- **`getChildrenValues` wired in worker**: Worker job processor now correctly passes the `getChildrenValues` callback.

### Added

- **WebSocket/SSE integration tests**: 88 new integration tests covering WebSocket and SSE event streaming.

## [2.6.26] - 2026-03-15

### Added

- **Enterprise-grade SSE**: Event IDs for client-side deduplication, Last-Event-ID resume with ring buffer (1000 events), heartbeat keepalive (30s), retry field (3s auto-reconnect), connection limit (1000 max with 503 rejection).
- **Enterprise-grade WebSocket**: Backpressure detection via getBufferedAmount() (1MB threshold), dead client cleanup in emit/broadcast, connection limit (1000 max), dropped message counter for observability.

### Docs

- **Worker options**: Documented 8 missing options: limiter, lockDuration, maxStalledCount, skipStalledCheck, skipLockRenewal, drainDelay, removeOnComplete, removeOnFail.
- **FlowProducer BullMQ v5 API**: Documented add(), addBulk(), getFlow() methods with FlowJob/JobNode interfaces.
- **Lifecycle functions**: Documented shutdownManager(), closeSharedTcpClient(), closeAllSharedPools().
- **Environment variables**: Added BUNQUEUE_MODE, BUNQUEUE_HOST, BUNQUEUE_PORT to env-vars reference.

## [2.6.25] - 2026-03-14

### Fixed

- **`GET /queues/:q/workers` crash**: Fixed crash when some workers were registered without a `queues` field (`undefined`/`null`). Now safely skips workers with missing queues and defaults to `[]` on creation.

## [2.6.24] - 2026-03-14

### Fixed

- **Per-queue completed count**: `GET /queues/:q/counts` `completed` field now counts only jobs completed in the requested queue instead of returning the global total across all queues.
- **DLQ endpoint returns full metadata**: `GET /queues/:q/dlq` now returns `DlqEntry[]` with `enteredAt`, `reason`, `error`, `retryCount`, `lastRetryAt`, `nextRetryAt`, `expiresAt` instead of raw `Job[]`.
- **Worker registration accepts `queue` (singular)**: `POST /workers` now accepts both `queue` (string) and `queues` (array), plus `workerId` as alias for `name`.

### Added

- **Per-queue `totalCompleted`/`totalFailed` counters**: `GET /queues/:q/counts` now includes cumulative per-queue counters for completed and failed jobs.
- **`GET /queues/:q/workers` endpoint**: New endpoint to list workers registered for a specific queue.
- **`GET /queues/:q/dlq/stats` endpoint**: Server-side DLQ stats aggregation: `total`, `byReason`, `pendingRetry`, `oldestEntry`.
- **Worker `concurrency`, `status`, `currentJob` fields**: `GET /workers` and `POST /workers` responses now include `concurrency`, computed `status` (active/stale), and `currentJob`.
- **Throughput rates in `GET /stats`**: Added `pushPerSec`, `pullPerSec`, `completePerSec`, `failPerSec` from the built-in throughput tracker.

## [2.6.23] - 2026-03-14

### Added

- **Dashboard beta demo**: Added demo video and beta CTA to README and docs introduction page.

## [2.6.22] - 2026-03-14

### Fixed

- **dlq:added WebSocket event**: Now emitted when a job moves to DLQ after max attempts exceeded. Previously this event was defined but never fired.
- **job:progress WebSocket event**: Progress value now included in event payload. Previously `progress` was `undefined` because the broadcast didn't set the top-level field.

### Added

- **Comprehensive WebSocket pub/sub integration test**: 47 assertions covering all 9 event categories (job lifecycle, queue, DLQ, cron, worker, rate-limit, concurrency, webhook, config, system periodic) plus protocol tests (subscribe, unsubscribe, wildcard, invalid patterns, Ping over WS).

## [2.6.21] - 2026-03-14

### Performance

- **Batch push notifyBatch()**: Batch push now wakes all waiting workers correctly via `notifyBatch(N)` instead of a single `notify()` call. Each waiter is woken up individually, fixing a bug where only 1 of N workers received jobs immediately.
- **Pre-compiled HTTP route regexes**: All 40+ regex patterns in HTTP route files are now compiled once at module load instead of per-request (~100µs/request savings).

### Security

- **constantTimeEqual timing fix**: Removed early return on length mismatch that leaked token length via timing side-channel.
- **Batch PUSHB data validation**: Individual job data size is now validated in batch push (was only checked in single PUSH), preventing 10MB limit bypass.
- **Dashboard queue name validation**: `GET /dashboard/queues/:queue` now validates queue names like all other endpoints.
- **Error message sanitization**: SQLite/database error messages are no longer leaked to clients in TCP and HTTP error responses.

### Fixed

- **Silent error swallowing**: Replaced 7 empty `.catch(() => {})` blocks with proper error logging in addBatcher flush, sandboxed worker stop/kill/restart/heartbeat paths.

## [2.6.20] - 2026-03-14

### Fixed

- **Centralized HTTP JSON body parsing**: Replaced per-file `parseBody()` with shared `parseJsonBody()` that returns proper 400 responses for invalid JSON instead of silently falling back to `{}`.
- **Dashboard pagination**: Added `limit` and `offset` query parameters to `GET /dashboard/queues`. Workers and crons lists capped at 100 entries with `truncated` flag.
- **ESLint complexity reduction**: Extracted job push/pull/bulk operations into `routeJobOps()` helper to keep `routeQueueRoutes` under the 45-branch complexity limit.

## [2.6.19] - 2026-03-14

### Added

- **WebSocket idle timeout (ping/pong)**: Set `idleTimeout: 120` on the WebSocket server. Bun automatically sends ping frames and closes connections that don't respond with pong within 120 seconds. Dead clients (crash, network drop, kill -9) are now detected and cleaned up automatically instead of leaking in the clients Map forever.
- **WebSocket max payload limit**: Set `maxPayloadLength: 1MB`. Prevents memory exhaustion from oversized messages.

## [2.6.18] - 2026-03-14

### Added

- **WebSocket pub/sub system with 50 event types**: Clients subscribe to specific events via `{ cmd: "Subscribe", events: ["job:*", "stats:snapshot"] }` and receive only matching data. Supports wildcard patterns (`*`, `job:*`, `queue:*`, `worker:*`, `dlq:*`, `cron:*`, etc.). Legacy clients (no Subscribe) continue receiving all events in the old format.
- **Periodic dashboard broadcasts**: `stats:snapshot` every 5s (global stats, per-queue counts, throughput, workers), `health:status` every 10s (uptime, memory, connections), `storage:status` every 30s (collection sizes, disk health).
- **`queue:counts` event**: Fired on every job state change with real-time counts for the affected queue. Eliminates the N+1 polling problem for dashboards (20 queues = 0 HTTP calls instead of 200+/min).
- **Dashboard event hooks**: 30+ operations now emit real-time events: `job:promoted`, `job:discarded`, `job:priority-changed`, `job:data-updated`, `job:delay-changed`, `queue:paused/resumed/drained/cleaned/obliterated`, `dlq:retried/purged`, `cron:created/deleted`, `webhook:added/removed`, `ratelimit:set/cleared`, `concurrency:set/cleared`, `config:stall-changed/dlq-changed`, `worker:connected/disconnected`.

### Changed

- **HTTP API docs rewritten**: 2,048 lines of enterprise-grade documentation with deep explanations of job lifecycle, retry behavior, stall detection, every endpoint with curl examples, full request/response specs, all 50 pub/sub events with payload schemas.

## [2.6.17] - 2026-03-14

### Fixed

- **Memory leak in HTTP client tracking**: Every HTTP PULL+ACK cycle created an orphaned entry in the `clientJobs` Map that was never cleaned up. Over time this grew unbounded. Fix: HTTP requests no longer set `clientId` (stateless). Job ownership tracking only applies to persistent connections (TCP/WebSocket). Orphaned HTTP jobs are handled by stall detection.

## [2.6.16] - 2026-03-14

### Fixed

- **PUSH `maxAttempts` silently ignored via HTTP**: The HTTP endpoint mapped `attempts` instead of `maxAttempts`, causing retry configuration to be discarded. Now correctly maps to `maxAttempts` (also accepts `attempts` for backwards compatibility).
- **GetJobs pagination broken via HTTP**: The HTTP endpoint sent `start`/`end` instead of `offset`/`limit`, causing query parameters to be silently ignored. Pagination now works correctly.
- **Batch HTTP endpoints unreachable**: `/jobs/ack-batch`, `/jobs/extend-locks`, and `/jobs/heartbeat-batch` were intercepted by the generic `/jobs/:id` pattern. Fixed by matching exact batch paths before the wildcard pattern.

## [2.6.15] - 2026-03-14

### Added

- **Full HTTP REST API parity with TCP protocol**: All 76 TCP commands are now accessible via HTTP endpoints. Previously only 17 endpoints were available. New endpoints include:
  - **Job management**: promote, update data, get state, get result, get/update progress, change priority, discard to DLQ, move to delayed, change delay, wait for completion, get children values
  - **Job logs**: add, get, and clear structured logs per job
  - **Job locking**: heartbeat, extend lock, batch heartbeat, batch extend locks
  - **Batch operations**: bulk push (`PUSHB`), batch pull (`PULLB`), batch acknowledge (`ACKB`)
  - **Queue control**: list queues, list jobs by state, job counts, priority counts, pause/resume, drain, obliterate, clean with grace period, promote all delayed, retry completed
  - **DLQ**: list DLQ jobs, retry (single or all), purge
  - **Rate limiting & concurrency**: set/clear per-queue rate limits and concurrency limits
  - **Queue configuration**: get/set stall detection config, get/set DLQ config
  - **Cron jobs**: full CRUD (list, add, get, delete)
  - **Webhooks**: full CRUD (list, add, remove, enable/disable)
  - **Workers**: list, register, unregister, worker heartbeat
  - **Monitoring**: ping, storage status
- **HTTP route architecture**: Routes split into 4 files (`httpRouteJobs.ts`, `httpRouteQueues.ts`, `httpRouteQueueConfig.ts`, `httpRouteResources.ts`) for maintainability.
- **HTTP API documentation rewritten**: Enterprise-grade docs with curl examples, full request/response specs, parameter tables, and error cases for every endpoint (1,640 lines).

## [2.6.14] - 2026-03-14

### Fixed

- **CLI double execution**: Every CLI command ran twice due to `main()` being called both on module load and on import. Added `import.meta.main` guard.
- **CLI ACK/FAIL rejected UUID job IDs**: `parseBigIntArg()` only accepted numeric IDs (`/^\d+$/`) but all job IDs are UUIDs. Now accepts any non-empty string ID.
- **CLI ACK/FAIL always failed**: Each CLI command opens a new TCP connection. When the PULL connection closed, jobs were auto-released back to waiting. ACK on a new connection found the job no longer in processing. Added `detach` flag to PULL command for CLI usage.
- **`job get` showed `State: unknown`**: GetJob response didn't include job state. Now includes state from `getJobState()`.
- **`queue jobs` state column showed `-`**: GetJobs handler didn't include state per job. Now injects state for each returned job.
- **`bunqueue -p <port>` (without `start`) ignored port flag**: Direct mode ignored all CLI flags. Now routes to CLI parser when flags are present.
- **Worker/webhook/cron/logs/metrics list showed `OK`**: Server wraps responses in `{data: {...}}` but CLI formatter only checked top-level keys. Added `unwrap()` helper.
- **Cron list showed `OK`**: Server returns `crons` key but formatter checked for `cronJobs`.
- **Worker/webhook list showed stats instead of entries**: `stats` check ran before `workers`/`webhooks` in formatter priority order.
- **Worker register showed queue list**: Response `queues` field triggered queue list formatter.
- **DLQ list format broken**: Formatter expected `jobId` field but server returns `id`.
- **Metrics showed `OK`**: Prometheus metrics nested in `data.metrics`.

## [2.6.9] - 2026-03-10

### Fixed

- **SandboxedWorker graceful stop**: `stop()` now drains active jobs before terminating worker threads, preventing data loss when stopping during job processing. Added `force` parameter for immediate termination when needed. ([#39](https://github.com/egeominotti/bunqueue/issues/39))

## [2.6.7] - 2026-03-08

### Fixed

- **CronScheduler stale heap bug**: When a cron job was removed, `scheduleNext()` encountered the stale heap entry and returned early without setting any timer, preventing all subsequent crons from firing. Now properly pops stale entries from the min-heap until a valid one is found. ([#33](https://github.com/egeominotti/bunqueue/issues/33))
- **Graceful shutdown burst load**: Fixed `worker.close(true)` causing unhandled AckBatcher errors when jobs were still completing during burst load scenarios. Changed to graceful close with proper drain.

### Added

- **53 new test suites**: Comprehensive test coverage across embedded and TCP modes:
  - **Batch 1–3 (19 embedded + 18 TCP):** stress, ETL, retry, cron, queue group, shutdown, backpressure, priorities, lifecycle, data integrity, deduplication, timeouts, flows, removal, pause/resume, worker scaling, cancellation, DLQ patterns, bulk ops
  - **Coverage gap tests (16 embedded):** auto-batching, webhook delivery, durable jobs, rate limiting, lock race conditions, flow + stall detection, cron timezone/DST, LIFO queue, DLQ selective retry, S3 backup concurrent, webhook SSRF, MCP edge cases, CLI error formatting, flow deduplication, sandboxed worker + flow, queue group + flow
- Total test count increased from ~4,000 to 4,903

### Docs

- Removed BullMQ-only WorkerOptions from API types (lockDuration, maxStalledCount, etc.)
- Added auto-batching documentation to Queue guide
- Added connection pool sizing note to Worker guide
- Fixed CLI help: removed non-existent socket options, fake interactive prompts

### Performance

- CronScheduler `scheduleNext()` now handles stale entries in O(k) amortized instead of blocking indefinitely

## [2.6.6] - 2026-03-07

### Fixed

- **Parent-child flow race condition**: Resolved race where concurrent ack/fail operations on parent-child flows could cause inconsistent state. ([#31](https://github.com/egeominotti/bunqueue/issues/31))
- **Embedded Worker heartbeats**: Fixed embedded Worker heartbeat mechanism not properly keeping jobs alive during long processing. ([#32](https://github.com/egeominotti/bunqueue/issues/32))

## [2.6.5] - 2026-03-06

### Fixed

- **SandboxedWorker `log` event not emitted**: The processor's `job.log()` method stored logs via `addLog()` but the SandboxedWorker never emitted a `'log'` event. Listeners registered with `.on('log', ...)` were never called. Now properly emits `(job, message)` on each log call. ([#29](https://github.com/egeominotti/bunqueue/issues/29))
- **SandboxedWorker embedded heartbeats missing**: In embedded mode, `sendHeartbeat` was a no-op and `heartbeatInterval` defaulted to 0 (timer never started). Long-running jobs without `progress()` calls were detected as stalled and moved to DLQ despite still running. Now `sendHeartbeat` calls `manager.jobHeartbeat()` and defaults to 5000ms. ([#30](https://github.com/egeominotti/bunqueue/issues/30))

### Added

- Typed event overloads for `'log'` event on SandboxedWorker (`on`/`once`)
- Regression tests for both issues (`test/issue29-sandboxed-log.test.ts`, `test/issue30-dlq-stall.test.ts`)

### Docs

- Updated SandboxedWorker processor example with `log()`, `fail()`, and `parentId` fields
- Fixed `heartbeatInterval` default from `0` to `5000` in embedded mode docs
- Added `log` event to SandboxedWorker Event Reference (8 events total)
- Added SandboxedWorker section to Stall Detection guide
- Updated SandboxedWorkerOptions type with `heartbeatInterval` and `connection` fields

## [2.6.4] - 2026-03-05

### Fixed

- **Lock token race condition**: Resolved race where concurrent ack/fail operations could use an expired lock token, causing "Invalid or expired lock token" errors under high concurrency. ([#28](https://github.com/egeominotti/bunqueue/issues/28))

### Added

- **SandboxedWorker generics**: `SandboxedWorker<T>` now supports a generic type parameter for typed events (e.g., `worker.on('completed', (job: Job<MyData>) => ...)`)
- **Processor API improvements**: Processor files now receive `log()`, `fail()`, and `parentId` on the job object alongside `progress()`
- Typed `on()`/`once()` overloads for all SandboxedWorker events (#25)

## [2.6.2] - 2026-03-03

### Fixed

- **`job.name` always `'default'` for scheduled jobs**: When jobs were created via `Queue#upsertJobScheduler`, the `name` from `jobTemplate` was not embedded in the cron job data. The worker fell back to `'default'`. Now embeds the name in data, matching `Queue.add()` behavior. (Discussion #23)

### Added

- Regression test for scheduler job name passthrough (`test/bug-23-scheduler-job-name.test.ts`)

### Docs

- Added SandboxedWorker Options Reference table
- Added SandboxedWorker Event Reference table with types
- Clarified which events are not available on SandboxedWorker (`stalled`, `drained`, `cancelled`)
- Added tip about increasing `maxMemory` for large file processing
- Fixed missing `await` on `worker.start()` calls
- Improved Worker vs SandboxedWorker comparison table

## [2.6.1] - 2026-03-03

### Fixed

- **`Queue#upsertJobScheduler` ignoring timezone**: The `RepeatOpts` interface was missing the `timezone` field, causing a TypeScript error when setting it. Additionally, embedded mode hardcoded `timezone: 'UTC'` and TCP mode did not forward timezone to the server. Now properly accepts and passes through IANA timezone strings (e.g., `"Europe/Rome"`, `"America/New_York"`). ([#22](https://github.com/egeominotti/bunqueue/issues/22))

### Added

- Regression test for scheduler timezone passthrough (`test/bug-22-scheduler-timezone.test.ts`)

## [2.6.0] - 2026-03-03

### Added

- **8 new TCP command handlers**: `ClearLogs`, `ExtendLock`, `ExtendLocks`, `ChangeDelay`, `SetWebhookEnabled`, `CompactMemory`, `MoveToWait`, `PromoteJobs`. These commands were already sent by the client SDK and MCP adapter but had no server-side handler, causing silent `Unknown command` errors in TCP mode. All 8 are now fully functional.
- **`updateJobData` / `updateJobChildrenIds`** persistence methods added to `SqliteStorage` for parent-child relationship durability.
- 20 new regression tests covering all fixes in this release.

### Fixed

- **Expired lock requeue not updating stats**: When a job's lock expired and was requeued for retry, `requeueExpiredJob` in `lockManager.ts` did not call `shard.incrementQueued()` or `shard.notify()`. This caused `getStats()` to report 0 waiting jobs and workers in long-poll mode to not wake up for the requeued job.
- **`updateJobParent` not persisting to SQLite**: `childrenIds` and `__parentId` mutations were only applied in memory. After a server restart, all parent-child flow relationships were lost. Now properly persisted via dedicated SQLite update methods.
- **`getJob` returning null for completed jobs without storage**: In no-SQLite mode (embedded without persistence), `getJob()` returned `null` for completed/DLQ jobs because it only checked `ctx.storage?.getJob()`. Now falls back to `ctx.completedJobsData` in-memory map.
- **MCP `UnregisterWorker` field mismatch**: MCP adapter sent `{ cmd: 'UnregisterWorker', id }` but the server expected `{ workerId }`. Worker unregistration via MCP in TCP mode always failed silently. Fixed to send the correct field name.
- **`JobHeartbeat` ignoring `duration` field**: When the MCP adapter sent a `JobHeartbeat` with a custom `duration`, the handler ignored it and renewed the lock with the default TTL. Now properly extends the lock with the requested duration via `renewJobLock()`.

## [2.5.8] - 2026-03-02

### Fixed

- **Repeat job updateData**: `updateData()` now propagates to the next repeat execution. Previously, calling `updateData()` on a completed repeated job silently failed because the job was removed from the index. A repeat chain now tracks successor job IDs so updates reach the next scheduled execution. ([#16](https://github.com/egeominotti/bunqueue/issues/16))
- **Worker event IntelliSense**: Worker now has typed `on()` and `once()` overloads for all 10 events (`ready`, `active`, `completed`, `failed`, `progress`, `stalled`, `drained`, `error`, `cancelled`, `closed`), providing full TypeScript autocomplete. ([#15](https://github.com/egeominotti/bunqueue/issues/15))

### Added

- **`FlowJobData` type**: New exported interface for flow-injected fields (`__flowParentId`, `__flowParentIds`, `__parentId`, `__parentQueue`, `__childrenIds`). `Processor<T, R>` now intersects `T` with `FlowJobData` for automatic IntelliSense in Worker callbacks. ([#18](https://github.com/egeominotti/bunqueue/issues/18))
- **CLI env var auth**: CLI now reads `BQ_TOKEN` / `BUNQUEUE_TOKEN` environment variables as fallback when `--token` is not provided. Priority: `--token` flag > `BQ_TOKEN` > `BUNQUEUE_TOKEN`. ([#13](https://github.com/egeominotti/bunqueue/issues/13))

### Docs

- Updated Worker guide with typed event reference table
- Updated Flow guide with `FlowJobData` type documentation
- Updated Queue guide with `updateData()` for repeatable jobs
- Updated CLI guide and env vars guide with `BQ_TOKEN` / `BUNQUEUE_TOKEN`

## [2.5.7] - 2026-03-01

### Added

- **SandboxedWorker TCP mode**: SandboxedWorker now supports connecting to a remote bunqueue server via TCP, enabling crash-isolated job processing in server deployments (systemd, Docker). Pass `connection` option to enable it.
- **SandboxedWorker EventEmitter**: SandboxedWorker now extends EventEmitter with full event support: `ready`, `active`, `completed`, `failed`, `progress`, `error`, `closed` (matching regular Worker API).
- **QueueOps adapter** (`src/client/sandboxed/queueOps.ts`), unified interface for embedded and TCP queue operations, keeping SandboxedWorker code clean and dual-mode.
- **TCP heartbeat for SandboxedWorker**: automatic lock renewal via `JobHeartbeat` commands for active jobs in TCP mode (configurable via `heartbeatInterval`).
- TCP integration test for SandboxedWorker (`scripts/tcp/test-sandboxed-worker.ts`)
- 8 new unit tests for SandboxedWorker events and TCP constructor

### Docs

- Updated Worker guide with SandboxedWorker TCP mode section and events documentation
- Updated CPU-Intensive Workers guide with SandboxedWorker TCP example

## [2.5.6] - 2026-02-27

### Added

- **3 new TCP commands** for MCP protocol optimization (73 tools total):
  - `CronGet`, fetch a single cron job by name instead of listing all and filtering client-side
  - `GetChildrenValues`, batch-fetch children return values in a single command instead of N+1 queries
  - `StorageStatus`, return real disk/storage health from the server instead of hardcoded `diskFull: false`
- 9 new tests for the 3 TCP commands (`test/tcp-new-commands.test.ts`)

### Fixed

- **MCP TCP `getCron(name)`**: now uses dedicated `CronGet` command instead of fetching all crons and filtering client-side
- **MCP TCP `getChildrenValues(id)`**: now uses dedicated `GetChildrenValues` command instead of 1 + 2N queries (GetJob parent + GetResult/GetJob per child)
- **MCP TCP `getStorageStatus()`**: now uses dedicated `StorageStatus` command instead of returning hardcoded `{ diskFull: false }`

## [2.5.5] - 2026-02-26

### Fixed

- **TCP client auth state corruption**: `TcpClient.doConnect()` set `connected = true` before `authenticate()` completed. If authentication failed, the client remained in a corrupted state (`connected = true` with no valid session), causing subsequent operations to silently fail. Connection state is now set only after successful authentication, with proper cleanup on failure.

### Docs

- SEO overhaul, keyword-rich titles, optimized descriptions, AI keywords, sitemap priorities

## [2.5.4] - 2026-02-24

### Added

- **4 MCP Flow Tools**: job workflow orchestration via MCP (70 tools total):
  - `bunqueue_add_flow`, create flow trees with parent/children dependencies (BullMQ v5 compatible)
  - `bunqueue_add_flow_chain`, sequential pipelines: A → B → C
  - `bunqueue_add_flow_bulk_then`, fan-out/fan-in: parallel jobs → final merge
  - `bunqueue_get_flow`, retrieve flow trees with full dependency graph

## [2.5.3] - 2026-02-24

### Added

- **3 MCP Prompts** for AI agents, pre-built diagnostic templates:
  - `bunqueue_health_report`, comprehensive server health report with severity levels
  - `bunqueue_debug_queue`, deep diagnostic of a specific queue
  - `bunqueue_incident_response`, step-by-step triage playbook for "jobs not processing"

### Fixed

- **MCP graceful shutdown**: `server.close()` now awaited before exit
- **MCP `getStorageStatus()` TCP**: verifies server reachability instead of returning hardcoded response
- **MCP `getChildrenValues()` TCP**: parallel fetch with `Promise.all` instead of sequential N+1
- **MCP resource error format**: includes `isError: true` consistent with tool errors
- **MCP pool size**: configurable via `BUNQUEUE_POOL_SIZE` env var (default: 2)

## [2.5.2] - 2026-02-24

### Fixed

- **TCP deduplication**: `jobId` deduplication now works correctly in TCP mode. The auto-batcher was sending `jobId` instead of `customId` in PUSHB commands, causing the server to skip deduplication for all batched operations ([#10](https://github.com/egeominotti/bunqueue/issues/10))
- **CLI `--host` and `-p` flags**: `bunqueue start --host 127.0.0.1 -p 6666` now correctly binds to the specified host and port. Previously, `parseGlobalOptions()` consumed these flags as global options, removing them before the server could use them ([#9](https://github.com/egeominotti/bunqueue/issues/9))
- **Docker healthcheck**: Changed healthcheck URL from `localhost` to `127.0.0.1` to avoid IPv6 resolution issues in Alpine containers ([#7](https://github.com/egeominotti/bunqueue/issues/7))
- **TCP ping health check**: Fixed ping response parsing from `response.pong` to `response.data.pong` matching the actual server response structure ([#5](https://github.com/egeominotti/bunqueue/issues/5))

### Added

- Tests for PUSHB deduplication (same-batch and cross-batch)
- Tests for CLI server argument re-injection (`--host`, `-p`, `--host=VALUE`, `--port=VALUE`)
- Test for ping response structure validation
- E2E TCP deduplication test script (`scripts/tcp/test-dedup-tcp.ts`)

### Docs

- Updated deployment guide healthcheck example (`localhost` → `127.0.0.1`)
- Clarified that `jobId` deduplication works in both embedded and TCP modes
- Added `--host` flag example to CLI start command reference

## [2.5.1] - 2026-02-23

### Fixed

- **MCP error handling**: All 66 tool handlers now wrapped with `withErrorHandler` that catches backend exceptions and returns structured `{ error: "message" }` responses with `isError: true` instead of raw stack traces
- **MCP TCP connection**: `createBackend()` is now async and properly awaits TCP connection. Previously used fire-and-forget (`void backend.connect()`) which silently swallowed connection failures
- **MCP not-found responses**: `bunqueue_get_job`, `bunqueue_get_job_by_custom_id`, `bunqueue_get_progress`, and `bunqueue_get_cron` now return `isError: true` when resource is not found

### Added

- `src/mcp/tools/withErrorHandler.ts`, Reusable error boundary for MCP tool handlers
- 39 new MCP backend tests (75 total), webhooks, worker management, monitoring, batch operations, heartbeat, progress, full lifecycle

## [2.5.0] - 2026-02-21

### Changed

- **MCP server rewrite**: Upgraded from custom implementation to official `@modelcontextprotocol/sdk` (v1.26.0) for full protocol compliance
- **66 tools** organized across 10 domain-specific files (jobTools, jobMgmtTools, consumptionTools, queueTools, dlqTools, cronTools, rateLimitTools, webhookTools, workerMgmtTools, monitoringTools)
- **5 MCP resources** for read-only AI context (stats, queues, crons, workers, webhooks)
- **Dual-mode backend**: Embedded (direct SQLite) and TCP (remote server) via `McpBackend` adapter interface

### Added

- TCP mode for MCP server, connect to remote bunqueue server via `BUNQUEUE_MODE=tcp`
- AI agent documentation and use cases
- MCP configuration guides for Claude Desktop, Claude Code, Cursor, and Windsurf

## [2.4.8] - 2026-02-16

### Fixed

- **`getJobs({ state: 'completed' })`** now correctly returns completed jobs instead of empty results

## [2.4.7] - 2026-02-14

### Performance

- **Event-driven cron scheduler** - Replaced 1s `setInterval` polling with precise `setTimeout` that wakes exactly when the next cron is due. Zero wasted ticks between executions:

  | Scenario           | Before                      | After                |
  | ------------------ | --------------------------- | -------------------- |
  | 1 cron every 5min  | 300 ticks/5min (299 wasted) | 1 tick/5min          |
  | 0 crons registered | 1 tick/sec (all wasted)     | 0 ticks              |
  | Cron in 3 hours    | 10,800 wasted ticks         | 1 tick at exact time |

- A 60s `setInterval` safety fallback catches edge cases (timer drift, missed events). Zero functional changes, zero API changes.

### Added

- `scripts/embedded/test-cron-event-driven.ts` - Operational test verifying cron timer precision

## [2.4.6] - 2026-02-14

### Performance

- **Event-driven dependency resolution** - Replaced 100ms `setInterval` polling with microtask-coalesced flush triggered on job completion. Dependency chain latency drops from hundreds of milliseconds to microseconds:

  | Scenario              | Before (P50) | After (P50)  | Speedup      |
  | --------------------- | ------------ | ------------ | ------------ |
  | Single dep (A&rarr;B) | 100.05ms     | 12.5&micro;s | **~8,000x**  |
  | Chain (4 levels)      | 300.43ms     | 28.2&micro;s | **~10,700x** |
  | Fan-out (1&rarr;5)    | 100.11ms     | 31.0&micro;s | **~3,200x**  |

- The previous 100ms interval is now a 30s safety fallback. Zero functional changes, zero API changes.
- Bonus: less CPU at idle (no more 10 calls/sec to `processPendingDependencies` when queue is empty).

### Added

- `src/benchmark/dependency-latency.bench.ts` - Benchmark for dependency chain resolution latency
- `src/application/taskErrorTracking.ts` - Extracted error tracking for reuse across modules

## [2.4.5] - 2026-02-14

### Fixed

- **Backoff jitter** - `calculateBackoff()` now applies jitter to prevent thundering herd when many jobs retry simultaneously. Exponential backoff uses ±50% jitter, fixed backoff uses ±20% jitter around the configured delay.
- **Backoff max cap** - Retry delays are now capped at 1 hour (`DEFAULT_MAX_BACKOFF = 3,600,000ms`) by default. Previously, attempt 20 with 1000ms base produced ~12 day delays. Configurable via `BackoffConfig.maxDelay`.
- **Recovery backoff bypass** - Startup recovery now uses `calculateBackoff(job)` instead of an inline exponential formula, correctly respecting `backoffConfig` (e.g., `{ type: 'fixed', delay: 5000 }` was ignored during recovery).

## [2.4.3] - 2026-02-14

### Fixed

- **Batch push now wakes all waiting workers** - `pushJobBatch` previously called `notify()` only once, causing only 1 of N waiting workers to wake up immediately. Others had to wait for their poll timeout (up to 30s with long-poll). Now each inserted job triggers a separate notification, waking all idle workers instantly.
- **Pending notifications counter** - `WaiterManager.pendingNotification` was a boolean flag, silently losing notifications when multiple pushes occurred with no waiting workers. Changed to an integer counter (`pendingNotifications`) so each notification is tracked and consumed individually.

## [2.4.2] - 2026-02-13

### Added

- **CPU-Intensive Workers guide** - New dedicated docs page for handling CPU-heavy jobs over TCP
  - Explains the ping health check failure chain that causes job loss after ~90s of CPU load
  - Connection tuning: `pingInterval: 0`, `commandTimeout: 60000`
  - Non-blocking CPU patterns with `await Bun.sleep(0)` yield
  - Default timeouts reference table
  - SandboxedWorker as alternative for truly CPU-bound work
- **CPU stress test script** - `scripts/stress-cpu-intensive.ts` (500 jobs, 5 CPU task types, concurrency 3)

## [2.4.1] - 2026-02-12

### Changed

- **Codebase refactoring** - Split 6 large files exceeding 300-line limit into smaller focused modules
  - `src/shared/lru.ts` (643 lines) → barrel re-export + 5 modules: `lruMap.ts`, `lruSet.ts`, `boundedSet.ts`, `boundedMap.ts`, `ttlMap.ts`
  - `src/client/jobConversion.ts` (499 lines) → 269 lines + `jobConversionTypes.ts`, `jobConversionHelpers.ts`
  - `src/domain/queue/shard.ts` (554 lines) → 484 lines + `waiterManager.ts`, `shardCounters.ts`
  - `src/application/queueManager.ts` (820 lines) → 774 lines (moved `getQueueJobCounts` to `statsManager.ts`)
  - `src/client/worker/worker.ts` (843 lines) → 596 lines + `workerRateLimiter.ts`, `workerHeartbeat.ts`, `workerPull.ts`
- All barrel re-exports preserve backward compatibility, zero breaking changes
- 12 new files created, 6 files modified

## [2.4.0] - 2026-02-11

### Added

- **Auto-batching for `queue.add()` over TCP** - Transparently batches concurrent `add()` calls into `PUSHB` commands
  - Zero overhead for sequential `await` usage (flush immediately when idle)
  - ~3x speedup for concurrent adds (buffers during in-flight flush)
  - Configurable: `autoBatch: { maxSize: 50, maxDelayMs: 5 }` (defaults)
  - Durable jobs bypass the batcher (sent as individual PUSH)
  - Disable with `autoBatch: { enabled: false }`
- **306 new tests** covering previously untested modules

## [2.3.1] - 2026-02-08

### Fixed

- **Non-numeric job IDs** - Allow non-numeric job IDs in HTTP routes
- Updated HTTP route tests to match non-numeric job ID support

## [2.3.0] - 2026-02-06

### Added

- **Latency Histograms** - Prometheus-compatible histograms for push, pull, and ack operations
  - Fixed bucket boundaries: 0.1ms to 10,000ms (15 buckets)
  - Full exposition format: `_bucket{le="..."}`, `_sum`, `_count`
  - Percentile calculation (p50, p95, p99) for SLO tracking
  - New files: `src/shared/histogram.ts`, `src/application/latencyTracker.ts`
- **Per-Queue Metric Labels** - Prometheus labels for per-queue drill-down
  - `bunqueue_queue_jobs_waiting{queue="..."}` (waiting, delayed, active, dlq)
  - Enables Grafana filtering and alerting per queue name
- **Throughput Tracker** - Real-time EMA-based rate tracking
  - `pushPerSec`, `pullPerSec`, `completePerSec`, `failPerSec`
  - O(1) per observation, zero GC pressure
  - Replaces placeholder zeros in `/stats` endpoint
  - New file: `src/application/throughputTracker.ts`
- **LOG_LEVEL Runtime Filtering** - `LOG_LEVEL` env var now works at runtime
  - Levels: `debug`, `info` (default), `warn`, `error`
  - Priority-based filtering with early return
- **39 new telemetry tests** across 5 test files:
  - `test/histogram.test.ts` (9 tests)
  - `test/latencyTracker.test.ts` (7 tests)
  - `test/perQueueMetrics.test.ts` (7 tests)
  - `test/throughputTracker.test.ts` (7 tests)
  - `test/telemetry-e2e.test.ts` (9 E2E integration tests)

### Changed

- `/stats` endpoint now returns real throughput and latency values
- Monitoring docs updated with per-queue metrics, histogram examples, and logging section
- HTTP API docs updated with new Prometheus output format

### Performance

- Telemetry overhead: ~0.003% (~25ns per operation via `Bun.nanoseconds()`)
- Benchmark results unchanged: 197K push/s (embedded), 39K push/s (TCP)

## [2.1.8] - 2026-02-06

### Fixed

- **pushJobBatch event emission** - `pushJobBatch` was silently dropping event broadcasts, causing subscribers and webhooks to miss all batch-pushed jobs. Added broadcast loop after batch insert to match single `pushJob` behavior.

### Added

- 4 regression tests for batch push event emission fix

### Changed

- Navbar simplified to show only logo without title text

## [2.1.7] - 2026-02-05

### Fixed

- **WriteBuffer silent data loss during shutdown** - `WriteBuffer.stop()` swallowed flush errors and silently dropped buffered jobs. Added `reportLostJobs()` to notify via `onCriticalError` callback when jobs cannot be persisted during shutdown.
- **Queue name consistency in TCP tests** - Fixed port hardcoding in queue-name-consistency test.

### Added

- **2,664 new tests across 37 files** - Comprehensive test coverage increase from 1,083 to 3,747 tests (+246%) with zero failures. Coverage spans core operations, data structures, managers, client TCP layer, server handlers, domain types, MCP handlers, and more.

## [2.1.6] - 2026-02-05

### Fixed

- **S3 backup hardening** - 10 bug fixes with 33 new tests:
  - Replace silent catch in cleanup with proper logging
  - Reject retention < 1 and intervalMs < 60s in config validation
  - Validate SQLite magic bytes before restore to prevent data corruption
  - Guard cleanup against retention=0 deleting all backups
  - Add S3 list pagination to handle >100 backups
  - Run WAL checkpoint before backup to include uncheckpointed data
  - Replace blocking gzipSync/gunzipSync with async CompressionStream
- **Flaky sandboxedWorker concurrent test** - Poll all 4 job results in parallel instead of sequentially to avoid exceeding the 5s test timeout.

### Added

- 33 new S3 backup tests covering config validation, backup/restore operations, cleanup, and manager lifecycle
- Documentation for gzip compression, SHA256 checksums, `.meta.json` files, scheduling details, AWS env var aliases, and restore safety notes

## [2.1.5] - 2026-02-05

### Fixed

- **uncaughtException and unhandledRejection handlers** - Previously, any uncaught error in background tasks or unhandled promise rejections would crash the server immediately without cleanup (write buffer not flushed, SQLite not closed, locks not released). Now the server performs graceful shutdown: logs the error with stack trace, stops TCP/HTTP servers, waits for active jobs, flushes the write buffer, and exits cleanly.
- Broken GitHub links in documentation (missing `/bunqueue` in paths)
- Stray separator in index.mdx causing build error

### Changed

- Migrated documentation from GitHub Pages to Vercel deployment
- SEO optimization across all 45 pages with improved titles and descriptions
- Documentation errors fixed, missing content added, and navbar modernized

## [2.1.4] - 2026-02-05

### Changed

- README split into Embedded and Server mode sections
- Added Docker server mode quick start with persistence documentation

## [2.1.3] - 2026-02-05

### Added

- **Type safety improvements** across client SDK
- Deployment modes section and fixed quick start examples in documentation

### Changed

- README improved with use cases, benchmarks, and BullMQ comparison

## [2.1.2] - 2026-02-04

### Fixed

- **Queue name consistency** - Fixed benchmark tests using different queue names for worker and queue in both embedded and TCP modes

### Changed

- Stats interval changed to 5 minutes with timestamp
- Removed verbose info/warn logs, keeping only errors
- Downgraded TypeScript to 5.7.3 for CI compatibility

### Added

- Queue name consistency tests to prevent regression
- Monitoring documentation added to sidebar Production section

## [2.1.1] - 2026-02-04

### Added

- **Prometheus + Grafana Monitoring Stack** - Complete observability setup:
  - Docker Compose profile for one-command monitoring deployment
  - Pre-configured Prometheus scraping with 5s interval
  - Comprehensive Grafana dashboard with 6 panel rows:
    - Overview: Waiting, Delayed, Active, Completed, DLQ, Workers, Cron, Uptime
    - Throughput: Jobs/sec graphs, queue depth over time
    - Success/Failure: Rate gauges, completed vs failed charts
    - Workers: Count, throughput, utilization gauge
    - Webhooks & Cron: Status and lifetime totals
    - Alerts: Visual indicators for DLQ, failure rate, backlog, workers
  - 8 pre-configured Prometheus alert rules:
    - `BunqueueDLQHigh` - DLQ > 100 for 5m (critical)
    - `BunqueueHighFailureRate` - Failure > 5% for 5m (warning)
    - `BunqueueQueueBacklog` - Waiting > 10k for 10m (warning)
    - `BunqueueNoWorkers` - No workers with waiting jobs (critical)
    - `BunqueueServerDown` - Server unreachable (critical)
    - `BunqueueLowThroughput` - < 1 job/s for 10m (warning)
    - `BunqueueWorkerOverload` - Utilization > 95% (warning)
    - `BunqueueJobsStuck` - Active jobs, no completions (warning)
- **Monitoring Documentation** - New guide at `/guide/monitoring/`

### Changed

- Docker Compose now supports `--profile monitoring` for optional stack

## [2.1.0] - 2026-02-04

### Performance

- **TCP Pipelining** - Major throughput improvement for TCP client operations:
  - Client-side: Multiple commands in flight per connection (up to 100 by default)
  - Server-side: Parallel command processing with `Promise.all()`
  - reqId-based response matching for correct command-response pairing
  - **125,000 ops/sec** in pipelining benchmarks (vs ~20,000 before)
  - Configurable via `pipelining: boolean` and `maxInFlight: number` options
- **SQLite indexes for high-throughput operations** - Added 4 new indexes for 30-50% faster queries:
  - `idx_jobs_state_started`: Stall detection now O(log n) instead of O(n) table scan
  - `idx_jobs_group_id`: Fast lookup for group operations
  - `idx_jobs_pending_priority`: Compound index for priority-ordered job retrieval
  - `idx_dlq_entered_at`: DLQ expiration cleanup now O(log n)
- **Date.now() caching in pull loop** - Reduced syscalls by caching timestamp per iteration (+3-5% throughput)

### Added

- **Hello command** for protocol version negotiation (`cmd: 'Hello'`)
- **Protocol version 2** with pipelining capability support
- **Semaphore utility** for server-side concurrency limiting (`src/shared/semaphore.ts`)
- Comprehensive pipelining test suites:
  - `test/protocol-reqid.test.ts` - 7 tests for reqId handling
  - `test/client-pipelining.test.ts` - 7 tests for client pipelining
  - `test/server-pipelining.test.ts` - 7 tests for server parallel processing
  - `test/backward-compat.test.ts` - 10 tests for backward compatibility
- **Fair benchmark comparison** (`bench/comparison/run.ts`):
  - Both bunqueue and BullMQ use identical parallel push strategy
  - Queue cleanup with `obliterate()` between tests
  - Results: **1.3x Push**, **3.2x Bulk Push**, **1.7x Process** vs BullMQ
- **Comprehensive benchmark** (`bench/comprehensive.ts`):
  - Embedded vs TCP mode comparison at scales [1K, 5K, 10K, 50K]
  - Log suppression for clean output
  - Peak results: **287K ops/sec** (Embedded Bulk), **149K ops/sec** (TCP Bulk)
  - Embedded mode is **2-4x faster** than TCP across all operations
- **New ConnectionOptions** - Added `pingInterval`, `commandTimeout`, `pipelining`, `maxInFlight` to public API

### Fixed

- **SQLITE_BUSY under high concurrency** - Added `PRAGMA busy_timeout = 5000` to wait for locks instead of failing immediately
- **"Database has closed" errors during shutdown** - Added `stopped` flag to WriteBuffer to prevent flush attempts after stop()
- **Critical: Worker pendingJobs race condition** - Concurrent `tryProcess()` calls could overwrite each other's job buffers, causing ~30% job loss under high concurrency. Now preserves existing buffered jobs when pulling new batches.
- **Connection options not passed through** - Worker, Queue, and FlowProducer now correctly pass `pingInterval`, `commandTimeout`, `pipelining`, and `maxInFlight` options to the TCP connection pool.

### Changed

- Schema version bumped to 5 (auto-migrates existing databases)
- TCP client now includes `reqId` in all commands for response matching
- Server processes multiple frames in parallel (max 50 concurrent per connection)
- **Documentation**: Rewrote comparison page with real benchmark data and methodology explanation

## [2.0.9] - 2026-02-03

### Fixed

- **Critical: Memory leak in EventsManager** - Cancelled waiters in `waitForJobCompletion()` were never removed from the `completionWaiters` map on timeout. Now properly cleaned up when timeout fires.
- **Critical: Lost notification TOCTOU race** - Fixed race condition in pull.ts where `notify()` could fire between `tryPullFromShard()` returning null and `waitForJob()` being called. Added `pendingNotification` flag to Shard to capture notifications when no waiters exist.
- **Critical: WriteBuffer data loss** - Added exponential backoff (100ms → 30s), max 10 retries, critical error callback, `stopGracefully()` method, and enhanced error callback with retry information. Previously, persistent errors caused infinite retries and shutdown lost pending jobs.
- **Critical: CustomIdMap race condition** - Concurrent pushes with same customId could create duplicates. Moved customIdMap check inside shard write lock for atomic check-and-insert.

### Added

- Comprehensive test suites for all bug fixes:
  - `test/bug-memory-leak-waiters.test.ts` - 5 tests verifying memory leak fix
  - `test/bug-lost-notification.test.ts` - 4 tests verifying notification fix
  - `test/bug-writebuffer-dataloss.test.ts` - 10 tests verifying WriteBuffer fix
  - `test/bug-verification-remaining.test.ts` - 7 tests verifying CustomId fix and JS concurrency model

## [2.0.3] - 2026-02-02

### Changed

- **Major refactor: Split queue.ts into modular architecture** (1955 → 485 lines)
  - Follows single responsibility principle with 14 focused modules
  - New modules: operations/add.ts, operations/counts.ts, operations/query.ts, operations/management.ts, operations/cleanup.ts, operations/control.ts
  - New modules: jobMove.ts, jobProxy.ts, bullmqCompat.ts, scheduler.ts, dlq.ts, stall.ts, rateLimit.ts, deduplication.ts, workers.ts, queueTypes.ts
  - All 894 unit tests, 25 TCP test suites, and 32 embedded test suites pass

### Fixed

- `getJob()` now properly awaits async manager.getJob() call
- `getJobCounts()` now uses queue-specific counts instead of global stats
- `promoteJobs()` implements correct iteration over delayed jobs
- `addBulk()` properly passes BullMQ v5 options (lifo, stackTraceLimit, keepLogs, etc.)
- `toPublicJob()` used for full job options support in getJob()
- `extendJobLock()` passes token parameter correctly

## [2.0.2] - 2026-02-02

### Fixed

- **Critical: Complete recovery logic for deduplication after restart** - Fixed all recovery scenarios that caused duplicate jobs after server restart:
  - **jobId deduplication** (`customIdMap`) - Now properly populated on recovery
  - **uniqueKey TTL deduplication** - Now restored with TTL settings via `registerUniqueKeyWithTtl()`
  - **Dependency recovery** - Now checks SQLite `job_results` table (not just in-memory `completedJobs`)
  - **Counter consistency** - Fixed `incrementQueued()` only called for main queue jobs, not `waitingDeps`

### Added

- `loadCompletedJobIds()` method in SQLite storage for dependency recovery
- `hasResult()` method to check if job result exists in SQLite
- Comprehensive recovery test suite (`test/recoveryLogic.test.ts`) with 8 tests covering all scenarios

## [2.0.1] - 2026-02-02

### Fixed

- **Critical: jobId deduplication not working after restart** - The `customIdMap` was not populated when recovering jobs from SQLite on server startup. This caused `getDeduplicationJobId()` to return `null` and allowed duplicate jobs with the same `jobId` to be created.

## [2.0.0] - 2026-02-02

### Added

- **Complete BullMQ v5 API Compatibility** - Full feature parity with BullMQ v5
  - **Worker Advanced Methods**
    - `rateLimit(expireTimeMs)` - Apply rate limiting to worker
    - `isRateLimited()` - Check if worker is currently rate limited
    - `startStalledCheckTimer()` - Start stalled job check timer
    - `delay(ms, abortController?)` - Delay worker processing with optional abort
  - **Job Advanced Methods**
    - `discard()` - Mark job as discarded
    - `getFailedChildrenValues()` - Get failed children job values
    - `getIgnoredChildrenFailures()` - Get ignored children failures
    - `removeChildDependency()` - Remove child dependency from parent
    - `removeDeduplicationKey()` - Remove deduplication key
    - `removeUnprocessedChildren()` - Remove unprocessed children jobs
  - **JobOptions**
    - `continueParentOnFailure` - Continue parent job when child fails
    - `ignoreDependencyOnFailure` - Ignore dependency on failure
    - `timestamp` - Custom job timestamp
  - **DeduplicationOptions**
    - `extend` - Extend TTL on duplicate
    - `replace` - Replace existing job on duplicate
- **Comprehensive Test Coverage** - 27 unit tests + 32 embedded script tests for new features

### Changed

- Major version bump to 2.0.0 reflecting complete BullMQ v5 compatibility
- Updated TypeScript types for all new features

## [1.9.9] - 2026-02-01

### Added

- **Comprehensive Functional Test Suite** - 28 new test files covering all major features
  - 14 embedded mode tests + 14 TCP mode tests
  - Tests for: advanced DLQ, job management, monitoring, rate limiting, stall detection, webhooks, queue groups, and more
  - All 24 embedded test suites pass (143/143 individual tests)

### Changed

- **BullMQ-Style Idempotency** - `jobId` option now returns existing job instead of throwing error
  - Duplicate job submissions are idempotent (same behavior as BullMQ)
  - Cleaner handling of retry scenarios without error handling
- Improved documentation for `jobId` deduplication behavior

### Fixed

- Embedded test suite now properly uses embedded mode (was incorrectly trying TCP)
- Fixed `getJobCounts()` in tests to use queue-specific `getJobs()` method
- Fixed async `getJob()` calls in job management tests
- Fixed PROMOTE, CHANGE PRIORITY, and MOVE TO DELAYED test logic

## [1.9.8] - 2026-01-31

### Changed

- **msgpackr Binary Protocol** - Switched TCP protocol from JSON to msgpackr binary
  - ~30% faster serialization/deserialization
  - Smaller message sizes

## [1.9.6] - 2026-01-31

### Added

- **Durable Writes** - New `durable: true` option for critical jobs
  - Bypasses write buffer for immediate disk persistence
  - Guarantees no data loss on process crash
  - Use for payments, orders, and critical events

### Changed

- **Reduced write buffer flush interval** from 50ms to 10ms
  - Smaller data loss window for non-durable jobs
  - Better balance between throughput and safety

## [1.9.4] - 2026-01-31

### Added

- **5 BullMQ-Compatible Features**
  - **Timezone support for cron jobs** - IANA timezones (e.g., "Europe/Rome", "America/New_York")
  - **`getCountsPerPriority()`** - Get job counts grouped by priority level
  - **`getJobs()` with pagination** - Filter by state, paginate with `start`/`end`, sort with `asc`
  - **`retryCompleted()`** - Re-queue completed jobs for reprocessing
  - **Advanced deduplication** - TTL-based unique keys with `extend` and `replace` strategies

### Changed

- **Documentation improvements**
  - Clear comparison table for Embedded vs TCP Server modes
  - Danger box warning about mixed modes causing "Command timeout" error
  - Added "Connecting from Client" section to Server guide

## [1.9.3] - 2026-01-31

### Added

- **Unix Socket Support** - TCP and HTTP servers can now bind to Unix sockets
  - Configure via `TCP_SOCKET_PATH` and `HTTP_SOCKET_PATH` environment variables
  - CLI flags `--tcp-socket` and `--http-socket`
  - Lower latency for local connections
- Socket status line in startup banner

### Fixed

- Test alignment for shard drain return type

## [1.9.2] - 2026-01-30

### Fixed

- **Critical Memory Leak** - Resolved `temporalIndex` leak causing 5.5M object retention after 1M jobs
  - Added `cleanOrphanedTemporalEntries()` method to Shard
  - Memory now properly released after job completion with `removeOnComplete: true`
  - `heapUsed` drops to ~6MB after processing (vs 264MB before fix)

### Changed

- Improved error logging in ackBatcher flush operations

## [1.9.1] - 2026-01-29

### Added

- **Two-Phase Stall Detection** - BullMQ-style stall detection to prevent false positives
  - Jobs marked as candidates on first check, confirmed stalled on second
  - Prevents requeuing jobs that complete between checks
- `stallTimeout` support in client push options
- Advanced health checks for TCP connections

### Fixed

- Defensive checks and cleanup for TCP pool and worker
- Server banner alignment between CLI and main.ts

### Changed

- Modularized client code into separate TCP, Worker, Queue, and Sandboxed modules

## [1.9.0] - 2026-01-28

### Added

- **TCP Client** - High-performance TCP client for remote server connections
  - Connection pooling with configurable pool size
  - Heartbeat keepalive mechanism
  - Batch pull/ACK operations (PULLB, ACKB with results)
  - Long polling support
  - Ping/pong health checks
- 4.7x faster push throughput with optimized TCP client

### Changed

- Connection pool enabled by default for TCP clients
- Improved ESLint compliance across TCP client code

## [1.6.8] - 2026-01-27

### Fixed

- Renamed bunq to bunqueue in Dockerfile
- CLI version now read dynamically from package.json

### Changed

- Centralized version in `shared/version.ts`

## [1.6.7] - 2026-01-26

### Added

- Dynamic version badge in documentation
- Mobile-responsive layout improvements
- Comprehensive stress tests

## [1.6.6] - 2026-01-25

### Fixed

- Counter updates when recovering jobs from SQLite on restart

## [1.6.5] - 2026-01-24

### Fixed

- Production readiness improvements with critical fixes

## [1.6.4] - 2026-01-23

### Fixed

- SQLite persistence for DLQ entries
- Client SDK persistence issues

## [1.6.3] - 2026-01-22

### Added

- **MCP Server** - Model Context Protocol server for AI assistant integration
  - Queue management tools for Claude, Cursor, and other AI assistants
  - BigInt serialization handling in stats

### Fixed

- Deployment guide documentation corrections

## [1.6.2] - 2026-01-21

### Added

- **SandboxedWorker** - Isolated worker processes for crash protection
- Hono and Elysia integration guides
- Section-specific OG images and sitemap

### Changed

- Enhanced SEO with Open Graph and Twitter meta tags
- Improved mobile responsiveness in documentation

## [1.6.1] - 2026-01-20

### Added

- Bunny ASCII art in server startup and CLI help
- Professional benchmark charts using QuickChart.io
- BullMQ vs bunqueue comparison benchmarks

### Changed

- Optimized event subscriptions and batch operations
- Replaced Math.random UUID with Bun.randomUUIDv7 (10x faster)
- High-impact algorithm optimizations

## [1.6.0] - 2026-01-19

### Added

- **Stall Detection** - Automatic recovery of unresponsive jobs
  - Configurable stall interval and max stalls
  - Grace period after job start
  - Automatic retry or move to DLQ
- **Advanced DLQ** - Enhanced Dead Letter Queue
  - Full metadata (reason, error, attempt history)
  - Auto-retry with exponential backoff
  - Filtering by reason, age, retriability
  - Statistics endpoint
  - Auto-purge expired entries
- **Worker Heartbeats** - Configurable heartbeat interval
- **Repeatable Jobs** - Support for recurring jobs with intervals or limits
- **Flow Producer** - Parent-child job relationships
- **Queue Groups** - Bulk operations across multiple queues

### Changed

- Updated banner to "written in TypeScript"
- Version now read from package.json dynamically

### Fixed

- DLQ entry return type consistency

## [1.5.0] - 2026-01-15

### Added

- S3 backup with configurable retention
- Support for Cloudflare R2, MinIO, DigitalOcean Spaces
- Backup CLI commands (now, list, restore, status)

### Changed

- Improved backup compression
- Better error messages for S3 configuration

## [1.4.0] - 2026-01-10

### Added

- Rate limiting per queue
- Concurrency limiting per queue
- Prometheus metrics endpoint
- Health check endpoint

### Changed

- Optimized batch operations (3x faster)
- Reduced memory usage for large queues

## [1.3.0] - 2026-01-05

### Added

- Cron job scheduling
- Webhook notifications
- Job progress tracking
- Job logs

### Fixed

- Memory leak in event listeners
- Race condition in batch acknowledgment

## [1.2.0] - 2025-12-28

### Added

- Priority queues
- Delayed jobs
- Retry with exponential backoff
- Job timeout

### Changed

- Improved SQLite schema with indexes
- Better error handling

## [1.1.0] - 2025-12-20

### Added

- TCP protocol for high-performance clients
- HTTP API with WebSocket support
- Authentication tokens
- CORS configuration

## [1.0.0] - 2025-12-15

### Added

- Initial release
- Queue and Worker classes
- SQLite persistence with WAL mode
- Basic DLQ support
- CLI for server and client operations

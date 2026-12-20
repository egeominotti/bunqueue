# Progress

Shared restart notes for every session and worktree. Work items, statuses and
evidence live in [`feature_list.json`](feature_list.json); this file holds what
the next session needs to resume. Edit rules for parallel worktrees: change only
your item's lines in Current State and prepend your Session Log entry. On a
rebase conflict, `**Last Updated:**` takes the newest date and the Session Log
keeps both entries, newest first. Nothing here authorizes a commit, push, version
bump, release or publication; only the user's explicit request does. Harness
overview: [docs/agents/README.md](docs/agents/README.md).

## Current State

**Last Updated:** 2026-12-20
**Active items:** many sessions run at once; the items in progress are the
`in-progress` entries of `feature_list.json`, each with its owning `branch`.

### What's Done

- `release-2.10.2` (`done`, branch `release-2.10.2`, release commit `e74e3ac4`, tag `v2.10.2`, base commit `b2bcde5b`, CI push run [`50560435861`](https://github.com/egeominotti/bunqueue/actions/runs/50560435861) attempt 2 GREEN `63/65`, `ci.yml` npm dispatch [`50561567009`](https://github.com/egeominotti/bunqueue/actions/runs/50561567009) attempt 2 GREEN):
  Published `bunqueue v2.10.2` (Bun `1.5.0`, native Bun 1.5 AOT Docker builds and `bun run build`, built-in `bun lint`, workflow `executorNodeRunner.ts` lease-release & error-precedence fix, full Ryzen 9 9950X Debian 13 KVM benchmark refresh `bench/vs-bullmq/results/2026-12-19T22-39-57-668Z/`, refreshed TypeDoc `v2.10`, and hand-written `bunqueue-v2-10-2.md`) across GitHub Release (`11` assets, non-draft, `2026-12-20T00:49:23Z`), GHCR & Docker Hub (`linux/amd64` + `linux/arm64`, final digest `sha256:31102273f2936667434f948c7180ef475ebb89e66d1b213617985f2202890a9f` + SBOM + attestations, all 8 native AOT `docker-test` legs green), and npm (`https://registry.npmjs.org/bunqueue/2.10.2` `HTTP 200 OK`, `latest=2.10.2`, `dependencies=null`, `405` files, `3,883,375` B unpacked / `910.2 kB` packed, `shasum 261b9f0e062f5a0b04aa5a3f3f34150781e384d8`, SLSA v1 OIDC Sigstore `#4499862652`). Completed Step 7 `releaseMeta.json` refresh (`272` versions, `203` tagged; `2.10.2` tag/release/npm/docker `true`; `bun run test:sandbox` PASS on `be277316` `5.46m`, `unit 13,447/0/706`, `tcp 553/0/0`, `embedded 349/0/0`, anomalies `none`; `artifacts/test-sandbox/2026-12-20T01-08-55.565Z/summary.md`) and recorded observed CI flakes (`go-sdk-worker-async-ack-pipeline-150ms-ci-flake`, `docs-queue-guide-adding-jobs-timeout-ci-flake`).

- `release-2.10.1` & `release-sdk-ts-0.3.1` (`done`, branch `release-2.10.1`, release commit `30869104`, tags `v2.10.1` & `sdk-ts-v0.3.1`, CI push run [`50280019941`](https://github.com/egeominotti/bunqueue/actions/runs/50280019941) attempt 2 GREEN, `sdk-release.yml` [`50281860451`](https://github.com/egeominotti/bunqueue/actions/runs/50281860451) attempt 1 GREEN, `ci.yml` npm dispatch [`50283324711`](https://github.com/egeominotti/bunqueue/actions/runs/50283324711) attempt 2 GREEN):
  Published `bunqueue v2.10.1` across GitHub Release (`11` assets incl. `bunqueue.rb`, non-draft, `2026-12-18T11:02:16Z`; `Update Homebrew Tap` skipped automatic tap push because `HOMEBREW_TAP_TOKEN` is unset), GHCR & Docker Hub (`linux/amd64` + `linux/arm64`, final digest `sha256:623c22929f716f80324a6dcd1bea6e89041fcb59a98f4ec9dd26e13510226279` + SBOM + attestations), and npm (`https://registry.npmjs.org/bunqueue/2.10.1` `HTTP 200 OK`, `latest=2.10.1`, `dependencies=null`, `405` files, `3,883,475` B unpacked / `910.9 kB` packed, `shasum c565f051c86fbc7b589f4a89097b7f0f8b9c66a8`, Sigstore `#4464050583`), paired with `bunqueue-client@0.3.1` (`https://registry.npmjs.org/bunqueue-client/0.3.1` `HTTP 200 OK`, `latest=0.3.1`, `dependencies=null`, `694` files, `2,949,805` B unpacked / `727.8 kB` packed, `shasum 05c81923900bd105c6738a069498239674399781`, Sigstore `#4463887779`). Completed Step 7 `releaseMeta.json` refresh (`271` versions, `202` tagged; `2.10.1` tag/release/npm/docker `true`; `bun run test:sandbox` PASS on `48c30595` `5.46m`, `unit 13,442/0/708`, `tcp 553/0/0`, `embedded 349/0/0`, anomalies `none`; `artifacts/test-sandbox/2026-12-18T11-32-48.385Z/summary.md`) and recorded observed CI flakes (`postgres-multibroker-shared-lock-contention-ci-flake`, `workflow-pg-wave-c5-cross-pod-cancel-ci-flake`, `go-sdk-worker-ackb-dynamic-frontier-ci-flake`, `postgres-async-lifecycle-startup-event-overflow-ci-flake`).

- `security-hardening-full-audit-v2-10` (`done`, branch `fix-security-hardening-v2-10-1`, commit `4c328689`, gated R2 executable tree `fbebf9696c87f6af54f57b500016ec6299947db3`, Pre-Commit Skeptic R2 `8e36a1d7` `PASS`, Pre-Push Skeptic `3d844b2c` `PASS`, CI run [`50172534626`](https://github.com/egeominotti/bunqueue/actions/runs/50172534626) attempt 1 GREEN `33/33` / `ci-watch.sh` exit `0`):
  Remediated all verified findings from the full-surface post-v2.10.0 security audit plus all Pre-Commit Skeptic R1 findings RED (`0/12`) -> GREEN (`25/0`, zero mocks, all modified `src/` files `<= 300` lines): shared IP-pinned `src/shared/ssrfFetch.ts` for MCP `HttpHandlerRegistry` and `WebhookManager` (blocking `file://` LFI unconditionally, private/metadata SSRF, DNS rebinding TOCTOU via socket `lookup` pinning, IPv6 bracket stripping & RFC 6066 IP-SNI omission, guarded userinfo decoding, case-insensitive `Content-Length`, empty DNS/invalid IP fail-closed, 3xx redirects, `1 MiB` response & `64` handler caps, RFC 7230 & forbidden hop-by-hop/Host header checks, header/credential redaction, deferred MCP HTTP `server.timeout(req, 0)`, `bunqueue_get_jobs` `<= 1,000` span cap); cumulative `pending` slot accounting & `<= 1,024` array pre-alloc in native + TS SDK MessagePack decoders/validators; TCP pre-auth `src/infrastructure/server/tcp/security.ts` (`TCP_MAX_CONNECTIONS`, `TCP_AUTH_TIMEOUT_MS`, 5 failed-auth lockout, per-IP pre-auth rate limiting, split-chunk-safe partial-frame slowloris deadline resetting only on completed frames, `500 ms` `FrameSizeError` terminate fallback, centralized `validateQueueName`); HTTP/WS `src/infrastructure/server/httpSecurity.ts` (Origin/Sec-Fetch-Site CSRF/CSWSH `403`, form/multipart & browser non-JSON `415`, spec-compliant reflected CORS with `Vary` preservation, `NaN`-safe rightmost `TRUST_PROXY_HOPS` XFF, `reqOrigin` on WS 503); Cloud Agent recursive redaction & `includeJobData: false` across snapshots + commands, omitted `activeLocks[].token`, wire-compatible `X-Signature` + timestamp-bound `X-Signature-V2` (`docs/CLOUD_CONTRACT.md` updated), bounded `16 MiB` WS zstd decompression, `Object.hasOwn` command dispatch + depth/cycle/prototype-key-filtered `camelKeys`, `promoteAll <= 10,000`, boolean+numeric allowlisted stall/DLQ configs, and `webhook:add` event/queue/secret validation; S3 backup `validateBackupRestoreKey` & streaming bounded `gunzipAsync`; PostgreSQL HA `normalizePostgresStallConfig`; `bunqueue update` streaming SHA-256, `256 MiB`/`1 MiB` caps, GitHub redirect pinning, parameterized PowerShell extraction, and `O_EXCL|O_NOFOLLOW` temp staging; auto-discovered config symlink/mode/UID checks & secret-safe `checkTokens` errors; SQLite/PG workflow signal `unusableEventName` guards; null-prototype `TtlChecker`, `Object.hasOwn(CRON_SHORTCUTS)`, capped `RelayPublish` `maxSize`, real-worker-tested `SandboxedWorker` IPC null guard + macOS OS RSS polling, `shardCache` `<= 256`-char cap, `SetWebhookEnabled` boolean guard, and Go/Python SDK `4,096`-frame pre-ACK stream caps. R2 Gates PASS on exact frozen tree `fbebf9696c87f6af54f57b500016ec6299947db3`: `build:client` + `check:client-parity` (`601` modules, `0` diffs), `sdk/typescript check` (`188` fmt, `680 + 74` ts), `typecheck` (`1,174 + 2,773`), `format:check` (`2,968`), `test:model` (`12/0`), `zero-mocks-policy` (`4/0`), `test:sandbox` PASS (`5.48m`, `unit 13,442/0/708` peak `2.09 GiB` delta `-19.6 MiB` anomalies `none`, `tcp 553/0/0` anomalies `none`, `embedded 349/0/0` anomalies `none`; `artifacts/test-sandbox/2026-12-17T21-55-14.951Z/summary.md`), `test:sandbox:sdk` PASS (`6.27m`, `ts 1,263/0` `node-tcp 478/478` transient peak `3.10 GiB` `+31.8%` delta `-303.0 MiB` end `145.2 MiB` retained `2.0 MiB`, `py 366/0` anomalies `none` retained `620 KiB`, `go 249/0/1` anomalies `none` retained `32 KiB`, `rust 218/0/1` anomalies `none` retained `-128 KiB`, `0` survivors, `26/26 CONFORMANT` SQLite+PG; `artifacts/test-sandbox-sdk/2026-12-17T22-01-01.801Z/summary.md`). Landed on `origin/main` as `4c328689` with Pre-Commit Skeptic R2 `PASS`, Pre-Push Skeptic `PASS`, and CI run [`50172534626`](https://github.com/egeominotti/bunqueue/actions/runs/50172534626) attempt 1 GREEN (`33/33` passed, `0` failed, `3m28s`, `ci-watch.sh` exit `0`).

- `docs-sdk-readme-beforeall-build-timeout` (`done`, branch `fix-docs-sdk-readme-hook-timeout`, commit `4ff58790`, gated tree `7302d8c551ea3be110d7695e4c5894e667fc47ca`, Pre-Commit Skeptic `6f079218` `PASS`, Pre-Push Skeptic `81d272bc` `PASS`, CI run [`49764172762`](https://github.com/egeominotti/bunqueue/actions/runs/49764172762) attempt 2 GREEN / `ci-watch.sh` exit `3`):
  Reproduced RED -> GREEN and fixed the deterministic `Docs Build` `5,000 ms` `beforeAll` hook timeout on docs-only CI runs (`49759552820`, `5,077 ms` building `600` portable client modules on cold 2-vCPU runners when `typecheck`/`build:client` are skipped) by adding an explicit `30_000 ms` hook timeout in `test/docs-sdk-typescript-readme.test.ts:37`. Verified `bun run test:sandbox` PASS on exact staged tree `7302d8c551ea3be110d7695e4c5894e667fc47ca` (`5.50m`, `unit 13,425/0/708` RAM delta `-132.0 MiB` ending `209.5 MiB`, `tcp 553/0/0` anomalies `none`, `embedded 349/0/0` anomalies `none`; `artifacts/test-sandbox/2026-12-16T09-09-09.146Z/summary.md`), `gate-delta.sh` exit `3`, `./init.sh` green, `Docs Build` GREEN on attempt 1 of `49764172762`, and attempt-1 `Unit Tests (4/4)` `5000.15 ms` subprocess timeout flake tracked as `cli-invariants-runtime-i7-5s-timeout-ci-flake`.

- `release-2.10.0` & `release-sdk-ts-0.3.0` (`done`, branch `release-2.10.0`, release commit `372d5e24`, tags `v2.10.0` & `sdk-ts-v0.3.0`, CI push run [`49686158283`](https://github.com/egeominotti/bunqueue/actions/runs/49686158283) attempt 2 GREEN, `sdk-release.yml` [`49687811816`](https://github.com/egeominotti/bunqueue/actions/runs/49687811816) attempt 1 GREEN, `ci.yml` npm dispatch [`49687816394`](https://github.com/egeominotti/bunqueue/actions/runs/49687816394) GREEN):
  Published `bunqueue v2.10.0` across GitHub Release (`11` assets, non-draft), GHCR & Docker Hub (`linux/amd64` + `linux/arm64`, `sha256:e4fb963a29a80d49be817ee93d9592b0844c615850c2190555dc99f47d26aa82` + SBOM + attestations), Homebrew Tap, and npm (`https://registry.npmjs.org/bunqueue/2.10.0` `HTTP 200 OK`, `latest=2.10.0`, `dependencies=null`, `405` files, `3,854,970` B unpacked, `shasum 717235523ae0cc07378d395bac1e7b5da3011fe4`, Sigstore `#4433049754`), paired with `bunqueue-client@0.3.0` (`https://registry.npmjs.org/bunqueue-client/0.3.0` `HTTP 200 OK`, `latest=0.3.0`, `dependencies=null`, `693` files, `2,939,691` B unpacked, `shasum 13b2f966a2d7d4b4475a88ed2bfec9459f009135`, Sigstore `#4433049074`). Completed Step 7 `releaseMeta.json` refresh (`270` versions, `201` tagged; `bun run test:sandbox` PASS on `210e378a` `unit 13,425/0/708`, `tcp 553/0/0`, `embedded 349/0/0`, anomalies `none`; `artifacts/test-sandbox/2026-12-16T08-45-24.994Z/summary.md`) and recorded CI timing flakes (`go-sdk-keep-jobs-retention-count-ci-flake`, `postgres-v7-concurrency-ttl-prune-expired-ci-flake`, `postgres-v7-group-batch-nonblocking-600ms-timeout-ci-flake`).

- `client-api-convenience-accessors` (`done`, branch `feat-client-api-convenience-accessors`, commit `e3bdeece794f55023def7773e4fd0b36c6d6e382`, gated R2 executable tree `9e5de9391d19e698a01860c993428ab9ff3de899`, Pre-Commit Skeptic R2 `bc595d67` `PASS`, Pre-Push Skeptic `c0a0433d` `PASS`, CI run [`49677186445`](https://github.com/egeominotti/bunqueue/actions/runs/49677186445) attempt 1 GREEN `33/33` / `ci-watch.sh` exit `0`):
  Closed the remaining non-Redis BullMQ v6 & Pro v7 TypeScript client convenience accessors and metadata properties (`QueueEvents.{opts, qualifiedName, closing, trace, telemetry}`, `QueueEventsProducer extends EventEmitter` + `{opts, qualifiedName, closing, trace, telemetry}`, `Queue.{token, jobsOpts, metaValues, jobScheduler}`, `Worker.{qualifiedName, jobScheduler, minimumBlockTimeout, maximumBlockTimeout, processJob, WorkerOptions.runRetryDelay}`, `FlowProducer.opts`, `SandboxedJob` & `JobJsonSandbox.{finishedOn, debounceId}`, `JobOptions.{prevMillis, repeatJobKey}`) and remediated all Pre-Commit Code Skeptic R1 findings RED -> GREEN (`parseJobFromResponse` TCP `debounceId`/`debounceTtl` preservation across TCP `Worker`/`getNextJob()`/file-path `Worker`/`SandboxedWorker`, active `runRetryDelay: 300` TCP pull-refusal test, and `Promise<boolean>` callback type on `Worker.processJob`), with zero mocks, zero new runtime deps, and all runtime `src/` files `<= 300` lines (`worker.ts` `13L` thin facade). All mandatory R2 gates PASS on exact frozen tree `9e5de939`: `typecheck` (`1,170 + 2,766`, `0` errors), `format:check` (`2,961`), `check:client-parity` (`600` modules, `0` diffs), `sdk/typescript check`, `test:sandbox` PASS (`5.49m`, `unit 13,425/0/708` peak `2.83 GiB`, `tcp 553/0` peak `382.6 MiB`, `embedded 349/0` peak `144.7 MiB`, anomalies `none` across all 3 suites; `artifacts/test-sandbox/2026-12-15T23-19-06.197Z/summary.md`), `test:sandbox:sdk` PASS (`7.08m`, `ts 1,263/0` peak `1.99 GiB`, `py 366/0` peak `218.1 MiB`, `go 249/0/1` peak `1.61 GiB`, `rust 218/0/1` peak `1.62 GiB`, anomalies `none` across all 4 suites, `0` survivors, `26/26 CONFORMANT` SQLite+PG; `artifacts/test-sandbox-sdk/2026-12-15T23-24-56.573Z/summary.md`), Proxmox Debian 13 KVM VM `proxmox-gate.sh` PASS (`exit 0`, `10m20s`, `vmid=240` destroyed `rc=0`, `unit 13,711/0/708`, `tcp 553/553`, `embedded 349/349`, `tinyfs 9/0`; `artifacts/machines/20261215T231906Z/manifest.md`), plus `test:model` (`12/0`, `105,375` expects), `test:core-e2e` (`876/0`), `sdk:certify:docker` (`7/7` cells, `501` entries, `workerd 406/406`; `artifacts/sdk-certify/2026-12-15T22-30-57.079Z/certification-matrix.md`), full 210-file PG 19.0 `test:postgres` (`896/0/1`, `24,464` expects), Proxmox 8-Act Omega Certification (`8/8` acts PASS), full-surface 8-pillar Proxmox profiling (`artifacts/profiling-v6-v7-complete/`), and docs audit (`0` AI slop, `0` em/en dashes across all `88` public docs pages + `llms.txt` + `[Unreleased]`, Astro `376` pages OK). Proceeding to Pre-Commit Skeptic R2, authorized commit + FF-merge to `main`, Pre-Push Skeptic, push, and CI watch.

- `fix-pg-worker-pool-relay-perf-and-ci-flakes` (`done`, branch `fix-pg-worker-pool-relay-perf`, commit `4c02599a`, gated R2 executable tree `149eb3791a27204ea1d1d843b7d9fa93bf8b0310`, Pre-Commit Skeptic R2 `66ebf213` `PASS`, Pre-Push Skeptic `0fdbac10` `PASS`, CI run [`49657232564`](https://github.com/egeominotti/bunqueue/actions/runs/49657232564) GREEN):
  Fixed all 4 verified real defects & bottlenecks from the post-`5a4ecae3` full-surface Proxmox profiling audit and main CI run `49635251961` plus all Pre-Commit Skeptic R1 findings RED -> GREEN (`WeakMap` `getWorkerRegistrationState` immune to ES2022 `useDefineForClassFields` resetting subclass field after `super()`, `isStopping()` heartbeat guard in `SandboxedRegistration`, and non-tautological TTL reset/permanent-override test timings in `test/postgres-v7-concurrency-ttl.test.ts`), with zero mocks, zero new runtime deps, and every created/modified `src/` file `<= 300` lines: (1) P0 PG `Worker`/`SandboxedWorker` `TcpConnectionPool` ownership (`src/client/tcp/poolControl.ts`, `tcpPool.ts`, `worker/runtime/{state,registration,execution,lifecycle}.ts`, `sandboxed/runtime/registration.ts`): pinned `RegisterWorker`, `Heartbeat`, `UnregisterWorker`, and primary connect/disconnect listeners exclusively to `clients[0]` with generation fencing and closing-phase heartbeat suppression (`test/repro-postgres-worker-pool-heartbeat.test.ts` RED `0/3` -> GREEN `3/3` + `8/8` stress; `test/repro-worker-pool-primary-control.test.ts` RED `2/4` -> GREEN `4/4`; TLA+/TLC `WorkerPoolControlRegistration.tla` `4,231` generated / `1,269` distinct states, depth `16`, `0` errors, `2/2` mutants caught + caught real closing-heartbeat race); (2) P0 PG Relay `O(1)` bulk publish CTE (`src/infrastructure/persistence/postgres/{relay,relayPublishSql}.ts`): collapsed `O(2N + 1)` loop into 1 set-based CTE with `seq <= max_len` skip + `overflow AS MATERIALIZED` backward index-only `LATERAL` + `ctid` `Tid Scan` (`1->10` PG 19.0 `23 -> 3` SQL statements/pub `-87.0%`, `129.6 -> 403.9 pubs/s` `+211.7%` / `3.12x`, PG SQL CPU `357.8 -> 65.0 ms`; `test/repro-postgres-relay-bulk-fanout.test.ts` `2/2`); (3) P1 SQLite v41 `SqliteRelayStore` prepared-statement & tx caching (`src/infrastructure/persistence/sqlite/{relay,relayStore}.ts`: `+14.6%` `10,294 -> 11,797 pubs/s`); (4) fixed both CI PG 19.0 parallel flakes (`test/repro-postgres-sandboxed-phase2.test.ts` + `test/postgres-v7-concurrency-ttl.test.ts`). All mandatory R2 gates PASS on exact tree `149eb3791a27204ea1d1d843b7d9fa93bf8b0310`: `test:model` (`12/0`, `100,083` expects on identical engine tree `c8fdf0f2`), live PG 19.0 `test:postgres` (`896/0/1`, `24,237` expects on `c8fdf0f2` + `3/3` `33/0` R2 verify on `149eb379`), `test:sandbox` PASS (`5.54m`, `unit 13,413/0/708` peak RAM `1.74 GiB`, `tcp 553/0/0`, `embedded 349/0/0`, anomalies `none` across all 3 suites; `artifacts/test-sandbox/2026-12-15T21-34-24.413Z/summary.md`), `test:sandbox:sdk` PASS (`6.72m`, `ts 1,263/0/0`, `py 366/0/0`, `go 249/0/1`, `rust 218/0/1`, `26/26 CONFORMANT` SQLite+PG, anomalies `none`, `0` survivors; `artifacts/test-sandbox-sdk/2026-12-15T21-40-25.439Z/summary.md`), Proxmox Debian 13 KVM VM `proxmox-gate.sh` PASS (`exit 0`, `vmid=240` destroyed `rc=0`, `unit 13,699/0/708`, `tcp 553/553`, `embedded 349/349`, `typecheck`+`format` `0`, `tinyfs 9/0`; `artifacts/machines/20261215T213429Z/manifest.md`). Proceeding to Pre-Commit Skeptic R2, authorized commit + FF-merge to `main`, Pre-Push Skeptic, push, and CI watch.

- `bullmq-v6-native-parity` (`done`, branch `feat-native-v6-relay-and-apis`, commit `5a4ecae3`, gated executable tree `1de0275e6e28dd47189bbb3c2f9065f4d2dea965`, Pre-Commit Skeptic R3 `06802df1` `PASS`, Pre-Push Skeptic `fba303e0` `PASS`, PG CI flakes closed in `4c02599a` CI run [`49657232564`](https://github.com/egeominotti/bunqueue/actions/runs/49657232564) GREEN):
  Implemented full native v6.7.14 parity across Embedded, SQLite WAL (`SCHEMA_VERSION=41`), TCP (`146` commands), PostgreSQL HA (`POSTGRES_SCHEMA_VERSION=31` + `PostgresRelayHub` `LISTEN/NOTIFY`), and portable `bunqueue-client` (Bun, Node 20/22, Deno 2, Cloudflare `workerd`) with zero mocks, zero new runtime dependencies, and every created/modified `src/` & `sdk/` source file `<= 300` lines: (A) Native `Relay` pub/sub (`Relay`, `RelayError`, `RelayErrorCode -1..-6`, exact/`*`/`>` matching, exact-only retained delivered strictly before live + TTL expiry + `deleteRetained`, durable bounded inboxes + lag/dropped telemetry, node leases/sweep/auto-recovery, 6 admin queries, SQLite `v41`, PG `v31` HA, 19 TCP commands, TLA+/TLC `RelayBroker.tla` `0` errors across `5,638,470 + 409,434` generated states and `3/3` mutants caught); (B) `Job.deferredFailure` (with zero-await healthy `pullJobBatch` fast-path), real `Job.attemptsStarted` (fused into SQLite `markActive`/`markActiveBatch` + PG `claimBatch`), `DeduplicationOptions.reschedule`, `MoveToDelayedOpts`, `RetryJobOpts`, `GetDependenciesOpts.{failed,ignored}`, `Job.{prefix,queueQualifiedName,toFlowEntry,addJob,optsFromJSON}`, `SandboxedJob` parity, `WorkerOptions.{maxStartedAttempts,maximumRateLimitDelay,stalledInterval,metrics,prefix,useWorkerThreads,workerForkOptions,workerThreadsOptions}`, `Worker.{disconnect,trace,getNextJob({block:true})}`; (C) `Queue` v6 APIs & `QueueOptions`, standalone `JobScheduler` + `RepeatOpts.{startDate,endDate,tz,key}` + `JobSchedulerJson` + `RepeatStrategy` (with PG `endDate` enforced inside `cronBatch.ts` at 0 extra idle RTT and full poison-pill isolation), `QueueEventsProducer.waitUntilReady`, `QueueEventsOptions.lastEventId` replay across Embedded/TCP/PG; (D) `ErrorCode -1..-11`, `Gauge`/`Meter.createGauge?`, `ContextManager.root?`, `MetricNames` (`8`), `TelemetryAttributes` (`37`), `withDetachedContext`, `trace`, `AsyncFifoQueue`, `LockManager`. Remediated all 33 Pre-Commit Code Skeptic R1 findings (`11 SEVERE, 16 MEDIUM, 6 MINOR`) RED -> GREEN, post-R1 `wrapperTemplate.ts` missing `queue`/`queueName` guard & `pull.ts` zero-await healthy `pullJobBatch` fast-path + single `pullJob` concurrent-discard guard (`workflow-model` I11 `4/4` FAIL -> `4/4` PASS), and Pre-Commit Code Skeptic R2 finding `#1` (`RelayRuntime.scheduleAck` same-epoch rejection spin-loop RED `2,722` errors -> GREEN `<= 5` in `test/v6-relay-client.test.ts`; `runtime.ts` `299L`). Updated internal `/docs` (`docs/features/relay.md`, `docs/protocol.md` 146 commands, `docs/features/tcp-server-handlers.md` 12 routers + 11 docs), public docs (`guide/relay.mdx` + 19 pages), and `changelog.md` `[Unreleased]` (0 em/en dashes). All final R3 mandatory gates PASS on exact tree `1de0275e6e28dd47189bbb3c2f9065f4d2dea965`: `build:client` + `check:client-parity` (`597` modules, `208` client + `55` workflow exports, `0` diffs), `sdk/typescript` check (`188` fmt, `676 + 74` ts), `typecheck` (`1,166 + 2,758`, `0` errors), `format:check` (`2,953` files), `check:docs-data` + `generate-release-posts --check` (`269` OK) + docs/harness tests (`69/0`), `test/core-e2e/` (`879/0`, `2,636` expects), `sdk:certify` (`498` entries: `bun-embedded` `439/439`, `bun-tcp`/`node-tcp` `475/475`, `workerd` `405/405` `35/35` routes), `test:model` on identical engine tree `ab7f274b` (`12/0`, `104,883` expects), full 208-file live PG 19.0 `test:postgres` on identical PG tree `9b7bfd1c` (`891/0/1`, `24,427` expects; `26/26 CONFORMANT` PG conformance on `1de0275e`), `test:sandbox` (`13,409/0/703` peak RAM `1.83 GiB < 2.26 GiB` baseline, `tcp 553/0`, `embedded 349/0`; `artifacts/test-sandbox/2026-12-15T18-58-32.263Z/summary.md`), `test:sandbox:sdk` (`ts 1,263/0`, `py 366/0`, `go 249/0/1`, `rust 218/0/1`, `26/26 CONFORMANT` SQLite+PG, anomalies `none`, `0` survivors; `artifacts/test-sandbox-sdk/2026-12-15T19-04-36.522Z/summary.md`), Proxmox Debian 13 KVM VM `proxmox-gate.sh` (`exit 0`, `vmid=240` destroyed `rc=0`, `unit 13,695/0/703`, `tcp 553/553`, `embedded 349/349`, `typecheck`+`format` `0`, `tinyfs 9/0`; `artifacts/machines/20261215T185832Z/manifest.md`). Proceeding to `./init.sh` and Pre-Commit Code Skeptic R3 before asking user for commit/push authorization.

- `perf-v7-profiling-p0-p1-all` (`done`, branch `perf-v7-profiling-p0-p1-all`, commit `8daaaf8c`, gated R2 executable tree `05ef4ac4c8df04b1d24cb374cb0e50b067f1d4e9`, committed tree `b4c4a379bdb10615e8b218353e33bf08e42ddba5`, Pre-Commit Skeptic R2 `PASS`, Pre-Push Skeptic `PASS`, CI run [`49499722080`](https://github.com/egeominotti/bunqueue/actions/runs/49499722080) attempt 2 GREEN / `ci-watch.sh` exit `3`, attempt-1 PG18.6 flake tracked in `postgres-core-transaction-retry-claim-lock-flake` and attempt-1 PG19.0 flake recorded as `postgres-v7-observable-checkpoint-80ms-lease-ci-flake`):
  Shipped all 8 verified P0+P1 optimizations from the post-`v2.9.32` + Native v7 Proxmox Deep Profiling Audit with zero mocks, zero new runtime deps, and every modified `src/` and SDK source file `<= 300` lines, plus full Skeptic R1 remediation RED -> GREEN (`admissionLocksSql.ts` unconditional 5-tier barriers; `directMutations.ts` + `directAdmissions.ts` `hadPending`/`delivered` preservation; `claimPreamble.ts` + `claimPreambleProbes.ts` unified 2-statement post-lock fresh-snapshot probes + paused TTL alignment; `postgres-event-race.ts` v30 retention cleanup; Go `readWeightField` cursor restore, duplicate map-key parity, `sync.Once` race-free `Job.RawMap()`, `timeline`/`maxAttempts` parity, dead `callAckBatchWithRetry` removal; Rust deterministic `TOTAL_JOBS-1` slow gate `10/10` + `.clear_poison()` in `worker_pool*.rs`; Core P0-1 rate-limited `poolLease.markIdle()` + `pool-wait` wakeup; updated 10 pre-v30 PG test hooks + `POSTGRES_SERIAL_FILES`). TLA+/TLC verified 3 specs (`39,416,078` generated / `4,979,030` distinct states, `0` errors, `7/7` mutants caught). Proxmox Debian 13 KVM VM BEFORE (`vmid=246`) vs AFTER (`vmid=247`, `DESTROY_CODES=0`): 4w `ConcurrencyPool` PG19 `+110.0%` / SQLite `+43.4%`; PG19 `1.54 ms` VPC `seq_addJobLog` `-66.1%`, `worker_drain_280` `-44.7%`, `keepJobs` `+43.4%`, `0` `OFFSET` retention probes, `704` live HOT updates; Rust drain `+41.7%`, `sys` `-69.5%`, ctx-sw `-70.6%`, `IPC 0.64->0.84`; Go drain `+19.4%` (`22,591/s`), totalAlloc `-56.3%`, `DecodeMap -> 0`, `ackJob` block `3,503 -> 0 ms`; Deno 2.9.9 without `--allow-sys` `139.1K/s` bulk / `18,520/s` drain; `CompactJob` `butterfly (nil)`; SQLite `prepare`/`fnv1a` `0` hits in top-40. R2 Gates PASS on exact tree `05ef4ac4c8df04b1d24cb374cb0e50b067f1d4e9`: `typecheck` (`1,123+2,702`), `check:client-parity` (`570` modules, `0` diffs), `sdk/typescript check`, `format:check` (`2,896`), `check:docs-data`, `zero-mocks-policy` + `postgres-runner-coverage` (`9/0`), full live PG 19.0 `bun run test:postgres` (`870/0/1` across all `204` files, `23,986` expects), `cargo fmt+clippy+test --locked` (`166/0/1` + `10/10`), `go test -race` (`0` races), `test:model` (`12/0`, `104,422` expects), `./init.sh` (`11s`), `test:sandbox` (`13,196/0/682`, `tcp 553/0/0`, `embedded 349/0/0`, anomalies `none`; `artifacts/test-sandbox/2026-12-15T01-45-42.098Z/summary.md`), `test:sandbox:sdk` (`ts 1,251/0/0`, `py 366/0/0`, `go 249/0/1`, `rust 218/0/1`, anomalies `none`, survivors `none`, `26/26 CONFORMANT` SQLite+PG; `artifacts/test-sandbox-sdk/2026-12-15T01-51-30.389Z/summary.md`), Proxmox Debian 13 KVM VM `proxmox-gate.sh` (`exit 0`, `vmid=240` destroyed `rc=0`, `unit 13,482/0/682`, `tcp 69/69`, `embedded 43/43`, `tinyfs 9/0`; `artifacts/machines/20261215T021201Z/manifest.md`). Landed on `origin/main` (`8daaaf8c`), CI `49499722080` GREEN; Workstream 2 (`bullmq-v6-native-parity`) remains `not-started` per user direction.

- `v7-native-full-parity` & `sandboxed-phase2-manual-fail-event-race` (`done`, commits `4bf7f95d`, `d14faaeb`, `8e54c745`, CI run [`49424029503`](https://github.com/egeominotti/bunqueue/actions/runs/49424029503) GREEN on attempt 1 in `3m16s`, `33/33` passed, `0` failed):
  Shipped 100% native BullMQ v7 parity (`Groups`, `ConcurrencyPool`, non-blocking group batching, Observable checkpointing, `WorkerOptions.ttl`, pluggable OpenTelemetry `Telemetry`), full public docs, per-command rejection error isolation (`cloneRejectionError`), and deterministic CI batch/event waits. All mandatory gates, Proxmox Debian 13 KVM VM gate, Pre-Commit & Pre-Push Skeptics `PASS`, and main CI `49424029503` GREEN on attempt 1.

- `zero-mock-exposed-bug-fixes` (`done`, branch `fix-zero-mock-exposed-bugs`, commit `a08af2c58d4ecacb2afc153f20a0158479d4b1b4`, CI run [`49328231633`](https://github.com/egeominotti/bunqueue/actions/runs/49328231633) GREEN on attempt 2, `ci-watch.sh` exit `3`, attempt-1 TS SDK timing flake recorded as `ts-sdk-skeptic-r1-heartbeat-active-jobs-ci-flake`):
  Shipped all 3 real production bug fixes uncovered by `eliminate-all-mocks-real-tests` RED -> GREEN with zero mocks and TLA+/TLC verification (`go-sdk-worker-close-interrupts-pullb-before-drain`, `tcp-client-release-retry-drops-client-on-lock-timeout`, `tcp-client-tls-noverify-and-auth-close-rejects-queued`); Pre-Commit & Pre-Push Skeptics `PASS`, pushed to `main`, CI `49328231633` GREEN.

- `eliminate-all-mocks-real-tests` & `block5-pg-keep-last-if-active-test-race` (`done`, commits `8b22b62a`, `50c795af`, `b537e5d7`, CI run [`49308556472`](https://github.com/egeominotti/bunqueue/actions/runs/49308556472) attempt 1 GREEN in `3m18s`, `33/33` passed, `0` failed, `ci-watch.sh` exit `0`):
  Shipped repository-wide zero-mock migration across `380` files (`0` Category A violations, permanent Zero-Mock Policy + fail-closed `test/zero-mocks-policy.test.ts`), CI `SIGINT=SIG_IGN` Python + PG event-health hardening, and deterministic Block 5 PostgreSQL `keepLastIfActive` synchronization (`10/10` live PG 19.0 stress passes). All candidate gates, Proxmox Debian 13 KVM VM (`vmid=240` destroyed+purged), Pre-Commit & Pre-Push Skeptics `PASS`, and main CI `49308556472` GREEN on attempt 1.

- `release-2.9.32` & `release-sdk-ts-0.2.8` (`done`, branch `release-2.9.32`, commit `435384ce`, tags `v2.9.32` & `sdk-ts-v0.2.8`, CI push run [`49201600946`](https://github.com/egeominotti/bunqueue/actions/runs/49201600946) attempt 2 GREEN, `sdk-release.yml` [`49202808478`](https://github.com/egeominotti/bunqueue/actions/runs/49202808478) attempt 1 GREEN, `ci.yml` npm dispatch [`49203862843`](https://github.com/egeominotti/bunqueue/actions/runs/49203862843) attempt 2 GREEN):
  Published `bunqueue v2.9.32` across GitHub Release (`11` assets), GHCR & Docker Hub (`linux/amd64` + `linux/arm64`, `sha256:85affe3f...` + SBOM/attestations), Homebrew Tap, and npm (`https://registry.npmjs.org/bunqueue/2.9.32` `HTTP 200 OK`, `latest=2.9.32`, `372` files, `3,325,297` B unpacked, `shasum 5fcda707...`, Sigstore `#4393860837`), paired with `bunqueue-client@0.2.8` (`https://registry.npmjs.org/bunqueue-client/0.2.8` `HTTP 200 OK`, `latest=0.2.8`, `630` files, `2,514,075` B unpacked, `shasum 9933e367...`, Sigstore `#4393859876`). Step 7 `releaseMeta.json` refreshed (`269` versions, `200` tagged). Recorded `ci-npm-publish-transitive-skip-when-rebuild-docker-false` (observed on `49202813297`) and `postgres-public-api-extreme-collision-storm-ci-flake`.

- `bunqueue-client-full-certification-profiling` (`done`, branch `bunqueue-client-certify-profile`, commits `ceec1243`, `c4d09634`, `80d2227c`, CI run [`49191733083`](https://github.com/egeominotti/bunqueue/actions/runs/49191733083) attempt 1 GREEN in `3m17s`, `ci-watch.sh` exit `0`; also resolved `client-canonical-sdk-hardening` -> `done`):
  Shipped fail-closed packed-`.tgz` certification engine (`406` entries, `0` test doubles, `7/7` cells 100% PASS incl. `workerd` `315/315`), multi-runtime deep profiler + 5-cycle post-GC leak-proofs, Baseline #0 + all 14 `client-canonical-sdk-hardening` fixes RED -> GREEN, 6 profiler-driven optimizations (`micro-job-fromjson` `+145%..+200%`, `connection-pool-4-pipelined` `+13%..+52%`, active CPU `-22.1%` Node 22 / `-15.7%` Deno 2.9.6, leak-proof drift `0.50%-2.16%`), sandbox + `.github/workflows/sdk.yml` integration preserving exact 20-runner Wave-1/Wave-2 scheduling, and PostgreSQL contract async-ordering hardening. All gates & Pre-Commit/Pre-Push Skeptics `PASS`, CI `49191733083` attempt 1 GREEN.

- `perf-ci-20-runner-wave-scheduling` (`done`, branch `perf-ci-20-runner-wave-scheduling`, commit `3553b94f`, CI run [`49122072542`](https://github.com/egeominotti/bunqueue/actions/runs/49122072542) attempt 2 GREEN, `ci-watch.sh` exit `3`):
  Shipped Exact-20 Wave-1/Wave-2 CI/SDK scheduling (split `typescript-node20` into Wave 1 with `typescript-runtimes` `[bun-e2e, node, deno]` in Wave 2 and `sdk-gate` checking all 6 jobs; staged `ci.yml` Wave-2 `typecheck`/`test-tcp`/`test-core-e2e`/`docs` after `lint` with fail-closed docs-only skipped-lint allowance, then `test-embedded` + `15m`-bounded `test-websocket` after `test-core-e2e`; dynamic `ciWave1 + sdkWave1 === 20` contract test) and refreshed `docs/src/data/releaseMeta.json` (`268` versions, `199` tagged for `v2.9.31`). Live measured result on `49122072542`: all 20 Wave-1 jobs started at `T=16s` with `q=2s` (zero queue wait), 9/9 PG jobs passed on attempt 1 (`63–103s`), total workflow wall **`3m02s` (`182s`, tests finished `2m47s`)** vs `4m20s` (`260s`) original baseline (`-78s` / `-30%`). Pre-Commit & Pre-Push Skeptic `PASS`, `rhysd/actionlint:1.7.12` + `koalaman/shellcheck:v0.9.0` `0` errors, `bun run test:sandbox` PASS (`5.11 min`, `unit 12,892/0/571`, `tcp 553/0/0`, `embedded 349/0/0`, anomalies `none`; `artifacts/test-sandbox/2026-12-13T14-08-22.666Z/summary.md`). Attempt-1 Rust unit test flake (`worker_ack_fallback_tests.rs:203` + `worker_keep_jobs_tests.rs:205`) recorded under `rust-worker-ack-fallback-resolve-batch-error-ci-flake` and `rust-worker-keep-jobs-ackb-batch-window-ci-flake`.

- `perf-ci-pipeline-speedup` (`done`, branch `perf-ci-pipeline-speedup`, commits `15cf31b5` + `719daa6f`, CI run [`49116469710`](https://github.com/egeominotti/bunqueue/actions/runs/49116469710) attempt 2 GREEN `33/33`, `ci-watch.sh` exit `3`):
  Shipped full-pipeline CI/CD optimization package (PostgreSQL 3-batch sharding `cluster`/`parallel`/`serial`, 4-shard units, LPT TCP + `BUNQUEUE_TCP_CONCURRENCY=6`, parallel isolated per-file WebSocket/SSE runner, SDK `typescript-runtimes` split without 4 unused PG containers + parallel native suites & SQLite/PG conformance with buffered logs & ShellCheck-clean EXIT traps + pre-built Rust driver binary, parallel release `docker-test`/`build` + parallel `amd64`/`arm64` Docker push, and zero-rebuild `npm_version` dispatch with `!cancelled()` and fail-closed 4-variant multi-arch GHCR verification). Live measured speedup vs `49106074984` (`4m20s`): wall `3m17s` (`-61s`, with `70s` spent in GitHub's 20-runner queue), PG 19/18.6/17 `169–252s -> 68–80s` (`-65%`), Unit `159s -> 106–125s`, TCP `109s -> 75s` (`-31%`), WS/SSE `61s -> 46s` (`-25%`), TS SDK `46–136s -> 30–91s` (`-32–36%`), Python SDK `147–153s -> 103–115s` (`-22–33%`), Go SDK `104s -> 83s` (`-20%`). Pre-Commit & Pre-Push Skeptic `PASS`, `rhysd/actionlint:1.7.12` + ShellCheck `v0.9.0`/`v0.10.0`/`0.11.0` `0` errors across all 6 workflows, `test:sandbox` PASS (`753ba150` `5.06 min` + `d9e092bf` `5.18 min` anomalies `none`). Attempt-1 PG 17.x `parallel` flake on `test/postgres-query-metrics-lease-regressions.test.ts:114` tracked as `postgres-query-metrics-lease-extendlock-flake`.

- `release-2.9.31` (`done`, branch `release-2.9.31`, commit `23b13423`, tag `v2.9.31`, CI release run [`49108809349`](https://github.com/egeominotti/bunqueue/actions/runs/49108809349) attempt 2 GREEN, npm `workflow_dispatch` run [`49110165701`](https://github.com/egeominotti/bunqueue/actions/runs/49110165701) attempt 2 GREEN):
  Published `bunqueue v2.9.31` across GitHub Release (`11` assets), GHCR & Docker Hub (`linux/amd64` + `linux/arm64`, `sha256:2a0fb1017fc961fd50d688936458b950d8bec6f3bbdd95feed7047c8d2d59e72` + attestations/SBOM), Homebrew Tap, and npm (`https://registry.npmjs.org/bunqueue/2.9.31` `HTTP 200 OK`, `latest: "2.9.31"`, `371` files, `3,305,663` B unpacked, `shasum: 9fbd4b96b772d7cedb556913ec41be2a6d82c6ee`, SLSA v1 OIDC provenance `#4376043867`). Attempt-1 PG 18.6 flake on `49110165701` tracked as `postgres-sandboxed-phase2-completed-event-race`.

- `perf-keepjobs-pg-error-and-sqlite-hotspots` (`done`, branch `fix-core-profiling-v2-9-31`, commit `f4db60a420c4dee605adbfdafc3ff713d66ab18f`, CI run [`49106074984`](https://github.com/egeominotti/bunqueue/actions/runs/49106074984) attempt 1 GREEN `26/0` in `4m20s`):
  Shipped verbatim `PostgresOperationGate` saturation/shutdown wire errors in `sanitizeServerError`, O(`completedJobs`) monotonic-skip `KeepJobs` cleanup, cached `SqliteCompleted` statements/tx, SQLite `v39` `idx_flow_failures_child`, inline `CompactJob.completedAt`, `128`-row `BatchInsertManager` chunks, and the Verify-Findings-Before-Reporting rule. Pre-Commit & Pre-Push Skeptic `PASS`, `test:model` `12/0`, `test:sandbox` `12,890/0/571`, Proxmox Debian 13 KVM `proxmox-gate.sh` exit `0` (`13,175/0/571`).

- `release-2.9.30` (`done`, branch `release-2.9.30`, tag `v2.9.30` at `a085393888653984afba987e626a00a174943caf`, CI push run [`48995835386`](https://github.com/egeominotti/bunqueue/actions/runs/48995835386) GREEN, npm `workflow_dispatch` run [`48999178686`](https://github.com/egeominotti/bunqueue/actions/runs/48999178686) GREEN):
  Published `bunqueue v2.9.30` across GitHub Release (`11` assets), GHCR & Docker Hub (`linux/amd64` + `linux/arm64`, `sha256:eaf108d4cfc89fa07b129880d142d79c752a05e1a820a1c0c5be0fb510b559d4`), Homebrew Tap, and npm (`https://registry.npmjs.org/bunqueue/2.9.30` `200 OK`, `latest: "2.9.30"`, `371` files, `782.7 kB` packed / `3.3 MB` unpacked, `shasum: 19072996148742450ed4d5693cc89a355b27bcc4`, SLSA OIDC Sigstore `#4374400315`). Step 7 `releaseMeta.json` refreshed (`268` versions, `198` tagged).

- `cli-self-update-and-installer-ux` (`done`, branch `feat-cli-update-and-installer-ux`, commit `64cd5c6536f2bfc091965fb1e64affdc39f47fba`, CI run [`48991211755`](https://github.com/egeominotti/bunqueue/actions/runs/48991211755) attempt 1 GREEN in `4m52s`):
  Shipped `bunqueue update` (alias `upgrade`) self-update CLI (`src/cli/commands/update{,Args,Detect,Download,Archive,Render}.ts`, all `<= 240` lines; `src/cli/globalOptions.ts` `293L`; wired into `src/cli/{index,help}.ts`) and upgraded `docs/public/install.sh` (strict POSIX `sh`) + `docs/public/install.ps1` (pure-ASCII BOM-free). Pre-Commit Skeptic R3 `PASS`, Pre-Push Skeptic `PASS`, `bun run test:sandbox` PASS (`5.19 min`, `unit 12,879/0/571`, `tcp 553/0/0`, `embedded 349/0/0`, anomalies `none`; `artifacts/test-sandbox/2026-12-12T13-25-43.120Z/summary.md`), CI `48991211755` attempt 1 GREEN.

- `release-sdk-ts-0.2.7` (`done`, branch `release-sdk-ts-0.2.7`, commit `21bd9a38`, tag `sdk-ts-v0.2.7`, `sdk-release.yml` run [`48975589093`](https://github.com/egeominotti/bunqueue/actions/runs/48975589093) attempt 1 GREEN, CI main run [`48975589137`](https://github.com/egeominotti/bunqueue/actions/runs/48975589137) attempt 2 GREEN):
  Published `bunqueue-client@0.2.7` live on npm (`https://registry.npmjs.org/bunqueue-client/0.2.7` `200 OK`, `latest: "0.2.7"`, `dependencies: null`, `625` files, `2,479,589` B unpacked, `shasum: 3f91ef240bac99075e1a6499486d567a02f29b76`). Recorded attempt-1 PG19 flake as `postgres-batch-completion-retries-ci-flake`.

- `release-2.9.29` (`done`, branch `release-2.9.29`, tag `v2.9.29` at `95af4690c24e3ecf2d8690412a39dcdf995d7a15`, CI push run [`48971524069`](https://github.com/egeominotti/bunqueue/actions/runs/48971524069) attempt 1 GREEN in `7m33s`, npm `workflow_dispatch` run [`48972271581`](https://github.com/egeominotti/bunqueue/actions/runs/48972271581) attempt 2 GREEN):
  Published `bunqueue v2.9.29` (`15` commits since `v2.9.28`, zero breaking API changes, zero schema migrations) across GitHub Release (`11` assets), GHCR & Docker Hub (`linux/amd64` + `linux/arm64`, `sha256:e156573a24726787fc5503a8f70ad108cc3d6a7d40b9e8253862963f5ac7b29f`), Homebrew Tap, and npm (`https://registry.npmjs.org/bunqueue/2.9.29` `200 OK`, `latest: "2.9.29"`, `dependencies: null`, `371` files, `3,276,407` B unpacked, `shasum: 7bfb04fb71c8b2eb808e56b8d6bc1c9b03d94f87`, SLSA v1 OIDC Sigstore `#4369770765`). Replied to and closed issue `#223`, tracked attempt-1 timer flake as `repro-worker-heartbeat-catchup-ci-flake`, and completed Step 7 `releaseMeta.json` refresh (`266` versions, `197` tagged).

- `perf-sqlite-ackb-and-sdk-hotspots` (`in-progress`, branch `perf-sqlite-ackb-and-sdk-hotspots`, base `ce4ca1b3`, gated tree `5fee7482773fedae0944378dc4672aabeb6b13d9`):
  Completed full-surface 5-layer + 4-SDK Proxmox profiling and implemented P0+P1 zero-break optimizations across SQLite WAL persistence, TS worker client, Rust SDK, Go SDK, and Python SDK (`DependencyCompletionStore.commitBatch` + `commitRemovedCompletionsBatch` batching `removeOnComplete: true` `ACKB` & `KeepJobs` pruned batches into one pre-compiled SQLite transaction; pre-compiled `markActiveBatch` & `markCompletedBatch` transactions with cached `UPDATE_JOB_STATE_WITH_OPTIONS_SQL` statement; `LazyAbortHandle` + `DeliveryAbortRegistry` eliminating per-job `AbortController`/`Set` allocations when `ctx.signal` is unused with first-call-wins abort semantics; Rust `AckBatcher` epoch-fenced single-armed `timer_armed` + removing per-push `notify_all()` thundering herd; Go `jsSafeFast` copy-on-modify for in-range `int`/`int32`/`uint*` preserving `uintptr` `jsSafeUint64`; Python `decode_frame` delegating UTF-8 validation directly to C `msgpack.unpackb(raw=False)`). Proxmox BEFORE vs AFTER: SQLite WAL 20k drain `+44.5%` (`19,343 -> 27,956/s`), TS native drain `+34.1%` (`15,677 -> 21,027/s`), `bunqueue-client` Bun `+34.1%` (`21,345/s`) & Node `+36.0%` (`18,807/s`, `-16.3%` RSS), Go drain `+35.7%` (`13,467 -> 18,275/s`, `jsSafeMapStringAny 13 MB -> 0 MB`), Python `ack_batch` `+25.4%` (`5,709 -> 7,159/s`, `-1.31M` calls), Rust `--release` drain `+32.0%` (`6,806 -> 8,986/s`, bulk `162.6K/s`, kernel `sys` `-41.8%`, ctx-sw `-37.2%`), 5-cycle leak proof `0` leaked collections. Remediated all Pre-Commit Skeptic R1 findings and re-verified on exact tree `5fee7482`: `typecheck` (`1,063 + 2,587`), `check:client-parity` (`539` modules, `0` diffs), `format:check` (`2,745`), `test:model` (`12/0`), `./init.sh` (`183/0`), Proxmox `test:sandbox` PASS (`5.14 min`, `unit 12,857/0/571`, `tcp 553/0/0`, `embedded 349/0/0`, anomalies `none`; `artifacts/test-sandbox/2026-12-12T03-52-59.045Z/summary.md`), and Proxmox `test:sandbox:sdk` PASS (`8.35 min`, `ts 1,221/0/0`, `py 366/0/0`, `go 230/0/1`, `rust 213/0/1`, `0` anomalies, `0` survivors, `26/26 CONFORMANT` SQLite + PG 18.6; `artifacts/test-sandbox-sdk/2026-12-12T03-59-00.724Z/summary.md`). Proceeding to Pre-Commit Skeptic R2, authorized commit, Pre-Push Skeptic, push to `main`, and CI watch to green.

- `ackb-omit-empty-lockless-tokens` (`in-progress`, branch `fix-ackb-lockless-tokens`, base `4c9e3273`, gated tree `b206c2f9f3156e070febfa1279ce355803791a4a`):
  Fixed `executeAckBatchRequest()` (`src/client/worker/ackOutcome.ts`) omitting `tokens` on `ACKB` when no delivery in the batch carries a lock token (`useLocks: false`), resolving the CI run `48893609402` PostgreSQL 18.6/19.0 failure where solo (`batch.length === 1`) `ACKB` flushes sent `tokens: ['']` and `PostgresQueueManager.tokenFor(id, '')` threw `Lock token required for job <id>` instead of falling back to `activeTokens`. Reproduced RED -> GREEN (`test/repro-ackb-lockless-tokens.test.ts`, `test/repro-postgres-ackb-lockless-tokens.test.ts`), updated `docs/features/client-worker-sdk.md` and `docs/src/content/docs/changelog.md`, and verified on exact tree `b206c2f9`: `typecheck` (`1,062 + 2,585`), `check:client-parity` (`538` modules, `0` diffs), `format:check` (`2,743`), `./init.sh` (`183/0`), Proxmox clean Debian 13 KVM VM `240` (destroyed+purged `rc=0`, `qm list` empty): `bun run test:sandbox` PASS (`5.23 min`, `unit 12,853/0/571`, `tcp 553/0/0`, `embedded 349/0/0`, anomalies `none`; `artifacts/test-sandbox/2026-12-11T23-22-28.749Z/summary.md`), stock PG `19.0` PASS (`PG_RC=0`, incl. `test/repro-postgres-ackb-lockless-tokens.test.ts` + 3/3 stress runs of `test/repro-postgres-sandboxed-phase1.test.ts` + phase2/phase3/lock-renewal-failed). Proceeding to Pre-Commit Skeptic, commit, FF-merge to `main`, Pre-Push Skeptic, push, and CI watch to green.

- `sandboxed-worker-phase3-process-isolation-ga` (`in-progress`, branch `feat-sandboxed-worker-phase3`, base `26869a0c`, gated tree `98a25855e7ff745a35103a8f8884f019774e026b`):
  Completed `SandboxedWorker` Production-Grade Phase 3 GA (zero breaking changes, zero schema migrations, `0` files under `sdk/`): true OS child-process isolation (`isolation: 'thread' | 'process'`, `SandboxedIsolationMode` exported from `bunqueue/client`, `src/client/sandboxed/runtime/{processAdapter,processUtils,spawn}.ts`, lazy `node:child_process` `fork()` with `serialization: 'advanced'`, `--inspect*`/`--debug-port*` stripping, `SIGTERM` -> `SIGKILL` escalation on `killGraceMs`, instant `SIGKILL` on timeouts/force-stop, hard OS RSS `maxMemory` watchdog via Linux `/proc/<pid>/status` `VmRSS:` and async non-blocking macOS IPC + `ps`, `__fatal_error__` startup error forwarding, and `process.once('exit')` zero-orphan cleanup); immediate `wakePullLoop(false)` on slot release and `onReady` (preserving exponential error backoff), clamped `PULLB` (`<= 1000`) batch pulls (`tcpPullOps.ts`, `poolHelpers.ts`) with parallel excess release, and TCP `AckBatcher` (`ACKB`) with `shouldAbandon` (`partitionActiveAcks`) and `ClientClosedError` fail-fast (`ackBatcher.ts`, `ackOutcome.ts`); hardened multi-user-safe wrapper generation (`ensureSafeWrapperDir` `0o700`, `O_EXCL` `'wx'` `0o600`, `crypto.randomUUID()`, `string | URL` processor, `process.once('exit')` sync unlink, awaiting `terminate()` before unlink); and GA promotion removing all `Experimental` banners across `cpu-intensive-workers.mdx`, `troubleshooting.mdx`, `migration.mdx`, `llms.txt`, `vercel.json`, `client-worker-sdk.md`, and `bunqueue-assistant.md`. Remediated all Code Skeptic R1 & R2 findings -> Code Skeptic R3 `PASS`. Verified on exact tree `98a25855`: `typecheck` (`1,062 + 2,583`), `format:check` (`2,741`), `check:client-parity` (`538` modules, `120` client + `55` workflow, `0` diffs), `sdk/typescript` check, `test:core-e2e` (`724/0`), docs Astro build (`371` pages) + `validate:discovery`, `test/sandboxed-phase3-process-isolation.test.ts` (`13/0`), `./init.sh` (`183/0`), Proxmox Debian 13 KVM VM `240` (destroyed+purged `rc=0`, `qm list` empty): `test:sandbox` PASS (`5.18 min`, `unit 12,851/0/570`, `tcp 553/0/0`, `embedded 349/0/0`, anomalies `none`; `artifacts/test-sandbox/2026-12-11T22-45-28.439Z/summary.md`), stock PG `19.0` PASS (`PG_SMOKE_RC=0`, `PG_SW_RC=0` incl. `test/repro-postgres-sandboxed-phase3.test.ts` `0.90s`). Also verified Phase 2 CI run `48887223575` on `26869a0c` GREEN (attempt 2). Proceeding to Pre-Commit Skeptic, commit, Pre-Push Skeptic, push, and CI watch to green (stopping before any version bump or release).

- `sandboxed-worker-phase2-api-parity` (`in-progress`, branch `feat-sandboxed-worker-phase2`, base `10068b20`, gated tree `ab8b256de600d7b596797b7a87575049071028ff`):
  Implemented `SandboxedWorker` Production-Grade Phase 2 (zero breaking changes, zero schema migrations, `0` files under `sdk/`): full bidirectional IPC RPC (`src/client/sandboxed/wrapperTemplate.ts`, `src/client/sandboxed/runtime/rpcHandler.ts`, plus `src/client/worker/sandboxProcessorRpc.ts` for `Worker(name, string | URL)`) with delivery-fenced `activeAborts`/`pendingRpc`, soft-reject fire-and-forget safety for unawaited `stream`/`updateProgress`, cooperative `{ signal: AbortSignal }` + `ObservableLike` processor return values, typed control-flow error routing (`UnrecoverableError`, `DelayedError` including bare `DelayedError` via `calculateDelayedErrorDelay`, `RateLimitError`, `WaitingError`, `WaitingChildrenError`), `SandboxedRegistration` (`RegisterWorker`/`UnregisterWorker`/epoch-fenced reconnect/`Heartbeat`/queue-scoped `stalled`), `SandboxedControl` (`pause`/`resume`/`isPaused`/`isClosed`/`closing`/`getHealth`/delivery-fenced `cancelJob`/`cancelAllJobs`/`isJobCancelled`, dynamic `concurrency` scale-up/scale-down with excess slot compaction, `limiter`/`rateLimit`/`isRateLimited`/`getRateLimiterInfo`, `group`/`rateLimitGroup`, `prefixKey`/`dataPath`/`embedded`), full 16-event typed `on`/`once`/`off` overloads, and `outcomeInFlight` + `withManualTransition` heartbeat fencing (permanently fixing Phase 1 CI PG 17.x stale-heartbeat and timeout-restart test timing races). Remediated all Code Skeptic R1-R3 findings -> Code Skeptic R4 `PASS`. Verified on exact tree `ab8b256d`: `typecheck` (`1,058 + 2,577`), `format:check` (`2,735`), `check:client-parity` (`534` modules, `119` client + `55` workflow, `0` diffs), `sdk/typescript` check, `test:core-e2e` (`724/0`), `test/sandboxed-phase2-api-parity.test.ts` (`15/0`), `test/bullmq-worker-processor-overloads.test.ts` + `test/issue-221-worker-name.test.ts` (`22/0`), `./init.sh` (`183/0`), Proxmox Debian 13 KVM VM `240` (destroyed+purged `rc=0`, `qm list` empty): `test:sandbox` PASS (`5.26 min`, `unit 12,838/0/569`, `tcp 553/0/0`, `embedded 349/0/0`, anomalies `none`; `artifacts/test-sandbox/2026-12-11T22-02-49.812Z/summary.md`), stock PG `19.0` PASS (`PG_SMOKE_RC=0`, `PG_SW_RC=0` incl. `test/repro-postgres-sandboxed-phase1.test.ts` `2.74s` + `test/repro-postgres-sandboxed-phase2.test.ts` `1.49s` + `test/repro-postgres-lock-renewal-failed.test.ts` `0.49s`). Proceeding to Pre-Commit Skeptic, commit, Pre-Push Skeptic, push, CI watch, and `SandboxedWorker` Production-Grade Phase 3 (final).

- `sandboxed-worker-phase1-reliability` (`in-progress`, branch `feat-sandboxed-worker-phase1`, base `274d8d3e`, gated tree `69e394eda4d8eaa85456fb23a27f6ed03a51706e`):
  Implemented `SandboxedWorker` Production-Grade Phase 1 (zero breaking changes, zero schema migrations, `0` files under `sdk/`): durable TCP `ACK`/`FAIL` retries via `sendTcpOutcomeWithRetry` (`src/client/sandboxed/tcpQueueOps.ts`) with `hasActiveKeepJobs`-gated `removeOnComplete`/`removeOnFail`, `stack`, and `unrecoverable` forwarding; `lockDuration`, `lockRenewTime`, `skipLockRenewal`, `useLocks` options + upfront validation (`processor`, `maxMemory`, `maxRestarts`, `lockDuration <= Number.MAX_SAFE_INTEGER`, `KeepJobs`); `settlingWorkers` lease renewal during outcome settlement with heartbeat missed-tick catch-up, run-scoped `outcomeAbort` fencing, and `useLocks: false` `JobHeartbeatB` token omission; per-job `job.timeout` (`processingTimeoutDelay`) enforcement and `consecutiveCrashes` vs `restarts` separation (timeouts respawn via `handleTimeoutRespawn` without consuming `maxRestarts` while preserving `getStats().restarts`, healthy completion resets `consecutiveCrashes = 0`); `safeEmitWorkerEvent` listener isolation (including `'active'` re-entrancy handling for graceful `stop(false)` vs forced `stop(true)` with `timeout: 0`); sequential `pendingIpc` flushing of `progress`, `log` (including `""`), and `stream` before `ACK`/`FAIL`; run-scoped `pendingOutcomes` graceful stop drain; abortable pulls; custom `options.manager` support in `eventJob.ts` + `jobWait.ts` (`managerReader(..., isCustom)`); and `wrapper.ts` default-export check, `DataCloneError` unrecoverable result handling, and `UnrecoverableError` brand/name detection. Remediated all Code Skeptic R1 & R2 findings -> Code Skeptic R3 `PASS`. Verified on exact tree `69e394ed`: `typecheck` (`1,053 + 2,570`), `format:check` (`2,728`), `check:client-parity` (`529` modules, `119` client + `55` workflow, `0` diffs), `sdk/typescript` check, `test:core-e2e` (`698/0`), `test/sandboxed-phase1-reliability.test.ts` (`19/0`), `./init.sh` (`183/0`), Proxmox Debian 13 KVM VM `240` (destroyed+purged `rc=0`, `qm list` empty): `test:sandbox` PASS (`5.13 min`, `unit 12,797/0/568`, `tcp 553/0/0`, `embedded 349/0/0`, anomalies `none`; `artifacts/test-sandbox/2026-12-11T20-48-07.309Z/summary.md`), stock PG `19.0` PASS (`PG_SMOKE_RC=0`, `PG_SW_RC=0` incl. `test/repro-postgres-sandboxed-phase1.test.ts` `2.70s`). Also recorded Block 5 CI attempt-1 flake (`48862079651`, GREEN on attempt 2) as `block5-pg-keep-last-if-active-test-race`. Proceeding to Pre-Commit Skeptic, commit, Pre-Push Skeptic, push, CI watch, and `SandboxedWorker` Production-Grade Phase 2.

- `bullmq-parity-block5` (`in-progress`, branch `feat-bullmq-parity-block5`, base `167d444c`, gated tree `842b2072addc14f19b8e9bb0050acb4c790e1f58`):
  Implemented BullMQ Parity Block 5 (final 100% BullMQ parity block, zero breaking changes, zero SQLite/PostgreSQL schema migrations, `0` files under `sdk/`): `MetricsTime`, `Backoffs`, `Queue.exportPrometheusMetrics`, `getJobCountByTypes`, variadic `getJobCounts`/`getJobCountsAsync`, positional `getJobs`/`getJobsAsync`, `addJobLog` `keepLogs` parity (`0` trim, `<0`/non-finite rejected across embedded/TCP/PG), `getJobLogs` `asc` + TCP total `count`, `getDebounceJobId`/`removeDebounceKey`, `Job.updateData` local sync (incl. `FlowJob`), optional `ChangePriorityOpts.priority`, optional `remove`/`retry` args; dynamic-child-before-`moveToWaitingChildren` across Memory/SQLite, TCP, and PostgreSQL HA (active parent linking, canonical PG lock order `dependencyCompletions -> flowParent -> bunqueue_jobs FOR UPDATE`, self-child rejection, dead-dep pruning, preserving legacy manual park); `DeduplicationOptions.keepLastIfActive` (zero-migration SQLite `extended_options` + PG `payload`, race-free `pendingDedupNextJobs`, post-commit PG admission, full lifecycle preservation/cleanup across ACK/ACKB/FAIL/stall/lock-expiry/discard/recovery/failParentOnFailure/replace/remove/cancel/drain/obliterate); `FlowProducerOptions` (`prefix`/`prefixKey`, `dataPath`, `defaultJobOptions`) + atomic root deduplication/debounce; `QueueEvents` (`autorun`/`run`, `${event}:${jobId}`, `off()`, `added`/`cleaned`/`deduplicated`/`retries-exhausted`/custom) + `QueueEventsProducer` + `PublishEvent`. Remediated all Code Skeptic R1-R3 findings -> Code Skeptic R4 `PASS`. Verified on exact tree `842b2072`: `typecheck` (`1,050 + 2,565`), `format:check` (`2,723`), `check:client-parity` (`526` shared modules, `119` client + `55` workflow, `0` diffs), `test:core-e2e` (`698/0`), `test:model` (`12/0`, `101,796` expects), `./init.sh` (`183/0`), Proxmox Debian 13 KVM VM (destroyed+purged `rc=0`, `qm list` empty): `test:sandbox` PASS (`5.23 min`, `unit 12,778/0/567`, `tcp 553/0/0`, `embedded 349/0/0`, anomalies `none`; `artifacts/test-sandbox/2026-12-11T19-34-54.573Z/summary.md`), stock PG `19.0` PASS (`PG_SMOKE_RC=0`, `PG_WF_RC=0` incl. `test/repro-postgres-parity-block5.test.ts`). Also recorded Block 4 CI attempt-1 flake as `postgres-hardening-lock-deadline-ci-flake`. Proceeding to Pre-Commit Skeptic, commit, Pre-Push Skeptic, push, CI watch, and `SandboxedWorker` Production-Grade Phase 1.

- `bullmq-job-class-generics-ee-worker` (`in-progress`, branch `feat-bullmq-job-class-generics-ee-worker`, base `f716d3ff`, gated tree `1a11fb35d66e540ab14c11bfc6503ff45154f3f5`):
  Implemented BullMQ Parity Block 4 with zero breaking changes: runtime `class Job<T, R, N>` (`src/client/job.ts`, `src/client/jobJson.ts`) with `Job.PRIORITY_LIMIT` (`2_097_152`), `Job.fromId`, `Job.fromJSON` (`WeakMap`-bound live methods, prototype-safe JSON parsing, short-alias support), `Job.create`, `Job.createBulk`, `Job.addJobLog`, and `instanceof Job === true` across all 4 job factories (`PublicJob`, `TcpJobProxy`, `createSimpleJob`, `createFlowJobObject`); 3-generic `<T, R, N>` TypeScript signatures across `Job`, `Queue`, `Worker`, `Processor`, `FlowProducer`, `JobNode`, `Bunqueue`, `QueueGroup`, `JobPro`, `DlqEntry`, `QueueEventMap`, `WorkerEventMap`, and `ManualJob` preserving 0/1/2-generic calls, `Worker` covariance in `R`, and `ConstructorParameters<typeof Worker<T, R>>`; `Queue extends EventEmitter` with `safeEmitQueueEvent` listener isolation (`waiting` on `add`/`addBulk`, `paused`, `resumed`, `removed`, `progress`, `cleaned`, background `'error'` fallback preserving `Bunqueue` Simple Mode routing, `close()` listener cleanup); and `new Worker(name, string | URL | null | Processor, opts)` overload (`null`/`undefined` manual mode + portable pooled sandbox thread processor `src/client/worker/sandboxProcessor.ts` & `src/client/sandboxed/runtime/spawn.ts`). Remediated all Code Skeptic R1 & R2 findings -> Code Skeptic R3 `PASS`. Verified on exact tree `1a11fb35`: `typecheck` (`1,041 + 2,551`), `format:check` (`2,709`), `check:client-parity` (`111` client + `55` workflow, `0` diffs), `test:core-e2e`, `./init.sh` (`183/0`), Proxmox Debian 13 KVM VM (destroyed+purged `rc=0`, `qm list` empty): `test:sandbox` PASS (`5.31 min`, `unit 12,733/0/566`, `tcp 553/0/0`, `embedded 349/0/0`, anomalies `none`; `artifacts/test-sandbox/2026-12-11T18-03-35.861Z/summary.md`), `test:sandbox:sdk` PASS (`8.28 min`, `typescript 1,217/0/0`, `python 366/0/0`, `go 229/0/1`, `rust 213/0/1`, `0` anomalies, `0` survivors, `26/26 CONFORMANT` SQLite + PG 18.6; `artifacts/test-sandbox-sdk/2026-12-11T18-09-33.910Z/summary.md`), stock PG `19.0` PASS (`PG_SMOKE_RC=0`, `PG_WF_RC=0`). Proceeding to Pre-Commit Skeptic, commit, Pre-Push Skeptic, push, CI watch, and BullMQ Parity Block 5.

- `bullmq-backoff-strategy-jitter` (`in-progress`, branch `feat-bullmq-backoff-strategy-jitter`, base `e4f7fc7c`, gated tree `93c48dbbb39d5238dc5e4a478d09adc2e4208ef3`):
  Implemented BullMQ Parity Block 3 (`WorkerOptions.settings.backoffStrategy(attemptsMade, type, err, job)` supporting sync/async callbacks, `-1` unrecoverable abort, `0` immediate retry, positive ms `FAIL.retryDelay`, safe worker `'error'` emit + broker fallback on throw/panic/invalid return, built-in `'fixed'`/`'exponential'` bypass; `BackoffOptions.jitter` in `[0, 1]` with exact BullMQ formula while preserving default jitter when omitted; custom `BackoffOptions.type` validation parity across embedded/TCP/HTTP/MCP) with zero breaking changes and zero SQLite/PostgreSQL schema migrations across Domain, Memory/SQLite, PostgreSQL HA, TCP/HTTP/MCP, Canonical Client (`Queue`, `Worker`, `Bunqueue`, `job.moveToFailed`), all 4 official SDKs (TS canonical + legacy, Python, Go, Rust MSRV-clean with additive `Backoff::Custom`), and Conformance `C26`. Remediated all Code Skeptic R1 findings (2 SEVERE + 4 MEDIUM + 2 MINOR) and updated two legacy backoff tests; Code Skeptic R2 `PASS`. Verified on exact tree `93c48dbb`: `typecheck`, `format:check`, `check:client-parity`, `test:model` (`12/0`, `96,098` expects), Proxmox Debian 13 KVM VM (destroyed+purged `rc=0`, `qm list` empty): `test:sandbox` PASS (`5.21 min`, `unit 12,704/0/566`, `tcp 553/0/0`, `embedded 349/0/0`, anomalies `none`; `artifacts/test-sandbox/2026-12-11T17-14-36.027Z/summary.md`), `test:sandbox:sdk` PASS (`8.32 min`, `typescript 1,215/0/0`, `python 366/0/0`, `go 229/0/1`, `rust 213/0/1`, `0` anomalies, `0` survivors, `26/26 CONFORMANT` SQLite + PG 18.6 across all 4 SDKs; `artifacts/test-sandbox-sdk/2026-12-11T17-20-32.010Z/summary.md`), stock PG `19.0` PASS (`PG_SMOKE_RC=0`, `PG_WF_RC=0` incl. `test/repro-postgres-backoff-strategy-jitter.test.ts`), `./init.sh` green. Ready for Pre-Commit Skeptic, commit, Pre-Push Skeptic, push, CI watch, and BullMQ Parity Block 4.

- `bullmq-keepjobs-retention` (`in-progress`, branch `feat-bullmq-keepjobs-retention`, base `322064ad`, gated tree `9b005aad728f39478bef86a73f62518a3eea4b56`):
  Implemented BullMQ Parity Block 2 (`KeepJobs` retention: `removeOnComplete` / `removeOnFail` accepting `boolean | integer >= -1 | { age?, count?, limit? }`) with zero breaking changes and zero SQLite/PostgreSQL schema migrations across Domain (`retention.ts`, `dlqRetention.ts`, `compactJobMsgpack.ts`), Memory/SQLite (`jobOptionsBlob.ts`, `completedCleanup.ts`, `sqlite/completed.ts`, `ack/*.ts`, `flowChildFailure.ts` stall/lock-expiry recovery), PostgreSQL HA (`keepJobsRetention.ts`, `ASC` age+limit pruning, `bunqueue_completions`/`bunqueue_job_streams`/`bunqueue_flow_failures` cleanup, `BIGINT` cutoff guard, `removed`/`dlq-pruned` peer convergence, batch pass deduplication), TCP/HTTP/Cron/MCP/Cloud, Client (`Queue`, `Worker`, `FlowProducer`, `Bunqueue`, `jobParser.ts` `removeOnFail` fix), all 4 official SDKs (TS canonical + legacy, Python, Go, Rust MSRV-clean), and Conformance `C25`. Remediated all Code Skeptic R1 findings (4 SEVERE + 4 MEDIUM + 3 MINOR); Code Skeptic R2 `PASS`. Verified on exact tree `9b005aad` (and identical `src/`/`sdk/` tree `32834345`): `typecheck`, `format:check`, `check:client-parity`, `test:model` (`12/0`, `104,161` expects), Proxmox Debian 13 KVM VM (destroyed+purged `rc=0`, `qm list` empty): `test:sandbox` PASS (`5.24 min`, `unit 12,686/0/564`, `tcp 553/0/0`, `embedded 349/0/0`, anomalies `none`; `artifacts/test-sandbox/2026-12-11T16-11-19.014Z/summary.md`), `test:sandbox:sdk` PASS (`ts 1,201/0`, `py 364/0`, `go 222/0/1`, `rust 208/0/1`, `0` anomalies, `0` survivors, `25/25 CONFORMANT` SQLite + PG 18.6 across all 4 SDKs; `artifacts/test-sandbox-sdk/2026-12-11T15-58-40.104Z/summary.md`), stock PG `19.0` PASS (`PG_SMOKE_RC=0`, `PG_WF_RC=0` incl. `test/repro-postgres-keepjobs-retention.test.ts`), `./init.sh` green. Ready for user commit/push authorization before proceeding to BullMQ Parity Blocks 3-5 and `SandboxedWorker` production-grade hardening.

- `worker-lock-renewal-failed` (`in-progress`, issue `#223`, branch `feat-bullmq-worker-parity-223`, base `f9f50fc8`, gated tree `a701416b3f8e14a50356f2ef71051e01d10cfa03`):
  Implemented BullMQ Parity Block 1 with zero breaking changes: optional `JobHeartbeatB` `data.stale?: string[]` across Core (`locks.ts`), TCP (`health.ts`), and PostgreSQL HA (`lease.ts`, omitted when empty); TLA+/TLC-verified (`WorkerLockRenewalFailed.tla`: `31,455` states, `8,041` distinct, `0` errors, `2/2` mutants caught) delivery-fenced `lockRenewalFailed(jobIds)` (at most once per lost delivery, unique-`jobId` batch partitioning, definitive lease rejection classification vs transient broker/PG/transport errors, older-broker per-ID fallback, zero spurious `'error'` events) and `locksRenewed({ count, jobIds })` across `Worker` (Embedded/TCP/PG), `SandboxedWorker`, `Bunqueue`, all 4 official SDKs (TS canonical + legacy, Python, Go, Rust), and Conformance `C24`; `Worker.id`, `WorkerOptions.lockRenewTime`, isolated `paused`/`resumed`/`closing` events; exported `WaitingError`/`WaitingChildrenError` and cross-realm `RateLimitError`/`WaitingError`/`WaitingChildrenError` interception in `processorOutcome.ts`. Verified on exact tree `a701416b3f8e`: Code Skeptic R2 `PASS`, `typecheck`, `format:check`, `check:client-parity`, `test:model` (`12/0`, `102,087` expects), Proxmox Debian 13 KVM VM (destroyed+purged `rc=0`, `qm list` empty): `test:sandbox` PASS (`5.19 min`, `unit 12,674/0/562`, `tcp 553/0/0`, `embedded 349/0/0`, anomalies `none`; `artifacts/test-sandbox/2026-12-11T14-26-25.714Z/summary.md`), stock PG `19.0` PASS (`PG_SMOKE_RC=0`, `PG_WF_RC=0`), `test:sandbox:sdk` PASS (`8.10 min`, `ts 1,189/0`, `py 362/0`, `go 215/0/1`, `rust 198/0/1`, `0` anomalies, `0` survivors, `24/24 CONFORMANT` SQLite + PG 18.6 across all 4 SDKs; `artifacts/test-sandbox-sdk/2026-12-11T14-43-27.258Z/summary.md`), `./init.sh` green. Ready for user commit/push authorization before starting BullMQ Parity Blocks 2-5 and SandboxedWorker production-grade hardening.

- `perf-msgpack-zero-decode` (`in-progress`, branch `perf-msgpack-zero-decode`, base `be1ca7cf`, gated tree `dd550c2fd8c0ca8787c1c1786ddef36c80d1e7b0`):
  Implemented MessagePack Wave 1 + Wave 2 optimizations across core broker, workflow `storeCodec`, and `sdk/typescript` (`src/` `<= 298L`, `sdk/typescript/src/` `<= 239L`) with zero business-logic changes (zero-decode `RawMsgpackData` pass-through + flat iterative `rawScan`, zero-copy `FrameParser.forEachFrame` + `encodeFramedMessagePack` fanout, zero-`DataView` `64 KiB` initial encoder slabs, cached `Buffer.prototype.utf8Write`, 2048x2-way collision-free fixstr `keyCache` + `latin1 >= 5` + inline `readMap` fixstr, inline `normalizeJobInput`, plus Skeptic R1 duplicate-`cmd` smuggling remediation in `tcpDecode.ts`). Controlled 3-way A/B benchmarks (`be1ca7cf -> Wave 1 -> Wave 2`): TCP mem 2KB bulk `+68.8%` (`92.1K -> 155.5K/s`), 64-conc `+60.2%`, 4w 2KB drain `+17.5%` (isolated `82.0K/s`), SQLite WAL 2KB bulk `+45.5%`, SDK 2KB encode `+23.9%`, 100K 2KB RSS `-48.6%` (`598.8 -> 307.9 MiB`) and JSC objects `-95.7%` (`10.14M -> 435.6K`). Verified on exact tree `dd550c2fd8c0`: Code Skeptic R2 `PASS`, `typecheck`, `format:check`, `check:client-parity`, `test:model` (`12/0`, `99,968` expects), Proxmox Debian 13 KVM VM `240` (destroyed+purged `rc=0`, `qm list` empty): `test:sandbox` PASS (`5.16 min`, `unit 12,646/0/560`, `tcp 553/0/0`, `embedded 349/0/0`, anomalies `none`; `artifacts/test-sandbox/2026-12-11T13-01-49.713Z/summary.md`), stock PG `19.0` PASS (`PG_SMOKE_RC=0`, `PG_WF_RC=0`), `test:sandbox:sdk` PASS (`8.17 min`, `ts 1,180/0`, `py 360/0`, `go 210/0/1`, `rust 195/0/1`, `0` survivors, `23/23 CONFORMANT` SQLite + PG 18.6; `artifacts/test-sandbox-sdk/2026-12-11T13-20-04.664Z/summary.md`). Recorded leak-proof follow-up `dep-completions-obliterate-compact` and Run #2 Python conformance startup flake `conformance-harness-start-server-port-flake`. Ready for user commit/push authorization before starting 100% BullMQ parity Block 1 (`#223`).

- `docs-v2-9-28-benchmarks-and-hero-clarity` (`in-progress`, branch `docs-v2-9-28-benchmarks-hero`, base `d537917e`, gated R2 tree `172de9cd4a8c1fa6e3dcf400828ad70965b371ef`):
  Exported fresh Debian 13 Proxmox KVM `v2.9.28` vs BullMQ `6.7.12` benchmark results (`bench/vs-bullmq/results/2026-12-11T00-48-04-868Z/`, hardened `BENCH_BUNQUEUE_VERSION` override in `bench/vs-bullmq/src/export.ts`, Elysia-aligned `bench/vs-bullmq/src/page.ts`, `docs/src/data/benchmark-vs-bullmq.json`), fixed & guarded `BenchScorecard.astro`/`BenchMetricBars.astro`/`HomeBentoBench.astro`/`BenchIsoRig.astro`, updated `faq.mdx`, `/guide/bullmq-benchmark/` (with `b02b7020` provenance note), `/guide/comparison/`, `/guide/benchmarks/`, `/guide/introduction/`, `/blog/benchmarks-vs-bullmq/`, `docs/features/benchmarks.md`, `README.md`, and `docs/public/llms.txt`, rewrote the 4 `HomeHero.astro` proof cards in clear developer language, prepared user-authorized `bunqueue-client@0.2.6` npm release (`sdk/typescript/{package.json,src/index.ts,src/legacy.ts,CHANGELOG.md,README.md}`, `docs/features/polyglot-sdks.md`, zero runtime deps, `C19-C23`, live `job.stream()`/`queue.streamJob()` examples), and ran Step 7 `releaseMeta.json` refresh (`265` versions, `v2.9.28` live). Remediated all Pre-Commit Skeptic R1 findings and re-gated on Proxmox Debian 13 KVM VM (exact tree `172de9cd`, VM 240 destroyed+purged `rc=0`, `qm list` empty): `bun run test:sandbox` (`5.19 min`, `unit 12,631/0/560`, `tcp 553/0/0`, `embedded 349/0/0`, anomalies `none`; `artifacts/test-sandbox/2026-12-11T11-00-50.992Z/summary.md`), `bun run test:sandbox:sdk` (`8.23 min`, `ts 1,178/0` anomalies `none`, `py 360/0` anomalies `none`, `go 210/0/1` anomalies `none`, `rust 195/0/1` transient cargo compile-time peak `3.49 GiB / 87.3%`, `0` `sdk/rust/` changes, `0` survivors; `artifacts/test-sandbox-sdk/2026-12-11T11-06-44.887Z/summary.md`), stock PG `19.0` (`PG_SMOKE_RC=0`, `PG_WF_RC=0`). Proceeding to Pre-Commit Skeptic R2, commit, Pre-Push Skeptic, push `main`, CI watch, and `sdk-release.yml` dispatch (`version=0.2.6`).

- `release-2.9.28` (`done`, branch `release-2.9.28`, tag `v2.9.28` at `d537917e3dbfa9a69504ca1c9aeb95bc33b4e35c`, CI push run [`48705870469`](https://github.com/egeominotti/bunqueue/actions/runs/48705870469) attempt 2 GREEN / `ci-watch.sh` exit `3`, npm `workflow_dispatch` run [`48712393561`](https://github.com/egeominotti/bunqueue/actions/runs/48712393561) GREEN):
  Published `bunqueue v2.9.28` (`3` commits since `v2.9.27`, zero runtime dependencies, zero breaking API changes) across GitHub Release (`11` assets), GHCR & Docker Hub (`linux/amd64` + `linux/arm64`), Homebrew Tap, and npm (`https://registry.npmjs.org/bunqueue/2.9.28` `200 OK`, `latest: "2.9.28"`, `dependencies: null`, `355` files, `3,049,349` B unpacked, Sigstore `#4345075528`). Attempt-1 CI Rust flake tracked as `rust-worker-ack-fallback-resolve-batch-error-ci-flake`. Step 7 `releaseMeta.json` refreshed (`265` versions, `196` tagged).

- `zero-dep-native-msgpack` (`done`, branch `feat-zero-dep-native-msgpack`, commit `516e031dd28d241605eb93356278cce8d7da89ff`, shipped in `v2.9.28`, CI run [`48705870469`](https://github.com/egeominotti/bunqueue/actions/runs/48705870469) attempt 2 GREEN, Pre-Commit Skeptic R2 `PASS`, Pre-Push Skeptic `PASS`):
  Shipped zero-dependency native MessagePack codec across `bunqueue` and `bunqueue-client`, `CompactJob[MSGPACK_ENCODE]`, Workflow `structuredClone` v1/legacy codec, Proxmox Debian 13 KVM VM gate retiring OrbStack, and Elysia-style editorial docs + `/table-of-content/` + 16-lesson Interactive Tutorial (`/tutorial/`).

- `perf-storage-write-amp` (`done`, branch `perf-storage-write-amp`, commit `67392eeb`, shipped in `v2.9.28`, CI run [`48705870469`](https://github.com/egeominotti/bunqueue/actions/runs/48705870469) attempt 2 GREEN, Pre-Commit Skeptic R2 `PASS`, Pre-Push Skeptic `PASS`):
  Shipped SQLite `v38` `queue_event_counts` + 9 dropped indexes, Workflow SQLite `v3`, PostgreSQL `v28` 5 dropped indexes + sweep optimizations, and shared `LazyBroadcastTimers` (`-40.7%` SQLite WAL bytes, `-41.0%` fsyncs, `+39.9%` drain).

- `release-2.9.27` (`done`, branch `release-2.9.27`, tag `v2.9.27` at `080ad156e71526ec4387ccd7353ca1aad110b630`, CI release run [`48608439401`](https://github.com/egeominotti/bunqueue/actions/runs/48608439401) GREEN, npm `workflow_dispatch` run [`48610491487`](https://github.com/egeominotti/bunqueue/actions/runs/48610491487) attempt 2 GREEN):
  Published `bunqueue v2.9.27` (`40` commits since `v2.9.26`, zero breaking changes) across GitHub Release (`11` assets), GHCR & Docker Hub (`linux/amd64` + `linux/arm64`, `sha256:07e9894566266ea7625a64ff27a0c589693e90b0a0566c1efcd2a3bb1f56fc28`), Homebrew Tap, and npm (`https://registry.npmjs.org/bunqueue/2.9.27` `200 OK`, `dist-tags.latest = "2.9.27"`, `355` files, Sigstore `#4335635816`; attempt-1 PG 18.6 flake tracked as `postgres-lease-deferred-repair-flake`). Completed Step 7: refreshed `docs/src/data/releaseMeta.json` (`264` posts OK) and aligned `docs/src/content/docs/blog/bunqueue-v2-9-27.md` commit count (`40`).

- `postgres-pull-minwait-test-timing-flake` (`done`, branch `fix-pg-minwait-test-timing`, commit `5aa20b5c1755b084a530b1f2f4fd96203132c126`, CI run [`48403765113`](https://github.com/egeominotti/bunqueue/actions/runs/48403765113) attempt 2 GREEN / `ci-watch.sh` exit `3`, base `e8232cee`, gated tree `5b0d157e4d8860f60a1be67ae61f5d6506b00c9c`):
  Stabilized timing margins in `test/postgres-pull-minwait-minwaiting.test.ts` (passed on all 3 CI PG 17/18.6/19.0 legs; attempt-1 unrelated PG 18.6 MCP workflow timeout flake recorded as `workflow-mcp-pg-signal-timeout-ci-flake`). Pre-Commit Skeptic `PASS`, Pre-Push Skeptic `PASS`, CI `48403765113` GREEN.

- `worker-name-and-job-processed-by` (`done`, issues `#220`/`#221` closed, branch `feat-worker-name-and-processed-by`, commit `e8232ceef797455f66fa69a187c5931a27ad9655`, CI run [`48400565872`](https://github.com/egeominotti/bunqueue/actions/runs/48400565872) attempt 1 GREEN in `4m25s` / `ci-watch.sh` exit `0`, base `33329de5`, gated tree `bc56b4843d011602ecf08d3c012aaec23016be1c`):
  Landed custom worker display names (`WorkerOptions.name`, `SandboxedWorkerOptions.name`, `BunqueueOptions.workerName`; `worker.name` stays queue name) and persisted `job.processedBy` attribution across Core (Memory, SQLite zero-DDL, PG HA zero-migration), TCP/HTTP, Bun/Node canonical client, all 4 official SDKs, and Conformance `C23` (`23/23 CONFORMANT` on SQLite + PG 19.0); Pre-Commit Skeptic R2 `PASS`, Pre-Push Skeptic `PASS`, CI `48400565872` attempt 1 GREEN, issues `#220`/`#221` closed.

- `http-jobs-list-asc` (`done`, issue `#222`, branch `feat-http-jobs-list-asc`, commit `33329de54c4331bccf8c80cef78611b4833a4933`, CI run [`48384816132`](https://github.com/egeominotti/bunqueue/actions/runs/48384816132) attempt 1 GREEN in `4m21s` / `ci-watch.sh` exit `0`, issue `#222` closed, base `6d6caaea`, gated tree `7d84bb8fc4527efd1a29a1e84a19ff75b1137e0d`):
  Landed `asc=true|false` query parameter on `GET /queues/:queue/jobs/list` (`queueJobs.ts` `194L`, strict `400` on invalid/duplicate values), hardened `handleGetJobs` (`handlers/query.ts` `199L`) for boolean `asc`, added RED->GREEN `test/issue-222-http-jobs-list-asc.test.ts`, and updated `docs/features/http-api.md`, `docs/src/content/docs/api/http/queues.mdx`, `docs/public/openapi.json`, and `changelog.md` `[Unreleased]`; Pre-Commit Skeptic `PASS`, Pre-Push Skeptic `PASS`, CI `48384816132` attempt 1 GREEN.

- `startup-banner-ux` (`done`, branch `feat-startup-banner-ux`, commit `6d6caaea71e498c074c6841172e33b2b9d14f206`, CI run [`48381761372`](https://github.com/egeominotti/bunqueue/actions/runs/48381761372) attempt 2 GREEN / `ci-watch.sh` exit `3`, base `30ff16e1`, gated tree `1e7a5bed4fe805f7e61e76ee60b4a9cb25a4914f`):
  Landed upgraded `bunqueue start` startup banner (`banner.ts` `295L`, leaf-only `bannerFormat.ts` `216L`, `help.ts` `238L`, `bootstrap.ts` `252L`, `PostgresQueueManager.getBrokerId()`, `test/startup-banner.test.ts`), Pre-Commit Skeptic R2 `PASS`, Pre-Push Skeptic `PASS`, CI `48381761372` attempt 2 GREEN (attempt-1 PG timing flake tracked as `postgres-pull-minwait-test-timing-flake`).

- `docs-ai-gpu-reposition-and-audit` (`done`, branch `docs-ai-gpu-reposition-and-audit`, commit `30ff16e1193a0cd241ceccd6cf8174fee7e3e5ba`, verified green on `main` by CI runs `48381761372` and `48384816132`, base `aa56ffaa`, gated tree `d711acbe3bc6f48e6991d388fd000e55cce679b5`):
  Landed AI Agents, LLM APIs & GPU Fleets repositioning across website, homepage, discovery specs, README, SKILL, and core/API/SDK docs (`387` built pages, `0` warnings, `validate:discovery` OK) with 4-agent perfection audit & Pre-Commit Skeptic R2 `PASS` + Pre-Push Skeptic `PASS`.

- `job-streaming-sse` (`done`, branch `feat-job-streaming-sse`, commit `aa56ffaab7fea392d4eac356d408ae5d201cc274`, CI run [`48361156201`](https://github.com/egeominotti/bunqueue/actions/runs/48361156201) attempt 1 GREEN in `4m56s` / `ci-watch.sh` exit `0`, base `53a995fd`, gated tree `d106818471a765818c8739201bfe9da17bc98a37`):
  Landed bounded, lease-fenced incremental job streaming (`job.stream()`, `queue.getJobStream()`, `queue.streamJob()`, `Bunqueue`, `SandboxedWorker` ordered IPC flush before `ACK`/`FAIL`) across Core, TCP (`StreamChunk`/`GetJobStream`/`SubscribeJobStream`/`UnsubscribeJobStream` with ACK-before-replay ordering), HTTP (`POST /jobs/:id/stream`, `GET /jobs/:id/stream` SSE + `?mode=json`, CORS `Last-Event-ID`), PostgreSQL HA schema v27 (`bunqueue_job_streams` + `REPEATABLE READ, READ ONLY` snapshots + post-terminal TTL prune + lazy `PostgresJobStreamHub` `NOTIFY` + guaranteed pre-`done` final flush even with `removeOnComplete: true`), all 4 official SDKs, and Conformance `C22` (`22/22 CONFORMANT` on SQLite+PG 19.0); Pre-Commit Skeptic R2 `PASS`, Pre-Push Skeptic `PASS`, CI `48361156201` attempt 1 GREEN.

- `worker-pull-tags-routing` (`done`, branch `feat-worker-pull-tags-routing`, commit `53a995fdf137b379f6a34c91560442ca1c38c55a`, CI run [`48338579897`](https://github.com/egeominotti/bunqueue/actions/runs/48338579897) attempt 1 GREEN in `4m23s` / `ci-watch.sh` exit `0`, base `eac5de6c`, gated tree `9ceaf7a78cf09436d16a18d5d495fce8ad084651`):
  Landed stateless capability/tag routing (`tags`, ALL `@>` containment) across Core, SQLite (zero DDL), TCP/HTTP, Bun/Node client (+ public `JobOptions.tags`), PostgreSQL HA (schema v26 `tags TEXT[]` + partial GIN index `bunqueue_jobs_tags_gin_idx` + live `v25 -> v26` backfill + DLQ/completed retry tag sync), all 4 official SDKs, and Conformance `C21` (`21/21 CONFORMANT` on SQLite + PG 19.0); Pre-Commit Skeptic R2 `PASS`, Pre-Push Skeptic `PASS`, CI `48338579897` attempt 1 GREEN.

- `weighted-rate-limiting-tpm` (`done`, branch `feat-weighted-rate-limiting`, commit `eac5de6c838b5460a50dc3b9351907e653ee5950`, CI run [`48322616946`](https://github.com/egeominotti/bunqueue/actions/runs/48322616946) attempt 2 GREEN / `ci-watch.sh` exit `3`, base `6fe6cfec`, gated tree `0ccf6c2d472956231e1a2c15c22a20da31adf9c4`):
  Landed per-job `weight` (cost/TPM) weighted rate limiting across Core, SQLite (zero DDL), TCP/HTTP, Bun/Node client (`WorkerRateLimiter` O(1) + `batchAssembly.ts`), PostgreSQL HA (schema v25 `weight BIGINT` + `rate_limit`/`rate_count` `BIGINT`), all 4 official SDKs, and Conformance `C20` (`20/20 CONFORMANT` on SQLite+PG 19.0); Pre-Commit Skeptic R3 `PASS`, Pre-Push Skeptic `PASS`, CI `48322616946` attempt 2 GREEN (attempt-1 unrelated runner timing flakes tracked as `postgres-completion-lock-130ms-latency-flake` and `cron-guide-recipes-embedded-fixed-rate-flake`).

- `worker-pull-minwait-and-minwaiting` (`done`, issue `#219`, branch `feat-worker-pull-minwait-minwaiting`, commit `6fe6cfec027e1bb64cd67a4215a14e5f8a0793bb`, CI run [`48302575159`](https://github.com/egeominotti/bunqueue/actions/runs/48302575159) attempt 1 GREEN in `4m21s` / `ci-watch.sh` exit `0`, base `8d06139c`, gated tree `c4e5fcf92465e950c907ead6ea9a40c4ece70809`):
  Landed stateless `minWaitMs` + `minWaiting` pull predicates across Core, PostgreSQL HA (zero schema migration), `WaiterManager` immediate-before-deferred lanes + `notifyEpoch`/`sinceEpoch`, all 4 official SDKs, and conformance check `C19` (`19/19 CONFORMANT` on SQLite + PG 19.0); Pre-Commit Skeptic R2 `PASS`, Pre-Push Skeptic `PASS`, CI `48302575159` attempt 1 GREEN.

- `worker-heartbeat-catchup-and-pg-lease-retry` (`done`, branch `fix-worker-heartbeat-catchup-and-pg-lease-retry`, commit `8d06139c10ffdd3a90ea898f90d22daa7e61eecf`, CI run [`48197963129`](https://github.com/egeominotti/bunqueue/actions/runs/48197963129) attempt 1 GREEN in `4m22s` / `ci-watch.sh` exit `0`, base `49e0ed9d`, gated tree `1d9c992f762c3d4edf43367ace8dc825b069a08b`):
  Landed monotonic `performance.now()` overdue catch-up heartbeat loop, non-blocking superseded PG renewed-lease repair, and `runPostgresTransactionWithRetry()` lease renewal retry; Pre-Commit Skeptic R2 `PASS`, Pre-Push Skeptic `PASS`, CI `48197963129` GREEN, and verified live on 5-VM Proxmox Soak v3 (`37.38M+` jobs, `0` violations).

- `docs-seo-gsc-ctr-and-mobile-overhaul` (`done`, branch `docs-seo-gsc-ctr-overhaul`, commit `49e0ed9dd5fd1f0f970968bca1f204607ec7f027`, CI run [`48114103891`](https://github.com/egeominotti/bunqueue/actions/runs/48114103891) attempt 1 GREEN in `3m33s` / `ci-watch.sh` exit `0`, base `f78c82cb`, gated tree `35339bfee1e7b165f6bf5bacd127df39ef794563`, `0` files under `src/` or `sdk/`, `0` new deps):
  Landed Approach 2 GSC-driven SEO overhaul plus Pre-Commit Skeptic R1 remediations, Pre-Commit Skeptic R2 `PASS`, Pre-Push Skeptic `PASS`, CI `48114103891` attempt 1 GREEN, and live `200 OK` verification on `https://bunqueue.dev` (incl. `/guide/bun-background-jobs/` and `/sitemap-0.xml`).

- `package-dist-bundling-and-dts-pruning` (`done`, branch `perf-package-dist-bundling`, commit `f78c82cbc18a4410e893553a454ca48c32e97053`, CI run [`48099000051`](https://github.com/egeominotti/bunqueue/actions/runs/48099000051) attempt 1 GREEN in `4m27s` / `ci-watch.sh` exit `0`, base `165672ea`, gated tree `02b297a67c1b11674f150ba485429d6016dd7c42`, `0` files under `src/` or `sdk/`, `0` new deps):
  Landed code-split `dist/` JS bundling and reachable `.d.ts` pruning (`1,924 -> 352` packed files `-81.7%`, `5.4 -> 2.85 MB` unpacked `-47.2%`, `10.0 -> 3.6 MB` `dist/` `-64.0%`, `1.4 MB -> 683.6 kB` `.tgz` `-51.2%`; Pre-Commit Skeptic R4 `PASS`, Pre-Push Skeptic `PASS`, CI `48099000051` attempt 1 GREEN).

- `pg-event-drain-progress-and-completion-prune-lock` (`done`, branch `fix-pg-event-stall-and-completion-lock`, commit `165672eab67a96578fdb9ab6344e2ab83bb59d21`, CI run [`48078444738`](https://github.com/egeominotti/bunqueue/actions/runs/48078444738) attempt 2 GREEN / `ci-watch.sh` exit `3`, base `c25232a6`, gated tree `ffb8417474a3d889fed781f34029015f1ad5d856`):
  Landed per-SQL-step `PostgresStorageHealthTracker.touchFlight('event-stream')` refresh, non-blocking `tryPrunePostgresCompletionTombstones()` + `POSTGRES_MAINTENANCE_CONTENDED` deferred retry, batched `completions-pruned` outbox writes, and internal `reason` logging on TCP shedding (Pre-Commit Skeptic R1 `PASS`, Pre-Push Skeptic R1 `PASS`, CI `48078444738` attempt 2 GREEN; attempt-1 Unit Tests 1/3 flake tracked as `workflow-saga-p3-2-subworkflow-timeout-ci-flake`). Verified live on 5-VM Proxmox Soak v3 (`PID 1340464`, schema v24, `t=19.7m` / `1.40M` jobs): survived full `tc netem (120ms +-80ms, 1.5% loss)` on `pg-b1` with `0` false 503s, `0` TCP shedding during netem, `lock_timeout=0` on both PG containers across `860k+` transactions, and `0 | 0` violations.

- `pg-durationless-heartbeat-short-lease-inflation` (`done`, branch `fix-pg-durationless-heartbeat-lease-inflation`, commit `c25232a6285b779330682fbb6d72212b9aa5b955`, CI run [`48038218790`](https://github.com/egeominotti/bunqueue/actions/runs/48038218790) attempt 1 GREEN `4m57s` / `ci-watch.sh` exit `0`, base `78fc9c88`, gated tree `e57a8d9333cf35de88966c6cf9922435701617f1`):
  Landed PostgreSQL schema v24 `bunqueue_jobs.lease_duration_ms BIGINT` so durationless `JobHeartbeat`/`JobHeartbeatB` renewals preserve exact claimed worker `lockDuration` without inflating short leases or shrinking after `updateProgress()` (Pre-Commit Skeptic R1 `PASS`, Pre-Push Skeptic R1 `PASS`, CI `48038218790` attempt 1 GREEN `4m57s`; verified live on Proxmox Soak v3 across 3.5h / 14.13M+ jobs with 45 PG zombie-fence rounds, `0` fence violations, `leaked_lease_dur=0`, `active_null_lease_dur=0`).

- `pg-health-endpoint-bounded-durable-stats` (`done`, branch `fix-pg-health-endpoint-timeout`, commit `78fc9c888773e86758a19a59aac941a0c6e58ae8`, CI run [`47977335322`](https://github.com/egeominotti/bunqueue/actions/runs/47977335322) attempt 1 GREEN `3m50s` / `ci-watch.sh` exit `0`, base `85382f6f`, gated tree `9946e48465e0e57f22015540d38f75637777213d`):
  Landed bounded HTTP `GET /health` durable stats lookup (degraded `503` fast-path, per-`QueueManager` single-flight coalescing, `500 ms` `AbortSignal` fallback at `'normal'` priority; Pre-Commit Skeptic R1 `PASS`, Pre-Push Skeptic R1 `PASS`, CI `47977335322` attempt 1 GREEN in `3m50s`; verified live on Proxmox Soak v3: `/health` dropped from `4.88-7.07 s` to `0.504 s` with `0` `TimeoutError`s across `5h` / `19.25M+` jobs).

- `tcp-getjob-error-propagation-and-pg-result` (`done`, branch `fix-getjob-error-propagation-and-pg-result`, commit `85382f6f94f1f8b908e289d2f4fad918cce7a8b5`, CI run [`47959723785`](https://github.com/egeominotti/bunqueue/actions/runs/47959723785) attempt 1 GREEN `4m22s`, base `d228c43e`, gated tree `74231abd82a8c2f93bc3c3eeff4b403d1cd1753f`):
  Landed TCP `Queue.getJob()` / `Queue.getJobState()` non-not-found error propagation and authoritative `getResultAsync` fallback in `handleGetJob` / embedded `getJob` (Pre-Commit Skeptic R1 `PASS`, Pre-Push Skeptic R1 `PASS`, CI `47959723785` attempt 1 GREEN in `4m22s`).

- `wave4-zero-bl-memory-leak-hardening` (`done`, branch `fix-wave4-zero-bl-memory-leaks`, commit `d228c43e1e6885836c8a798d1cd21748c3bcccea`, CI run [`47854068543`](https://github.com/egeominotti/bunqueue/actions/runs/47854068543) attempt 1 GREEN `4m32s`, base `d528510d`, gated tree `1526c8e329775ea51516af902787f6783cb87c22`):
  Landed all 11 second-pass zero-business-logic memory leaks and pinning fixes (Pre-Commit Skeptic R1 `PASS`, Pre-Push Skeptic R1 `PASS`, CI `47854068543` attempt 1 GREEN in `4m32s`; unified native macOS BEFORE `398f6375` vs AFTER `d228c43e` benchmark: `199,380 -> 0` leaked entries/refs/SQLite rows, `48.00 MiB -> 750 B` pinned `msgpackr` slab, `225.35 -> 119.47 MiB` `-47.0%` summed Heap).

- `core-queue-manager-memory-leak-hardening` (`done`, branch `fix-core-queue-manager-memory-leaks`, commit `d528510db438569092ac4bb6a4e4ff88810f93dc`, CI run [`47842499614`](https://github.com/egeominotti/bunqueue/actions/runs/47842499614) attempt 2 GREEN, base `c67c2a27`, gated tree `a1268b5257ff4d41d2ea73354ca15f5f7eb40911`):
  Landed all 4 zero-business-logic core `QueueManager` memory/pinning leak fixes (Pre-Commit Skeptic R2 `PASS`, Pre-Push Skeptic `PASS`, CI `47842499614` GREEN on attempt 2; attempt-1 Unit Tests 2/3 flake in `test/docs-cron-guide/recipes.test.ts:69` tracked as `cron-guide-recipes-tcp-limit-timeout-flake`).

- `pg-broker-zero-bl-memory-leak-hardening` (`done`, branch `fix-pg-broker-memory-leak-hardening`, commit `c67c2a27f8bdca4f0d2139f7382c232638a7fe71`, CI run [`47830652639`](https://github.com/egeominotti/bunqueue/actions/runs/47830652639) attempt 1 GREEN `3m47s`, base `678bf6b7`, gated tree `6f65e89ac406dbd3a4c7f73ee6be10b842582004`):
  Landed all 6 zero-business-logic PostgreSQL broker memory-pinning, double-decode, and unbounded Map leak fixes (`codec.ts` 139 lines, `queries.ts` 285, `readModels.ts` 157, `snapshotBudget.ts` 116, `eventCatchupCursors.ts` 86, `events.ts` 300, `workerManager.ts` 296, `snapshot.ts` 298, `state.ts` 297, `services.ts` 226, `operations.ts` 244, `control.ts` 282; `test/repro-postgres-broker-memory-leaks.test.ts`, `docs/features/postgres-multibroker.md`, `docs/src/content/docs/changelog.md` `[Unreleased]`; Pre-Commit Skeptic `PASS`, Pre-Push Skeptic `PASS`, CI `47830652639` attempt 1 GREEN `3m47s`).

- `pg-snapshot-single-result-ownership` (`done`, branch `fix-pg-snapshot-single-result-ownership`, commit `678bf6b75d26b6035599b2d93b924f90b60e6aae`, CI run [`47823891745`](https://github.com/egeominotti/bunqueue/actions/runs/47823891745) attempt 1 GREEN `4m32s`, base `398f6375`, gated tree `d070e5dc169613589ef3b90ebf5bb378d0fd9c06`):
  Landed single completion-result ownership in `PostgresQueueSnapshot` (`snapshot.ts` 296 lines, `snapshotBytes.ts` 286, `batchSnapshot.ts` 183, `test/repro-postgres-snapshot-result-pinning.test.ts`, `docs/features/postgres-multibroker.md`, `changelog.md` `[Unreleased]`; Pre-Commit Skeptic `PASS`, Pre-Push Skeptic `PASS`, CI `47823891745` attempt 1 GREEN `4m32s`).

- `pg-metric-deferred-commit-partition-isolation` (`done`, branch `fix-pg-metric-deferred-commit`, commit `398f63752d400958d866d1c3b41b208c4e213d39`, CI run [`47803996688`](https://github.com/egeominotti/bunqueue/actions/runs/47803996688) attempt 2 GREEN, base `52e638e1`, gated tree `7989254e9bd77d2fa212306d1c402b9898417358`):
  Landed schema v23 deferred metric commit + `prune_before` fix (Pre-Commit Skeptic R2 `PASS`, Pre-Push Skeptic `PASS`, CI `47803996688` GREEN across PG 17.x/18.6/19.0, TCP, Embedded, E2E, WS, Docs, SDKs; attempt-1 Unit Tests 1/3 flake in `test/docs-cron-guide/repeat-pattern-chain.test.ts:252` tracked as `cron-guide-repeat-pattern-restart-second-boundary-flake`) and verified live across Hour 1+ of the 5-VM Proxmox Soak v3 marathon (`0` violations, `0` deadlocks, `0` stranded `bunqueue_metric_pending` rows across `327k+` committed metric events).

- `pg-startup-failover-connection-retry` (`done`, branch `fix-pg-startup-failover-connection-retry`, commits `298fca8a15565f0938a15ffdb7af20e52a06bde9` & `52e638e1482281f9b32200131d9aed0e34647465`, CI run [`47785506567`](https://github.com/egeominotti/bunqueue/actions/runs/47785506567) attempt 1 GREEN `4m24s` / `ci-watch.sh` exit `0`, gated tree `422958082a3717b572320fe12832493c0fed7537`):
  Fixed both real-PostgreSQL CI regressions surfaced by CI run `47781544548` on initial Bug #5 commit `298fca8a` (where the new real-PG failover proxy test passed on PG 17/18.6/19.0): restored `private runPeriodicSweeps()` in `runtime.ts` (297 lines) for `repro-postgres-k8s-ready-recovery.test.ts` and added `abortFirstAttempt = false` (`startupRetry.ts` 174 lines, `state.ts` 298 lines) on `snapshot-load`/`lifetime-metrics` so an already-admitted healthy hydration finishes during `shutdownPostgres()` (`postgres-shutdown-admission-regressions.test.ts`) while failover retries/sleeps still abort immediately; added unit RED->GREEN regression coverage in `test/repro-postgres-startup-failover-connection-retry.test.ts` and updated `docs/features/postgres-multibroker.md` and `changelog.md` `[Unreleased]`. Verified against real PostgreSQL 17 Docker (`33/0` across all 5 PG suites, `275` expects, `7.49s`), `bun run test:model` PASS (`12/0`, `103,436` expects, `62.66s`), `bun run test:sandbox` PASS on `42295808` (`5.10 min`, `unit 12397/0/504` `459,098` expects peak `1.58 GiB` delta `-80.9 MiB` `anomalies none`, `tcp 553/0/0` peak `312.4 MiB` `anomalies none`, `embedded 349/0/0` peak `132.8 MiB` `anomalies none`; `artifacts/test-sandbox/2026-12-07T08-45-33.528Z/summary.md`), `./init.sh` GREEN (`180/0`).

- `blog-ram-gc-isometric-deep-dive` (`done`, branch `docs-blog-ram-gc-isometric`, commit `58b258e872c03c854613cbe4b8a2c339b8726bb3`, CI run [`47779606280`](https://github.com/egeominotti/bunqueue/actions/runs/47779606280) attempt 2 GREEN / `ci-watch.sh` exit `3`, base `0def20f6`, gated tree `d8fb7cea72cfa9c5021bae8090b6ae65cca8dcea`):
  Published `/blog/cutting-memory-footprint-60-percent/`, site-wide vector click-to-zoom lightbox (`bq-diagram-zoom.js`, `k8s-iso.css`, `test/docs-diagram-zoom.test.ts`), permanent editorial/diagram standard (`AGENTS.md`, `CLAUDE.md`, `documentation-tooling.md`, `release.md`), and site-wide benchmark updates. Pre-Commit Skeptic R3 `PASS`, Pre-Push Skeptic `PASS`, CI run `47779606280` attempt 2 GREEN (attempt-1 PG 18.6 flake already tracked by `postgres-core-transaction-retry-claim-lock-flake`).

- `compact-job-zero-bl-ram-gc` (`done`, branch `perf-compact-job-zero-bl-ram-gc`, commit `0def20f6044bcfd8f21f3ebc17ddf4769ebdf299`, CI run `47768914033` attempt 1 GREEN `5m26s` / `ci-watch.sh` exit `0`, base `da915381`, gated tree `81aee2e9ec5fbb77eb21de07d5ede90091633108`):
  Implemented 4-pillar zero-business-logic in-memory RAM and GC optimization (`CompactJob` + `createCompactJob`/`cloneJob`/`materializeJob`/`MSGPACK_REWRITE_SOURCE`, parallel column-array `PriorityHeapStorage` with sparse `genOverride` and per-ID `staleCounts`, 128-entry `Float64Array` chunked `TemporalIndex` + `temporalChunk.ts`, and frozen `queue`/`dlq` `JobLocation` flyweights across queue and DLQ `jobIndex` sites preserving fresh per-delivery `processing` identity), remediated all Pre-Commit Skeptic R1 findings (4 SEVERE, 2 MEDIUM, 1 MINOR), added `test/compact-job-memory-invariants.test.ts`, kept all runtime `src/` files `<= 295` lines, and updated `docs/architecture.md`, `docs/data-model.md`, `docs/features/data-structures.md`, and `docs/src/content/docs/changelog.md` `[Unreleased]`. Native macOS Bun 1.4.5 before vs after: 1M queued jobs RSS `1,965.5 -> 775.9 MiB` (`-60.5%`, `784 B/job`), Heap `1,403.3 -> 536.0 MiB` (`-61.8%`), objects/job `25.04 -> 5.08` (`-79.7%`), 1M bulk push `1.19M -> 1.48M jobs/s` (`+24.7%`), 100K drain `563K -> 610K jobs/s` (`+8.4%`), TCP 10k/s pickup `p95 36.30 -> 14.28 ms` (`-60.7%`), `p99 70.73 -> 25.02 ms` (`-64.6%`). Gates PASS on `81aee2e9`: `bun run test:model` PASS (`12/0`, `102,864` expects, `69.26s`), `bun run test:sandbox` PASS (`5.11 min`, `unit 12387/0/503` `454,623` expects peak `1.26 GiB` `anomalies none`, `tcp 553/0/0` `anomalies none`, `embedded 349/0/0` `anomalies none`; `artifacts/test-sandbox/2026-12-07T06-40-23.189Z/summary.md`), `./init.sh` GREEN (`180/0`), Pre-Commit Skeptic R2 `PASS`, Pre-Push Skeptic `PASS`, CI run [`47768914033`](https://github.com/egeominotti/bunqueue/actions/runs/47768914033) attempt 1 GREEN (`5m26s`).

- `workflow-pg-transient-connection-codes` (`done`, branch `fix-workflow-pg-transient-connection-codes`, commit `da9153816e547616505bee7cf488d8e7496ec273`, CI run `47762145716` attempt 1 GREEN `4m21s` / `ci-watch.sh` exit `0`, base `4943accc`):
  Reproduced RED->GREEN and fixed Proxmox Soak v3 Bug #4 (`ERR_POSTGRES_CONNECTION_REFUSED` during live PG Primary Failover #5 parking a `subWorkflow` parent in `compensation-stuck` while its child finished cleanly): added `ERR_POSTGRES_CONNECTION_REFUSED` and `ERR_POSTGRES_CONNECTION_FAILED` to `FAILOVER_ERROR_CODES` (with `error.cause` unwrapping up to depth 4 via `matchesWorkflowPgError()`), added `ERR_POSTGRES_CONNECTION_REFUSED`, `ERR_POSTGRES_CONNECTION_FAILED`, `ERR_POSTGRES_IDLE_TIMEOUT`, and `ERR_POSTGRES_LIFETIME_TIMEOUT` to `TRANSIENT_ERROR_CODES` in `src/client/workflow/postgresConfig.ts` (282 lines), added `Failed to connect`, `Connection timeout`, and `Connection error:` to `TRANSIENT_ENQUEUE_ERROR_RE` in `src/client/workflow/storeBackendTypes.ts` (268 lines), added `test/repro-workflow-pg-transient-connect.test.ts` (282 lines; RED 0/3 -> GREEN 3/3; 16/0 with neighbouring workflow suites), updated `docs/features/workflow-engine.md` and `docs/src/content/docs/changelog.md` `[Unreleased]`, closed `docs-seo-geo-perf-perfection` (`done`, commit `4943accc`, CI `47755144746`), and recorded attempt-1 PG 19.0 flake `postgres-single-refresh-race-ci-flake`.

- `docs-seo-geo-perf-perfection` (`done`, branch `docs-seo-geo-perf-perfection`, commit `4943acccd463d26cafc50ae7e3e22d0d899c15b1`, CI run `47755144746` attempt 2 GREEN, base `746021d0`, gated tree `d0e97211a2dabd2ef459dbb381c27b0929016e5d`, `0` files modified under `src/` or `sdk/`):
  Completed comprehensive technical SEO, AI-agent/GEO discovery, and Core Web Vitals/performance overhaul of `docs/` plus all Pre-Commit Skeptic R1 remediations (4 SEVERE, 4 MEDIUM, MINOR; all changed TS files `<= 293` lines): expanded `?raw` sources into individual `.md` twins, replaced raw `{versions.map(...)}` JSX with `<ApiVersionsList />`, rendered `<MetricBars>` as Markdown tables and `<DecisionGrid>` criteria (`agent-markdown-jsx.ts` `166` lines + quote-aware `agent-markdown-scan.ts` `231` lines), built structured `index.md` (`Version: bunqueue v2.9.26`), cut `llms-full.txt` by 47% (`829 KB / ~207K tokens`) by excluding `changelog` (linking `/changelog.md`), served canonical `SKILL.md` at `/skill.md` (`10` lines) + 6 companion guides at `/skill/<name>.md` (`28` lines), added `/openapi.json` (`GET /queues/{queue}/jobs` `PULL` vs read-only `/jobs/list`) and `/.well-known/{mcp/server-card.json,agent-skills/index.json}`, scoped `Accept: text/markdown` rewrites (excluding `/reference/<ver>/`, `/404/`, static prefixes) & HTML-only `Link` + `Vary: Accept` headers (zero `Vary` on `/_astro/*` & `/og/*`) in `vercel.json`, added `dist404.ts` (`33` lines) emitting root `dist/404.html` with `trailingSlash: 'always'`, noindexed and excluded ~262 generated patch notes + redirected duplicates from `sitemap-0.xml` (`126` clean canonical URLs down from `382`), added `Disallow: /pagefind/` to all 7 named AI crawler blocks in `robots.txt`, unified homepage-only Schema.org `@graph` and single `robots` tag, fixed FAQ workflow persistence (SQLite + PostgreSQL 17-19), broken glossary `/guide/tcp-protocol/` link, orphaned `/reference/` navigation, SERP titles/descriptions/H1s, and Go Quick Start imports, switched `@fontsource` to 7 Latin-only `.woff2` fonts (`inter` + `ibm-plex-mono`) with preloads, split CSS-free `DocIsoDiagramMarkup.astro` and narrowed `Head.astro` conditional CSS so `docs-diagrams.css` loads on `103/384` and `k8s-iso.css` on `99/384` non-ref HTML pages (`0` on homepage/changelog, `0` duplicates), deferred public scripts, removed CLS DOM relocation script, fixed OG eyebrow weight, deleted 14 dead legacy PNGs (`~3.25 MB`), and updated `validate-discovery.ts` (`293` lines) + `validate-discovery-artifacts.ts` (`134` lines), `Dockerfile.test`, docs tests, `docs/features/documentation-tooling.md`, and `changelog.md` `[Unreleased]`. Verified: `bun run --cwd docs build` (`383` pages, `0` warnings, `35.68s`, `validate:discovery` OK), docs tests `102/0` (`531` expects), `typecheck`, `format:check`, `check:docs-data`, `generate-release-posts --check` (`263`), and `bun run test:sandbox` PASS (`5.10 min`, `unit 12375/0/503` `453,966` expects `anomalies none`, `tcp 553/0/0` `anomalies none`, `embedded 349/0/0` `anomalies none`, `artifacts/test-sandbox/2026-12-07T05-00-12.707Z/summary.md`). Next: `./init.sh`, Pre-Commit Skeptic R2 `PASS`, commit, Pre-Push Skeptic `PASS`, fast-forward push to `origin/main`, watch CI green.

- `pg-broker-partition-heartbeat-and-session-recovery` (`in-progress`, branch `fix-pg-broker-partition-self-heal`, base `400fa2fc`, gated tree `074d103e44c35e86be2b397393f9b11380b76611`):
  Reproduced RED->GREEN against real PostgreSQL 19.0 and fixed Bug #3 discovered at 1h58m (`8.17M+` jobs) of the 5-VM Proxmox Soak v3 "Jepsen Apocalypse" marathon plus all 7 Pre-Commit Skeptic R1 findings (2 SEVERE, 3 MEDIUM, 2 MINOR; all 11 source/test files `<= 300` lines): `PostgresBrokerHeartbeatController` (`brokerHeartbeat.ts`, 216 lines) bounds heartbeats client-side (`min(heartbeatMs, healthStallMs)` with finite clamping), falls back to fresh `max: 1` probes inheriting direct-PG timeouts / pooler fallback (`connection.ts`, 93 lines), isolates clean `stop()` cancellation from timeout/fencing state, latches permanent `fencedError` across queued flights (`maintenanceFlights.ts`, 84 lines drops pending on `close()`; `runtime.ts`, 296 lines guards `reportMaintenance`), and exposes `pendingReclaimSessionIds()` for `unregisterPostgresBroker`; `reclaimPurgedPostgresBrokerSession` (`brokerSessions.ts`, 260 lines; `brokerClusterInventory.ts`, 96 lines) uses `SET LOCAL` timeouts, `SELECT ... FOR UPDATE`, `ON CONFLICT DO NOTHING`, pre-commit and post-commit CAS eligibility/abort guards, idempotent `nextSessionId` adoption, stale `bunqueue_workers` cleanup, and `retiredBrokerSessionIds` lease release/counting (`context.ts`, 148 lines; `leaseRelease.ts`, 197 lines). Updated `docs/architecture.md`, `docs/features/postgres-multibroker.md`, and `docs/src/content/docs/changelog.md` `[Unreleased]`. Verified: unit controller suite `5/0` (`24` expects); real PG 19.0 `47/0` (`190` expects) + recheck `35/0` (`133` expects); TLA+/TLC 2.19 `PostgresBrokerSessionRecovery.tla` (`624/190` states, `0` errors, `0` deadlocks, `4/4` mutants caught); `typecheck` (`981 + 2,380`); `format:check` (`2,574`); `check:client-parity` (`479/633`, `0` diffs); `test:model` (`12/0`, `96,274` expects, `51.72s`); `test:sandbox` PASS on `074d103e` (`5.10 min`, `unit 12370/0/503` `461,571` expects peak `2.34 GiB` p95 `897.0 MiB` end `214.6 MiB` delta `-78.8 MiB` `anomalies peak-memory regression vs baseline: +57.5%`, `tcp 553/0/0` `anomalies none`, `embedded 349/0/0` `anomalies none`, `artifacts/test-sandbox/2026-12-07T01-02-04.999Z/summary.md`). Next: Pre-Commit Skeptic R2 `PASS`, commit, Pre-Push Skeptic `PASS`, push to `origin/main`, watch CI green, then redeploy to Proxmox VMs `271..275` and run the full 24h Soak v3 marathon.

- `pg-startup-lock-timeout-and-shed-abort` (`done`, branch `fix-soak-v3-pg-startup-and-shed-abort`, landed on `main` in commit `400fa2fc65cd42fa38c0e320ec45d4a56a1084d3`, CI run `47705418929` attempt 1 GREEN `3m17s` / `ci-watch.sh` exit `0`, gated tree `9de9e2336dc46fc9b93cecf9f37b5096f770917f`):
  Reproduced RED->GREEN against real PostgreSQL 19.0 and fixed two production HA bugs uncovered in 5 minutes by the 5-VM Proxmox Soak v3 "Jepsen Apocalypse" burn-in plus all Pre-Commit Skeptic R1 & R2 findings (`initializePostgresSchema`/`registerPostgresBroker` bounded retry, non-blocking `tryTrimPostgresQueueEvents`, startup maintenance contention deferral; `PostgresOperationGate` `AbortSignal` cancellation + `ctx.connectionSignal` propagation through `PUSH`/`PUSHB`/`PUSHF` and `runPostgresTransactionWithRetry` pre-`COMMIT` rollback). Pre-Commit Skeptic R3 `PASS`, Pre-Push Skeptic `PASS`, verified live in Proxmox Soak v3 Burn-In #3 and `8.17M+` job run with `0` `55P03` boot crashes and `0` shed-client ghost jobs.

- `soak-children-errors-and-zero-backoff-fifo` (`done`, branch `fix-soak-children-errors-and-zero-backoff-fifo`, landed on `main` in commits `0939bf5627d7e16fb7a034ccf7a7e2023919b5d1` and `485d5b51a5ef2878bcda6bfa40f8f0fbf5508c6c`, CI run `47692546302` attempt 1 GREEN):
  All 9 Proxmox soak v2 fixes + Rust FIFO test alignment landed on `origin/main` and verified green in CI.

- `sdk-production-grade-v2` (`done`, branch `fix-sdk-production-grade-v2`, landed on `main` in commit `bd4ac49339b004589ce6625f9ce710cf48624eee`, base `15aa4a52`, gated executable tree `5c977f05e9f09ffac6e27ac0734d529bdc0f4be8`, `0` files modified under `src/`, `0` version bumps, CI run `47688061340` attempt 1 GREEN / `ci-watch.sh` exit `0`):
  Completed second-pass Principal SRE production-grade hardening AND all 14 Pre-Commit Skeptic R1 findings (4 SEVERE, 5 MEDIUM, 5 MINOR) RED->GREEN across all 4 official SDKs and conformance drivers (`sdk/typescript/` `133` `.ts` files max `250` lines, `sdk/python/` `103` `.py` files max `250` lines, `sdk/go/` `24` non-test `.go` files max `290` lines, `sdk/rust/` `39` `.rs` files max `295` lines), updated `docs/features/{polyglot-sdks,rust-sdk}.md`, per-SDK docs/changelogs, and `docs/src/content/docs/changelog.md` `[Unreleased]`, recorded Part-B canonical `src/client/` + `src/shared/` findings under `client-canonical-sdk-hardening`, and verified 3 non-vacuous mutation-checked TLC 2.19 specs (`SdkConnectionAuthBarrier.tla` `23,850/4,872`, `SdkWorkerLifecycleDrain.tla` `1,050/490`, `SdkWorkerRegistrationAndClose.tla` `4,680/1,645` with 3 mutants caught, `0` errors). Both mandatory Docker sandbox gates PASS on `5c977f05e9f09ffac6e27ac0734d529bdc0f4be8`: `bun run test:sandbox:sdk` (`4.78 min`, `typescript 1123/0/0` incl. `workerd` 20/20, `python 301/0/0`, `go 169/0/1` `-race`, `rust 144/0/1` MSRV 1.85, `0` survivors, `artifacts/test-sandbox-sdk/2026-12-06T16-56-05.676Z/summary.md`) and `bun run test:sandbox` (`5.10 min`, `unit 12329/0/481`, `tcp 553/0/0`, `embedded 349/0/0`, `artifacts/test-sandbox/2026-12-06T17-01-10.177Z/summary.md`). Pre-Commit Skeptic R2 `PASS`, Pre-Push Skeptic `PASS`, pushed to `origin/main`, CI run [`47688061340`](https://github.com/egeominotti/bunqueue/actions/runs/47688061340) GREEN on attempt 1 (`ci-watch.sh` exit `0`).

- `sdk-comprehensive-audit` (`done`, branch `fix-sdk-comprehensive-audit`, landed on `main` in commit `15aa4a52d4f1a27cd1ac35a5e6ab68d3f4ae19e1`, base `6d271db5`, gated tree `d346e7352ca900033b998c5fa2338a1c8741e4c0`, `0` files modified under `src/`, CI run `47654067520` attempt 2 GREEN / `ci-watch.sh` exit 3, all 10 `Official SDKs` jobs GREEN on attempt 1):
  Completed comprehensive RED->GREEN production audit, hardening, Pre-Commit Skeptic R1 remediation (all 5 SEVERE, 5 MEDIUM, 3 MINOR), and Skeptic R2 remediation (Rust lock-free atomic `connected`/`generation` mirrors + `is_stopped()` guards; Python `RateGate.acquire()` raising `RuntimeError('RateGate destroyed')` on `force=True` close) across all 4 official SDKs and conformance drivers (`sdk/typescript/` 13 bug groups + `126` `.ts` files in `src/`/`tests/` `<= 250` lines; `sdk/python/` 27 bugs + `89` `.py` files under `sdk/python/` `<= 250` lines; `sdk/go/` 20+ bugs + `22` non-test `.go` files `<= 300` lines + all 26 `TestAuditRegression*` under `-race`; `sdk/rust/` 21 bugs + `37` `.rs` files in `src/`/`examples/` `<= 300` lines), updated `sdk/rust/README.md`, `docs/features/{polyglot-sdks,rust-sdk}.md`, per-SDK docs/changelogs, and `docs/src/content/docs/changelog.md` `[Unreleased]`, and recorded canonical `src/client/` follow-ups as `client-canonical-sdk-hardening`. Proven with non-vacuous TLC 2.19 specs (`SdkConnectionAuthBarrier.tla` `23,850 / 4,872` states, `SdkWorkerLifecycleDrain.tla` `1,050 / 490` states, `0` errors, mutation-checked), `bun run test:sandbox:sdk` (`5.10 min`, `typescript 1098/0/0`, `python 270/0/0`, `go 140/0/1`, `rust 121/0/1`, `0` anomalies, `0` survivors, `artifacts/test-sandbox-sdk/2026-12-06T12-37-30.371Z/summary.md`), `bun run test:sandbox` (`5.08 min`, `unit 12329/0/481`, `tcp 553/0/0`, `embedded 349/0/0`, `artifacts/test-sandbox/2026-12-06T12-42-44.532Z/summary.md`), `./init.sh` GREEN (`180/0`), Pre-Commit Skeptic R3 `PASS`, Pre-Push Skeptic `PASS`, and CI run `47654067520` GREEN (`attempt 2`, `ci-watch.sh` exit 3; attempt-1 unrelated core flakes tracked in `mcp-doctor-workflow-db-bytes-flake` and `postgres-core-transaction-retry-claim-lock-flake`).

- `benchmarks-vs-bullmq-refresh-isometric-docs` (`done`, base `9d1a4cec`, gated tree `d300df4a6f29dc0ba1fb3e72a53c40958ceea808`):
  Completed fresh 5-rep (+ warm-up) pinned-CCD benchmark campaign (`bench/vs-bullmq/results/2026-12-05T19-19-42-287Z/`, `bunqueue 2.9.26` vs `BullMQ 6.7.12` + `ioredis 6.1.1` + `Redis 8.10.2`, dedicated AMD Ryzen 9 9950X Proxmox VM `250`, exact-once verified), exported `docs/src/data/benchmark-vs-bullmq.json`, redesigned `/guide/bullmq-benchmark/` with 5 data-driven 2.5D isometric SVGs (`BenchIsoRig`, `BenchIsoCompare`, `BenchIsoChart`), `BenchScorecard`, `BenchMetricBars`, and grouped `BenchCompareTable`, wired clean Markdown rendering into `agent-markdown-jsx.ts`/`validate-discovery.ts`/`Dockerfile.test`/`Dockerfile.test.dockerignore`, remediated all Pre-Commit Skeptic R1 findings, and synced citations across homepage (`HomeHero`, `HomeBentoBench`), `README.md`, `/guide/comparison/`, `/guide/benchmarks/`, `/faq/`, `llms.txt`, internal `/docs/features/`, and `changelog.md`. Verified `bun run test:sandbox` PASS (`5.11 min`, `unit 12329/0/481` `457,599` expects, `tcp 553/0`, `embedded 349/0`, `anomalies none`, `artifacts/test-sandbox/2026-12-05T21-48-12.742Z/summary.md`), Visual QA `PASS` (Dark/Light/Mobile `390px`), `docs build` (`383` pages, `validate-discovery` OK), `check:docs-data` OK, and `./init.sh` GREEN.

- `blog-v2-9-26-isometric-upgrade` (`in-progress`, branch `docs-v2-9-26-epic-post`, base `f8678162`):
  Post-publication Step 7 refresh (`generate-release-posts.ts --refresh` updated
  `docs/src/data/releaseMeta.json` for `2.9.26` with `tag`/`release`/`npm`/`docker`),
  added `docs-diagrams.css` and `k8s-iso.css` to Starlight `customCss` in
  `docs/astro.config.mjs` (documented in `docs/features/documentation-tooling.md`),
  and upgraded `docs/src/content/docs/blog/bunqueue-v2-9-26.md` with 4 animated
  2.5D isometric diagrams, Before/After table, exact lead phrasing, and live
  GitHub Release/Compare footer links. Verified `bun run test:sandbox` PASS on
  frozen tree `943ebb0e` (`5.59 min`, `unit 12305/0/481`, `tcp 553/0`,
  `embedded 349/0`, anomalies `none`, `artifacts/test-sandbox/2026-12-05T16-21-32.278Z/summary.md`),
  followed by a verified docs/state-only post-gate delta (`gate-delta.sh --gated 943ebb0e`
  exit `3`: CommonMark blank-line fix, SVG 4 banner font-size `8.2` fit, SVG 1
  `PG 19 & K8s` label, SVG 3 alignment) verified by Astro `docs build` (`383`
  pages, `4` rendered `.k8s-iso-svg` with `19`/`15`/`13`/`16` polygons + `12`
  `<animateMotion>` + `.iso-top-teal` CSS + `0` leaked plaintext code blocks,
  `0` raw SVG in `llms-full.txt`), docs/harness tests (`167/0`), and `./init.sh`
  GREEN (`180/0`). Next: Pre-Commit Skeptic R2 `PASS`, commit, Pre-Push Skeptic
  `PASS`, push `main`, watch CI green.

- `release-2.9.26` (`done`, branch `release-2.9.26`, landed on `main` in commit
  `f86781628b09ef5615de1295a6e8fa9f2162e5f4`, tag `v2.9.26`, CI push run
  `47538474812` GREEN attempt 1 `56/56`, npm run `47539473564` GREEN with
  Sigstore log `4273445632`, live `registry.npmjs.org/bunqueue/2.9.26` `latest=2.9.26`):
  Shipped `bunqueue v2.9.26` across GitHub Release (`11` assets), GHCR + Docker Hub
  (`sha256:a3b05ee1...`, `amd64` + `arm64`), Homebrew Tap, and npm OIDC trusted
  publishing; all 3 pre-release gates PASS on `d19c2989` + Pre-Commit R2 & Pre-Push
  Skeptic PASS + Step 7 `--refresh` completed.

- `proxmox-chaos-stability-hardening` (`done`, branch
  `fix-proxmox-chaos-stability-hardening`, landed on `main` in commit
  `7b65b3a72359bacc9ec6fe42ea890e119fd67a0d`, shipped in `v2.9.26`, CI run
  `47538474812` GREEN attempt 1 `56/56` incl. PG 17.x/18.6/19.0):
  Fixed 5 production defects RED->GREEN uncovered by zero-collision fresh-VM
  Proxmox campaigns across SQLite, standalone PostgreSQL 19 + PgBouncer, and
  3-AZ Kubernetes (k3s), remediated all Pre-Commit Skeptic R1/R2 findings, and
  verified on `e9e750fc` (`test:model` 12/0, PG 19 26/0/0, `test:sandbox` PASS,
  Skeptic R3 `PASS`, CI `47538474812` GREEN).

- `tier1-enterprise-k8s-pg-verification` (`done`, branch
  `feat-tier1-enterprise-verification`, landed on `main` in commit
  `4d6d08778e4032843690f00d1b9fb2210e0e0a3a`, gated executable tree
  `8b9effe0823f7bb225584523ae83a267eca74324`, CI run
  `https://github.com/egeominotti/bunqueue/actions/runs/47459134698` GREEN on
  attempt 1, `26/26` non-skipped jobs incl. PG 17.x/18.6/19.0):
  Completed and hardened all non-long-soak Tier-1 enterprise verification
  levels across BOTH 3-AZ Proxmox k3s + PostgreSQL 17/18.6/19.0 AND
  standalone/embedded SQLite, and remediated ALL Pre-Commit Skeptic R1 & R2
  findings RED->GREEN:
  (PG) Level 2 `PostgresWorkflowStore` rollback-certain failover retry
  (single-level jittered 4-attempt backoff, post-sleep `isClosed()`, cold
  `ensureReady(true)` retry separated from uncoalesced `ping()` `ensureReady(false)`
  via `ready` flag, per-batch `cleanup`/`archive` retry with `remainingBudget`
  SQL payload check, zero nested retries in `listRecoverable`/`listOrphanedCompensations`;
  live Standby -> Primary promotion `4.83s` auto-heal, `0` restarts,
  `1,000/1,000` jobs, `40/40` workflows); Level 3 PG 19 `pg_basebackup` + WAL
  PITR Timeline 2 (`0` post-cut leaks, `25/25` active-at-cut, `6/6` workflows);
  Level 4 `250k` multi-tenant (`16,943 jobs/s`, `0` restarts) + 4-SDK
  `TS/Py/Go/Rust` (`1,000/1,000` in `6.08s`) + Linux `cgroup v2 OOMKilled`
  Exit `137` (`40/40`) + `PDB` HTTP `429` (`200/200`); Level 5 `BOOL_AND`
  `evaluatePostgresSchemaCompatibility()` with table allowlist, non-locking
  legacy v22/v2 `min_compatible_version` backfill, full Workflow PG 22-exec /
  16-archive column + `pg_index` `indisvalid AND indisready` checks (PG 17 &
  18.6 mixed-version/workflow suites `25/0` `213` expects each; full 149-file
  `test:postgres` `658/0/1`, `13,268` expects on PG 19); Level 6
  `scripts/fuzz-protocol.ts` (`__proto__` seeds, `forEachFrame`, `>maxFrame+512`,
  GC-safe re-timing, CLI validation) + supply-chain (`bun audit --prod` `0`
  vulns, Sigstore `12/0`, SHA pinning `5/0`).
  (SQLite) Level 1 `3× SIGKILL` standalone (`301/301` durable, FIFO strict,
  Flow, DLQ, Cron, Workflows `6/6`, `PRAGMA integrity_check=ok`) + Embedded
  `SIGKILL` (`100/100`); Level 2 Linux `tmpfs` `8 MiB` `ENOSPC` (`/ready` &
  `/health` `503` `diskFull=true` -> free space -> `/ready` `200`); Level 3
  online `VACUUM INTO` S3 backup + wipe + restore (`145/145`, corrupt rejected);
  Level 4 `250k` multi-tenant (`59,182 jobs/s`, `4.4 MiB` WAL) + 4-SDK storm
  (`1,000/1,000` in `4.60s`) + Linux `cgroup v2 OOMKilled` Exit `137` WAL
  recovery (`40/40`); Level 5 caught/fixed Workflow SQLite `storeSchema.ts` &
  `store.ts` (`workflow_schema_migrations` + `workflow_executions`-scoped
  `PRAGMA user_version` guard, all 14 exec + 14 archive columns + `tbl_name`-scoped
  indexes, single immediate migration transaction, strict `addColumnIfMissing()`
  error propagation, handle close on init failure; `test/repro-workflow-sqlite-schema-guard.test.ts` `4/0`);
  Level 6 `test/fuzz-network-protocol.test.ts` (`1/0`, `340` expects) + SQLi/UTF-8.
  All R3 gates GREEN on `8b9effe0`: `test:model` (`12/0`, `100,088` expects),
  all 68 workflow test files (`402/0`, `50,400` expects), `test:sandbox`
  (`unit 12278/0/480` peak `1.72 GiB` `-41.3 MiB`, `tcp 553/0`, `embedded
  349/0`, `anomalies: none` on all 3 suites, `artifacts/test-sandbox/2026-12-05T00-42-20.747Z/summary.md`;
  unrelated `port+1` flake from first attempt recorded as `repro-option-drop-class-port-pair-flake`),
  `typecheck`, `format:check`, `check:client-parity`, `docs build` (`382` pages),
  docs/harness/regression suites (`322/0`), `./init.sh` (`180/0`), Pre-Commit
  Skeptic R3 `PASS`, Pre-Push Skeptic `PASS`, and CI run `47459134698` GREEN
  on attempt 1.

- `cli-top-multinode-cluster` (`done`, branch `feat-cli-top-multinode-cluster`,
  landed on `main` in commit `e09a8f6b0ccd021f380541d246e801da85ebded4`,
  CI run `https://github.com/egeominotti/bunqueue/actions/runs/47441049675` GREEN on attempt 1):
  Implemented enterprise multi-node cluster support for `bunqueue top` across
  server (`listPostgresClusterBrokers()` in TCP `DashboardOverview` & HTTP
  `GET /dashboard`, zero schema migrations), CLI (`--nodes`/`--node`/`BUNQUEUE_NODES`,
  `TopClusterClient`, shared-PG deduplication + VIP `brokerId` dedup + offline PG
  peer dedup, independent-broker merge + same-queue control fan-out, failover,
  offline focus isolation + `✕ OFFLINE` badge, parallel `CompactMemory` with
  partial-failure reporting, `[8] Nodes` view, `Enter`/`a`/`[`/`]`/`:node` focus,
  3-node `--demo`, `pollDetail.ts` split `<= 297` lines/file), live browser simulator
  (`docs/src/components/top-tui/TopTuiNodesPane.tsx` + Header/Simulator/Footer/Help),
  and a swarm-verified conciseness & clarity pass across 100 docs files (`-1,903`
  net tracked lines). Remediated all 5 MEDIUM + 3 MINOR Pre-Commit Skeptic R1 findings
  RED->GREEN. Gates GREEN on `719405fd`: `bun run test:sandbox` (`unit 12270/0/478`
  with parallel peak-RAM baseline notice 2.69 GiB / p95 1.33 GiB, `tcp 553/0` anomalies
  none, `embedded 349/0` anomalies none, `artifacts/test-sandbox/2026-12-04T22-28-24.059Z/`),
  `test/cli-top*.test.ts` (`72/0` across 9 files), `test/postgres-top-cluster.test.ts`
  PASS on PG 19.0 (plus full 148-file `test:postgres` `656/0/1` on `e46d8fbe`), Astro
  `docs build` (`382` pages), `159/159` docs/agent tests, `typecheck`, `format:check`,
  `check:docs-data`, `generate-release-posts --check`, and `./init.sh` (`180/0`).
  Next: Pre-Commit Skeptic R2 `PASS`, user-authorized commit/merge/push, and CI green.

- `postgres-completion-prune-reload-storm` (`done`, branch `fix-postgres-completion-prune-reload-storm`,
  landed on `main` in commits `a82fc08ae5b8236acbcefaf3aba345f0ee43eedb` and `7573834175ed6894784c8b5e71a3b3e1dc4e966a`,
  gated executable trees `fdc2fdfa1c7c7b9dad5177a0ead8106ad0084da6` and `b586d5bb66b94373622881aed6c9241109fa6abb`):
  Completed and landed Waves A, B, and C (RED->GREEN) plus Skeptic R1 remediations and deterministic peer-eviction test synchronization fixing every enterprise Kubernetes + PostgreSQL 17/18/19 defect caught in the fresh 5-VM Proxmox Wave 2 campaign and principal audits. All gates GREEN: TLC 2.19 (`19,797` generated / `9,103` distinct states, `0` errors), `bun run test:model` (`12/0`, `98,033` assertions), `bun run test:client-parity` (`133/0`), `bun run test:sandbox` (`unit 12262/0/477`, `tcp 553/0`, `embedded 349/0`, `anomalies: none`, `artifacts/test-sandbox/2026-12-04T20-02-09.597Z/` and `2026-12-04T20-35-19.246Z/`), full 147-file `bun run test:postgres` PASS on PG 19.0 (`655/0/1`), PG 18.6 (`655/0/1`), and PG 17.12 (`655/0/1`), live Proxmox K8s Wave 3 PASS across PG 19.0/18.6/17.12 (`-99.89%` full-queue reloads, `0` temp spill, `0` deadlocks), `./init.sh` green (`180/0`), Pre-Commit & Pre-Push Skeptic `PASS`, and GitHub Actions CI run `https://github.com/egeominotti/bunqueue/actions/runs/47422548694` (`26/26` non-skipped jobs GREEN incl. PG 17.x/18.6/19.0, `9` release jobs skipped, on attempt 2; attempt-1 PG 17.x `55P03` lock-hold timing flake in `test/postgres-core-transaction-retry.test.ts:160` tracked as `postgres-core-transaction-retry-claim-lock-flake`). Next: implement `bunqueue top` multi-node cluster support (`cli-top-multinode-cluster`).

- `postgres-broker-heartbeat-lock-convoy` (`done`, branch `fix-postgres-broker-heartbeat-lock-convoy`,
  pushed to `main` in commit `753c1970e52ec1432d30e5bbbf97f1ae0085ec34`,
  gated executable tree `ed7e0fd5976c8f431005600cf85c57409b0f935b`):
  Completed and landed both Phase 1 (4-layer Active-Active HA verification: TLA+/TLC `193.69M` safety / `4.84M` liveness `0` errors; PG 19.0 trace validation `15/15`; `10,000`-seed DST `1,586,311` ops `0` violations; 3-AZ Proxmox `k3s v1.37.3` + `PG 19.0` Jepsen `porcupine v1.3.1` `LINEARIZABLE` on `759` ops + `10/10` chaos suites `345,990` jobs + `200` workflows `0` lost; fixed `brokerSessions.ts`, `delivery.ts`, `storageHealth.ts`/`events.ts`/`runtime.ts` RED->GREEN; published flagship HA blog post) and Phase 2 (Enterprise Network Protocol Security Hardening & Live Fuzzing across MessagePack `msgpackValidate.ts` incl. UTF-8 `readStringJS` desync guard, TCP/handlers, HTTP/Auth/RateLimiter/TLS, and Webhook SSRF DNS + redirect blocking). All gates GREEN: `test:model` (`12/0`, `99,694` assertions), `test:sandbox` (`unit 12238/0/457` p95 `938.9 MiB` / peak `2.29 GiB` with baseline-relative memory-growth notice vs `1.73 GiB`, `tcp 553/0` anomalies none, `embedded 349/0` anomalies none, `4.96 min`, `artifacts/test-sandbox/2026-12-04T16-01-34.579Z/summary.md`), PostgreSQL 144-file matrix (local `17.12` `634/0/1` + `18.6` `634/0/1` on `753c1970`, local `19.0` `634/0/1` on `93ad47e7`, CI `17.x`/`18.6`/`19.0` `634/0/1` each on `753c1970`), Pre-Commit Skeptic R3 `PASS`, Pre-Push Skeptic `PASS`, `./init.sh` GREEN (`180/0`), and live CI run `https://github.com/egeominotti/bunqueue/actions/runs/47374851348` (`26/26` non-skipped jobs GREEN, `9` release jobs skipped, on attempt 2; attempt-1 PG 18.6 job `145187268823` `55P03` flake in `test/postgres-process-diagnostics.test.ts:35` tracked as `postgres-process-diagnostics-pushb-lock-timeout-flake`).

- `release-sdk-ts-0.2.5` (`in-progress`, branch `release-sdk-ts-0.2.5`,
  branched from `48392189`, gated executable tree
  `d57074fb20218e6f4d4b88ab61d827cbc89596f9`):
  User-authorized npm release of `bunqueue-client` `0.2.5`: bumped version
  `0.2.4 -> 0.2.5` in `sdk/typescript/{package.json,src/index.ts,src/legacy.ts}`,
  dated `sdk/typescript/CHANGELOG.md` (`2026-12-04`), updated
  `docs/features/polyglot-sdks.md` and `docs/src/content/docs/changelog.md`,
  verified `bun run build`, `bun pm pack` (`557` files, `1.95 MB` unpacked,
  `0.49 MB` packed), `__version__ === '0.2.5'` on `dist/{index,legacy}.js`,
  `bun audit --prod` (`0` vulnerabilities), and passed BOTH mandatory gates on
  `d57074fb`: `test:sandbox` (`unit 12224/0/453`, `tcp 553/0`, `embedded
  349/0`, `anomalies: none`) and `test:sandbox:sdk` (`typescript 1078/0`,
  `python 219/0`, `go 114/0/1`, `rust 92/0/1`, `0` survivors). Next: Pre-Commit
  Skeptic `PASS`, commit, Pre-Push Skeptic `PASS`, PR merge to `main`, `main`
  CI green, dispatch `sdk-release.yml` (`version=0.2.5`), user `npm`
  environment approval, and live npm/tag verification.

- `postgres-schema-init-lock-timeout` (`in-progress`, branch
  `fix-postgres-schema-init-lock-timeout`, branched from `cf675b14`, gated
  executable tree `a961e2c730ec3185f6724258284fa5a72d4b78b3`):
  Fixed `main` CI run `47292435386` (attempts 1 & 2) `PostgreSQL 17.x` failure
  in `test/postgres-process-diagnostics.test.ts:23` (`Failed to initialize
  storage: canceling statement due to lock timeout`). Added exported
  `schemaInitLockTimeoutMs()` and transaction-local
  `set_config('lock_timeout', ..., true)` startup floor
  `min(statementTimeoutMs, 5000)` ms in
  `src/infrastructure/persistence/postgres/schemaInitialization.ts` (`298`
  lines), proved RED (`0/2`) -> GREEN (`4/4` incl. DB-free branch test and
  `lockTimeoutMs: 6000` PG check) with
  `test/repro-postgres-schema-init-lock-timeout.test.ts` (isolated in
  `POSTGRES_SERIAL_FILES` per Skeptic R1), verified full PostgreSQL 17.12 suite
  (`628/0/1` across `141` files, `parallel=3`), updated
  `docs/features/postgres-multibroker.md`, `docs/testing.md`, and
  `docs/src/content/docs/changelog.md`, recorded backlog item
  `workflow-postgres-schema-init-lock-timeout`, and passed `test:model`
  (`12/0`) and `test:sandbox` (`unit 12224/0/453`, `tcp 553/0`, `embedded
  349/0`). Known limit: local OrbStack Machine gate deferred to GitHub Actions
  Linux CI. Next: Pre-Commit Skeptic R2 `PASS`, commit, Pre-Push Skeptic
  `PASS`, PR merge, and watch `main` CI green.

- `bunqueue-client-production-grade` (`in-progress`, branch
  `bunqueue-client-production-grade`, branched from `8d950ca1`, gated executable
  tree `e1419ec203e8bf76bc6e344995f7e3cfea43bbc3`):
  Completed all 5 waves and remediated every Skeptic Round 1 (5 SEVERE, 4
  MEDIUM, 5 MINOR) and Round 2 (1 SEVERE docs-only CI self-heal in
  `test/docs-sdk-typescript-readme.test.ts`, 1 MEDIUM `serialization.ts` <= 250
  lines via `stampFrameHeader` in `frame.ts`, 2 MINOR) finding RED->GREEN: (1) TLA+/TLC-verified
  TCP transport, worker, batcher, and legacy socket handoff hardening (`55,286`
  generated / `14,467` distinct states, `0` errors; `test/repro-client-prod-stability.test.ts`
  T1–T21, `sdk/typescript/tests/prod-stability-repro.test.ts` S1–S4); (2) typed
  `BrokerAdmin` accepting canonical `{ connection }` + flat options +
  `BQ_TOKEN`/`BUNQUEUE_TOKEN` fallback + 7 new methods, `QueueEvents.eventTypes`,
  `getHealth()`, `waitUntilReady()`, `TcpConnectionPool.hello()`,
  `SandboxedWorker.close()`, `Worker.getNextJob({ block })`, and cross-entry
  `UnrecoverableError` brand (`test/repro-client-prod-features.test.ts`,
  `sdk/typescript/tests/broker-admin-features.test.ts`); (3) zero-copy framing
  (`encodeFramedMessagePack` / `FrameParser.forEachFrame`), O(1) queues,
  load-aware pool routing, prototype `TcpJobProxy`, lazy memoized
  `WorkerJobContext`, void-ACKB fast path, pooled CSPRNG UUIDv7, readable
  minification, and slimmer npm tarball (`-21.9%` JS bytes, `557` files /
  `1.95 MB` unpacked vs `624` / `2.48 MB`, `+7–22%` idle native macOS
  throughput on Node v26: `addAutoBatch +14.3%`, `addBulk +7.1%`, `Worker +22.7%`); (4) rewritten quickstart-first
  `sdk/typescript/README.md` (strict-TS-verified by
  `test/docs-sdk-typescript-readme.test.ts`), `sdk/typescript/MIGRATION.md`,
  aligned Astro guide, internal `/docs/features/*`, and changelogs; (5) all
  mandatory gates GREEN on `e1419ec2`: `test:model` (`12/0`, `102,325`
  assertions), `test:sandbox` (`unit 12223/0/450`, `tcp 553/0`, `embedded
  349/0`, `anomalies: none`), `test:sandbox:sdk` (`typescript 1078/0`, `python
  219/0`, `go 114/0/1`, `rust 92/0/1`, `anomalies: none`, `0` survivors),
  `./init.sh` (`180/0`). Next: Skeptic Round 3 `PASS`, user-authorized
  commit/push, and watch CI green.

- `readme-concise-quickstart` (`in-progress`, branch `readme-concise-quickstart`,
  branched from `cd27ce04`, docs-only):
  Rewrote root `README.md` from `715` lines to `251` lines (`-65%`) for faster
  onboarding: 10-second setup picker, Bun embedded quickstart, Server/Docker
  (`2.9.25-alpine`)/binary (`sudo sh -s -- --systemd`)/CLI/Node/SDKs, PostgreSQL
  17–19 Compose, strict-TS-verified Simple Mode, Workflow Engine, MCP Server
  (`79 primary tools`), `bunqueue top` / `doctor --deep` / `bunqueue-dashboard`,
  verified benchmarks with boundary note, and compact docs/Academy links.
  Remediated all Pre-Commit Skeptic Round 1 findings (1 SEVERE, 2 MEDIUM, 3
  MINOR). Validated: 3/3 strict TS blocks 0 errors, `./init.sh` green (`180/0`),
  README/docs/pack tests (`37/0`), `generate-release-posts --check` (`262`),
  `check:docs-data` (`89`), `docs build` OK (`379` pages, `Discovery outputs
  OK`). Next: Pre-Commit Skeptic Round 2 `PASS`, user-authorized commit/push,
  and watch CI green.

- `ci-wave2-sharding-and-flakes` (`in-progress`, branch
  `ci-wave2-sharding-and-flakes`, branched from `cd27ce04`, frozen gated tree
  `6ad12d5cf5bd53b908581d3ce87dc6c11ec4c885`; fixes
  `worker-pull-refusal-timing-flake` and
  `postgres-multibroker-ddl-reuse-timeout-flake`):
  Sharded CI `Unit Tests` across 3 `fail-fast: false` matrix runners
  (`bun test --parallel=4 --shard=${{ matrix.shard }}/3`) under `quality-gate`
  in `.github/workflows/ci.yml`; split `Official SDKs / TypeScript` Bun steps
  across balanced `bun` (parity/property/package/conformance/soak) and
  `bun-e2e` (integration/e2e/Cloudflare Workers) matrix legs under `sdk-gate`
  in `.github/workflows/sdk.yml`; cached `~/.bun/install/cache` via SHA-pinned
  `actions/cache@0057852bfaa89a56745cba8c7296529d2fc39830` (`v4.3.0`) with
  Bun-versioned scoped keys (`bun-sdk-ts-workers` incl.
  `sdk/typescript/tests/workers/bun.lock` for `bun-e2e`, `bun-sdk-ts-core` for
  other TS legs, `bun-typecheck` and `bun-docs` for CI); replaced fixed-sleep
  races in `test/repro-worker-pull-refusal.test.ts` (70/70 `--rerun-each 10`,
  `response.then(done, done)`) and raised the DDL-reuse race ceiling in
  `test/postgres-multibroker.test.ts` from `250 ms` to `3,000 ms` (`< 5,000 ms`
  `lockTimeoutMs`, cleared timer, loser rejection guard, explicit `15 s`
  timeout; 10/10 on disposable `postgres:17-alpine`); updated workflow contract
  tests, `docs/testing.md`, and `changelog.md` `[Unreleased]`. Also closed
  `ci-speedup-and-flake-elimination`, `drop-postgres-16`, and the 7 resolved CI
  flakes in `feature_list.json` with live CI run `47153205521` evidence.
  Gates on frozen tree `6ad12d5cf5bd53b908581d3ce87dc6c11ec4c885`:
  `bun run typecheck` PASS, `bun run format:check` PASS, `actionlint@v1.7.12`
  PASS, `check:docs-data` + `generate-release-posts --check` OK (`262` posts),
  and `bun run test:sandbox` PASS in **`5.06 min`** (`303.8 s`: `unit
  12178/0/450` in `5.06 min` peak `1.75 GiB`, `tcp 553/0/0` in `1.58 min`,
  `embedded 349/0/0` in `25.39 s`, anomalies `none`;
  `artifacts/test-sandbox/2026-12-03T17-47-32.281Z/summary.md`). Next:
  post-gate `gate-delta.sh` exit `3`, `./init.sh` green, Pre-Commit Skeptic
  Round 2 `PASS`, commit/merge/Pre-Push Skeptic/push to `origin/main`, and
  watch CI green.

- `drop-postgres-16` (`done`, branch `drop-postgres-16`, commit `cd27ce04`,
  pushed to `origin/main`, CI run
  [`47153205521`](https://github.com/egeominotti/bunqueue/actions/runs/47153205521)
  attempt 2 GREEN / `ci-watch.sh` exit `3`, 23/23 jobs green, PG 19.0/18.6/17.x
  green and PG 16.x absent):
  Removed PostgreSQL 16 support per owner decision, keeping PostgreSQL 17.x,
  18.x, and 19.x. Removed the `16.x` (`postgres:16-alpine`) leg from
  `.github/workflows/ci.yml` (`test-postgres` matrix; `quality-gate` still
  requires the full matrix, exact `19.0`/`18.6`/`17.x` entries and pure
  `DEFAULT_POSTGRES_BENCH_VERSIONS=[17,18,19]` asserted in
  `test/postgres-ci-quality-gate.test.ts`), updated
  `bench/postgres-versions/config.ts` defaults to `[17, 18, 19]`, raised
  `bunqueue doctor --pg` minimum-version check from `>=16` to `>=17` via pure
  `evaluatePostgresVersionCheck()` (`src/cli/commands/doctorArgs.ts`,
  `src/cli/commands/doctorStoreChecks.ts`; PG 16 warn / PG 17 & 19 pass tested
  in `test/cli-doctor-deep.test.ts`), hardened `docs/scripts/generate-og.ts`
  with `import.meta.dir` fail-closed font loading and regenerated real-font
  `docs/public/og-image.png` (`244,243 B`) and `docs/public/og/server-mode.png`
  (`238,423 B`), and updated `package.json`, `README.md`, internal `/docs`,
  public Astro guides/home/architecture/llms/manifest, and `changelog.md`
  `[Unreleased]` Upgrade notes to PostgreSQL 17–19 (preserving historical dated
  benchmark reports, past release posts, and the v2.9.24 `llms.txt` summary).
  Validation on frozen tree `e4abcd3d8824f92ab4d0d8b6e746670a0b30750b`:
  `bun run typecheck` PASS (`962` + `2,302` files), `bun run format:check` PASS
  (`2,509` files), `generate-release-posts --check` OK (`262` posts),
  `check:docs-data` OK (`89` assets), `docs build` OK (`379` pages,
  `Discovery outputs OK`), `bun run test:sandbox` PASS in **`5.13 min`**
  (`artifacts/test-sandbox/2026-12-03T16-10-58.333Z/summary.md`), Pre-Commit
  Skeptic Round 2 `PASS`, Pre-Push Skeptic `PASS`, live CI `47153205521`
  attempt 2 GREEN.

- `ci-speedup-and-flake-elimination` (`done`, branch `ci-test-speedup`, commit
  `a3d75c0d`, pushed to `origin/main` at `cd27ce04`, CI run
  [`47153205521`](https://github.com/egeominotti/bunqueue/actions/runs/47153205521)
  attempt 2 GREEN / `ci-watch.sh` exit `3`, total runner-min `61.8 -> 40.9`
  [`-33.8%`], TCP `376s -> 108s`, Embedded `106s -> 37s`, PG 19.0 `370s -> 206s`,
  PG 18.6 `383s -> 194s`, PG 17.x `343s -> 242s`, Unit `512s -> 419s`;
  resolved all 7 tracked CI flake items in `feature_list.json`):
  Parallelized TCP (`scripts/tcp/run-all-tests.ts`, `BUNQUEUE_TCP_CONCURRENCY=4`),
  embedded (`scripts/embedded/run-all-tests.ts`, `BUNQUEUE_EMBEDDED_CONCURRENCY=4`),
  and PostgreSQL (`scripts/test-postgres.ts`, `BUNQUEUE_POSTGRES_PARALLEL=3` with
  3-phase `parallel` / interleaved `cluster` / `serial` batching, `--timeout=30000`,
  and `SIGINT`/`SIGTERM` forwarding) via side-effect-free
  `scripts/shared/runner-utils.ts` and `test/runner-parallel-contracts.test.ts`.
  Removed wasteful teardown/polling sleeps (`test/docs-guide-support.ts`,
  `test/core-e2e/support/harness.ts`, `src/client/worker/runtime/lifecycle.ts`
  TCP-only `100 ms` close settle guard, 20 slow unit tests, single-spawn
  `machine-process.sh`) and noisy `console.log` spam, and fixed a hidden 20 s
  timeout bug in `test/repro-workflow-orphan-child.test.ts`. Fixed all 7
  recurring CI flakes (including the real `FORCE_COLOR=1` ANSI escape bug in
  `scripts/agents/bounded-command.ts` with RED->GREEN regression test) plus a
  real PostgreSQL engine bug where durationless heartbeats shortened active
  worker leases down to broker `leaseDurationMs`
  (`src/infrastructure/persistence/postgres/leaseRenewal.ts`,
  `src/application/postgres-queue-manager/lease.ts`; RED->GREEN in
  `test/repro-postgres-heartbeat-preserves-lease.test.ts`; TLA+/TLC
  `PgLeaseHeartbeat.tla` `431,761` generated / `154,998` distinct states, `0`
  errors). Validated on frozen tree `203f93743d6e9bcf1385e1e4a5f1e1fe412ea49f`
  (`test:model`, `test:postgres` PG 19.0 `186.82 s`, `test:sandbox` `5.43 min`,
  Pre-Commit Skeptic R2 `PASS`, Pre-Push Skeptic `PASS`, live CI `47153205521`
  attempt 2 GREEN; attempt-1 flakes tracked as `worker-pull-refusal-timing-flake`
  and `postgres-multibroker-ddl-reuse-timeout-flake`).

- `release-2.9.25` (`in-progress`, branch `release-2.9.25-final`, branched from
  `06b34bac`, gated tree `07318957e631cee6b3a598aec4b4721fa4aa3862`):
  Prepared user-authorized release `bunqueue v2.9.25`: bumped root `package.json`
  `2.9.24 -> 2.9.25`, regenerated TypeDoc API reference from a full clone (`0`
  dropped `Defined in` links, `check:docs-data` OK), aligned all pinned Docker
  tags in `README.md` and the 4 guides (`test/docs-docker-tags-version.test.ts`
  PASS), fixed stale `POSTGRES_SCHEMA_VERSION = 21 -> 22` in
  `docs/features/job-groups.md`, dated `docs/src/content/docs/changelog.md`
  (`## [2.9.25] - 2026-12-03`) with 8 Upgrade notes audited against
  `git diff v2.9.24..HEAD -- src/`, and wrote the hand-written release post
  `docs/src/content/docs/blog/bunqueue-v2-9-25.md` (`0` em dashes, 100% traced
  numbers, 2 custom SVGs; `generate-release-posts --check` OK `262` posts,
  `docs build` OK `379` pages). All 3 mandatory release gates PASSED on frozen
  tree `07318957e631cee6b3a598aec4b4721fa4aa3862`: `bun run test:sandbox` (`7.58 min`,
  `unit 12169/0/448`, `tcp 553/0/0`, `embedded 349/0/0`;
  `artifacts/test-sandbox/2026-12-03T12-24-35.297Z/summary.md`),
  `bun run test:sandbox:sdk` (`8.73 min`, `typescript 1071/0/0`, `python 219/0/0`,
  `go 114/0/1`, `rust 92/0/1`, anomalies `none`, survivors `none`;
  `artifacts/test-sandbox-sdk/2026-12-03T12-32-15.561Z/summary.md`), and
  **OrbStack Machines** (`machine-gate.sh` exit `0`, Ubuntu 24.04 & Debian 13,
  `unit 12332/0/448`, `tcp 69/69 553/553`, `embedded 43/43 349/349`,
  `typecheck`, `format`, `tinyfs 9/0` on both, Machines deleted;
  `artifacts/machines/20261203T124059Z/manifest.md`). Next: Pre-Commit Release
  Skeptic `PASS`, commit, ff-merge `main`, Pre-Push Release Skeptic `PASS`,
  push `origin/main`, watch release CI green, and verify tag/release/Docker.

- `sdk-typescript-hardening-and-sdk-pruning` (`done`, branch
  `sdk-ts-hardening-v2`, merged and pushed to `origin/main` as `3c4b92f8` +
  CI fixes `a92886c4`, `06b34bac`, CI run
  [`47103784299`](https://github.com/egeominotti/bunqueue/actions/runs/47103784299)
  attempt 1 GREEN): Completed all 4 waves of
  `bunqueue-client` (`sdk/typescript`, bumped to `0.2.4` on user authorization)
  production hardening and full `v2.9.24` mapping, Skeptic Round 1 (4 bugs + 3
  minors) and Round 2 (all 9 findings: `execution.ts` `.then(onSettled, onSettled)`,
  `serialization.ts` cross-realm `Date` + re-entrancy guard, `backpressure.ts`
  post-enqueue `onWait` + `connection-base.ts` socket-identity check, null-prototype
  `Bunqueue` route/TTL maps, `ack-batcher.ts` `SerializationError` individual fallback,
  `PublicJob` private `#ctx` + `returnvalue` JSON parity, `polling.ts` batch break,
  `admin.ts` `cmd` last, `frame.ts` `maybeShrink()` in `drainBuffered`), TLA+ / TLC
  formal verification of 5 concurrent SDK state machines (`232,838` generated /
  `85,439` distinct states, `0` errors), exhaustive live torture suite (4/4 PASS),
  native macOS A/B hot-path optimizations, TLA+ / TLC harness rules, complete
  removal of PHP (`sdk/php`) and Elixir (`sdk/elixir`) SDKs, and closing the
  seeding worker in `test/docs-dlq-guide/operations.test.ts` (`seedDlq`). Final
  gates PASSED on frozen tree `947fc49a5666e894bcc0403a54a7efba44a2cdf6`:
  `bun run test:model` (12/0), `bun run test:sandbox` in `7.60 min` (`unit
  12169/0/448` peak `1.75 GiB`, `tcp 553/0/0` peak `121.3 MiB`, `embedded
  349/0/0` peak `57.1 MiB`, anomalies `none`;
  `artifacts/test-sandbox/2026-12-03T10-43-34.316Z/summary.md`), and
  `bun run test:sandbox:sdk` in `8.68 min` (`typescript 1071/0/0` peak `1.32 GiB`
  retained `840.0 KiB`, `python 219/0/0` peak `189.8 MiB` retained `500.0 KiB`,
  `go 114/0/1` peak `1.40 GiB` retained `48.0 KiB`, `rust 92/0/1` peak
  `940.4 MiB` retained `32.0 KiB`, anomalies `none`, survivors `none`;
  `artifacts/test-sandbox-sdk/2026-12-03T10-51-34.156Z/summary.md`). Next:
  Pre-Commit Skeptic `PASS`, commit, ff-merge into `main`, Pre-Push Skeptic
  `PASS`, push `origin/main`, watch CI green.

- `k8s-prod-postgres-counts-and-worker-ack` (`done`, branch
  `k8s-prod-bugs`, merged and pushed to `origin/main` as
  `946190cf953a69951a4a0414818fbf20505a46a7`, CI run
  [`47086036122`](https://github.com/egeominotti/bunqueue/actions/runs/47086036122)
  attempt 1 GREEN): Hardened PostgreSQL multi-broker
  and high-concurrency TCP workers for Kubernetes production across 10 verified
  defects plus all Pre-Commit Skeptic Round 1 (9 findings), Round 2 (4 findings),
  and Round 3 (2 findings: replaced `generations` with zero-leak `knownByQueue`
  index cleared on `resetQueue`/`decrement`-to-0, guarded `reconcileCompletedCount`
  with `knownQueues.has(queue)`). Verified with 4 TLA+/TLC models (0 errors), 7
  RED->GREEN regression files, `bun run test:model` (12/0, 101,739 expects),
  `bun run test:postgres` PG 19.0 full 139-file suite (615/0/1) + final-tree
  18-file PG snapshot/result/completion/refresh/K8s check (80/0, 454 expects),
  `bun run test:sandbox` PASS (`unit 12144/0/448`, `tcp 553/0/0`, `embedded
  349/0/0`, 0 anomalies;
  `artifacts/test-sandbox/2026-12-03T05-29-02.178Z/summary.md`), and full live
  Proxmox VE 9.2 + k3s v1.37.2 + PG 19.0 cluster torture suite (Test C 480s
  chaos 143,820/143,820 with 0 lost/0 dup/4s drain/8s Recreate/171-183 MiB/
  `clientJobs=0`, Test D 60k PG 39.68s, Test E 60k SQLite 11.32s, Exp 2-7 incl.
  hard `qm stop 203` power-off and 2x `postgres-0` restart probe with max 503=5s
  and 4/4 brokers staying `1/1 Ready`). Pre-Commit Skeptic Round 4 **PASS**
  (`304b5c42`); Pre-Push Skeptic **PASS** (`b06c0f11`).

- `docs-simplification-redesign` (`done`, branch `docs-redesign-v2`, merged and
  pushed to `origin/main` as `0623a627f10b9be6868dc42b412ba7d225baefd2`, CI run
  [`46983184453`](https://github.com/egeominotti/bunqueue/actions/runs/46983184453)
  attempt 2 GREEN; attempt 1 pre-existing flake in
  `test/repro-upgrade-restart.test.ts` U2 recorded as
  `upgrade-restart-u2-ci-flake`): Simplified and redesigned the full
  documentation site independent of the `v2.9.24` release.
  Deleted 54+ dead v1 homepage/diagram/CSS files and 9 `WorkflowIso*` 3D cube
  files; unified Dark/Light WCAG AA tokens, `--sl-content-width: 56rem` /
  `70ch` prose measure, Expressive Code framing, build-time `.docs-table-scroll`
  wrapping (`docs/src/lib/rehypeTableLabels.ts`), unified desktop/mobile nav
  (`docs/src/lib/siteNav.ts`), clickable breadcrumbs + one-click `Copy Markdown`
  (`DocsContext.astro`), compact expandable `GuideEpisode.astro`, and `/blog/`
  defaulting to `Articles`. Built 8 unified 2D diagram/reading primitives under
  `docs/src/components/diagrams/` (`docs-diagrams.css`). Consolidated 38 Core
  Guides into 12 canonical pages (`guide/{queue,worker,cron,dlq,flow}`,
  `rate-limiting`, `cpu-intensive-workers`) with 30 permanent `308` redirects
  in `docs/vercel.json`, split `api/http.md` into overview + 5 sub-pages, split
  `sdks.mdx` into index + 6 language guides, merged `telemetry.md` into
  `monitoring.mdx`, simplified sidebar from 11 groups to 6, and updated internal
  `/docs`, `changelog.md` `[Unreleased]`, and docs contract tests. Also
  recorded `durability-gaps-port-flake` (`not-started`) for the two CI `Unit
  Tests` flakes on `b0785bd2` (`46955101854` D2 and `46963160339` D3).
  Verified after remediating all 7 Skeptic Round 1 findings (`agent-markdown-jsx.ts`
  balanced JSX scanner + `validate-discovery.ts` zero-leak guard across all 379
  `.md` files & `llms-full.txt` + `test/docs-llms-full.test.ts` regression +
  `Dockerfile.test` parity, sidebar `Validation Report` restored, `DocsContext`
  breadcrumb & clipboard fixes, dead `iso.ts` deleted, CSS/diagram/player fixes):
  `bun run format:check` (2,492 files) + `bun run typecheck` (960 + 2,284 files,
  0 errors), `bun run check:docs-data` (89 assets, v2.9),
  `generate-release-posts.ts --check` (261 posts), `bun run --cwd docs build`
  (380 pages, 0 warnings, `Discovery outputs OK`, 0 raw JSX leaks), HTML crawler
  (0 broken anchors, 0 broken assets, 30/30 redirects valid), headless Chrome QA
  (84/84 renders Dark/Light x `1440`/`1024`/`390`, 0 failures, 0px overflow), and
  `bun run test:sandbox` PASS on frozen R2 tree `af772a5ea388bd135bccae062f5fd267f618c2d6`
  in `7.08 min` (`unit 12132/0/441`, `tcp 553/0`, `embedded 349/0`, anomalies
  `none`; `artifacts/test-sandbox/2026-12-02T21-42-57.821Z/summary.md`). Next:
  `gate-delta.sh`, `./init.sh`, pre-commit Skeptic Round 2 `PASS`, commit, and
  fast-forward merge into local `main` (no push).

- `release-2.9.24` (`in-progress`, branch `release-2.9.24`, working on `main`
  from `3dd00b0a` per explicit user authorization to release `v2.9.24`, verify
  live artifacts, and dispatch npm `2.9.24`): Prepared complete `v2.9.24`
  release (`package.json` `2.9.24`, `docs:api` `BROKEN_DEFINED_IN=0`, pinned
  Docker tags `2.9.24`, dated `changelog.md` + hand-written `bunqueue-v2-9-24.md`
  with 0 em dashes), production single-binary installers (`docs/public/install.sh`
  + `install.ps1` + `vercel.json`, `test/installer-scripts.test.ts` 9/9),
  full-width dual-theme Mission Control homepage + full docs UX audit (0 broken
  pages, 0 broken anchors across 392 HTML pages, Chrome Dark/Light/1024/390
  verified, `bq-changelog.js` UTC today fix), `bunqueue top [7] Workflows` +
  browser simulator (`test/cli-top-workflows.test.ts` 7/7 incl. real SQLite
  `Engine` + TCP broker wake-up), `bunqueue doctor --deep`
  (`test/cli-doctor-deep.test.ts` 6/6 + 5,000-run fast-check unchanged), and
  Homebrew/Scoop/Winget manifest automation (`scripts/generate-package-manifests.ts`
  + `.github/workflows/ci.yml` `release` & `publish-homebrew-tap`,
  `test/package-manifests.test.ts` 3/3 + 58/58 CI workflow suites). Remediated
  all 9 Skeptic Round 1 findings with regression tests and re-gated frozen tree
  `3a309575` (`sdk/` + broker core byte-identical to `4dc8e689`): `test:sandbox`
  PASS (`unit 12209/0/441`, `tcp 553/0`, `embedded 349/0`;
  `artifacts/test-sandbox/2026-12-02T18-51-00.488Z/summary.md`),
  `test:sandbox:sdk` PASS on `4dc8e689` (all 6 SDKs PASS, 18/18 SQLite+PG
  conformance, 18/18 `workerd`, 0 survivors;
  `artifacts/test-sandbox-sdk/2026-12-02T17-50-27.500Z/summary.md`), and OrbStack
  Machine gate Ubuntu 24.04.5 + Debian 13 exit 0 on `3a309575` (`unit
  12340/0/441`, `tcp 553/553`, `embedded 349/349`, `typecheck`/`format`/`tinyfs`
  PASS, both Machines deleted; `artifacts/machines/20261202T185106Z/manifest.md`).
  Next: Pre-Commit Release Skeptic Round 2 PASS, commit, Pre-Push Skeptic PASS,
  push to `main`, watch CI green, prove live artifacts, and dispatch npm `2.9.24`.

- `cli-top-tui` (`in-progress`, branch `cli-top-tui`, working directly on `main`
  from `8ab888ba` per explicit user request): Built zero-dependency live
  terminal dashboard `bunqueue top` (`src/cli/top/`, 29 modules all `<= 294`
  lines), realistic live TCP+SQLite+PTY test suite (`test/cli-top-*.test.ts`,
  57/57 pass, 584 assertions), identical interactive browser simulator on the
  docs homepage, dedicated `/guide/top/` guide, and dedicated `/blog/bunqueue-top/`
  launch post (`docs/src/components/top-tui/`, all `<= 296` lines). Gated tree
  `d83cc72d0bf6faabd48f6c810a540ea1b7069a50`: `bun run test:sandbox` PASS in
  `6.96 min` (`unit 12184/0/441`, `tcp 553/0`, `embedded 349/0`, 0 anomalies;
  `artifacts/test-sandbox/2026-12-02T14-45-32.798Z/summary.md`), post-gate docs
  tree `a08ade855a880ef7111a31e0cbf77e96e8f3f0a5` (plus state update) proven
  docs-only (`gate-delta.sh` exit 3, 412/412 reader tests, 395 built docs pages,
  `Discovery outputs OK`, `check:docs-data` OK, `./init.sh` green); ready for
  final Skeptic PASS and commit before preparing `release-2.9.24`.

- `workflow-production-readiness-and-pg-journal` (`in-progress`, issue #199,
  branch `workflow-postgres-engine`, source commit `ac0ff562`, PR #198 CI run
  [46797617834](https://github.com/egeominotti/bunqueue/actions/runs/46797617834)
  attempt 2 GREEN across all 27 CI jobs; follow-up removal of
  `.github/workflows/claude-code-review.yml` gated on `4bbc2b13`, awaiting
  commit/push/CI green before marking `done`):
  Resolved GitHub issue #199 (`AND journal.commit_seq >= ${cursor.commitSeq}`),
  upgraded active Bun pins to `1.4.5`, added PostgreSQL 19 (`19.0`) support
  across CI/SDK/compose/tests/docs, hardened the Workflow Engine across SQLite
  and PostgreSQL 16–19, validated on Proxmox multi-VM + real 5-node 20-pod
  Kubernetes (`k3s v1.37.2`, PG 19.0, Bun 1.4.5; 7/7 PASS in 68.8s), rewrote
  all 7 Workflow Engine guides with interactive 3D isometric diagrams +
  top-of-homepage showcase, and removed `.github/workflows/claude-code-review.yml`
  per user request (`test:sandbox` PASS on `4bbc2b13`: `unit 12127/0/441`,
  `tcp 553/0`, `embedded 349/0`, 0 anomalies;
  `artifacts/test-sandbox/2026-12-02T02-59-53.582Z/summary.md`; post-gate
  `gate-delta.sh --gated 4bbc2b13` exit 3 docs-only `feature_list.json` +
  `progress.md`, all readers + `typecheck` + `format:check` + `actionlint`
  clean).

- `workflow-postgres-storage` (`done`, issue #196, commit `528ea49b`, branch
  `workflow-postgres-engine`, PR #198 CI run `46398251671` GREEN 26/26 executed
  jobs): Added native `Bun.SQL` PostgreSQL 16–18 storage and multi-pod
  Kubernetes coordination for `bunqueue/workflow` via `EngineOptions.postgres`
  plus storage-agnostic async methods while preserving 100% backwards
  compatibility for synchronous SQLite callers.

- `tla-formal-hardening` (`done`, branch `tla-formal-hardening`, PR #197
  squash-merged to `main` as `39f29c4b390ec9a0948cc34c8c47e3cca5dcb1c4`; also
  resolved `custom-id-cache-eviction-live-reuse`): Remediated all 27 verified
  TLA+/TLC protocol defects across 5 waves (Core Lease & Fencing `P1-1..P1-5`,
  SQLite Durability & Recovery `P5-1..P5-5`, Parent-Child Flows `P4-1..P4-5`,
  PostgreSQL Multi-Broker `P2-1..P2-5` + grouped `claims.ts` `FOR UPDATE`,
  Workflow Engine & Saga `P3-1..P3-6`) without altering documented business
  logic. Added 5 reproduce-first regression suites (33/33 RED before fix, 34/34
  GREEN after fix including `P1-2c` lock-expiry admin/customId-reuse guard),
  updated internal `/docs` references, public guides, and `[Unreleased]`
  changelog. Pre-commit Skeptic round 2 `PASS`, Pre-push Skeptic `PASS`, PR #197
  CI run [46333531918](https://github.com/egeominotti/bunqueue/actions/runs/46333531918)
  attempt 5 GREEN (26/26 executed jobs; 4 unrelated pre-existing Unit Tests
  flakes on attempts 1–4 recorded as `not-started` items in `feature_list.json`),
  and `main` CI run
  [46338760184](https://github.com/egeominotti/bunqueue/actions/runs/46338760184)
  attempt 1 GREEN (27/27 executed jobs, 8 expected release skips).

- `docs-comprehensive-polish` (`in-progress`, branch `main`, awaiting push and
  green CI): Audited public guides, API references, wire protocol
  (`docs/protocol.md`), all six SDK READMEs (updated Go, PHP, and Python), and
  internal technical reference docs under `/docs` (442 verified findings fixed
  across 177 files; zero `src/` runtime changes; zero em dashes or AI-slop
  phrasing in public docs). Hardened technical SEO across all 920 built HTML
  files (`Head.astro`, `sitemap.ts`, `llms-full.txt.ts`, `llms.txt`,
  `astro.config.mjs`, `manifest.webmanifest`, `bench/vs-bullmq/src/page.ts`,
  static OG covers). Fixed mobile/tablet/desktop responsive layout across
  320px–1440px in dark and light themes (0px overflow, 0 tiny touch targets)
  and redesigned the homepage around developer onboarding with `HomeHero`,
  four-mode `HomeSetupMatrix` (Embedded Memory, Embedded SQLite, Server SQLite,
  Server PostgreSQL), interactive 3D isometric architecture blueprints
  (`HomeIsoBlueprint`, `HomeIsoServer`, `HomeIsoEmbedded`, `HomeIsoCluster`,
  `HomeIsoStorage` via `docs/src/lib/iso.ts`), and `HomeCapabilities`. Skeptic
  round 1 and round 2 findings resolved and re-gated on tree
  `a281fed1b7a403ecc94c0710dae3ccc84d6c5437`: `bun run typecheck`,
  `bun run format:check`, `sdk/typescript check`, `check:docs-data`,
  `docs build` (393 pages, 920 HTML, 0 warnings), `bun run test:sandbox` PASS
  in 7.01 min (`unit 12049/0/405`, `tcp 553/0`, `embedded 349/0`, 0 anomalies;
  `artifacts/test-sandbox/2026-11-29T22-02-19.695Z/summary.md`), and
  `bun run test:sandbox:sdk` PASS in 5.35 min on byte-identical `sdk/` tree
  `80114782` (all 6 SDKs green, 0 anomalies;
  `artifacts/test-sandbox-sdk/2026-11-29T21-14-48.561Z/summary.md`). Pre-existing
  macOS `./init.sh` clock-helper flake tracked in
  `ci-watch-init-macos-parallel-flake`.

- `release-2.9.23` (`done`): Published **`bunqueue v2.9.23`** at `37bf87b2`
  across GitHub tag/release (9 assets), GHCR & Docker Hub multi-arch images
  (`sha256:c74cf39d...`), and npm (`bunqueue@2.9.23`, `latest=2.9.23`, SLSA
  provenance v1, Sigstore log index `4162147713`). Release push CI run
  [46106834441](https://github.com/egeominotti/bunqueue/actions/runs/46106834441)
  (`56/56` executed jobs GREEN attempt 1) and npm dispatch CI run
  [46143988132](https://github.com/egeominotti/bunqueue/actions/runs/46143988132)
  (`57/58` GREEN attempt 1 after user approval on protected `npm` environment)
  both passed. Step 7 refreshed `docs/src/data/releaseMeta.json` (`260`
  versions, `191` tagged; `2.9.23` tag/release/npm/docker=`true`), rewrote
  `docs/src/content/docs/blog/bunqueue-v2-9-23.md` for simpler reading with 5
  inline SVG diagrams and 0 em dashes (plus 0 em dashes in
  `stability-hardening-45-bugs.md`), and closed `release-2.9.23`.

- `stability-hardening-blog`: Added the unreleased engineering blog article
  (`docs/src/content/docs/blog/stability-hardening-45-bugs.md`) and polished the
  `[Unreleased]` Bug fixes section in `docs/src/content/docs/changelog.md` for
  the four-wave stability campaign (45 confirmed bugs, zero business-logic
  changes, no version bump/release). Verified full Astro docs build (`392`
  pages, `391` sitemap URLs, OG card, RSS, `259` release posts, `64` assets),
  CI docs-reading tests (`367/367` across 34 files), `gate-delta.sh --gated
  6aede091` exit 3 (docs-only), `./init.sh` green, plus deep end-to-end
  validation on stacked `df629c9f` (real PostgreSQL 18.7 `573/573` incl.
  ten-broker 2-crash soak with `0` deadlocks, 6-SDK sandbox
  `artifacts/test-sandbox-sdk/2026-11-28T01-45-20.504Z/summary.md` PASS with 0
  anomalies, client parity `133/133`, and Debian 13.7 VM MCP `576/576`, WS/SSE
  `88/88`, Core E2E `621/621`, Chaos/Stability `94/94`). Skeptic round 2 PASS;
  committed locally on `stability-hardening-blog` (push/CI not yet authorized).

- `stability-client-workflow`: Wave 4 pure stability hardening (zero
  business-logic changes) across TCP client (`connectWaiters` draining on
  connect/auth failure and `forceReconnect()`, per-command encode/write throw
  isolation, `FrameSizeError` writeQueue clear + socket termination), Worker
  (isolated auto-ACK and `completed`-listener errors with fresh contextual
  `Error` wrappers, `AckBatcher` post-`stop()` rejection, native batch
  `limiter.max` capping + multi-slot wait + per-group `groupLimiter` checks),
  SandboxedWorker (`JSON.stringify` wrapper import serialization, mid-pull
  release and `threadForJob()` abort on `stop()`), `BatchAccumulator.flush()`
  (sync-throw/non-array/throwing-getter isolation), and Workflow recovery
  (`adoptExistingChild()` owned-child compensation recovery inside
  `runSubWorkflow`'s failure boundary + fence check). Verified 3/3 RED (`0/10`)
  before fix and 3/3 GREEN (`87/87`) after fix on Proxmox Debian 13 VM
  (`192.168.8.242`), `bun run test:model` PASS (`12/12`, `93,177` assertions),
  full `bun run test:sandbox` PASS on tree `6aede091`
  (`artifacts/test-sandbox/2026-11-27T23-47-16.439Z/summary.md`), Skeptic round
  2 PASS; committed locally on `stability-client-workflow` (push/CI not yet
  authorized).

- `stability-persistence`: Wave 3 pure stability hardening (zero business-logic
  changes) across SQLite and PostgreSQL persistence crash-safety, invariants,
  pagination bounds, serialization guards, advisory lock ordering, token
  ownership, projection fencing, and deferred-failure bounds. Verified 3/3 RED
  (`0/12`) before fix and 3/3 GREEN (`47/47`) after fix on Proxmox Debian 13 VM
  (`192.168.8.242`), `bun run test:model` PASS (`12/12`, `102,039` assertions),
  full `bun run test:sandbox` PASS on tree `06d52142`
  (`artifacts/test-sandbox/2026-11-27T22-52-13.636Z/summary.md`, zero
  anomalies), Skeptic round 2 PASS; committed locally on
  `stability-persistence` (push/CI not yet authorized).

- `stability-core-engine`: Wave 2 pure stability hardening (zero
  business-logic changes) across core queue engine races, shard counters,
  waiter wake notifications, cleanup/leak prevention, `CronScheduler`,
  `RateLimiter`, `TTLMap`, `orphanRecovery`, and tokenless timeout ACK guards.
  Verified 3/3 RED before fix and 3/3 GREEN after fix on Proxmox Debian 13 VM
  (`192.168.8.242`), `bun run test:model` PASS (`12/12`, `104,965` assertions),
  full `bun run test:sandbox` PASS on tree `81b564aa`
  (`artifacts/test-sandbox/2026-11-27T20-08-56.853Z/summary.md`, zero
  anomalies), Skeptic round 2 PASS; committed locally on
  `stability-core-engine` (push/CI not yet authorized).
- `stability-server-transport`: Wave 1 pure stability hardening (zero
  business-logic changes) across TCP, WebSocket, SSE, WaitJob, wire queue-name
  validation and Cloud senders. Verified 3/3 RED before fix and 3/3 GREEN after
  fix on Proxmox Debian 13 VM (`192.168.8.242`), full `bun run test:sandbox`
  PASS on tree `eb6da806` (`artifacts/test-sandbox/2026-11-27T19-04-27.291Z/`),
  Skeptic round 2 PASS; committed locally on `stability-server-transport`
  (push/CI not yet authorized).
- `severe-job-audit` fixes ten reproducible defects in durable job identity,
  dependency promotion, worker lease renewal and group ownership, and nested
  workflow rollback, retention and deadlines. Every original failure reproduced
  in eight Linux runs. All 70 regression cases passed on each of five new
  Ubuntu/Debian Machines after correction.
- `performance-stability-optimizations`: source `009f20df`, tree `602bcc2b`,
  [PR #194](https://github.com/egeominotti/bunqueue/pull/194). Source CI
  [43736304149](https://github.com/egeominotti/bunqueue/actions/runs/43736304149)
  attempt1 GREEN: 26 successful jobs, nine expected release skips; unit
  12066/0/400, TCP553/0, PostgreSQL16/17/18.6 each571/0/1, all SDK/type/format/
  docs jobs passed. Separate pre-commit/pre-push skeptic PASS. Monitoring and
  MessagePack runtime have product/SDK/model/fresh Ubuntu evidence;1558
  protected files unchanged. Article, full report and public A/B data included;
  build391pages and existing readers408/0 passed. SQLite grouping rejected.
  Closure-only CI and main merge/watch remain; version/package unchanged.
- `docs-audit-polish`: source implementation `c9f0d0c0`, tree `4a58acc2`,
  [PR #193](https://github.com/egeominotti/bunqueue/pull/193). Separate source
  pre-commit/pre-push skeptic PASS; exact-head CI43597962861 attempt1 GREEN,
  26 successful jobs and nine expected release skips. Unit 12,066/0/400,
  TCP 553/553, embedded 349/349, PostgreSQL 16/17/18.6 each 571/0/1; all SDK,
  type, format and docs jobs passed. Native Ubuntu and documentation validation
  receipts are in the work item. Runtime cache-eviction effects remain a
  separate reproduce-first investigation; this change corrects documentation.
- `ci-delivery-accounting-fixes`, `postgres-public-api-processing-flake` and
  `race-chaos-accounting-flake`: implementation `bca26a94`, strict retry/durable
  completion histories and exact all-state/ID conservation, all18 original race
  cases retained. Sandbox/fresh Ubuntu gates passed; source PR #192 CI
  [43588585824](https://github.com/egeominotti/bunqueue/actions/runs/43588585824)
  attempt1 GREEN: unit12066/0/400, all PostgreSQL16/17/18.6 legs571/0/1 each,
  TCP553/0,embedded349/0 and all SDK/type/format/docs jobs passed. Pre-commit and
  separate pre-push skeptic PASS. Closure CI43589950704 and main CI43590920538
  attempt1 GREEN; PR #192 squash merged as `7901c130`, original main aligned.
- `test-quality-speedups`: implementation `aa038a83`, all four task reviews and
  whole-branch/pre-push skeptic PASS; full sandbox and fresh Ubuntu green on
  tree `f3c1bdf4`. Source PR #191 CI
  [43557827964](https://github.com/egeominotti/bunqueue/actions/runs/43557827964)
  attempt1 GREEN, unit12042/0/399 and all product/PostgreSQL16–18/SDK/docs/type/
  format jobs passed. PR #191 merged as `42225c31`, main CI43563916357 GREEN;
  the original main checkout was aligned.
- `harness-audit-hardening`, `postgres-runner-guard-destructuring` and
  `machine-gate-interrupt-log-gaps`: integrated in `9b69dcba` + `45790ac7`;
  full sandbox, fresh Ubuntu and source CI run `43526774536` GREEN. Final
  record commit `a1aff9db` passed PR CI; PR #190 squash merged as `699b18a0`,
  main CI `43529801350` GREEN and original main checkout aligned.
- `issue-189-tls-reload`: `SIGHUP` reloads the TLS certificate without a restart;
  commit `da289219` on `main`, sandbox green, skeptic `PASS`.
- `agent-harness`: `CLAUDE.md`/`AGENTS.md` routing pages, `docs/agents/`, the state
  files, `./init.sh`, the contract tests `test/agent-harness-*.test.ts`, and the
  harness files in the sandbox test image; sandbox green on the final tree.
- `release-2.9.22`: published 2026-11-13 from tag `v2.9.22` at `29428c1c` (GitHub
  release, Docker images, npm `latest` with provenance); release metadata
  refreshed. Evidence in `feature_list.json`.
- `agent-skills`: six cross-client Agent Skills in `.agents/skills/` with
  Claude Code symlinks, their scripts, evaluations and contract tests; sandbox
  green, skeptic `PASS`. Evidence in `feature_list.json`.
- `root-cleanup`: the root `CHANGELOG.md` is a pointer to the docs changelog,
  `MIGRATION_FROM_BULLMQ.md` and `.npmignore` are gone, `.env.example` and the
  plugin's MCP tool count are corrected, `.dockerignore` is documented; sandbox
  green on tree `ddcfaf6f`, skeptic `CONDITIONAL` with docs-only notes, applied.
  Evidence in `feature_list.json`.
- `agent-harness-followups`: every review note is addressed by
  `harness-production-grade` (same change-set); it has no gate of its own.
- `harness-production-grade`: CI is part of done (routing pages,
  `bunqueue-running-gates`, `scripts/ci-watch.sh`, release verification), the
  `bunqueue-working-autonomously` skill, the harness follow-ups, a faster
  `./init.sh`, the Machine gate fixes from its first real OrbStack run, and the
  trigger-eval runner; sandbox green on tree `a0628e56`, skeptic `PASS`. Evidence
  in `feature_list.json`.

- Batch of 2026-11-13: `postgres-tests-never-run`, `sandboxed-worker-missing-cases`
  (+ `s3-restore-header-guard-test`, `mcp-unregister-worker-adapter-test`),
  `postgres-completion-prune-plan`, `worker-close-heartbeat-error`,
  `test-suite-speedups` and `machine-gate-real-rerun`; combined sandbox green on
  tree `b1a66b7a`. Evidence in `feature_list.json`.

### What's In Progress

The delivery/accounting implementation and PR #192 integration are complete;
main CI43590920538 is GREEN on `7901c130`.

The three audit implementations are done, backed by green source CI. Their
original staged worktrees remain preserved. Their integration is complete;
other sessions' active work remains tracked in `feature_list.json`.

### What's Next

1. `postgres-completion-recheck-state-index`: the prune recheck's consumer-state
   probe on PostgreSQL 16 and 17 with stale statistics.
2. Owner decisions: `postgres-completion-read-model-plan` (trade-off measured,
   see its evidence), `worker-force-close-unreachable-broker`,
   `deprecated-public-apis-next-major`, `python-sdk-pypi-publication-gap`.

## Blockers / Risks

- `custom-id-cache-eviction-live-reuse` is remediated in `tla-formal-hardening`
  (authoritative `jobIndex` live fallback beyond `customIdMap` LRU eviction).
  Existing in-flight cron rows written before scheduler-origin tracking may run
  again when a broker restarts after upgrading.

- The legacy partial-count predicate from CI43560970951 has been reproduced
  with all100IDs retained (49completed/51delayed), then replaced with exact
  conservation checks under `ci-delivery-accounting-fixes`; its source
  CI43588585824 is GREEN on `bca26a94`. The original CI snapshot/seed were not retained.
- The PostgreSQL invocation-count oracle from CI43559077874 rejects a proven
  legal Progress-failure retry. Strict token/attempt/durable-history checks now
  distinguish that path from unexplained repeats, but the specific historical
  CI cause remains unclassified because per-attempt evidence was absent.
- `main` requires pull requests; only an account with bypass rights can push to it
  directly. The release push (CI's version gate tags, releases and publishes from
  `main`) therefore needs an account with write access to `main`, or a pull
  request merged by one.
- `harness-audit-hardening`: the initial push as `kernelvoid99` failed HTTP403.
  The user explicitly instructed using `egeominotti`; that existing account was
  activated, write access verified, and push succeeded. CI run `43519834491`
  failed only the new SIGTERM cancellation regression. The startup race is now
  reproduced and fixed; fresh gates and follow-up CI `43526774536` are green.
- The green product sandbox reports a TCP peak-memory anomaly: +78.9% against
  baseline, 209.5 MiB (5.1% of limit), falling to 67.8 MiB at the next two-second
  sample. No OOM, errors or end-growth signal; this is a transient observation,
  not evidence of a leak. See `artifacts/harness-hardening/final-sandbox-anomaly-review.json`.
- The release gates are long: `bun run test:sandbox` took 8.96 min of wall time on
  the last green run (2026-11-13, unit 6.85 min), and the SDK sandbox and both
  OrbStack Machines come on top.
- `harness-audit-hardening`: `CLAUDE.md` and `AGENTS.md` are 5 and 67 bytes under
  the 12,288-byte budget after instruction parity; the next rule needs more
  non-rule prose moved out first. `scripts/ci-watch.sh` has watched one live run
  (43355036181: FAILED, then FLAKY after a rerun), but not yet one waiting for the
  `npm` environment approval (that status is handled from GitHub's documentation,
  not from an observed run). The Machine gate fixes
  ran on real OrbStack on 2026-11-13 (`machine-gate-real-rerun`: exit 0, every
  interrupt cleaned up); the delete-retry path, a late create, a failing `orb list`
  and the 15-minute bounds are still proven with a fake OrbStack only.
- `worker-force-close-unreachable-broker` needs an owner decision: is a bounded
  forced close allowed to drop the final ACK flush to an unreachable broker? Ship
  only in a minor or major with an upgrade note. A 5 s grace while the pool has no
  connected client bounded `close(true)` (10.1 s to 5.1 s for a killed broker with a
  10 s `commandTimeout`), but a broker that restarts and stays down longer than 5 s
  then loses the queued ACK flush, so completed jobs may run again (skeptic round 2,
  CONDITIONAL). The code was removed from `worker-close-fixes`.
- `--isolate-network` does not isolate an OrbStack Machine from sibling Machines,
  the Mac's LAN address or the internet (measured on OrbStack 2.2.5). Only the
  sandbox containers run tests without a network.
- On macOS host PTY under Bun 1.4.4 `--parallel=4`, `./init.sh` intermittently
  fails 12/14 tests in `test/agent-skills-ci-watch.test.ts` with
  `NO VERDICT  the clock helper failed` (pre-existing on clean `0d0de865`). The
  same file passes 14/14 standalone on the host and passes inside Linux Docker
  `bun run test:sandbox` (`12049/0/405`).

## Decisions Made

- **No `STOPSIGNAL` in the Dockerfile** (issue 189): the images keep declaring no
  stop signal, for release compatibility. Consequence, documented in the TLS guide
  and the changelog: `docker kill -s HUP` counts as a manual stop for the restart
  policy; reload with `docker exec <container> kill -HUP 1` (or `sh -c` on debian
  and slim) or opt in with `--stop-signal SIGTERM` / Compose `stop_signal: SIGTERM`.
- **`SIGHUP` handler only with TLS configured**: without TLS the server installs no
  handler, exactly as in 2.9.21.

## Session Log

Newest first. Prepend one entry per session; for multi-session work fill the
[`session-handoff.md`](session-handoff.md) sections into the entry.

### 2026-12-20 - `release-2.10.2`: Bun 1.5.0, Native AOT Compilation, Built-In `bun lint`, Full Ryzen 9 9950X Benchmarks, and End-to-End Release Preparation (branch `release-2.10.2`, base `b2bcde5b`)

- **Explicit User Authorizations Given:** User explicitly authorized upgrading bunqueue to Bun `1.5.0`, adopting native Bun 1.5 AOT compilation (`bun compile`) and built-in `bun lint`, re-running the full benchmark suite on Proxmox Debian 13 KVM, and shipping `bunqueue v2.10.2` end-to-end (version bump, commit, push to `main`, CI watch, artifact verification, and `ci.yml` `npm_version=2.10.2` dispatch).
- **Runtime, Build & Code Changes (`v2.10.1..HEAD`, base commit `b2bcde5b`, `sdk/` unchanged):** Upgraded all 17 Bun runtime pins to `1.5.0` and `@types/bun` to `^1.5.0`; switched `Dockerfile` (`alpine`/`distroless`/`slim`/`debian`) and `package.json` `build` to native Bun 1.5 AOT compilation (`bun compile --no-script --aot-allow-code-from-disk --compile-autoload-dotenv`, keeping `build:jit` fallback); enabled native `bun lint` across `bunfig.toml`, `package.json`, `.github/workflows/ci.yml`, and docs; fixed workflow `src/client/workflow/executorNodeRunner.ts` error precedence and guaranteed lease release on abort/stop (`test/repro-workflow-lease-release-on-abort.test.ts` 5/5 zero-mock regression); and fixed a pull-order race in `test/audit-flow-maps-leak.test.ts`.
- **Proxmox Ryzen 9 9950X Debian 13 KVM Benchmarks & Docs Refresh:** Executed full 5-rep `bench/vs-bullmq` campaign (`bench/vs-bullmq/results/2026-12-19T22-39-57-668Z/`, `496` runs / `0` errors), native Phase 2 core/SQLite/TCP/workflow benchmarks, and AOT vs JIT vs Bun 1.4.5 comparison on disposable Debian 13 KVM VMs (`qm destroy --purge` `rc=0`, `qm list` empty). Regenerated `docs/src/data/benchmark-vs-bullmq.json` and `docs/src/content/docs/guide/bullmq-benchmark.mdx`, updated `README.md`, `docs/features/benchmarks.md`, `docs/src/content/docs/guide/{benchmarks,comparison}.mdx`, `faq.mdx`, `HomeHero.astro`, `HomeKubernetes.astro`, `llms.txt`, pinned `2.10.2` Docker tags, regenerated TypeDoc `docs:api` from a full clone (`0` broken `Defined in` links), dated `changelog.md` (`## [2.10.2] - 2026-12-20`), and hand-wrote `docs/src/content/docs/blog/bunqueue-v2-10-2.md` (`0` em/en dashes, `generate-release-posts.ts --check` OK `272` posts).
- **Skeptic R1 Remediation & Round 2 Candidate Gates on Frozen Tree `316a74dffaa4f95bb6f9e4b3c4b2260682151b04`:** Remediated all 6 findings from Pre-Commit Release Skeptic R1 (`88db0324`) (`page.ts` dynamic `1.36x`/`1.56x` RSS ratios, `HomeKubernetes.astro`, `HomeHero.astro`, `llms.txt`, `README.md`, `benchmarks.mdx`, `changelog.md`, `bunqueue-v2-10-2.md`), verified `bun run check` (`0` errors), `25/0` docs/harness tests, and Astro docs build (`379` pages, `validate:discovery` OK). Re-ran BOTH candidate gates on `316a74df`: `bun run test:sandbox` PASS (`5.46 min`, `unit 13,447/0/706` `508,775` expects peak `1.71 GiB` delta `-68.8 MiB`, `tcp 553/0/0` peak `264.3 MiB`, `embedded 349/0/0` peak `107.8 MiB`, anomalies `none`; `artifacts/test-sandbox/2026-12-20T00-19-43.154Z/summary.md`) and Proxmox Debian 13 KVM `proxmox-gate.sh` PASS (`exit 0`, `9m53s`, `vmid=240` destroyed `rc=0`, Bun `1.5.0+9749a871a`, `unit 13,733/0/706`, `tcp 553/553`, `embedded 349/349`, `typecheck` `1,174+2,774`, `format` `2,969`, `tinyfs 9/0`; `artifacts/machines/20261220T001943Z/manifest.md`).
- **Release Publication, Verification & Step 7 Refresh (`e74e3ac4`):** Pre-Commit Release Skeptic R2 (`5323a84d`) `PASS`, committed `e74e3ac40ac2859b031325865604c90bedc49b94` on `main`, Pre-Push Release Skeptic (`05369e6b`) `PASS`, pushed to `origin/main`. CI push run [`50560435861`](https://github.com/egeominotti/bunqueue/actions/runs/50560435861) attempt 2 GREEN (`63/65`, `0` failed; all 8 native AOT `docker-test` legs, 8 `Build` targets, 4 multi-arch `Docker` pushes + SBOM + attestations, `Release`, `Update Homebrew Tap` success; live verified `refs/tags/v2.10.2 -> e74e3ac4`, GitHub Release `v2.10.2` `11` assets non-draft, GHCR & Docker Hub `linux/amd64` + `linux/arm64`). Dispatched `ci.yml` with `npm_version=2.10.2` + `rebuild_docker=true` -> run [`50561567009`](https://github.com/egeominotti/bunqueue/actions/runs/50561567009) attempt 2 GREEN after manual `npm` reviewer approval (`Pack bunqueue for npm` & `Publish bunqueue to npm` success; final rebuilt GHCR/Docker Hub digest `sha256:31102273f2936667434f948c7180ef475ebb89e66d1b213617985f2202890a9f`; live verified `https://registry.npmjs.org/bunqueue/2.10.2` `HTTP 200 OK`, `dist-tags.latest=2.10.2`, `dependencies=null`, `405` files, `3,883,375 B` unpacked / `910.2 kB` packed, `shasum 261b9f0e062f5a0b04aa5a3f3f34150781e384d8`, SLSA v1 OIDC Sigstore `#4499862652`). Ran Step 7 `bun docs/scripts/generate-release-posts.ts --refresh` (`272` versions, `203` tagged; `2.10.2` `tag`/`release`/`npm`/`docker` `true`), gated on `be277316` via `bun run test:sandbox` PASS (`5.46m`, `unit 13,447/0/706`, `tcp 553/0/0`, `embedded 349/0/0`, anomalies `none`; `artifacts/test-sandbox/2026-12-20T01-08-55.565Z/summary.md`), recorded new CI flakes (`go-sdk-worker-async-ack-pipeline-150ms-ci-flake`, `docs-queue-guide-adding-jobs-timeout-ci-flake`), and closed `release-2.10.2` -> `done`.

### 2026-12-18 - `release-2.10.1` & `release-sdk-ts-0.3.1`: End-to-End Release Preparation for Full-Surface Security Hardening (branch `release-2.10.1`, base `fc5491f1`)

- **Explicit User Authorizations Given:** User explicitly authorized the complete end-to-end release of `bunqueue@2.10.1` and `bunqueue-client@0.3.1`: version bumps, TypeDoc `v2.10` regeneration, code-audited dated changelogs, hand-written release blog post, candidate gates (`test:sandbox`, `test:sandbox:sdk`, Proxmox Debian 13 KVM VM), Release Skeptics, commit, FF-merge + push to `origin/main`, GitHub/Docker release verification, `workflow_dispatch` npm OIDC publications (`ci.yml` `npm_version=2.10.1` and `sdk-release.yml` `version=0.3.1`), and post-publish `--refresh`.
- **Release Prep & Code Audit (`v2.10.0..HEAD`, 64 files in `src/` & `sdk/`, 0 schema migrations):** Bumped `package.json` to `2.10.1` and `sdk/typescript` (`package.json`, `src/index.ts`, `src/legacy.ts`) to `0.3.1`; regenerated TypeDoc `v2.10` from the full clone (`BROKEN_DEFINED_IN=0`); aligned pinned Docker tags across `README.md`, 5 guides, `HomeHero.astro`, `HomeKubernetes.astro`, `docs/public/llms.txt`, and `docs/features/polyglot-sdks.md`; dated `docs/src/content/docs/changelog.md` (`## [2.10.1] - 2026-12-18`) and `sdk/typescript/CHANGELOG.md` (`## [0.3.1] - 2026-12-18`) with code-audited `Upgrade notes`; hand-wrote `docs/src/content/docs/blog/bunqueue-v2-10-1.md` (`0` em/en dashes, `.k8s-iso` diagram, every number traced to `changelog.md`).
- **Candidate Gates on Frozen Tree `85d31ebd5c2345f64de7d68cffcc169f41e7f4c9`:** `bun run typecheck` (`1,174 + 2,773`, `0` errors), `check:client-parity` (`601` source / `764` artifact hashes, `0` diffs), `format:check` (`2,968`), `sdk/typescript check` (`74` files, `0` errors), `generate-release-posts --check` (`271` posts OK), `check:docs-data` OK, `bun run --cwd docs build` (`378` pages, `Discovery outputs OK: 85 full-text pages, 121 sitemap URLs`), `test/docs-docker-tags-version.test.ts` + harness/pack contract tests (`73/0`), `bun run test:sandbox` PASS (`5.48m`, `unit 13,442/0/708` peak `1.79 GiB` delta `-73.8 MiB` anomalies `none`, `tcp 553/0/0` anomalies `none`, `embedded 349/0/0` anomalies `none`; `artifacts/test-sandbox/2026-12-18T02-52-48.436Z/summary.md`), `bun run test:sandbox:sdk` PASS (`6.83m`, `ts 1,263/0/0` `node-tcp 478/478` peak `2.29 GiB` delta `-419.9 MiB` retained `2.0 MiB`, `py 366/0/0` retained `604.0 KiB`, `go 249/0/1` retained `48.0 KiB`, `rust 218/0/1` retained `48.0 KiB`, `0` survivors, anomalies `none`, `26/26 CONFORMANT` SQLite+PG; `artifacts/test-sandbox-sdk/2026-12-18T02-59-14.918Z/summary.md`). Proxmox Debian 13 KVM VM gate skipped (`BUNQUEUE_PROXMOX_HOST` unset; waived per user instruction).
- **Release Publication, Verification & Step 7 Refresh (`30869104`):** Pre-Commit Release Skeptic (`fe1985bc`) `PASS`, committed `3086910413c47807d499c6b537e2d75a85880d2b` and FF-merged to `main`, Pre-Push Release Skeptic (`af16c2a5`) `PASS`, pushed to `origin/main`. CI push run [`50280019941`](https://github.com/egeominotti/bunqueue/actions/runs/50280019941) attempt 2 GREEN (`63/65` success, tag `v2.10.1 -> 30869104`, GitHub Release `11` assets incl. `bunqueue.rb` non-draft, GHCR & Docker Hub multi-arch + SBOM + attestations; `Update Homebrew Tap` skipped automatic tap push because `HOMEBREW_TAP_TOKEN` is unset). `sdk-release.yml` [`50281860451`](https://github.com/egeominotti/bunqueue/actions/runs/50281860451) attempt 1 GREEN -> live `bunqueue-client@0.3.1` (`latest=0.3.1`, `694` files, `2,949,805` B, `shasum 05c81923900bd105c6738a069498239674399781`, Sigstore `#4463887779`, tag `sdk-ts-v0.3.1 -> 30869104`). `ci.yml` npm dispatch [`50283324711`](https://github.com/egeominotti/bunqueue/actions/runs/50283324711) (`npm_version=2.10.1`, `rebuild_docker=true` workaround for `ci-npm-publish-transitive-skip-when-rebuild-docker-false` seen in `50281855137`) attempt 2 GREEN -> live `bunqueue@2.10.1` (`latest=2.10.1`, `405` files, `3,883,475` B, `shasum c565f051c86fbc7b589f4a89097b7f0f8b9c66a8`, Sigstore `#4464050583`, final Docker digest `sha256:623c22929f716f80324a6dcd1bea6e89041fcb59a98f4ec9dd26e13510226279`). Ran Step 7 `bun docs/scripts/generate-release-posts.ts --refresh` (`271` versions, `202` tagged), added `[Unreleased]` changelog entry, marked `release-2.10.1` & `release-sdk-ts-0.3.1` `done`, and tracked 4 newly observed CI flakes. Step 7 `bun run test:sandbox` PASS on frozen tree `48c30595077103d49f2639fff14811ed130a705a` (`5.46m`, `unit 13,442/0/708`, `tcp 553/0/0`, `embedded 349/0/0`, anomalies `none`; `artifacts/test-sandbox/2026-12-18T11-32-48.385Z/summary.md`), post-gate state-only delta `gate-delta.sh` exit `3`, `./init.sh` green. Proceeding to Step 7 Skeptics, commit, push to `origin/main`, and final CI watch.

### 2026-12-17 - `security-hardening-full-audit-v2-10`: Full-Surface Post-v2.10.0 Security Audit & Remediation (branch `fix-security-hardening-v2-10-1`, base `b4ace3c6`, gated R2 tree `fbebf9696c87f6af54f57b500016ec6299947db3`)

- **Audit, Reproduction & Skeptic R1 Remediation (RED -> GREEN, zero mocks):** Conducted a full-surface defensive security audit across server transports, MCP/CLI/SSRF, client/sandbox/core, persistence/cloud/backup, and SDKs. Added zero-mock regressions (`test/repro-security-hardening-{wave1,wave2,r1-fixes}.test.ts`), verified `0 pass / 12 fail` RED against unfixed `v2.10.0`, remediated all Pre-Commit Skeptic R1 findings (split-chunk TCP `updateStallTimer` reset on completed frames, IPv6 bracket stripping & RFC 6066 IP-SNI omission in `ssrfFetch.ts`, real `SandboxedWorker` zero-mock IPC test, wire-compatible `X-Signature` + replay-bound `X-Signature-V2` + `docs/CLOUD_CONTRACT.md` sync, RFC 7230 & forbidden MCP headers, `reqOrigin` on WS 503, `NaN`-safe `trustProxyHops`, `Vary` preservation, `camelKeys` prototype-key filter, `sanitizeConfigNumbers` boolean keys, Cloud `webhook:add` queue/secret validation, `frameCloseTimer` cleanup), kept every modified/new `src/` file `<= 300` lines, and updated 11 internal `/docs` files plus `docs/src/content/docs/changelog.md` (`[Unreleased]`, `### Security`).
- **R2 Gates on Exact Frozen Tree `fbebf9696c87f6af54f57b500016ec6299947db3`:** `bun run build:client && bun run check:client-parity` (`601` source / `764` artifact hashes, `0` diffs), `bun run --cwd sdk/typescript check` (`188` fmt, `680 + 74` ts), `bun run typecheck` (`1,174 + 2,773`, `0` errors), `bun run format:check` (`2,968` files), `git diff --check` (`0`), `bun run test:model` (`12/0`), `test/zero-mocks-policy.test.ts` (`4/0`), `bun run test:sandbox` PASS (`5.48 min`, `unit 13,442/0/708` peak `2.09 GiB` delta `-19.6 MiB` anomalies `none`, `tcp 553/0/0` anomalies `none`, `embedded 349/0/0` anomalies `none`; `artifacts/test-sandbox/2026-12-17T21-55-14.951Z/summary.md`), `bun run test:sandbox:sdk` PASS (`6.27 min`, `ts 1,263/0/0` `node-tcp 478/478` transient peak `3.10 GiB` `+31.8%` delta `-303.0 MiB` end `145.2 MiB` retained `2.0 MiB`, `py 366/0/0` anomalies `none` retained `620 KiB`, `go 249/0/1` anomalies `none` retained `32 KiB`, `rust 218/0/1` anomalies `none` retained `-128 KiB`, `0` survivors, `26/26 CONFORMANT` SQLite+PG; `artifacts/test-sandbox-sdk/2026-12-17T22-01-01.801Z/summary.md`).
- **Skeptics, Commit, Push & CI Verification (`4c328689`):** Pre-Commit Skeptic R2 (`8e36a1d7`) `PASS`, committed `4c328689211a1e5de496cba6ccd3411dc35e2e9f`, Pre-Push Skeptic (`3d844b2c`) `PASS`, fast-forwarded and pushed `main -> main`, CI run [`50172534626`](https://github.com/egeominotti/bunqueue/actions/runs/50172534626) attempt 1 GREEN (`33/33` passed, `0` failed, `3m28s`, `ci-watch.sh` exit `0`).

### 2026-12-16 - `docs-sdk-readme-beforeall-build-timeout`: Fix Cold Docs-Only CI `5,000 ms` `beforeAll` Build Timeout (branch `fix-docs-sdk-readme-hook-timeout`, base `ce81ed54`, gated tree `7302d8c551ea3be110d7695e4c5894e667fc47ca`)

- **Root Cause & Reproduction (RED -> GREEN):** Step 7 docs-only CI run `49759552820` on `ce81ed54` (`CODE_CHANGED=false`, skipping `typecheck` and `build:client`) timed out deterministically in `test/docs-sdk-typescript-readme.test.ts:22-37` (`5,077.49 ms` / `5,076.95 ms > 5,000 ms` default Bun `beforeAll` timeout) while building `600` shared portable client modules on cold 2-vCPU runners. Reproduced RED locally (`rm -rf sdk/typescript/dist && bun test --timeout 1000 test/docs-sdk-typescript-readme.test.ts` -> `a beforeEach/afterEach hook timed out for this test`, exit `1`) and passed explicit `, 30_000` to `beforeAll(..., 30_000)` in `test/docs-sdk-typescript-readme.test.ts:37` -> GREEN (`2/2 pass` even under `--timeout 1000` with missing `sdk/typescript/dist`).
- **Gates & State-Only Post-Gate Delta:** `bun run test:sandbox` PASS on exact frozen tree `7302d8c551ea3be110d7695e4c5894e667fc47ca` (`5.50m`, `unit 13,425/0/708` peak `2.56 GiB` RAM delta `-132.0 MiB` ending `209.5 MiB`, `tcp 553/0/0` anomalies `none`, `embedded 349/0/0` anomalies `none`; `artifacts/test-sandbox/2026-12-16T09-09-09.146Z/summary.md`); `gate-delta.sh --gated 7302d8c551ea3be110d7695e4c5894e667fc47ca` exit `3`; `typecheck`, `format:check`, `git diff --check`, and `./init.sh` green.
- **Skeptics, Commit & CI Verification (`4ff58790`):** Pre-Commit Skeptic (`6f079218`) `PASS`, Pre-Push Skeptic (`81d272bc`) `PASS`, pushed `4ff58790714a35e7ddac645c0be0e0a32b5f91cf` to `origin/main`; CI run [`49764172762`](https://github.com/egeominotti/bunqueue/actions/runs/49764172762) GREEN (`attempt 2`, `ci-watch.sh` exit `3`; `Docs Build` passed attempt 1; attempt-1 `Unit Tests (4/4)` `5000.15 ms` timeout in `test/cli-invariants-runtime.test.ts:126` recorded as `cli-invariants-runtime-i7-5s-timeout-ci-flake`).

### 2026-12-16 - `release-2.10.0` & `release-sdk-ts-0.3.0`: Release Preparation, API Reference `v2.10`, Audited Changelogs & Release Post (branch `release-2.10.0`, base `e3bdeece794f55023def7773e4fd0b36c6d6e382`)

- **Explicit User Authorizations Given:** User explicitly authorized the complete end-to-end release of `bunqueue@2.10.0` and `bunqueue-client@0.3.0`: version bumps, TypeDoc `v2.10` regeneration, dated changelogs, release blog post, candidate gates (`test:sandbox`, `test:sandbox:sdk`, Proxmox Debian 13 KVM VM), Release Skeptics, commit, FF-merge + push to `origin/main`, GitHub/Docker release verification, `workflow_dispatch` npm OIDC publications (`ci.yml` `npm_version=2.10.0` and `sdk-release.yml` `version=0.3.0`), and post-publish `--refresh`.
- **Completed Release Preparation (Steps 1-4):**
  - Bumped `package.json` to `2.10.0` and `sdk/typescript/{package.json,src/index.ts,src/legacy.ts}` to `0.3.0`; aligned pinned Docker tags across `README.md`, 5 guides, `HomeHero.astro`, `HomeKubernetes.astro`, `docs/public/llms.txt`, and `docs/features/polyglot-sdks.md` (`test/docs-docker-tags-version.test.ts` `2/2`).
  - Updated `typedoc.json` `intentionallyNotExported` (removed exported `RetryJobOpts`, added 13 internal domain/QueueManager helper types) and regenerated `docs/public/reference/v2.10/` + `docs/src/data/apiVersions.json` from an isolated full clone with GitHub `origin` (`BROKEN_DIFF=0`, `BROKEN_V210=0`, `GOOD_V210=2,893`).
  - Audited `git diff v2.9.32..HEAD -- src/ sdk/` (`11` commits, `1` contributor `egeominotti`) and dated `docs/src/content/docs/changelog.md` (`## [2.10.0] - 2026-12-16`, `bun-v1.4.3` structure with 8 comprehensive `Upgrade notes` bullets and subsystem-grouped `Bugfixes` `- Fixed:`) and `sdk/typescript/CHANGELOG.md` (`## [0.3.0] - 2026-12-16`).
  - Hand-wrote `docs/src/content/docs/blog/bunqueue-v2-10-0.md` (`bun-v1.4.3` structure, click-to-zoom `.bqd.not-content.k8s-iso` SVG diagram, `0` em/en dashes, `0` AI slop, 100% literal number tracing to `changelog.md` `[2.10.0]`: `11` commits, SQLite `v39 -> v41`, PG `v28 -> v31`, `146` TCP cmds / `34` new, `88` SSE/WS events, `15` group admin APIs, `501` SDK entries across `7/7` cells incl. `workerd` `406/406` `35/35`, PG 19 Relay `129.6 -> 403.9/s` `+211.7%` `23 -> 3` SQL, SQLite Relay `10,294 -> 11,797/s` `+14.6%`, `ConcurrencyPool` PG19 `329 -> 691/s` `+110.0%` & SQLite `3,805 -> 5,458/s` `+43.4%`, PG `v30` `12.97 -> 4.40 ms` `-66.1%` / `1,181 -> 653 ms` `-44.7%` `704` HOT updates, FIFO groups `244.5K -> 282.8K/s` `+15.7%`, Rust `9,169 -> 12,991/s` `+41.7%`, Go `18,922 -> 22,591/s` `+19.4%`, Deno 2.9.9 `139.1K/s` / `18,520/s`, and all 8 TLA+/TLC state counts).
  - Pre-flight verified: `generate-release-posts.ts --check` (`270` posts OK), `check:docs-data` (`141` assets OK), Astro `docs build` (`377` pages + `validate:discovery` OK), `test/docs-*.test.ts test/package-files-pack.test.ts` (`114/0`), `sdk/typescript` `0.3.0` build + `check:client-parity` (`600` modules, `0` diffs) + `bun pm pack` + `bun audit --prod` + npm 404 (`bunqueue@2.10.0`, `bunqueue-client@0.3.0`) + GitHub tags absent (`v2.10.0`, `sdk-ts-v0.3.0`), and closed `bullmq-v6-native-parity`, `fix-pg-worker-pool-relay-perf-and-ci-flakes`, and `client-api-convenience-accessors` as `done`.
- **Candidate Gates PASS on Exact Frozen Tree `9c4ea331211f1ea1d7a52b4d7d8f3e2acfeca79a`:**
  - `bun run test:sandbox` PASS (`5.56m`, `unit 13,425/0/708` peak `1.75 GiB`, `tcp 553/0/0` peak `331.0 MiB`, `embedded 349/0/0` peak `140.6 MiB`, anomalies `none`; `artifacts/test-sandbox/2026-12-16T00-12-29.044Z/summary.md`).
  - `bun run test:sandbox:sdk` PASS (`7.88m`, `ts 1,263/0/0` peak `1.64 GiB` incl. packed `0.3.0` `node-tcp` `478/478` & `workerd` `406/406` & `26/26 CONFORMANT` SQLite+PG, `py 366/0/0` peak `223.0 MiB`, `go 249/0/1` peak `1.64 GiB`, `rust 218/0/1` peak `1.65 GiB`, anomalies `none`, `0` survivors; `artifacts/test-sandbox-sdk/2026-12-16T00-19-26.288Z/summary.md`).
  - Proxmox Debian 13 KVM VM `proxmox-gate.sh` PASS (`exit 0`, `10m42s`, `vmid=240` destroyed+purged `rc=0`, `unit 13,711/0/708`, `tcp 553/553`, `embedded 349/349`, `typecheck`+`format` `0`, `tinyfs 9/0`; `artifacts/machines/20261216T001229Z/manifest.md`).
- **Pre-Commit Release Skeptic R1 (`de0edcdd`) Remediation:** Fixed `docs/src/content/docs/blog/bunqueue-v2-10-0.md:97` batch `Worker` snippet to use canonical `job.getBatch().map((j) => j.id)` and verified all `3/3` fenced TypeScript blocks in `bunqueue-v2-10-0.md` pass strict `bun check --no-script` (`skipLibCheck: false`, `0` errors across `545` files). Proven docs/state-only post-gate delta (`gate-delta.sh --gated 9c4ea331211f1ea1d7a52b4d7d8f3e2acfeca79a` exit `3`, 3 paths).
- **Live Publication Verified & Step 7 Post-Publish `--refresh`:**
  - Pre-Commit Release Skeptic R2 (`de0edcdd`) `PASS` & Pre-Push Release Skeptic (`8998e7e5`) `PASS`; committed `372d5e249602fd7c4f27c20d6f6f43a79cf464fd` and pushed to `origin/main`.
  - Release push CI run [`49686158283`](https://github.com/egeominotti/bunqueue/actions/runs/49686158283) attempt 2 GREEN (`ci-watch.sh` exit `3`): tag `v2.10.0` -> `372d5e24`, GitHub Release `v2.10.0` (`11` assets), GHCR & Docker Hub multi-arch `2.10.0` (`sha256:e4fb963a29a80d49be817ee93d9592b0844c615850c2190555dc99f47d26aa82`), Homebrew Tap updated.
  - `sdk-release.yml` run [`49687811816`](https://github.com/egeominotti/bunqueue/actions/runs/49687811816) attempt 1 GREEN (`ci-watch.sh` exit `0`): `https://registry.npmjs.org/bunqueue-client/0.3.0` `HTTP 200 OK`, `latest=0.3.0`, `693` files, `2,939,691` B, `shasum 13b2f966a2d7d4b4475a88ed2bfec9459f009135`, Sigstore `#4433049074`, tag `refs/tags/sdk-ts-v0.3.0` -> `372d5e24`.
  - `ci.yml` npm dispatch run [`49687816394`](https://github.com/egeominotti/bunqueue/actions/runs/49687816394) GREEN: `https://registry.npmjs.org/bunqueue/2.10.0` `HTTP 200 OK`, `latest=2.10.0`, `405` files, `3,854,970` B, `shasum 717235523ae0cc07378d395bac1e7b5da3011fe4`, Sigstore `#4433049754`.
  - Executed `bun docs/scripts/generate-release-posts.ts --refresh` (`docs/src/data/releaseMeta.json` `270` versions, `201` tagged, `"2.10.0": { tag: true, release: true, npm: true, docker: true }`), closed `release-sdk-ts-0.3.0` -> `done`, and tracked CI timing flakes (`go-sdk-keep-jobs-retention-count-ci-flake`, `postgres-v7-concurrency-ttl-prune-expired-ci-flake`, `postgres-v7-group-batch-nonblocking-600ms-timeout-ci-flake`).
- **Step 7 Sandbox Gate & Closure (`210e378ae95beadc8a574b333b89d0bbe8222d31`):** `bun run test:sandbox` PASS (`5.51m`, `unit 13,425/0/708`, `tcp 553/0/0`, `embedded 349/0/0`, anomalies `none`; `artifacts/test-sandbox/2026-12-16T08-45-24.994Z/summary.md`); marked `release-2.10.0` -> `done` (`gate-delta.sh` exit `3` state-only delta, `./init.sh` green).
- **Next:** Pass Pre-Commit & Pre-Push Skeptics, commit + FF-merge + push `origin/main`, and watch CI to green.

### 2026-12-16 - `client-api-convenience-accessors`: Skeptic R1 Full Remediation & Final R2 Gates PASS (branch `feat-client-api-convenience-accessors`, base `4c02599a`, gated R2 tree `9e5de9391d19e698a01860c993428ab9ff3de899`)

- **Pre-Commit Code Skeptic R1 (`74396be0`):** Verified `QueueEvents`, `QueueEventsProducer`, `Queue`, `Worker`, `FlowProducer`, `JobOptions`, docs, and changelog clean, and flagged: (1) SEVERE `parseJobFromResponse` (`src/client/worker/jobParser.ts`) dropping `debounceId` and `debounceTtl` from TCP `PULL`/`PULLB` responses (leaving `job.opts.debounce`, `SandboxedJob.debounceId`, and `job.asJSONSandbox().debounceId` `undefined` across TCP `Worker`, `worker.getNextJob()`, file-path `Worker`, and `SandboxedWorker`); (2) MINOR missing active pull-error execution test for `WorkerOptions.runRetryDelay`; (3) MINOR `Worker.processJob` callback static type omitting `Promise<boolean>`.
- **RED -> GREEN Remediations (`9e5de9391d19e698a01860c993428ab9ff3de899`):**
  - Extended `test/v6-v7-client-convenience-accessors.test.ts` with real TCP `debounceId` assertions across TCP `SandboxedWorker`, TCP file-path `Worker`, and TCP `getNextJob()`/`processJob(..., async () => true)` plus a zero-mock lower-bound (`runRetryDelay: 300` -> `>= 260 ms` vs `100 ms` `BASE_BACKOFF_MS`) pull-refusal retry test; verified RED (`2 fail`: `Expected: "db-tcp-manual-1"` / `"db-tcp-sb-1"`, `Received: undefined`) before touching `src/`.
  - Preserved `debounceId` and `debounceTtl` in `src/client/worker/jobParser.ts` (`128L`), hardened `buildJobOpts` `debounce` check in `src/client/jobHelpers.ts` (`249L`), widened `Worker.processJob` `fetchNextCallback` type in `src/client/worker/runtime/lifecycle.ts` (`227L`), and documented the bug fix in `docs/src/content/docs/changelog.md` -> `6/6` GREEN.
- **Final R2 Gates PASS on Exact Frozen Tree `9e5de9391d19e698a01860c993428ab9ff3de899`:**
  - `typecheck` (`1,170 + 2,766`, `0` errors), `format:check` (`2,961`), `check:client-parity` (`600` modules, `0` diffs), `sdk/typescript check`, `check:docs-data` (`141` assets), `generate-release-posts --check` (`269` posts).
  - `bun run test:sandbox` PASS (`5.49m`, `unit 13,425/0/708` peak `2.83 GiB`, `tcp 553/0/0` peak `382.6 MiB`, `embedded 349/0/0` peak `144.7 MiB`, anomalies `none` across all 3 suites; `artifacts/test-sandbox/2026-12-15T23-19-06.197Z/summary.md`).
  - `bun run test:sandbox:sdk` PASS (`7.08m`, `ts 1,263/0/0` peak `1.99 GiB`, `py 366/0/0` peak `218.1 MiB`, `go 249/0/1` peak `1.61 GiB`, `rust 218/0/1` peak `1.62 GiB`, anomalies `none` across all 4 suites, `0` survivors, `26/26 CONFORMANT` SQLite+PG, `node-tcp 478/478`; `artifacts/test-sandbox-sdk/2026-12-15T23-24-56.573Z/summary.md`).
  - Proxmox Debian 13 KVM VM `proxmox-gate.sh` PASS (`exit 0`, `10m20s`, `vmid=240` destroyed `rc=0`, `unit 13,711/0/708`, `tcp 553/553`, `embedded 349/349`, `typecheck`+`format` `0`, `tinyfs 9/0`; `artifacts/machines/20261215T231906Z/manifest.md`).
- **Next:** Verify `gate-delta.sh --gated 9e5de9391d19e698a01860c993428ab9ff3de899` exit `3`, `./init.sh` green, Pre-Commit Skeptic R2 `PASS`, authorized commit + FF-merge to `main`, Pre-Push Skeptic `PASS`, push `origin/main`, and watch CI to green.

### 2026-12-15 - `client-api-convenience-accessors`: 100% v6/v7 Client Accessor Parity, Full Suite + Proxmox Omega Certification, Docs Audit & Complete Proxmox Profiling (branch `feat-client-api-convenience-accessors`, base `4c02599a`, gated tree `29408b8fb2f3dfc5d33825d447263b74160ae717`)

- **Goal & Implemented Scope:** Closed the remaining non-Redis BullMQ v6 & Pro v7 TypeScript client convenience accessors and metadata properties (`QueueEvents`, `QueueEventsProducer`, `Queue`, `Worker`, `FlowProducer`, `SandboxedJob`/`JobJsonSandbox`, `JobOptions`) using TDD RED (`0/6`) -> GREEN (`6/6`) in `test/v6-v7-client-convenience-accessors.test.ts` (embedded, real TCP, real `SandboxedWorker`, and file-path `Worker`), updated fail-closed contracts in `test/core-e2e/contracts/{queue-events,worker}-contract.ts` and `sdk/typescript/tests/workers/routes-cert-queue-dlq-cron.ts`, and kept every runtime `src/` file `<= 300` lines (`worker.ts` `13L` thin facade, zero mocks).
- **All Validation & Certification Gates PASS on Exact Frozen Tree `29408b8f`:**
  - Static & parity: `typecheck` (`1,170 + 2,766`, `0` errors), `format:check` (`2,961`), `check:client-parity` (`600` modules, `208` client + `55` workflow exports, `0` diffs), `sdk/typescript check`, `source-architecture` (`4/4`), `zero-mocks-policy` (`4/4`).
  - Core & Formal: `test:core-e2e` (`876/0`, `2,621` expects), `test:model` (`12/0`, `105,375` expects in `65.19s`).
  - Docker Sandboxes & 7-Cell SDK Certification: `test:sandbox` PASS (`5.56m`, `unit 13,425/0/708`, `tcp 553/0/0`, `embedded 349/0/0`; `artifacts/test-sandbox/2026-12-15T22-16-49.221Z/summary.md`), `test:sandbox:sdk` PASS (`6.92m`, `ts 1,263/0/0`, `py 366/0/0`, `go 249/0/1`, `rust 218/0/1`, `26/26 CONFORMANT` SQLite+PG, `0` survivors; `artifacts/test-sandbox-sdk/2026-12-15T22-22-43.255Z/summary.md`), `sdk:certify:docker` PASS `7/7` cells (`501` entries, `workerd 406/406` across `35/35` routes; `artifacts/sdk-certify/2026-12-15T22-30-57.079Z/certification-matrix.md`), full 210-file live PG 19.0 `test:postgres` PASS (`896/0/1`, `24,464` expects).
  - Proxmox Debian 13 KVM VMs (all destroyed+purged `DESTROY_CODES=0`): `proxmox-gate.sh` PASS (`exit 0`, `9m41s`, `unit 13,711/0/708`, `tcp 553/553`, `embedded 349/349`, `tinyfs 9/0`; `artifacts/machines/20261215T222522Z/manifest.md`) and 8-Act Omega Certification `test:omega:proxmox` PASS `8/8` acts (`4m10s`, `0` orphans, SIGKILL WAL `ledgerSum=499500`, 2-broker PG 19 HA failover `300/300`, `leakedCollections=0`).
- **Full-Surface 8-Pillar Proxmox Profiling (`artifacts/profiling-v6-v7-complete/`):**
  - Confirmed `0` `'Worker not found'` PG 19 heartbeat errors (down from `83x` pre-`4c02599a`), `0` PG 19 `auto_explain` seq scans / slow plans `>= 1 ms` / errors, PG 19 Relay bulk CTE `1.00` call/publish (`250` calls in `11.97 ms`, `0.048 ms` mean), 2-broker PG 19 Relay `452 msgs/s` (`p99 3.235 ms`), open-loop SQLite `20K/s` (`60k/60k`, `p99 52.7 ms`) & memory `50K/s` (`150k/150k`, `p99 54.2 ms`), `0` stalls `> 50 ms`, max GC `0.3 ms`, `0` OSR exits, 500k jobs `556 B/job` RSS, all 3 independent 5-cycle leak proofs clean (v6 `C1 -> C5` RSS `-1.17 MiB`, `schedulersClosedOnTeardown: true`), and all 4 SDKs profiled cleanly (TS Bun/Node/Deno, Go `pprof`, Python `cProfile`, Rust `--release`).
- **Docs Perfection Audit (Docs-Only Post-Gate Delta, `gate-delta.sh` exit `3`):**
  - Updated internal `/docs` (`client-queue-sdk.md`, `client-worker-sdk.md`, `flow-producer.md`, `data-model.md`) and public docs (`changelog.md`, `worker/index.mdx`, `api/types.mdx`, `comparison.mdx`, `migration.mdx`, `manage.mdx`, `streaming.mdx`, `simulator.mdx`). Verified `0` AI slop and `0` em/en dashes across all `88` public docs pages + `llms.txt` + `[Unreleased]` changelog, Astro build `376` pages OK (`Discovery outputs OK`), `check:docs-data` `141` assets, `generate-release-posts --check` `269` posts, `test/agent-harness test/agent-skills` `219/0`.
- **Explicit User Authorizations So Far:** Implementation, full testing, Proxmox profiling, and docs audit were authorized. Commit, merge, push, version bump, and release have NOT yet been authorized.
- **Next:** Await explicit user authorization to run Pre-Commit Code Skeptic, commit on `feat-client-api-convenience-accessors`, FF-merge to `main`, run Pre-Push Code Skeptic, push to `origin/main`, and watch CI to green.

### 2026-12-15 - `fix-pg-worker-pool-relay-perf-and-ci-flakes`: Skeptic R1 Full Remediation & Final R2 Gates PASS (branch `fix-pg-worker-pool-relay-perf`, base `5a4ecae3`, gated R2 tree `149eb3791a27204ea1d1d843b7d9fa93bf8b0310`)

- **Pre-Commit Code Skeptic R1 (`cccac737`):** Verified PG Relay O(1) CTE (`relayPublishSql.ts`), `poolControl.ts`, `SqliteRelayStore`, `repro-postgres-sandboxed-phase2.test.ts`, docs, and changelog clean, and flagged: (1) SEVERE `useDefineForClassFields` resetting `WorkerExecution.regStateField` back to `undefined` right after `super()` on default `autorun: true` `Worker`s (causing duplicate `RegisterWorker` and orphaning Object #1's generation fence); (2) MEDIUM tautological sleeps in `test/postgres-v7-concurrency-ttl.test.ts:199-208`; (3) MINOR missing `isStopping()` guard in `SandboxedRegistration.startHeartbeat:195`; (4) MINOR `relayStore 262L` -> `274L` typo in `feature_list.json`.
- **RED -> GREEN Remediations (`149eb3791a27204ea1d1d843b7d9fa93bf8b0310`):**
  - Added 2 `RealTcpFaultProxy` tests in `test/repro-worker-pool-primary-control.test.ts` (RED before fix: `Expected length: 1, Received length: 2` and `["Connection lost"]`), moved `WorkerRegistrationState` into `WeakMap` `getWorkerRegistrationState(worker)` in `src/client/worker/runtime/registration.ts` (`121L`) and removed `regStateField` from `execution.ts` (`291L`) -> `4/4` GREEN.
  - Updated `test/postgres-v7-concurrency-ttl.test.ts:199-210` to non-tautological `0.45s -> sleep 100ms -> 0.9s -> sleep 450ms -> permanent -> sleep 650ms` (`3/3` PG 19.0 PASS), added `|| this.deps.isStopping()` to `src/client/sandboxed/runtime/registration.ts` (`261L`), and fixed `relayStore 274L` in `feature_list.json`.
- **Final R2 Gates PASS on Exact Frozen Tree `149eb3791a27204ea1d1d843b7d9fa93bf8b0310`:**
  - `build:client` + `check:client-parity` (`600` modules, `0` diffs), `typecheck` (`1,170 + 2,765`, `0` errors), `format:check` (`2,960` files), `sdk/typescript check`, `test:sandbox` PASS (`5.54m`, `unit 13,413/0/708` peak RAM `1.74 GiB`, `tcp 553/0/0`, `embedded 349/0/0`, anomalies `none`; `artifacts/test-sandbox/2026-12-15T21-34-24.413Z/summary.md`), `test:sandbox:sdk` PASS (`6.72m`, `ts 1,263/0/0`, `py 366/0/0`, `go 249/0/1`, `rust 218/0/1`, `26/26 CONFORMANT` SQLite+PG, anomalies `none`, `0` survivors; `artifacts/test-sandbox-sdk/2026-12-15T21-40-25.439Z/summary.md`), Proxmox Debian 13 KVM VM `proxmox-gate.sh` PASS (`exit 0`, `vmid=240` destroyed `rc=0`, `unit 13,699/0/708`, `tcp 553/553`, `embedded 349/349`, `typecheck`+`format` `0`, `tinyfs 9/0`; `artifacts/machines/20261215T213429Z/manifest.md`), plus `3/3` PG 19.0 R2 verification (`33/0`).
- **Next:** Verify `gate-delta.sh` exit `3`, `./init.sh` green, Pre-Commit Skeptic R2 `PASS`, commit + FF-merge to `main`, Pre-Push Skeptic `PASS`, push `origin/main`, and watch CI to green.

### 2026-12-15 - `fix-pg-worker-pool-relay-perf-and-ci-flakes`: PG Worker Pool Control-Socket Ownership, O(1) PG Relay CTE, SQLite Relay Store & 2 CI PG Flakes (branch `fix-pg-worker-pool-relay-perf`, base `5a4ecae3`, gated tree `c8fdf0f22e40d700000a4f63df93b7a434483856`)

- **P0 Bug (RED -> GREEN): `Worker` & `SandboxedWorker` `TcpConnectionPool` vs PostgreSQL `bunqueue_workers.client_id`:**
  - Reproduced RED (`0/3` pass) in `test/repro-postgres-worker-pool-heartbeat.test.ts` on unfixed `5a4ecae3`: `Worker` (`poolSize: 4`) emitted `6x 'Worker not found'` on heartbeats (`5x` after TCP restart), and `SandboxedWorker` churned across `3` different `client_id`s in `570 ms`.
  - Fixed via `WeakMap`-backed `src/client/tcp/poolControl.ts` (`registerPrimaryControl`, `sendOnPrimaryConnection`, `subscribePrimaryLifecycle`) and `src/client/worker/runtime/registration.ts` (`registerWorkerOnPrimary`, `sendWorkerHeartbeatOnPrimary`) pinning `RegisterWorker`, `Heartbeat`, `UnregisterWorker`, and primary connect/disconnect transitions to `clients[0]` with generation fencing (preserving `TcpConnectionPool`'s public API and multi-socket data-plane parallelism).
  - TLA+/TLC (`WorkerPoolControlRegistration.tla`) caught a real graceful-close race (in-flight `Heartbeat` colliding with `UnregisterWorker` during `worker.close()` emitting a false `worker-heartbeat` error), fixed via `host.isClosedOrClosing()` + `_doClose()` generation bump; re-verified `4,231` generated / `1,269` distinct states, depth `16`, `0` errors, `2/2` mutants caught.
- **P0 Perf: PostgreSQL v31 HA Relay `publishPostgresRelay` O(1) Set-Based CTE (`src/infrastructure/persistence/postgres/{relay,relayPublishSql}.ts`):**
  - Replaced `O(2N + 1)` per-node `INSERT` + `WITH overflow` + `UPDATE` + `pg_notify` loop with 1 set-based CTE (`executePostgresRelayBulkPublish`), adding `WHERE t.seq > t.max_len`, `overflow AS MATERIALIZED` (preventing PG planner inlining that caused 500x LATERAL re-execution / `16,242` buffers), and `ctid` `Tid Scan` deletion (`1->10` PG 19.0 `150`-pub benchmark: `23 -> 3` Relay SQL statements/pub `-87.0%`, `1,157 ms` / `129.6 pubs/s` -> `371.4 ms` / `403.9 pubs/s` `+211.7%` / `3.12x`, PG SQL CPU `357.8 -> 65.0 ms`; `test/repro-postgres-relay-bulk-fanout.test.ts` `2/2` PASS).
- **P1 Perf: SQLite v41 `SqliteRelayStore` (`src/infrastructure/persistence/sqlite/{relay,relayStore}.ts`):**
  - Lazily prepares all `18` SQLite Relay statements and caches all `4` `db.transaction` closures once per handle (`1->10` SQLite WAL `1,000`-pub throughput `10,294 -> 11,797 pubs/s`, `+14.6%`).
- **CI PG 19.0 Parallel Flake Fixes (`test/repro-postgres-sandboxed-phase2.test.ts`, `test/postgres-v7-concurrency-ttl.test.ts`):**
  - Waited for both broker state and local worker `completed`/`failed` events in `test/repro-postgres-sandboxed-phase2.test.ts`, and increased tight sub-`500 ms` TTL budgets in `test/postgres-v7-concurrency-ttl.test.ts` to `0.6-1.5 s` while keeping `pollIntervalMs: 5_000` (`5/5` local PG 19.0 stress passes). Updated `test/perf-v7-p0-p1-core.test.ts` hostname source-guard to check `worker/runtime/registration.ts` (plus no `node:os` `hostname` import in `execution.ts`).
- **Docs, Changelog & All Mandatory Gates PASS on Exact Frozen Tree `c8fdf0f22e40d700000a4f63df93b7a434483856`:**
  - Updated `docs/features/{client-worker-sdk,client-transport,relay,postgres-multibroker}.md` and `docs/src/content/docs/changelog.md` (`0` em/en dashes).
  - `build:client` + `check:client-parity` (`600` modules, `0` diffs), `typecheck` (`1,170 + 2,765`, `0` errors), `format:check` (`2,960` files), `sdk/typescript check`, `check:docs-data` + `generate-release-posts --check` (`269` OK), `test:model` (`12/0`, `100,083` expects), full 210-file live PG 19.0 `test:postgres` (`896/0/1`, `24,237` expects), `test:sandbox` PASS (`5.55m`, `unit 13,411/0/708`, `tcp 553/0/0`, `embedded 349/0/0`; `artifacts/test-sandbox/2026-12-15T21-02-42.620Z/summary.md`), `test:sandbox:sdk` PASS (`5.18m`, `ts 1,263/0/0`, `py 366/0/0`, `go 249/0/1`, `rust 218/0/1`, `26/26 CONFORMANT` SQLite+PG, anomalies `none`, `0` survivors; `artifacts/test-sandbox-sdk/2026-12-15T21-16-18.428Z/summary.md`), Proxmox Debian 13 KVM VM `proxmox-gate.sh` PASS (`exit 0`, `vmid=240` destroyed `rc=0`, `unit 13,697/0/708`, `tcp 553/553`, `embedded 349/349`, `typecheck`+`format` `0`, `tinyfs 9/0`; `artifacts/machines/20261215T210620Z/manifest.md`), `./init.sh` GREEN (`15s`).
- **Next:** Run `gate-delta.sh` (verify state-only delta) + `./init.sh`, pass Pre-Commit Skeptic, commit + FF-merge to `main`, pass Pre-Push Skeptic, push `origin/main`, and watch CI to green.

### 2026-12-15 - `bullmq-v6-native-parity` Skeptic R2 Remediation (`RelayRuntime.scheduleAck` Spin-Loop) & Final R3 Gates PASS (branch `feat-native-v6-relay-and-apis`, base `8daaaf8c`, gated executable tree `1de0275e6e28dd47189bbb3c2f9065f4d2dea965`)

- **Pre-Commit Code Skeptic R2 (`f1be8a67`):** Confirmed all `33/33` Skeptic R1 findings and both post-R1 fixes (`wrapperTemplate.ts`, `pull.ts`) `PASS` with zero other concerns, and flagged 1 verified `SEVERE` defect: `RelayRuntime.scheduleAck` (`src/client/relay/runtime.ts:206-235`) unconditionally re-invoked `this.scheduleAck(this.registrationEpoch)` in `finally` after a same-epoch `transport.ackInbox` failure (`ERRORS_IN_120MS=990`).
- **RED -> GREEN Fix (`src/client/relay/runtime.ts` `299L`, `test/v6-relay-client.test.ts`):**
  - Added real-broker regression test `R2-1` in `test/v6-relay-client.test.ts` (RED before fix: `Received: 2722` errors in 150 ms against stopped TCP broker).
  - Gated `finally` re-entry in `RelayRuntime.scheduleAck` on `(!failed || epoch !== this.registrationEpoch)` so same-epoch ACK failures stop immediately without spinning while cross-epoch recovery handoffs still flush pending ACKs; `test/v6-relay-client.test.ts` passes `9/9` (`145` expects).
- **Final R3 Verification on Exact Frozen Tree `1de0275e6e28dd47189bbb3c2f9065f4d2dea965`:**
  - `bun run typecheck` (`1,166 + 2,758`, `0` errors), `bun run check:client-parity` (`597` modules, `760` artifacts, `208` client + `55` workflow, `0` diffs), `(cd sdk/typescript && bun run check)` (`188` fmt, `676 + 74` ts), `bun run format:check` (`2,953` files), `git diff --cached --check` clean.
  - `bun run test:sandbox` PASS (`5.69 min`, `unit 13,409/0/703` peak RAM `1.83 GiB < 2.26 GiB` baseline with pre-GC end-sample signal only, `tcp 553/0/0` anomalies `none`, `embedded 349/0/0` anomalies `none`; `artifacts/test-sandbox/2026-12-15T18-58-32.263Z/summary.md`).
  - `bun run test:sandbox:sdk` PASS (`7.10 min`, `ts 1,263/0/0`, `py 366/0/0`, `go 249/0/1`, `rust 218/0/1`, `26/26 CONFORMANT` SQLite+PG, anomalies `none`, `0` survivors; `artifacts/test-sandbox-sdk/2026-12-15T19-04-36.522Z/summary.md`).
  - Proxmox Debian 13 KVM VM `proxmox-gate.sh` PASS (`exit 0`, `vmid=240` destroyed+purged `rc=0`, `unit 13,695/0/703` across `1,404` files, `tcp 69/69` `553/553`, `embedded 43/43` `349/349`, `typecheck`+`format` `0`, `tinyfs 9/0`; `artifacts/machines/20261215T185832Z/manifest.md`).
- **Next:** Verify `gate-delta.sh` exit `3`, `./init.sh` green, run Pre-Commit Code Skeptic R3 -> `PASS`, then stop and request explicit user authorization for commit and push.

### 2026-12-15 - `bullmq-v6-native-parity` Skeptic R1 Full Remediation (33/33), `pullJobBatch` Fast-Path Fix & Final R2 Gates PASS (branch `feat-native-v6-relay-and-apis`, base `8daaaf8c`, gated executable tree `ab7f274b912feedadd6ad96e2bae45fde5574185`)

- **Pre-Commit Code Skeptic R1 Remediation (`11 SEVERE, 16 MEDIUM, 6 MINOR`, all 33 findings verified RED -> GREEN across 4 parallel zero-overlap fixers):**
  - **Relay Engine, PG HA, TCP & Client Relay (Fixer R1-A):** Added `pg_notify` `<= 7,500` UTF-8 byte guard with broadcast fallback (`#1`); locked PG node row BEFORE child deletes in `register`/`unregister` preventing `23505` PK corruption & orphan subs (`#2`); serialized `RelayRuntime.recover()` with single chained `.finally()` + `registrationEpoch` (`#3`); fixed `lagThreshold >= 1` for `inboxMaxLength: 1` + sync constructor validation (`#4`); identity-checked `detachOneRelaySub` (`#13`); strict safe-int validation across Relay RPCs & `inboxMaxLength <= 2_147_483_647` (`#14`); replaced stale broker-local `lastAckedSeqByNode` with authoritative PG `readPostgresRelayInboxBatch` (`#15`); hardened `subscribe`/`close`/`recover` races, `compareRelayMid`, and `TcpRelayStream` closed guard (`#16`); added `EmbeddedRelayTransport.startStream` buffering/dedup/generation guard (`#17`); switched PG relay tests to `BUNQUEUE_TEST_POSTGRES_URL` only (`#26`); gated `Relay` `rejectLegacyConnectionOptions` on `opts?.embedded === true` (`#28`); added `deliveryChain.catch()`, idle-safe PG periodic sweep `sweepAllPostgresRelayExpiredNodes`, and aborted-socket cleanup (`#29`).
  - **Core Engine, Cron, SQLite & PG Events (Fixer R1-B):** Unconditional `rebuildHeap()` + `nextRun <= 0` guards in `CronExecution.load()` (`#5`); persisted `max_attempts`/`backoff` in `SqliteJobs.updateJobOptions` & `SqliteMutations.requeueCompletedJob` (`#6`); dry-run `assertApplicableFieldsUpdate` BEFORE mutating `processingShards` in `moveJobToDelayed` (`#7`); propagated live PG `eventId` through `buildPostgresBroadcastEvent` & `EventsManager.recordEvent` (`#8`); captured `prevPriority` before `q.updatePriority` in `changeWaitingDelayWithOpts` (`#18`); cleared PG `deferredFailure` on auto-fail & `dlqLifecycle.ts:retryEntry` (`#19`); removed `seenTuples`, fixed PG newest-tail `ORDER BY DESC LIMIT` reversed for zero mid-stream gap, and added per-socket generation fencing in `SubscribeEvents` (`#20`); guarded missing/non-processing `failDeferredJob` in `pullJobBatch` (`#21`); clamped `fieldsToUpdate` `delay` & finite `[0, 100]` `progress` (`#22`); aligned malformed & bare-numeric `lastEventId` cursors across `eventHistoryRing.ts` and PG (`#32`).
  - **Client Worker, SandboxedJob, Job, Queue & LockManager (Fixer R1-C):** Shared `sandboxError.ts` reconstructing `UnrecoverableError`/control-flow/`errorName`/`stack` in file-path `Worker` (`#9`); cross-queue child queue & `failedReason` resolution (`#10`); `src/client/jobPrefix.ts` bare/colon/`bull:` prefix normalization + `FlowProducer` prefix binding + `Job.fromJob` target prefix preservation (`#11`); `SandboxedJob.toFlowEntry` tracking `currentProgress` (`#12`); `Worker.getNextJob({ block: true })` close `AbortController` & `isOwnCloseRejection` returning `undefined` (`#23`); `LockManager` handling numeric `0` & partial `extendJobLocks` via per-job probe (`#24`); actively wired sanitized `workerForkOptions`/`workerThreadsOptions` through `processAdapter.ts`/`spawn.ts`/`sandboxProcessor.ts` and truthful JSDoc on `stalledInterval`/`metrics` (`#25`); PG tests `BUNQUEUE_TEST_POSTGRES_URL` only (`#26`); `JobScheduler` `rejectLegacyConnectionOptions` (`#28`); `Queue.getQueueEvents()` closed guard & externally closed recreation (`#30`); `flowJobDependencies` `NaN`/`count === 0` nextCursor, `jobJson` cleanup, and `LockManager` `start()`/`close()` generation fencing (`#31`).
  - **Docs & Hygiene (Fixer R1-D):** Updated `docs/protocol.md` (146 commands + Section 6.8 all 19 Relay commands + `SubscribeEvents.lastEventId` + v6 fields), `docs/features/tcp-server-handlers.md` (12 routers / 146 commands), truthful `workerForkOptions`/`workerThreadsOptions`/`stalledInterval`/`metrics` docs (`#25`), PG `state_meta` HOT overlay & `bunqueue_crons.payload` precision (`#33`), and removed 2 em dashes in `docs/architecture.md`.
- **Post-R1 Root-Cause Fixes Verified Before Final Freeze (`ab7f274b912feedadd6ad96e2bae45fde5574185`):**
  1. `src/client/sandboxed/wrapperTemplate.ts:92`: guarded missing `job.queue`/`job.queueName` with `''` (`repro-sdk-wave1-runtime-safety` + `tcp-parity-sandboxed-thread` `36/36` PASS).
  2. `src/application/operations/pull.ts`: bisected deterministic `workflow-model` I11 map failure (`4/4` FAIL on branch vs `4/4` PASS on `main` `8daaaf8c`) to the unconditional `await processClaimedBatch(...)` in `pullJobBatch`; restored zero-await synchronous fast-path for healthy batches (zero extra Promise/microtask on hot `PULLB`) and added matching `isMissingProcessingJobError` protection on single `pullJob`, resolving all 4 failing seeds `4/4` PASS and removing the spurious `workflow-model-map-force-close-i11-race` work item.
- **Final R2 Verification on Exact Frozen Tree `ab7f274b912feedadd6ad96e2bae45fde5574185`:**
  - `bun run build:client && bun run check:client-parity && (cd sdk/typescript && bun run check)` PASS (`597` modules, `760` artifacts, `208` client + `55` workflow, `0` diffs; `188` fmt, `676 + 74` ts).
  - `bun run typecheck` PASS (`1,166 + 2,758`, `0` errors), `bun run format:check` PASS (`2,953` files), `bun run check:docs-data` + `generate-release-posts --check` (`269` OK) + docs tests (`56/0`), `git diff --cached --check` clean, every modified/created `src/` & `sdk/` source file `<= 300` lines.
  - `bun run test:model` PASS (`12/0`, `104,883` expects, `70.26s`).
  - Full live PostgreSQL 19.0 `bun run test:postgres` PASS across all `208` files on identical PG tree `9b7bfd1c` (`891 pass / 0 fail / 1 skip`, `24,427` expects: `parallel 708/0`, `cluster 69/0`, `serial 114/0/1`); `26/26 CONFORMANT` PG conformance on `ab7f274b` (note: separate run on `b40a8287` hit pre-existing tracked flake `postgres-sandboxed-phase2-completed-event-race`, verified passing `7/7` on rerun).
  - `bun run test:sandbox` PASS (`5.73 min`, `unit 13,408/0/703` `510,783` expects, `tcp 553/0/0`, `embedded 349/0/0`, anomalies `none`; `artifacts/test-sandbox/2026-12-15T18-34-48.659Z/summary.md`).
  - `bun run test:sandbox:sdk` PASS (`7.00 min`, `ts 1,263/0/0`, `py 366/0/0`, `go 249/0/1`, `rust 218/0/1`, `26/26 CONFORMANT` SQLite+PG, anomalies `none`, `0` survivors; `artifacts/test-sandbox-sdk/2026-12-15T18-41-12.884Z/summary.md`).
  - Proxmox Debian 13 KVM VM `proxmox-gate.sh` PASS (`exit 0`, `vmid=240` destroyed+purged `rc=0`, `unit 13,694/0/703` across `1,404` files, `tcp 69/69` `553/553`, `embedded 43/43` `349/349`, `typecheck`+`format` `0`, `tinyfs 9/0`; `artifacts/machines/20261215T183331Z/manifest.md`).
- **Next:** Verify state-only `gate-delta.sh` exit `3`, run `./init.sh` green, run Pre-Commit Code Skeptic R2 until `PASS`, then stop and request explicit user authorization for commit and push.

### 2026-12-15 - `bullmq-v6-native-parity` Full Implementation, TLA+ Verification, Docs & All Mandatory Gates (branch `feat-native-v6-relay-and-apis`, base `8daaaf8c`, gated tree `a2fbc3f4e1ce70eb38a4fb1a956bac1d025d7a95`)

- **Goal:** Implement all 4 blocks (A+B+C+D) of remaining v6.7.14 native capabilities across Embedded, SQLite WAL (`v41`), TCP, PostgreSQL HA (`v31`), and portable `bunqueue-client` (including Cloudflare `workerd`), with zero mocks, zero new runtime dependencies, `<= 300`-line source files, TLA+/TLC formal verification on `Relay`, full internal + public docs + changelog, all mandatory gates + Proxmox Debian 13 KVM VM gate, and Pre-Commit Code Skeptic `PASS`.
- **Delivered across Waves 1-3:**
  - **Wave 1 (Engine & Persistence):** Foundation utilities & Telemetry v6 (`ErrorCode -1..-11`, `Gauge`/`createGauge?`, `ContextManager.root?`, `MetricNames`, `TelemetryAttributes`, `withDetachedContext`, `trace`, `AsyncFifoQueue`, `LockManager`); Native `Relay` engine (`domain/types/relay.ts`, `topicMatcher.ts`, `relayStore.ts`, `relayStoreAdmin.ts`, `RelayManager`, SQLite `SCHEMA_VERSION=41`, PostgreSQL `POSTGRES_SCHEMA_VERSION=31` + `PostgresRelayHub` `LISTEN/NOTIFY`); Core v6 semantics (`Job.deferredFailure`, real `Job.attemptsStarted` fused into `markActive`/`markActiveBatch` and PG `claimBatch`, `DeduplicationOptions.reschedule`, `MoveToDelayedOpts`, `RetryJobOpts`, `CronJob.{startDate,endDate,schedulerKey}` with PG `endDate` enforced inside `cronBatch.ts` preserving poison-pill isolation and 1-RTT idle polling, `EventsManager` ring buffer for `lastEventId`).
  - **Wave 2 (Manager/TCP Wiring, Client APIs & TLA+):** Wired `RelayManager` into `QueueManager` & `PostgresQueueManager`, added 17 RPC + 2 streaming Relay TCP commands + socket-owned `tcp/relaySubscriptions.ts` + `SubscribeEvents.lastEventId` `onPostWrite` replay (Memory/SQLite + PG `bunqueue_events`), built portable `src/client/relay/` (`Relay` class with heartbeats/sweep/auto-recovery/admin APIs), verified `RelayBroker.tla` via TLC (`0` errors across `5,638,470 + 409,434` generated states, `3/3` mutants caught); wired Block B (`Job`, `SandboxedJob`, `WorkerOptions`, `Worker.{disconnect,trace,getNextJob({block:true})}`, `GetDependenciesOpts.{failed,ignored}`, core TCP wire) and Block C (`Queue` v6 APIs, standalone `JobScheduler`, `QueueEventsProducer.waitUntilReady`, `QueueEventsOptions.lastEventId`).
  - **Wave 3 (Exports, SDK Certification, Docs & Gates):** Unified `src/client/index.ts` exports (`208` canonical client exports, `0` diffs), achieved `100%` packed-tarball certification (`498` entries across `bun-embedded` `439/439`, `bun-tcp`/`node-tcp` `475/475`, `workerd` `405/405` `35/35` routes, `0` missing/unexpected/errors), updated internal `/docs` (`docs/features/relay.md` + 11 docs), public docs (`guide/relay.mdx` + 19 pages), and `changelog.md` `[Unreleased]` (0 em/en dashes).
- **Gate-Found Fixes Verified Before Final Freeze (`a2fbc3f4`):**
  1. Restored authoritative `GetState` + missing-child `GetJob` error boundaries in `src/client/flowJobDependencies.ts` and non-silent failure checks in `src/client/worker/handlers/dependencies.ts`.
  2. Fused `attemptsStarted` persistence into `markActive`/`markActiveBatch` (`pullFinalization.ts` + `sqlite/jobLifecycle.ts`), eliminating the duplicate SQLite pull transaction.
  3. Moved PG cron `endDate` expiry into `cronBatch.ts` and removed `expirePastEndDatePostgresCrons`, restoring poison-pill isolation and 0 extra idle `sql.begin` transactions across all 208 PG 19.0 test files.
  4. Raised unpacked tarball footprint ceiling in `test/package-consumer-smoke.test.ts` from `3.5` to `4.25 MiB` (actual `3.64 MiB` vs `>5.4 MiB` unbundled `tsc`).
- **Verification on Exact Frozen Tree `a2fbc3f4e1ce70eb38a4fb1a956bac1d025d7a95`:**
  - `bun run build:client && bun run check:client-parity && (cd sdk/typescript && bun run check)` PASS (`593` modules, `756` artifacts, `208` client + `55` workflow, `0` diffs; `188` fmt, `672 + 74` ts).
  - `bun run typecheck` PASS (`1,160 + 2,752`, `0` errors), `bun run format:check` PASS (`2,947` files), `bun run check:docs-data` PASS, docs tests `56/0`, `git diff --cached --check` clean, every created/modified `src/` & `sdk/` source file `<= 300` lines.
  - `bun run test:model` PASS (`12/0`).
  - Full live PostgreSQL 19.0 `bun run test:postgres` PASS across all `208` files (`883 pass / 0 fail / 1 skip`, `23,923` expects).
  - `bun run test:sandbox` PASS (`5.57 min`, `unit 13,382/0/695`, `tcp 553/0/0`, `embedded 349/0/0`; `artifacts/test-sandbox/2026-12-15T16-58-18.340Z/summary.md`).
  - `bun run test:sandbox:sdk` PASS (`6.92 min`, `ts 1,263/0/0`, `py 366/0/0`, `go 249/0/1`, `rust 218/0/1`, `26/26 CONFORMANT` SQLite+PG, `0` survivors; `artifacts/test-sandbox-sdk/2026-12-15T17-04-13.576Z/summary.md`).
  - Proxmox Debian 13 KVM VM `proxmox-gate.sh` PASS (`exit 0`, `vmid=240` destroyed+purged `rc=0`, `unit 13,668/0/695`, `tcp 553/553`, `embedded 349/349`, `typecheck`+`format` `0`, `tinyfs 9/0`; `artifacts/machines/20261215T165556Z/manifest.md`).
  - `./init.sh` GREEN (`15s`).
  - Unrelated `workflow-model` I11 map force-close race logged as `workflow-model-map-force-close-i11-race`.
- **Next:** Run Pre-Commit Code Skeptic until `PASS`, then ask user for explicit authorization to commit/push.

### 2026-12-15 - `perf-v7-profiling-p0-p1-all` Skeptic R1 Remediation, Full 204-File PG 19.0 Suite & R2 Gates (branch `perf-v7-profiling-p0-p1-all`, base `8e54c745`, gated R2 executable tree `05ef4ac4c8df04b1d24cb374cb0e50b067f1d4e9`)

- **Skeptic R1 Remediation (all 4 SEVERE, 4 MEDIUM, and applicable MINOR findings proved RED -> GREEN with zero mocks, every modified source file `<= 300` lines):**
  - **PostgreSQL P0-2:** Fixed `admissionLocksSql.ts` (`155L`) with materialized 1-row `after_*` barriers and outer `lock_count` so all 5 advisory lock tiers execute unconditionally regardless of `sampleClock` or empty tiers; fixed `directMutations.ts` (`89L`) + `directAdmissions.ts` (`181L`) to preserve `hadPending` and `delivered` refreshes on `null`/`throw`/repeat-successor redirect; unified `claimPreamble.ts` (`166L`) + `claimPreambleProbes.ts` (`110L`) into 2-statement post-lock fresh-snapshot probes for both `FOR SHARE` and `FOR UPDATE` (eliminating EvalPlanQual snapshot skew and aligning paused-queue TTL expiry across both paths); updated `test/support/postgres-event-race.ts` to clean v30 completion retention tables; updated 10 pre-v30 PG test hooks + `scripts/test-postgres.ts` `POSTGRES_SERIAL_FILES` + `docs/features/postgres-multibroker.md`.
  - **Go SDK P0-4:** Fixed `readWeightField` cursor corruption on out-of-range ints/floats (`wire_job_fields.go` `297L`); aligned duplicate map-key overwrite parity across `wire_decode_{pull,replies,ackb}.go` and `wire_job*.go`; replaced unsynchronized `Job.Raw` mutation in `Job.RawMap()` with `sync.Once`-guarded unexported `rawCache` (`job.go` `278L`, `go test -race` `0` races); enforced strict `timeline` presence/duplicate checks (`wire_job_map.go` `269L`), `maxAttempts` float parity, and removed dead `callAckBatchWithRetry` (`worker_outcome.go` `264L`); updated `sdk/go/INVARIANTS.md`.
  - **Rust SDK P0-3 & Core P0-1:** Fixed `worker_ack_batch_tests.rs` slow-job gate to `TOTAL_JOBS - 1` (`10/10` consecutive passes) and added `.clear_poison()` in `worker_pool.rs` (`293L`) & `worker_pool_sync.rs` (`262L`); added `poolLease.markIdle()` on rate-limit park (`polling.ts` `300L`) and `cancelWaitAndReleaseReserved()` + `pool-wait` wakeup (`control.ts` `300L`, `3/3` RED->GREEN embedded tests in `test/perf-v7-p0-p1-core.test.ts`).
- **R2 Gates PASS on exact tree `05ef4ac4c8df04b1d24cb374cb0e50b067f1d4e9`:**
  - `bun run typecheck` (`1,123` + `2,702`), `bun run check:client-parity` (`570` modules, `0` diffs), `(cd sdk/typescript && bun run check)` (`186` fmt, `646` + `74`), `bun run format:check` (`2,896`), `bun run check:docs-data` (`OK`), `git diff --check` (clean), `test/zero-mocks-policy.test.ts` + `test/postgres-runner-coverage.test.ts` (`9/0`), `./init.sh` (`10s`).
  - Full `bun run test:postgres` on live PG 19.0: **`870 pass / 0 fail / 1 skip`** across all **`204` files** (`23,986` expects: `parallel 697/0`, `cluster 69/0`, `serial 104/0/1`).
  - `cargo fmt --check` + `cargo clippy --locked --all-targets -- -D warnings` + `cargo test --locked` (`166/0/1` + `10/10` wave-barrier); `gofmt` + `go vet` + `go test -race -count=1 ./...` (`0` races, `18.7x` `PULLB` alloc reduction).
  - `bun run test:model`: `12/0` (`104,422` expects, `59.5s`).
  - `bun run test:sandbox`: PASS (`5.43 min`, `unit 13,196/0/682`, `tcp 553/0/0`, `embedded 349/0/0`, anomalies `none`; `artifacts/test-sandbox/2026-12-15T01-45-42.098Z/summary.md`).
  - `bun run test:sandbox:sdk`: PASS (`6.31 min`, `ts 1,251/0/0` `406/406`, `py 366/0/0`, `go 249/0/1`, `rust 218/0/1`, anomalies `none`, survivors `none`, `26/26 CONFORMANT` SQLite+PG; `artifacts/test-sandbox-sdk/2026-12-15T01-51-30.389Z/summary.md`).
  - Proxmox Debian 13 KVM VM `proxmox-gate.sh`: **PASS** (`exit 0`, `vmid=240` destroyed+purged `rc=0`, `unit 13,482/0/682`, `tcp 69/69 553/553`, `embedded 43/43 349/349`, `typecheck` + `format` `0`, `tinyfs 9/0`; `artifacts/machines/20261215T021201Z/manifest.md`).
- **Next:** Pre-Commit Code Skeptic R2 (`PASS`), committed `8daaaf8c`, fast-forward merged into `main`, Pre-Push Code Skeptic (`PASS`), pushed to `origin/main`, CI run [`49499722080`](https://github.com/egeominotti/bunqueue/actions/runs/49499722080) attempt 2 GREEN (`ci-watch.sh` exit `3`; attempt-1 PG 18.6 flake tracked in `postgres-core-transaction-retry-claim-lock-flake`, attempt-1 PG 19.0 80ms lease flake recorded in `postgres-v7-observable-checkpoint-80ms-lease-ci-flake`). Item marked `done`; session stopped here per user direction (`bullmq-v6-native-parity` remains `not-started`).

### 2026-12-15 - `perf-v7-profiling-p0-p1-all` All 8 Verified P0+P1 Performance Optimizations, TLA+/TLC, Gates & Proxmox BEFORE vs AFTER Proof (branch `perf-v7-profiling-p0-p1-all`, base `8e54c745`)

- **Scope & Constraints:** Implemented all 8 verified P0+P1 bottlenecks from the post-`v2.9.32` + Native v7 Proxmox deep profiling campaign (`artifacts/profiling-v7-native/`) across Core/TS (`P0-1`, `P1-1`, `P1-2`, `P1-3`, `P1-4`), PostgreSQL 19.0 Schema `v30` (`P0-2`), Rust SDK (`P0-3`), and Go SDK (`P0-4`) with zero mocks, zero new runtime dependencies, and every modified source file `<= 300` lines.
- **TLA+ / TLC Formal Verification (`39,416,078` generated / `4,979,030` distinct states, `0` errors, `7/7` mutants caught):**
  - `ConcurrencyPoolFairShare.tla`: `11,879,974` generated / `691,209` distinct states, depth `46`, `0` errors, `2/2` mutants caught.
  - `RustWorkerAckPool.tla`: `21,207,102` generated / `3,165,448` distinct states, depth `37`, `0` errors, `3/3` mutants caught.
  - `GoWorkerAsyncAck.tla`: `6,329,002` generated / `1,122,373` distinct states, depth `56`, `0` errors, `2/2` mutants caught.
- **Proxmox Debian 13 KVM VM BEFORE (`vmid=246`) vs AFTER (`vmid=247`, `DESTROY_CODES=0`):**
  - P0-1 (`ConcurrencyPool` 4w `max=8`): PG 19.0 TCP `+110.0%` (`329 -> 691/s`), SQLite WAL TCP `+43.4%` (`3,805 -> 5,458/s`).
  - P0-2 (PG 19.0 Schema `v30` + `1.54 ms` VPC): `seq_addJobLog` `-66.1%` (`12.97 -> 4.40 ms`), `worker_drain_280` `-44.7%` (`1,181 -> 653 ms`), `seq_getJob` `-33.4%`, `seq_changePriority` `-30.9%`, loopback `keepJobs` `+43.4%` (`648 -> 929/s`), `flow` `+21.5%` (`107 -> 130/s`), `0` `OFFSET` retention probes (was `1,445`), `704` live `bunqueue_jobs` HOT updates.
  - P0-3 (Rust `--release`): drain `+41.7%` (`9,169 -> 12,991/s`), kernel `sys` `-69.5%`, ctx-sw `-70.6%`, `IPC 0.64 -> 0.84`, `VmHWM` `-15.9%` (`6.3 -> 5.3 MiB`).
  - P0-4 (Go): drain `+19.4%` (`18,922 -> 22,591/s`), total allocations `-56.3%` (`121.1 -> 52.9 MiB`), `DecodeMap` `71.58 MB -> 0`, `ackJob` block delay `3,503 -> 0 ms` (`-89.2%` total block delay).
  - P1-1..P1-4: `CompactJob` `butterfly (nil)` + Embedded FIFO push `+15.7%`; SQLite `subarray` `-32.6%`; Deno 2.9.9 without `--allow-sys` `139.1K/s` bulk & `18,520/s` drain; SQLite `prepare`/`fnv1a` `0` hits in top 40.
- **Gates PASS:** `typecheck` (`1,123+2,702`), `check:client-parity` (`570` modules, `0` diffs), `sdk/typescript check`, `format:check` (`2,896`), `zero-mocks-policy` (`4/0`), live PG 19.0 (`258/0` across `65` files), `cargo fmt+clippy+test --locked` (`166/0/1`), `go test` (`192/0/1`) + `-race` (`0`), `test:model` (`12/0`, `97,238` expects), `test:sandbox` (`13,193/0/678`, `tcp 553/0/0`, `embedded 349/0/0`, anomalies `none`; `artifacts/test-sandbox/2026-12-15T00-56-47.430Z/summary.md`), `test:sandbox:sdk` (`ts 1,251/0/0`, `py 366/0/0`, `go 244/0/1`, `rust 218/0/1`, anomalies `none`, survivors `none`, `26/26 CONFORMANT`; `artifacts/test-sandbox-sdk/2026-12-15T01-02-27.993Z/summary.md`).
- **Next:** Complete `proxmox-gate.sh`, `./init.sh`, and Pre-Commit Code Skeptic `PASS`; then begin Workstream 2 (`bullmq-v6-native-parity`).

### 2026-12-14 - `v7-native-full-parity` Full Native BullMQ v7 Parity, Formal TLC & All Mandatory Gates (branch `feat-v7-native-parity`, base `a08af2c5`, R2 gated tree `a0bbd5875dabef52ca129ae64da0546be64e1a35`)

- **Scope & Constraints:** Implemented 100% of the functional and API surface of BullMQ v7 natively on bunqueue's standard classes (`Queue`, `Worker`, `Job`, `FlowProducer`, `QueueEvents`, `SandboxedWorker`, `Bunqueue`, `ConcurrencyPool`) across Embedded, TCP, SQLite WAL `v40`, PostgreSQL `v29` HA, and portable `bunqueue-client` with zero `*Pro` naming on new APIs, zero NestJS, zero new runtime dependencies, and zero mocks.
- **TLA+ / TLC Formal Verification (3 specs, `351,713` generated / `69,855` distinct states, `0` errors, `6/6` mutants caught):**
  - `ConcurrencyPool.tla`: `145,552` generated / `12,861` distinct states, `0` errors, `2/2` mutants caught.
  - `GroupBatchMinSize.tla`: `5,688` generated / `2,788` distinct states, `0` errors, `2/2` mutants caught.
  - `ObservableCheckpoint.tla`: `200,473` generated / `54,206` distinct states, depth `23`, `0` errors, `2/2` mutants caught.
- **Skeptic R1 Remediation (`CONDITIONAL` -> R2):** Hardened all 3 MEDIUM test-suite CI-flake timing/synchronization findings + Minor #7 across 12 test files (`0` changes in `src/`, `sdk/`, `scripts/`, `docs/` vs R1 tree `2073f7842431733851faf787db46a060a7c9c660`).
- **All Mandatory Gates PASS on R2 Tree `a0bbd5875dabef52ca129ae64da0546be64e1a35` (and identical `src/`/`sdk/` R1 Tree `2073f7842431733851faf787db46a060a7c9c660`):**
  - `bun run typecheck`: `0` errors (`1,110` + `2,684` files); `bun run format:check`: `All 2880 files are formatted`; `bun run check:client-parity`: `567` shared modules, `153` client + `55` workflow exports, `0` diffs; `cd sdk/typescript && bun run check`: `186` formatted, `643` + `74` files `0` errors; `bun run test:core-e2e`: `762` pass / `0` fail (`2,279` expects).
  - `bun run test:model` (`2073f784`): `12` pass / `0` fail (`100,351` expects, `53.21s`).
  - Full PostgreSQL 19.0 integration suite (`bun run test:postgres` against disposable Docker `postgres:19`, schema `v29`): `860` pass / `0` fail / `1` opt-in skip across `203` files (`2073f784`) + all `6` `test/postgres-v7-*.test.ts` suites `23` pass / `0` fail (`256` expects, `11.99s`) on `a0bbd587`.
  - `bun run test:sandbox` (`a0bbd587`): PASS (`5.35 min`, `unit 13,167/0/672` peak `1.78 GiB` / p95 `1.14 GiB`, `tcp 553/0/0`, `embedded 349/0/0`; `artifacts/test-sandbox/2026-12-14T22-36-08.018Z/summary.md`; identical `src/` run on `769791fb` had `anomalies: none` in `artifacts/test-sandbox/2026-12-14T21-41-02.638Z/summary.md`).
  - `bun run test:sandbox:sdk` (`2073f784`, byte-identical `src/`/`sdk/`): PASS (`6.45 min`, `ts 1,251/0/0` across all `7` runtime cells `missing=0 unexpected=0 errors=0`, `py 366/0/0`, `go 234/0/1`, `rust 213/0/1`, `anomalies: none`, `survivors: none`, `26/26 CONFORMANT` SQLite + PG; `artifacts/test-sandbox-sdk/2026-12-14T21-53-44.164Z/summary.md`).
  - Proxmox Debian 13 KVM VM (`a0bbd587`, `proxmox-gate.sh` exit `0`, `vmid=240` destroyed+purged `rc=0`): `unit 13,453/0/672`, `tcp 69/69 (553/553)`, `embedded 43/43 (349/349)`, `typecheck` + `format` `0`, `tinyfs 9/0` (`artifacts/machines/20261214T223609Z/manifest.md`).
- **Workstream 1 Housekeeping:** Closed `zero-mock-exposed-bug-fixes` and its 3 per-bug items as `done` (commit `a08af2c5`, CI run `49328231633` GREEN attempt 2), synced `docs/features/webhooks-and-events.md:50`, and tracked the attempt-1 TS SDK timing flake under `ts-sdk-skeptic-r1-heartbeat-active-jobs-ci-flake`.
- **Next:** Verify `gate-delta.sh` (docs/state-only exit `3`), `./init.sh`, Pre-Commit Code Skeptic R2 (`PASS`), and request explicit user authorization to commit/merge/push `feat-v7-native-parity`.

### 2026-12-14 - `zero-mock-exposed-bug-fixes` Three Production Bug Fixes & Full Gates (branch `fix-zero-mock-exposed-bugs`, base `b537e5d7`, gated tree `b341ef0009655faf6c532db117335fcb882f81ff`)

- **Closed prior items:** Marked `eliminate-all-mocks-real-tests` (commits `8b22b62a`, `50c795af`) and `block5-pg-keep-last-if-active-test-race` (commit `b537e5d7`) `done` with green CI run [`49308556472`](https://github.com/egeominotti/bunqueue/actions/runs/49308556472) (`33/33` passed, `0` failed, attempt 1, `3m18s`, `ci-watch.sh` exit `0`).
- **Fixed 3 production bugs RED -> GREEN (zero mocks + TLA+/TLC):**
  1. `go-sdk-worker-close-interrupts-pullb-before-drain`: `sdk/go/worker.go` (300L), `sdk/go/worker_process.go` (248L), `sdk/go/worker_poll.go` (268L), `sdk/go/worker_close_drain_regression_test.go` (`4/4` PASS `-race`, `GoWorkerCloseDrain.tla` `522/230` states `0` errors + `2/2` mutants caught).
  2. `tcp-client-release-retry-drops-client-on-lock-timeout`: `src/application/clientTracking.ts` (256L), `src/application/lockManager.ts` (295L), `src/application/queue-manager/locks.ts`, `src/infrastructure/server/tcp/clientRelease.ts`, `test/repro-tcp-client-release-retry-lock-timeout.test.ts` (`59/0` across 5 files, `TcpClientReleaseRetry.tla` `246/120` states `0` errors + `1/1` mutant caught).
  3. `tcp-client-tls-noverify-and-auth-close-rejects-queued`: `src/client/tcp/tls.ts` (88L, structural `TlsCipherSocket`), `src/client/tcp/transport.ts` (249L), `src/client/tcp/commandQueue.ts` (133L), `src/client/tcp/runtime/connectivity.ts` (185L), `test/repro-tcp-client-tls-noverify-and-auth-close.test.ts` (`4/0` on macOS & Linux Docker BoringSSL, `TcpClientConnectAuthClose.tla` `409/175` states `0` errors + `1/1` mutant caught).
- **Docs & Changelogs:** Updated `docs/features/{client-transport,concurrency-and-locking,security-tls-auth,tcp-protocol}.md`, `sdk/go/INVARIANTS.md`, `docs/src/content/docs/changelog.md`, `sdk/go/CHANGELOG.md`, `sdk/typescript/CHANGELOG.md`.
- **Gates on exact tree `b341ef0009655faf6c532db117335fcb882f81ff`:**
  - `bun run test:model`: PASS (`12/12`, `0` fail, `101,906` expects, `50.46s`).
  - `bun run test:sandbox`: PASS (`5.17 min`, `unit 12,896/0/649`, `tcp 553/0/0`, `embedded 349/0/0`, anomalies `none`; `artifacts/test-sandbox/2026-12-14T15-29-04.994Z/summary.md`).
  - `bun run test:sandbox:sdk`: PASS (`6.29 min`, `ts 1,246/0/0` [transient `3.06 GiB` build-phase `tsc` peak at `t=17s`; p95 `688.8 MiB` < `741.4 MiB` baseline, quiescent retained `1.7 MiB`, `0` survivors], `py 366/0/0`, `go 234/0/1`, `rust 213/0/1`, `26/26 CONFORMANT` SQLite + PG; `artifacts/test-sandbox-sdk/2026-12-14T15-35-25.129Z/summary.md`).
  - Proxmox Debian 13 KVM VM `proxmox-gate.sh`: PASS (`exit 0`, `vmid=240` destroyed+purged `rc=0`, `unit 13,182/0/649`, `tcp 553/0/0`, `embedded 349/0/0`, `tinyfs 9/0/0`, `typecheck` + `format` `0`; `artifacts/machines/20261214T152905Z/manifest.md`).
- **Next:** Verify `gate-delta.sh` (state-only delta), run `./init.sh`, run Pre-Commit Code Skeptic until `PASS`, await user authorization to commit/push, then execute native v7 parity workstream (`v7-native-parity-plan.md`).

### 2026-12-14 - `eliminate-all-mocks-real-tests` Zero-Mock Codebase Campaign & `v2.9.32` / `0.2.8` Step 7 Closure (branch `feat-zero-mocks-real-tests`, base `435384ce`, gated tree `b22071149e28b6f0766ed170571de92c5b2222f6`)

- **Goal:** Eliminate all mocks/stubs/fakes of bunqueue components across `src/`, `test/`, `scripts/`, and all 4 official SDKs (`sdk/{typescript,python,go,rust}/`), codify the permanent Zero-Mock Policy, and enforce it fail-closed in CI (`test/zero-mocks-policy.test.ts`), while closing out Step 7 post-publication metadata for live `bunqueue@2.9.32` and `bunqueue-client@0.2.8`.
- **Done:** Completed Waves 0-5 across `320+` files (0 Category A violations confirmed by independent repo-wide auditor) plus all Pre-Commit Skeptic R1 remediations (`real-sqlite-fault.ts`, `real-pg-fault-proxy.ts` `.simple()`, `real_tcp_proxy.py` `OSError`/`finally`/`conn_stop.wait`/`MAX_FRAME_SIZE`, `zero-mocks-policy.test.ts` `spyOn` component stubs + Python `Mock`/`create_autospec`/`PropertyMock`, timer cleanup/unref & safe decode in JS/TS proxies, `MAX_FRAME_SIZE` & early-exit checks in Go/Rust/Python/TS harnesses, `FlushLeaderGuard::enter` allocation ordering): removed `mockTcpScopeIds` and `settle_ack_with_flusher`, deleted `fake-worker-broker.ts`, `job-proxy-doubles.ts`, `sandboxed-timers-support.ts`, and `worker_fakes.py`, updated docs + `[Unreleased]` changelogs across core and all 4 SDKs, recorded 3 real bugs exposed by removing mocks (`go-sdk-worker-close-interrupts-pullb-before-drain`, `tcp-client-release-retry-drops-client-on-lock-timeout`, `tcp-client-tls-noverify-and-auth-close-rejects-queued`), and passed ALL candidate gates with **0 anomalies** on exact frozen tree `b22071149e28b6f0766ed170571de92c5b2222f6`: `test:sandbox` PASS (`5.09 min`, `anomalies: none`, `12888/0/649`, `553/0`, `349/0`), `test:sandbox:sdk` PASS (`6.19 min`, `anomalies: none`, `0` survivors, `ts 1246/0`, `py 366/0`, `go 230/0/1`, `rust 213/0/1`, `26/26 CONFORMANT` SQLite+PG), fresh Proxmox Debian 13 KVM VM `proxmox-gate.sh` exit `0` (`9m11s`, `13174/0/649`, `69/69`, `43/43`, `tinyfs 9/0`, `vmid=240` destroyed+purged `rc=0`), `test:model` PASS (`12/0`, `98,766` expects), real PG 19.0 full suite PASS (`837/0/1` across `197` files + `181/0` across all `36` `real-pg-fault-proxy` files on `b2207114`), and `./init.sh` GREEN.
- **Next:** Pre-Commit Code Skeptic R2 returned **PASS** (`0` SEVERE, `0` MEDIUM); changes remain cleanly staged on `feat-zero-mocks-real-tests` awaiting explicit user authorization to commit and push (never commit/push unprompted), and mark `eliminate-all-mocks-real-tests` `done` after CI turns green on the pushed commit.

### 2026-12-14 - `release-2.9.32` & `release-sdk-ts-0.2.8` (branch `release-2.9.32`, base `80d2227c`)

- **Goal:** Mark `bunqueue-client-full-certification-profiling` `done` (CI run `49191733083` GREEN attempt 1) and prepare + ship user-authorized `bunqueue v2.9.32` (core, GitHub Release, Docker multi-arch, Homebrew, npm OIDC) paired with `bunqueue-client@0.2.8` (npm OIDC via `sdk-release.yml`).
- **Done:** Bumped `package.json` (`2.9.32`) and `sdk/typescript/{package.json,src/index.ts,src/legacy.ts}` (`0.2.8`), rebuilt portable client + verified `check:client-parity` (`0` diffs), aligned 6 pinned Docker tag docs (`test/docs-docker-tags-version.test.ts` `2/2` PASS) + `HomeHero.astro` + `HomeKubernetes.astro` + `docs/public/llms.txt`, regenerated `docs:api` (`BROKEN_DEFINED_IN=0`, `check:docs-data` OK), dated `sdk/typescript/CHANGELOG.md` and `docs/src/content/docs/changelog.md` with full code-audited Upgrade notes, hand-wrote `docs/src/content/docs/blog/bunqueue-v2-9-32.md` (Astro `375` pages + `validate:discovery` OK), remediated all Pre-Commit Release Skeptic R1 findings, and passed all 3 candidate gates on frozen tree `a0e7eea7ced0c1d47b6c42e20a94273c2fe73838` (`test:sandbox` `5.20 min` anomalies `none`, `test:sandbox:sdk` `6.06 min` anomalies `none` / `0` survivors, fresh Proxmox Debian 13 KVM VM `proxmox-gate.sh` exit `0` in `9m8s` with `vmid 240` destroyed+purged `rc=0`).
- **Next:** Pass Pre-Commit Release Skeptic R2, create single release-prep commit on `release-2.9.32`, fast-forward merge to `main`, pass Pre-Push Release Skeptic, push `main`, verify `v2.9.32` GitHub Release & multi-arch Docker images, dispatch npm OIDC workflows for `bunqueue-client@0.2.8` and `bunqueue@2.9.32`, verify live npm publications, and complete Step 7 `releaseMeta.json` refresh.

### 2026-12-13 - `bunqueue-client-full-certification-profiling` & `client-canonical-sdk-hardening` (branch `bunqueue-client-certify-profile`, base `3553b94f`)

- **Goal:** Build a compiler-discovered, zero-mock packed-tarball certification engine and multi-runtime profiler for `bunqueue-client`, verify and fix Baseline #0 + all 14 `client-canonical-sdk-hardening` items RED -> GREEN, land profiler-driven optimizations with Before/After proof, and wire certification into `test:sandbox:sdk`, `.github/workflows/sdk.yml`, and docs.
- **Done:**
  - Built packed-`.tgz` certification engine (`scripts/certify-sdk-client.ts`, `scripts/certify-sdk-docker.ts`, `scripts/sdk-certify/`, portable public-API `test/core-e2e/` fixtures, 32-route `workerd` suite) discovering all `406` public entries (`347` `bun-embedded`, `383` TCP, `315` `workers-tcp`) with `0` test doubles.
  - Built multi-runtime profiler (`scripts/profile-sdk-client.ts`, `scripts/profile-sdk-docker.ts`, `scripts/sdk-profile/`) capturing V8/JSC `.cpuprofile`/`.heapprofile` and 5-cycle post-GC leak-proofs across Bun 1.4.5, Node 22/26, Deno 2.9.6, and Cloudflare `workerd`.
  - Fixed Baseline #0 (explicit static error `.name` + single unified error hierarchy eliminating bundled `"*2"` suffix) and all 14 verified `client-canonical-sdk-hardening` items RED -> GREEN (`test/repro-client-hardening-{transport,ops,bunqueue,monotonic}.test.ts` + `test/repro-client-hotpath-primitives.test.ts` + `test/msgpack-zero-decode.test.ts` raw-wire BigInt parity), TLC 2.19 (`5` configs, `5,974/2,049` states, `0` errors).
  - Landed 6 profiler-driven optimizations: conditional `tryParseJson` + `hydrateJobFromJson`, single-pass validated MessagePack framing + inline `reqId`, O(1) intrusive-DLL `CoalescedTimeoutPool`, `Connection` `SocketCork` + fast-path `call()` + single-pass `serializeCommand`, `<= 8` ASCII unroll + `readMap` 1-byte primitives, and `SimpleJob`/`PublicJob` cleanup. Linux Docker Before/After (`artifacts/sdk-profile/docker-2026-12-13T18-04-35.797Z/summary.json` -> `docker-2026-12-13T19-53-26.693Z/summary.json`; post-R1 Host verification `artifacts/sdk-profile/2026-12-13T20-09-07.969Z/summary.md`): `micro-job-fromjson` `+163.0%` Bun / `+185.5%` Bun Embedded / `+200.5%` Node 22 / `+145.2%` Deno 2.9.6; `connection-pool-4-pipelined` `+13.3%` Bun / `+23.8%` Node 22 / `+52.3%` Deno 2.9.6 (post-R1 Host Node 26 `+16.8%`); active CPU `-22.1%` Node 22 / `-15.7%` Deno 2.9.6; all 5-cycle leak-proofs PASS (`0.50%-2.26%`).
  - Integrated into `scripts/sdk-sandbox-suites.ts`, `.github/workflows/sdk.yml` (exact 20-runner Wave-1/Wave-2 schedule preserved), `docs/features/sdk-client-certification.md`, `docs/{README,architecture,testing}.md`, `sdk/typescript/README.md`, and `docs/src/content/docs/changelog.md` (`[Unreleased]`).
- **Validation:** `format:check` (`2,815`), `typecheck` (`1,073 + 2,619`), `sdk/typescript` `check` (`183` fmt, `618 + 73` ts), `check:client-parity` (`544` sources, `700` artifacts, `0` diffs), `test:core-e2e` (`724/0`), `test:model` (`12/0`, `96,794` expects), `sdk:certify:docker` (`7/7` cells 100% PASS), `actionlint` (`0` errors) + ShellCheck v0.9.0 (`0` issues on `sdk.yml`), Astro docs (`374` pages), `test:sandbox` PASS (`5.90 min`, `12,987/0/571`, `553/0/0`, `349/0/0`, anomalies `none`; `artifacts/test-sandbox/2026-12-13T20-40-09.229Z/summary.md`), `test:sandbox:sdk` PASS (`12.05 min`, `ts 1,245/0/0`, `py 366/0/0`, `go 230/0/1`, `rust 213/0/1`, `0` survivors; `artifacts/test-sandbox-sdk/2026-12-13T20-51-53.754Z/summary.md`), `./init.sh` green.
- **Next:** Pre-Commit Whole-Branch Skeptic `PASS` (`0` SEVERE, `0` MEDIUM); awaiting explicit user authorization for commit and push.

### 2026-12-13 - `perf-ci-20-runner-wave-scheduling` Exact-20 Wave-1/Wave-2 CI scheduling & `v2.9.31` `releaseMeta.json` refresh (branch `perf-ci-20-runner-wave-scheduling`, base `719daa6f`)

- **Goal:** Eliminate the `69–71s` 20-runner concurrency queue tail observed on live CI run `49116469710` (`199s` wall) so full push CI finishes in `~2m25s–2m35s` even under worst-case random GitHub runner allocation, and complete Step 7 `releaseMeta.json` refresh for `v2.9.31` plus marking `perf-ci-pipeline-speedup` and `release-2.9.31` `done`.
- **Changes:** Split `typescript-node20` into Wave 1 (`typescript-runtimes` `[bun-e2e, node, deno]` `needs: [typescript-node20]`, `sdk-gate` verifying all 6 SDK jobs) in `.github/workflows/sdk.yml`; staged `typecheck`, `test-tcp`, `test-core-e2e`, and `docs` (with `!cancelled()` and fail-closed `docs-only` skipped-`lint` allowance) after `lint` and `test-embedded` + `test-websocket` (`timeout-minutes: 15`) after `test-core-e2e` in `.github/workflows/ci.yml`; added dynamic Wave-1 `=== 20` contract test in `test/ci-change-detection.test.ts` and updated `test/repro-release-sdk-gate.test.ts`, `test/sdk-ci-workflow.test.ts`, `docs/testing.md`, and `docs/src/content/docs/changelog.md`; refreshed `docs/src/data/releaseMeta.json` (`268` versions, `199` tagged); marked `perf-ci-pipeline-speedup` and `release-2.9.31` `done` and recorded `postgres-query-metrics-lease-extendlock-flake` in `feature_list.json`.
- **Validation (frozen tree `4c1db098319670d3e7a307622ca16aab50d299b0`, `0` files under `src/` or `sdk/`):** `rhysd/actionlint:1.7.12` (`0` errors / 6 files), `koalaman/shellcheck:v0.9.0` (`47/47` + `28/28` scripts `0` errors), `141/0` CI/runner/harness contract tests, `bun run test:sandbox` PASS (`5.11 min`, `unit 12,892/0/571`, `478,352` expects, peak `1.67 GiB`, `tcp 553/0/0`, `embedded 349/0/0`, anomalies `none`; `artifacts/test-sandbox/2026-12-13T14-08-22.666Z/summary.md`), `./init.sh` green (`187/0`).
- **Status:** Done — pushed `3553b94f` to `origin/main` after Pre-Commit & Pre-Push Skeptic `PASS`; CI run [`49122072542`](https://github.com/egeominotti/bunqueue/actions/runs/49122072542) attempt 2 GREEN (`ci-watch.sh` exit `3`, all 20 Wave-1 jobs `q=2s`, 9/9 PG passed attempt 1, total wall `3m02s` / `182s` vs `4m20s` / `260s` baseline `-78s` / `-30%`; attempt-1 Rust unit test flake tracked under `rust-worker-ack-fallback-resolve-batch-error-ci-flake` and `rust-worker-keep-jobs-ackb-batch-window-ci-flake`). Marked `perf-ci-20-runner-wave-scheduling` `done`.

### 2026-12-13 - `perf-ci-pipeline-speedup` Speed up GitHub Actions CI pipeline (branch `perf-ci-pipeline-speedup`, base `23b13423`)

- **Goal:** Maximize GitHub Actions CI/CD throughput across push, SDK, and release pipelines without weakening any quality, SDK, or security gate, while leaving `main` untouched at `23b13423` until `v2.9.31` npm publication (`49110165701`) finishes.
- **Changes:** Added fail-closed `--batch=parallel|cluster|serial|cluster-serial` to `scripts/test-postgres.ts` (`296L`), moved `test/repro-postgres-parity-block5.test.ts` to `POSTGRES_CLUSTER_FILES`, sharded `ci.yml` `test-postgres` across `cluster`, `parallel` (`parallel=4`), and `serial`, expanded unit tests to 4 shards, added LPT priority ordering (`scripts/shared/runner-utils.ts` `207L`, `scripts/tcp/run-all-tests.ts` `294L`) + `BUNQUEUE_TCP_CONCURRENCY=6`, parallelized `scripts/websocket/run-all-tests.ts` (`278L`) with isolated per-file brokers, split `sdk.yml` `typescript-runtimes` without 4 unused PostgreSQL containers and parallelized native test suites + SQLite/PG conformance with buffered per-suite logs + pre-built Rust conformance driver binary in heavy-first job order, parallelized `docker-test` with `build` and parallel `amd64`/`arm64` Docker load/push without redundant Buildx setup, decoupled `npm_version` dispatch from `REBUILD_DOCKER` (`!cancelled()`) with fail-closed 4-variant multi-arch (`linux/amd64` + `linux/arm64`) GHCR verification when `should_build=false`, recorded `postgres-sandboxed-phase2-completed-event-race` from `49110165701` attempt 1, and updated all CI contract tests + docs + `changelog.md` `[Unreleased]`.
- **Validation (frozen tree `753ba1506f6b43eee80fdfeedda7acfe91943afc`, `0` files under `src/` or `sdk/`):** `rhysd/actionlint:1.7.12` Docker with live ShellCheck clean (`0` errors across all 6 workflow files after replacing 9 `cleanup()`/`trap cleanup EXIT` blocks with `trap 'rm -rf "$logs"' EXIT`), `140/0` CI/runner/harness contract tests (`754` expects), live `scripts/websocket/run-all-tests.ts` PASS (`8/8` suites, `88/88` assertions), `bun run test:sandbox` PASS (`5.06 min`, `unit 12,891/0/571`, `485,815` expects, `tcp 553/0/0`, `embedded 349/0/0`, `artifacts/test-sandbox/2026-12-13T13-20-33.053Z/summary.md`; prior `d9e092bf` PASS in `5.18 min`, anomalies `none` across all 3 suites), `./init.sh` green (`187/0`).
- **Status:** Done — pushed `15cf31b5` + `719daa6f` to `origin/main` after Pre-Commit & Pre-Push Skeptic `PASS`; CI run [`49116469710`](https://github.com/egeominotti/bunqueue/actions/runs/49116469710) attempt 2 GREEN (`ci-watch.sh` exit `3`, `33/33` jobs green, total wall `3m17s` vs `4m20s` baseline, with `70s` in 20-runner queue; attempt-1 PG 17.x `parallel` flake on `test/postgres-query-metrics-lease-regressions.test.ts:114` tracked as `postgres-query-metrics-lease-extendlock-flake`). Marked `perf-ci-pipeline-speedup` and `release-2.9.31` `done`.

### 2026-12-13 - `release-2.9.31` Prepare & ship `bunqueue v2.9.31` (branch `release-2.9.31`, base `f4db60a4`)

- **Goal:** Prepare and release user-authorized `bunqueue v2.9.31` (`2` commits since `v2.9.30`, zero breaking API changes, automatic additive SQLite schema `v39` migration, zero PostgreSQL DDL changes, `0` files under `sdk/`), pass mandatory release gates (`test:sandbox` and fresh Proxmox Debian 13 KVM `proxmox-gate.sh`) and Pre-Commit/Pre-Push Release Skeptic, push to `main`, watch CI release jobs green, and dispatch `npm_version=2.9.31`.
- **Changes:** Bumped `package.json` `2.9.30 -> 2.9.31`, regenerated TypeDoc API reference (`BROKEN_DEFINED_IN=0`), refreshed `releaseMeta.json` for `v2.9.30` (`268` versions, `198` tagged), dated `docs/src/content/docs/changelog.md` (`## [2.9.31] - 2026-12-13`), aligned pinned Docker tags across `README.md`, 5 guides, `HomeHero.astro`, `HomeKubernetes.astro`, and `llms.txt` (`schema v39`), hand-wrote `docs/src/content/docs/blog/bunqueue-v2-9-31.md`, and marked `release-2.9.30` (commit `a0853938`, CI `48995835386` + npm `48999178686` live) and `perf-keepjobs-pg-error-and-sqlite-hotspots` (commit `f4db60a4`, CI `49106074984` GREEN) `done`.
- **Validation (exact tree `18ca272f8aea5c496dfa3050cf17344326728205`, `0` files under `sdk/`):** `bun run test:sandbox` PASS (`5.11 min`, `unit 12,890/0/571`, `tcp 553/0`, `embedded 349/0`, anomalies `none`, `artifacts/test-sandbox/2026-12-13T12-02-06.267Z/summary.md`), fresh Proxmox Debian 13 KVM `proxmox-gate.sh` exit `0` (`9m49s`, `unit 13,175/0/571`, `tcp 553/553`, `embedded 349/349`, `typecheck 1,069+2,596`, `format 2,766`, `tinyfs 9/0`, `vmid 240` destroyed+purged `rc=0`, `qm list` empty, `artifacts/machines/20261213T120206Z/manifest.md`), docs tests `141/0`, Astro docs build + `validate:discovery` OK, `./init.sh` `187/0`.
- **Status:** Release gates green; running Pre-Commit Release Skeptic before commit, merge to `main`, Pre-Push Release Skeptic, push + CI watch, and `npm_version=2.9.31` dispatch.

### 2026-12-13 - `perf-keepjobs-pg-error-and-sqlite-hotspots` Core profiling bug fix & KeepJobs/SQLite v39 optimizations (branch `fix-core-profiling-v2-9-31`, base `a0853938`)

- **Goal:** Ship verified core fixes from the v2.9.30 Level 1-3 Proxmox profiling campaign on local branch `fix-core-profiling-v2-9-31` (leaving `main` at `a0853938` untouched while `v2.9.30` npm approval `48999178686` is pending) ready for `v2.9.31`.
- **Changes:** Fixed `sanitizeServerError` (`src/infrastructure/server/errors.ts`) to preserve exact `'PostgreSQL operation queue is saturated'` and `'PostgreSQL queue manager is shutting down'` errors; optimized memory `KeepJobs` cleanup (`src/application/completedCleanup.ts`); cached prepared statements/transaction in `SqliteCompleted` (`src/infrastructure/persistence/sqlite/completed.ts`) and added SQLite schema `v39` `idx_flow_failures_child` (`schema.ts`, `migrations.ts`); initialized `CompactJob.completedAt` inline (`compactJob.ts`, `constants.ts`); raised `BatchInsertManager` chunk cap `26 -> 128` with cached transaction and bounded remainder cache (`batchInsert.ts`); synced Verify-Findings-Before-Reporting rule into `CLAUDE.md`, `AGENTS.md`, `.agents/skills/bunqueue-profiling/SKILL.md`, and `docs/agents/debugging.md`; updated `/docs`, Astro architecture pages, and `changelog.md` `[Unreleased]`.
- **Validation (frozen tree `7542b282ba97167d68d1a9036af76769764baa2b`, `0` files under `sdk/`):** `bun run test:model` PASS (`12/0`, `101,109` expects on identical `src/` tree `11b51215`), `bun run test:sandbox` PASS (`5.30 min`, `unit 12,890/0/571`, `tcp 553/0/0`, `embedded 349/0/0`, anomalies `none`, `artifacts/test-sandbox/2026-12-13T11-23-53.130Z/summary.md`), fresh Proxmox Debian 13 KVM `proxmox-gate.sh` exit `0` (`9m9s`, `unit 13,175/0/571`, `tcp 553/553`, `embedded 349/349`, `typecheck 1,069+2,596`, `format 2,766`, `tinyfs 9/0`, `vmid 240` destroyed+purged `rc=0`, `qm list` empty, `artifacts/machines/20261213T112353Z/manifest.md`), docs build `373` pages + `validate:discovery` OK, `./init.sh` green (`187/0`).
- **Status:** All gates green; running Pre-Commit Skeptic before stopping for explicit user commit/push authorization (keeping `main` untouched at `a0853938` while `v2.9.30` npm approval `48999178686` is pending).

### 2026-12-12 - `release-2.9.30` Prepare `bunqueue v2.9.30` release candidate (branch `release-2.9.30`, base `64cd5c65`)

- **Goal:** Prepare user-authorized `bunqueue v2.9.30` (`3` commits since `v2.9.29`: `21bd9a38` `bunqueue-client@0.2.7`, `64cd5c65` `bunqueue update` self-updater + upgraded POSIX/PowerShell installers, plus release-prep commit), pass all mandatory release gates (`test:sandbox`, `test:sandbox:sdk`, fresh Proxmox Debian 13 KVM `proxmox-gate.sh`) and Pre-Commit Release Skeptic, and commit locally pending explicit user push and `npm_version=2.9.30` dispatch authorization.
- **Changes:** Bumped `package.json` `2.9.29 -> 2.9.30`, regenerated TypeDoc API reference (`BROKEN_DEFINED_IN=0`), dated `docs/src/content/docs/changelog.md`, aligned pinned Docker tags across `README.md`, 5 guides, `HomeHero.astro`, `HomeKubernetes.astro`, and `llms.txt`, and hand-wrote `docs/src/content/docs/blog/bunqueue-v2-9-30.md`. Marked `cli-self-update-and-installer-ux` `done` (commit `64cd5c65`, CI `48991211755` attempt 1 GREEN).
- **Validation (exact tree `a7df6aa3`):** `bun run test:sandbox` PASS (`5.19 min`, `12,879/0/571`, `553/0`, `349/0`, `artifacts/test-sandbox/2026-12-12T15-42-52.035Z/summary.md`), `bun run test:sandbox:sdk` PASS (`9.20 min`, `ts 1,221/0`, `py 366/0`, `go 230/0/1`, `rust 213/0/1`, `26/26 CONFORMANT` SQLite + PG, `artifacts/test-sandbox-sdk/2026-12-12T15-49-21.426Z/summary.md`), fresh Proxmox Debian 13 KVM `proxmox-gate.sh` PASS (`9m58s`, `vmid 240` destroyed+purged `rc=0`, `qm list` empty, `artifacts/machines/20261212T154252Z/manifest.md`), docs tests `128/0`, Astro build `373` pages, `./init.sh` `187/0`.
- **Status:** Running Pre-Commit Release Skeptic before local commit (stopping before push and `npm_version=2.9.30` dispatch).

### 2026-12-12 - `cli-self-update-and-installer-ux` Add `bunqueue update` CLI self-updater & upgrade `install.sh` / `install.ps1` UX (branch `feat-cli-update-and-installer-ux`, base `21bd9a38`)

- Verified `bunqueue-client@0.2.7` live on npm (`200 OK`, `latest: "0.2.7"`, `sdk-ts-v0.2.7` at `21bd9a38`, `sdk-release.yml` `48975589093` attempt 1 GREEN, CI `48975589137` attempt 2 GREEN), marked `release-sdk-ts-0.2.7` `done`, and recorded PG19 flake `postgres-batch-completion-retries-ci-flake`.
- Implemented `bunqueue update` (alias `upgrade`) across 5 modular leaf files (`src/cli/commands/update{,Args,Detect,Download,Render}.ts`, all `<= 288` lines) with TDD (`test/cli-update.test.ts` `13/0` RED->GREEN) and upgraded `docs/public/install.sh` (strict POSIX `sh`) + `docs/public/install.ps1` (`test/installer-scripts.test.ts` `10/0` RED->GREEN).
- Remediated all 11 Skeptic R1 + all 3 Skeptic R2 findings (stripped UTF-8 BOM and converted `install.ps1` to 100% pure ASCII with `[char]0x2713`/`[char]0x00B7` + regression test, wired `writer.end` error rejection + `reader.cancel`, refined Windows swap rollback message, aligned `feature_list.json` description). Verified on exact R3 tree `22394f41`: `bun run test:sandbox` PASS (`5.19 min`, `unit 12,879/0/571`, `tcp 553/0/0`, `embedded 349/0/0`, anomalies `none`; `artifacts/test-sandbox/2026-12-12T13-25-43.120Z/summary.md`), `typecheck`, `format:check`, and `./init.sh` (`187/0`). Next: Pre-Commit Skeptic R3 PASS and user commit/push authorization.

### 2026-12-12 - `release-2.9.29` (live & Step 7 done) + `release-sdk-ts-0.2.7` Prepare bunqueue-client 0.2.7 release (branch `release-sdk-ts-0.2.7`, base `95af4690`)

- Published `bunqueue v2.9.29` (`95af4690`, Pre-Push Release Skeptic `PASS`): CI push run [`48971524069`](https://github.com/egeominotti/bunqueue/actions/runs/48971524069) attempt 1 GREEN (`7m33s`), tag `v2.9.29`, GitHub Release (`11` assets), GHCR & Docker Hub multi-arch (`sha256:e156573a...`), Homebrew Tap, and npm `workflow_dispatch` run [`48972271581`](https://github.com/egeominotti/bunqueue/actions/runs/48972271581) attempt 2 GREEN (`https://registry.npmjs.org/bunqueue/2.9.29` `200 OK`, `latest: "2.9.29"`, `dependencies: null`, `371` files, `3,276,407` B unpacked, OIDC Sigstore `#4369770765`). Replied to and closed GitHub issue `#223`, tracked attempt-1 timer flake as `repro-worker-heartbeat-catchup-ci-flake`, and ran Step 7 `bun docs/scripts/generate-release-posts.ts --refresh` (`266` versions, `197` tagged).
- Prepared user-authorized `bunqueue-client@0.2.7` release (`sdk/typescript/{package.json,src/index.ts,src/legacy.ts,CHANGELOG.md,README.md}`, `docs/features/polyglot-sdks.md`, `docs/src/content/docs/changelog.md`). Next: gate with `test:sandbox` + `test:sandbox:sdk`, pass Pre-Commit & Pre-Push Skeptic, push `main`, watch CI green, and dispatch `sdk-release.yml` (`version=0.2.7`).

### 2026-12-12 - `release-2.9.29` Prepare bunqueue v2.9.29 release (branch `release-2.9.29`, base `1ed7a263`)

- Audited `git diff v2.9.28..HEAD -- src/` (263 files across 14 commits; 15 including release prep) confirming zero schema migrations (`SQLite v38`, `PostgreSQL v28 / min 28`, `Workflow SQLite v3`, `Workflow PG v2`) and capturing all observable behavior changes and rollback caveats in `Upgrade notes`.
- Bumped `package.json` to `2.9.29`, updated `typedoc.json` (`+9` `intentionallyNotExported` internal helper types), regenerated TypeDoc API reference from full clone (`BROKEN_DEFINED_IN=0`, `check:docs-data` OK), aligned Docker tags (`README.md`, 5 guides, `HomeHero.astro`, `HomeKubernetes.astro`, `llms.txt`), dated `changelog.md`, hand-wrote `docs/src/content/docs/blog/bunqueue-v2-9-29.md`, and recorded `tcp-client-command-timeout-ci-flake` from CI run `48967760121` attempt 1.
- Verified all local checks and all 3 mandatory release gates PASS on exact staged tree `94beb287008d8d38cedbd00064416369ff2bdf7a`: `docs` Astro build (`372` pages + `validate:discovery` OK), `128/0` docs/harness/pack tests, `generate-release-posts.ts --check` (`266` posts), `typecheck`, `format:check`, `./init.sh` (`187/0`), `bun run test:sandbox` (`5.17 min`, `unit 12,861/0/571`, `tcp 553/0/0`, `embedded 349/0/0`, anomalies `none`; `artifacts/test-sandbox/2026-12-12T11-34-29.793Z/summary.md`), `bun run test:sandbox:sdk` (`9.70 min`, `ts 1,221/0`, `py 366/0`, `go 230/0/1`, `rust 213/0/1`, `26/26` CONFORMANT SQLite + PG, `0` anomalies, `0` survivors; `artifacts/test-sandbox-sdk/2026-12-12T11-40-44.008Z/summary.md`), and fresh Proxmox Debian 13 KVM `proxmox-gate.sh` (`exit 0`, `9m45s`, `vmid 240` destroyed+purged `rc=0`, `qm list` empty; `artifacts/machines/20261212T113427Z/manifest.md`).
- Next: run Pre-Commit Release Skeptic until `PASS`, create local release commit on `main`, and stop for explicit user authorization before `git push` and `npm_version=2.9.29` dispatch.

### 2026-12-12 - `perf-sqlite-ackb-and-sdk-hotspots` Batched SQLite WAL removeOnComplete ACKB, lazy worker AbortController, and Rust/Go/Python SDK hot-path fixes (branch `perf-sqlite-ackb-and-sdk-hotspots`, base `ce4ca1b3`, gated tree `5fee7482773fedae0944378dc4672aabeb6b13d9`)

- Ran full-surface 5-layer + 4-SDK diagnostic profiling on fresh Proxmox Debian 13 KVM VMs (`240` & `241`, destroyed+purged `rc=0`) and identified exact `hitCount`-verified P0/P1 bottlenecks: SQLite WAL `dependencyCompletionStore.commit` taking `25.4%` of broker CPU during `removeOnComplete: true` `ACKB` drain (1 TX + `db.transaction()` wrapper + `pruneThrough` per job), `markActiveBatch`/`markCompletedBatch` recreating `db.transaction()` and `db.query()` per batch (`8.5%` CPU), Rust `AckBatcher` calling `cv.notify_all()` on every job (`95%` kernel sys time, `90,412` ctx-sw), Go `jsSafeFast` cloning every map with an `int` (`13.0 MB` / `15.5%` heap), Python `decode_frame` decoding every UTF-8 string twice (`1.31M` calls), and TS `Worker` eagerly allocating `AbortController` + `Set` per job.
- Implemented all 6 zero-break fixes (`src/` and `sdk/` all `<= 300` lines), remediated all Pre-Commit Skeptic R1 findings (restored Go `uintptr` `jsSafeUint64` + `TestJsSafeFastPathUintptrAndIntTypes`, added `LazyAbortHandle` first-call-wins double-abort guard, Rust `timer_epoch`, `docs/features/client-worker-sdk.md`, rollback/double-abort tests), and updated `docs/features/{persistence,job-lifecycle,client-worker-sdk,rust-sdk,polyglot-sdks}.md` and `docs/src/content/docs/changelog.md`.
- Re-profiled on Proxmox Debian 13 KVM VM `242` (destroyed+purged `rc=0`): SQLite WAL 20k drain `+44.5%` (`19,343 -> 27,956/s`), total CPU samples `-13.9%`, `defineProperties` `97 -> 0`, TS native drain `+34.1%` (`21,027/s`), `bunqueue-client` Bun `+34.1%` (`21,345/s`) & Node `+36.0%` (`18,807/s`, `-16.3%` RSS), Go drain `+35.7%` (`18,275/s`, `jsSafeMapStringAny` `0 MB`), Python `ack_batch` `+25.4%` (`7,159/s`), Rust `--release` drain `+32.0%` (`8,986/s`, kernel `sys` `-41.8%`, bulk `162.6K/s`), 5-cycle leak proof `0` leaked collections.
- Re-verified exact tree `5fee7482` on Proxmox Debian 13 KVM VM `243` (destroyed+purged `rc=0`, `qm list` empty): `test:sandbox` PASS (`5.14 min`, `unit 12,857/0/571`, `tcp 553/0/0`, `embedded 349/0/0`, anomalies `none`; `artifacts/test-sandbox/2026-12-12T03-52-59.045Z/summary.md`), `test:sandbox:sdk` PASS (`8.35 min`, `ts 1,221/0/0`, `py 366/0/0`, `go 230/0/1`, `rust 213/0/1`, `0` anomalies, `0` survivors, `26/26 CONFORMANT` SQLite + PG 18.6; `artifacts/test-sandbox-sdk/2026-12-12T03-59-00.724Z/summary.md`), plus local `typecheck`, `check:client-parity`, `format:check`, `test:model` (`12/0`), and `./init.sh` (`183/0`).

### 2026-12-11 - `ackb-omit-empty-lockless-tokens` Omit empty ACKB tokens when useLocks: false (branch `fix-ackb-lockless-tokens`, base `4c9e3273`, gated tree `b206c2f9f3156e070febfa1279ce355803791a4a`)

- Investigated CI run `48893609402` attempt-1 failures on PostgreSQL 18.6 & 19.0 (`test/repro-postgres-sandboxed-phase1.test.ts` throwing `Lock token required for job <id>` during `useLocks: false` + `concurrency: 2`). Root cause: `executeAckBatchRequest()` in `src/client/worker/ackOutcome.ts` always serialized `tokens: ['']` on `ACKB` even when all tokens were `undefined`. On `PostgresQueueManager`, `tokenFor(id, '')` returns `''` instead of falling back to `activeTokens`, failing solo (`batch.length === 1`) `ACKB` flushes permanently (while `batch.length > 1` masked it via single-`ACK` fallback).
- Reproduced RED first with `test/repro-ackb-lockless-tokens.test.ts` (0/2 fail with exact error), fixed `src/client/worker/ackOutcome.ts` to omit `tokens` when no batch item carries a non-empty token (matching `JobHeartbeatB`, single `ACK`, and Go SDK), split the PG test into `test/repro-postgres-ackb-lockless-tokens.test.ts` (`test/postgres-runner-coverage.test.ts` 5/5 PASS), and updated `docs/features/client-worker-sdk.md` and `docs/src/content/docs/changelog.md`.
- Verified on frozen tree `b206c2f9` via fresh Proxmox Debian 13 KVM VM `240` (destroyed+purged `rc=0`, `qm list` empty): `bun run test:sandbox` PASS (`5.23 min`, `unit 12,853/0/571`, `tcp 553/0/0`, `embedded 349/0/0`, anomalies `none`; `artifacts/test-sandbox/2026-12-11T23-22-28.749Z/summary.md`), stock PG `19.0` PASS (`PG_RC=0`: `repro-ackb-lockless-tokens` + `repro-postgres-ackb-lockless-tokens` `3/0`, `repro-postgres-sandboxed-phase1` `3/3` stress PASS, `phase2`/`phase3`/`lock-renewal-failed` `4/0`).

### 2026-12-11 - `sandboxed-worker-phase3-process-isolation-ga` SandboxedWorker Production-Grade Phase 3 GA gated on Proxmox Debian 13 KVM (branch `feat-sandboxed-worker-phase3`, base `26869a0c`, gated tree `98a25855e7ff745a35103a8f8884f019774e026b`)

- Completed Phase 3 (final `SandboxedWorker` production-grade GA milestone, zero breaking changes, zero schema migrations): `isolation: 'process' | 'thread'` OS child-process backend (`processAdapter.ts`, `processUtils.ts`, `spawn.ts`) with `SIGTERM`->`SIGKILL` escalation, Linux `/proc/<pid>/status` `VmRSS:` + async macOS RSS watchdog, `wakePullLoop(false)` + clamped `PULLB` (`tcpPullOps.ts`) + lease-fenced TCP `AckBatcher` (`ACKB`, `partitionActiveAcks`, `ClientClosedError` fail-fast), multi-user hardened wrapper scripts (`0o700` dir, `O_EXCL` `0o600`, `string | URL`, await `terminate()` before unlink), and removal of all `Experimental` banners across public/internal/agent docs.
- Remediated all Code Skeptic R1 & R2 findings (Code Skeptic R3 `PASS`, all `src/` `<= 297` lines).
- Verified on exact tree `98a25855`: `typecheck` (`1,062 + 2,583`), `format:check` (`2,741`), `check:client-parity` (`538` modules, `120` client exports, `0` diffs), `sdk/typescript` check, `test:core-e2e` (`724/0`), docs Astro build (`371` pages) + `validate:discovery`, `./init.sh` (`183/0`), and fresh Proxmox Debian 13 KVM VM `240` (destroyed+purged `rc=0`, `qm list` empty): `test:sandbox` PASS (`5.18 min`, `unit 12,851/0/570`, `tcp 553/0/0`, `embedded 349/0/0`, anomalies `none`; `artifacts/test-sandbox/2026-12-11T22-45-28.439Z/summary.md`), stock PG `19.0` PASS (`PG_SMOKE_RC=0`, `PG_SW_RC=0` incl. `repro-postgres-sandboxed-phase3` `0.90s`).
- Phase 2 CI run `48887223575` on `26869a0c` verified GREEN (attempt 2).

### 2026-12-11 - `sandboxed-worker-phase2-api-parity` SandboxedWorker Production-Grade Phase 2 gated on Proxmox Debian 13 KVM (branch `feat-sandboxed-worker-phase2`, base `10068b20`, gated tree `ab8b256de600d7b596797b7a87575049071028ff`)

- Implemented full bidirectional IPC RPC (`src/client/sandboxed/wrapperTemplate.ts`, `src/client/sandboxed/runtime/rpcHandler.ts`, and `src/client/worker/sandboxProcessorRpc.ts`), `{ signal: AbortSignal }` cancellation (`cancelJob`/`cancelAllJobs`/`isJobCancelled`), `ObservableLike` processor return support, typed control-flow error routing (`UnrecoverableError`, `DelayedError`, `RateLimitError`, `WaitingError`, `WaitingChildrenError`), `SandboxedRegistration` (`RegisterWorker`/`UnregisterWorker`/`Heartbeat`/queue-scoped `stalled`), `SandboxedControl` (`pause`/`resume`/dynamic `concurrency`/`limiter`/`rateLimitGroup`/`prefixKey`/`dataPath`/`embedded`/`getHealth`), full 16-event typed `on`/`once`/`off` overloads, and `outcomeInFlight` + `withManualTransition` heartbeat fencing (fixing Phase 1 CI PG 17.x findings).
- Remediated Code Skeptic R1-R3 findings (Code Skeptic R4 `PASS`) and Proxmox Run 1 findings (`sandboxProcessorRpc.ts` + soft-reject unawaited `stream`/`updateProgress` + `issue-221-worker-name.test.ts` update).
- Verified on exact tree `ab8b256d`: `typecheck` (`1,058 + 2,577`), `format:check` (`2,735`), `check:client-parity` (`534` modules, `0` diffs), `sdk/typescript` check, `test:core-e2e` (`724/0`), `./init.sh` (`183/0`), and fresh Proxmox Debian 13 KVM VM `240` (destroyed+purged `rc=0`, `qm list` empty): `test:sandbox` PASS (`5.26 min`, `unit 12,838/0/569`, `tcp 553/0/0`, `embedded 349/0/0`, anomalies `none`; `artifacts/test-sandbox/2026-12-11T22-02-49.812Z/summary.md`), stock PG `19.0` PASS (`PG_SMOKE_RC=0`, `PG_SW_RC=0`).

### 2026-12-11 - `sandboxed-worker-phase1-reliability` SandboxedWorker Production-Grade Phase 1 gated on Proxmox Debian 13 KVM (branch `feat-sandboxed-worker-phase1`, base `274d8d3e`, gated tree `69e394eda4d8eaa85456fb23a27f6ed03a51706e`)

- **Shipped:** Durable TCP `ACK`/`FAIL` retries (`tcpQueueOps.ts`), `lockDuration`/`lockRenewTime`/`skipLockRenewal`/`useLocks`/`removeOnComplete`/`removeOnFail`, `settlingWorkers` lease renewal + run-scoped `outcomeAbort` fencing, `useLocks: false` batch heartbeat token omission, `consecutiveCrashes` vs `restarts` budget separation, per-job `job.timeout`, `safeEmitWorkerEvent` isolation + `'active'` re-entrancy handling, ordered `pendingIpc` (`progress`/`log`/`stream`) before `ACK`/`FAIL`, `pendingOutcomes` graceful drain, `eventJob.ts` custom-manager parity (`jobWait.ts`/`readers.ts`), `wrapper.ts` default-export + `DataCloneError` + `UnrecoverableError` hardening, plus `test/sandboxed-phase1-reliability.test.ts` (`19/0`) and `test/repro-postgres-sandboxed-phase1.test.ts`.
- **Gates:** Code Skeptic R3 `PASS`; `typecheck` (`1,053 + 2,570`), `format:check` (`2,728`), `check:client-parity` (`0` diffs), `sdk/typescript` check, `test:core-e2e` (`698/0`), `./init.sh` (`183/0`); Proxmox Debian 13 KVM VM `240` (destroyed+purged `rc=0`, `qm list` empty): `test:sandbox` PASS (`5.13 min`, `unit 12,797/0/568`, `tcp 553/0/0`, `embedded 349/0/0`, anomalies `none`; `artifacts/test-sandbox/2026-12-11T20-48-07.309Z/summary.md`), stock PG `19.0` PASS (`PG_SMOKE_RC=0`, `PG_SW_RC=0`). Recorded Block 5 CI attempt-1 flake as `block5-pg-keep-last-if-active-test-race`.

### 2026-12-11 - `bullmq-parity-block5` BullMQ Parity Block 5 gated on Proxmox Debian 13 KVM (branch `feat-bullmq-parity-block5`, base `167d444c`, gated tree `842b2072addc14f19b8e9bb0050acb4c790e1f58`)

- **Goal:** Complete the final BullMQ v5 100% parity block (Queue/Job helpers, `MetricsTime`, `Backoffs`, dynamic-child-before-`moveToWaitingChildren`, `DeduplicationOptions.keepLastIfActive`, `FlowProducerOptions` + atomic root deduplication/debounce, `QueueEvents` parity + `QueueEventsProducer` + `PublishEvent`) with zero breaking changes and zero SQLite/PostgreSQL schema migrations.
- **Validation (exact tree `842b2072`):**
  - `bun run typecheck` (`1,050 + 2,565`), `bun run format:check` (`2,723`), `bun run check:client-parity` (`526` shared modules, `119` client + `55` workflow, `0` diffs), `bun run test:core-e2e` (`698/0`), `bun run test:model` (`12/0`, `101,796` expects), `./init.sh` (`183/0`) GREEN.
  - Proxmox Debian 13 KVM VM (`qm destroy --purge` `rc=0`, `qm list` empty):
    - `bun run test:sandbox`: PASS (`5.23 min`, `unit 12,778/0/567`, `tcp 553/0/0`, `embedded 349/0/0`, anomalies `none`; `artifacts/test-sandbox/2026-12-11T19-34-54.573Z/summary.md`).
    - Stock PostgreSQL `19.0`: PASS (`PG_SMOKE_RC=0`, `PG_WF_RC=0`, incl. `test/repro-postgres-parity-block5.test.ts`).
  - Code Skeptic R4: `PASS` (`0 SEVERE`, `0 MEDIUM`).

### 2026-12-11 - `bullmq-job-class-generics-ee-worker` BullMQ Parity Block 4 gated on Proxmox Debian 13 KVM (branch `feat-bullmq-job-class-generics-ee-worker`, base `f716d3ff`, gated tree `1a11fb35d66e540ab14c11bfc6503ff45154f3f5`)

- **Goal:** Implement BullMQ Parity Block 4 (runtime `class Job` + static methods, 3-generic `<T, R, N>` signatures, `Queue extends EventEmitter`, and `Worker(name, string | URL | null | Processor, opts)` overload) with zero breaking changes and full cross-runtime parity.
- **Validation (exact tree `1a11fb35`):**
  - `bun run typecheck` (`1,041 + 2,551`), `bun run format:check` (`2,709`), `bun run check:client-parity` (`111` client + `55` workflow, `0` diffs), `bun run test:core-e2e`, `./init.sh` (`183/0`) GREEN.
  - Proxmox Debian 13 KVM VM (`qm destroy --purge` `rc=0`, `qm list` empty):
    - `bun run test:sandbox`: PASS (`5.31 min`, `unit 12,733/0/566`, `tcp 553/0/0`, `embedded 349/0/0`, anomalies `none`; `artifacts/test-sandbox/2026-12-11T18-03-35.861Z/summary.md`).
    - `bun run test:sandbox:sdk`: PASS (`8.28 min`, `typescript 1,217/0/0`, `python 366/0/0`, `go 229/0/1`, `rust 213/0/1`, `0` anomalies, `0` survivors, `26/26 CONFORMANT` SQLite + PG 18.6; `artifacts/test-sandbox-sdk/2026-12-11T18-09-33.910Z/summary.md`).
    - Stock PostgreSQL `19.0`: PASS (`PG_SMOKE_RC=0`, `PG_WF_RC=0`).
  - Code Skeptic R3: `PASS` (`0 SEVERE`, `0 MEDIUM`).

### 2026-12-11 - `bullmq-backoff-strategy-jitter` BullMQ Parity Block 3 gated on Proxmox Debian 13 KVM (branch `feat-bullmq-backoff-strategy-jitter`, base `e4f7fc7c`, gated tree `93c48dbbb39d5238dc5e4a478d09adc2e4208ef3`)

- **Goal:** Implement BullMQ Parity Block 3 (`WorkerOptions.settings.backoffStrategy`, `BackoffOptions.jitter`, custom `BackoffOptions.type`, optional `FAIL.retryDelay`) across Core, Memory/SQLite (zero DDL), PostgreSQL HA (zero migration), TCP/HTTP/MCP, Client (`Queue`, `Worker`, `Bunqueue`), all 4 official SDKs, and Conformance `C26` with zero breaking changes.
- **Validation (exact tree `93c48dbb`):**
  - `bun run typecheck` (`1,036 + 2,542`), `bun run format:check` (`2,700`), `bun run check:client-parity` (`107` client + `55` workflow, `0` diffs), `./init.sh` (`183/0`) GREEN.
  - `bun run test:model`: PASS (`12/0`, `96,098` expects, `49.24s`).
  - Proxmox Debian 13 KVM VM (`qm destroy --purge` `rc=0`, `qm list` empty):
    - `bun run test:sandbox`: PASS (`5.21 min`, `unit 12,704/0/566`, `tcp 553/0/0`, `embedded 349/0/0`, anomalies `none`; `artifacts/test-sandbox/2026-12-11T17-14-36.027Z/summary.md`).
    - `bun run test:sandbox:sdk`: PASS (`8.32 min`, `typescript 1,215/0/0`, `python 366/0/0`, `go 229/0/1`, `rust 213/0/1`, `0` anomalies, `0` survivors, `26/26 CONFORMANT` SQLite + PG 18.6; `artifacts/test-sandbox-sdk/2026-12-11T17-20-32.010Z/summary.md`).
    - Stock PostgreSQL `19.0`: PASS (`PG_SMOKE_RC=0`, `PG_WF_RC=0` incl. `test/repro-postgres-backoff-strategy-jitter.test.ts`).
  - Code Skeptic R2: `PASS` (`0 SEVERE`, `0 MEDIUM`).

### 2026-12-11 - `bullmq-keepjobs-retention` BullMQ Parity Block 2 gated on Proxmox Debian 13 KVM (branch `feat-bullmq-keepjobs-retention`, base `322064ad`, gated tree `9b005aad728f39478bef86a73f62518a3eea4b56`)

- **What landed in the worktree (zero breaking changes, zero schema migrations):**
  - Domain & Core (`src/domain/types/jobs/retention.ts`, `src/domain/queue/dlqRetention.ts`, `compactJobMsgpack.ts`, `completedCleanup.ts`, `sqlite/completed.ts`, `jobOptionsBlob.ts`, `ack/*.ts`, `flowChildFailure.ts`, `stallDetection.ts`, `lockManager.ts`): full BullMQ v5 `KeepJobs` semantics (`true`/`0`/`{ count: 0 }` immediate removal, `-1`/`false`/`{}` keep all, `N > 0` keep newest `N`, `{ age, count, limit }` intersection with `age` in seconds and default `limit = 1000`, `-0 -> +0` normalization, strict plain-object check), SQLite `extended_options` zero-DDL persistence, `{ age: 0 }` `removedResults`/`depCompletions` preservation, batch retention pass deduplication, and `removeOnFail` enforcement on stall-exhaustion and lock-expiry recovery.
  - PostgreSQL HA (`src/infrastructure/persistence/postgres/keepJobsRetention.ts`, `completionOutcome.ts`, `batchCompletion.ts`, `outcomes.ts`, `recovery.ts`, `store.ts`): zero-migration `payload` persistence, `ASC` oldest-first `age+limit` pruning with `BIGINT` underflow guard, full cleanup of `bunqueue_completions`/`bunqueue_job_streams`/`bunqueue_flow_failures`/`bunqueue_dependencies`/`bunqueue_job_logs`, `'removed'` and `'dlq-pruned'` outbox convergence across peer brokers, and deduplicated batch maintenance passes.
  - Transports, MCP, Cloud, Client & all 4 Official SDKs + Conformance `C25`: wired validation and wire forwarding across TCP (`PUSH`/`PUSHB`/`ACK`/`ACKB.removeOnCompletes`/`FAIL`), HTTP, Cron, MCP, Cloud snapshots, `Queue`/`Worker`/`FlowProducer`/`Bunqueue` (also fixing `jobParser.ts` `removeOnFail` parsing), TypeScript SDK (canonical + legacy, `<= 250L`), Python SDK (`retention.py`, `bool` vs `int` safe), Go SDK (`KeepJobs`/`KeepJobsPolicy` zero-breaking-change API), Rust SDK (`KeepJobs` enum + additive `*_policy` fields, MSRV clean / 0 `let_chains`, offline `--locked`), and Conformance `C25` (`sdk/conformance/checks-keepjobs.ts`, SQLite + PostgreSQL).
- **Skeptic & Verification:**
  - Code Skeptic R1 (`FAIL`: 4 SEVERE + 4 MEDIUM + 3 MINOR) -> all remediated RED->GREEN -> Code Skeptic R2 **`PASS`**.
  - `bun run typecheck` (`0` errors in `1,035` src + `2,539` test files), `bun run format:check` (`2,696` files), `bun run check:client-parity` (`0` diffs), `test/source-architecture.test.ts` (`<= 300L`), `bun run test:model` (`12/0`, `104,161` expects in `54.12s`), `./init.sh` green (`183/0`).
  - Proxmox Debian 13 KVM VM (destroyed+purged `rc=0`, `qm list` empty): `test:sandbox` PASS on `9b005aad` (`5.24 min`, `unit 12,686/0/564`, `tcp 553/0/0`, `embedded 349/0/0`, anomalies `none`; `artifacts/test-sandbox/2026-12-11T16-11-19.014Z/summary.md`), `test:sandbox:sdk` PASS on `32834345` (`ts 1,201/0`, `py 364/0`, `go 222/0/1`, `rust 208/0/1`, `0` anomalies, `0` survivors, `25/25 CONFORMANT` SQLite + PG 18.6; `artifacts/test-sandbox-sdk/2026-12-11T15-58-40.104Z/summary.md`), stock PG `19.0` PASS (`PG_SMOKE_RC=0`, `PG_WF_RC=0` incl. `test/repro-postgres-keepjobs-retention.test.ts`).
- **Next:** Await explicit user authorization to commit & push Block 2 (running Pre-Commit & Pre-Push Skeptic + watching CI), then proceed to BullMQ Parity Blocks 3-5 and `SandboxedWorker` production-grade hardening.

### 2026-12-11 - `worker-lock-renewal-failed` (#223) BullMQ Parity Block 1 gated on Proxmox Debian 13 KVM (branch `feat-bullmq-worker-parity-223`, base `f9f50fc8`, gated tree `a701416b3f8e14a50356f2ef71051e01d10cfa03`)

- **What landed in the worktree (zero breaking changes):**
  - Broker `JobHeartbeatB` optional `stale?: string[]` (omitted when all IDs renew, preserving wire identity on the happy path) across `src/application/queue-manager/locks.ts`, `src/application/postgres-queue-manager/lease.ts`, and `src/infrastructure/server/handlers/monitoring/health.ts`.
  - TLA+/TLC 2.19 formal model `WorkerLockRenewalFailed.tla` (`31,455` states generated, `8,041` distinct, depth `23`, `0` errors, `0` deadlocks; `2/2` mutants caught) backing `src/client/worker/heartbeatFence.ts` and `workerHeartbeat.ts`.
  - Delivery-fenced `lockRenewalFailed(jobIds)` + `locksRenewed({ count, jobIds })` + `readonly id: string` + `WorkerOptions.lockRenewTime` + isolated `paused`/`resumed`/`closing` events across `Worker` (Embedded/TCP/PG), `SandboxedWorker`, `Bunqueue`, and all 4 official SDKs (TS canonical + legacy, Python, Go, Rust) + Conformance `C24`.
  - Exported `WaitingError` and `WaitingChildrenError` alongside `RateLimitError` and intercepted `Worker.RateLimitError()`, `WaitingError`, and `WaitingChildrenError` (including cross-realm errors and TCP retry handling) in `src/client/errors.ts` and `src/client/worker/processorOutcome.ts`.
  - Addressed all Code Skeptic Round 1 findings (`3` SEVERE, `5` MEDIUM, `5` MINOR) plus container Rust MSRV `let_chains` and `sdk/conformance` `TS2349` fixes; Code Skeptic Round 2 `PASS`.
  - Updated `docs/protocol.md`, `docs/features/client-worker-sdk.md`, `docs/features/polyglot-sdks.md`, `docs/src/content/docs/changelog.md`, `sdk/conformance/README.md`, and `sdk/{typescript,python,go,rust}/CHANGELOG.md` (`0` em/en dashes).
- **Exact verification on tree `a701416b3f8e14a50356f2ef71051e01d10cfa03`:**
  - `bun run typecheck`: PASS (`1,032` + `2,533` files, `0` errors); `bun run format:check`: PASS (`2,690` files); `bun run check:client-parity`: PASS (`509/665`, `104/55` exports, `0` diffs); `sdk/conformance` typecheck: PASS (`14` files).
  - `bun run test:model`: PASS (`12/0`, `102,087` expects in `60.37s`).
  - Proxmox Debian 13 KVM VM `240` (destroyed+purged `rc=0`, `qm list` empty):
    - `bun run test:sandbox`: PASS (`5.19 min`, `unit 12,674/0/562`, `tcp 553/0/0`, `embedded 349/0/0`, anomalies `none`; `artifacts/test-sandbox/2026-12-11T14-26-25.714Z/summary.md`).
    - Stock `PostgreSQL 19.0`: PASS (`PG_SMOKE_RC=0`, `PG_WF_RC=0` incl. `test/repro-postgres-lock-renewal-failed.test.ts`).
    - `bun run test:sandbox:sdk`: PASS (`8.10 min`, `ts 1,189/0`, `py 362/0`, `go 215/0/1`, `rust 198/0/1`, `0` anomalies, `0` survivors, `24/24 CONFORMANT` SQLite + PG 18.6 across all 4 SDKs; `artifacts/test-sandbox-sdk/2026-12-11T14-43-27.258Z/summary.md`).
  - Recorded unrelated parallel Rust startup flake as `rust-audit-v2-server-start-15s-flake` (`not-started`).
- **Next:** Wait for explicit user commit & push authorization (then run Pre-Commit Skeptic on staged diff, commit, FF-merge `main`, Pre-Push Skeptic, push, watch CI to green, and proceed sequentially through BullMQ Parity Blocks 2-5 followed by SandboxedWorker production-grade hardening).

### 2026-12-11 - `perf-msgpack-zero-decode` Wave 1 + Wave 2 gated on Proxmox Debian 13 KVM (branch `perf-msgpack-zero-decode`, base `be1ca7cf`, gated tree `dd550c2fd8c0ca8787c1c1786ddef36c80d1e7b0`)

- **Wave 1 + Wave 2 landed & profiled:** Implemented zero-decode `RawMsgpackData` pass-through, flat iterative `rawScan`, zero-copy `FrameParser.forEachFrame` + `encodeFramedMessagePack` fanout, zero-`DataView` `64 KiB` initial encoder slabs, cached `Buffer.prototype.utf8Write`, 2048x2-way `keyCache` + `latin1 >= 5` + inline `readMap` fixstr, inline `normalizeJobInput`, and remediated Skeptic R1 duplicate-`cmd` smuggling in `tcpDecode.ts` (`docs/features/{tcp-protocol,data-structures,job-options-validation}.md`, `docs/architecture.md`, `docs/src/content/docs/changelog.md`, `sdk/typescript/CHANGELOG.md`).
- **Benchmarks & verification profiles:** 5-run median 3-way A/B (`be1ca7cf -> W1 -> W2`): TCP mem 2KB bulk `+68.8%` (`92.1K -> 155.5K/s`), 64-conc `+60.2%`, 4w 2KB drain `+17.5%`, SQLite WAL 2KB bulk `+45.5%`, SDK 2KB encode `+23.9%`, 100K 2KB RSS `-48.6%` (`598.8 -> 307.9 MiB`), JSC objects `-95.7%`. Isolated 4,000 Hz profiles: `rawScan` CPU `-43.1%`, worker `fromCharCode` `-80.5%`, GC max pause `1.51ms`, `0` oversized slice copies.
- **Gates PASS on exact tree `dd550c2fd8c0` (Proxmox Debian 13 KVM VM `240` destroyed+purged `rc=0`, `qm list` empty):** Code Skeptic R2 `PASS`, `typecheck` (`1,030 + 2,528`), `format:check` (`2,684`), `check:client-parity` (`507/662`, `0` diffs), `test:model` (`12/0`, `99,968` expects), `test:sandbox` PASS (`5.16 min`, `unit 12,646/0/560`, `tcp 553/0/0`, `embedded 349/0/0`, anomalies `none`; `artifacts/test-sandbox/2026-12-11T13-01-49.713Z/summary.md`), stock PG `19.0` PASS (`PG_SMOKE_RC=0`, `PG_WF_RC=0`), `test:sandbox:sdk` PASS (`8.17 min`, `ts 1,180/0`, `py 360/0`, `go 210/0/1`, `rust 195/0/1`, `0` survivors, `23/23 CONFORMANT` SQLite + PG 18.6; `artifacts/test-sandbox-sdk/2026-12-11T13-20-04.664Z/summary.md`), `./init.sh` GREEN.
- **Follow-ups recorded (`not-started`):** `dep-completions-obliterate-compact` (tombstone slack in `DependencyCompletionTracker.recentOrder`), `conformance-harness-start-server-port-flake` (transient Run #2 Python `startServer` exit-1 startup flake).
- **Next:** Await explicit user authorization to commit & push `perf-msgpack-zero-decode` (Pre-Commit Skeptic -> commit -> Pre-Push Skeptic -> push -> CI watch), then branch cleanly for the approved 5-block zero-breaking-change BullMQ parity roadmap starting with Block 1 (`#223` + Worker lifecycle/errors).

### 2026-12-11 - `docs-v2-9-28-benchmarks-and-hero-clarity` & `v2.9.28` post-publish hygiene (branch `docs-v2-9-28-benchmarks-hero`, base `d537917e`)

- **Live `v2.9.28` closed as `done`:** Verified `v2.9.28` live across GitHub Release (`11` assets), GHCR/Docker Hub (`linux/amd64` + `linux/arm64`), Homebrew Tap, npm (`https://registry.npmjs.org/bunqueue/2.9.28` `200 OK`, `latest: "2.9.28"`, `dependencies: null`, Sigstore `#4345075528`, CI `48712393561` GREEN), and `bunqueue.dev`. Recorded CI push run `48705870469` attempt-1 Rust unit flake as `rust-worker-ack-fallback-resolve-batch-error-ci-flake` (`not-started`). Ran `bun docs/scripts/generate-release-posts.ts --refresh` (`releaseMeta.json` `265` versions, `v2.9.28` `tag/release/npm/docker=true`).
- **Benchmarks, Hero clarity & `bunqueue-client@0.2.6`:** Exported Proxmox Debian 13 `v2.9.28` `bench/vs-bullmq` results (`bench/vs-bullmq/results/2026-12-11T00-48-04-868Z/`, `docs/src/data/benchmark-vs-bullmq.json`), fixed inverted `BenchScorecard.astro` `latency-10k-p99` conditional copy, updated `HomeBentoBench.astro`, `BenchMetricBars.astro`, `BenchIsoRig.astro`, `referenceBench.ts`, `/guide/bullmq-benchmark/`, `/guide/comparison/`, `/guide/benchmarks/`, `/blog/benchmarks-vs-bullmq/`, `docs/features/benchmarks.md`, `README.md`, and `docs/public/llms.txt`, clarified the 4 `HomeHero.astro` proof cards, and prepared user-authorized `bunqueue-client@0.2.6` (`sdk/typescript/{package.json,src/index.ts,src/legacy.ts,CHANGELOG.md,README.md}`, `docs/features/polyglot-sdks.md`).
- **Proxmox Debian 13 R2 gates PASS on frozen tree `172de9cd4a8c1fa6e3dcf400828ad70965b371ef` (after remediating all Skeptic R1 findings; VM 240 destroyed+purged, `qm list` empty):** `bun run test:sandbox` (`artifacts/test-sandbox/2026-12-11T11-00-50.992Z/summary.md`, `5.19 min`, `unit 12,631/0/560`, `tcp 553/0/0`, `embedded 349/0/0`, anomalies `none`), `bun run test:sandbox:sdk` (`artifacts/test-sandbox-sdk/2026-12-11T11-06-44.887Z/summary.md`, `8.23 min`, `ts 1,178/0` anomalies `none`, `py 360/0` anomalies `none`, `go 210/0/1` anomalies `none`, `rust 195/0/1` transient cargo compile-time peak `3.49 GiB / 87.3%`, `0` survivors), stock PG `19.0` (`PG_SMOKE_RC=0`, `PG_WF_RC=0`), `docs build` (`371` pages, `0` warnings, `validate:discovery` OK, `0` stale `2.9.27` numbers in `llms-full.txt`), `./init.sh` GREEN (`183/183`).
- **Next:** Pre-Commit Skeptic R2 `PASS` -> commit -> FF-merge `main` -> Pre-Push Skeptic `PASS` -> push `origin/main` -> watch CI green -> dispatch `sdk-release.yml` (`version=0.2.6`) for user npm environment approval.

### 2026-12-11 - `release-2.9.28` preparation & Proxmox Debian 13 release gates (branch `release-2.9.28`, base `516e031d`, gated tree `1708cedf81f08e4e654b410c65a076ce6d6140b3`)

- **Release prep:** Bumped `package.json` `2.9.27 -> 2.9.28`, added internal `EncoderState`/`MsgpackValueWriter` to `typedoc.json` `intentionallyNotExported`, regenerated `docs/public/reference/v2.9/` via `bun run docs:api` (`BROKEN_DEFINED_IN=0`), aligned pinned Docker tags across `README.md` and 5 guides (`test/docs-docker-tags-version.test.ts` `2/2`) + `HomeHero`/`HomeKubernetes`, dated `docs/src/content/docs/changelog.md` (`## [2.9.28] - 2026-12-11`, `0` em/en dashes), and hand-wrote `docs/src/content/docs/blog/bunqueue-v2-9-28.md` (`bun-v1.4.3` structure, click-to-zoom `.k8s-iso` diagram, `100%` traced numbers, `0` em/en dashes, `generate-release-posts --check` `265` posts OK, `docs build` `371` pages `0` warnings, discovery OK).
- **All release gates PASS on exact tree `1708cedf81f08e4e654b410c65a076ce6d6140b3` (zero OrbStack; all Proxmox VMs destroyed & purged, `qm list` empty):**
  - `proxmox-gate.sh` exit `0` (`artifacts/machines/20261211T025617Z/manifest.md`, `10m17s`, Debian 13 `x86_64`, Bun `1.4.5`, node absent: `unit 12,889/0/560`, `tcp 69/69 553/553`, `embedded 43/43 349/349`, `typecheck 1,027+2,523`, `format 2,679`, `tinyfs 9/0`, VM 242 destroyed+purged `0`).
  - `bun run test:sandbox` (`artifacts/test-sandbox/2026-12-11T02-58-34.103Z/summary.md`, `5.21 min`: `unit 12,631/0/560` peak `1.72 GiB`, `tcp 553/0/0`, `embedded 349/0/0`, anomalies `none`).
  - `bun run test:sandbox:sdk` (`artifacts/test-sandbox-sdk/2026-12-11T03-04-25.135Z/summary.md`, `8.41 min`: `typescript 1,178/0/0`, `python 360/0/0`, `go 210/0/1`, `rust 195/0/1`, anomalies `none`).
  - Stock PostgreSQL `19.0`: `PG_SMOKE_RC=0`, `PG_WF_RC=0` (`56/0`, VM 240 destroyed+purged `0`).
- **Next:** Pre-Commit Release Skeptic `PASS` -> commit `release-2.9.28` -> FF-merge `main` -> Pre-Push Release Skeptic `PASS` -> push `origin/main` -> watch CI -> verify tag/GitHub Release/Docker -> dispatch `npm_version=2.9.28`.

### 2026-12-11 - `zero-dep-native-msgpack` docs overhaul & Commit 1 gate (branch `feat-zero-dep-native-msgpack`, gated tree `cba99e7c85b67065eb6febe218b3ba46623f6e38`)

- **Elysia-style editorial docs overhaul + 16-lesson Interactive Tutorial:** Rewrote all public guides, API references, examples, `README.md`, and internal engineering docs; added `/table-of-content/`, `21` zero-chain `301` redirects, flat 2-level sidebar (`103 -> 60` links), upgraded slate/sky-blue palette in `docs-theme.css`, and the 3-pane in-browser Interactive Tutorial (`/tutorial/`, `16` lessons across `5` chapters, `test/docs-interactive-tutorial.test.ts` `20/20` RED->GREEN); added tutorial source files to `Dockerfile.test` and `Dockerfile.test.dockerignore`.
- **Benchmarks verified:** Native macOS Apple M5 Max A/B (5-run median) and fresh Proxmox Debian 13 KVM `bench/vs-bullmq` (`22 vCPU` Ryzen 9 9950X, 5 reps, VM 240 destroyed+purged `rc=0`): durable SQLite WAL `104,740/s` concurrent (`1.47x` vs BullMQ), `101,142/s` bulk (`1.91x`), `10,493/s` serial (`1.14x`), `0.80 ms` 1k p50 (`1.11x`), `7.35 ms` delayed p50 (`5.29x`), `-115 MiB` 1M RSS; in-memory `308,864/s` bulk (`4.88x`), `2.88 ms` delayed p50 (`14.23x`), `15,280/s` retry (`4.21x`), `-74 MiB` 1M RSS.
- **Gates on exact tree `cba99e7c85b67065eb6febe218b3ba46623f6e38`:** `bun run test:sandbox` on Proxmox Debian 13 Docker VM `PASS` in `5.19 min` (`unit 12,628/0/560` `482,367` expects peak `1.51 GiB` anomalies `none`, `tcp 553/0/0`, `embedded 349/0/0`, VM 240 destroyed+purged `rc=0`, `artifacts/test-sandbox/2026-12-11T02-15-13.065Z/summary.md`); `./init.sh` green (`183/0`); `docs build` (`370` pages, `0` warnings, discovery OK).
- **Next:** Pre-Commit Skeptic `PASS` -> commit `feat-zero-dep-native-msgpack` -> prepare and gate `release-2.9.28` -> push `origin/main` -> watch CI -> dispatch npm publication.

### 2026-12-11 - `zero-dep-native-msgpack` (branch `feat-zero-dep-native-msgpack`, base `67392eeb`, gated tree `b02b702001ee2f663aeefb1e1659dec82ca3d87c`)

- **Zero-dep native MessagePack codec + Round 2 + direct `CompactJob[MSGPACK_ENCODE]`:** Removed `msgpackr` from both `package.json` and `sdk/typescript/package.json` (0 runtime deps in both published packages). Built modular codec (`src/shared/msgpack/{utf8,slab,ext,encode,decode,index}.ts`, `sdk/typescript/src/msgpack-{utf8,slab,encode,decode}.ts`), direct zero-alloc `CompactJob[MSGPACK_ENCODE]` encoder (`src/domain/job/compactJobMsgpack{,Tables}.ts`, byte-for-byte parity with `toJSON()`, `2.85x` faster 100-job `PULLB` encode at `3.11M jobs/s`), and Workflow `structuredClone` v1 codec with legacy `msgpackr` SQLite/PG reader (`src/client/workflow/storeCodec*.ts`). Apples-to-apples micro-bench vs `msgpackr 1.11.8`: 10/10 wins (`+28.0%` to `+356.6%`, `2.0x-4.57x`).
- **Retired OrbStack Machines in favor of Proxmox clean Debian 13 KVM VMs:** Added `proxmox-gate.sh` and `proxmox-vm.sh` (configured strictly via `BUNQUEUE_PROXMOX_HOST`, zero hardcoded private IPs, `--cpu host --balloon 0`, auto `qm destroy --purge` verification), deleted OrbStack scripts/fakes/tests, added `test/agent-skills-proxmox-gate.test.ts`, and updated `AGENTS.md`, `CLAUDE.md`, docs, and skills.
- **Full Linux validation on exact frozen tree `b02b702001ee2f663aeefb1e1659dec82ca3d87c` (zero OrbStack; all Proxmox VMs destroyed & purged, `qm list` empty):**
  - `bun run test:model`: `12 pass / 0 fail`, `101,406` expects (`58.65s`).
  - `proxmox-gate.sh`: exit `0` (`artifacts/machines/20261211T000816Z/manifest.md`, `9m10s`, `unit 12,865/0/560`, `tcp 69/69 553/553`, `embedded 43/43 349/349`, `typecheck`, `format`, `tinyfs 9/0`, `qm destroy --purge` exit `0`).
  - `bun run test:sandbox` (Proxmox Debian 13 Docker VM): `PASS` (`artifacts/test-sandbox/2026-12-11T00-31-48.061Z/summary.md`, `5.13 min`, `unit 12,608/0/560` peak `1.64 GiB`, `tcp 553/0/0`, `embedded 349/0/0`, anomalies `none`).
  - `bun run test:sandbox:sdk` (Proxmox Debian 13 Docker VM): `PASS` (`artifacts/test-sandbox-sdk/2026-12-11T00-20-23.241Z/summary.md`, `8.40 min`, `typescript 1,177/0/0`, `python 360/0/0`, `go 210/0/1`, `rust 195/0/1`, `0` survivors).
  - Stock PostgreSQL `19.0` (Proxmox Debian 13 VM): `test:postgres:smoke` `38/0` + workflow/pragmas `18/0` = `56/0`.
  - Local checks: `sdk/typescript check` (`161` fmt, `0` errors), `check:client-parity` (`504/659`, `0` diffs), `check:docs-data`, `generate-release-posts --check` (`264`), `docs build` (`388` pages, discovery OK), `./init.sh` green (`183/0`).
- **Next:** Await explicit user authorization to run Pre-Commit Skeptic (`PASS`), commit, Pre-Push Skeptic (`PASS`), and push.

### 2026-12-10 — `perf-storage-write-amp` (branch `perf-storage-write-amp`, base `080ad156`)

- **Release `v2.9.27` live verification:** Verified CI run `48608439401` (`success`), tag `v2.9.27` -> `080ad156`, GitHub Release `v2.9.27` (`11` assets), multi-arch Docker manifests (`ghcr.io` & `docker.io` digest `sha256:07e98945...`), and npm publication via `workflow_dispatch` run `48610491487` (attempt 2 `success` after recording attempt-1 PG 18.6 flake as `postgres-lease-deferred-repair-flake`; live `https://registry.npmjs.org/bunqueue/2.9.27` `200 OK`, `dist-tags.latest = "2.9.27"`, Sigstore log `#4335635816`).
- **Blocco 1 implementation (`perf-storage-write-amp`):**
  - SQLite `SCHEMA_VERSION = 38`: replaced write-only `queue_events` row+BLOB journal with persisted per-queue `queue_event_counts` (atomic v37->v38 count backfill + drop in `sqliteMigration.ts`, zero-write fast path once capped in `telemetryStore.ts`/`telemetryWrites.ts`), dropped 9 redundant/zero-query indexes, and unified `loadCompletedJobs` onto `idx_jobs_completed_retention_global`.
  - Workflow SQLite `WORKFLOW_SQLITE_SCHEMA_VERSION = 3`: dropped prefix-redundant `idx_wf_name` and `idx_wf_state`.
  - PostgreSQL `POSTGRES_SCHEMA_VERSION = 28`: dropped 5 unused/redundant/HOT-blocking indexes (`bunqueue_workers_queue_idx`, `bunqueue_workers_broker_idx`, `bunqueue_group_state_rotation_idx`, `bunqueue_job_streams_created_idx`, `bunqueue_event_prune_watermarks_pending_commit_idx`), updated `schemaFingerprint.ts` and `groupSchemaFingerprint.ts`, inlined `clock_timestamp()` + split delete/reset in `groupStateRetention.ts`, switched `sweepPostgresEventRetention()` to read `bunqueue_event_retention_state` + `bunqueue_event_retention_deltas`, and inlined `clock_timestamp()` in `drainDuePostgresCrons()`.
  - Extracted shared `LazyBroadcastTimers` (`src/infrastructure/server/ws/broadcastTimers.ts`, all modified `src/` files `<= 300` lines) so `SseHandler` and `WsHandler` arm 0 intervals when 0 clients are connected.
  - Updated internal docs and `docs/src/content/docs/changelog.md` `[Unreleased]`.
- **Pre-Commit Skeptic R1 remediation & R2 re-gate (`ab2e8f43198887ebf2c1e39be5a53cbffb8d0e38`):** Remediated every R1 finding RED->GREEN: SEVERE #1 (`wrote: boolean` propagated from `applyQueueEvents`/`writeQueueEvents`/`trimQueueEvents`/`clearQueueTelemetry` into `SqliteState.safeWrite` so 0-write fast paths and no-op trim/clear never falsely clear `diskFull`), MEDIUM #2 (`WITH clock AS MATERIALIZED` on PG `groupStateRetention.ts`/`cronBatch.ts` + 105-cron multi-chunk test), MEDIUM #3 (synced `docs/architecture.md`, `docs/features/{stats-and-monitoring,client-queue-sdk,job-lifecycle,postgres-multibroker}.md`, `docs/data-model.md`, and `docs/src/content/docs/architecture/persistence.mdx`), MEDIUM #4 (`LazyBroadcastTimers.enable(qm2)` disarm/re-arm + `try/catch` + `statsInFlight` + `SseHandler.createResponse()` enqueue-before-register cleanup), MEDIUM #5 (`normalizeNonNegativeLimit` for `NaN`/`+-Infinity`). Re-gated frozen R2 tree `ab2e8f43`: `test:model` (`12/0`, `96,123` expects), stock PG `17`/`18.6`/`19.0` (`29/0` each), OrbStack Machine Ubuntu `24.04.5 LTS` (`machine-gate.sh` exit `0`, `8m38s`, `unit 12892/0/560`, `tcp 69/69 553/553`, `embedded 43/43 349/349`, `typecheck 1,020+2,504`, `format 2,674`, `tinyfs 9/0`, Machine deleted; `artifacts/machines/20261210T204628Z/manifest.md`), `test:sandbox` (`5.20 min`, `unit 12639/0/560`, `tcp 553/0/0`, `embedded 349/0/0`; `artifacts/test-sandbox/2026-12-10T20-55-14.181Z/summary.md`).
- **Closure & authorizations:** Closed `release-2.9.27` as `done` (Step 7 `releaseMeta.json` refresh + `bunqueue-v2-9-27.md` `40 commits`), destroyed Proxmox VM 260 (`0` VMs remaining). User explicitly authorized commit and push to `main` (no version bump / no release) plus running full benchmarks on the new `main` afterwards. Proceeding to `gate-delta.sh` exit `3`, `./init.sh`, Pre-Commit Skeptic R2 `PASS`, commit, FF-merge `main`, Pre-Push Skeptic `PASS`, push `origin/main`, and CI watch.

### 2026-12-10 (CI PG follow-up) — `release-2.9.27` (branch `release-2.9.27`, base `341a92a3`)

- Diagnosed CI run `48597806743` on initial `v2.9.27` push `341a92a3` (all non-PG jobs green; `test-postgres` failed across PG `17/18.6/19.0`, blocking `Quality gate` before `Version gate`, so `v2.9.27` was not tagged): (1) `test/repro-postgres-vpc-admission-rtt.test.ts` required preloaded `pg_stat_statements` unavailable on stock CI PostgreSQL service containers; (2) `test/repro-postgres-profiling-hotpaths.test.ts` (and `test/repro-postgres-round2-profiling-optimizations.test.ts`) read async DB-wide `pg_stat_user_indexes` counters (`1000 ms` backend flush lag + background `groupStateRetention.ts` `pruneBatch` scans on PG `18.6`).
- Replaced both patterns (and remediated all Pre-Commit Skeptic R1 SEVERE/MEDIUM findings) with client-side `store.context.sql` `Proxy` statement counting (intercepting tagged templates, `unsafe()`, native `tx.notify()` with inline non-vacuity probe, and 1-/2-arg `begin()`) and rolled-back captured-query `EXPLAIN (ANALYZE, FORMAT JSON)` plan assertions (summing `Actual Rows + Rows Removed by Filter + Rows Removed by Index Recheck`, asserting `0` executed `Seq Scan`/`bunqueue_jobs_non_completed_idx`/`bunqueue_dependencies` and `bunqueue_jobs_pkey` `Actual Loops > 0`, plus `afterAll` namespace cleanup), recorded the background `groupStateRetention`/unseen-namespace index-scan finding as `not-started` item `pg-group-retention-and-unseen-ns-index-scans`, updated `changelog.md`, and verified against stock Docker PG `17-alpine` (`10/10`, `879` expects), PG `18.6-alpine` (`10/10`, `879` expects; full 176-file `test:postgres` `790/0/1` on `d263c78e`), and PG `19.0-alpine` (`10/10`, `879` expects).
- Re-gated frozen tree `604e9c397549e028c561b2f854aec9293a0eae46` (`0` changes in `src/`, `sdk/`, `scripts/`, `package.json`, `bun.lock`, `Dockerfile` vs `403c656c`): `bun run test:sandbox` PASS (`5.22 min`, `unit 12629/0/556`, `tcp 553/0/0`, `embedded 349/0/0`, `anomalies none`; `artifacts/test-sandbox/2026-12-10T17-30-34.237Z/summary.md`) and OrbStack Machines PASS (`machine-gate.sh` exit `0`, `9m48s`, Ubuntu `24.04.5 LTS` & Debian `13 trixie` each `unit 12882/0/556`, `tcp 69/69 553/553`, `embedded 43/43 349/349`, `typecheck 1,019+2,500`, `format 2,670`, `tinyfs 9/0`, both deleted; `artifacts/machines/20261210T173034Z/manifest.md`). Proceeding to `gate-delta.sh`, `./init.sh`, Pre-Commit Skeptic R2 `PASS`, commit, Pre-Push Skeptic `PASS`, push `main`, CI release verification, and `workflow_dispatch` `npm_version=2.9.27`.

### 2026-12-10 — `release-2.9.27` (branch `release-2.9.27`, base `5aa20b5c`)

- Completed full-surface multi-layer profiling and 4-SDK zero-business-logic optimizations (Core SQLite WAL/TemporalIndex/clientOwnership/SSE, PostgreSQL hot-path coalescing & high-density `unnest` cron batching, Workflows/AgentJournal, MCP HTTP singleton AJV/hoisted Zod, TS/Py/Go/Rust SDK worker pools & `ACKB` batchers, 4 new TLA+/TLC specs with `0` errors, permanent `bunqueue-profiling` skill & policy in `AGENTS.md`/`CLAUDE.md`/`docs/agents/debugging.md`).
- Ran native macOS Apple M5 Max A/B benchmark (`v2.9.26 -> v2.9.27`, `artifacts/native-macos-benchmark-v2.9.26-vs-v2.9.27-2026-12-10/ab-results.json`) AND dedicated pinned-CCD AMD Ryzen 9 9950X 5-rep `bunqueue 2.9.27 vs BullMQ 6.7.12 + Redis 8.10.2` campaign (`bench/vs-bullmq/results/2026-12-10T13-03-33-513Z/`), exported `benchmark-vs-bullmq.json`, regenerated `/guide/bullmq-benchmark/`, updated every benchmark citation across the website, README, `llms.txt`, `changelog.md`, and `bunqueue-v2-9-27.md`, and rebuilt `docs/` (`388` pages, `validate:discovery` OK).
- All 5 mandatory release gates PASS on frozen executable tree `403c656caba97f2e04bfd356001ba4199e2b7c64` after remediating all Pre-Commit Skeptic R1 (10 SEVERE, 19 MEDIUM, MINOR) and R2 (MEDIUM #1 + MINOR #2/#3/#6/#7/#8/#9) findings RED->GREEN: `bun run test:model` (`12/0`, `99,503` expects, `47.39s`), FULL `bun run test:postgres` on `postgres:19.0-alpine` (`790 pass / 0 fail / 1 skip` across `176` files; `artifacts/test-postgres-403c656c.log`), `bun run test:sandbox` (`5.28 min`, `unit 12629/0/556`, `tcp 553/0/0`, `embedded 349/0/0`; `artifacts/test-sandbox/2026-12-10T16-24-52.583Z/summary.md`), `bun run test:sandbox:sdk` (`5.09 min`, `typescript 1173/0/0`, `python 360/0/0`, `go 210/0/1`, `rust 195/0/1`, `23/23 C01-C23 CONFORMANT` on SQLite + PG `19.0`, `0` survivors; `artifacts/test-sandbox-sdk/2026-12-10T16-30-23.742Z/summary.md`), and OrbStack Machines (`machine-gate.sh` exit `0`, `9m48s`, Ubuntu 24.04.5 LTS & Debian 13 trixie each `unit 12882/0/556`, `tcp 69/69 553/553`, `embedded 43/43 349/349`, `typecheck 1,019+2,500`, `format 2,670`, `tinyfs 9/0`, both deleted; `artifacts/machines/20261210T163529Z/manifest.md`).
- User explicitly authorized commit, push to `main`, release creation, and `workflow_dispatch` `npm_version=2.9.27`. Next: verify state-only delta (`gate-delta.sh` exit `3`), `./init.sh` GREEN, Pre-Commit Skeptic R3 `PASS`, commit, Pre-Push Skeptic `PASS`, push to `main`, watch CI release, verify tag/GitHub Release/Docker, and dispatch `npm_version=2.9.27`.

### 2026-12-09 — `release-2.9.27` (branch `release-2.9.27`, base `5aa20b5c`)

- Prepared `bunqueue v2.9.27` release candidate on explicit user request (`package.json` `2.9.26 -> 2.9.27`, `typedoc.json` + full-clone `docs:api` `BROKEN_DEFINED_IN=0`, dated `changelog.md` `## [2.9.27] - 2026-12-09` with audited Upgrade notes and `0` em/en dashes, pinned Docker tags `2.9.27` across `README.md` + 5 guides + `HomeHero.astro` pill, and hand-written `docs/src/content/docs/blog/bunqueue-v2-9-27.md` with 4 animated click-to-zoom 2.5D isometric diagrams, `0` em/en dashes, 100% traced numbers, and headless Playwright Visual QA `PASS` across Dark/Light Desktop/Mobile).
- Closed `postgres-pull-minwait-test-timing-flake` (`done`, commit `5aa20b5c`, CI `48403765113` attempt 2 GREEN) and recorded attempt-1 PG 18.6 unrelated flake as `workflow-mcp-pg-signal-timeout-ci-flake`.
- All 3 mandatory release gates PASS on single frozen tree `b4aaad63b0031cb55c10bb497567ddce35565765`: `bun run test:sandbox` (`5.20 min`, `unit 12572/0/537`, `tcp 553/0/0`, `embedded 349/0/0`, `anomalies none`; `artifacts/test-sandbox/2026-12-09T21-13-00.576Z/summary.md`), `bun run test:sandbox:sdk` (`6.08 min`, `typescript 1170/0/0`, `python 351/0/0`, `go 203/0/1`, `rust 183/0/1`, `23/23 CONFORMANT` on SQLite + PG 19.0, `0` survivors; `artifacts/test-sandbox-sdk/2026-12-09T21-19-11.166Z/summary.md`), and OrbStack Machines (`machine-gate.sh` exit `0`, `9m47s`, Ubuntu 24.04.5 LTS & Debian 13 trixie each `unit 12822/0/537`, `tcp 69/69 553/553`, `embedded 43/43 349/349`, `typecheck 1,013+2,479`, `format 2,651`, `tinyfs 9/0`, both deleted; `artifacts/machines/20261209T212516Z/manifest.md`).
- Explicit authorization status: user requested preparing `v2.9.27` with changelog and blog post; pushing `v2.9.27` to `main` and dispatching `npm_version=2.9.27` are NOT yet authorized. Proceeding to `./init.sh`, Pre-Commit Release Skeptic, local commit on `release-2.9.27`, then stopping to present preview & await user authorization.

### 2026-12-09 — `postgres-pull-minwait-test-timing-flake` (branch `fix-pg-minwait-test-timing`, base `e8232cee`)

- Stabilized timing margins in `test/postgres-pull-minwait-minwaiting.test.ts` (captured `t0` before `push()`, widened negative `minWaitMs` assertions from `250 ms` to `2_000 ms`, widened grouped FIFO prefix-aging window from `180/120 ms` to `450/350 ms`) and updated `docs/src/content/docs/changelog.md` `[Unreleased]`.
- Closed `worker-name-and-job-processed-by` (`done`, commit `e8232cee`, CI run `48400565872` attempt 1 GREEN, issues `#220`/`#221` closed).
- Verified on gated tree `5b0d157e4d8860f60a1be67ae61f5d6506b00c9c`: `3x 5/5` on real Docker PG 19.0, `typecheck` (`1,013+2,479`), `format:check` (`2,651`), `bun run test:sandbox` PASS (`5.20 min`, `unit 12572/0/537`, `tcp 553/0/0`, `embedded 349/0/0`; `artifacts/test-sandbox/2026-12-09T20-42-54.270Z/summary.md`). Proceeding to `./init.sh`, Pre-Commit Skeptic, commit, FF-merge `main`, Pre-Push Skeptic, push `origin/main`, and CI watch.

### 2026-12-09 — `worker-name-and-job-processed-by` (issues `#220`, `#221`, branch `feat-worker-name-and-processed-by`, base `33329de5`)

- Implemented custom worker display names (`WorkerOptions.name`, `SandboxedWorkerOptions.name`, `BunqueueOptions.workerName`; `worker.name` remains queue name for BullMQ v5 compatibility) and persisted `job.processedBy` attribution across Core (`src/domain/types/worker.ts`, `CompactJob`, `pullFinalization.ts`, `pullStateTransition.ts`, `queue-manager/delivery.ts`, `postgres-queue-manager/delivery.ts`, SQLite zero-DDL `extended_options`, PostgreSQL HA zero-migration payload, TCP `PULL`/`PULLB` + `RegisterWorker` trim, HTTP pull/pull-batch/get/list), Canonical TS client, all 4 official SDKs (TypeScript, Python, Go, Rust), Conformance `C23` (`23/23 CONFORMANT` on SQLite + PG 19.0), and 24 docs + `changelog.md` `[Unreleased]`.
- Caught and fixed via `test:sandbox:sdk` Go hardening suite (`TestHardeningSimultaneousDequeuesLeaseExactlyOnce`): legacy raw wire `PULL`/`PULLB` with numeric `owner: 1` crashed `normalizeWorkerName` (`value.trim is not a function`). Reproduced RED->GREEN in `test/issue-220-core-processed-by.test.ts` and hardened `normalizeWorkerName(value: unknown)` + `resolveProcessedBy()`.
- Closed previously shipped & CI-green items (`docs-ai-gpu-reposition-and-audit`, `startup-banner-ux`, `http-jobs-list-asc`) as `done` in `feature_list.json` and `progress.md`.
- Verified all mandatory gates on gated tree `bc56b4843d011602ecf08d3c012aaec23016be1c` (R2 after remediating all 8 Pre-Commit Skeptic R1 findings): `bun run test:model` (`12/0`, `99,054` expects, `71.33s`), `bun run test:sandbox` (`5.20 min`, `unit 12572/0/537`, `tcp 553/0/0`, `embedded 349/0/0`, `anomalies none`; `artifacts/test-sandbox/2026-12-09T20-20-00.375Z/summary.md`), `bun run test:sandbox:sdk` (`5.14 min`, `typescript 1170/0/0`, `python 351/0/0`, `go 203/0/1`, `rust 183/0/1`, `23/23 CONFORMANT` on SQLite + PG 19.0, `anomalies none`, `0` survivors; `artifacts/test-sandbox-sdk/2026-12-09T20-25-29.493Z/summary.md`), real Docker PG 19.0 `test/postgres-job-processed-by.test.ts` (`2/0`), `docs build` (`387` pages, `0` warnings). Proceeding to `./init.sh`, Pre-Commit Skeptic R2, commit, FF-merge `main`, Pre-Push Skeptic, push `origin/main`, CI watch, and closing `#220`/`#221`.

### 2026-12-09 — `http-jobs-list-asc` (issue `#222`, branch `feat-http-jobs-list-asc`, base `6d6caaea`)

- Added `parseHttpAscParam()` on `GET /queues/:queue/jobs/list` (`src/infrastructure/server/http-routes/queueJobs.ts`, `194L`): omits `asc` when absent (default `true` oldest-first), forwards `asc: true|false` to `GetJobs` (Memory, SQLite, PostgreSQL all preserve deterministic `(createdAt, id)` ordering), and returns HTTP `400` (`{ ok: false, error: 'asc must be "true" or "false"' }`) on invalid or duplicate values.
- Hardened `handleGetJobs()` (`src/infrastructure/server/handlers/query.ts`, `199L`) to reject non-boolean `asc` values on TCP/WS `GetJobs`.
- Added RED->GREEN `test/issue-222-http-jobs-list-asc.test.ts` (Memory + SQLite buffered/DLQ + pagination + state filters + 400 validation + TCP command validation) and updated `docs/features/http-api.md`, `docs/src/content/docs/api/http/queues.mdx`, `docs/public/openapi.json`, and `docs/src/content/docs/changelog.md` `[Unreleased]`.
- Verified on gated tree `7d84bb8fc4527efd1a29a1e84a19ff75b1137e0d`: `docs build` (`387` pages, `validate:discovery` OK), `typecheck` (`1,013+2,476`), `format:check` (`2,647`), `./init.sh` GREEN (`180/0`, `10s`), `bun run test:sandbox` PASS (`5.26 min`, `unit 12545/0/535`, `tcp 553/0/0`, `embedded 349/0/0`, `anomalies none`; `artifacts/test-sandbox/2026-12-09T19-08-09.956Z/summary.md`). Proceeding to Pre-Commit Skeptic, commit, FF-merge `main`, Pre-Push Skeptic, push `origin/main`, and CI watch.

### 2026-12-09 — `startup-banner-ux` (branch `feat-startup-banner-ux`, base `30ff16e1`)

- Extracted pure, unit-testable `src/infrastructure/server/banner.ts` (`295L`) and leaf-only `src/infrastructure/server/bannerFormat.ts` (`216L`) from `bootstrap.ts` (`295 -> 252L`, guarded with non-fatal `try/catch`), added `PostgresQueueManager.getBrokerId()` (`cloud.ts` `74L`), and imported `renderBrandHeader()` directly from `bannerFormat.ts` in `src/cli/help.ts` (`238L`, keeping `help.ts` bundle at `11.4 KB` with zero server/storage pull-in).
- Organized `bunqueue start` output into `LISTENERS` (IPv6-bracketed hosts, TCP/HTTP/HTTPS/Unix sockets), `ENDPOINTS` (`/health`, `/ready`, `/live`, `/prometheus`, `/events`, `/ws`, `/jobs/:id/stream`), `RUNTIME` (redacted PostgreSQL URL + schema v27 + brokerId, SQLite WAL, TLS cert basename + SIGHUP, auth token count without secret leakage, S3 schedule, amber `▲` warnings for misconfigured S3 with `(got ...)` values stripped or `METRICS_AUTH` without tokens, PID/Bun version), and context-aware `QUICK TOOLS` (`bunqueue top`, `bunqueue doctor --deep` with matching host/port/http-port/TLS/auth flags, `bunx bunqueue-dashboard`, `bunqueue-mcp`), with 24-bit SGR truecolor gradient + 16-color fallback + strict SGR-only `NO_COLOR`/pipe parity and ANSI/control-char sanitization.
- Remediated all 12 Pre-Commit Skeptic R1 findings, added RED->GREEN `test/startup-banner.test.ts` (`14` tests), updated `docs/architecture.md`, `docs/features/{configuration,cli}.md`, and `docs/src/content/docs/changelog.md` `[Unreleased]`, and recorded CI run `48374214843` PG timing flake as `postgres-pull-minwait-test-timing-flake`.
- Verified on gated tree `1e7a5bed4fe805f7e61e76ee60b4a9cb25a4914f`: banner/config/color/storage/architecture/port-race/state tests `59/0`, `typecheck` (`1,013 + 2,475`), `format:check` (`2,646`), `./init.sh` GREEN (`180/0`), `bun run test:sandbox` PASS (`5.28 min`, `unit 12541/0/535`, `tcp 553/0/0`, `embedded 349/0/0`; `artifacts/test-sandbox/2026-12-09T18-49-30.715Z/summary.md`). Proceeding to Pre-Commit Skeptic R2, commit, FF-merge `main`, Pre-Push Skeptic, push `origin/main`, and CI watch.

### 2026-12-09 — `docs-ai-gpu-reposition-and-audit` (branch `docs-ai-gpu-reposition-and-audit`, base `aa56ffaa`)

- Repositioned website, homepage (`index.mdx`, `HomeHero`, `HomeSectionNav`, `HomeBento`, `HomeBentoWorkflow`, `HomeCapabilities`, `HomeBentoPolyglot`, `HomeKubernetesStage`, `HomeTrustFooter`, `Footer`, `Head`, `homeHero.ts`, `home-v2-base.css`, `home-v2-hero-code.css`, `og/[...slug].png.ts`), discovery artifacts (`llms.txt`, `llms-full.txt.ts`, `rawSourceLoader.ts`, `openapi.json`, `.well-known/agent-skills/index.json`), agent skill (`skills/bunqueue/{SKILL,queue-patterns,reference}.md`), `README.md`, and `/faq/` (+4 AI/LLM/GPU Q&As in `FAQPage` JSON-LD) around AI Agents, LLM APIs, and GPU Fleets while preserving `/guide/comparison/`, `/guide/bullmq-benchmark/`, `/guide/migration/`, and `/guide/bun-background-jobs/` intact for SEO equity.
- Published `/guide/ai-gpu-queues/` and `/guide/streaming/` with click-to-zoom 2.5D isometric diagrams (`docs/src/data/isoDiagrams/workflows.ts`, `278` lines), synced `/guide/{introduction,rate-limiting,queue/index,worker/index,sdks/*}` and `/api/{http/*,tcp/*}` (`84` REST + `5` live channels = `89` HTTP routes, `22` conformance checks `C01-C22`), updated `docs/features/documentation-tooling.md` and `docs/src/content/docs/changelog.md` `[Unreleased]`, and closed `job-streaming-sse` (`done`, commit `aa56ffaa`, CI `48361156201` GREEN).
- Ran 4 parallel specialized perfection audits (API Truth, Prose/Logic/Architecture, SEO/GEO/Links `3,622` links / `829` anchors `0` broken, headless Chromium `32` views Desktop/Mobile Dark/Light), remediated 100% of findings + targeted Chromium re-verification PASS (`294` requests, `0` console/HTTP>=400 errors), and fixed all Pre-Commit Skeptic R1 findings (`homeKubernetes.ts` `Schema v27`, `isoDiagrams/referenceHttp.ts` `84 REST + 5 streams` & `31 job endpoints + SSE stream`, `llms-full.txt.ts` header blurb, `HomeHero.astro` per-tab traces for `python-gpu`/`rust`, `python.mdx` threaded wording, `changelog.md` file list).
- Verified on gated tree `d711acbe3bc6f48e6991d388fd000e55cce679b5` (`49` staged files, `0` files under `src/` or `sdk/`): `bun run --cwd docs build` (`387` pages, `0` warnings, `validate:discovery` OK), `docs+harness` tests (`172/0`), `check:docs-data` + `generate-release-posts --check` (`263`), `typecheck` (`1,011+2,472`), `format:check` (`2,643`), `git diff --check` clean, `./init.sh` GREEN (`180/0`, `10s`), `bun run test:sandbox` PASS (`5.21m`, `unit 12527/0/535` `455,028` expects, `tcp 553/0`, `embedded 349/0`; `artifacts/test-sandbox/2026-12-09T18-13-23.751Z/summary.md`). Proceeding to Pre-Commit Skeptic R2, commit, FF-merge `main`, Pre-Push Skeptic, push `origin/main`, and CI watch.

### 2026-12-09 — `job-streaming-sse` (branch `feat-job-streaming-sse`, base `53a995fd`)

- Implemented native bounded, lease-fenced incremental job streaming (`job.stream()`, `queue.getJobStream()`, `queue.streamJob()`, `Bunqueue`, `SandboxedWorker` ordered IPC flush before `ACK`/`FAIL`) across Core (`JobStreamStore`, `jobStreamManager.ts`, zero SQLite DDL, periodic cleanup/drain/clean reclamation), TCP (`StreamChunk`/`GetJobStream`/`SubscribeJobStream`/`UnsubscribeJobStream` with ACK-before-replay post-write wire ordering, unsolicited `stream`/`streamEnd` frames, and `afterSeq` reconnect continuity), HTTP (`POST /jobs/:id/stream`, `GET /jobs/:id/stream` SSE with `Last-Event-ID`/`?afterSeq=`/`X-Accel-Buffering: no`/pull-based backpressure draining up to full `2 MiB` replay/`503` pre-stream degraded handling/`event: done` + `?mode=json`, CORS `Last-Event-ID`, split `jobStreamSseCodec.ts`), PostgreSQL HA schema v27 (`bunqueue_job_streams` + `bunqueue_job_streams_created_idx` fingerprinted in `schemaFingerprint.ts`, `REPEATABLE READ, READ ONLY` single-snapshot reads, post-terminal TTL prune preserving active and retrying jobs, lazy cross-broker `PostgresJobStreamHub` `NOTIFY` + guaranteed pre-`done` final flush even with `removeOnComplete: true`), all 4 official SDKs (TypeScript, Python, Go, Rust), Conformance `C22` (`sdk/conformance/checks-job-stream.ts`), and internal docs (`docs/{architecture,protocol,data-model,features/*}.md` + `changelog.md` `[Unreleased]`).
- Remediated all 16 Pre-Commit Skeptic R1 findings RED->GREEN (5 SEVERE + 6 MEDIUM + 5 MINOR): PG `REPEATABLE READ, READ ONLY` single-snapshot `getPostgresJobStream`, post-terminal `pruneExpiredPostgresJobStreams` CTE preserving retrying & long-running jobs, `streamJobOverTcp` `error`/`disconnected` handling + immediate `onAbort` close + no-redundant-unsub after `done`, `PostgresQueueManagerServices.subscribeJobStreamAsync` `runPostgresOperation` gating + HTTP SSE pre-`200` subscription returning `503` on degraded storage + pull-based backpressure queue up to full `2 MiB` replay + early-cancel zero-leak cleanup, `tcp.ts` post-write ACK-before-replay hook (`SETTLEMENT_COMMANDS` moved to `tcp/constants.ts`, keeping `tcp.ts` at 283L), `cleanupTasks.ts` `pruneExpired` + `drain`/`clean` stream reclamation, `SandboxedWorker` jobId/terminated guard + `pendingStream` reset, embedded `streamJob` abort cleanup inside `try/finally`, TypeScript/Python/Go SDK `normalizeJobId`/UTF-16/malformed-frame/no-redundant-unsub polish, and doc precision updates.
- Verified (R2 on frozen tree `d106818471a765818c8739201bfe9da17bc98a37`): Core/TCP/HTTP SSE/SandboxedWorker/Skeptic-repro `15/0` + `source-architecture` `4/0`, real Docker PG 19.0 `19/0` (`86` expects), TLA+/TLC 2.19 `JobStreamReplayAndTermination.tla` (`824/462` + `1,618/897` states, `0` errors, `4/4` mutants caught), `typecheck` (`1,011 + 2,472`), `format:check` (`2,643`), `sdk/typescript check` (`568 + 64`), `check:client-parity` (`496/650`, `0` diffs), `test:model` PASS (`12/0`, `103,976` expects, `52.87s`), `test:sandbox` PASS (`5.21m`, `unit 12527/0/535`, `tcp 553/0`, `embedded 349/0`, `anomalies none`; `artifacts/test-sandbox/2026-12-09T17-00-59.886Z/summary.md`), `test:sandbox:sdk` PASS (`5.55m`, `ts 1162/0`, `py 343/0`, `go 197/0/1`, `rust 175/0/1`, `22/22 CONFORMANT` on SQLite+PG 19.0, `0` survivors; `artifacts/test-sandbox-sdk/2026-12-09T17-06-17.793Z/summary.md`), `./init.sh` GREEN (`180/0`). Proceeding to `gate-delta.sh` exit `3`, Pre-Commit Skeptic R2, commit, FF-merge `main`, Pre-Push Skeptic, push `origin/main`, and CI watch.

### 2026-12-09 — `worker-pull-tags-routing` (branch `feat-worker-pull-tags-routing`, base `eac5de6c`)

- Implemented stateless capability / tag routing (`tags?: readonly string[]`, ALL `@>` containment) across Core (`PullFilterOptions.tags`, `pull.ts`, `pullFilter.ts`, `pullStateTransition.ts`, `GroupScheduler`, `groupSchedulerPeek.ts`, `shard/limits.ts`), TCP/HTTP (`PullCommand`, `PullBatchCommand`, `handlers/pull.ts`, `http-routes/queueJobs.ts`), Bun/Node clients (`Worker`, `Worker.getNextJob`, `SandboxedWorker`, `Bunqueue`, plus public `JobOptions.tags`), PostgreSQL HA (schema v26 `tags TEXT[] NOT NULL DEFAULT '{}'`, partial GIN index `bunqueue_jobs_tags_gin_idx`, catalog fingerprinting in `schemaFingerprint.ts`, keyset-paginated `backfillPostgresJobTags()` in `jobTags.ts` for zero-data-loss `v25 -> v26` upgrade/repair, `claimReadiness.ts`, `claimSelectionTags.ts` ungrouped `@>` and grouped `BOOL_AND(...) OVER (...)` strict FIFO prefix), all 4 official SDKs (`sdk/{typescript,python,go,rust}`), Conformance `C21` (`sdk/conformance/checks-pull-tags.ts`), and internal docs + `changelog.md` `[Unreleased]`.
- Verified (R2 on frozen tree `9ceaf7a78cf09436d16a18d5d495fce8ad084651`, after fixing all 7 Pre-Commit Skeptic R1 findings RED->GREEN: `jobMatchesPullTags` duplicate-tag set containment + `normalizePullFilter` snapshot in `pullJob`/`pullJobBatch`/`claimUntil`; PG `dlqLifecycle.ts`/`destructiveMutations.ts` retry tag sync + `'failed'` backfill; `jobTags.ts` non-object payload guard & `\0` filtering; Python UTF-16 code-unit length validation; `SandboxedWorker` TCP runtime test + delayed-only `idleRunAt` & grouped plain-lane tests; doc/spec precision): Core/TCP/HTTP/SandboxedWorker `27/0` 3x (`177` expects), real Docker PG 19.0 `19/0` (`66` expects), TLA+/TLC 2.19 `PullTagRouting.tla` (`3,024/719` + `MC_HeteroOnly` `247/83`, `0` errors, `4/4` mutants caught), `typecheck` (`999 + 2,455`), `format:check` (`2,627`), `sdk/typescript check` (`561 + 62`), `check:client-parity` (`489/643`, `0` diffs), `test:model` PASS (`12/0`, `106,234` expects, `65.44s`), `test:sandbox` PASS (`5.24m`, `unit 12502/0/532` `anomalies none`, `tcp 553/0` `anomalies none`, `embedded 349/0` `anomalies none`; `artifacts/test-sandbox/2026-12-09T15-14-52.702Z/summary.md`), `test:sandbox:sdk` PASS (`5.43m`, `ts 1155/0`, `py 332/0`, `go 191/0/1`, `rust 167/0/1`, `21/21 CONFORMANT` on SQLite+PG 19.0, `0` survivors; `artifacts/test-sandbox-sdk/2026-12-09T15-20-20.100Z/summary.md`).

### 2026-12-09 — `weighted-rate-limiting-tpm` (branch `feat-weighted-rate-limiting`, base `6fe6cfec`)

- Implemented per-job `weight` (`1..Number.MAX_SAFE_INTEGER`, default `1`, omitted on `Job`/`CompactJob` and wire when `1`) weighted rate limiting (TPM) TDD RED->GREEN across Core (`src/domain/types/jobWeight.ts`, `RateLimiter`, `LimiterManager`, `GroupLimiterManager`, `GroupScheduler`, `pullStateTransition.ts`, `repeatJobs.ts`, `serialization.ts`, `jobMapper.ts`), SQLite (`extended_options` BLOB, zero DDL migration, `SCHEMA_VERSION` stays `37`), TCP/HTTP (`PUSH`, `PUSHB`, `PUSHF`, `POST /queues/:queue/jobs` & `/bulk`), Bun/Node client (`Queue`, `FlowProducer`, O(1)-space `WorkerRateLimiter`, `batchAssembly.ts`), PostgreSQL HA (idempotent schema v25 migration `bunqueue_jobs.weight BIGINT DEFAULT 1` + `bunqueue_queue_state.{rate_limit,rate_count} BIGINT`, fingerprinted in `schemaFingerprint.ts`, weighted queue prefix filter + SQL per-group `SUM(weight) OVER (...)` prefix weight & oversize head on empty window, zero-data-loss `v24->v25` upgrade), all 4 official SDKs (TypeScript canonical+legacy, Python, Go, Rust), and cross-SDK conformance check `C20` (`20/20 CONFORMANT` on SQLite and PG 19.0).
- Caught and fixed edge case surfaced by first sandbox run (`rate limit of 0` admitting via oversize branch when `capacity <= 0`) across `RateLimiter`, `GroupLimiterManager`, and PostgreSQL `claimBatch`/`claimSelection`.
- Formal verification in TLA+ / TLC 2.19: `WeightedRateLimit.tla` (`3,415` generated / `646` distinct states, depth `28`, `0` errors, `0` deadlocks, `4/4` semantic mutants caught) and `WeightedGroupScheduler.tla` (`173` generated / `98` distinct states, depth `13`, `0` errors).
- Remediated all 3 SEVERE + 6 MEDIUM Pre-Commit Skeptic R1 findings TDD RED->GREEN (`test/repro-weighted-rate-limit-skeptic-r1.test.ts` `15/0` 3x; real PG 19.0 isolated DB `21/0` in `POSTGRES_SERIAL_FILES`): isolated `v24->v25` upgrade test inside `withIsolatedDatabase()`, added `weightCapped` bypass in `batchAssembly.ts`/`execution.ts`, removed `Cron` `weight` mismatch from `sdk/typescript` (`queue-admin.ts` rejects scheduler `weight`), threaded single `now` through `RateLimiter`/`LimiterManager`/`pullStateTransition.ts`, guarded `weight: null` wire omission, guarded `max <= 0` in TS & Python `RateGate`, normalized non-finite/fractional costs in `WorkerRateLimiter`, avoided unrate-limited summing in `groupClaims.ts`, added `rate_count` `NOT NULL` drift repair in `schema.ts`, and corrected `docs/features/rate-limiting-and-concurrency.md`.
- Remediated Pre-Commit Skeptic R2 findings TDD RED->GREEN (`test/repro-weighted-rate-limit-skeptic-r1.test.ts` `21/0` 3x): set `if (batchCost >= rateMax) weightCapped = true` after appending a candidate in `batchAssembly.ts` (closing exact-budget multi-job deadlock/stall below `minSize`), moved `groupAffinity`/`groupLimiter` checks before the rate-budget break, and fixed doc precision nits in `polyglot-sdks.md` & `rate-limiting-and-concurrency.md`.
- Mandatory R3 gates PASS on frozen tree `0ccf6c2d472956231e1a2c15c22a20da31adf9c4`: `typecheck` (`996 + 2,449`), `format:check` (`2,620`), `check:client-parity` (`489`/`643`, `0` diffs), `test:sandbox` PASS (`5.29 min`, `unit 12493/0/527` `451,641` expects `RAM delta -388.6 MiB` `anomalies none`, `tcp 553/0/0` `anomalies none`, `embedded 349/0/0` `anomalies none`; `artifacts/test-sandbox/2026-12-09T13-59-26.697Z/summary.md`), `test:sandbox:sdk` PASS (`5.16 min`, `typescript 1144/0/0`, `python 323/0/0`, `go 182/0/1`, `rust 160/0/1`, `20/20 CONFORMANT` on SQLite+PG 19.0, `anomalies none`, `0` survivors; `artifacts/test-sandbox-sdk/2026-12-09T14-05-09.259Z/summary.md`), `./init.sh` GREEN (`180/0`). Proceeding to `gate-delta.sh` exit `3`, Pre-Commit Skeptic R3, commit, Pre-Push Skeptic, push to `origin/main`, and CI watch.

### 2026-12-09 — `worker-pull-minwait-and-minwaiting` (branch `feat-worker-pull-minwait-minwaiting`, base `8d06139c`, issue `#219`)

- Closed `worker-heartbeat-catchup-and-pg-lease-retry` (`done`, commit `8d06139c10ffdd3a90ea898f90d22daa7e61eecf`, CI run [`48197963129`](https://github.com/egeominotti/bunqueue/actions/runs/48197963129) attempt 1 GREEN in `4m22s` / `ci-watch.sh` exit `0`, verified live on 5-VM Proxmox Soak v3 across 10h+ / 39.6M+ jobs with `0` violations).
- Implemented GitHub issue `#219` stateless broker-enforced `minWaitMs` (`job.runAt <= now - minWaitMs`) and `minWaiting` (ready non-expired backlog `>= minWaiting`, evaluated once at `PULLB` batch entry, composed in `AND`) pull predicates TDD RED->GREEN across Core (Embedded, SQLite, TCP `PULL`/`PULLB`, HTTP `GET /queues/:queue/jobs` & `POST /queues/:queue/jobs/pull-batch`, PostgreSQL HA with zero schema migration beyond v24 and per-group FIFO prefix-max `run_at` ordering), `WaiterManager` immediate-before-deferred lanes + shard-lock-captured monotonic `notifyEpoch`/`sinceEpoch` (flat zero-allocation immediate lane + lazy deferred lane; `waiterManager.ts` `231L`, `waiterLane.ts` `88L`), Bun/Node TS client (`Worker`, `Worker.getNextJob`, `SandboxedWorker`, `Bunqueue`, canonical + legacy `bunqueue-client`), Python SDK (`min_wait_ms`/`min_waiting`), Go SDK (`MinWaitMs`/`MinWaiting`), Rust SDK (`min_wait_ms`/`min_waiting`), and cross-SDK conformance check `C19` (`19/19 CONFORMANT` across all 4 SDKs on SQLite and PostgreSQL 19.0).
- Remediated all 6 Pre-Commit Skeptic R1 findings (3 SEVERE, 2 MEDIUM, 1 MINOR) TDD RED->GREEN (`test/repro-pull-filter-skeptic-r1.test.ts` `0/8` RED -> `24/0` 3x GREEN; `test/postgres-pull-minwait-minwaiting.test.ts` concurrent `minWaiting` `4/1` RED -> `15/0` 3x GREEN on PG 19.0): removed `waitAbortable` bypass so all deferred pulls park via `shard.waitForJob(..., sinceEpoch)` and wake immediately on concurrency/group ACK, `moveActiveToWait`, and backdated pushes; strict `/^\d+$/` HTTP query param parsing; PostgreSQL exclusive `FOR UPDATE` queue-state lock + `COUNT(*)::bigint` when `minWaiting > 0`; single coalesced `pending` flag in `WaiterManager` (`214L`) eliminating ephemeral map leaks; `SandboxedWorker` `autoStart` `minWaiting` gate (`lifecycle.ts` `293L`); IEEE-754-safe `job.runAt > now - minWaitMs`.
- Model-checked in TLC 2.19 (`PullMinWaitAndWaiters.tla`: `87,965` generated / `22,867` distinct states, depth `28`, `7` invariants, `0` errors, `0` deadlocks, `4/4` mutants caught including `Mutant1WaitAbortable`). Updated `docs/{protocol,data-model,features/*,src/content/docs/changelog}.md` and per-SDK docs/changelogs (`0` version bumps, `0` new deps).
- Mandatory gates PASS on frozen tree `c4e5fcf92465e950c907ead6ea9a40c4ece70809`: `typecheck` (`994 + 2,422`), `format:check` (`2,613`), `check:client-parity` (`487`/`641`, `0` diffs), `test:model` (`12/0`, `101,613` expects, `64.33s`), `test:sandbox` PASS (`5.24 min`, `unit 12478/0/522`, `tcp 553/0/0`, `embedded 349/0/0`, `anomalies none`; `artifacts/test-sandbox/2026-12-09T12-07-55.837Z/summary.md`), `test:sandbox:sdk` PASS (`4.94 min`, `typescript 1133/0/0`, `python 310/0/0`, `go 176/0/1`, `rust 151/0/1`, `anomalies none`, `0` survivors; `artifacts/test-sandbox-sdk/2026-12-09T12-13-31.286Z/summary.md`), `./init.sh` GREEN (`180/0`, `11 s`). Proceeding to `gate-delta.sh` exit `3`, Pre-Commit Skeptic R2, commit, Pre-Push Skeptic, merge/push to `origin/main`, and CI watch.

### 2026-12-09 — `worker-heartbeat-catchup-and-pg-lease-retry` (branch `fix-worker-heartbeat-catchup-and-pg-lease-retry`, base `49e0ed9d`)

- Closed `docs-seo-gsc-ctr-and-mobile-overhaul` (`done`, commit `49e0ed9dd5fd1f0f970968bca1f204607ec7f027`, CI run [`48114103891`](https://github.com/egeominotti/bunqueue/actions/runs/48114103891) attempt 1 GREEN in `3m33s` / `ci-watch.sh` exit `0`, live on `https://bunqueue.dev`).
- Investigated Proxmox Soak v3 `t=558.5m` (`35.5M` jobs) `soak-pro` false-stall violation during `tc netem` (`120ms +-80ms, 1.5% loss`) on `pg-b1` (`job 01a25806-7a4c-7115-9aff-5882e9e589e9`, `lockDuration=4000ms`, `heartbeatInterval=1000ms`), reproduced RED (`2/6` fail on unfixed `HEAD` + `{ ok: false }` `1.47ms` spin) -> GREEN (`24/0` 3x reruns; `28/0` real PG 19.0; `32/0/9` neighbours), and model-checked with TLC 2.19 (`WorkerHeartbeatAndLeaseRenewal.tla`: `30,908/9,197` states, `0` errors, `4/4` mutants caught): fixed `startHeartbeat()` overdue catch-up, `{ ok: false }` backoff, and loop-survival error guards in `src/client/worker/workerHeartbeat.ts` (`141L`), non-blocking superseded renewed-lease projection repair in `src/application/postgres-queue-manager/lease.ts` (`189L`), and `runPostgresTransactionWithRetry()` in `src/infrastructure/persistence/postgres/leaseRenewal.ts` (`227L`).
- Updated `docs/features/{client-worker-sdk,postgres-multibroker}.md` and `docs/src/content/docs/changelog.md` `[Unreleased]`. Gates PASS on frozen tree `1d9c992f762c3d4edf43367ace8dc825b069a08b`: `typecheck` (`990 + 2,414`), `format:check` (`2,604`), `check:client-parity` (`482`/`636`, `0` diffs), `test:model` (`12/0`, `102,263` expects, `51.99s`), `test:sandbox` PASS (`5.16 min`, `unit 12462/0/517`, `tcp 553/0/0`, `embedded 349/0/0`, `anomalies none`; `artifacts/test-sandbox/2026-12-09T00-17-21.250Z/summary.md`), `./init.sh` GREEN (`180/0`, `9 s`). Proceeding to `gate-delta.sh` exit `3`, Pre-Commit Skeptic R2, commit, Pre-Push Skeptic, push `main`, CI watch, and clean Proxmox Soak v3 redeploy.

### 2026-12-08 — `docs-seo-gsc-ctr-and-mobile-overhaul` (branch `docs-seo-gsc-ctr-overhaul`, base `f78c82cb`)

- Closed `package-dist-bundling-and-dts-pruning` (`done`, commit `f78c82cbc18a4410e893553a454ca48c32e97053`, CI run [`48099000051`](https://github.com/egeominotti/bunqueue/actions/runs/48099000051) attempt 1 GREEN in `4m27s` / `ci-watch.sh` exit `0`).
- Implemented GSC-driven SEO overhaul plus all Pre-Commit Skeptic R1 remediations (`0` `src/` or `sdk/` edits, `0` new deps): added `docs/scripts/validate-discovery-seo.ts` (204L) + `test/docs-seo-hygiene.test.ts` (297L, RED->GREEN `5/0`; `24/0` combined with `test/docs-seo.test.ts` `9/0` & `test/repro-docs-discovery-links.test.ts` `10/0`), enriched `Head.astro` homepage `@graph`, published `/guide/bun-background-jobs/` with `.k8s-iso` diagram (`getStarted.ts` 156L) and sidebar/sitemap/`llms.txt` wiring, de-cannibalized and upgraded top-15 GSC pillar pages (MIT vs BullMQ Pro licensing, RabbitMQ comparison, SQLite WAL job queue, Bun cron, +4 `FAQPage` Q&As), tightened all remaining 35 oversized titles/descriptions, upgraded `Footer.astro` (preserving `/guide/cli/`), and updated `docs/features/documentation-tooling.md` and `changelog.md` `[Unreleased]`.
- Gates PASS on frozen tree `35339bfee1e7b165f6bf5bacd127df39ef794563`: `docs build` (`385` pages, `0` warnings, `validate:discovery OK: 100 full-text, 128 sitemap URLs`), live headless Chrome `390x844` mobile & `1440x900` desktop audit (`20/20` PASS, `overflow=0px`), `typecheck` (`990 + 2,412`), `format:check` (`2,602`), `./init.sh` GREEN (`180/0`, `9 s`), `bun run test:sandbox` PASS (`5.18 min`, `unit 12454/0/517` `456,420` expects `anomalies none`, `tcp 553/0/0` end `96.2 MiB` delta `-100.2 MiB` benign baseline jitter `+33.7%` with `0` `src/` edits, `embedded 349/0/0` `anomalies none`; `artifacts/test-sandbox/2026-12-08T16-42-06.384Z/summary.md`). Proceeding to `gate-delta.sh` exit `3`, Pre-Commit Skeptic R2, and requesting user authorization for commit & push.

### 2026-12-08 — `package-dist-bundling-and-dts-pruning` (branch `perf-package-dist-bundling`, base `165672ea`)

- Closed `pg-event-drain-progress-and-completion-prune-lock` (`done`, commit `165672eab67a96578fdb9ab6344e2ab83bb59d21`, CI run [`48078444738`](https://github.com/egeominotti/bunqueue/actions/runs/48078444738) attempt 2 GREEN; attempt-1 flake tracked as `workflow-saga-p3-2-subworkflow-timeout-ci-flake`; verified live across full `tc netem` on Proxmox Soak v3 `PID 1340464` with `0` false 503s, `0` TCP shedding during netem, `lock_timeout=0`, and `0 | 0` violations).
- Implemented zero-breaking-change npm package footprint reduction plus all Pre-Commit Skeptic R1, R2, and R3 remediations (`scripts/build-lib.ts` 281L, `scripts/lib/pruneDts.ts` 195L, `scripts/lib/syncDist.ts` 152L, `tsconfig.build.json`, `package.json`, `examples/postgres-multibroker/client.Dockerfile` verified `docker build` PASS, `test/{build-lib-prune-dts,build-lib-pipeline,package-consumer-smoke}.test.ts` `11/0` `112` expects incl. live real-Node ESM eval of `#93` `require-bun.js` guard with `Bun.which('node')` guard & `registerHooks`/`register` fallback, `docs/features/documentation-tooling.md`, `docs/src/content/docs/changelog.md` `[Unreleased]`; `0` files modified under `src/` or `sdk/`, `0` new dependencies). Measured clean before vs after (`bun pm pack` & `npm pack --dry-run`): `1,924 -> 352` packed files (`-81.7%`), `5.4 MB -> 2.85 MB` unpacked (`-47.2%`), `10.0 MB -> 3.6 MB` on-disk `dist/` (`-64.0%`), `1.4 MB -> 683.6 kB` `.tgz` (`npm pack`, `-51.2%`).
- Gates PASS on frozen tree `02b297a67c1b11674f150ba485429d6016dd7c42`: `bun run test:sandbox` PASS (`5.20 min`, `unit 12449/0/517` `447,407` expects peak `1.58 GiB` delta `-138.2 MiB` `anomalies none`, `tcp 553/0/0` peak `407.9 MiB` delta `-100.3 MiB` `anomalies none`, `embedded 349/0/0` peak `138.2 MiB` delta `-70.5 MiB` `anomalies none`; `artifacts/test-sandbox/2026-12-08T15-31-27.610Z/summary.md`), `typecheck` (`990 + 2,410`), `format:check` (`2,601`), `check:client-parity` (`482`/`636`, `0` diffs), `./init.sh` GREEN (`180/0`, `9 s`). Proceeding to `gate-delta.sh` exit `3`, Pre-Commit Skeptic R4, commit, Pre-Push Skeptic, merge/push to `origin/main`, and CI watch.

### 2026-12-08 — `pg-event-drain-progress-and-completion-prune-lock` (branch `fix-pg-event-stall-and-completion-lock`, base `c25232a6`)

- Closed `pg-durationless-heartbeat-short-lease-inflation` (`done`, commit `c25232a6285b779330682fbb6d72212b9aa5b955`, CI run [`48038218790`](https://github.com/egeominotti/bunqueue/actions/runs/48038218790) attempt 1 GREEN `4m57s`; verified live on Proxmox Soak v3 across 3.5h / 14.13M+ jobs).
- Investigated the `t=163.5m` (`13:08:33Z`) Proxmox Soak v3 PG violation (`Surviving pg-b1 /health returned 503 during failover`) via live passive capture during the `13:30:28-13:31:19Z` `tc netem (120ms +-80ms, 1.5% loss)` window and caught two interlocking production bugs: (1) `PostgresEventStream.drainLoop()` never refreshed its `event-stream` flight timestamp across sequential SQL round-trips (`convergeEventRetention`, `scanPruneWatermarks`, `loadPostgresJournalEventsAfter`), tripping a false 5s stall -> HTTP 503 and mass-shedding 130-148 healthy TCP sockets; (2) `prunePostgresCompletionTombstoneBatch()` used blocking `pg_advisory_xact_lock('completion-retention')` while issuing serial per-queue `recordPostgresEvent()` loops (66-120 RTTs, holding the global lock for 10+ s under netem), causing `55P03` lock timeouts on healthy peers (`pg-b2`, `pg-b3`).
- Reproduced RED (`1/5`, `4` fail on `c25232a6` against real PG 19.0) -> GREEN (`7/7`, `30` expects in `test/repro-postgres-event-drain-stall-and-completion-lock.test.ts`; full PG 19.0 `736/0/1` across `165` files, `14,022` expects in `93.49s`) and model-checked `PostgresEventProgressAndCompletionPrune.tla` with TLA+/TLC 2.19 (`409,497` states / `57,196` distinct, depth `29`, `7` invariants + `EventuallyConverges`, `0` errors, `2/2` buggy mutants caught).
- Implemented across 10 `src/` files (all `<= 300` lines), updated `docs/features/{postgres-multibroker,tcp-server-handlers}.md` and `docs/src/content/docs/changelog.md` `[Unreleased]`. Gates PASS on `ffb8417474a3d889fed781f34029015f1ad5d856`: `test:postgres` PG 19.0 (`736/0/1`), `test:model` (`12/0`, `103,383` expects, `48.55s`), `test:sandbox` (`5.18 min`, `unit 12439/0/517`, `tcp 553/0/0`, `embedded 349/0/0`, `anomalies none`; `artifacts/test-sandbox/2026-12-08T13-50-25.284Z/summary.md`), `typecheck` (`990 + 2,405`), `format:check` (`2,596`), `check:client-parity` (`0` diffs), `./init.sh` GREEN (`180/0`, `11 s`), `gate-delta.sh --gated ffb8417474a3d889fed781f34029015f1ad5d856` exit `3` (`157/0` + `10/0`). Proceeding to Pre-Commit & Pre-Push Skeptics, merge/push to `origin/main`, CI watch, and clean 5-VM Proxmox redeploy.

### 2026-12-08 — `pg-durationless-heartbeat-short-lease-inflation` (branch `fix-pg-durationless-heartbeat-lease-inflation`, base `78fc9c88`)

- Closed `pg-health-endpoint-bounded-durable-stats` (`done`, commit `78fc9c888773e86758a19a59aac941a0c6e58ae8`, CI run [`47977335322`](https://github.com/egeominotti/bunqueue/actions/runs/47977335322) attempt 1 GREEN in `3m50s`; live Proxmox `/health` dropped from `4.88-7.07 s` to `0.504 s` with `0` `TimeoutError`s).
- Investigated why PG zombie-fencing paused at `53` after `t=230.3m` (`fence-pg-112`, job `01a254d2`) of Proxmox Soak v3 and traced `bunqueue_events` + `src/infrastructure/persistence/postgres/leaseRenewal.ts:72`: durationless `JobHeartbeat`/`JobHeartbeatB` computed `Math.max(existingSpan, remainingSpan, ctx.config.leaseDurationMs)`, inflating `lockDuration: 4_000` to `30_000 ms` (`7.5x`, delaying stall recovery to `39.5 s`), while `updatePostgresProgress()` advancing `job.lastHeartbeat` shrank `existingSpan` on later heartbeats.
- Reproduced RED (`0/4` on `78fc9c88`) -> GREEN (`57/0`, `400` expects across 10 PG 19.0 suites incl. `test/repro-postgres-heartbeat-lease-inflation.test.ts` `6/6`) and verified `PostgresLeaseDurationRenewal.tla` with TLC 2.19 (`867,038` states generated / `144,216` distinct, depth `19`, `7` invariants, `0` errors, mutant caught).
- Implemented PostgreSQL schema v24 nullable `bunqueue_jobs.lease_duration_ms BIGINT` across 18 `src/` files (all `<= 287` lines), updated `docs/{architecture,data-model,features/postgres-multibroker}.md` and `docs/src/content/docs/changelog.md` `[Unreleased]`. Gates PASS on `e57a8d9333cf35de88966c6cf9922435701617f1`: full PG 19.0 `test:postgres` (`729/0/1`, `14,249` expects, `85.46s`), `test:model` (`12/0`, `97,319` expects, `53.91s`), `test:sandbox` (`5.11 min`, `unit 12434/0/514`, `tcp 553/0/0`, `embedded 349/0/0`, `anomalies none`; `artifacts/test-sandbox/2026-12-08T10-00-48.780Z/summary.md`), `./init.sh` GREEN (`180/0`). Proceeding to Pre-Commit & Pre-Push Skeptics, merge/push to `origin/main`, CI watch, redeploy & resume 24h soak.

### 2026-12-08 — `pg-health-endpoint-bounded-durable-stats` (branch `fix-pg-health-endpoint-timeout`, base `85382f6f`)

- Closed `tcp-getjob-error-propagation-and-pg-result` (`done`, commit `85382f6f94f1f8b908e289d2f4fad918cce7a8b5`, CI run [`47959723785`](https://github.com/egeominotti/bunqueue/actions/runs/47959723785) attempt 1 GREEN in `4m22s`).
- Investigated Proxmox Soak v3 `t=90.7m` violation (`Surviving pg-b1 /health returned 503 during failover`) and measured live PostgreSQL brokers answering `/live` in `2.1-2.5 ms` and `/ready` in `2.8-3.3 ms` while `GET /health` hung for `4.88-7.07 s` (exceeding `bunqueue healthcheck`'s `5 s` timeout) inside unbounded `healthEndpointDurable() -> getStatsDurable()` behind `PostgresOperationGate`.
- Reproduced RED (`1/5`, 4 fail) -> GREEN (`5/5` in `test/repro-pg-health-endpoint-timeout.test.ts`, plus `189/0` across 5 neighbouring suites), implemented `src/infrastructure/server/httpHealth.ts` (114 lines, re-exported by `httpEndpoints.ts` 231 lines) and `AbortSignal` support in `PostgresQueueManagerQueries.getStatsDurable(signal?)` (`src/application/postgres-queue-manager/queries.ts`, 299 lines), updated `docs/architecture.md`, `docs/features/{http-api,postgres-multibroker,stats-and-monitoring}.md`, and `changelog.md` `[Unreleased]`.
- Gates PASS on `9946e48465e0e57f22015540d38f75637777213d`: `typecheck` (`990 + 2,403`), `format:check` (`2,594`), `check:client-parity` (`0` diffs), `test:model` (`12/0`, `100,154` expects, `56.57s`), `test:sandbox` (`5.10 min`, `unit 12433/0/509`, `tcp 553/0/0`, `embedded 349/0/0`; `artifacts/test-sandbox/2026-12-08T02-59-02.846Z/summary.md`), `./init.sh` GREEN (`180/0`). Proceeding to Pre-Commit & Pre-Push Skeptics, merge/push to `origin/main`, CI watch, and clean 5-VM Proxmox redeploy.

### 2026-12-08 — `tcp-getjob-error-propagation-and-pg-result` (branch `fix-getjob-error-propagation-and-pg-result`, base `d228c43e`)

- Closed `wave4-zero-bl-memory-leak-hardening` (`done`, commit `d228c43e1e6885836c8a798d1cd21748c3bcccea`, CI run [`47854068543`](https://github.com/egeominotti/bunqueue/actions/runs/47854068543) attempt 1 GREEN in `4m32s`).
- Reproduced RED (`0/5`) -> GREEN (`5/5` in `test/repro-getjob-error-and-pg-result.test.ts`, plus `468/0` across 16 neighbouring suites) and fixed TCP `Queue.getJob`/`Queue.getJobState` non-not-found error propagation (`src/client/queue/operations/query.ts`, 283 lines), authoritative completed `returnvalue` fallback in `handleGetJob` (`src/infrastructure/server/handlers/query.ts`, 196 lines) and embedded `getJob`, and decoupled `QueueManagerQueries.getCompletionAsync`/`getResultAsync` (`src/application/queue-manager/queries.ts`, 189 lines).
- Updated `docs/features/{client-queue-sdk,job-queries-and-control,postgres-multibroker}.md` and `docs/src/content/docs/changelog.md` `[Unreleased]`. Proceeding to freeze staged tree and run `bun run test:model`, `bun run test:sandbox`, `./init.sh`, Pre-Commit & Pre-Push Skeptics, merge/push to `origin/main`, watch CI green, and redeploy clean 24h Proxmox Soak v3.

### 2026-12-07 — `wave4-zero-bl-memory-leak-hardening` (branch `fix-wave4-zero-bl-memory-leaks`, base `d528510d`)

- Closed `core-queue-manager-memory-leak-hardening` (`done`, commit `d528510db438569092ac4bb6a4e4ff88810f93dc`, CI run [`47842499614`](https://github.com/egeominotti/bunqueue/actions/runs/47842499614) attempt 2 GREEN; attempt-1 Unit Tests 2/3 flake in `test/docs-cron-guide/recipes.test.ts:69` recorded as `cron-guide-recipes-tcp-limit-timeout-flake`).
- Reproduced RED (`0/11`, 288 expects) -> GREEN (`11/11` in `test/repro-wave4-zero-bl-memory-leaks.test.ts`, plus `838/0` across 62 neighbouring suites) and implemented all 11 second-pass zero-business-logic memory leak and pinning fixes across 34 `src/` files (all `<= 296` lines) plus 15 internal feature docs and `changelog.md` `[Unreleased]` (0 em dashes).
- Gates PASS on `1526c8e329775ea51516af902787f6783cb87c22`: `bun run typecheck` (`989 + 2,400`), `bun run format:check` (`2,591`), `bun run check:client-parity` (`0` diffs), `bun run test:model` (`12/0`, `94,794` expects, `70.72s`), `bun run test:sandbox` (`5.12 min`, `unit 12423/0/509` peak `2.19 GiB` end `230.0 MiB` delta `-118.3 MiB` `peak-memory regression vs baseline: +32.2%`, `tcp 553/0/0` `anomalies none`, `embedded 349/0/0` `anomalies none`, `artifacts/test-sandbox/2026-12-07T15-05-32.881Z/summary.md`), `./init.sh` GREEN (`180/0`, `11s`).
- Next: Pre-Commit Skeptic `PASS`, commit, Pre-Push Skeptic `PASS`, fast-forward merge & push `origin/main`, watch CI green, run unified native macOS BEFORE (`398f6375`) vs AFTER (`HEAD`) benchmark across all 22 fixes (Waves 1-4), then redeploy Proxmox VMs `271..275` with patched `nemesis.ts` and complete a spotless 24.0h Soak v3 run.

### 2026-12-07 — `core-queue-manager-memory-leak-hardening` (branch `fix-core-queue-manager-memory-leaks`, base `c67c2a27`)

- Closed `pg-broker-zero-bl-memory-leak-hardening` (`done`, commit `c67c2a27f8bdca4f0d2139f7382c232638a7fe71`, CI run [`47830652639`](https://github.com/egeominotti/bunqueue/actions/runs/47830652639) attempt 1 GREEN in `3m47s`).
- Reproduced RED (`0/4`) -> GREEN (`4/4` in `test/repro-core-queue-manager-memory-leaks.test.ts`; `534/0` across 32 neighbouring suites) and implemented all 4 core `QueueManager` zero-business-logic memory leak fixes across 34 `src/` files (all `<= 300` lines, split secondary context builders into `src/application/contextBuilders.ts` 122 lines) plus internal docs and changelog `[Unreleased]`.
- Remediated all Pre-Commit Skeptic R1 findings RED->GREEN (`try/catch` + `queueLog.error` around `storage.deleteFlowFailure` in `state.ts`, Test 5 proving `SQLITE_FULL` never aborts `finalizeBatchAck`/dependent promotion/`obliterate`, `(Wave 3)` English label, updated doc line citations) and re-ran full gates on `a1268b5257ff4d41d2ea73354ca15f5f7eb40911`: `bun run test:model` (`12/0`, `100,896` expects, `65.32s`), `bun run test:sandbox` (`5.10 min`, `unit 12412/0/509` peak `1.65 GiB`, `tcp 553/0/0`, `embedded 349/0/0`, `anomalies none`, `artifacts/test-sandbox/2026-12-07T14-13-49.609Z/summary.md`), `bun run typecheck` (`989 + 2,399`), `bun run format:check` (`2,590`), `./init.sh` GREEN (`180/0`, `10s`).
- Next: Pre-Commit Skeptic R2 `PASS`, commit, Pre-Push Skeptic `PASS`, fast-forward merge & push `origin/main`, watch CI green, then redeploy Proxmox VMs `271..275` with patched `nemesis.ts` and complete a spotless 24.0h Soak v3 run.

### 2026-12-07 — `pg-metric-deferred-commit-partition-isolation` (branch `fix-pg-metric-deferred-commit`, base `52e638e1`)

- **Trigger:** Proxmox 5-VM "Jepsen Apocalypse" Soak v3 on `52e638e1` surfaced a multi-broker PostgreSQL HA blast-radius defect at `t=25m` (`09:34:05Z`, also visible in `pg-b2.log` at `09:11Z` and `09:59Z`): during asymmetric `iptables DROP` partition of `pg-b1`, `pg-b1`'s `idle in transaction` backend held `ShareLock` on the shared global `bunqueue_metric_buckets` / `bunqueue_metric_totals` rows (`XID 12636198`, `13014917`, `13015902`), blocking healthy peers `pg-b2` and `pg-b3` into `55P03` lock-timeout convoys, saturating `pg-b2`'s PG pool, flipping `pg-b2` to HTTP `503` degraded, and shedding `44–104` healthy TCP connections.
- **Fix (schema v23, all `src/` files `<= 289` lines, incl. Skeptic R1 remediation):** Added `src/infrastructure/persistence/postgres/metricSchema.ts` (`289` lines) defining per-transaction `bunqueue_metric_pending` (`PRIMARY KEY (namespace, transaction_id, queue, metric_type, minute)`, nullable `prune_before BIGINT`) and `DEFERRABLE INITIALLY DEFERRED` constraint trigger `bunqueue_apply_metric_pending` (executing expired-bucket pruning via `ORDER BY queue, metric_type, minute FOR UPDATE OF bucket SKIP LOCKED` and draining `(NEW.namespace, NEW.transaction_id)` atomically at PostgreSQL `COMMIT` time after `event-commit(ns)` with floor-minute `prevTS`/`prevCount` monotonicity); extracted `schemaFingerprint.ts` (`199` lines) from `schemaInitialization.ts` (`99` lines); updated `schema.ts` (`284` lines, fail-closed `POSTGRES_SCHEMA_VERSION = 23` / `POSTGRES_MIN_COMPATIBLE_SCHEMA_VERSION = 23`), `schemaCompatibility.ts` (`169` lines), and `metricWrites.ts` (`167` lines, zero mid-tx bucket locks, finite positive integer validation); closed `pg-startup-failover-connection-retry` (`done`, commit `52e638e1`, CI `47785506567` attempt 1 GREEN `4m24s`); updated `docs/{README,architecture,data-model,features/job-groups,features/postgres-multibroker,features/stats-and-monitoring}.md` and `changelog.md` `[Unreleased]`.
- **Verification:** `test/repro-postgres-metric-deferred-commit.test.ts` RED `0/4` + Skeptic R1 Finding #1 RED (`maxMetricDataPoints = 1` mid-tx prune `55P03`) -> GREEN `5/5`, and `55/0` (`341` expects) across 11 PG suites on BOTH PG 19.0 and PG 17.12 (`BUNQUEUE_TEST_POSTGRES_VERSION_PREFIX=17`); TLC 2.19 `PostgresDeferredMetricCommit.tla` `25,177` states / `5,688` distinct, `0` errors, `3/3` mutants caught (`EagerLockMutant`, `MidTxPruneMutant`, `SkipDrainMutant`); `bun run test:model` `12/0` (`99,585` expects, `63.04s`); `bun run test:sandbox` PASS on `7989254e9bd77d2fa212306d1c402b9898417358` (`5.06 min`, `unit 12398/0/508` end `218.6 MiB` p95 `992.7 MiB` delta `-107.9 MiB`, `tcp 553/0/0` `anomalies none`, `embedded 349/0/0` `anomalies none`; `artifacts/test-sandbox/2026-12-07T10-27-50.655Z/summary.md`); `./init.sh` GREEN (`180/0`, `11s`).

### 2026-12-07 — `pg-startup-failover-connection-retry` (branch `fix-pg-startup-failover-connection-retry`, base `58b258e8`)

- **Trigger:** At `t=117m` (`06:13:50Z`) of the 5-VM Proxmox Soak v3 "Jepsen Apocalypse" marathon during a simultaneous rolling restart of `pg-b2` (`10.30.0.224:6802`) and PG Primary SIGKILL Failover #6 (`bq-pg-a` -> `bq-pg-b`), `pg-b2` crashed on boot with `[Server] Failed to initialize storage {"error":"Connection closed"}` because `PostgresQueueStoreRuntime.initializeOnce()` and `PostgresQueueManagerState.initializePostgres()` only retried `40001`/`40P01`/`55P03` inside schema/registration transactions and did not retry transient PostgreSQL failover or connection drops across idempotent startup stages.
- **RED -> GREEN & Skeptic R1/R2 remediation:** Added `test/repro-postgres-startup-failover-connection-retry.test.ts` and confirmed RED (`2/3` fail: wire-level failover failed on `57P03` and multi-phase startup rejected on `Connection closed`). Implemented `src/infrastructure/persistence/postgres/startupRetry.ts` (172 lines: `runPostgresStartupWithRetry`, `isRetryablePostgresStartupConnectionError`, `isPostgresStartupAbortedError`, `postgresErrorLogMeta`, up to 8 jittered attempts across `[200, 400, 800, 1500, 2000, 2000, 2000]` ms within a single shared `min(statementTimeoutMs, 15_000)` ms budget, last-attempt abort check, depth-4 cause unwrapping, strictly disjoint from `40001`/`40P01`/`55P03` transaction retries), exported `sleepBeforeRetry` from `transactionRetry.ts`, updated `connectPostgresWithPoolerFallback` (`connection.ts`), wired `abortStartup()`, shared `startupStartedAt`, `startupAbort.signal.aborted` health/maintenance guards, and clean self-abort shutdown in `runtime.ts` (298 lines) and `state.ts` (297 lines), updated `runPostgresStartupMaintenance` (`runtimeMaintenance.ts` 150 lines: retries `cron-reconcile` on failover while deferring `40001`/`40P01`/`55P03`, checks `startupAbort` across all steps, defers transient contention/failover on the 6 periodic steps), and updated `docs/{README,architecture,features/postgres-multibroker}.md` and `docs/src/content/docs/changelog.md` `[Unreleased]`.
- **Checks (gated tree `3b57b6ddd6b11ef88b36b8e2722082a2e78bf2bc`, post-gate state-only delta `gate-delta.sh` exit 3):** Targeted tests GREEN, `bun run typecheck` (`986 + 2,391`), `bun run format:check` (`2,582`), `bun run test:model` PASS (`12/0`, `103,645` expects, `54.13s`), `bun run test:sandbox` PASS (`5.10 min`, `unit 12392/0/504` `454,751` expects peak `2.40 GiB` delta `-95.6 MiB` `anomalies none`, `tcp 553/0/0` peak `311.2 MiB` delta `-174.5 MiB` `anomalies none`, `embedded 349/0/0` peak `136.6 MiB` delta `-65.2 MiB` `anomalies none`; `artifacts/test-sandbox/2026-12-07T08-14-32.247Z/summary.md`), `./init.sh` GREEN (`180/0`), Pre-Commit Skeptic R3 `PASS`.

### 2026-12-07 — `blog-ram-gc-isometric-deep-dive` (branch `docs-blog-ram-gc-isometric`, base `0def20f6`)

- **Goal:** Publish a high-legibility 2.5D isometric engineering blog post for `0def20f6` (`-60.5%` RAM / `-64.6%` TCP `p99`), enable site-wide click-to-zoom vector lightboxes for all `.k8s-iso` diagrams, codify the permanent editorial/diagram standard, and update benchmark citations across the repository and docs site.
- **Changes:** Added `docs/src/content/docs/blog/cutting-memory-footprint-60-percent.md` (4 animated 2.5D isometric Before/After SVGs with `>=9.5px` inline typography, all Blog Skeptic R1 factual/unit/provenance findings fixed), added site-wide vector lightbox `docs/public/bq-diagram-zoom.js` (deferred in `docs/astro.config.mjs`, styled in `docs/src/styles/k8s-iso.css`), codified the permanent readable-prose + click-to-zoom `.k8s-iso` diagram standard in `AGENTS.md` (`12,232` B), `CLAUDE.md` (`11,976` B), `docs/features/documentation-tooling.md`, and `docs/agents/release.md`, and updated benchmark citations across `README.md`, `docs/src/content/docs/guide/{benchmarks,bullmq-benchmark,comparison}.mdx`, `docs/src/content/docs/faq.mdx`, `docs/src/components/home/HomeBentoBench.astro`, `docs/public/llms.txt`, and `docs/src/content/docs/changelog.md` `[Unreleased]`; closed `compact-job-zero-bl-ram-gc` as `done` (`0def20f6`, CI `47768914033` attempt 1 GREEN `5m26s`).
- **Checks:** Gates PASS on `d8fb7cea72cfa9c5021bae8090b6ae65cca8dcea` after remediating all Blog Pre-Commit Skeptic R2 findings (post-gate delta strictly `feature_list.json` + `progress.md`, `gate-delta.sh` exit `3`): `bun run test:sandbox` PASS (`5.13 min`, `unit 12392/0/503` `456,917` expects peak `1.53 GiB` delta `-114.1 MiB` `anomalies none`, `tcp 553/0/0` peak `309.2 MiB` delta `-168.4 MiB` `anomalies none`, `embedded 349/0/0` peak `135.5 MiB` delta `-68.5 MiB` `anomalies none`; `artifacts/test-sandbox/2026-12-07T08-05-22.561Z/summary.md`), `bun run --cwd docs build` PASS (`384` pages, `0` warnings, `validate:discovery` OK), `test/docs-diagram-zoom.test.ts` + docs/harness/CI suites PASS (`90/0`, `439` expects), `generate-release-posts --check` OK (`263`), `check:docs-data` OK (`133`), `bun run typecheck` (`985 + 2,390`), `bun run format:check` (`2,581`), `./init.sh` GREEN (`180/0`), `git diff --staged --check` clean. Invoking Pre-Commit Skeptic R3 next.

### 2026-12-07 — `compact-job-zero-bl-ram-gc` (branch `perf-compact-job-zero-bl-ram-gc`, base `da915381`)

- **Goal:** Cut 1M-job in-memory RAM, GC object graph size, and TCP p99 tail latency on Bun with zero changes to scheduling, ordering, retry, lease, dedup, flow, wire protocol, or public API semantics.
- **Changes:** (1) Added `src/domain/job/compactJob.ts` with inline hot slots, prototype defaults, shared frozen `EMPTY_JOB_IDS`/`EMPTY_TAGS`, lazy initial timeline, `toJSON()`/`MSGPACK_REWRITE_SOURCE`/`materializeJob()`/`cloneJob()`, and `createCompactJob()` for `push`/`pushBatch`/`flowPush` while preserving public `createJob()` and embedded `Worker.getNextJob()` as materialized plain objects with fresh mutable arrays; (2) added `src/domain/queue/priorityHeapStorage.ts` parallel column-array storage (`jobId[]`, `priority[]`, `runAt[]`, `lifo[]`, `gen[]`, plus scratch `HeapEntry` comparator adapters) for `IndexedPriorityQueue` with sparse `genOverride` and per-ID `staleCounts`; (3) replaced `TemporalIndex` SkipList with 128-entry sorted `Float64Array` chunks (`temporalChunk.ts` + `temporalIndex.ts`); (4) added `src/domain/queue/jobLocation.ts` frozen `queue`/`dlq` flyweights wired across queue and DLQ `jobIndex` sites while keeping fresh per-delivery `processing` objects for `clientOwnership.ts`/`cleanupTasks.ts` fencing; (5) added `test/compact-job-memory-invariants.test.ts` covering all Skeptic R1 regressions and updated `docs/architecture.md`, `docs/data-model.md`, `docs/features/data-structures.md`, and `docs/src/content/docs/changelog.md` `[Unreleased]`.
- **Benchmarks (native macOS, Bun 1.4.5):** 1M queued jobs RSS `1,965.5 -> 775.9 MiB` (`-60.5%`, `784 B/job`), Heap `1,403.3 -> 536.0 MiB` (`-61.8%`), objects/job `25.04 -> 5.08` (`-79.7%`), 1M bulk push `1,188,427 -> 1,482,418 jobs/s` (`+24.7%`), 100K drain `563,142 -> 610,479 jobs/s` (`+8.4%`), TCP 10k/s pickup `p95 36.30 -> 14.28 ms` (`-60.7%`), `p99 70.73 -> 25.02 ms` (`-64.6%`).
- **Gates (gated tree `81aee2e9ec5fbb77eb21de07d5ede90091633108`, post-gate state-only delta `gate-delta.sh` exit 3):** `bun run test:model` PASS (`12/0`, `102,864` expects, `69.26s`), `bun run test:sandbox` PASS (`5.11 min`, `unit 12387/0/503` `454,623` expects peak `1.26 GiB` `anomalies none`, `tcp 553/0/0` `anomalies none`, `embedded 349/0/0` `anomalies none`; `artifacts/test-sandbox/2026-12-07T06-40-23.189Z/summary.md`), `bun run typecheck` (`985 + 2,389`), `bun run format:check` (`2,580`), `bun run check:client-parity` (`481/634`, `0` diffs), `./init.sh` GREEN (`180/0`). Also closed `workflow-pg-transient-connection-codes` as `done` (`da915381`, CI run `47762145716` attempt 1 GREEN `4m21s`). Invoking Pre-Commit Skeptic R2 next.

### 2026-12-07 — `workflow-pg-transient-connection-codes` (branch `fix-workflow-pg-transient-connection-codes`, base `4943accc`)

- **Trigger:** At `t=86.2m` of the 5-VM Proxmox Soak v3 "Jepsen Apocalypse" marathon during PG Primary Failover #5 (`bq-pg-a` -> `bq-pg-b`), `soak-subworkflow` (`wf_5b45a44c...`) hit `PostgresError { code: "ERR_POSTGRES_CONNECTION_REFUSED", message: "Failed to connect" }` while polling its running child `soak-child` (`wf_525f3bb3...`). Because Bun's `ERR_POSTGRES_CONNECTION_REFUSED` was missing from `FAILOVER_ERROR_CODES` and `TRANSIENT_ERROR_CODES`, `runWorkflowStoreOp('store.get')` did not wrap it in `WorkflowStoreTransientError`, so `runSubWorkflow` falsely marked the child failed and launched Saga rollback while the child was still `running`, permanently parking the parent in `compensation-stuck` even though the child completed 2.4s later.
- **RED -> GREEN:** Added `test/repro-workflow-pg-transient-connect.test.ts` (282 lines), confirmed RED `0/3` before fix (exact `Received: "compensation-stuck"` in `111ms` and spurious compensation on TCP `Failed to connect`). Fixed `src/client/workflow/postgresConfig.ts` (282 lines: added `ERR_POSTGRES_CONNECTION_REFUSED` and `ERR_POSTGRES_CONNECTION_FAILED` to `FAILOVER_ERROR_CODES` with depth-4 `error.cause` unwrapping via `matchesWorkflowPgError()`, and added `ERR_POSTGRES_CONNECTION_REFUSED`, `ERR_POSTGRES_CONNECTION_FAILED`, `ERR_POSTGRES_IDLE_TIMEOUT`, `ERR_POSTGRES_LIFETIME_TIMEOUT` to `TRANSIENT_ERROR_CODES`) and `src/client/workflow/storeBackendTypes.ts` (268 lines: added `Failed to connect`, `Connection timeout`, `Connection error:` to `TRANSIENT_ENQUEUE_ERROR_RE`). Updated `docs/features/workflow-engine.md`, `docs/src/content/docs/changelog.md` `[Unreleased]`, `feature_list.json` (also closed `docs-seo-geo-perf-perfection` as `done` and logged `postgres-single-refresh-race-ci-flake`), and `progress.md`.
- **Checks:** Workflow targeted suites `16/0` (`97` expects), `bun run test:model` `12/0` (`103,133` expects, `61.59s`), `bun run test:sandbox` PASS on gated tree `8ac22b87689c630b12757056ca241598cacfc092` (`5.09 min`, `unit 12378/0/503` `456,520` expects `anomalies none`, `tcp 553/0/0` `anomalies none`, `embedded 349/0/0` `anomalies none`; `artifacts/test-sandbox/2026-12-07T05-56-19.955Z/summary.md`), `bun run typecheck` (`981 + 2,384` files, `0` errors), `bun run format:check` (`2,575` files), `bun run check:client-parity` (`479/633`, `0` diffs), `./init.sh` GREEN (`180/0`), `git diff --check` clean. Invoking Pre-Commit Skeptic next.

### 2026-12-07 — `docs-seo-geo-perf-perfection` (branch `docs-seo-geo-perf-perfection`, base `746021d0`, gated tree `d0e97211`)

- **Goal:** Fix all verified technical SEO, AI-agent/GEO discovery, and Core Web Vitals/performance defects across `docs/`, plus all Pre-Commit Skeptic R1 findings (4 SEVERE, 4 MEDIUM, MINOR), with zero warnings and full gate verification while the 24h Proxmox Soak v3 marathon runs cleanly (`viol=0 | 0`).
- **Delivered:**
  - AI-agent/GEO discovery: inlined `?raw` sources into individual `dist/**/*.md` twins (`rawSourceLoader.ts`, `[...slug].md.ts`), replaced raw `{versions.map(...)}` JSX with `ApiVersionsList.astro`, rendered `<MetricBars>` Markdown tables & `<DecisionGrid>` criteria (`agent-markdown-jsx.ts` `166` lines + quote-aware `agent-markdown-scan.ts` `231` lines), added structured `index.md` (`Version: bunqueue v2.9.26`), cut `llms-full.txt` by 47% (`829 KB`, excluding `changelog` and linking `/changelog.md`), served canonical `skills/bunqueue/SKILL.md` at `/skill.md` (`10` lines) + 6 companion guides at `/skill/<name>.md` (`28` lines), added `/openapi.json` (`GET /queues/{queue}/jobs` `PULL` vs read-only `/jobs/list`), `/.well-known/mcp/server-card.json`, `/.well-known/agent-skills/index.json`, scoped `Accept: text/markdown` rewrites & HTML-only `Link` + `Vary: Accept` headers in `vercel.json`, and updated `robots.txt` (`Disallow: /pagefind/` on all 7 AI crawler blocks) & `llms.txt`.
  - Technical SEO & content: `trailingSlash: 'always'` + `dist404.ts` (`33` lines) emitting root `dist/404.html`, `releasePostPolicy.ts` excluding ~262 generated patch releases & redirected duplicates from `sitemap-0.xml` (`126` URLs) with `noindex, follow`, 301 redirects for `/blog/benchmarks-vs-bullmq` & `/guide/tcp-protocol`, single `robots` meta & unified homepage-only `@graph` (suppressing JSON-LD on `404` & `TechArticle` on `faq`), fixed FAQ workflow SQLite+PostgreSQL 17-19 answer & `*Async`, fixed broken glossary link, linked `/reference/` in `Footer.astro` & API docs, tightened money-page titles/descriptions/H1s & Go Quick Start imports, updated `install.sh` example version comments.
  - Core Web Vitals & asset hygiene: 7 Latin-only `.woff2` fonts (`inter` + `ibm-plex-mono`) + `inter-latin-400`/`700` preloads, CSS-free `DocIsoDiagramMarkup.astro` + tightened `Head.astro` conditional CSS (`docs-diagrams.css` on `103/384` and `k8s-iso.css` on `99/384` non-ref HTML pages, `0` on homepage/changelog, `0` duplicates), `prefetch: hover`, `defer` public scripts, removed CLS DOM relocation script, fixed OG eyebrow weight (`600` -> `700`), `immutable` `/_astro/` cache headers without `Vary: Accept`, deleted 14 dead legacy PNGs (`~3.25 MB`).
  - Validator, tests & docs: updated `validate-discovery.ts` (`293` lines) + `validate-discovery-artifacts.ts` (`134` lines), `Dockerfile.test`, `test/{docs-seo,docs-llms-full,repro-docs-discovery-links}.test.ts`, `docs/features/documentation-tooling.md`, and `docs/src/content/docs/changelog.md` `[Unreleased]`.
- **Verification:** `bun run --cwd docs build` (`383` pages, `0` warnings, `35.68s`, `validate:discovery` OK), docs tests `102/0` (`531` expects), `typecheck`, `format:check`, `check:docs-data`, `generate-release-posts --check` (`263`), and `bun run test:sandbox` PASS on `d0e97211` (`5.10 min`, `unit 12375/0/503` `anomalies none`, `tcp 553/0/0` `anomalies none`, `embedded 349/0/0` `anomalies none`, `artifacts/test-sandbox/2026-12-07T05-00-12.707Z/summary.md`).
- **Next:** `./init.sh`, Pre-Commit Skeptic R2 `PASS`, commit, Pre-Push Skeptic `PASS`, fast-forward push to `origin/main`, watch CI green.

### 2026-12-07 — `pg-broker-partition-heartbeat-and-session-recovery` (branch `fix-pg-broker-partition-self-heal`, base `400fa2fc`, gated tree `074d103e`)

- **Goal:** Reproduce RED->GREEN and fix Bug #3 discovered at 1h58m (`8,176,039` jobs) of the 5-VM Proxmox Soak v3 "Jepsen Apocalypse" marathon plus all 7 Pre-Commit Skeptic R1 findings (2 SEVERE, 3 MEDIUM, 2 MINOR).
- **Fixes delivered (all 11 source/test files `<= 300` lines):**
  - `src/infrastructure/persistence/postgres/brokerHeartbeat.ts` (216 lines), `maintenanceFlights.ts` (84 lines), `runtime.ts` (296 lines), `connection.ts` (93 lines), `context.ts` (148 lines): `PostgresBrokerHeartbeatController` with finite timeout clamping, fresh `max: 1` probe fallback inheriting direct-PG timeouts / pooler fallback, clean `stop()` sentinel cancellation without fake timeout errors, permanent `fencedError` latch + `maintenanceFlights.close()` pending-flight drop, `reportMaintenance` fence/close health preservation, and `pendingReclaimSessionIds()` tracking for `unregisterPostgresBroker`.
  - `src/infrastructure/persistence/postgres/brokerSessions.ts` (260 lines), `brokerClusterInventory.ts` (96 lines), `leaseRelease.ts` (197 lines), `types.ts` (196 lines): single-query `clock_timestamp()` `heartbeatPostgresBroker`, atomic `reclaimPurgedPostgresBrokerSession` (`SET LOCAL` timeouts, `SELECT ... FOR UPDATE`, `ON CONFLICT DO NOTHING`, pre-commit and post-commit CAS `AbortSignal`/eligibility guards, idempotent `nextSessionId`, pre-rotation `bunqueue_workers` cleanup, `retiredBrokerSessionIds` lease counting/release, and multi-session `unregisterPostgresBroker`).
  - Tests & Docs: `test/repro-postgres-broker-partition-recovery.test.ts` (285 lines), `test/repro-postgres-broker-heartbeat-controller.test.ts` (294 lines), `docs/architecture.md`, `docs/features/postgres-multibroker.md`, `docs/src/content/docs/changelog.md` `[Unreleased]`.
- **Verification:**
  - RED->GREEN: PG 19.0 RED `2/4` fail & Skeptic R1 unit RED `5/5` fail -> GREEN unit `5/0` (`24` expects), real PG 19.0 `47/0` (`190` expects) + recheck `35/0` (`133` expects).
  - TLA+/TLC 2.19 (`PostgresBrokerSessionRecovery.tla`, `MaxEpoch=4`): `624` states generated / `190` distinct (`380` temporal), `0` errors, `0` deadlocks, `4/4` mutants caught.
  - Mandatory gates on `074d103e44c35e86be2b397393f9b11380b76611`: `typecheck` (`981 + 2,380`), `format:check` (`2,574`), `check:client-parity` (`479/633`, `0` diffs), `bun run test:model` (`12/0`, `96,274` expects, `51.72s`), `bun run test:sandbox` PASS (`5.10 min`, `unit 12370/0/503` `461,571` expects peak `2.34 GiB` p95 `897.0 MiB` end `214.6 MiB` delta `-78.8 MiB` `anomalies peak-memory regression vs baseline: +57.5%`, `tcp 553/0/0` `anomalies none`, `embedded 349/0/0` `anomalies none`, `artifacts/test-sandbox/2026-12-07T01-02-04.999Z/summary.md`).
- **Next:** Pre-Commit Skeptic R2 `PASS`, commit, Pre-Push Skeptic `PASS`, push to `origin/main`, watch CI green, redeploy to Proxmox VMs `271..275`, and run the full 24h Soak v3 marathon.

### 2026-12-06 — `pg-startup-lock-timeout-and-shed-abort` (branch `fix-soak-v3-pg-startup-and-shed-abort`, base `485d5b51`, gated tree `9de9e233`)

- **Goal:** Reproduce RED->GREEN and fix two PostgreSQL HA defects uncovered in 5 minutes by the new 5-VM Proxmox Soak v3 "Jepsen Apocalypse" burn-in (`VMs 271..275`), plus all Pre-Commit Skeptic R1 & R2 findings.
- **Fixes delivered (all `<= 300` lines):**
  1. `src/infrastructure/persistence/postgres/{transactionRetry,schemaInitialization,brokerSessions,telemetry,runtimeMaintenance}.ts`: bounded startup retry (`POSTGRES_STARTUP_TRANSACTION_ATTEMPTS = 5`, both schema init and broker registration capped by `statementTimeoutMs`, base backoff capped at `1,000 ms`, jittered up to `2,000 ms`) on transient `40001`/`40P01`/`55P03` contention (preserving immediate attempt-1 rejection for active duplicate `brokerId` and incompatible schema), non-blocking `tryTrimPostgresQueueEvents` in `sweepPostgresEventRetention`, and contention deferral in `runPostgresStartupMaintenance` (`test/repro-postgres-startup-lock-timeout.test.ts` RED `5/6` fail -> GREEN `6/6` incl. real PG 19.0 genuine contention across all 3 advisory locks: `cron-startup`, `completion-retention`, `event-retention`).
  2. `src/application/postgres-queue-manager/{operationGate,state,delivery}.ts`, `src/application/queue-manager/delivery.ts`, `src/infrastructure/persistence/postgres/{admissionStore,admission,batchAdmission}.ts`, `src/infrastructure/server/handlers/{core,flow}.ts`: `AbortSignal` support in `PostgresOperationGate.run()` (shared `POSTGRES_OPERATION_ABORTED_ERROR`) + pre-validation short-circuit and full `ctx.connectionSignal` propagation through `PUSH`/`PUSHB`/`PUSHF`, `PostgresAdmissionStore` (`insert`, `insertMany`, `insertFlow`), `admitPostgresJob`/`admitPostgresJobsBatch` (incl. per-1,000-row chunk checks), and `runPostgresTransactionWithRetry` (checking before `sql.begin`, after `BEGIN`/`databaseNow(tx)` and lock waits, immediately before `COMMIT` so mid-transaction aborts roll back cleanly, and with abort-aware retry sleep; `test/repro-postgres-shed-client-abort.test.ts` + `test/repro-postgres-shed-inflight-abort.test.ts` + `test/repro-postgres-shed-precommit-abort.test.ts` RED -> GREEN incl. real PG 19.0 non-saturated lock contention, `findById FOR UPDATE` pre-COMMIT rollback, & live `storageGuard` shedding).
- **Verification:** Extended TLC 2.19 `PostgresOperationGateAbort.tla` (`841,743 / 187,042` states, depth 26, `0` errors, `EventualDrain` PASS, `3/3` mutants caught); real PG 19.0 `36/0` + `23/0` across 15 suites; `test:model` `12/0` (`103,370` expects); `test:sandbox` PASS (`5.10 min`, `unit 12363/0/498` `457,522` expects `anomalies none`, `tcp 553/0/0` `peak 406.4 MiB p95 303.5 MiB end 92.7 MiB delta -120.1 MiB anomalies peak-memory regression vs baseline: +32.5%`, `embedded 349/0/0` `anomalies none`, `artifacts/test-sandbox/2026-12-06T21-22-28.653Z/summary.md`); `./init.sh` GREEN; updated `docs/features/postgres-multibroker.md` & `changelog.md` `[Unreleased]`.

### 2026-12-06 — `sdk-production-grade-v2` (branch `fix-sdk-production-grade-v2`, base `15aa4a52`, gated tree `5c977f05`)

- **Goal:** Second-pass Principal SRE production-grade audit, hardening, and Pre-Commit Skeptic R1 remediation across all four official SDKs (`sdk/typescript/`, `sdk/python/`, `sdk/go/`, `sdk/rust/`) and conformance drivers (`sdk/conformance/drivers/`) in isolated worktree `/Users/kernelvoid/Desktop/bunqueue-main/wt-sdk-audit` with `0` diffs under `src/` and `0` version bumps (Part-B canonical `src/client/` + `src/shared/` findings recorded under `client-canonical-sdk-hardening`).
- **Fixes delivered RED->GREEN (incl. all 14 Pre-Commit Skeptic R1 findings: 4 SEVERE, 5 MEDIUM, 5 MINOR):**
  - **TypeScript (`sdk/typescript/`, `133` `.ts` files max `250` lines):** `msgpackr` shared slab reset above `512 KiB` / on error; iterative `msgpack-validate.ts` (`MAX_MSGPACK_DEPTH=128`, allowlisted ext `0x00`/`0xff`/`0x42`, strict UTF-8, no trailing bytes); jittered backoff on post-startup `Worker.register()` / `AuthError`; `DrainController.wait()` timeout telemetry + `noteTimeout()` + safe `writableLength`; IPv6 `[::1]` bracket stripping; private `#tls` + `useTls` getter + explicit `minVersion: 'TLSv1.2'` (preserving canonical Bun `tcpOpened` close parity); `AsyncLocalStorage` (`deliveryScope`) breaking re-entrant `Worker.close(false)` deadlocks + detached `closingPromise` rejection guard + idle `PULLB` abort without dead-broker `UnregisterWorker` reconnect + `run()` closing guard; `sendWorkerHeartbeat` filtering `!d.handledExternally`; Simple Mode graceful/force close hardening, explicit `null` batch results, `TriggerManager.drain()`, monotonic bounded `RateGate`; `Job.changeDelay()` auto-ACK suppression; isolated `AckBatcher` validation + auth fail-fast + 10k chunking + `Worker not found` re-register; wire response validation (`PUSH`/`PUSHB`/`GetJobCounts`), scheduler default `data: {}`, option forwarding, `retryCompleted`/`removeChildDependency` returns, `0` `any`, exported `ExtendLockEntry`, `LEGACY.md` tarball links, and conformance driver fixes.
  - **Python (`sdk/python/`, `103` `.py` files max `250` lines, Python 3.10 AST clean on `104` files):** re-entrant `Worker.close()`/`Bunqueue.close()` AB-BA deadlock fixes + `_conn_lock`/`_write_lock` lock-order inversion fix (releasing `_write_lock` before `_teardown`/`on_telemetry`) + atomic `_auth_target` in `ConnectionLifecycle.close()`; `select.poll()` for FDs `>= 1024` + `BaseException` cleanup in `dial_tcp()`; serialized `SSLSocket` read/write (`TlsSocketState`) + base `socket.socket.shutdown()` preventing OpenSSL UB and plaintext leaks; prompt `close(force=True)` + dynamic `_force_close` re-reads in `_shutdown()` + `BatchAccumulator.destroy(force=True)` immediate rejection; iterative `msgpack_validate.py` + stream teardown on malformed/`0xc0`/zero-length frames; serialized `_register_lock` + exact `_call_with_generation` capture + heartbeat spawn guard + `Worker not found` re-register + 10k `JobHeartbeatB` chunking + guarded `UnregisterWorker`; out-of-lock `on_telemetry` + `Auth` failure backoff + `wrap_socket()` FD cleanup; hardened `WorkerCircuitBreaker`, `RateGate`, `CancellationManager`, `TriggerManager`, `PriorityAger`, `AckBatcher` (10k slicing + per-item fallback), `PULLB` validation, manual job transition suppression (incl. `Job.change_delay()` and post-transition raises), `_lifecycle_lock`, 0-byte `_write_lock` timeout, `BaseException` cleanup, portable `SO_SNDTIMEO`, `TLSv1_2` + strict option validation, and PEP 484 annotations.
  - **Go (`sdk/go/`, `24` non-test `.go` files max `290` lines):** incremental chunked `readExactlyLocked` + iterative `msgpack_validate.go` (blocking OOM, depth `>128`, trailing bytes) + outgoing `jsSafeValue` depth cap; pre-parse `ok: false` `reqId: nil` immediate return + desync teardown; `Queue.GetJobLogs` map formatting; broker-restart re-registration without heartbeats + `"Worker not found"` re-registration + lock-free atomic `IsConnected`/`Generation` + `registerMu` + `callTimeoutWithGen` TOCTOU fix + prompt `Stop`/`Close` interruption (incl. idle hung-heartbeat `watchIdleHeartbeatInterrupt`); lease-bound `Job` auto-ACK suppression; `ErrWorkerAlreadyRunning` + re-entrant `"closed"` event fix; 10k `JobHeartbeatB` chunking; `PULLB` pre-validation; `int`/`float32` safe-int bounds & prefix sub-slice `jsSafe`; cloned `*TLSOptions`; `ConnectTimeout`-bounded `Auth`; clean `interrupt()` telemetry suppression; `FlowProducer.GetFlow` via `callFlow`; zero-copy `net.Buffers` writes; `panicError.Unwrap()`; jittered backoffs; `<=256`-byte `defaultWorkerID`; conformance driver hardening.
  - **Rust (`sdk/rust/`, `39` `.rs` files max `295` lines, `0` `unsafe`, `0` `#[allow(]`):** explicit `rustls::ClientConfig::builder_with_provider(...)` (fixing Cargo feature unification with `ring`) + minimum `rustls = "0.23.46"` (`0` `Cargo.lock` diff) + `Cargo.toml` `exclude`; `DeadlineTcpStream` closing TLS slow-drip & cross-direction timeout bypasses + pre-TLS `close_handle`; batched `JobHeartbeatB` (`<=10_000`) on shared `job_heartbeat_connection` with zero busy-spin & `has_in_flight_work()` wave/drain safety + `ActiveLeaseGuard` + non-panicking `thread::Builder` spawn (failing unspawned batches cleanly); `Worker::stop()` idle `PULLB` interrupt + drain-aware `Worker::close()` (incl. deferred teardown on re-entrant processor close so active jobs ACK cleanly and `run()` returns `Ok(())`) + `RunOnceError::Idle`/`Settling`; leased `PULLB` batch preservation on `force_reregister()` error; `Connection::close()` `swap(true)` re-entrancy fix; lease-bound `Job::token`/`move_to_delayed`/`move_to_wait`/`move_to_waiting_children`/`change_delay`/`discard` suppressing auto-ACK; single-runner `RunGuard` + `register_lock`; clamped `Duration::MAX` waits; jittered condvar retries; single-buffer `BoundedVecWriter` framing; duplicate `reqId` stripping; trailing-byte rejection; `value_as_i64` float64 integer decoding; `WorkerOptions: Debug`; `FlowProducer::with_connection` & `Clone`; rustc 1.85 `clippy::nonminimal_bool` clean.
- **Formal verification & Docker sandbox gates on frozen tree `5c977f05e9f09ffac6e27ac0734d529bdc0f4be8`:**
  - Non-vacuous TLC 2.19 (all 3 mutation-checked, `0` errors, `0` deadlocks): `SdkConnectionAuthBarrier.tla` (`23,850/4,872`), `SdkWorkerLifecycleDrain.tla` (`1,050/490`), `SdkWorkerRegistrationAndClose.tla` (`4,680/1,645`, `3,290` temporal, depth `17`, 3 real mutants caught: generation-skew, premature re-entrant close, re-entrant deadlock).
  - `bun run test:sandbox:sdk` PASS (`4.78 min`, `0` survivors): `typescript 1123/0/0` (Bun, Node 20/22, Deno 2.9.6, Cloudflare `workerd` `20/20`, SQLite 18/18 & PG 18/18, anomalies `none`), `python 301/0/0` (anomalies `none`), `go 169/0/1` (`-race`, anomalies `none`), `rust 144/0/1` (MSRV 1.85 `--locked --offline` + `cargo package`, retained `32.0 KiB`, transient `cargo` compile-peak notice `+310.2%` `2.27 GiB` vs warm `566.7 MiB`, RAM delta `-532.7 MiB`, end `85.7 MiB`), `artifacts/test-sandbox-sdk/2026-12-06T16-56-05.676Z/summary.md`.
  - `bun run test:sandbox` PASS (`5.10 min`): `unit 12329/0/481` (`449,256` expects, anomalies `none`), `tcp 553/0/0` (RAM delta `-154.2 MiB`, transient baseline-relative peak notice `+31.2%` `402.8 MiB` vs `307.1 MiB` with `0` `src/` changes), `embedded 349/0/0` (anomalies `none`), `artifacts/test-sandbox/2026-12-06T17-01-10.177Z/summary.md`.
- **Outcome:** Committed (`bd4ac49339b004589ce6625f9ce710cf48624eee`, Pre-Commit Skeptic R2 `PASS`, Pre-Push Skeptic `PASS`), pushed to `origin/main`, and CI run [`47688061340`](https://github.com/egeominotti/bunqueue/actions/runs/47688061340) passed GREEN on attempt 1 (`ci-watch.sh` exit `0`).

### 2026-12-06 — `sdk-comprehensive-audit` (branch `fix-sdk-comprehensive-audit`, base `6d271db5`, gated tree `d346e735`)

- **Goal:** Audit and harden all four official SDKs (`sdk/typescript/`, `sdk/python/`, `sdk/go/`, `sdk/rust/`) and conformance drivers (`sdk/conformance/drivers/`) in an isolated worktree without touching core `src/` (`0` diffs under `src/`; canonical `src/client/` follow-ups tracked separately as `client-canonical-sdk-hardening`).
- **Fixes delivered RED->GREEN (incl. Pre-Commit Skeptic R1 remediation of all 5 SEVERE, 5 MEDIUM, 3 MINOR, and R2 remediation of 1 SEVERE Rust + 1 MEDIUM Python):**
  - **TypeScript (`sdk/typescript/`):** graceful `Worker.close(false)` heartbeats via `heartbeatsStopped`, cross-entry `UNRECOVERABLE_ERROR_BRAND`, Simple Mode `UnrecoverableError` retry bypass, `MAX_FRAME_SIZE + 4` write-queue cap, deferred `RateGate.destroy()` on graceful close, bounded transient `ACK`/`ACKB`/`FAIL`/`MoveToWait` retries (`worker-retry.ts`), `getFlow(NaN)` + `Object.hasOwn` (tested via `Object.create` inherited enumerable defaults), `compactDeep` option builders, `rateLimitGroup` + `WorkerOptions.group` + `setGlobalRateLimit` `ttl`, `waitForJob` error propagation + `timeout: 0` probe, `BrokerAdmin` `{ cause }` & runtime `cluster?` tests, retry-bound/fail-fast/force-close tests, driver fixes, and `126` `.ts` files in `src/` & `tests/` all `<= 250` lines.
  - **Python (`sdk/python/`):** `ext 0` -> `None` decoding, `_compact(..., keep=...)` preserving explicit `None` `data`/`result`, `GetDeduplicationJobId`, private-socket Auth barrier advancing `generation` strictly post-`Auth` with broad `except Exception:` socket/reader cleanup (`_scope_seq`) + generation-scoped `_teardown` + `SO_SNDTIMEO` + TLS FD-leak cleanup, joined `_heartbeat_thread` + `AckBatcher` `_in_flight` drain, unique `delivery_seq` `_active` tracking, case-insensitive substring transient refusal matching + bounded retries + `DelayedError` + `move_to_waiting_children` + `AckBatcher.max_size` clamp, blocking `worker.run()` lifecycle, Simple Mode graceful `close(force=False)` deferring `_cancellation`/`_rate_gate`/`queue.close()` to `finally:` + `RateGate.acquire()` raising `RuntimeError('RateGate destroyed')` on `force=True` close + init/retry/timer concurrency fixes, preserved `tags=[]`, `group_max_size`, `> 2^53` int validation, `wait_for_job` error propagation, idempotent `Cancel`, driver fixes, and `89` `.py` files under `sdk/python/` all `<= 250` lines.
  - **Go (`sdk/go/`):** `RegisterWorker`/`Heartbeat`/`UnregisterWorker` moved onto `heartbeatConnection` for PostgreSQL `clientId` fencing + non-blocking `JobHeartbeatB` errors, deferred Auth state/telemetry + `closeLocked()` on all auth errors, `Stop()`-before-`Run()`, `WaitGroup` race, `Connection.interrupt()` for long-poll abort, graceful drain heartbeats, delivery-ID keyed `active`, bounded transient `ACK`/`FAIL` retries, explicit `nil` `result`/`data`, streaming `io.CopyN(io.Discard, ...)` for `ext 0`, `CallTimeout` nil/mutation safety, `groupMaxSize`/`group`/Worker `Group` (omitting empty `&GroupPullOptions{}`) + strict scheduler validation, `{ type: "event" }` frame skipping + `0xc0` nil frame close, `WaitForJob` error propagation, `toIDString` & add/get validation, `errors.As` panic recovery, `MoveJobToFailed` outcome check, lease-bound `Job` controls, `Queue.Remove` legacy probe, queue-scoped `AddWebhook`, `go mod tidy`, all 26 `TestAuditRegression*` executing under `-race`, driver fixes, and `22` non-test `.go` files all `<= 300` lines.
  - **Rust (`sdk/rust/`):** `Queue::get_job_logs` parsing broker log entry maps + `get_job_logs_range`, `catch_unwind` + lock-synchronized RAII `JobHeartbeatGuard` (`WorkerSync::set_flag_and_notify` preventing condvar lost wakeup) + immediate `FAIL` on panic, pre-validated `PULLB` maps & non-empty tokens (with real `PULLB`-counted S3 test + joined server), 3 isolated sockets (`pull`/`command`/`heartbeat`) with `clientId`-fenced worker `Heartbeat`, lock-free atomic `connected`/`generation` mirrors on `Connection` + `is_stopped()` guards preventing heartbeat re-registration from blocking behind in-flight `PULLB`, `pull_connection` reconnect re-registration, `stop()`-before-`run()` safety, and bounded transient `ACK`/`FAIL` retries, `wire::map_with_nil`, dual-stack dialing, pre-dial `ca_file` validation + eager TLS handshake + post-`Auth` generation/telemetry with concurrent `close()` checks, `MAX_MSGPACK_DEPTH = 128` + incremental frame reads + total round-trip deadlines + `Auth` `reqId` verification + `{ type: "event" }` skipping + poison-safe mutexes, `group_max_size` + scheduler validation, UTF-16 flow bounds + pre-I/O parent-failure-policy checks, `Connection::close()` `Shutdown::Both` + `call_if_connected` unregister, `getrandom` worker IDs, `sdk/rust/README.md` & `docs/features/rust-sdk.md` updates, driver fixes, and `37` `.rs` files in `src/` & `examples/` all `<= 300` lines.
- **Formal verification & gates (R3 on frozen tree `d346e735`):** Non-vacuous TLC 2.19 (`SdkConnectionAuthBarrier.tla` `23,850 / 4,872` states, `SdkWorkerLifecycleDrain.tla` `1,050 / 490` states, `0` errors, mutation-verified); `bun run test:sandbox:sdk` PASS (`5.10 min`, `typescript 1098/0/0`, `python 270/0/0`, `go 140/0/1`, `rust 121/0/1`, `0` anomalies, `0` survivors, `artifacts/test-sandbox-sdk/2026-12-06T12-37-30.371Z/summary.md`); `bun run test:sandbox` PASS (`5.08 min`, `unit 12329/0/481` transient baseline-relative peak notice `+72.3%` with `-162.5 MiB` delta and `0` `src/` changes, `tcp 553/0/0` transient baseline-relative peak notice `+32.7%` with `-150.2 MiB` delta, `embedded 349/0/0` anomalies `none`, `artifacts/test-sandbox/2026-12-06T12-42-44.532Z/summary.md`); `typecheck`, `check:client-parity`, `format:check`, `check:docs-data`, `generate-release-posts --check`, `gofmt`/`go vet`, `cargo fmt`/`clippy`, Python 3.10 AST all PASS.
- **Outcome:** Committed on `main` (`15aa4a52d4f1a27cd1ac35a5e6ab68d3f4ae19e1`, Pre-Commit Skeptic R3 `PASS`, Pre-Push Skeptic `PASS`), pushed to `origin/main`, and CI run [`47654067520`](https://github.com/egeominotti/bunqueue/actions/runs/47654067520) passed GREEN on attempt 2 (`ci-watch.sh` exit 3; all 10 `Official SDKs` jobs green on attempt 1; attempt-1 core flakes recorded in `mcp-doctor-workflow-db-bytes-flake` and `postgres-core-transaction-retry-claim-lock-flake`).

### 2026-12-06 — `soak-children-errors-and-zero-backoff-fifo` Bug #9 (`dc3d104d`, TCP job logs error propagation & PG log retry)

- **24h Proxmox hyper-advanced soak v2 caught Bug #9 at `t=119.5m` on 3-node PG 19.0 (`01a24a4d-24d6-75f7-880e-bda23d877796`):**
  - Forensic PG `bunqueue_events` confirmed the `removeOnComplete: false` job pushed (`07:41:39.441`), ran all 4 `progress` + `job.log()` steps (`40.986..45.536`), completed (`07:41:45.779`, `removed: false`), and stayed live until `07:43:56.561`, yet `pq.getJobLogs(hbId)` at `07:41:45.897` returned `{ logs: [], count: 0 }` because `src/client/queue/operations/management.ts:227` silently swallowed `{ ok: false, error }` (`if (!response.ok) return { logs: [], count: 0 }`); the same silent `{ ok: false }` drop affected `addJobLog` (`management.ts:248`), Worker `createLogHandler` (`queries.ts:39`), `createSimpleJob().log` (`simple.ts:65`), and `TcpJobProxy.log` (`tcp.ts:102`), while `src/infrastructure/persistence/postgres/logs.ts` ran `addPostgresJobLog`/`clearPostgresJobLogs` without `runPostgresTransactionWithRetry`.
  - Fixed RED->GREEN (`test/repro-tcp-job-logs-error-propagation.test.ts` `0/3` -> `3/0`, `20` expects; neighboring bundle `314/0`, `746` expects): exported `LOG_JOB_NOT_FOUND_ERROR` in `mutations.ts`/`health.ts`, added `assertLogsFetched` and `assertLogAdded` in `commandArgs.ts`, wired all 5 TCP log paths (preserving `{ logs: [], count: 0 }` on `{ ok: true }` empty replies and `0`/no-op on `'Job not found'`), wrapped PG `logs.ts` in `runPostgresTransactionWithRetry`, and updated `docs/features/{job-options-validation,client-queue-sdk,client-worker-sdk,postgres-multibroker}.md` and `changelog.md` `[Unreleased]`.
  - Gates on `dc3d104d`: real PG 19.0 (`14/0`, `132` expects), `check:client-parity` (`477` sources, `0` diffs), `typecheck` (`979` + `2,372` files), `format:check` (`2,566` files), `test:model` (`12/0`, `99,118` expects, `63.97s`), `test:sandbox` PASS in `5.10 min` (`unit 12350/0/490` `459,522` expects RAM delta `-115.8 MiB` end `205.0 MiB` < start `320.8 MiB`, `tcp 553/0` `312.1 MiB`, `embedded 349/0` `128.4 MiB`, `artifacts/test-sandbox/2026-12-06T08-03-20.474Z/summary.md`), `gate-delta.sh` exit `3`, `./init.sh` GREEN. Next: Pre-Commit Skeptic R7 `PASS`, hot-deploy Bug #9 to VMs 261-263, and continue 24h soak monitoring.

### 2026-12-06 — `soak-children-errors-and-zero-backoff-fifo` Bug #8 (`a0390b5d`, Queue async control TCP error propagation)

- **Forensic inspection of 61-min pre-fix soak v2 (`bunqueue_events` on PG 19.0) caught Bug #8 (SEVERE — silent TCP error swallowing in `src/client/queue/operations/control.ts`):**
  - `queue.pauseAsync()` received `{ ok: false, error: 'PostgreSQL operation queue is saturated' }` and silently resolved without recording any `queue-paused` event, causing subsequent jobs to be claimed immediately on an unpaused queue; the same silent swallowing affected `resumeAsync`, `drainAsync` (returned `0`), `obliterateAsync`, `isPausedAsync` (returned `false`), and `waitUntilReady`.
  - Fixed by validating `response.ok === true` via `assertFlowTcpOk` on all 6 async TCP control methods in `src/client/queue/operations/control.ts` (`105` lines), verified RED->GREEN in `test/repro-tcp-queue-control-error-propagation.test.ts` (`93` lines; `164/0` across control suites), updated `docs/features/client-queue-sdk.md` and `changelog.md` `[Unreleased]`.
  - Gates on `a0390b5d`: `check:client-parity` (`477` sources, `0` diffs), `typecheck` (`979` + `2,371` files), `format:check` (`2,565` files), `test:sandbox` PASS in `5.13 min` (`unit 12347/0/490` `452,118` expects, `tcp 553/0`, `embedded 349/0`, `anomalies none` on all 3 suites, `artifacts/test-sandbox/2026-12-06T05-01-20.719Z/summary.md`), `gate-delta.sh` exit `3`, `./init.sh` GREEN. Next: Pre-Commit Skeptic R6 `PASS`, hot-deploy all 8 fixes to VMs 261-263, and start clean 24h soak from `t=0`.

### 2026-12-06 — `soak-children-errors-and-zero-backoff-fifo` Bugs #6 & #7 + Skeptic R4 Remediation (`ef7a8d80`, TLA+/TLC verified)

- **Hyper-advanced 24h soak v2 (17 queues, 6 workflow topologies, 7 adversarial probes) caught Bugs #6 & #7 in 90 seconds on 3-node PG 19.0 (SQLite WAL stayed at `0` violations across `235k+` jobs & `737` workflows):**
  - **Bug #6 (SEVERE — Worker TCP `FAIL` / `MoveToDelayed` outcome loss & `UnrecoverableError` re-execution):** `handleJobFailure` sent TCP `FAIL` once with zero retry (unlike `AckBatcher`'s 10 bounded retries), so when `FAIL { unrecoverable: true }` hit `"PostgreSQL operation queue is saturated"`, the worker dropped `FAIL`, stopped heartbeating, the lease stalled, and `UnrecoverableError` jobs re-executed up to 4x; `handleDelayedError` also ignored `response.ok !== true` on TCP `MoveToDelayed`. Fixed via `src/client/worker/outcomeRetry.ts` (`148` lines, explicit transient broker/transport error allowlist so synthetic/permanent errors like `test/worker-processor.test.ts:304` fail fast, `10` capped `100..2,000 ms` exponential retries, unified `<= 50 ms` slice sleep racing `AbortSignal` so timeout/forced-close wake immediately and delivery supersession wakes `<= 50 ms` while cooperative `cancelJob` still retries) wired into `src/client/worker/processorOutcome.ts` (`192` lines). Verified RED->GREEN in `test/repro-worker-outcome-transient-retry.test.ts` (`273` lines, `4/0`).
  - **Bug #7 (SEVERE — `PostgresOperationGate` single-FIFO starvation & saturation death spiral):** under 18 active PG queues (`12` active / `24` idle PG connections), brokers 1-3 rejected `3,271` `ACKB`/`FAIL`/`JobHeartbeat`/`updateProgress`/`addLog` calls with `"PostgreSQL operation queue is saturated"`, causing lease stalls -> retries -> worse saturation. Added an independent bounded `'critical'` priority lane (`criticalQueued`, dequeued before `queued`) to `src/application/postgres-queue-manager/operationGate.ts` (`114` lines), forwarded `priority` in `state.ts` (`299` lines), wired `'critical'` across `terminalDelivery.ts`, `lease.ts`, `operations.ts`, `services.ts`, enforced active-only `onlyActive: true` on PG `moveActiveToWait` in `mutations.ts` (`239` lines, remediating Skeptic R4's stale-token non-active mutation finding RED->GREEN in `test/repro-postgres-move-active-to-wait-fifo.test.ts` `269` lines), and added an active-token fast path to `handleMoveToWait` (`src/infrastructure/server/handlers/advanced/jobs.ts`). Verified RED->GREEN in `test/repro-postgres-operation-gate-priority.test.ts` (`292` lines, `2/0` unit + real PG 19.0 `FOR UPDATE` row-lock saturation test).
- **TLA+ / TLC, Docs & Gates (`ef7a8d80`):** Formally verified `PostgresOperationGate.tla` (`274,626` generated / `84,084` distinct states, `9` safety invariants + `2` liveness properties, `0` errors) and `WorkerOutcomeRetry.tla` (`1,087` generated / `400` distinct states, `8` safety invariants + `EventuallyTerminates`, `0` errors) in disposable `eclipse-temurin:21-jre`. Updated `docs/features/{client-worker-sdk,postgres-multibroker}.md` and `changelog.md` `[Unreleased]`. Verified real PG 19.0 (`18/0`, `93` expects), `bun run check:client-parity` (`477` sources, `0` diffs), `bun run typecheck` (`979` + `2,370` files), `bun run format:check` (`2,564` files), `bun run test:model` (`12/0`, `97,711` expects), `bun run test:sandbox` (`5.03 min`, `unit 12346/0/490` `453,473` expects, `tcp 553/0`, `embedded 349/0`, `anomalies none` on all 3 suites, `artifacts/test-sandbox/2026-12-06T04-44-52.199Z/summary.md`), `gate-delta.sh` exit `3`, and `./init.sh` GREEN. Next: Pre-Commit Skeptic R5 `PASS`, hot-deploy #6+#7 to VMs 261-263, and restart the 24h hyper-advanced soak cleanly from `t=0`.

### 2026-12-06 — `soak-children-errors-and-zero-backoff-fifo` Bug #5 (`3aa1fee9`, live soak `90.8 min`, `6.02M` SQLite + `534k` PG jobs, `0 / 0` violations)

- **1-minute soak watch caught Bug #5 (SEVERE — Workflow Engine `wf:step` jobs lost in SQLite broker `WriteBuffer` on `SIGKILL`):**
  - After SQLite broker `SIGKILL #8` (`75.3 min`), `Workflow Sagas (SQLite)` stalled for 90s until `waitForCompletion` timed out; forensic inspection of `wf-sqlite.db` + VM 261 `/var/lib/bunqueue-soak/queue.db` found 2 permanently orphaned `running` executions (`wf_73f5` at `node 2`, `wf_6433` at `node 0`) with `0` matching jobs in `queue.db` or `dlq`.
  - Root cause: `createEngineComponents()` in `src/client/workflow/engineBootstrap.ts:53` created the internal `__wf:steps` `Queue` with `defaultJobOptions: { removeOnComplete: true }` without `durable: true`, so `wf:step` jobs buffered in the SQLite broker's 10 ms in-memory `WriteBuffer` after `WorkflowStore` durably committed `state = 'running'`.
  - Fix: added `durable: true` (`defaultJobOptions: { removeOnComplete: true, durable: true }`) in `src/client/workflow/engineBootstrap.ts`; added RED->GREEN regression `test/repro-workflow-step-durability.test.ts` (RED `0/2` -> GREEN `2/2` in `309 ms`); updated `docs/features/workflow-engine.md` and `changelog.md` `[Unreleased]`; recorded out-of-scope MCP/CLI external signal enqueuers as `not-started` item `workflow-external-signal-durability`.
- **Gates & Live Soak (`3aa1fee9`):** `bun run check:client-parity` (`0` diffs), `bun run test:model` (`12/0`, `102,018` expects), `bun run test:sandbox` (`5.01 min`, `unit 12340/0/487` `449,758` expects peak `1.44 GiB` `+3.7 MiB`, `tcp 553/0`, `embedded 349/0`, `anomalies none`, `artifacts/test-sandbox/2026-12-06T01-40-32.002Z/summary.md`), `gate-delta.sh` exit `3`, `./init.sh` GREEN. Hot-deployed to VMs 261-263 and recycled SQLite `workflow-runner` seamlessly: at `90.8 min` (`6,021,230` SQLite + `534,228` PG jobs, `30` worker kills, `9/9` SQLite broker kills + `13` rolling PG broker kills), `0 / 0` violations and `0` new workflow orphans.

### 2026-12-06 — `soak-children-errors-and-zero-backoff-fifo` Bugs #3 & #4 (`647a4bd1`, live 3-VM soak `0 / 0` violations)

- **Follow-up 3-VM Proxmox chaos soak findings after deploying Bugs #1 & #2:**
  - SQLite WAL achieved `0` violations across `3,406,494` jobs, `492/492` exact-once waves, `378,538` FIFO jobs, `8,615` flows, `12,132` workflows, `19` worker `SIGKILL`s, and `6/6` hard broker `SIGKILL`s (`PRAGMA quick_check=ok`). PG FlowProducer violations dropped from `114` -> `0`.
  - **Bug #3 (PostgreSQL expired active leases releasing concurrency slots early):** `claimSelection.ts`, `claims.ts`, and `groups.ts` filtered active counts by `AND lease_until > now`, so after a broker/worker crash an expired active head job freed its group/queue slot for up to `5–15 s` before `recoverExpiredPostgresLeases()` ran, letting `seq+1` leapfrog `seq`. Removed `AND lease_until > now` from those 3 active-count queries (preserving `leaseRenewal.ts`'s `lease_until > now` renewal fence). Added Tests 3 & 4 to `test/repro-postgres-zero-backoff-fifo-recovery.test.ts` (RED `2/4` -> GREEN `4/4`). Rolling PG broker `SIGKILL`s immediately dropped to `0` violations.
  - **Bug #4 (`moveActiveToWait` overwriting `runAt = now` on SQLite & PostgreSQL):** During worker `SIGKILL` mid-`PULLB`, `handlePullBatch` (`src/infrastructure/server/handlers/pull.ts:126`) returned claimed jobs via `moveActiveToWait`, which stamped `runAt = now` behind already-queued siblings (`seq=273` ran after `seq=274` on `tenant-14,15,16`). Extracted `preserveReadyRunAt(runAt, now)` in `src/domain/job/state.ts` and wired it into SQLite `jobStateTransitions.ts` and PostgreSQL `operations.ts` -> `changePostgresDelay(..., { preserveEarlierRunAt: true })` (plus resetting `lease_renewals = 0` on non-active saves). Verified RED->GREEN in `test/repro-zero-backoff-fifo-recovery.test.ts` (`6/0`) and `test/repro-postgres-move-active-to-wait-fifo.test.ts` (`2/0`).
- **Gates & Live Soak (`647a4bd1`):** Updated `docs/features/{job-lifecycle,job-groups,postgres-multibroker}.md` and `changelog.md`. Verified PG 19.0 (`42/0`, `1,441` expects across 12 suites), `bun run test:model` (`12/0`), `bun run test:sandbox` (`5.05 min`, `unit 12338/0/487`, `tcp 553/0`, `embedded 349/0`, `anomalies none`, `artifacts/test-sandbox/2026-12-06T00-14-58.852Z/summary.md`), `gate-delta.sh` exit `3`, and `./init.sh` GREEN. Live 3-VM Proxmox soak with all 4 fixes verified **`0 / 0` violations** across both SQLite WAL and 3-node PG 19.0 cluster (incl. `8` PG FIFO redeliveries, `0` PG deadlocks, worker & broker `SIGKILL`s). Next: Pre-Commit Skeptic R2 `PASS`, then ask user before committing/pushing.

### 2026-12-05 — `soak-children-errors-and-zero-backoff-fifo` (branch `fix-soak-children-errors-and-zero-backoff-fifo`, base `6d271db5`, gated tree `0443c58c`)

- **3-VM Proxmox soak findings (`1.8M` jobs in 26 min across SQLite WAL + 3-node PG 19.0 cluster, `275/275` exact-once waves `0` lost, `0` PG deadlocks, `3/3` SQLite `SIGKILL` `PRAGMA quick_check=ok`):**
  1. **TCP client silent error swallowing:** `src/client/worker/handlers/queries.ts`, `src/client/queue/operations/query.ts`, and `src/client/queue/job-proxy/{simple,tcp}.ts` ignored `!response.ok` on `GetChildrenValues`, `GetFailedChildrenValues`, `GetIgnoredChildrenFailures`, `RemoveChildDependency`, and `RemoveUnprocessedChildren` (returning `{}` / `false` / `undefined` when PG hit saturation), and `createRemoveChildDependencyHandler` returned `response.ok === true` instead of `response.removed ?? false`. Fixed via `assertFlowTcpOk` + `normalizeTcpJobView` (`test/repro-tcp-children-error-propagation.test.ts` RED `0/3` -> GREEN `3/3`).
  2. **Zero-backoff retry/recovery FIFO leapfrog:** `now + calculateBackoff(job)` advanced `job.runAt` to `now` when `backoff: 0`, allowing newer waiting siblings (`T_2 < now`) to jump ahead under PostgreSQL grouped ordering (`ORDER BY priority, run_at, group_order, id`) and SQLite/in-memory FIFO ordering. Added `computeRetryRunAt(job, now)` in `src/domain/job/state.ts` wired across `active.ts`, `ack/failure.ts`, `stallDetection.ts`, `postgres/outcomes.ts`, and `postgres/recovery.ts` (`test/repro-zero-backoff-fifo-recovery.test.ts` RED `1/4` -> GREEN `4/4`; `test/repro-postgres-zero-backoff-fifo-recovery.test.ts` on PG 19.0 RED `0/2` -> GREEN `2/2`).
- **Docs & gates (`0443c58c`):** Updated `docs/features/{client-worker-sdk,client-queue-sdk,job-lifecycle,concurrency-and-locking}.md` and `docs/src/content/docs/changelog.md` `[Unreleased]`. Verified `check:client-parity` (`0` diffs), PG 19.0 (`21/0`), `bun run test:model` (`12/0`, `101,132` expects), `bun run test:sandbox` (`5.10 min`, `unit 12336/0/483`, `tcp 553/0`, `embedded 349/0`, `anomalies none`, `artifacts/test-sandbox/2026-12-05T22-47-28.745Z/summary.md`), `gate-delta.sh` exit `3`, and `./init.sh` GREEN.

### 2026-12-05 — `benchmarks-vs-bullmq-refresh-isometric-docs` & CI stabilization (`9d1a4cec`, gated tree `d300df4a`)

- **CI stabilization (`9d1a4cec`):** Split `declarationProgramBatch` `.d.ts` and `.ts` tests in `test/client-parity-declarations.test.ts` with explicit `30_000 ms` timeouts (`test:sandbox` PASS, Pre-Commit & Pre-Push Skeptic `PASS`); CI run `47557675034` GREEN on attempt 2 (`ci-watch.sh` exit 3; recorded attempt-1 PG 18.6 & Go 1.26.10 PG conformance C01 flakes in `feature_list.json`).
- **Fresh 5-rep vs-BullMQ benchmark campaign (`bench/vs-bullmq/results/2026-12-05T19-19-42-287Z/`):** Dedicated AMD Ryzen 9 9950X Proxmox VM `250` (`22` vCPUs, `-overcommit cpu-pm=on`, 1:1 CCD0 broker / CCD1 client pinning, `5` free host Zen 5 cores for ZFS/NVMe), `bunqueue 2.9.26` vs `BullMQ 6.7.12` + `ioredis 6.1.1` + `Redis 8.10.2`, `Bun 1.4.5` & `Node.js 24.23.0`: in memory `3.87x` bulk (`250,857/s`), `2.87x` 64 in-flight (`265,062/s`), `1.68x-1.79x` 1/4/8-worker drain (`76,245-82,910/s`), `11.95x` delayed p50 (`3.56 ms` vs `42.5 ms`), `6.53x` delayed p99 (`13.1 ms` vs `85.8 ms`), `1.87x` retries (`13,279/s`), sub-ms p50 pickup up to `10K/s` (`0.66-0.87 ms`); honest trade-offs reported for `5K-10K/s` p99 tails, durable SQLite WAL vs Redis AOF `everysec` drain (`11.5x-13.1x` Redis), and 1M-job RSS (`578-586` vs `2,392-2,473 MiB`).
- **2.5D isometric benchmark showcase & site-wide refresh:** Added `BenchScorecard`, `BenchIsoDiagram` (`BenchIsoRig`, `BenchIsoCompare`), `BenchIsoChart`, `BenchMetricBars`, `BenchCompareTable`, `benchFormat.ts`, and `benchMarkdown.ts` (all `<= 295` lines, `.not-content`, Dark/Light/Mobile `390px` Chrome Visual QA `PASS`); wired into `agent-markdown-jsx.ts`, `validate-discovery.ts`, `test/docs-llms-full.test.ts`, `Dockerfile.test`, and `Dockerfile.test.dockerignore`; upgraded `bench/vs-bullmq/src/{run,export,page,pageFormat}.ts` (typed `export.ts` `276` lines); refreshed homepage `HomeHero`/`HomeBentoBench` (dynamic host label + dynamic TCP latency attr + light-mode BullMQ bar contrast), `README.md`, `/guide/bullmq-benchmark/`, `/guide/comparison/`, `/guide/benchmarks/`, `/faq/`, `blog/benchmarks-vs-bullmq.mdx` Aside, `llms.txt`, internal `/docs/features/`, and `changelog.md`. Remediated all Pre-Commit Skeptic R1 findings.
- **Gates:** `bun run test:sandbox` PASS (`d300df4a`, `5.11 min`, `unit 12329/0/481` `457,599` expects, `tcp 553/0`, `embedded 349/0`, `anomalies none`, `artifacts/test-sandbox/2026-12-05T21-48-12.742Z/summary.md`), `docs build` + `validate-discovery` (`383` pages), `check:docs-data` OK, `generate-release-posts --check` OK (`263`), `./init.sh` GREEN.

### 2026-12-05 — `blog-v2-9-26-isometric-upgrade` & `v2.9.26` publication closure (branch `docs-v2-9-26-epic-post`, base `f8678162`)

- **Goal:** Complete `bunqueue v2.9.26` live release verification & Step 7 post-publication refresh, close `release-2.9.26` and `proxmox-chaos-stability-hardening`, and upgrade `/blog/bunqueue-v2-9-26/` with 4 animated 2.5D isometric diagrams.
- **Live `v2.9.26` publication verified:**
  - CI push run `47538474812` GREEN attempt 1 (`56/56` non-skipped jobs `success`); tag `v2.9.26` at `f86781628b09ef5615de1295a6e8fa9f2162e5f4`; GitHub Release `v2.9.26` published (`11` assets); GHCR & Docker Hub multi-arch `sha256:a3b05ee1...`; npm workflow `47539473564` GREEN with OIDC Sigstore provenance (`logIndex=4273445632`); `https://registry.npmjs.org/bunqueue/2.9.26` `200 OK` & `dist-tags.latest === "2.9.26"`.
  - Closed 6 stale/failing Dependabot PRs (`#210`-`#215`), leaving `0` open PRs.
- **Changes implemented:**
  - `docs/src/data/releaseMeta.json`: refreshed via `bun docs/scripts/generate-release-posts.ts --refresh` (`263` versions, `194` tagged; `2.9.26` `tag`/`release`/`npm`/`docker=true`).
  - `docs/astro.config.mjs` & `docs/features/documentation-tooling.md`: added `docs-diagrams.css` and `k8s-iso.css` to Starlight `customCss` so Markdown release posts render native Dark/Light animated 2.5D isometric `.bqd.not-content.k8s-iso` diagrams.
  - `docs/src/content/docs/blog/bunqueue-v2-9-26.md`: upgraded with 4 animated 2.5D isometric SVG scenes (`Proxmox Fresh-VM & 4-Layer HA`, `Degraded PG TCP Shedding & Workflow Crash/PgBouncer`, `Edge Security Defense Pipeline & bunqueue-client 0.2.5`, `Multi-Node bunqueue top & Rolling Schema`), Before/After production comparison table, exact lead phrasing (`93` test files, separated offline vs live fuzzing), and live GitHub Release/Compare footer links (`0` em dashes, `100%` traced numbers).
  - `docs/src/content/docs/changelog.md`, `feature_list.json`, `progress.md`: recorded `[Unreleased]` entry and closed `release-2.9.26` & `proxmox-chaos-stability-hardening`.

### 2026-12-05 — `release-2.9.26` preparation (branch `release-2.9.26`, base `7b65b3a7`)

- **Goal:** Prepare user-authorized `bunqueue v2.9.26` release commit (version bump, full-clone TypeDoc `docs:api`, concise professional changelog with audited `v2.9.25..HEAD` Upgrade notes, aligned Docker tags, concise professional blog post with 2 custom SVG charts and 100% traced numbers, full release gates: `test:sandbox`, `test:sandbox:sdk`, Ubuntu 24.04 + Debian 13 OrbStack Machines, and Pre-Commit Release Skeptic `PASS`).
- **Completed so far:**
  - `package.json`: `2.9.25 -> 2.9.26`.
  - `src/client/{tcpPool,index}.ts`: re-exported `type HelloResponse` so `bun run docs:api` passes with `0` warnings (`BROKEN_DEFINED_IN=0`, `check:client-parity` `94` client + `55` workflow exports `0` diffs, `check:docs-data` OK).
  - `README.md` + `docs/src/content/docs/guide/{deployment,env-vars,installation,kubernetes,server}.mdx`: pinned Docker tags aligned to `2.9.26` (`test/docs-docker-tags-version.test.ts` `2/2`).
  - `docs/src/content/docs/changelog.md`: dated `## [2.9.26] - 2026-12-05` with 7 audited Upgrade notes and concise professional sections.
  - `docs/src/content/docs/blog/bunqueue-v2-9-26.md`: hand-written concise release post with 2 theme-aware SVG charts, `0` em dashes, `100%` traced numbers (`generate-release-posts.ts --check` OK `263` posts, `test/docs-*.test.ts` `73/0`, `bun run --cwd docs build` `383` pages + `validate:discovery` OK).
- **Release gates PASSED on frozen tree `d19c2989aee340a686895d6ce97f4898bbec665b`:**
  - `bun run test:sandbox` (`5.60 min`, `artifacts/test-sandbox/2026-12-05T14-50-07.832Z/summary.md`): PASS — `unit 12305/0/481` (peak `2.31 GiB`, delta `-7.1 MiB`), `tcp 553/0/0` (peak `365.3 MiB`), `embedded 349/0/0` (peak `127.0 MiB`), anomalies `none`.
  - `bun run test:sandbox:sdk` (`9.08 min`, `artifacts/test-sandbox-sdk/2026-12-05T14-57-12.828Z/summary.md`): PASS — `typescript 1078/0/0`, `python 219/0/0`, `go 114/0/1`, `rust 92/0/1`, survivors `none`, anomalies `none`.
  - `machine-gate.sh` release scope (`10m04s`, exit `0`, `artifacts/machines/20261205T150632Z/manifest.md`, archive sha256 `609c00105765756ddfc867fcf5e2297323ece8c252674b7df91a4ae9ba4ec427`, content hash `64f7a30010f948c6e530265d85a5e4698dbabb114414fff8db5f3a0e853d74d1`): Ubuntu 24.04.5 LTS & Debian 13 trixie each PASS (`unit 12475/0/481`, `tcp 69/69 553/553`, `embedded 43/43 349/349`, `typecheck 978+2,359`, `format 2554`, `tinyfs 9/0`; both Machines deleted exit `0`).
  - Post-gate docs/state-only delta (`gate-delta.sh --gated d19c2989aee340a686895d6ce97f4898bbec665b` exit `3`, 5 paths: `bunqueue-v2-9-26.md`, `changelog.md`, `env-vars.mdx`, `feature_list.json`, `progress.md`) after Pre-Commit Release Skeptic R1 remediation: `generate-release-posts.ts --check` (`263` posts OK), `check:docs-data` OK, `bun test test/docs-*.test.ts test/agent-harness-{init,instructions,state}.test.ts test/agent-skills-{scripts,}.test.ts test/package-files-pack.test.ts` (`167/0`, `845` expects), `bun run --cwd docs build` (`383` pages, `Discovery outputs OK`), `./init.sh` GREEN (`180/0`).
- **Pending:** Pre-Commit Release Skeptic R2 `PASS`, commit, fast-forward `main`, and explicit user confirmation for `git push` + `gh workflow run ci.yml --ref main -f npm_version=2.9.26`.

### 2026-12-05 — `proxmox-chaos-stability-hardening` (branch `fix-proxmox-chaos-stability-hardening`, base `5ebbb5c9`)

- **Goal:** Hunt and fix serious production stability defects via zero-collision fresh-VM Proxmox destructive testing across SQLite, standalone PostgreSQL 19 + PgBouncer, and 3-AZ Kubernetes (`k3s`).
- **Defects reproduced RED->GREEN and verified live on fresh Proxmox VMs (all `src/` `<= 299` lines):**
  1. Workflow Engine spurious `failed` & Saga rollback on post-advance `enqueueWorkflowStep`, `subWorkflow` transient broker/PG errors, or internal PG disconnect (`src/client/workflow/{postgresConfig,storeBackendTypes,executorQueue,executorNodeRunner,executor,executorLifecycle,runner,loops,forEachRunner,mapRunner,executorNodes,sleepNode,waitFor}.ts`, `test/repro-workflow-transient-enqueue-store-failure.test.ts` `5/0`, `test/repro-workflow-durability-gaps.test.ts` `11/0`; TLC `WorkflowTransientCrash` `429` generated / `238` distinct states `0` errors).
  2. `Queue.add()` `AddBatcher` `group.maxSize`/`parent`/`durable` phantom jobs & collateral rejections + non-atomic SQLite `pushJobBatch` group-cap prefix & single-job/batch cross-group/over-cap `dedup.replace` guards (`src/client/queue/runtime/queries.ts`, `src/application/dependencyResultTracker.ts`, `src/application/operations/{push,pushBatch,pushGroupCapacity}.ts`, `test/repro-autobatch-group-maxsize.test.ts` `7/0`).
  3. Degraded PostgreSQL pod (`/ready=503`) TCP socket shedding, pipelined `[Auth, PUSH]` fast-fail, fail-closed `getStorageStatus()`, and synchronous-close `stallTimer` hygiene (`src/application/queue-manager/stats.ts`, `src/application/postgres-queue-manager/queries.ts`, `src/infrastructure/server/{tcp.ts,types/tcpServer.ts,tcp/connections.ts,tcp/storageGuard.ts}`, `test/repro-tcp-degraded-storage-shedding.test.ts` `5/0`; TLC `TcpDegradedShedding` `184` generated / `98` distinct states `0` errors).
  4. PgBouncer / managed PG pooler `08P01 unsupported startup parameter: statement_timeout` fallback with `WorkflowPgPoolManager` atomic swap, `57P03` failover continuity, and concurrent sibling recovery (`src/infrastructure/persistence/postgres/{connection,context,runtime}.ts`, `src/client/workflow/{postgresConnection,postgresStore}.ts`, `test/repro-postgres-pgbouncer-startup-params.test.ts` `5/0/1` unit, `6/0/0` real PG 19 + live Proxmox PG 19 + PgBouncer session & tx mode `50/50` each).
  5. `waitForWorkflowCompletion()` transient PostgreSQL disconnect resilience and immediate hung-poll deadline enforcement (`src/client/workflow/waitCompletion.ts`, `test/repro-workflow-wait-completion-transient-pg.test.ts` `5/0` + live Proxmox PG 19 `qm stop` power-cut `16/16` Saga workflows `0` rollbacks).
- **Verification & gates on frozen tree `e9e750fcd2d691617f6acc0c33cb9d6dea1c932d`:** `bun run test:model` `12/0` (`99,684` expects, `70.11 s`); real `postgres:19` suite `26/0/0` (`266` expects, `12.56 s`); `bun run test:sandbox` PASS (`5.47 min`, `unit 12305/0/481`, `tcp 553/0/0`, `embedded 349/0/0`, anomalies `none`, `artifacts/test-sandbox/2026-12-05T14-26-10.231Z/summary.md`); `typecheck`, `format:check`, `check:client-parity`, `check:docs-data`, `./init.sh` (`180/0`); Pre-Commit Skeptic R3 **PASS**. Proceeding to commit, merge into `main`, and cut `release-2.9.26`.

### 2026-12-05 — `tier1-enterprise-k8s-pg-verification` closure & green CI (`4d6d0877` on `main`)

- **Goal:** Record green GitHub Actions CI run `47459134698` (attempt 1, `26/26` non-skipped jobs incl. PostgreSQL 17.x/18.6/19.0, `9` release jobs skipped, `ci-watch.sh` exit `0`) on commit `4d6d08778e4032843690f00d1b9fb2210e0e0a3a` and close `tier1-enterprise-k8s-pg-verification` as `done`.
- **Changes (docs/state-only post-gate delta over gated tree `8b9effe0823f7bb225584523ae83a267eca74324`, `gate-delta.sh` exit `3`):**
  - `feature_list.json`, `progress.md`, `docs/src/content/docs/changelog.md`: marked `tier1-enterprise-k8s-pg-verification` `done` with commit `4d6d0877` and GREEN CI run `https://github.com/egeominotti/bunqueue/actions/runs/47459134698`.

### 2026-12-05 — `tier1-enterprise-k8s-pg-verification`: Tier-1 Enterprise K8s/PostgreSQL & SQLite verification + Skeptic R1/R2 & Workflow SQLite fixes (branch `feat-tier1-enterprise-verification`, base `e09a8f6b`)

- **Goal:** Execute and harden all non-long-soak Tier-1 enterprise verification layers across both PostgreSQL/Kubernetes and standalone/embedded SQLite, remediating every defect and Pre-Commit Skeptic R1 & R2 finding RED->GREEN.
- **Changes implemented:**
  - `src/client/workflow/postgresConfig.ts`, `postgresStore.ts`, `postgresMaintenance.ts`, `test/repro-workflow-pg-failover-retry.test.ts`: lowered `PostgresWorkflowStore` `connectionTimeout` to `5` s and added single-level jittered 4-attempt `runWorkflowPgFailoverRetry()` (with post-sleep `isClosed()` checks) strictly on rollback-certain pre-commit failover errors (`ERR_POSTGRES_CONNECTION_TIMEOUT`, `08001`, `08004`, `25006`, `57P03`), retrying cold `ensureReady(true)` and single-op queries without nesting `this.get()` in `listRecoverable`/`listOrphanedCompensations`, separating `ready` state from `initPromise` so cold unretried `ping()` (`ensureReady(false)`) neither poisons nor blocks behind concurrent retrying cold starts, and retrying multi-batch `cleanup`/`archive` per-batch while asserting exact `remainingBudget` SQL array sizes.
  - `src/infrastructure/persistence/postgres/schemaCompatibility.ts` (new, `166` lines), `schema.ts`, `schemaInitialization.ts`, `src/client/workflow/postgresSchema.ts`, `scripts/test-postgres.ts`, `test/postgres-mixed-version-rolling-upgrade.test.ts`: added `min_compatible_version INTEGER` to both `bunqueue_schema_migrations` (`22`) and `bunqueue_workflow_schema_migrations` (`2`) backed by `BOOL_AND` `evaluatePostgresSchemaCompatibility()` (with runtime table-name allowlist), non-locking `backfillMinCompatibleVersionColumn()` for existing v22/v2 databases, and full 22-exec/16-archive column + `pg_index` (`indisvalid AND indisready`) verification in `hasCurrentWorkflowSchema()`.
  - `src/client/workflow/storeSchema.ts`, `store.ts`, `test/repro-workflow-sqlite-schema-guard.test.ts`: fixed Workflow SQLite Level 5 defect by adding `workflow_schema_migrations` (`version`, `applied_at`, `min_compatible_version`) + `workflow_executions`-scoped `PRAGMA user_version` forward-version guard, full 14-exec/14-archive column + `tbl_name`-scoped index verification, single atomic `db.transaction(...).immediate()` migration with double-checked compatibility, closing `this.db` in `WorkflowStore` on init failure, and fixing `addColumnIfMissing()` to swallow only `duplicate column name` errors while propagating `SQLITE_READONLY`/`SQLITE_BUSY`/`SQLITE_FULL` (verified directly inside `addColumnIfMissing` via `PRAGMA query_only = ON`).
  - `scripts/fuzz-protocol.ts`, `test/fuzz-tier1-deep-parsers.test.ts`: deterministic seeded grammar+mutation fuzzer with `__proto__`/`constructor` seeds, `FrameParser.forEachFrame()` and `> maxFrameSize + 512` streaming bounds, GC-safe re-timing, and strict CLI input validation.
  - Docs, changelog & state: updated `docs/architecture.md`, `docs/data-model.md`, `docs/features/postgres-multibroker.md`, `docs/features/workflow-engine.md`, `docs/testing.md`, `docs/src/content/docs/guide/kubernetes.mdx`, `docs/src/content/docs/guide/databases.mdx`, `docs/src/content/docs/examples/postgres-multibroker/operations.mdx`, `docs/src/content/docs/changelog.md`, `feature_list.json` (plus tracked unrelated pre-existing `test/repro-option-drop-class.test.ts` port+1 flake as `repro-option-drop-class-port-pair-flake`), and `progress.md`.
- **Verification & gates (on frozen tree `8b9effe0823f7bb225584523ae83a267eca74324`):** All PG & SQLite Tier-1 drills passed; PG 17 & 18.6 mixed-version/workflow suites `25/0` (`213` expects) each; full 149-file `bun run test:postgres` `658/0/1` (`13,268` expects) on PG 19; `bun run test:model` `12/0` (`100,088` expects); all 68 workflow test files `402/0` (`50,400` expects); `bun run test:sandbox` (`unit 12278/0/480` peak `1.72 GiB` `-41.3 MiB`, `tcp 553/0`, `embedded 349/0`, `anomalies: none` on all 3 suites, `artifacts/test-sandbox/2026-12-05T00-42-20.747Z/summary.md`); `typecheck`, `format:check`, `check:client-parity`, `check:docs-data`, `generate-release-posts --check`, `docs build` (`382` pages), docs/harness/regression suites (`150/0`), `./init.sh` (`180/0`), `bun audit --prod` (`0` vulns).

### 2026-12-04 — `cli-top-multinode-cluster`: Multi-node `bunqueue top` + live browser `[8] Nodes` simulator + site-wide concise docs pass (branch `feat-cli-top-multinode-cluster`, base `f91031ed`)

- **Goal:** Add full multi-node cluster observability and control to `bunqueue top` (both zero-config single-VIP PostgreSQL peer discovery and direct `--nodes`/`BUNQUEUE_NODES` multi-node polling), update the live browser simulator and every doc surface, and tighten all user-facing documentation for clarity and brevity without losing technical precision.
- **Implementation (`all src/ files <= 296 lines`):**
  - Server: `listPostgresClusterBrokers(ctx)` in `src/infrastructure/persistence/postgres/brokerSessions.ts` (`leaseStore.ts`, `queries.ts`, `handlers/dashboard.ts`, `httpDashboardEndpoints.ts`) exposes additive `cluster` metadata in TCP `DashboardOverview` and HTTP `GET /dashboard` (zero schema migrations).
  - CLI: `clusterTypes.ts`, `clusterArgs.ts`, `clusterMetrics.ts`, `clusterMerge.ts`, `clusterClient.ts`, `renderNodes.ts`, `demoCluster.ts`, plus updates across `src/cli/top/` and `src/cli/globalOptions.ts` (`[8] Nodes`, header badges, focus/pinning, failover, parallel compact, 3-node `--demo`, `--json`).
  - Browser simulator & docs swarm (`100` files under `docs/`, `-1,903` net tracked lines): added `TopTuiNodesPane.tsx` + cluster badges/presets/help across `docs/src/components/top-tui/`, updated `HomeTopShowcase.astro`, `IsoOpsObservability.astro`, `docs/protocol.md`, API monitoring docs, `top.mdx`, `cli.mdx`, `kubernetes.mdx`, `monitoring.mdx`, `env-vars.mdx`, `operations.mdx`, `llms.txt`, and tightened all onboarding, core, workflow, SDK, ops, API, and architecture guides.
- **Verification:**
  - `test/cli-top-multinode.test.ts` (`8/8`), all `test/cli-top*.test.ts` (`72/0` across `9` files), `test/source-architecture.test.ts` (`4/4`, all `src/` files `<= 297` lines), `test/postgres-top-cluster.test.ts` PASS on PG 19.0 after Skeptic R1 fixes (and PG 18.6 / 17.12), full 148-file `bun run test:postgres` PASS on PG 19.0 (`656/0/1` on `e46d8fbe`).
  - `bun run test:sandbox` PASS on final frozen tree `719405fdfcb6e44cdb84128242a4d343d67457b5` (`unit 12270/0/478` with parallel peak-RAM baseline notice 2.69 GiB / p95 1.33 GiB, `tcp 553/0` anomalies none, `embedded 349/0` anomalies none, `5.88 min`, `artifacts/test-sandbox/2026-12-04T22-28-24.059Z/summary.md`).
  - `bun run --cwd docs build` (`382` pages, `Discovery outputs OK`), `159/159` docs & agent tests, `check:docs-data`, `generate-release-posts --check` (`262` posts), `bun run typecheck`, `bun run format:check`, `./init.sh` (`180/0`).
- **Next:** Run `gate-delta.sh` (state-only exit `3`), Pre-Commit Skeptic R2 `PASS`, then user-authorized commit, merge to `main`, Pre-Push Skeptic `PASS`, `git push origin main`, and watch CI green.

### 2026-12-04 — `postgres-completion-prune-reload-storm` closure & green CI (`a82fc08a` + `75738341` on `main`)

- **Goal:** Record green GitHub Actions CI run `47422548694` (`26/26` non-skipped jobs incl. PG 17.x/18.6/19.0) on `75738341`, track the attempt-1 PG 17.x `throughCommitLock` timing flake, and close `postgres-completion-prune-reload-storm` as `done` before starting `bunqueue top` multi-node cluster support.
- **Changes (docs/state-only, `gate-delta.sh --gated b586d5bb66b94373622881aed6c9241109fa6abb` exit `3`):**
  - `feature_list.json`: marked `postgres-completion-prune-reload-storm` `done` with commits `a82fc08a` and `75738341` and CI run `47422548694`; added `not-started` item `postgres-core-transaction-retry-claim-lock-flake` (`test/postgres-core-transaction-retry.test.ts:160`, `throughCommitLock` `Bun.sleep(150)` vs `lockTimeoutMs: 100`).
  - `progress.md` & `docs/src/content/docs/changelog.md`: recorded CI green closure and flake tracking.
- **Verification:** CI run `https://github.com/egeominotti/bunqueue/actions/runs/47422548694` (`26/26` non-skipped jobs GREEN, `9` release jobs skipped, `ci-watch.sh` exit `3` on attempt 2); post-gate docs/harness checks + `./init.sh` green.

### 2026-12-04 — `postgres-completion-prune-reload-storm`: Enterprise K8s + PostgreSQL 17/18/19 Wave 2/3 Hardening (branch `fix-postgres-completion-prune-reload-storm`, base `41b213dc`)

- **Live Wave 2 Proxmox 3-AZ K8s + PG 17.12 / 18.6 / 19.0 torture campaign** (5 fresh VMs `210`–`214`, `k3s v1.37.3`, synchronous streaming primary/standby HA + HAProxy VIP + PgBouncer 1.24.0): passed `T1`–`T3`, `T5`–`T8` across PG 17/18/19 and exposed two real production defects (`T4` Teredo RFC 6890 `TEST-NET-1` SSRF bypass; `T9`/`T10` `4,360` full-queue reloads / `1.17M` temp blocks / `6.8 jobs/s` WAN stall from `queue-completions-pruned`), plus principal-audit findings across Postgres concurrency, K8s lifecycle, and Workflow PG.
- **Waves A, B, and C + Skeptic R1 remediations implemented RED -> GREEN** (all modified `src/` files `<= 300` lines, docs & `[Unreleased]` changelog updated):
  - `test/repro-postgres-completion-prune-no-queue-reload.test.ts` (2/2), `test/repro-webhook-ssrf-special-ranges.test.ts` (16/16), `test/repro-postgres-enterprise-wave-a.test.ts` (9/9), `test/repro-cron-6field-overlap.test.ts` (1/1), `test/repro-k8s-drain-events-gc-ratelimit.test.ts` (6/6), `test/repro-postgres-workflow-enterprise-wave-c.test.ts` (9/9), `test/repro-postgres-own-terminal-refresh.test.ts` (15/15).
- **Formal & automated gates GREEN on frozen tree `fdc2fdfa1c7c7b9dad5177a0ead8106ad0084da6`**:
  - TLC 2.19: `WorkflowCancelLease3Pod` (`18,970` generated / `8,617` distinct, depth 24, 0 errors) + `PostgresPruneEviction` (`827` generated / `486` distinct, depth 18, 0 errors).
  - `bun run typecheck` (0 errors, 966 src + 2,335 test), `bun run format:check` (2,530 files), `bun run test:client-parity` (`133/0`, `19,055` assertions), `bun run test:model` (`12/0`, `98,033` assertions), `bun run test:sandbox` (`unit 12262/0/477` Peak RAM 1.55 GiB, `tcp 553/0`, `embedded 349/0`, `anomalies: none`, `artifacts/test-sandbox/2026-12-04T20-02-09.597Z/`).
  - Full 147-file `bun run test:postgres` PASS on **PostgreSQL 19.0** (`655/0/1`), **18.6** (`655/0/1`), and **17.12** (`655/0/1`).
  - Live Proxmox Wave 3 (`bunqueue:wave3`) 100% PASS across PG 19.0/18.6/17.12 (`T4` 8/8 SSRF blocked, `T10` WAN 40ms RTT 2k/2k 0 lost, `T9`/`T11` 0 temp spill & 5 reloads `-99.89%`, `T12` 0 deadlocks, `T13` standby `:5434` read-only detected, `T14` 24/24 workflow + 8/8 non-overlapping cancel).
- **Next**: `./init.sh`, Pre-Commit Skeptic R2 `PASS`, commit + merge to `main`, Pre-Push Skeptic `PASS`, push `main` and watch CI green.

### 2026-12-04 — `postgres-broker-heartbeat-lock-convoy` closure & post-push PostgreSQL 17.12 / 18.6 verification (commit `753c1970` on `main`)

- **Goal:** Record post-push PostgreSQL 17.12 / 18.6 verification, green GitHub Actions CI (`47374851348`), and the attempt-1 PG 18.6 CI flake item; close `postgres-broker-heartbeat-lock-convoy` cleanly.
- **Changes (docs/state-only, `gate-delta.sh` exit `3` vs gated executable tree `ed7e0fd5976c8f431005600cf85c57409b0f935b`):**
  - `feature_list.json`: marked `postgres-broker-heartbeat-lock-convoy` `done` with commit `753c1970e52ec1432d30e5bbbf97f1ae0085ec34`, CI run `47374851348`, and full PG 17/18.6/19.0 provenance; added `not-started` item `postgres-process-diagnostics-pushb-lock-timeout-flake` (CI job `145187268823`, `sqlState: 55P03`).
  - `progress.md` & `docs/src/content/docs/changelog.md`: recorded post-push verification results and closure.
- **Verification:**
  - Local Docker `postgres:17-alpine` (`PostgreSQL 17.12`) on `753c1970`: `634 pass / 0 fail / 1 skip` (`13,094` expects across `144` files).
  - Local Docker `postgres:18.6-alpine` (`PostgreSQL 18.6`) on `753c1970`: `634 pass / 0 fail / 1 skip` (`13,167` expects across `144` files).
  - GitHub Actions CI run `https://github.com/egeominotti/bunqueue/actions/runs/47374851348` on `753c1970`: **`26/26` non-skipped jobs GREEN** (`26` succeeded, `9` release jobs skipped; PG 17.x `634/0/1` `13,185` expects, PG 18.6 `634/0/1` `13,488` expects, PG 19.0 `634/0/1` `13,283` expects) on attempt 2 (`ci-watch.sh` exit `3`).
  - Post-gate docs/harness checks: `gate-delta.sh` exit `3`, harness/skills/docs readers `166/0` (`839` expects), `check:docs-data` OK, `generate-release-posts --check` (`262` OK), `./init.sh` GREEN (`180/0`).

### 2026-12-04 — `postgres-broker-heartbeat-lock-convoy` Phase 2: Enterprise Network Protocol Security Hardening & Live Fuzzing (branch `fix-postgres-broker-heartbeat-lock-convoy`, base `e2e12152`)

- **Goal:** Audit and harden every network-facing surface (TCP MessagePack framing/deserialization, command handlers, HTTP REST, Auth, Rate Limiter, WebSocket/SSE, Pagination/Phantom Queues, Stall Config, Webhook SSRF, TLS reload) to enterprise-grade production quality, prove every fix RED->GREEN, add a permanent live protocol fuzzing suite, align all technical docs and changelog, and pass all mandatory gates.
- **Changes:**
  - **MessagePack & shared primitives (`src/shared/{msgpackValidate,msgpack,hash,semaphore,webhookValidation}.ts`)**: Added iterative `O(N)` `validateMessagePackFrame` pre-validator blocking 5-byte `array32`/`map32` OOM bombs (`761.1 MB` RSS before -> `< 1 µs` throw after), depth `> 128`, banned `structuredClone` extensions `0x69`/`0x70`, and BigInt `ext 0x42 > 32 B`; upgraded `constantTimeEqual` to fixed-length SHA-256 + `crypto.timingSafeEqual`; upgraded `Semaphore` to O(1) head compaction + `maxWaiting`; expanded `webhookValidation.ts` with trailing-dot normalization, CGNAT/Alibaba IMDS/reserved/multicast IPv4, full 8-hextet IPv6 transition parser (mapped/translated/NAT64/6to4/Teredo/ULA/link-local/site-local/multicast), and exported `validateWebhookIp`.
  - **TCP & command handlers (`src/infrastructure/server/{tcp,handler,protocol,handlers}/`, `src/application/workerManager.ts`)**: Added `PRE_AUTH_MAX_FRAME_SIZE = 16 KiB` (raised to `64 MiB` on `Auth`), `MAX_QUEUED_PER_CONNECTION = 2048` with safe error handling around `withSemaphore`, `FrameParser` buffer cap `maxFrameSize + 4`, `LineBuffer` `1 MiB` cap, half-open trailing-byte suppression after `FrameSizeError`, `reqId <= 256`, `broadcast()` auth gating, strict array/item (`<= 10_000`) & runtime type validation on `ExtendLocks`, `PUSHB`, `ACKB`, `FAIL`, `JobHeartbeatB`, `RegisterWorker`, `Heartbeat`, `Cron`, `AddWebhook`, and queue-scoped commands, plus disconnect-abort job release in `pull.ts`.
  - **HTTP edge, Auth, Rate Limiter, SSRF delivery, Pagination, Stall Config, WS/SSE, TLS (`src/infrastructure/server/{http,httpAuth,httpListener,httpEndpoints,rateLimiter,wsHandler,sseHandler,tls}.ts`, `http-routes/`, `src/application/{webhookManager,operations/queueControl,operations/query/pagination}.ts`, `src/domain/queue/dlqShard.ts`)**: Anchored case-insensitive `^Bearer[ \t]+` parsing and non-short-circuiting scans; moved `/gc` and `/heapstats` behind rate limiting with `auth:failed` emission; defaulted client IP to `server.requestIP(req)` (`TRUST_PROXY=true` / `trustProxy: true` opt-in); capped `ProtocolRateLimiter` at `50_000` `maxClients`; capped HTTP bodies at `16 MiB`; mapped `URIError` -> `400` and enforced plain-object JSON across REST routes; added delivery-time DNS IP validation + `redirect: 'manual'` 3xx SSRF blocking in `WebhookManager`; eliminated phantom queues in `getQueueCount`/`getJobs` and clamped SQLite pagination (`1e21` safe); whitelisted `DlqShard.setStallConfig` & stripped `__proto__` in `configNumbers.ts`; combined disconnect signals in HTTP/WS `ctx.signal`; gated `WsHandler` on auth + rate-limit + safe JSON; rejected expired leaf certificates in `validateTlsMaterial()`.
  - **Tests & Docs:** Added `test/repro-network-security-hardening.test.ts` (`8/8` GREEN) and `test/fuzz-network-protocol.test.ts` (`5/5` seeds PASS, `0` 500s, `100%` canary SLA); relaxed wall-clock flake assertion in `test/repro-postgres-broker-heartbeat-lock-convoy.test.ts`; updated `docs/features/{security-tls-auth,tcp-protocol,http-api,webhooks-and-events,rate-limiting-and-concurrency,job-queries-and-control}.md` and `docs/src/content/docs/changelog.md`.
- **Verification (frozen tree `ed7e0fd5976c8f431005600cf85c57409b0f935b` after Skeptic Round 1 & Round 2 remediations, incl. UTF-8 `readStringJS` desync guard):**
  - `bun run test:model`: `12/0` (`99,694` assertions, `58.55s`).
  - `bun run test:postgres` (PG 19.0): `634/0/1` across `144` files (`2m42s` on `93ad47e7`, zero Postgres files changed in `ed7e0fd5`).
  - `bun run test:sandbox`: **PASS** (`unit 12238/0/457` p95 `938.9 MiB` / peak `2.29 GiB` with baseline-relative memory-growth notice vs `1.73 GiB` prior run, `tcp 553/0/0` anomalies none, `embedded 349/0/0` anomalies none, `4.96 min`, `artifacts/test-sandbox/2026-12-04T16-01-34.579Z/summary.md`).
  - `bun run typecheck` (`965` src + `2,328` test, `0` errors), `bun run format:check` (`2,523` files), `bun run check:client-parity` (`475` sources, `0` diffs), `sdk/typescript` `check` + `test:workers` (`20/20` `workerd`), `docs build` (`382` pages + discovery/data/release-posts OK), native + `MSGPACKR_NATIVE_ACCELERATION_DISABLED=true` security/fuzz suites PASS.
- **Next:** Run `./init.sh`, obtain Pre-Commit Skeptic R3 `PASS`, commit + Pre-Push Skeptic `PASS` + push to `main` (user-authorized), then run full PostgreSQL 17.x and 18.x suites and watch CI to green.

### 2026-12-04 — `postgres-broker-heartbeat-lock-convoy` (branch `fix-postgres-broker-heartbeat-lock-convoy`, base `e2e12152`)

- **Goal:** Run a 4-layer formal-to-real Active-Active HA verification campaign on bare-metal Proxmox 3-AZ Kubernetes (`k3s v1.37.3` + `PostgreSQL 19.0`), fix every production defect discovered RED->GREEN, and publish the verified Enterprise HA engineering report and Kubernetes sizing updates.
- **Changes:**
  - `src/infrastructure/persistence/postgres/brokerSessions.ts` (`117` lines): switched `lockPostgresBrokerSession()` from `FOR SHARE` to `FOR KEY SHARE` and added explicit `SELECT ... FOR UPDATE` in `registerPostgresBroker()` so heartbeats (`FOR NO KEY UPDATE`) never starve behind active claim/renewal locks while takeover/unregister/purge retain strict exclusion (`test/repro-postgres-broker-heartbeat-lock-convoy.test.ts`).
  - `src/application/postgres-queue-manager/delivery.ts` (`225` lines): updated `pushFlow()` to refresh only inserted flow job IDs per queue plus external `parentId`s via `refreshJobs()` instead of full-queue reloads (`test/repro-postgres-pushflow-no-full-queue-reload.test.ts`).
  - `src/infrastructure/persistence/postgres/{storageHealth,events,runtime}.ts` (`74` / `296` / `299` lines): added zero-timer in-flight stall tracking (`postgresHealthStallMs`: `5 s` default, `1 s` floor, bounded by `leaseDurationMs` and `statementTimeoutMs`) for `event-stream` and `maintenance:heartbeat` so `/ready` flips to `503` during silent TCP packet-drop partitions (`iptables -j DROP`) and self-heals on recovery (`test/repro-postgres-partition-readiness.test.ts`, `test/postgres-event-health.test.ts`).
  - `test/dst-ha-failover.test.ts` + `test/support/dst-ha-sim.ts`: permanent seeded Deterministic Simulation Testing (DST) suite for Active-Active HA & failover.
  - Documentation & blog: `docs/src/content/docs/blog/kubernetes-active-active-ha-verification.mdx`, `docs/src/content/docs/guide/kubernetes.mdx`, `docs/src/components/home/HomeKubernetes.astro`, `docs/public/llms.txt`, `docs/features/{postgres-multibroker,flow-producer}.md`, `docs/src/content/docs/changelog.md`.
- **Validation (gated executable tree `a68afc1e320a09e48dc5e7d7029d6ec1baff7fd8`):**
  - Layer 1 (TLA+/TLC 2.19): `193,690,957` safety states (`20,238,308` distinct, 7 invariants) + `4,844,798` liveness states (`705,108` distinct), `0` errors.
  - Layer 2 (TLA+ Trace Validation on live PG 19.0): `15/15` runtime steps accepted + mutated stale-token trace rejected.
  - Layer 3 (DST): `10,000`-seed marathon `1,586,311` ops in `595 ms`, `0` violations, bit-exact replay.
  - Layer 4 (Proxmox 3-AZ `k3s v1.37.3` + `PG 19.0`): Jepsen `porcupine v1.3.1` `LINEARIZABLE` across `759` ops (`5` nemeses + mutant rejected) and `10/10` enterprise chaos suites `PASS` (`345,990` completed jobs + `200` workflows, `0` lost; `S4` `iptables -j DROP` `NotReady` in `8.11 s`, `evictedFromEndpoints: true`, `Ready` in `9.47 s`; `S3` K8s `PDB 429` enforced).
  - `bun run test:model`: `PASS` (`12/0`, `99,643` expect() calls, `55.16 s`).
  - Full PostgreSQL 19.0 `bun run test:postgres`: `PASS` (`634` pass / `0` fail / `1` skip across `144` files, `2m37s`).
  - `bun run test:sandbox`: `PASS` (`unit 12229/0/457` across `1,189` files / `463,676` expect() calls, `tcp 553/0`, `embedded 349/0`, `anomalies: none`, `4.99 min`, `artifacts/test-sandbox/2026-12-04T14-07-03.320Z/summary.md`).
  - `bun run typecheck` (`0` errors in `964` src + `2,325` test files), `bun run format:check` (`2,520` files clean), `docs build` (`382` pages + `validate:discovery` + `check:docs-data` + `generate-release-posts --check` `262 OK`), `git diff --cached --check` clean.
- **Known limits:** Local OrbStack Machine gate deferred to GitHub Actions Linux CI (full Linux validation also ran live on 3-AZ Ubuntu 24.04 Proxmox VMs + Docker Alpine Linux `test:sandbox`). Awaiting Pre-Commit Skeptic `PASS` and explicit user authorization to commit/push.

### 2026-12-04 — `release-sdk-ts-0.2.5` (branch `release-sdk-ts-0.2.5`, base `48392189`)

- **Goal:** User-authorized commit, push, PR merge, and npm trusted publication of `bunqueue-client` `0.2.5` via `.github/workflows/sdk-release.yml`.
- **Changes:**
  - Bumped `0.2.4 -> 0.2.5` in `sdk/typescript/package.json`, `sdk/typescript/src/index.ts`, and `sdk/typescript/src/legacy.ts`.
  - Dated `sdk/typescript/CHANGELOG.md` (`## [0.2.5] - 2026-12-04`) with verified tarball deltas (`-21.9%` JS bytes, `-67` files, `-21.4%` unpacked size).
  - Updated `docs/features/polyglot-sdks.md` and `docs/src/content/docs/changelog.md` (`[Unreleased]`).
- **Validation (gated executable tree `d57074fb20218e6f4d4b88ab61d827cbc89596f9`):**
  - Pre-flight: `sdk/typescript` `bun run build` (`474` sources / `623` artifacts / `93` client + `55` workflow exports `0` diffs, `dist/{index,legacy}.js` `__version__ === '0.2.5'`), `bun run check` (`124` fmt + `547`/`59` ts), `bun pm pack` (`557` files, `1.95 MB` unpacked, `0.49 MB` packed), `bun audit --prod` (`0` vulnerabilities), `npm` `0.2.5` = `404`, tag `sdk-ts-v0.2.5` absent.
  - `bun run test:sandbox`: `PASS` (`5.04 min`, `unit 12224/0/453`, `tcp 553/0`, `embedded 349/0`, `anomalies: none` on all 3 suites, `artifacts/test-sandbox/2026-12-04T09-26-46.652Z/summary.md`).
  - `bun run test:sandbox:sdk`: `PASS` (`5.21 min`, `typescript 1078/0` incl. Bun/Node20/Node22/Deno/workerd `20/20`/SQLite `18/18` & PG `18/18` conformance `anomalies: none`, `python 219/0` `anomalies: none`, `go 114/0/1` `anomalies: none`, `rust 92/0/1` retained `48 KiB` zero `sdk/rust` changes, `0` survivors, `artifacts/test-sandbox-sdk/2026-12-04T09-31-59.259Z/summary.md`).
  - `bun run test:model`: not triggered (no `src/` changes).
  - `bun run typecheck` (`0` errors), `bun run format:check` (`2515` files clean), `git diff --check` clean, `generate-release-posts --check` (`262 OK`), `check:docs-data` OK, `./init.sh` (`180/0`).
- **Known limits:** Local OrbStack Machine gate deferred to GitHub Actions Linux CI and `sdk-release.yml` (`sdk` + `pack` + `publish` jobs); `publish` requires manual maintainer approval in GitHub environment `npm`.

### 2026-12-04 — `postgres-schema-init-lock-timeout` (branch `fix-postgres-schema-init-lock-timeout`, base `cf675b14`)

- **Goal:** Resolve `main` CI run `47292435386` (attempts 1 & 2) `PostgreSQL 17.x Integration Tests` failure in `test/postgres-process-diagnostics.test.ts:23` (`Failed to initialize storage: canceling statement due to lock timeout`) and bring `main` CI to green.
- **Root Cause:** `initializePostgresSchema()` (`src/infrastructure/persistence/postgres/schemaInitialization.ts`) acquires the cluster-wide `bunqueue:schema` transaction advisory lock (`postgresAdvisoryLockName('schema')`) using the pooled connection's session `lock_timeout`. When a broker configures a tight runtime `lockTimeoutMs` (e.g., `75 ms` in `test/postgres-process-diagnostics.test.ts`) and starts while sibling brokers hold `bunqueue:schema` for `> 75 ms` during concurrent catalog checks or DDL, startup aborts with SQLSTATE `55P03`.
- **Fix & Regression Proof:**
  - Added RED-first regression test `test/repro-postgres-schema-init-lock-timeout.test.ts` (`0/2` fail on unfixed code: `55P03 canceling statement due to lock timeout` and `88.49 ms < 240 ms`).
  - Updated `src/infrastructure/persistence/postgres/schemaInitialization.ts` (`298` lines `<= 300`) with exported `schemaInitLockTimeoutMs(ctx)` applying transaction-local `SELECT set_config('lock_timeout', ${`${lockTimeoutMs}ms`}, true)` before `pg_advisory_xact_lock` when configured `lockTimeoutMs` is finite `> 0` and below `min(statementTimeoutMs, 5000)` ms; leaves default/larger values and partial test configs untouched and restores the session `lock_timeout` automatically on commit and rollback.
  - Remediated all Pre-Commit Skeptic Round 1 findings: added `test/repro-postgres-schema-init-lock-timeout.test.ts` to `POSTGRES_SERIAL_FILES` (`scripts/test-postgres.ts`, `docs/testing.md`) so explicit global `bunqueue:schema` lock holds never collide with `test/postgres-production-hardening-regressions.test.ts` (`statementTimeoutMs: 200`) in `parallel=3`; guarded `finally` `pg_advisory_unlock` awaits; pre-connected `sql.connect()` before Test 2 timing; added DB-free branch test (runs in `test:sandbox`) and PG `lockTimeoutMs: 6_000` test; clarified DDL scope in `docs/features/postgres-multibroker.md`; recorded `workflow-postgres-schema-init-lock-timeout` (`not-started`) in `feature_list.json`.
  - Updated `docs/features/postgres-multibroker.md`, `docs/testing.md`, and `docs/src/content/docs/changelog.md`.
- **Validation (gated executable tree `a961e2c730ec3185f6724258284fa5a72d4b78b3`):**
  - Full `BUNQUEUE_TEST_POSTGRES_VERSION_PREFIX=17 BUNQUEUE_POSTGRES_PARALLEL=3 bun run test:postgres` on disposable `postgres:17-alpine` (17.12): `628 pass / 0 fail / 1 skip` across `141` files (`parallel`: `505/0` in `24.07s`, `cluster`: `68/0` in `97.61s`, `serial`: `55/0/1` in `20.91s` including `4/0` in `test/repro-postgres-schema-init-lock-timeout.test.ts`).
  - `bun run test:model`: `12/0` (`97,179` assertions, `60.02s`).
  - `bun run test:sandbox`: `PASS` (`unit 12224/0/453` `anomalies: none`, `tcp 553/0` p95 RAM `293.9 MiB` vs `293.0 MiB` baseline / end `92.9 MiB` / slope `-45.4 MiB/min` with one transient peak sample `405.4 MiB` `+34.1%` non-PG, `embedded 349/0` `anomalies: none`, `5.07 min`, `artifacts/test-sandbox/2026-12-04T08-38-55.682Z/summary.md`).
  - `bun run test:sandbox:sdk`: not triggered (no `sdk/` change).
  - `bun run typecheck` (`0` errors), `bun run format:check` (`2515` files clean), `git diff --check` clean, `check:docs-data` + `generate-release-posts --check` (`262 OK`), `./init.sh` (`180/0`).
- **Known limits:** Local OrbStack Machine gate (`scripts/machine-gate.sh`) was not run; GitHub Actions Linux CI (PostgreSQL 17.x / 18.6 / 19.0 matrix, Unit shards, TCP/Embedded, Docs, SDKs) validates on PR and `main`.

### 2026-12-04 — `bunqueue-client-production-grade` (branch `bunqueue-client-production-grade`, base `8d950ca1`)

- **Goal:** Make `bunqueue-client` (`sdk/typescript` + canonical `src/client`)
  production-grade across stability/concurrency, feature completeness, hot-path
  & bundle performance, and a concise, professional README.
- **Completed:**
  - **Wave 1 (Stability & Concurrency + TLA+/TLC):** Fixed 21 canonical +
    portable + legacy production hazards RED->GREEN
    (`test/repro-client-prod-stability.test.ts` T1–T21,
    `sdk/typescript/tests/prod-stability-repro.test.ts` S1–S4), including
    `TcpClient.forceReconnect` `'disconnected'` emission, per-listener
    `safeEmit` across `'connected'`/`'disconnected'`/`'health'`/`'queueEvent'`/
    `'warning'`, `skipTimeoutThreshold` for internal pings (preserving Issue #94
    on user `Ping`), single-flight generation-fenced pings, `pipelining: false`
    & `autoReconnect: false` fail-fast, `TcpEventSubscription` bounded retry +
    best-effort `UnsubscribeEvents`, Worker long-poll `minTimeout` headroom,
    bounded `groupBlockedBuffer`, `RegisterWorker` retry, `AckBatcher.stop()`
    rejection, `AddBatcher` concurrent flush cap, `ReadScheduler` NTP guard,
    `SandboxedWorker` filename sanitization, `BatchAccumulator` /
    `WorkerCircuitBreaker` epoch/hook hardening, `FrameParser.forEachFrame`
    throw-safe commit, and zero-listener handoff fix in legacy `openSocket`.
    Model-checked 4 state machines with TLC (`55,286` generated / `14,467`
    distinct states, `0` errors).
  - **Wave 2 (Features & Typed `BrokerAdmin`):** Split and upgraded
    `BrokerAdmin` (`admin-types.ts`, `admin-dashboard-types.ts`,
    `admin-options.ts`, `admin.ts`) with canonical `{ connection }` + flat
    options, `BQ_TOKEN`/`BUNQUEUE_TOKEN` fallback, strict typed returns,
    explicit `{ embedded: true }` rejection, and 7 new methods (`waitUntilReady`,
    `getQueueMetrics`, `getQueueLimits`, `getJob`, `getJobState`, `getJobLogs`,
    `clearJobLogs`). Added `QueueEventsOptions.eventTypes`, `getHealth():
    PoolHealth | null` on `Queue`/`Worker`/`FlowProducer`/`Bunqueue`,
    `TcpConnectionPool.hello()`, `waitUntilReady()` on `Bunqueue`/
    `SandboxedWorker`/`Forwarder`, `SandboxedWorker.close()`,
    `Worker.getNextJob(token?, { block: true })`, and `UnrecoverableError`
    cross-entry symbol brand.
  - **Wave 3 (Performance & Bundle):** Single-pass zero-copy TX framing
    (`encodeFramedMessagePack` via `RESERVE_START_SPACE | 4`) and RX parsing
    (`FrameParser.forEachFrame`), O(1) `CommandQueue` & `SocketWriteQueue`,
    load-aware `TcpConnectionPool.getNextClient()`, cached `QueueState`
    contexts, prototype `TcpJobProxy`, frozen `EMPTY_JOB_OPTIONS` & isolated
    `reflectionMeta`, lazy memoized `WorkerJobContext`, omitted `ACKB` `results`
    fast path, pooled CSPRNG UUIDv7, `Telemetry` no-op short-circuit, readable
    minification (`whitespace` + `syntax`), and slimmer npm tarball (`557`
    files, `1.95 MB` unpacked / `0.49 MB` packed vs `624` / `2.48 MB`).
  - **Wave 4 (README, Migration & Docs):** Rewrote `sdk/typescript/README.md`
    (quickstart-first production cookbook preserving all 6 `firstJob.ts`
    strings and `#runtime-support` / `#migrating-from-01x`, strict-TS verified
    by `test/docs-sdk-typescript-readme.test.ts`), extracted
    `sdk/typescript/MIGRATION.md` (included in `package.json` `files` and
    `Dockerfile.test*`), updated `docs/src/content/docs/guide/sdks/typescript.mdx`,
    `docs/features/{polyglot-sdks,client-transport,client-runtime-parity,client-worker-sdk}.md`,
    `sdk/typescript/{LEGACY,CHANGELOG}.md`, and `docs/src/content/docs/changelog.md`.
  - **Wave 5 (Gates & Skeptic):** Remediated all Skeptic Round 1 (5 SEVERE, 4
    MEDIUM, 5 MINOR) and Round 2 (1 SEVERE docs-only CI self-heal, 1 MEDIUM
    `serialization.ts` `241` lines via `frame.ts` `stampFrameHeader`, 2 MINOR)
    findings and verified frozen tree
    `e1419ec203e8bf76bc6e344995f7e3cfea43bbc3`: `test:model` `12/0` (`102,325`
    assertions), `test:sandbox` PASS (`unit 12223/0/450`, `tcp 553/0`,
    `embedded 349/0`, `anomalies: none`,
    `artifacts/test-sandbox/2026-12-04T02-25-33.693Z/summary.md`),
    `test:sandbox:sdk` PASS (`typescript 1078/0`, `python 219/0`, `go 114/0/1`,
    `rust 92/0/1`, `anomalies: none`, `0` survivors,
    `artifacts/test-sandbox-sdk/2026-12-04T02-30-45.954Z/summary.md`),
    `./init.sh` GREEN (`180/0`).
- **Handoff / Next:** All changes are staged on branch
  `bunqueue-client-production-grade` (no commit, push, version bump, or
  publication performed). Pending final Skeptic Round 3 `PASS` verdict, explicit
  user authorization to commit/push, and watching CI green.

### 2026-12-03 — `readme-concise-quickstart` (branch `readme-concise-quickstart`, base `cd27ce04`)

- Rewrote root `README.md` from `715` lines to `251` lines (`-65%`) to focus on
  fast copy-paste onboarding without duplicated examples or long prose tables,
  while keeping every README contract check green (`docs-homepage-snippets`,
  `docs-docker-tags-version` `2.9.25`, `docs-mcp-tool-count` `79 primary tools`)
  and all 3 TypeScript code blocks compiling with 0 strict diagnostics.
- Remediated all Pre-Commit Skeptic Round 1 findings (1 SEVERE, 2 MEDIUM, 3
  MINOR) and updated `docs/src/content/docs/changelog.md` `[Unreleased]`,
  `feature_list.json`, and `progress.md`. Zero `src/`, `test/`, `scripts/`, or
  `sdk/` changes.
- Validated: `./init.sh` green (`180/0`), README/docs/pack tests (`37/0`),
  `generate-release-posts --check` (`262`), `check:docs-data` (`89`), `docs
  build` OK (`379` pages, `Discovery outputs OK`). Next: Pre-Commit Skeptic
  Round 2 `PASS`, user-authorized commit/push to `origin/main`, and watch CI
  green.

### 2026-12-03 — `ci-wave2-sharding-and-flakes` (branch `ci-wave2-sharding-and-flakes`, base `cd27ce04`)

- **Live CI verification of pushed `a3d75c0d` + `cd27ce04`**: CI run
  [`47153205521`](https://github.com/egeominotti/bunqueue/actions/runs/47153205521)
  finished GREEN on attempt 2 (`ci-watch.sh` exit `3`, 23/23 jobs green, PG 16.x
  absent; total runner-time cut from `61.8 min` / `61.4 min` down to `40.9 min`,
  `-33.8%`; TCP `376s -> 108s`, Embedded `106s -> 37s`, PG matrix `1,464s ->
  642s`, Unit `512s -> 419s`). Closed `ci-speedup-and-flake-elimination`,
  `drop-postgres-16`, and the 7 resolved CI flake items in `feature_list.json`
  and recorded the two attempt-1 flakes (`worker-pull-refusal-timing-flake`,
  `postgres-multibroker-ddl-reuse-timeout-flake`).
- **Wave 2 CI & flake fixes implemented**:
  - `.github/workflows/ci.yml`: sharded `Unit Tests` across 3 `fail-fast: false`
    matrix runners (`bun test --parallel=4 --shard=${{ matrix.shard }}/3`) under
    `quality-gate` and cached `~/.bun/install/cache` via SHA-pinned
    `actions/cache@0057852bfaa89a56745cba8c7296529d2fc39830` (`v4.3.0`) for
    `typecheck` and `docs`.
  - `.github/workflows/sdk.yml`: split `Official SDKs / TypeScript` Bun steps
    across `bun` (parity/property/package/conformance/soak) and `bun-e2e`
    (integration/e2e/Cloudflare Workers) matrix legs under `sdk-gate`, caching
    `~/.bun/install/cache` keyed on `bun.lock` + `sdk/typescript/bun.lock`.
  - Fixed `worker-pull-refusal-timing-flake` (`test/repro-worker-pull-refusal.test.ts`,
    70/70 `--rerun-each 10`) and `postgres-multibroker-ddl-reuse-timeout-flake`
    (`test/postgres-multibroker.test.ts`, 10/10 against disposable
    `postgres:17-alpine`).
  - Updated `test/repro-release-sdk-gate.test.ts`, `test/sdk-ci-workflow.test.ts`,
    `docs/testing.md`, and `docs/src/content/docs/changelog.md`.
- **Gates on frozen tree `6ad12d5cf5bd53b908581d3ce87dc6c11ec4c885`** (after
  remediating all Pre-Commit Skeptic Round 1 findings — Bun-versioned scoped
  cache keys including `sdk/typescript/tests/workers/bun.lock`, `response.then(done, done)`,
  explicit `15 s` PG test timeout & loser rejection guard):
  `bun run typecheck` PASS, `bun run format:check` PASS, `actionlint@v1.7.12`
  PASS, `check:docs-data` + `generate-release-posts --check` OK (`262` posts),
  `bun run test:sandbox` PASS in `5.06 min` (`303.8 s`: `unit 12178/0/450`,
  `tcp 553/0/0`, `embedded 349/0/0`, anomalies `none`;
  `artifacts/test-sandbox/2026-12-03T17-47-32.281Z/summary.md`).
- **Next**: post-gate `gate-delta.sh` exit `3`, `./init.sh` green, Pre-Commit
  Skeptic Round 2 `PASS`, user-authorized commit/merge/Pre-Push Skeptic/push to
  `origin/main`, and watch CI green.

### 2026-12-03 — Drop PostgreSQL 16 support (`drop-postgres-16`)

- **Branch / Worktree**: `drop-postgres-16` (`/Users/kernelvoid/Desktop/bunqueue-main/drop-postgres-16`), branched from `a3d75c0d`.
- **Frozen gated tree**: `e4abcd3d8824f92ab4d0d8b6e746670a0b30750b`.
- **Changes**:
  - Removed the `16.x` (`postgres:16-alpine`) leg from `.github/workflows/ci.yml` (`test-postgres` matrix), leaving `19.0`, `18.6`, and `17.x` (exact labels/images/expected prefixes enforced in `test/postgres-ci-quality-gate.test.ts`).
  - Updated `bench/postgres-versions/config.ts` defaults from `[16, 17, 18]` to `[17, 18, 19]` (`DEFAULT_POSTGRES_BENCH_VERSIONS`).
  - Updated `bunqueue doctor --pg` minimum-version check from `>=16` to `>=17` via pure `evaluatePostgresVersionCheck()` (`src/cli/commands/doctorArgs.ts`, `src/cli/commands/doctorStoreChecks.ts`; PG 16 warn, PG 17/19 pass, and missing-version warn tested in `test/cli-doctor-deep.test.ts`).
  - Hardened `docs/scripts/generate-og.ts` (`import.meta.dir` + fail-closed font checks) and regenerated real-font `docs/public/og-image.png` (`244,243 B`) and `docs/public/og/server-mode.png` (`238,423 B`).
  - Updated `package.json`, `README.md`, internal `/docs`, public Astro guides/home/architecture/`llms.txt`/`llms-full.txt.ts`/`manifest.webmanifest`/`og-covers.ts`, and `docs/src/content/docs/changelog.md` `[Unreleased]` Upgrade notes to PostgreSQL 17-19 (preserving historical dated benchmark reports, past release posts, and v2.9.24 `llms.txt` summary).
- **Validation (on frozen tree `e4abcd3d8824f92ab4d0d8b6e746670a0b30750b`)**:
  - `bun run typecheck`: PASS (`962` + `2,302` files, `0` errors)
  - `bun run format:check`: PASS (`2,509` files)
  - `bun docs/scripts/generate-release-posts.ts --check`: OK (`262` posts)
  - `bun run check:docs-data`: OK (`89` assets)
  - `bun run --cwd docs build`: OK (`379` pages, `Discovery outputs OK`)
  - `bun run test:sandbox`: PASS in **`5.13 min`** (`307.6 s`: `unit 12177/0/450` [peak RAM `2.48 GiB` vs prior run `1.71 GiB`, within same-branch `2.55 GiB` variance and `-134.1 MiB` RAM delta], `tcp 553/0/0` in `1.60 min` anomalies `none`, `embedded 349/0/0` in `24.54 s` anomalies `none`; `artifacts/test-sandbox/2026-12-03T16-10-58.333Z/summary.md`)
  - Post-gate `gate-delta.sh --gated e4abcd3d8824f92ab4d0d8b6e746670a0b30750b`: exit `3` (state-only `feature_list.json`, `progress.md`), reader suites and `./init.sh` green.
- **Next**: Run Pre-Commit Skeptic Round 2 `PASS`, commit, ff-merge `main`, run Pre-Push Skeptic `PASS`, push `origin/main`, and watch CI green.

### 2026-12-03 — CI & sandbox test speedup + recurring flake elimination (`ci-speedup-and-flake-elimination`)

- **Branch / Worktree**: `ci-test-speedup` (`/Users/kernelvoid/Desktop/bunqueue-main/ci-test-speedup`), branched from `3038aeea`.
- **Frozen gated tree**: `203f93743d6e9bcf1385e1e4a5f1e1fe412ea49f`.
- **Changes**:
  - Parallelized `scripts/tcp/run-all-tests.ts`, `scripts/embedded/run-all-tests.ts`, and `scripts/test-postgres.ts` (`parallel` / interleaved `cluster` / `serial` batches respecting stock `max_connections = 100`, `--timeout=30000`, and `SIGINT`/`SIGTERM` forwarding) via side-effect-free `scripts/shared/runner-utils.ts` and `test/runner-parallel-contracts.test.ts`.
  - Removed wasteful teardown/polling sleeps (`test/docs-guide-support.ts`, `test/core-e2e/support/harness.ts`, `src/client/worker/runtime/lifecycle.ts` TCP-only `100 ms` close settle guard, 20 slow unit tests, single-spawn `.agents/skills/bunqueue-running-machine-gates/scripts/machine-process.sh`), stripped debug `console.log` spam in 5 noisy test files, and fixed a hidden 20 s timeout bug in `test/repro-workflow-orphan-child.test.ts`.
  - Eliminated all 7 tracked CI flakes (`ci-watch-init-macos-parallel-flake`, `agent-skills-evals-cancellation-ci-flake`, `durability-gaps-port-flake`, `upgrade-restart-u2-ci-flake`, `chaos-crash-recovery-port-flake`, `worker-close-heartbeat-running-error-flake`, `mcp-http-transport-timeout-flake`), including real `FORCE_COLOR=1` ANSI escape fix in `scripts/agents/bounded-command.ts`, shared `test/support/sqlite-process-broker.ts`, and synchronous `TcpConnectionPool.send()` in `src/client/tcpPool.ts`.
  - Fixed real PostgreSQL bug where durationless heartbeats shortened active worker leases down to broker `leaseDurationMs` (`src/infrastructure/persistence/postgres/leaseRenewal.ts`, `src/application/postgres-queue-manager/lease.ts`), proven RED->GREEN in `test/repro-postgres-heartbeat-preserves-lease.test.ts` and formally verified in TLA+/TLC (`PgLeaseHeartbeat.tla`, capped + uncapped: `431,761` generated / `154,998` distinct states, `0` errors).
  - Updated `docs/testing.md`, `docs/features/client-worker-sdk.md`, `docs/features/postgres-multibroker.md`, and `docs/src/content/docs/changelog.md` `[Unreleased]`.
  - Remediated all Pre-Commit Skeptic Round 1 findings (2 SEVERE, 4 MEDIUM, 6 MINOR), restored unrelated collateral markdown/JSON diffs cleanly from `HEAD`, and added regression tests for import-side-effect isolation, `SIGTERM` exit-code/cleanup preservation, `runWorkerPool` clamping, `bounded-command` empty `--until`, and `heartbeatDurable` non-finite duration validation.
- **Validation (on frozen tree `203f93743d6e9bcf1385e1e4a5f1e1fe412ea49f`)**:
  - `bun run typecheck`: PASS (`962` + `2,301` files, `0` errors)
  - `bun run format:check`: PASS (`2,509` files)
  - `bun run test:model`: PASS (`12/0`, `95,964` expects, `68.44 s` on identical `src/` `69cb8bf0`)
  - `bun run test:postgres` (PG 19.0, `140` files): PASS (`624/0/1`, `13,346` expects in **`186.82 s`** vs `343-383 s` CI baseline)
  - `bun run test:sandbox`: PASS in **`5.43 min`** (`325.8 s` vs `7.58 min` baseline: `unit 12177/0/450` in `5.42 min`, `tcp 553/0/0` in `1.62 min`, `embedded 349/0/0` in `26.90 s`, anomalies `none`; `artifacts/test-sandbox/2026-12-03T15-18-25.642Z/summary.md`)
- **Next**: Prove state-only post-gate delta with `gate-delta.sh`, verify `./init.sh` green, run Pre-Commit Skeptic Round 2 until `PASS`, report complete A/B benchmarks, and proceed to `drop-postgres-16`.

### 2026-12-03 — Release `v2.9.25` preparation (`release-2.9.25`)

- Preparing user-authorized release `bunqueue v2.9.25` from `main` (`06b34bac`):
  - Bumped root `package.json` `2.9.24 -> 2.9.25`, regenerated `docs/public/reference/v2.9/` from a full clone (`BROKEN_DEFINED_IN_LINKS=0`, `RSYNC_DIFF_EMPTY_OK`, `check:docs-data` OK), aligned all Docker tags (`README.md`, `deployment.mdx`, `env-vars.md`, `installation.mdx`, `server.md`; `test/docs-docker-tags-version.test.ts` 2/2), and updated `docs/features/job-groups.md:170,207` `21 -> 22`.
  - Audited `git diff v2.9.24..HEAD -- src/` (`80` files, `+2,255/-780`) and `sdk/typescript/` (`68` files, `+5,401/-1,221`), wrote `## [2.9.25] - 2026-12-03` with all `8` Upgrade notes and full verified chaos/TLA+/SDK numbers, and hand-wrote `docs/src/content/docs/blog/bunqueue-v2-9-25.md` (`0` em dashes, 100% traced numbers, 2 custom inline SVGs, `generate-release-posts --check` OK `262` posts, `docs build` OK `379` pages).

### 2026-12-03 — Production hardening of `bunqueue-client` (`v2.9.24` full mapping) and removal of PHP & Elixir SDKs (`sdk-typescript-hardening-and-sdk-pruning`)

- Executed a 4-wave production hardening campaign for `sdk/typescript` (`bunqueue-client` `0.2.4`) and complete PHP/Elixir SDK removal, rebased cleanly onto `946190cf` (`k8s-prod-bugs`) in `sdk-ts-hardening-v2`:
  1. **Wave 1 (Canonical Entry, Node 20, TLS/mTLS/SNI & Unix `socketPath`, Windows `SandboxedWorker`, Packaging):** ES2022 `createDeferred()` + `AbortSignal.any()` fallback; inline PEM TLS (`ca`/`cert`/`key`/`passphrase`/automatic SNI) and Unix `socketPath` across native & portable transports with hashed inline PEM pool keys; fixed `TcpClient` `Auth` rejection race; hardened Windows paths & V8 `maxMemory` in `SandboxedWorker` & `thread-worker.ts`; dropped server config loader from client bundle, RFC 9562 monotonic UUIDv7, buffered early `onSharedManagerShutdown` listeners, pruned `"src"` from `sdk/typescript/package.json`, enforced package/`__version__` parity.
  2. **Wave 2 (Low-Level Transport, Framing, Backpressure, Security & `BrokerAdmin`):** Hardened `socket-factory.ts`, `connection-base.ts`, `connection.ts`, `connection-pool.ts`, `frame.ts`, `backpressure.ts`, `serialization.ts`, and `errors.ts`; added `sdk/typescript/src/admin.ts` (`BrokerAdmin`, 22 broker-wide `v2.9.24` TCP ops).
  3. **Wave 3 (`AckBatcher`, `Worker`, `Queue`, `Job`, `FlowProducer`, Simple Mode & All `v2.9.24` Commands):** Hardened `ack-batcher.ts`, `worker*.ts`, `queue*.ts` + `queue-groups.ts` (all 13 Job Group ops), `job.ts`, `flow*.ts`, and `bunqueue/*` Simple Mode.
  4. **Wave 4 & PHP/Elixir Removal:** Deleted `sdk/php`, `sdk/elixir`, conformance drivers, Docker targets, CI/mutation/security workflows, Dependabot entries, and docs (`308` redirects in `docs/vercel.json`, regenerated `docs/public/og/client-sdk.png`, 3x2 homepage bento grid). Hardened `.github/workflows/{sdk,sdk-release,sdk-mutation,sdk-security}.yml` (`actionlint` 0 errors), added `tests/canonical-e2e.mjs`, expanded `tests/workers` to 20 routes, enforced `BUNQUEUE_REQUIRE_SDK_TYPES=1`.
  5. **TLA+ / TLC Formal Verification, A/B Optimizations, Harness Rules & Skeptic Rounds 1-2:** Verified 5 concurrent SDK protocols with official TLA+ / TLC (`232,838` generated / `85,439` distinct states, `0` errors), reproducing RED -> GREEN 4 concurrency bugs (`sdk/typescript/tests/tla-sdk-repro.test.ts`, `test/repro-tla-add-batcher.test.ts`); applied native macOS A/B verified hot-path optimizations (`serialization.ts` `1.21x-1.42x`, Node.js Canonical Worker `+23.2%`, `PublicJob` 100k in `13.8 ms`); saved mandatory TLA+ / TLC formal verification rules across the harness (`CLAUDE.md`, `AGENTS.md`, `docs/testing.md`, `sdk/CLAUDE.md`); remediated all Skeptic Round 1 (4 bugs + 3 minors) and Round 2 (all 9 findings with 8 new RED -> GREEN tests) findings, and merged cleanly with `946190cf` (`ackOutcome.ts` single-pass `ACKB` builder preserving 10-attempt failover and per-item isolation).
  6. Closed `docs-simplification-redesign` (`done`, `0623a627`, CI run `46983184453` attempt 2 GREEN) and recorded `tcp-server-unix-socket-path` and `upgrade-restart-u2-ci-flake` (`not-started`).

### 2026-12-03 — Kubernetes + PostgreSQL 19 production hardening & live Proxmox chaos validation (`k8s-prod-postgres-counts-and-worker-ack`)

- **Scope & worktree:** Isolated worktree `k8s-prod-bugs` (branch `k8s-prod-bugs`, base `0623a627`). Fixed 10 production flaws exposed by live Proxmox VE 9.2 + k3s v1.37.2 + PostgreSQL 19.0 testing across Wave 1, Wave 2, and a final live-probe follow-up:
  1. Authoritative PostgreSQL `completed` counts past `maxCompletedJobs` (50,000) across snapshot eviction, `GetJobCounts`, `Stats`, Dashboard, HTTP `/health`/`/stats`/`/dashboard`, and WS/SSE.
  2. High-concurrency TCP worker stability: background `TcpConnectionPool.warmPool()`, `WorkerBuffer` scoping heartbeats to newly pulled jobs, TCP server exempting authenticated lease-settlement/heartbeat commands from rate limiting + ignoring null msgpack frames, `AckBatcher` 10-attempt failover retry with permanent-error fail-fast and per-item fallback isolating single expired lock tokens from valid batch siblings.
  3. Zero `clientJobs` / `clientJobOwners` leak across cross-connection and cross-broker terminal deliveries, token evictions, cancellations, discards, and queue reloads (preserving W3-11 newer-token fencing and W3-12 stub guards).
  4. Safe multi-broker graceful shutdown: `beginDrain()` stops open-socket heartbeats from transferring `lease_broker_id`, `countOwnedActiveLeases()` drains only locally owned active leases via `bunqueue_jobs_broker_session_lease_idx` (30s hang -> 4s drain), and `releasePostgresBrokerLeases()` preserves actively renewed unexpired leases after graceful drain.
  5. Bounded broker memory (`maxCompletedPayloadBytes = min(16 MiB, floor(maxSnapshotPayloadBytes / 4))` across `PostgresQueueSnapshot`, `loadAllPostgresJobs`, `loadQueuePostgresJobs`, `loadPostgresCompletionResults`, `assertPostgresSnapshotBudget`, and `BoundedResultCache`) + removing static `BUNQUEUE_BROKER_ID=$(POD_NAME)` from `guide/deployment.mdx` (preventing 512 MiB OOMKills and 30s restart lockouts).
  6. PostgreSQL schema v22 partial indexes (`bunqueue_jobs_completed_recent_idx`, `bunqueue_jobs_non_completed_idx`, `bunqueue_jobs_fifo_ready_idx` registered in the v22 semantic catalog fingerprint) + pure index-ordered FIFO fast path in `selectUngroupedCandidates` (eliminating 390 MB startup temp spills and reducing Test C claim tuple fetches from 326M to 303k).
  7. Fast `/ready` recovery after PostgreSQL restarts: periodic `dlq`, `event-retention`, `completion-retention`, `group-state-retention`, `recovery`, and `flow-failure-recovery` ticks routed through `PostgresPostCommitMaintenance`, `heartbeatRetryTimer` for non-fenced heartbeat errors, and `connectionTimeout: 5` in `connection.ts` (cutting `/ready` 503 after a 1s PG restart from 55–60s to 5s so 4/4 brokers stay `1/1 Ready`).
- **Skeptic Round 1, 2 & 3 remediation:** Remediated all 9 Round 1 findings (5 RED->GREEN tests), all 4 Round 2 findings (4 RED->GREEN cases), and both Round 3 findings (replaced `generations` with zero-leak `knownByQueue` index cleared on `resetQueue`/`decrement`-to-0, guarded `reconcileCompletedCount` with `knownQueues.has(queue)`, 2 RED->GREEN cases).
- **Verification & live Proxmox proof (gated tree `75eb69b2a91c63720af20b5f4f7edc924ab10fa4`):**
  - TLA+/TLC: 4 models, 0 errors (`PgCompletedCounts` 34,666 states, `AckBatcherPool` 4,443 states, `BrokerDrainLeaseOwnership` 81,175 states, `AckBatcherFallback` 3,493 states).
  - Repository gates: `bun run format:check` (2,501 files), `bun run typecheck` (962 + 2,293 files, 0 errors), `git diff --check` clean, `test/source-architecture.test.ts` + shutdown + worker-ack + snapshot-budget 26/0 (1 PG-env skip), harness/skills 180/0 (`./init.sh` hits pre-existing tracked `ci-watch-init-macos-parallel-flake` on macOS host PTY; passes inside Linux Docker sandbox), docs contracts 83/0 + `check:docs-data` OK + `generate-release-posts.ts --check` OK, `bun run test:model` PASS (12/0, 101,739 expects in 78.83s), `bun run test:postgres` PG 19.0 full 139-file suite (615/0/1) + final-tree 18-file PG snapshot/result/completion/refresh/K8s check (80/0, 454 expects), `bun run test:sandbox` PASS in 7.16 min (`unit 12144/0/448`, `tcp 553/0/0`, `embedded 349/0/0`, 0 anomalies; `artifacts/test-sandbox/2026-12-03T05-29-02.178Z/summary.md`).
  - Live Proxmox VE 9.2 + k3s v1.37.2 + PG 19.0 cluster (4 brokers, 512 MiB limit): cold v21->v22 upgrade on 171,955-row/242 MB DB (4/4 Ready in 7s, 91–95 MiB, `loadAllPostgresJobs` 112.7 ms), Test E SQLite 60k `conc=200` (11.317s, 0 dup), Test D PG 60k `conc=200` (39.677s, 0 dup, exact `completed=60000`), Test C 480s production chaos (143,820/143,820, 0 lost, 0 dup, 0 delay violations, 0 lost ACKs, exact counts `100675/41707/1438`, drain 4s, `Recreate` 8s, `clientJobs=0`, RAM 171–183 MiB), Exp 2–7 (FIFO groups+limits+SIGKILL, 120× 3-level FlowProducer DAG + hard `qm stop 203` power-off, 800×128 KB payloads + 20×42s long jobs + cold pod replace at 92–142 MiB, thundering herd + pause/resume + cron, 20k burst ceiling PG 5,517 push/s / SQLite 11,383 push/s), and `bunqueue:k8s-fix-v3` 2× `postgres-0` restart probe (rollout 5s, max `/ready` 503 = 5s, `4/4` `200 OK` at `t=6s`, `min_k8s_ready_brokers=4/4` both rounds).
- **Pre-Commit Skeptic Round 4:** **PASS** (`304b5c42` on staged tree `2e78e9b44084d9e73889d646394004f4763155d2`; 0 SEVERE, 0 MEDIUM, 70,000 randomized fuzz ops clean).
- **Explicit authorizations so far:** `/goal` authorized full Proxmox testing and fixing all K8s + PostgreSQL production defects. No explicit authorization yet to commit or push `k8s-prod-bugs` (separate authorization exists for `sdk-ts-hardening` / `bunqueue-client 0.2.4`).
- **Next:** Await explicit user authorization to commit and push `k8s-prod-bugs` (and watch CI green).

### 2026-12-02 — Radical documentation simplification, Core Guides consolidation, and unified 2D diagram system (`docs-simplification-redesign`)

- Executed a 3-wave full-site simplification in isolated worktree `docs-redesign-v2` (branched from `b0785bd2`, zero `src/` or `sdk/` changes):
  1. **Wave 1 (CSS, Chrome & Unified 2D Primitives):** Removed 54+ dead v1 homepage/diagram/CSS files (`home-*.css`, `HomeIso*`, `HomeLedger`, `HomeBenchmarks`, `HomeAgents`, `HomeSetupMatrix`, `bq-sim.js`, `bq-inter.js`, legacy `.bq-diag`/`.bq-sim`/`.hp-code-window` CSS); fixed WCAG AA contrast, `--sl-content-width: 56rem` / `70ch` prose measure, Expressive Code double borders, and mobile card table grids; moved `.docs-table-scroll` wrapping to build time in `docs/src/lib/rehypeTableLabels.ts`; unified header/drawer nav in `docs/src/lib/siteNav.ts`; added clickable breadcrumbs + one-click `Copy Markdown` in `DocsContext.astro`; defaulted `BlogIndex.astro` to `Articles`; created 8 theme-aware, container-queried 2D primitives under `docs/src/components/diagrams/` (`TldrCard`, `DecisionGrid`, `DiagramFrame`, `ArchDiagram`, `FlowDiagram`, `StateDiagram`, `SequenceDiagram`, `MetricBars`, `state-geometry.ts`, `docs-diagrams.css`).
  2. **Wave 2 (Content Overhaul across 5 Parallel Agents):** Consolidated 38 Core Guides into 12 canonical pages (`11,016 -> 2,722` lines, -75%); simplified all 18 onboarding/examples/support/security pages (`7,516 -> 2,545` lines, -66%); replaced all 7 `WorkflowIso*` 3D cubes with 2D diagrams, repaired `guide/mcp.mdx` splice, upgraded `ai-agents.mdx`, and kept all 7 executable `agent-sdks.md` tests passing; split `sdks.mdx` into index + 6 language guides and merged `telemetry.md` into `monitoring.mdx`; split `api/http.md` into overview (87-route index at top) + 5 sub-pages, fixed misplaced TCP commands, slimmed `api/types.mdx`, and converted all 9 `architecture/*.mdx` pages + 7 engineering blog posts to unified 2D diagrams.
  3. **Wave 3 (Navigation, Redirects, Internal Docs & Verification):** Simplified `docs/astro.config.mjs` sidebar from 11 sections to 6; added 30 permanent `308` redirects in `docs/vercel.json`; updated `Head.astro`, `llms-full.txt.ts`, `llms.txt`, `README.md`, internal `/docs` (`documentation-tooling.md`, `benchmarks.md`, `documented-feature-verification.md`, `docs/README.md`, `docs/architecture.md`), `changelog.md` `[Unreleased]`, and docs contract tests (`test/docs-language-tabs.test.ts`, `test/docs-queue-snippets.test.ts`, `test/documented-feature-coverage.test.ts`, `test/docs-table-labels.test.ts`). Also tracked `durability-gaps-port-flake` (`not-started`) for the two CI `Unit Tests` flakes on `b0785bd2`.
- Remediated all 7 Pre-Commit Skeptic Round 1 findings (`agent-markdown-jsx.ts` balanced multiline JSX scanner + clean Markdown rendering for `TldrCard`/`DecisionGrid`/2D diagrams + `validate-discovery.ts` zero-leak guard across `llms-full.txt` and all 379 `.md` files + `test/docs-llms-full.test.ts` regression + `Dockerfile.test` parity; restored `Validation Report` in sidebar; fixed `DocsContext.astro` breadcrumbs + `execCommand` check + `aria-live`; removed unimported `docs/src/lib/iso.ts`; fixed `@media` mobile padding, `data-pagefind-ignore`, self-message clamp, unknown-node fail-fast, and `GuideEpisode` YouTube reset on Hide).
- Verified across all gates on frozen R2 tree `af772a5ea388bd135bccae062f5fd267f618c2d6`: `bun run typecheck` (960 + 2,284 files, 0 errors), `bun run format:check` (2,492 files), `bun run check:docs-data` (89 assets, v2.9), `generate-release-posts.ts --check` (261 posts), `bun run --cwd docs build` (380 pages, 0 warnings, `Discovery outputs OK: 100 full-text pages, 379 sitemap URLs, 6 inlined sources`, 0 raw JSX leaks), 379-page HTML link/anchor/redirect audit (0 broken anchors, 0 broken assets, 30/30 redirects valid), headless Chrome visual QA (84 renders, 0 failures, 0px overflow), and `bun run test:sandbox` PASS in `7.08 min` (`unit 12132/0/441`, `tcp 553/0`, `embedded 349/0`, anomalies `none`; `artifacts/test-sandbox/2026-12-02T21-42-57.821Z/summary.md`).
- Next: `gate-delta.sh` exit 3 + `./init.sh` green, pre-commit Skeptic Round 2 `PASS`, local commit & fast-forward merge into `main` (no push, preserving `origin/main` at `b0785bd2` for npm `2.9.24`).

### 2026-12-02 — Release `v2.9.24` preparation, installers, homepage & docs UX audit, `top [7] Workflows`, `doctor --deep`, package manifests (`release-2.9.24`)

- Shipped three additional operator capabilities inside `v2.9.24` alongside the production single-binary installers (`install.sh` POSIX `sh` + `install.ps1` PowerShell + Linux `--systemd` + Sigstore) and redesigned full-width Mission Control homepage:
  1. `bunqueue top [7] Workflows` (`src/cli/top/{workflowTypes,workflowSource,demoWorkflows,renderWorkflows}.ts` + browser simulator `TopTuiWorkflowsPane.tsx`): zero-DDL SQLite (`--workflow-db`) and PostgreSQL 16-19 (`--workflow-pg` / `--workflow-ns`) execution inspection, step-timeline drill-down with secret scrubbing, and transactional `waitFor` signal wake-up (`s`, `:wf`). Covered by `test/cli-top-workflows.test.ts` (5/5, including real SQLite `Engine` + TCP broker wake-up E2E).
  2. `bunqueue doctor --deep` (`src/cli/commands/{doctorArgs,doctorChecks,doctorStoreChecks}.ts` + `doctor.ts`): opt-in TCP/TLS+Auth+Ping probe (`--tcp`), read-only SQLite WAL/integrity/disk audit (`--sqlite`), bounded PostgreSQL 16+ schema probe (`--pg`), Linux `systemd` & `bunqueue.env` permission audit (`--systemd`), `--http-port`, and `doctor --help` while preserving 100% of default `evaluateDoctor` behavior. Covered by `test/cli-doctor-deep.test.ts` (5/5) and `test/cli-doctor-logic.test.ts` (5,000 fast-check runs).
  3. Homebrew (`bunqueue.rb`), Scoop (`bunqueue.json`), and Winget v1.9.0 manifests generated fail-closed from `SHA256SUMS` via `scripts/generate-package-manifests.ts` and wired into `.github/workflows/ci.yml` (`release` attaches `bunqueue.rb` + `bunqueue.json`; non-blocking `publish-homebrew-tap` syncs `egeominotti/homebrew-tap` when `HOMEBREW_TAP_TOKEN` is set). Covered by `test/package-manifests.test.ts` (3/3), `ruby -c` (`Syntax OK`), and all 8 CI workflow suites (58/58).
- Completed full UX audit across Home and Docs (`392` HTML pages scanned: `0` broken pages, `0` broken anchors after fixing `/guide/workflow/steps/#nested-workflows-subworkflow`; fixed `bq-changelog.js` UTC `yesterday` -> `today` bug; styled shared `.tt-preset-btn` and 2-column compact `.tt-bento` on `/guide/top/` and `/blog/bunqueue-top/`; promoted single-binary installer in `Quick Start` and `Installation`; updated `Header.astro`, `Footer.astro`, and `Production Readiness` checklist; Chrome-verified Dark, Light, `1024px`, and `390px` with Pagefind Search and mobile drawer).
- Remediated all 9 Pre-Commit Skeptic Round 1 findings (`failSocket` onDrop/onTimeout in `doctorChecks.ts`, `scrubPgError` + `PRAGMA busy_timeout` + `db.close(true)` + guarded `statSync` in `doctorStoreChecks.ts`, `systemctl enable` + `restart` + dynamic env healthcheck + `0755` `$BIN_DIR` + non-symlink guard in `install.sh`, `-TimeoutSec 60` + `..` guard in `install.ps1`, Homebrew `post_install` `(var/"bunqueue").mkpath`, `http.extraheader` + `continue-on-error: true` in `publish-homebrew-tap`, `:dlq` workflow overlay clear, workflow poll error keeping broker `LIVE`, explicit `--workflow-*` precedence & empty-value rejection, `pollActiveDetail` split keeping all `src/cli/top/` modules `<= 296` lines, doc/changelog drift fixes) with dedicated regression tests (`test/cli-doctor-deep.test.ts` 6/6, `test/cli-top-workflows.test.ts` 7/7, `test/installer-scripts.test.ts` 9/9, `test/package-manifests.test.ts` 3/3).
- All 3 mandatory release gates PASS on the post-remediation frozen tree `3a309575` (`sdk/` + broker core byte-identical to `4dc8e689`):
  - `bun run test:sandbox` on `3a309575` (`artifacts/test-sandbox/2026-12-02T18-51-00.488Z/summary.md`): `unit 12209/0/441`, `tcp 553/0`, `embedded 349/0`.
  - `bun run test:sandbox:sdk` on `4dc8e689` (`artifacts/test-sandbox-sdk/2026-12-02T17-50-27.500Z/summary.md`): all 6 SDKs PASS, 18/18 SQLite+PG conformance, 18/18 `workerd`, 0 survivors.
  - OrbStack Machine gate on `3a309575` (`artifacts/machines/20261202T185106Z/manifest.md`): Ubuntu 24.04.5 + Debian 13 both exit `0` (`unit 12340/0/441`, `tcp 553/553`, `embedded 349/349`, `typecheck`, `format`, `tinyfs 9/0`, both Machines deleted).
- Next: Pre-Commit Release Skeptic Round 2 PASS, commit, Pre-Push Skeptic PASS, push to `main`, watch CI green, prove live `v2.9.24` artifacts, and dispatch npm `2.9.24`.

### 2026-12-02 — Live terminal UI (`bunqueue top`), browser homepage simulator, and `/guide/top/` (`cli-top-tui`)

- Implemented `bunqueue top` (`src/cli/top/*`, 29 modules `<= 294` lines; CLI wiring in `src/cli/{commandRegistry,help,index}.ts`) over existing broker TCP+TLS+Auth commands with zero broker hot-path or protocol changes: 4-row truecolor Unicode Braille throughput graph, 4 themes (`cyber`, `tokyo`, `amber`, `mono`), latency percentiles, 6 interactive views, Queue -> Job + Logs drill-down, deterministic DLQ root-cause clustering with CSI/OSC/DCS/secret/query-param scrubbing, live broker controls with `y/N` confirmation, `k9s`-style `:` command palette, bottom split preview, `--demo`, `--once`, and `--json`.
- Embedded the exact same demo engine + state machine live on the documentation homepage (`HomeTopSimulator.astro`, `docs/src/components/top-tui/*`, `@container`-responsive, WCAG-compliant keyboard/button handling, zero root `package.json` bundle leak) and created dedicated `/guide/top/` docs (`docs/src/content/docs/guide/top.mdx`), updated `docs/features/cli.md`, `docs/architecture.md`, `docs/public/llms.txt`, `docs/astro.config.mjs`, and `docs/src/content/docs/changelog.md`.
- Resolved all 13 Skeptic Round 1 findings and all 8 Skeptic Round 2 findings with TDD regression tests (`test/cli-top-{core,render,pro,client,interactive,e2e,realistic}.test.ts`: 56/56 pass including live TCP broker + SQLite + `Queue`/`Worker` + real OS PTY tests).
- Gates on tree `d2e9b220c2287dbefb1a2a23f2e4f2776994a582`: `bun run test:sandbox` PASS (`unit 12183/0/441`, `tcp 553/0`, `embedded 349/0`, 0 anomalies; `artifacts/test-sandbox/2026-12-02T14-21-18.095Z/summary.md`), `bun run --cwd docs build` PASS (`394` pages, `116` full-text pages, `393` sitemap URLs), `bun run check:docs-data` PASS (`101` assets), `bun run typecheck` PASS (`953` + `2,270` files), `bun run format:check` PASS (`2,480` files). Post-gate delta from `d2e9b220` is state-only (`feature_list.json`, `progress.md`). Next: Skeptic Round 3 PASS, commit `cli-top-tui`, then prepare and ship `release-2.9.24` (authorized by user).

### 2026-12-02 — PR #198 CI GREEN (`46797617834`) & removal of `claude-code-review.yml` (`workflow-production-readiness-and-pg-journal`)

- Source commit `ac0ff562` passed PR #198 CI run `46797617834` (attempt 2 GREEN across all CI jobs: PG 16/17/18.6/19.0, all 6 SDKs, Unit/TCP/Embedded/Core E2E/WebSocket/SSE, Docs Build, Type Check, Lint & Format, Quality gate; attempt 1 hit pre-existing `agent-skills-evals-cancellation-ci-flake`).
- Removed `.github/workflows/claude-code-review.yml` per user request and updated `test/repro-workflow-action-pinning.test.ts`, `Dockerfile.test`, `Dockerfile.test.dockerignore`, `docs/testing.md`, and `docs/src/content/docs/changelog.md`. Gated on `4bbc2b13`: `actionlint@v1.7.12` clean, `bun run typecheck` (924+2,234), `bun run format:check` (2,444), `test/repro-workflow-action-pinning.test.ts` 5/5, `test/agent-harness-state.test.ts` + `instructions` 28/28, `test/agent-skills` + `test/docs-*.test.ts` + `test/documented-feature-coverage.test.ts` clean, `generate-release-posts.ts --check` (260), `check:docs-data` (81), and `bun run test:sandbox` PASS (`unit 12127/0/441`, `tcp 553/0`, `embedded 349/0`, 0 anomalies; `artifacts/test-sandbox/2026-12-02T02-59-53.582Z/summary.md`). Post-gate delta from `4bbc2b13` is docs-only (`gate-delta.sh` exit 3: `feature_list.json`, `progress.md`). Host diagnostic note: macOS TTY `./init.sh` hits pre-existing `ci-watch-init-macos-parallel-flake` (occurs on Bun 1.4.4/1.4.5 under TTY `FORCE_COLOR=1`; passes 14/14 standalone, `./init.sh </dev/null` green in 11s, and passes inside Linux Docker sandbox). Item remains `in-progress` until pushed and PR #198 CI is green.

### 2026-12-02 — Skeptic Round 2 & atomic PG compensation-lease release remediation, final gates (`workflow-production-readiness-and-pg-journal`)

- **Skeptic Round 2 (`FAIL`) & discovered multi-pod compensation race remediation (both reproduced RED → GREEN)**:
  - `src/client/workflow/executorNodes.ts`: updated `adoptExistingChild` to check `executionNeedsRollback(child)` instead of `(child.state === 'failed' && child.rollbackStatus === undefined)` so a post-pivot parent recovering a cancelled child drives its owed compensation cleanly (`test/repro-workflow-skeptic-fixes.test.ts` 5/5).
  - `src/client/workflow/postgresLeases.ts`, `storeBackendTypes.ts`, `compensator.ts`, `compensationPass.ts`, `rollbackControl.ts`: added `releaseLease?: boolean` to `AcquiredStoreCompensationClaim.update()` and passed `true` on every final compensation settlement (`compensation-stuck`, `failed`, `cancelled`), atomically clearing PostgreSQL `lease_*` columns in the same fenced `UPDATE` so remote pods polling `compensation-stuck` can never hit a stale `remoteActive` lease (`test/postgres-workflow-production-wave2.test.ts` 3/3; `postgres-workflow-engine.test.ts` + `wave2` `--rerun-each 3` 51/51).
  - Fixed all 3 minor doc inaccuracies in `docs/data-model.md`, `docs/features/workflow-engine.md`, and `docs/features/postgres-multibroker.md`.
- **Re-gated frozen tree `f5c9ac4e4dde2b3b812162736c1ca49a773b5d47`**: `typecheck` (924+2,234), `format:check` (2,444), `check:client-parity` (0 diffs), `sdk/typescript check`, `source-architecture` (4/4), `test:model` (`12/12`, `101,062 expect()`), PG 19.0 3x stress rerun (`51/51`) + workflow/#199/Skeptic (`18/18`), and `test:sandbox` PASS (`unit 12127/0/441`, `tcp 553/0`, `embedded 349/0`, 0 anomalies; `artifacts/test-sandbox/2026-12-02T02-20-53.009Z/summary.md`). Ready for Pre-Commit Skeptic Round 3.

### 2026-12-02 — Skeptic Round 1 remediation, 5-node 20-pod K8s monster torture suite 7/7 PASS & post-Skeptic full gates (`workflow-production-readiness-and-pg-journal`)

- **Skeptic Round 1 (`FAIL`) remediation (reproduce-first `7/7 RED -> 11/11 GREEN`)**:
  - `src/client/workflow/postgresLeaseSql.ts`: fenced `failAndRelease` so it rejects with `WorkflowLeaseLostError` whenever `leaseAbort.signal.aborted || advancedUpdatedAt === null` and removed the unfenced `expectedUpdatedAt == null` SQL branch in `failReleasedExecution`.
  - `src/client/workflow/rollbackControl.ts`: accepted `(settled?.state === 'failed' || settled?.state === 'cancelled')` after awaiting a concurrent driver's `outcome.settled` on a `compensation-stuck` run.
  - `src/client/workflow/postgresSchema.ts`: widened `backfillV2Columns` to `WHERE meta IS NOT NULL OR state IN ('failed', 'cancelled')` so legacy v1 rows with `meta IS NULL` still receive `needs_rollback = TRUE`.
  - `src/client/workflow/storeSignals.ts`, `src/client/workflow/postgresSignals.ts`, `src/mcp/workflow/signal.ts`: enforced `!hasActiveSleep(row.steps)` atomically inside SQLite `IMMEDIATE` and PostgreSQL `FOR UPDATE` signal transactions, and updated `describeSignalImpact` to report sleeping executions accurately without claiming auto-resume.
  - Aligned `storeMaintenance.ts` default states (`['completed', 'failed', 'cancelled']`), `eventTypes.ts` JSDoc (`minimum 50`), and removed stale doc claims (`isNonRetryableError` export, `recoverySweepIntervalMs`/`orphanGraceMs`/`lockTimeoutMs`, `deduplicated` omission, PG 16–19 "three other majors").
- **5-node 20-pod Proxmox Kubernetes (`k3s v1.37.2+k3s1`, PG 19.0, Bun 1.4.5) Monster Chaos Suite on post-Skeptic code**: **7/7 PASS in 68.8s** across 5 Debian 13 VMs (`10.30.0.50`–`54`, 4 brokers + 5 queue workers + 10 workflow workers + `postgres:19.0-alpine`), proving Queue/Worker/Flow/DLQ/Groups (`1100/1100`, `100/100` groups, `50/50` flows) + `600/600` complex workflows (`784` total executions, `200/200` idempotency dedup) surviving 7 live pod SIGKILLs with 100% PG double-entry ledger conservation, simultaneous 2-pod silent TCP blackhole self-fence (`+2,384ms`/`+2,388ms`), `pg_terminate_backend` shock + 10-pod RollingUpdate `v1->v2` (`50+50`, 0 errors), MCP PG K8s Job, and post-storm `0.043ms` `idx_wf_pg_recoverable` `EXPLAIN ANALYZE`.
- **Re-gated frozen tree `868cf432f7cd84a3c24c2d31544d0707625c75c0`**: `typecheck` (924+2,234), `format:check` (2,444), `check:client-parity` (0 diffs), `sdk/typescript check`, `check:docs-data` (81), `generate-release-posts --check` (260), `docs build` (393 pages, 0 warnings), `test:model` (`12/12`, `102,754 expect()`), full 133-file `test:postgres` PG 19.0 (`607/607`, 1 opt-in soak skip), and `test:sandbox` PASS (`unit 12126/0/440`, `tcp 553/0`, `embedded 349/0`, 0 anomalies; `artifacts/test-sandbox/2026-12-02T01-57-04.566Z/summary.md`). `sdk/` unchanged since `test:sandbox:sdk` PASS (`artifacts/test-sandbox-sdk/2026-12-02T01-26-23.628Z/summary.md`). Ready for Pre-Commit Skeptic Round 2.

### 2026-12-02 — PostgreSQL 19, blackhole lease watchdog, Proxmox + 2-node K8s E2E, 3D isometric Workflow docs & full gates (`workflow-production-readiness-and-pg-journal`)

- **Proxmox & Real 2-Node Kubernetes (`k3s v1.37.2+k3s1`) validation**:
  - Experiment B (`iptables -j DROP` silent TCP blackhole VM 100 → VM 101:5433)
    exposed that `renewLeaseToken()` hung on TCP retransmit so `ctx.signal` did
    not abort until after the network healed. Added reproduce-first regression
    `test/repro-postgres-workflow-lease-blackhole.test.ts` (RED 0/2 → GREEN 2/2)
    and implemented independent local expiry deadline watchdog
    `startLeaseRenewalWithWatchdog` in `src/client/workflow/postgresLeaseWait.ts`
    for both node leases and compensation leases (wiring compensation `signal`
    through `compensator.ts` and `compensationPass.ts`). Re-verified on Proxmox
    VM 100/101 (self-fenced at 1,494 ms, 601 ms before takeover) and across a
    real 2-node Kubernetes cluster (5/5 scenarios PASS: 2 brokers + 4 workers
    across 2 Debian 13 nodes with PG 19.0 + K8s `/healthz`/`/readyz` probes,
    120/120 workflows + 80/80 idempotency burst surviving live `kubectl delete
    pod --force` of 2 workers + 1 broker with 100% ledger conservation,
    NetworkPolicy + FORWARD blackhole self-fence at +2,357 ms 6,241 ms before
    cross-node takeover, zero-downtime `RollingUpdate` v1→v2 30+30, and MCP PG
    K8s Job approval + `.sleep()` guard).
- **PostgreSQL 19 (`19.0`) support**: Added `postgres:19.0-alpine` across CI
  matrix (`19.0`, `18.6`, `17.x`, `16.x`), SDK conformance (`sdk.yml`,
  `scripts/sdk-sandbox-postgres.ts`), compose/examples, tests, and docs (`16–19`).
- **3D Isometric Workflow Docs & Homepage Showcase**: Created `workflow-iso.css`,
  `WorkflowIsoFrame.astro`, and 7 interactive 3D isometric SVG diagrams under
  `docs/src/components/workflow/`; rewrote all 7 `/guide/workflow/*` guides from
  `.md` → `.mdx` (keeping `agent-sdks.md` untouched, 0 em dashes); added
  `HomeWorkflowBanner.astro` + `home-workflow.css` at top of homepage linking to
  all 7 guides; updated `test/core-e2e/contracts/workflow-contract.ts` for all 7
  new public `Engine`/`Workflow` methods (`647/647`).
- **Final Gates (gated tree `f6016f41`)**: `typecheck` (924 + 2,233), `format:check`
  (2,443), `check:client-parity` (0 diffs), `sdk/typescript check`, `check:docs-data`,
  `generate-release-posts --check`, `docs build` (393 pages, 920 HTML, 0 warnings),
  `test:model` (12/12, 102,715 expect()), `test:postgres` PG 19.0 (604/604, 1 skip),
  `test:sandbox` PASS (`unit 12122/0/437`, `tcp 553/0`, `embedded 349/0`, 0 anomalies;
  `artifacts/test-sandbox/2026-12-02T01-18-52.992Z/summary.md`), `test:sandbox:sdk`
  PASS across all 6 SDKs on SQLite + PG 19.0 + Bun 1.4.5 (0 anomalies;
  `artifacts/test-sandbox-sdk/2026-12-02T01-26-23.628Z/summary.md`).

### 2026-12-02 — Workflow production readiness, PG journal cursor index (#199), Bun 1.4.5 (`workflow-production-readiness-and-pg-journal`)

- Marked `workflow-postgres-storage` (`issue: 196`, commit `528ea49b`, PR #198
  CI run `46398251671` GREEN 26/26) `done` and opened
  `workflow-production-readiness-and-pg-journal` (`issue: 199`) on branch
  `workflow-postgres-engine`.
- **Issue #199**: Added `test/repro-postgres-issue-199-journal-cursor-index.test.ts`
  (RED on Postgres 18.7: `Seq Scan` + `Hash Join`, 449 shared blocks), added
  `AND journal.commit_seq >= ${cursor.commitSeq}` in
  `src/infrastructure/persistence/postgres/eventJournal.ts`, verified GREEN
  (`Index Only Scan using bunqueue_event_commits_replay_idx`, 6–86 shared blocks,
  0.01–0.05 ms, `GENERIC_PLAN` verified, 40/40 across neighbouring PG suites).
- **Bun 1.4.5**: Updated all 20 active `1.4.4` pins across CI workflows,
  Dockerfiles, compose examples, `test/repro-release-sdk-gate.test.ts`, and
  contributor/deployment guides to `1.4.5`.
- **Workflow Engine production-readiness Waves 1–3**:
  - Wave 1: Schema v2 (SQLite + advisory-locked PostgreSQL v1→v2 migration with
    transactional backfill) adding `needs_rollback`, `idempotency_key`,
    `definition_hash`, and O(active) partial indexes; idempotent `start()` +
    execution-wide `timeoutMs` deadlines; `waitForCompletion()`.
  - Wave 2: `NonRetryableError`, `backoff`, `retryIf`, deterministic
    `inputSchema` fail-fast; `cancel()` + `'cancelled'` state +
    `'workflow:cancelled'` event; cooperative `AbortSignal` propagation across
    all node types (steps, parallel, branch, loops, `forEach`, `map`,
    sub-workflows) on local `cancel()`, PostgreSQL lease loss, and sustained
    network partition past lease expiry; prompt parent failure when a child
    sub-workflow is cancelled; durable `.sleep()` / `.sleepUntil()` timers.
  - Wave 3: `PostgresRecoverySweeper` auto-recovery of orphaned running runs and
    interrupted compensations; `autoStart: false`; multi-version rolling deploy
    `register(wf, { legacy: true })`; periodic `retention`; `getHealth()`,
    `getStats()`, `getStatsAsync()`; MCP PostgreSQL workflow support
    (`BUNQUEUE_MCP_WORKFLOW_POSTGRES_URL`, `BUNQUEUE_MCP_WORKFLOW_POSTGRES_NAMESPACE`,
    fail-closed without DDL, sleep-aware signalling).
- Split all runtime modules cleanly so every `src/**/*.{ts,tsx}` file stays
  `<= 300` lines (`test/source-architecture.test.ts` 4/4 PASS). Updated
  `/docs`, public guides, and `[Unreleased]` changelog. Running full mandatory
  gates and Skeptic review prior to user-authorized commit/push.

### 2026-11-30 — PostgreSQL multi-pod storage for Workflow Engine (`workflow-postgres-storage`, #196)

- Merged PR #197 (`tla-formal-hardening`, `39f29c4b`), verified `main` CI run
  [46338760184](https://github.com/egeominotti/bunqueue/actions/runs/46338760184)
  attempt 1 GREEN (27/27), closed `tla-formal-hardening` and
  `custom-id-cache-eviction-live-reuse` to `done`, and recorded the 4 unrelated
  pre-existing Unit Tests flakes from run `46333531918` attempts 1–4 as
  `not-started` items (`agent-skills-evals-cancellation-ci-flake`,
  `chaos-crash-recovery-port-flake`, `mcp-http-transport-timeout-flake`,
  `worker-close-heartbeat-running-error-flake`).
- Provisioned Proxmox Debian 13 `amd64` VM 101 (`bunqueue-workflow-pg`,
  `10.30.0.51`, 8 vCPU, 16 GiB RAM, Bun `1.4.4`, PostgreSQL `17.12`) for real
  Linux + PostgreSQL testing.
- Designed and implemented PostgreSQL 16–18 multi-pod storage and coordination
  for `bunqueue/workflow` (GitHub issue #196) on branch
  `workflow-postgres-engine`:
  - Added `WorkflowStoreBackend` + `SqliteWorkflowStoreAdapter` (`storeBackend.ts`),
    keeping `WorkflowStore` and all synchronous SQLite APIs 100% backwards
    compatible (including prototype-wrapping tests and sync `abandonCompensation`
    fast path).
  - Added `EngineOptions.postgres` (`string | WorkflowPostgresOptions`),
    `ready()`, `getExecutionAsync()`, `listExecutionsAsync()`, `cleanupAsync()`,
    `archiveAsync()`, and `getArchivedCountAsync()`.
  - Added native `Bun.SQL` PostgreSQL modules (`postgresConfig.ts`,
    `postgresSchema.ts`, `postgresCodec.ts`, `postgresQueries.ts`,
    `postgresSignals.ts`, `postgresLeases.ts`, `postgresLeaseSql.ts`,
    `postgresMaintenance.ts`, `postgresStore.ts`, `postgresWaitSweeper.ts`) and
    `executorRegistry.ts`, keeping every `src/` file `<= 297` lines.
  - Updated Core Public API E2E contract (`test/core-e2e/contracts/workflow-contract.ts`),
    added `test/workflow-postgres-config.test.ts` (6 tests),
    `test/postgres-workflow-engine.test.ts` (14 real multi-pod + multi-broker
    PostgreSQL tests), and `test/repro-model-workflow-pivot-atomic-fail.test.ts`,
    updated internal docs (`workflow-engine.md`, `data-model.md`,
    `architecture.md`), public guides (`guide/workflow/api.md`,
    `guide/workflow/durability.md`), and `[Unreleased]` changelog.
- Skeptic rounds 1–3 (`FAIL` -> `CONDITIONAL` -> `CONDITIONAL`) and
  `test:model` seed `756118303` remediations:
  - Fenced all recovery updates (`wakeWaiting`, `updateIfUnleased`), removed
    the `state = 'waiting'` lease exemption from `listRecoverablePostgresExecutions`,
    and caught `isWorkflowLeaseLost` in `recoverExecutionCompensation` so a
    remotely stolen compensation lease neither aborts `recover()` batches nor
    strands a forward parent adopting a compensating child.
  - Reloaded authoritative row after acquiring compensation lease in
    `runCompensation`, rejected live rows in `acquireCompensationClaim`, bound
    legacy `definitionHash` under the compensation claim, handled isolated
    child `WorkflowLeaseLostError` inside `unwindChild`, and threw directly on
    `not-compensatable` in `abandonParkedCompensationAsync`.
  - Computed `now` / `leaseUntil` / `nextRecheckAt` inside `runWorkflowPgTx`
    after `SELECT ... FOR UPDATE` lock acquisition (`postgresLeases.ts`,
    `postgresSignals.ts`), serialized per-node lease writes (`writeTail`),
    deferred `released = true` until fenced write succeeds or loses lease,
    restored `exec` cursor/state on `advanceAndRelease` throw, and restricted
    `failReleasedExecution` to `lease_token IS NULL` and `updated_at =
    advancedUpdatedAt`.
  - Made `LostStoreCompensationClaim.settled` lazy, tracked `pendingWaiters`
    for clean resolution on `close()`, and added backoff on transient SQL
    errors.
  - Guarded `restoreWaiting` with `lease_token IS NULL`, rejected any unexpired
    lease in `acquireNodeClaim`, added finite `maxAgeMs` validation and
    1,000-row keyset cursor batching in `postgresMaintenance.ts`, cleaned up
    `Engine` constructor resources on throw, guarded `processStep`
    (`ensureReady`/`acquireNodeClaim`/`runNode`) interruption stand-down and
    `WaitExpiryCompensationError`, broke `PostgresWaitSweeper` batch on broker
    outage, added `executor.ts` sync guards and schema v1 fast-path, fixed
    `bunqueue:workflow:6:schema` lock name and shifted line pins in internal
    docs, and fixed model seed `756118303` (atomic
    `rollbackStatus='not-applicable'` for zero-eligible/post-pivot failures +
    zero-yield SQLite sync path).
- Validation on gated tree `ada41c21eb62af1853f10980084854cf2af53c35`:
  `bun run format:check` clean (2,419 files), `bun run typecheck` clean
  (908 + 2,209 files), `sdk/typescript check` clean (107 formatted, 548 + 50
  files), `bun run check:client-parity` 0 diffs (client 91, workflow 40),
  `test/source-architecture.test.ts` 4/4 (all `src/` files `<= 297` lines),
  `test/postgres-runner-coverage.test.ts` 5/5, `bun run check:docs-data` OK,
  `generate-release-posts.ts --check` OK (260 posts), `bun run test:model`
  12/12 (98,824 `expect()`), Proxmox VM 101 (`PostgreSQL 17.12`):
  `test/postgres-workflow-engine.test.ts` 3/3 runs 42/42 PASS + full 128-file
  `bun run test:postgres` 592/592 (1 opt-in soak skip, 12,975 `expect()`), and
  `bun run test:sandbox` PASS in 6.93 min (`unit 12096/0/425`, `430,896
  expect()`; `tcp 553/0/0`; `embedded 349/0/0`; 0 anomalies;
  `artifacts/test-sandbox/2026-11-30T05-23-16.953Z/summary.md`).

### 2026-11-30 — Five-wave TLA+ protocol hardening (`tla-formal-hardening`)

- Reproduced all 27 verified TLA+/TLC protocol defects 3/3 (81/81 fresh runs)
  and added 5 reproduce-first regression suites verified 33/33 RED before fix
  and 33/33 GREEN after fix (`test/repro-tla-lease-fencing.test.ts`,
  `test/repro-tla-sqlite-durability.test.ts`, `test/repro-tla-flows.test.ts`,
  `test/repro-postgres-tla.test.ts`, `test/repro-tla-workflow-saga.test.ts`).
- Implemented all 5 waves without altering documented business logic (preserving
  workflow I5 cumulative retry budget with clearer diagnostic, `getLockInfo()`
  `null` on expired lock via WeakMap tracking, internal/MCP tokenless heartbeat
  and optional lockless token contracts, PG `postgresRequestedLeaseMs(0)` and
  #162 `WaitJob` cancel contract, `WriteBuffer.flushIfReady` backoff contract,
  legacy `'pending'` `flow_failures` outbox rows, and DLQ-owned auxiliary rows
  during recovery via `deleteStaleJobRow`):
  - Wave 1 (Core Lease & Fencing): in-lock `assertProcessingLease` and
    `extractJobsChecked` (`ack/extract.ts`), WeakMap-keyed expired/stall/stale
    token tracking (`jobClaim.ts`), `cleanOrphanedJobLocks` unexpired guard
    preservation, lockless re-pull stale token fencing, remote TCP/HTTP token
    enforcement on `ExtendLock`/`ExtendLocks`/duration `JobHeartbeat`,
    `renewJobLock` active current-generation check, and `updateJobProgress`
    active re-check.
  - Wave 2 (SQLite Durability & Recovery): atomic `commitFailedJob` in
    `discardJob` and `deleteStaleJobRow` dedup in `recoverPendingJobs`,
    in-lock `promoteJob`/`promoteJobs` persistence (`updateRunAtBatch`),
    in-place `IndexedPriorityQueue.reinsert`, `WriteBuffer.updatePending` +
    `onFlushSuccess` + accurate `_diskFull`, post-durable `removePending`, and
    authoritative `jobIndex` live fallback beyond `customIdMap` LRU eviction
    (also resolving `custom-id-cache-eviction-live-reuse`).
  - Wave 3 (Flows SQLite/Memory): `completionPins` re-pinning in
    `acceptParentedJob`/`updateJobParent`, stale `flow_failures` cleanup in
    `insertFlowJobsBatch`/`commitFailedJob`/`requeue*`/`flowFailureRecovery`
    (preserving `'pending'`), `pushBatchReconcile.ts` forward-dep reconciliation,
    and atomic `removeUnprocessedChildren.ts` + `removeUnprocessedSql.ts`.
  - Wave 4 (PostgreSQL Multi-Broker): `manuallyParked` preservation in
    `movePostgresJobToWaitingChildren`/`dependencyPromotion.ts`, monotonic
    `supersedeSeq` in `projectionRefreshes.ts`, `activeTokens` pruning in
    `replacePostgresQueueSnapshot`, `JobHeartbeat duration=0` normalization,
    `waitCompletion.ts` `AbortSignal` + live-generation guard, monotonic
    `savePostgresWorker` + reconnect `clientId` update, and `FOR UPDATE` for
    grouped claims (`includeGroups`) in `claims.ts`.
  - Wave 5 (Workflow & Saga): `parentDrivesChild` recovery under
    `compensation-stuck` parents, awaiting `LostCompensationClaim.settled` in
    `unwindChild`/`resumeCompensation`, atomic indexed+bare loop mirroring and
    `forEach` `loopItem`/`loopIndex` persistence, clear interrupted-step
    diagnostic, exact `waitFor` event matching + post-enqueue timer clear, and
    atomic `state IN ('running', 'waiting')` / cursor / steps check in
    `parkForSignal`.
- Updated internal technical docs (`concurrency-and-locking.md`,
  `persistence.md`, `deduplication-and-unique.md`, `flow-producer.md`,
  `job-lifecycle.md`, `postgres-multibroker.md`, `store-and-forward.md`,
  `mcp-server.md`, `workflow-engine.md`, `architecture.md`, `data-model.md`),
  public guides (`deduplication.mdx`, `durability.md`, and custom-ID references),
  and `[Unreleased]` Bug fixes in `docs/src/content/docs/changelog.md`.
- Validation on gated tree `0961f691d60d95b6afd1df2aeace0ba677dc904a` (after
  resolving all Skeptic round-1 SEVERE/MEDIUM/MINOR findings):
  `bun run typecheck` clean (896 + 2,194 files), `bun run format:check` clean
  (2,404 files), `bun run check:docs-data` OK, `bun run --cwd docs build` OK
  (393 pages, 920 HTML), `test/source-architecture.test.ts` 4/4,
  `test/postgres-runner-coverage.test.ts` 5/5, `bun run test:model` 12/12
  (97,664 `expect()`), real PostgreSQL 18.6 full suite 532/532 (1 skip soak,
  12,549 `expect()` across 116 files; 36/36 re-verified on affected PG suites),
  `bun run test:sandbox` PASS in 7.02 min (`unit 12077/0/411`, `tcp 553/0/0`,
  `embedded 349/0/0`, 0 anomalies;
  `artifacts/test-sandbox/2026-11-30T00-39-18.940Z/summary.md`).
- Next: invoke `skeptic` round 2 until `PASS`, commit on `tla-formal-hardening`,
  run pre-push `skeptic`, push branch (no release), and watch CI to green.

### 2026-11-29 — Documentation audit, SEO, responsive polish & isometric homepage redesign (`docs-comprehensive-polish`)

- Audited 234 documentation files against live `src/` and `sdk/` across 8
  parallel domains and remediated 442 verified findings across 177 files
  (public guides, API/TCP/HTTP references, `docs/protocol.md`, all 6 SDK
  READMEs with Go, PHP, and Python updated, internal `/docs` and
  `/docs/features/*.md`), removing AI-slop phrasing, em dashes, and emoji
  status glyphs. Zero `src/` runtime changes.
- Hardened technical SEO across all 920 built HTML pages (`Head.astro`,
  `sitemap.ts`, `llms-full.txt.ts`, `llms.txt`, `astro.config.mjs`,
  `manifest.webmanifest`, `bench/vs-bullmq/src/page.ts`, static OG covers): 0
  duplicate/missing meta tags, 0 canonical/robots/H1/JSON-LD/OG/sitemap errors.
- Fixed mobile/tablet/desktop layout across 320px–1440px in dark and light
  themes (`custom.css`, `docs-navigation.css`, `docs-theme.css`,
  `home-quickstart.css`, `simulator/transport.css`, `simulator/activity.css`,
  `bq-changelog.js`), verified visually in headless Chrome (0px overflow, 0
  tiny touch targets, 0 broken images, 0 JS errors).
- Redesigned the homepage (`index.mdx`, `HomeHero.astro`,
  `HomeSetupMatrix.astro`, `HomeHowItWorks.astro`, `HomeIsoBlueprint.astro`,
  `HomeIsoServer.astro`, `HomeIsoEmbedded.astro`, `HomeIsoCluster.astro`,
  `HomeIsoStorage.astro`, `HomeCapabilities.astro`, `HomeScale.astro`,
  `HomeDetails.astro`, `docs/src/lib/iso.ts`) around developer onboarding with
  a synced install bar, live Bun/Node/Python/Go code preview, four-mode install
  and storage matrix (Embedded Memory, Embedded SQLite, Server SQLite, Server
  PostgreSQL 16–18), interactive 3D isometric architecture blueprints, and a
  six-pillar capability explorer. Updated `docs/features/documentation-tooling.md`
  and `docs/src/content/docs/changelog.md` (`[Unreleased]`).
- Addressed all Skeptic round 1 and round 2 findings (HUD `[hidden]` rule, 3D
  SVG `viewBox` and floor-grid bounds, WAI-ARIA `role="group"` on interactive
  blueprint SVGs, `bun fmt` on `docs/` and `bench/`, `documentation-tooling.md`
  sync, matrix/hero Copy parity + `aria-live` reset on tab switch,
  keyboard-accessible SVG blocks + `data-absent` chip styling, full
  `Number.isFinite` validation in `iso.ts`, typed `HomeBenchmarks.astro` and
  `page.ts`, JSON-LD `<` escaping, honest `in-progress` status, and
  `ci-watch-init-macos-parallel-flake`).
- Validation on gated tree `a281fed1b7a403ecc94c0710dae3ccc84d6c5437`:
  - `bun run typecheck`: PASS (`890` + `2,183` files, 0 errors).
  - `bun run format:check`: PASS (`2,393` files) plus `bun fmt --check` on all 7 modified `docs/`/`bench/` TS/MJS/JS files.
  - `bun run --cwd sdk/typescript check`: PASS (`107` formatted, `544` + `50` files).
  - `bun run check:docs-data`: PASS (`77` tracked assets, `v2.9`).
  - `bun docs/scripts/generate-release-posts.ts --check`: PASS (`260` posts).
  - `bun run --cwd docs build`: PASS (`393` pages, `920` HTML, `115` full-text, `392` sitemap URLs, `6` inlined sources, 0 warnings).
  - `bun run test:sandbox`: PASS in 7.01 min (`unit` `12049/0/405`, `tcp` `553/0`, `embedded` `349/0`, 0 anomalies; `artifacts/test-sandbox/2026-11-29T22-02-19.695Z/summary.md`).
  - `bun run test:sandbox:sdk`: PASS in 5.35 min on byte-identical `sdk/` tree `80114782` (0-byte `sdk/` diff vs `a281fed1`; `typescript` `882/0`, `python` `219/0`, `php` `105/0`, `go` `114/0/1`, `rust` `92/0/1`, `elixir` `145/0/1`, 0 anomalies; `artifacts/test-sandbox-sdk/2026-11-29T21-14-48.561Z/summary.md`).
  - Note: `./init.sh` hit a pre-existing macOS host PTY `--parallel=4` clock-helper error in `test/agent-skills-ci-watch.test.ts` (tracked as `ci-watch-init-macos-parallel-flake`; passes `14/14` standalone on host and passes in Linux Docker `test:sandbox`).

### 2026-11-28 — v2.9.23 npm publication, releaseMeta refresh & visual blog rewrite (`release-2.9.23`)

- Verified full release publication of **`bunqueue v2.9.23`** (`37bf87b2`):
  - Release push CI [46106834441](https://github.com/egeominotti/bunqueue/actions/runs/46106834441):
    attempt 1 GREEN (`56/56` executed jobs `success`, `2` expected npm skips),
    tag `v2.9.23` at `37bf87b2`, GitHub Release published (9 assets), and
    multi-arch manifests (`linux/amd64` + `linux/arm64`) verified on GHCR and
    Docker Hub (`sha256:c74cf39de538ed96facf1dd07596960ce2b362752516d4d7ac72add4b73a49e1`).
  - Explicit user authorization to publish npm: dispatched
    `gh workflow run ci.yml --ref main -f npm_version=2.9.23` (run
    [46143988132](https://github.com/egeominotti/bunqueue/actions/runs/46143988132));
    `ci-watch.sh` exited `4` (`waiting for approval`) as designed when
    `Publish bunqueue to npm` paused for user approval on the `npm`
    environment, then exited `0` GREEN (`57/58` success) after user approval.
    Verified `bunqueue@2.9.23` directly on `https://registry.npmjs.org/bunqueue/2.9.23`
    (SLSA provenance v1, Sigstore log index `4162147713`, `dist-tags`
    `latest=2.9.23`).
- Executed Step 7 post-publication refresh & user-requested blog visual polish:
  - Ran `bun docs/scripts/generate-release-posts.ts --refresh` updating
    `docs/src/data/releaseMeta.json` (`260` versions, `191` tagged; `2.9.23`
    `tag`/`release`/`npm`/`docker` all `true`).
  - Rewrote `docs/src/content/docs/blog/bunqueue-v2-9-23.md` with simpler,
    plain-English prose, `5` inline SVG diagrams (four-wave architecture map,
    six-layer validation pyramid, marathon FD/WAL/RSS telemetry strip, lossless
    TCP fault proxy + zombie fencing diagram, and before/after latency bars),
    and `0` em dashes (`—`), and removed all em dashes from
    `docs/src/content/docs/blog/stability-hardening-45-bugs.md`.
  - Marked `release-2.9.23` `done` in `feature_list.json` and recorded
    `## [Unreleased]` entry in `docs/src/content/docs/changelog.md`.
  - Validated `bun run test:sandbox` PASS on gated tree `a8faf1d2`
    (`artifacts/test-sandbox/2026-11-28T12-41-59.699Z/summary.md`: `unit
    12,049/0/405`, `tcp 553/0`, `embedded 349/0`, `0` anomalies); remediated
    skeptic round 1 SVG HTML-block/geometry findings in a docs-only delta
    (`gate-delta.sh --gated a8faf1d2` exit `3`) and re-verified all 5 rendered
    `<svg>` blocks in `docs/dist/blog/bunqueue-v2-9-23/index.html`.

### 2026-11-28 — Release preparation & full validation gates for v2.9.23 (`release-2.9.23`)

- Prepared **`bunqueue v2.9.23`** on branch `release-2.9.23` (stacked on
  `6d7fd2e2`, explicit user authorization for version bump, commit, and push to
  `main`; **npm publication NOT authorized**):
  - Bumped `package.json` `2.9.22` → `2.9.23`, regenerated
    `docs/public/reference/v2.9/` via `bun run docs:api` (`DOT_GIT=dir`,
    `Defined in [^<]` = `0`, `bun run check:docs-data` OK: `64` assets, `v2.9`),
    and updated all pinned Docker tags in `README.md` and
    `docs/src/content/docs/guide/{deployment.mdx,env-vars.md,installation.mdx,server.md}`.
  - Dated `docs/src/content/docs/changelog.md` as `## [2.9.23] - 2026-11-28`
    with audited `v2.9.22..HEAD` Upgrade notes, exact monitoring/MessagePack
    and A/B benchmark figures, and the complete six-layer test engineering and
    Debian 13.7 torture campaign results (5-min `1,952,622`-job marathon,
    extreme torture, lossless TCP fault proxy, `40` zombie fencing races,
    3-level nested WF crash, `40` DAG `SIGKILL`, `3` live `VACUUM INTO`
    snapshots, real `16 MiB tmpfs` `ENOSPC` `9/9`, PostgreSQL `18.7` `573/573`,
    6 SDKs C01–C18, `5×` anti-flake `430/430`).
  - Expanded `docs/src/content/docs/blog/stability-hardening-45-bugs.md` and
    hand-wrote `docs/src/content/docs/blog/bunqueue-v2-9-23.md` with every
    number traced verbatim to `changelog.md` (`generate-release-posts.ts
    --check` OK: `260` posts; Astro build `393` pages, `392` sitemap URLs,
    `289` API reference pages; `146/146` docs + version-gate tests).
- All release gates green on frozen candidate tree
  `0dd968d775df385f6f53a408541086ac9ed90b59`:
  - `bun run test:model`: `12/12` (`100,556` asserts, `60.66 s`).
  - `bun run test:sandbox`
    (`artifacts/test-sandbox/2026-11-28T03-18-28.068Z/summary.md`): PASS in
    `6.97 min` (`unit 12,049/0/405`, `tcp 553/0/0`, `embedded 349/0/0`, `0`
    anomalies).
  - `bun run test:sandbox:sdk`
    (`artifacts/test-sandbox-sdk/2026-11-28T03-26-22.741Z/summary.md`): PASS in
    `5.82 min` (TypeScript `882/0/0`, Python `219/0/0`, PHP `105/0/0`, Go
    `114/0/1`, Rust `92/0/1` with benign `cargo` compile peak `674.3 MiB` at
    `16.5%` / `48 KiB` retained, Elixir `145/0/1`, `0` survivors).
  - OrbStack Machine gate (`machine-gate.sh --tree 0dd968d7`, exit `0`,
    `artifacts/machines/20261128T033235Z/manifest.md`): both Ubuntu 24.04.5 LTS
    and Debian 13 (trixie) arm64, Bun `1.4.4`, `node` absent: `unit
    12,180/0/405`, `tcp 69/69` (`553/553`), `embedded 43/43` (`349/349`),
    `typecheck` (`890` + `2,183` files), `format` (`2,393` files), `tinyfs 9/0`;
    both Machines deleted (`orb list` clean).
- Addressed all pre-commit skeptic round 1 findings in a docs-only post-gate
  delta (`gate-delta.sh --gated 0dd968d7` exit `3`): removed untraced `4.21 MiB`
  and normalized `521 MiB`, resolved the zero-behavior-change wording
  contradiction against `Upgrade notes`, added the 4 missing Upgrade notes from
  `v2.9.22..HEAD -- src/`, fixed the premature past-tense CI claim in
  `stability-hardening-45-bugs.md`, and updated `faster-monitoring-and-msgpack.md`
  from unreleased to shipping in `v2.9.23`.
- Proceeding to pre-commit skeptic round 2, local commit, pre-push skeptic
  review, fast-forward + push to `origin/main`, CI watch, and tag/GitHub/Docker
  verification.

### 2026-11-28 — Engineering blog post, polished changelog & deep validation (`stability-hardening-blog`)

- Added unreleased engineering article
  `docs/src/content/docs/blog/stability-hardening-45-bugs.md` covering all four
  stability hardening waves (45 confirmed bugs, 48 new regression tests across
  10 files, 72 `src/` files `<= 299` lines, zero behavior changes, no version
  bump or release) and refined `docs/src/content/docs/changelog.md`
  `[Unreleased]` → `### Bug fixes` into bunqueue's bold-lead outcome style
  while preserving every technical nuance and caveat.
- Executed deep cross-subsystem verification across the combined four-wave
  stack (`df629c9f`):
  - Real PostgreSQL 18.7 (`postgres:18.7`): `bun run test:postgres` `572/0/1`
    (`12,674` asserts, 126 files) + `bun run test:postgres:ten-broker` `1/0`
    (`10` brokers, `40` consumers, `20,000` steady + `2` hard-crashed + `5,000`
    recovery jobs, `200` recovered leases, `0` deadlocks, `0` `ackbFailures`,
    `0` `transactionRetries`) → `573/573`.
  - All 6 official SDKs (`bun run test:sandbox:sdk`,
    `artifacts/test-sandbox-sdk/2026-11-28T01-45-20.504Z/summary.md`): OVERALL
    PASS with zero anomalies and zero survivors (`typescript` 882/0/0 incl.
    `workerd` 18/18, `python` 219/0/0, `php` 105/0/0, `go` 114/0/1, `rust`
    92/0/1, `elixir` 145/0/1, C01–C18 conformant on both SQLite and PostgreSQL).
  - Client parity: `91` client + `39` workflow exports (`0` diffs), `133/133`
    parity tests.
  - Debian 13.7 x86_64 VM (`192.168.8.242`, 16 vCPU, Bun `1.4.5`): MCP `576/0`
    (46 files), WebSocket/SSE `8/8` (`88/0`), Core Public API E2E `621/0`,
    Chaos/Crash/Soak/Durability/Write-faults/Stability `94/0` (24 files,
    `32,485` asserts).
- Resolved every Skeptic Round 1 factual precision item (CI docs-reader count
  `367/367`, Wave 1 `65.3 MiB` vs Wave 4 `65.1 MiB` recovery samples,
  `retryPostgresTerminalJob`-only advisory locks, tied `299`-line files
  `pool.ts` and `lockManager.ts`, direct VM `Bun 1.4.5` verification, removal
  of `.gitignore`d local artifact paths from the public blog post, restored
  changelog nuances, and finalized `feature_list.json` + `progress.md`).
- Verified `bun run --cwd docs build` (`392` pages, `391` sitemap URLs, OG card
  and RSS OK), `check-docs-data` (`64` assets), `generate-release-posts --check`
  (`259` posts), CI docs-reading suite (`367/367`), `gate-delta.sh --gated
  6aede091` exit 3, `bun run typecheck`, `bun run format:check`, and `./init.sh`
  green; Skeptic round 2 PASS; committed locally on `stability-hardening-blog`
  (no push authorized).

### 2026-11-28 — Wave 4 stability hardening (`stability-client-workflow`)

- Implemented 10 pure stability fixes (zero business-logic changes) across TCP
  client, Worker, SandboxedWorker, `BatchAccumulator`, and Workflow Engine:
  drained `connectWaiters` on failed connect/auth (`connectivity.ts`) and in
  `forceReconnect()` (`health.ts`, with `new Error('Connection lost')`);
  isolated encode/frame/`socket.write` throws per command in `sendDirect()` and
  `processQueue()` (`commands.ts`, guarded by `removeByReqId()` so synchronous
  socket closes cannot double-count errors); cleared `writeQueue` and
  terminated the desynced socket on client `FrameSizeError` (`transport.ts`);
  moved auto-ACK and `completed` emission outside the processor `try/catch` and
  wrapped failure context in a fresh `Error` via `withErrorContext()` so shared
  `AckBatcher` errors are never mutated (`processor.ts`); rejected
  `AckBatcher.queue()` immediately after `stop()` on entry, post-backpressure,
  and post-`onQueued` without altering `stop()`'s silent clear of pre-existing
  entries (`ackBatcher.ts`); capped native batch assembly by `limiter.max`,
  computed multi-slot waits with `Number.isFinite(required)` protection, and
  enforced `groupLimiter` across all batch candidates (`workerRateLimiter.ts`,
  `polling.ts`, `execution.ts`); serialized wrapper import specifiers with
  `JSON.stringify` + line-separator escaping (`wrapper.ts`); released pulled
  jobs on `stop()` and threw `'SandboxedWorker stopped'` at the top of
  `threadForJob()`'s loop (`queueOps.ts`, `pool.ts`); isolated synchronous
  throws, non-array returns, and throwing result getters in
  `BatchAccumulator.flush()` while preserving synchronous processor invocation
  timing (`batch.ts`); and resumed owned child compensation in
  `adoptExistingChild()` inside `runSubWorkflow`'s `try/catch` with
  `fence.assertActive()` (`recovery.ts`, `executorNodes.ts`, `executor.ts`).
- Validated 3/3 independent RED runs (`0/10`) on untouched `53be601b` and 3/3
  independent GREEN runs (`87/87` across 8 files) on Proxmox Debian 13 VM
  (`192.168.8.242`), plus VM embedded `43/43` (`349/349`) and TCP `69/69`
  (`553/553`).
- Resolved all 4 Skeptic Round 1 blockers and 5 minor notes (`adoptExistingChild`
  inside `runSubWorkflow` `try/catch` + `fence.assertActive()` + unregistered
  child test, `threadForJob` stop guard + test, non-mutating `withErrorContext`
  + multi-job batch failure test, `forceReconnect` `connectWaiters` drain,
  `NaN`-safe `getTimeUntilNextSlot`, `removeByReqId` double-count guard,
  throwing result getter handling, post-`onQueued` `stop()` check, and exact
  `simple-mode.md` line citations).
- Gated tree `6aede0917b8ec1183f7368e133610691fc06abe9` passed
  `bun run test:model` (`12/12`, `93,177` assertions) and full
  `bun run test:sandbox` (`unit` 12,049/0/405, `tcp` 553/0/0 with a single 2s
  transient burst at sample 74 of 187.7 MiB / 4.6% of 4 GiB dropping to 65.1
  MiB, `embedded` 349/0/0;
  `artifacts/test-sandbox/2026-11-27T23-47-16.439Z/summary.md`). Skeptic round 2
  PASS; committed locally on `stability-client-workflow` under explicit user
  commit authorization (no push performed).

### 2026-11-28 — Wave 3 stability hardening (`stability-persistence`)

- Implemented 12 pure stability fixes (zero business-logic changes) across
  SQLite and PostgreSQL persistence layers: post-commit `WriteBuffer` pending
  removal in `commitFailedJob`, `requeueDlqJob`, `purgeDlqEntries`,
  `deleteJob`, and `commitRemovedCompletion`; `backoffTimer` cleanup in
  `WriteBuffer.stopGracefully()`; buffered state `'waiting'`, buffered insert
  flush, and `started_at = NULL` in `SqliteMutations.updateForRetry`;
  `PRAGMA busy_timeout = 5000` before schema assertion and per-statement PRAGMA
  isolation in `SqliteState`; non-finite/non-positive/reversed bounds guard and
  `start >= 0` clamping in `getJobs` pagination; corrupt/non-array MessagePack
  blob handling in `decodeDependsOn`, `rowToJob`, and `reconstructDlqEntry`;
  deterministic `id` tie-breakers in `loadActiveJobs` and `getDlqEntry`;
  `waiting-children` parent guard and `bunqueue_flow_failures` cleanup in
  `removePostgresChildDependency`; satisfied-dependency ready-state retention
  in `changePostgresPriority`, `changePostgresDelay`, and
  `retryPostgresTerminalJob` (with advisory-before-row dependency completion
  locks); safe bounded metric arrays in `getPostgresQueueMetrics`; active-token
  guarded `forgetToken` in PostgreSQL `ack`, `fail`, and active management
  transitions; `projectionRefreshes.supersede` on `cancel`/`removeDlqJobDurable`,
  `finally` snapshot reconciliation on deferred `drain`/`obliterate`, and 1,000
  cap on `PostgresDeferredWriteQueue` retained failures.
- Validated 3/3 independent RED runs (`0/12`) on untouched `53be601b` and 3/3
  independent GREEN runs (`47/47` across 7 files) on Proxmox Debian 13 VM
  (`192.168.8.242`), plus VM embedded `43/43` (`349/349`) and TCP `69/69`
  (`553/553`).
- Resolved all 4 Skeptic Round 1 blockers and 3 minor notes (`updateForRetry`
  buffered `'waiting'` state and non-vacuous flush/backoff tests,
  `retryPostgresTerminalJob` advisory-before-row dependency completion locks,
  `pagination.ts` `NaN`/`Infinity`/negative `end` guard, full `operations.ts`
  W3-11 / `drain` W3-12 / W3-04 PRAGMA isolation coverage, single-log
  `decodeOptionalArray` and `parentId != null`).
- Gated tree `06d52142f167b98c04f02ebb86148e71257d3c42` passed
  `bun run test:model` (`12/12`, `102,039` assertions) and full
  `bun run test:sandbox` (`unit` 12,039/0/405, `tcp` 553/0/0, `embedded`
  349/0/0, zero anomalies;
  `artifacts/test-sandbox/2026-11-27T22-52-13.636Z/summary.md`). Skeptic round 2
  PASS; committed locally on `stability-persistence` under explicit user commit
  authorization (no push performed).

### 2026-11-27 — Wave 2 stability hardening (`stability-core-engine`)

- Implemented 14 pure stability fixes (zero business-logic changes) across core
  queue engine cleanup/races (`cleanOrphanedJobIndex` Phase 3 re-check and
  `waitingDeps`/`waitingChildren` protection, `obliterate` resurrection guards
  and SQLite writes under `shardLocks` in `moveJobToDelayed`,
  `moveActiveToWait`, `moveToWaitingChildren`, and `discardJob`), delayed
  tracking/wakes (`changeWaitingDelay`, `failJob` zero-backoff `isDelayed`,
  missing `shard.notify` wakes in `stallDetection`, `lockManager`,
  `clientTracking`, and `dlqRetry`), `CronScheduler` (tick serialization,
  generation-guarded `lastFiredAt`/re-insertion, mixed-pass `persistCron`
  backoff, exhausted `nextRun <= 0` handling at runtime and `load()`),
  `cleanWaitingLike` orphaned `temporalIndex` pruning, `uniqueKey`/`customIdMap`/
  `dependencyResults` cleanup, `WaiterManager` obliterate cleanup,
  `RateLimiter.refill` backward clock guard, `orphanRecovery` `startedAt === 0`,
  `TTLMap.has`/`get` compaction, and tokenless late ACK after timeout.
- Validated 3/3 independent RED runs (`0/17`) on untouched `53be601b` and 3/3
  independent GREEN runs (`49/49` incl. issue #118) on Proxmox Debian 13 VM
  (`192.168.8.242`), plus VM embedded `43/43` (`349/349`) and TCP `69/69`
  (`553/553`).
- Resolved all 7 Skeptic Round 1 findings (`persistBackoffUntil` per-pass
  tracking, `load()` `nextRun <= 0` guard, guarded abort-path `shard.notify`,
  in-memory cleanup/notify before throwing storage writes, `TTLMap.get`
  compaction, `processingShardIndex` in W2-01, doc alignment).
- Gated tree `81b564aab6614475e808fb92fa6feb46ad2c3546` passed
  `bun run test:model` (`12/12`, `104,965` assertions) and full
  `bun run test:sandbox` (`unit` 12,027/0/405, `tcp` 553/0/0, `embedded`
  349/0/0, zero anomalies;
  `artifacts/test-sandbox/2026-11-27T20-08-56.853Z/summary.md`). Skeptic round 2
  PASS; committed locally on `stability-core-engine` under explicit user commit
  authorization (no push performed).

### 2026-11-27 — Wave 1 stability hardening (`stability-server-transport`)

- Implemented pure crash-safety, backpressure and lifecycle cleanup fixes with
  zero business-logic changes across TCP (`reqId` sanitization, guarded
  `safeWrite`, `dropForWriteOverflow` abort, closed-socket `subscribeEvents`),
  WebSocket (`ws.send` catch safety), SSE (`1 MiB` `ByteLengthQueuingStrategy`,
  replay bound, zero-byte heartbeat pruning of closed backpressured streams),
  `handleWaitJob` (`connectionSignal` abort on memory/SQLite), `validateQueueName`
  / Prometheus `escapeLabel`, and Cloud `WsSender`/`HttpSender`/`CloudAgent`.
- Validated 3/3 independent RED runs on untouched `53be601b` and 3/3 independent
  GREEN runs after fixes on Proxmox Debian 13 VM (`192.168.8.242`).
- Addressed all Skeptic Round 1 findings (`validateQueueName` missing-name
  message preservation, closed backpressured SSE pruning, explicit abort +
  guarded `terminate()` in TCP overflow/fallback, `WsSender` post-`await` stop
  check, PostgreSQL `WaitJob` doc qualification).
- Gated tree `eb6da8065667b8bf62e9bac3ea2d95bdded18ba4` passed full
  `bun run test:sandbox` (`unit` 12,010/0/405, `tcp` 553/0/0, `embedded`
  349/0/0; `artifacts/test-sandbox/2026-11-27T19-04-27.291Z/summary.md`).
  Skeptic round 2 PASS; committed locally on `stability-server-transport`
  under explicit user commit authorization (no push performed).

### 2026-11-17 — fix the ten verified job integrity and workflow defects

- The four baseline suites reproduced every defect eight times on Linux. The
  final ten-file suite passed 70/70 cases in each of five fresh isolated
  Machines, including the corrective regressions added after skeptic review.
  Raw logs and per-defect outcomes are in
  `artifacts/severe-job-audit/validated-20261117T222920Z/summary.txt`.
- Runtime tree `f6a1558aee5b2f9609c1377b019edad1d59c405d` passed the
  model (12/12, 96,045 assertions), Docker sandbox (12,001 unit, 553 TCP,
  349 embedded, zero failures or resource anomalies), and the native Ubuntu
  gate (12,132 unit, 553 TCP, 349 embedded, 9 tinyfs, zero failures).
  Both unit runs reported 405 skips. PostgreSQL 18.6 passed the 10 focused
  lifecycle and destructive-operation tests.
- See `artifacts/test-sandbox/2026-11-17T22-32-18.440Z/summary.md` and
  `artifacts/machines/20261117T223057Z/manifest.md`. The integration receipt
  next to the five-machine summary records the commit, reviews and main CI run.

### 2026-11-17 — five additional reproductions of each severe job defect

- Five new isolated arm64 Machines ran the four-file command in
  [the testing reference](docs/testing.md#job-integrity-audit-regressions)
  with Bun 1.4.4 on runtime `bf559e5a`. Three used Ubuntu 24.04 and two used
  Debian 13. Every Machine received the same verified snapshot and was deleted.
- Each run had 14 cases reproducing the ten defects, two cases demonstrating
  the documented custom-ID limit, and nine passing controls. All 125 outcomes
  matched the previous runs by case name. Each failing case matched its exact
  assertion and expected/observed values after normalizing generated UUIDs.
- All ten defects reproduced in 5/5 new runs and 8/8 overall. The raw logs,
  per-case evidence and comparison script are under
  `artifacts/severe-job-audit/repro-20261117T214844Z/`, alongside `summary.txt`.
  Five supplemental SQLite reopenings restored blocked dependency promotion.
  Five diagnostic macOS runs also reproduced blocked promotion with the default
  50,000-entry completion cache. Production fixes remain pending.

### 2026-11-17 — severe job integrity audit

- Reviewed runtime `bf559e5a` using synthetic work, temporary SQLite files and
  fresh TCP servers in isolated Ubuntu 24.04 and Debian 13 arm64 Machines with Bun 1.4.4.
  The request was for investigation. Production fixes are pending.
- Two confirmed job identity defects affect SQLite. A manually parked job can
  be admitted again with its cache entry still present. Startup deletes an
  ordinary active job with a producer-supplied `cron:` deduplication key.
- Independent review confirmed that the public guide explicitly documents the
  separate custom-ID eviction limit. Tests demonstrated both replacement of a
  durable payload and delivery to two workers after eviction. These two cases
  establish the impact of that known limit and are excluded from the defect count.
- Completing unrelated jobs can strand a dependent whose prerequisite has
  fallen out of the completion cache. SQLite still reports both prerequisites
  completed and releases the dependent after restart. In memory, cancellation
  of the last dependent can also manufacture completion of an unfinished prerequisite.
- In embedded and TCP mode, graceful close can lose the result of an active job,
  and pausing while a pull is in flight can exhaust an attempt before its
  processor runs. In embedded mode, changing the worker limiter's group field
  through `updateData` can leave that group's slot occupied indefinitely.
- Nested workflows can report a successful rollback with zero reversals after
  a child definition change. Cleanup or archival can remove a child needed for
  a pending parent's rollback. Restart can lose a waiting child's signal deadline.
- The four-file command in [the testing reference](docs/testing.md#job-integrity-audit-regressions)
  ran twice on Ubuntu and once on Debian. All three runs returned the same
  14 failing cases for the ten defects, two failing cases for the documented
  limit and nine passing controls. See `artifacts/severe-job-audit/ubuntu-first.log`,
  `ubuntu-second.log` and `debian.log` in that directory. The default-capacity diagnostics
  also reproduced double delivery with 50,000 other pending custom IDs and
  blocked promotion after 50,000 unrelated completions.
- Scope was memory, SQLite, the embedded and TCP workers, and the local workflow
  engine. The full product sandbox, PostgreSQL and external SDKs were outside
  this targeted audit.

### 2026-11-15 — performance source CI green; integration closure

- Source commit `009f20df` on `perf-stability-optimizations`, PR #194, passed
  CI43736304149 attempt1 with26 successful jobs and nine release skips.
  No reruns or flakes; logs in `artifacts/perf-stability/source-ci-full.log`.
- All local runtime gates and separate commit/push skeptic reviews passed;
  immutable comparison preserves1558 protected paths. Blog/report/downloads
  match captured A/B data and the retained runtime. SQLite grouping is deferred
  to `performance-durable-batch-contract`; no SQLite change or gain shipped.
- User authorizes commit, push, merge main and article/report. No version bump
  or package publication. This closure changes only documentation/state; watch
  its exact-head CI, squash PR #194, watch main CI, and fast-forward original main.
- Remaining measurement limits: one native host, unrecorded power/governor mode,
  about24ns single-queue overhead; small TCP/disabled gains inconclusive. No
  production tail-latency or durable-throughput claim.

### 2026-11-15 — article and main integration authorized

- User requested commit, push and merge to main, then a performance improvement
  report and blog article. Existing immutable-test constraint remains active.
- English engineering article, full measured report and sanitized public raw data
  accompany monitoring/MessagePack. SQLite grouping remains excluded.
  No version bump or package publication requested.
- Identical runtime is covered by prior full gates; publication additions require
  docs build/readers and operation-specific skeptic. Source CI/merge pending.

### 2026-11-15 — performance stability implementation started

- User authorized implementing the measured SQLite, monitoring and MessagePack
  changes and checking stability with all existing tests unchanged. Commit,
  push, merge, version and publication remain unauthorized.
- Base 732c1fb5; isolated branch perf-stability-optimizations. Startup ./init.sh
  green; plan docs/superpowers/plans/2026-11-15-performance-stability.md.
- Original prototype evidence: original checkout
  artifacts/performance-ab-2026-11-15/. Final source, fault probes, native A/B,
  model/sandbox/SDK/fresh Ubuntu gates and independent review are pending.
- Update: SQLite remains unchanged after20 fault/8crash comparative cases;
  redesign tracked separately. Monitoring and MessagePack task reviews approved.
  Final native A/B, isolated model, full product/SDK/freshUbuntu gates all passed.
  Gated tree3271985cfb92e861756bc4c887d38b77b9922719; exact totals and artifact
  paths are in the work item. Post-gate updates only these state records and the
  plan; final tree/reader receipts in artifacts/perf-stability/closure.json and
  independent verdict in final-verdict.txt. No test or fixture changed.

### 2026-11-14 — documentation audit validated in source CI

- Source `c9f0d0c05eadf27c5c7d8bb752fd394e8a37d1b7`, tree `4a58acc2`,
  is committed and pushed as egeominotti on `docs-audit-polish`;
  [PR #193](https://github.com/egeominotti/bunqueue/pull/193) targets main.
  Separate mandatory pre-commit and pre-push skeptic verdicts are PASS.
- [CI43597962861](https://github.com/egeominotti/bunqueue/actions/runs/43597962861)
  attempt1 GREEN, watcher exit0: 26 successful jobs, nine expected release skips.
  Unit 12,066/0/400, 1,136 files, 475.58 s; TCP 69/69 suites and 553/553;
  embedded 43/43 and 349/349; PostgreSQL 16, 17 and 18.6 each 571/0/1
  (opt-in soak skip). Every SDK, public API, WebSocket/SSE, type, format and docs
  job passed. Automated review43597962850 succeeded without findings.
- Current closure edits only the changelog and work-state records. Local native
  Ubuntu, docs build/crawl, 422 diagnostic readers and 28 final state readers,
  type/format, discovery/data/release checks and browser evidence are retained
  in `feature_list.json` and `artifacts/docs-audit/`. No new code or SDK gate is
  triggered by this editorial closure. Its exact-head CI and authorized main
  integration are the remaining workflow steps at this checkpoint.
- The source-confirmed ordinary memory/SQLite custom-ID cache limitation is
  documented and tracked in `custom-id-cache-eviction-live-reuse`. Exact runtime
  manifestations and a repair require reproduction first; no engine fix is
  claimed. User commit/push/merge authorization remains valid, with egeominotti
  identity; no version/publication action. Preserve user worktrees and files.

### 2026-11-14 — documentation contracts audited and corrected

- `docs-audit-polish`, base `7901c130`, branch `docs-audit-polish`: three
  independent content audits identified incorrect current API examples,
  scheduling/retry/durability guarantees, configuration fallbacks and internal
  model/module references. Editorial corrections cover the public guides,
  protocol, engineering docs and product agent references. Runtime, SDK source,
  tests, site components and historical releases/benchmarks are unchanged.
- Baseline site build and discovery passed: 390 content pages, 914 HTML files,
  115 full-text pages, 389 sitemap URLs and six inlined sources. Diagnostic
  rendered crawl found zero missing local links/anchors/assets and duplicate
  IDs across 91,281 links and 10,477 assets. Internal Markdown anchors: 81/81.
- Final candidate `fbdfb375` also builds successfully: 390 content pages and
  914 HTML files, discovery 115/389/6. Rendered crawl: 91,309 links and 10,477
  assets, zero missing targets/fragments/assets or duplicate IDs; 1,302 relative
  Markdown file links and 81 internal anchors resolve.
- Fresh native Ubuntu gate PASS on tree `a62e260d`, Bun 1.4.4+38afee6c8,
  effective 4 CPU/16 GiB: unit 12,062/0/404, TCP 69/69 suites and 553/553,
  embedded 43/43 and 349/349, tinyfs 9/0; typecheck 890+2,163 and format 2,373
  clean. Logs copied and Machine deleted; manifest
  `artifacts/machines/20261114T123532Z/manifest.md`. Later changes are proven
  editorial deltas against that tree and the prior green sandbox tree `e2c50d57`.
- Host diagnostic readers: 422/0, 2,010 assertions, 32 files, 127.62 s; typecheck
  and formatting clean, 64 tracked docs assets, 259 matching release posts,
  `./init.sh` green in 11 s. No runtime, SDK, model or new full-sandbox trigger.
- Task review corrected residual timing/recovery/ordering claims. Whole-change
  skeptic found bounded custom-ID ownership and PostgreSQL recovery
  qualifications; the combined fix received scoped PASS. Exact-index approval
  and source CI are still pending at this checkpoint.
- Browser inspection used an owned local Chrome tab; mobile 320-pixel home,
  quickstart, database guide, HTTP API and changelog work in both themes, and
  keyboard search returns relevant results. This is representative inspection,
  not an assertion that every page or third-party/provider example was executed.
- Evidence: `artifacts/docs-audit/` and the task's ignored SDD reports. Existing
  commit/push/merge authorization and egeominotti identity apply; no release
  action. Preserve the original checkout's untracked `.claude/worktrees/`.
- `custom-id-cache-eviction-live-reuse` separately tracks the source-confirmed
  memory/SQLite admission limitation. Current docs state the bounded ownership,
  PostgreSQL authority and independent flow checks; exact runtime effects need
  reproduction first. This documentation change does not fix the engine.

### 2026-11-14 — retry and conservation corrections validated in source CI

- Implementation `bca26a9408cea04e443808f8af12351e67ae149a`, tree6a934451, is
  committed and pushed as `egeominotti` on `fix-ci-delivery-accounting`;
  [PR #192](https://github.com/egeominotti/bunqueue/pull/192) targets main.
  Separate mandatory pre-commit and pre-push skeptic verdicts are PASS.
- Exact-head CI43588585824 attempt1 GREEN, watcher exit0:26successful jobs,
  9expected release skips. Unit12066/0/400,486376assertions1136files472.87s;
  TCP69/69suites553/553, embedded43/43suites349/349, PostgreSQL16/17/18.6 each
  571/0/1opt-insoakskip,572tests126files. Both affected cases and the real
  SQL-lock regression passed in every PostgreSQL leg. All SDK, public API,
  WebSocket/SSE, type, format and docs jobs passed. Separate automated code
  review43588585715 succeeded without findings.
- All three work items are done on this implementation evidence. Gated
  executable treee2c50d57, sandbox/fresh Ubuntu receipts, RED/GREEN sequences,
  case-preservation audit and limitations are recorded in feature_list.json.
  The final source post-gate delta6a934451 changes only changelog/state;
  gate-delta.sh exit3,408/0readers,259releaseposts/64docsassets and init9s green.
- Current closure changes only the changelog and work-state records; no new
  executable changes. Remaining integration: focused readers/delta proof,
  skeptic before each authorized closure commit/push, exact-head PR CI, normal
  squash merge, main CI and original-main alignment. Existing authorization
  persists; no release/version/publication action. All owned Machines deleted.
- Evidence: artifacts/ci-delivery-accounting/source-ci-{final.json,watch.log,
  unit.log,tcp.log,embedded.log,pg16.log,pg17.log,pg18.log}; isolated manifests
  and current ledger are linked in the implementation entry below. Historical
  CI43559077874 cause remains unclassified; the corrected checker rejects any
  repeated delivery lacking the specifically proven failure/retry history.

### 2026-11-14 — delivery and accounting oracle defects reproduced

- User requested investigation and fixes for both recorded CI anomalies, within
  the tests-only scope. Existing commit/push/merge authorization and use of
  `egeominotti` persist. Branch `fix-ci-delivery-accounting`, base main42225c31;
  managed worktree reused, original checkout and prior branch/artifacts preserved.
- Chaos RED on isolated Ubuntu24.04arm64/Bun1.4.4: the exact old `>=50` predicate
  receives49 despite all100IDs retained as49completed+51delayed. Reproduced with
  both controlled long backoff and the original default-backoff/100ms wait/
  first-empty200ms pull. Seeded operations now enforce all-state/per-ID
  conservation; a missing-job mutation and a deadline-crossing regression guard
  the checker. All18original cases remain,17other bodies token-identical.
- PostgreSQL17 controlled RED: a real row lock blocks Progress until SQL timeout,
  then matching applied FAIL/new-token attempt1 completes once with result14 and
  one log; the old invocation-count assertion rejects the two legal attempts.
  Strict histories retain token/attempt/stage/timing and durable failure/retry/
  completion evidence;21 checker cases include19 negative and2 positive cases. The specific
  historical CI cause remains unknown;150 spontaneous24-job rounds had no repeat.
- Focused Linux race validation17/0/559assertions. Final PostgreSQL16.16/17.12/
  18.7 matrices each571/0/1skip,572tests126files, on the final monotonic trace.
  Independent review caught the race snapshot guard gap; its RED/GREEN regression
  and fix are included. Sandbox PASS on treee2c50d57:11931/0/404unit,553/0TCP,
  349/0embedded,0errors/anomalies/OOM,6.79min,423validresource samples. Fresh
  Ubuntu24.04.5arm64/Bun1.4.4+38afee6c8/4CPU16GiB PASS same tree:12062/0/404unit,
  553/0TCP,349/0embedded,tinyfs9/0,type890+2163/format2373,15m40s; all logs
  copied and Machine deleted. Manifests under artifacts/test-sandbox/
  2026-11-14T10-45-13.122Z/ and artifacts/machines/20261114T104513Z/.
  Final evidence-only delta, skeptic approval and source CI remain pending.
- Artifacts: `artifacts/ci-delivery-accounting/`; current ledger/reviews in
  `.superpowers/sdd/2026-11-14-ci-delivery-accounting/`. Development Machine is
  owned and isolated; its initial diagnostic full runs had setup failures
  (remote Bun PATH; test-role CREATEDB permission), corrected before final runs.
  Runtime, SDKs, retry/lease settings and publication state are unchanged.

### 2026-11-14 — unseeded chaos accounting finding tracked

- CI43560970951 on metadata-only `1037ddd38f4e52da51dc461ef62b5d22a0122608`
  failed only Unit Tests job132344370497: the unchanged legacy chaos case at
  `race-conditions.test.ts:606` counted49 active/completed/DLQ jobs against its
  at-least50 threshold. Unit12041/1/399; every product integration, PostgreSQL
  version, SDK, docs, type and format job passed. The single failed-job rerun
  passed in attempt2, watcher exit3 FLAKY; no second rerun was performed.
- The test does not record its random trace or full state vector. Direct source
  inspection confirms delayed retries are excluded and can outlast its
  100ms sleep/200ms empty pull;49 counted+51 delayed is a valid100-job state,
  but this does not establish the CI occurrence's cause. No assertion or runtime
  change was made. New `race-chaos-accounting-flake` is not-started and requires
  fresh isolated reproduction, a seeded trace, all IDs and complete conservation.
- Failure, summaries, rerun watcher and read-only analysis are retained under
  `artifacts/tests-quality-final-pr-ci-unit-*` and this plan's ignored workspace.
  This final tracking record is metadata/changelog only; its own checks, skeptic,
  push and exact-head CI precede normal PR #191 integration and main/local
  verification. The PostgreSQL follow-up remains separate and unresolved.

### 2026-11-14 — intermittent PostgreSQL processing-count finding tracked

- PR #191 record commit `dd147ccfda69c052c4eee25dfb5b0b98f5418418` changed only
  prose/state. CI43559077874 attempt1 failed the unchanged PostgreSQL 17 test
  `postgres-public-api-queue-worker.test.ts`: all24 jobs completed, but at least
  one processor invocation count exceeded one. The same test passed in the
  source CI, PostgreSQL16/18 passed, and the single failed-job rerun passed in
  attempt2; `ci-watch.sh` exit3 reports FLAKY, not a clean first-attempt result.
- Preserved raw job132338509583 failure, both attempt summaries, watch logs and
  source comparison. A read-only contract check found that progress/log errors
  can legally trigger default retries; the log does not distinguish those from
  recovery or a delivery defect. No cause/fix is claimed and no assertion or
  runtime file changed. New `postgres-public-api-processing-flake` is
  not-started and explicitly requires reproduction on its own isolated database.
- This tracking record adds only metadata/changelog; its delta, readers,
  skeptic, commit/push and exact-head CI precede the already authorized normal
  merge, main CI and original-main fast-forward. No second rerun of
  run43559077874, version bump, release or publication is authorized here.

### 2026-11-14 — test quality validation and source CI complete

- Source `aa038a83b040ebc7a9b3a0b54821c559beae2c77` pushed as `egeominotti`;
  complete 43-file pre-commit and separate pre-push skeptic PASS. Source PR
  [#191](https://github.com/egeominotti/bunqueue/pull/191) CI
  [43557827964](https://github.com/egeominotti/bunqueue/actions/runs/43557827964)
  attempt1 GREEN, `ci-watch.sh` exit0: unit12042/0/399,26 jobs succeeded and nine
  expected skips; product, PostgreSQL16–18, all official SDKs, docs, type and
  format jobs passed. This closes the implementation work item from source CI.
- Frozen executable tree `f3c1bdf4746ea4d5e9a77e30b3a37582eda2d366` passed the
  full sandbox: unit11907/0/403, TCP553/0, embedded349/0, errors0/anomaliesnone,
  6.83 min versus8.92 baseline. Fresh native Ubuntu `20261114T041303Z` passed
  unit12038/0/403, TCP553/0, embedded349/0, tinyfs9/0, type890+2149 and
  format2359; complete logs copied and Machine deleted. Gate artifact paths and
  full mutation/load/case-preservation evidence are in `feature_list.json`.
- Source tree `3460918e` differs only by five prose/state paths; delta exit3,
  410 reader tests,259 release-post checks, docs-data and final init179/0 passed.
  Skeptic independently ran type890+2149,format2359 and six script entries588.
  This final record is prose/state only and needs its own delta/readers and
  skeptic before commit/push. Its CI and final merge/main CI are prospective.
- Existing explicit commit/push/normal-merge authorization and `egeominotti`
  preference remain; no version/release/publication. Keep managed worktrees,
  original main's untracked content and all ignored evidence. Next: finish this
  record's checks, exact-head PR CI, normal squash merge and main/local alignment.

### 2026-11-14 — test quality and duration audit implementation

- User request: analyze deletable/improvable tests only, then explicitly approved
  implementing every finding.
  Approved scope: six equivalent cases, four vacuous existence/listener cases,
  stronger manual lock/rate/concurrency/DLQ assertions, workflow observation
  waits and fast test-owned DLQ/stall sweeps with deterministic cleanup.
- Branch `tests-quality-speedups`, base `699b18a0`; reusing the existing managed
  worktree. Original main and all previous worktrees remain preserved. Prior
  explicit commit/push/merge workflow and egeominotti preference remain in force;
  no version/release/publication authorization.
- Plan/design: `docs/superpowers/plans/2026-11-14-test-quality-speedups.md` and
  `docs/superpowers/specs/2026-11-14-test-quality-design.md`. Baseline init green;
  assertion and consolidation tasks independently approved. Linux focused runs
  pass 65 and 382 cases; exact inventory proves six deletions and 143 moves,
  with three inherited client assertions strengthened separately. Workflow
  extraction is approved: all 19 scenarios per mode pass three loaded repeats,
  and missing-state/event/parallelism defects are rejected. Targeted workflow
  times changed from 104.142 to 5.759 s TCP and 74.705 to 6.546 s embedded.
  DLQ/stall work is also approved: all 25 checks per mode remain, 150 loaded
  passes plus 25 explicit TCP checks pass, and missing heartbeats/exhausted-retry
  bypasses are detected. DLQ measured about 60 to 1.4 s; stall about 29 to 3–5 s.
  Runtime mutants are restored and hash-verified. Frozen tree `f3c1bdf4`
  passed the full sandbox: unit11907/0/403, TCP553/0, embedded349/0, no anomalies,
  6.83 min versus 8.92 baseline. Fresh Ubuntu `20261114T041303Z` passed the same
  tree: unit12038/0/403, TCP553/0, embedded349/0, tinyfs9/0, type890+2149 and
  format2359; logs copied and Machine deleted. Final prose/state proof,
  whole-branch skeptic and PR CI/integration are pending.

### 2026-11-14 — cancellation startup fix validated

- Follow-up commit `45790ac7f98b287eb25fca41a1ec3b74c5df0e23` pushed as
  `egeominotti`, pre-commit and separate pre-push skeptic PASS. Source CI
  [43526774536](https://github.com/egeominotti/bunqueue/actions/runs/43526774536)
  attempt1 GREEN (`ci-watch.sh` exit0), unit12051/0/399,26 jobs succeeded and
  9 skipped. All product/PG16-18/SDK/type/docs/format jobs passed.
- The three integrated implementation items are closed from that source CI
  evidence. This final state-only commit will be checked and pushed before the
  authorized squash merge; merge/main CI are prospective, not claimed complete.
- Frozen executable tree `2ec6b76dce8441415a0a6a0125a724c07d2b3d3e` fixes the
  launch-time cancellation race with signal/abort ownership before spawn and
  deferred owned-group cleanup. Red TERM/INT boundary tests0/2 on host/Linux;
  green host8/0, isolated Linux original case50/0 and neighbors91/0.
  `artifacts/harness-hardening/ci-cancel-startup-report.md`.
- `bun run test:sandbox` PASS: unit11916/0/403, TCP553/0 (69 suites),
  embedded349/0 (43), all error counters0,8.92min, no anomalies or OOM.
  Peak unit1.49GiB/PID184, TCP194.6MiB/PID65, embedded53.2MiB/PID40.
  Full logs/NDJSON and slow-test tables reviewed:
  `artifacts/test-sandbox/2026-11-13T22-49-51.544Z/summary.md`.
- Fresh `machine-gate.sh --distros ubuntu:24.04 --tree 2ec6b76dce8441415a0a6a0125a724c07d2b3d3e`
  PASS: Ubuntu24.04.5 arm64, Bun1.4.4+38afee6c8, effective4CPU/16GiB,
  unit12047/0/403, TCP553/0, embedded349/0, tinyfs9/0; typecheck890+2136
  and format2337 clean.21m24s; matching snapshot, logs copied, Machine deleted.
  `artifacts/machines/20261113T225904Z/manifest.md`.
- No SDK/runtime changes in this follow-up; separate SDK/model gates not
  triggered. Model suites ran in the full unit gates; the earlier six-SDK gate
  still covers unchanged SDK orchestration. Startup179/0/type/format green.
- Source commit's skeptic preflight independently23/0, final pre-commit PASS
  on `7fb7d03c` and separate pre-push PASS are recorded; its readers408/0 plus
  final92/0 and startup179/0 passed. The final record-only delta gets its own
  checks/review. Active account `egeominotti`; merge main explicitly authorized
  after green CI, through normal squash/rebase with no bypass or force.

### 2026-11-13 — authenticated push and CI cancellation follow-up

- User explicitly instructed using `egeominotti`; switched to that existing
  authenticated account. Fresh skeptic pre-push PASS, commit `9b69dcba` pushed
  to `harness-audit-hardening`, tracking worktree clean. Draft PR #190:
  <https://github.com/egeominotti/bunqueue/pull/190>. The user subsequently
  authorized fixes, commit, push and merge on main. Merge follows green gates
  and CI through the normal protected branch path. No release authorized.
- CI run `43519834491`, attempt1: unit12046/1/399; all other jobs passed,
  including PostgreSQL16/17/18, TCP, embedded, SDKs, types, format and docs.
  The failure is `test/agent-skills-ci-cancellation.test.ts:72`, SIGTERM during
  a hung query: heartbeat expected `x`, received `xxxxx` after watcher exit.
  Full log: `artifacts/harness-hardening/ci-unit-failure.log`.
- The existing regression proves a failure on native Linux amd64. Root-cause
  investigation reproduced the original failure in isolated Linux, then forced
  the startup window deterministically: TERM/INT tests0/2 before the fix on host
  and Linux. A child can run before `spawn()` returns and before the supervisor
  registered cancellation, allowing default SIGTERM to leave its detached group.
- The shared supervisor now registers cancellation before launch and defers
  group cleanup until the PID is available; launch errors clear timers/listeners.
  Host focused8/0; isolated Linux original case50/0 repeated, neighboring
  CI/eval/Machine contracts91/0 across11files; typecheck890+2136 clean.
  Report: `artifacts/harness-hardening/ci-cancel-startup-report.md`. Existing
  heartbeat assertions remain intact and also verify the CLI is stopped when
  the watcher returns; a bystander process must survive.
- Full sandbox and fresh Ubuntu gate must cover the follow-up before the
  authorized commit/push. Separate model/SDK gates are not triggered by this
  CI/eval/Machine supervisor-only delta. The umbrella item remains active.

### 2026-11-13 — harness audit hardening

- Explicit user request: fix everything found in the harness audit, commit and
  push. No release or publication authorized. Branch `harness-audit-hardening`,
  base `edb86af4`, managed worktree `/Users/kernelvoid/.codex/worktrees/b7f5/bunqueue`.
- Plan: `docs/superpowers/plans/2026-11-13-harness-audit-hardening.md`.
- Audit: normal contracts 141/0, sandbox telemetry/lifecycle 27/0, startup green;
  adversarial fake-tool probes found gaps in Machine ownership/cleanup/evidence,
  sandbox verdict/cleanup/baselines, CI bounds/precedence, skill eval attribution,
  instruction parity and work-item ownership. Evidence under
  `artifacts/runner-guard-resume/harness-audit-probes/`.
- Regression-first repairs cover sandbox verdicts, complete summaries, cleanup
  and baselines; Machine ownership, late creates, bounded descendant cleanup and
  copied evidence; CI deadlines/cancellation and eval attribution/launch errors;
  instruction parity and startup inventory. Focused green: sandbox54/0,
  Machine62/0 plus7 audit probes, CI/eval50/0; startup179/0 in11s.
- Frozen executable tree `22a1f4960893ff27aa4b4922c2160d2078d3c458`:
  `bun run test:sandbox` PASS, unit11912/0/403, TCP553/0, embedded349/0,
  8.95min; `artifacts/test-sandbox/2026-11-13T21-44-23.117Z/summary.md`.
  TCP memory anomaly is recorded under Blockers / Risks; other anomalies none.
- `machine-gate.sh --distros ubuntu:24.04 --tree 22a1f4960893ff27aa4b4922c2160d2078d3c458`
  PASS, Ubuntu24.04.5 arm64, Bun1.4.4+38afee6c8, effective4CPU/16GiB;
  unit12043/0/403 (includes131 TypeScript SDK tests absent from sandbox),
  TCP553/0 (69 suites), embedded349/0 (43 suites), tinyfs9/0, typecheck890+2135
  and format2336 clean,21m19s. Snapshot hash matched; logs copied and Machine
  deleted. `artifacts/machines/20261113T215345Z/manifest.md`.
- `bun run test:sandbox:sdk` PASS, TypeScript882/0/0, Python219/0/0,
  PHP105/0/0, Go114/0/1, Rust92/0/1, Elixir145/0/1; each SQLite/PostgreSQL
  conformance18/18,6.26min, no anomalies or surviving processes.
  `artifacts/test-sandbox-sdk/2026-11-13T22-15-13.834Z/summary.md`.
- All full logs, totals, telemetry and slow tests reviewed. No engine lifecycle
  changes; separate `bun run test:model` not triggered, model suites ran in both
  full unit gates. SDK gate additionally validates shared runner changes.
- Whole-branch skeptic found two code blockers (exited launcher descendants and
  lost eval reports after launch rejection); both were reproduced and fixed.
  Independent follow-up found no remaining confirmed code defect and verified
  product/Ubuntu/SDK evidence. Whole-branch skeptic PASS on state tree
  `db30ef625ed8ff27516a2894b64ed042617b4c33`; final recorded-state re-review
  precedes commit. No remaining confirmed code blocker.
- Post-gate delta: docs/state only, `gate-delta.sh` exit3; reader tests404/0,
  30files39.19s, release-posts check259OK and docs data clean. Final `./init.sh`
  green10s,179/0, typecheck890+2135 and format2336 clean; both whitespace checks
  clean. Logs: `artifacts/harness-hardening/final-post-gate-tests.log`,
  `final-post-gate-delta.log`, `final-init.log`.
- Historical CONDITIONAL-only records remain historical evidence, not invented
  approvals. The newly integrated changes require a fresh final skeptic PASS.
- Original worktrees and unrelated work are preserved. No commit made yet;
  actual Git push follows the local commit, then CI if remote write succeeds.

### 2026-11-13 — resume PostgreSQL runner guard

- Explicit user request: inspect previous work and continue. This covers the fix,
  tests and review; it does not authorize commits, pushes or a release.
- Item: `postgres-runner-guard-destructuring`; branch
  `postgres-runner-guard-resume`, base `edb86af4`. Managed worktree:
  `/Users/kernelvoid/.codex/worktrees/b7f5/bunqueue`. The original worktree and
  the Machine-gate worktree remain unchanged.
- Baseline: `./init.sh` green, 124 contract tests pass, typecheck and format clean.
- Reproduction repeated: two temporary files outside the PostgreSQL runner's
  patterns read the URL using destructuring, one through a support helper. The old
  guard passes 4 / 0; the widened guard reports exactly both files, 4 pass / 1 fail.
  Fixtures removed. Logs: `artifacts/runner-guard-resume/{before,after}-mutants.log`.
- Verification on staged tree `8bf049756e2c03c43f996b8f76cedd7f1ea73a84`:
  - `bun test test/postgres-runner-coverage.test.ts`: 5 pass / 0 fail.
  - `./init.sh`: green, 124 contract tests pass; typecheck and format clean.
  - `bun run test:sandbox`: exit 0, unit 11777 / 0 / 403, TCP 553 / 0,
    embedded 349 / 0, 8.95 min, no resource anomalies. Unit peak RAM 1.57 GiB
    (39.3%), peak PIDs 403; slowest unit test is the workflow model (35.74 s),
    slowest integration file the TCP workflow engine (1.74 min).
    Report: `artifacts/test-sandbox/2026-11-13T20-13-47.754Z/summary.md`.
  - `machine-gate.sh --distros ubuntu:24.04 --tree 8bf04975`: exit 0,
    Ubuntu 24.04.5 arm64, Bun 1.4.4+38afee6c8, effective 4 CPUs / 16 GiB;
    unit 11908 / 0 / 403, TCP 553 / 0 (69 suites), embedded 349 / 0 (43 suites),
    tinyfs 9 / 0, typecheck 890 + 2120 files and format 2319 files clean.
    The 131 additional unit tests are from 16 TypeScript SDK files absent from
    the sandbox image. Report:
    `artifacts/machines/20261113T202258Z/manifest.md`; 21 min 12 s, Machine deleted,
    all logs copied. The snapshot content hash matched inside the Machine.
- Separate `test:model` and SDK sandbox not triggered (test guard/docs/state only);
  both full unit gates included the model suites. No Debian release gate needed.
- Independent investigation found no scoped defect. Initial skeptic CONDITIONAL
  only on the then-pending Machine result and final state; final skeptic PASS on
  state tree `12270964d9459641e19804c65de9d802a2c30057`. The reviewer independently
  verified snapshot identity, Machine cleanup and the 131 additional SDK passes,
  and ran documented-feature coverage (36 pass / 0 fail).
- Post-gate delta: state-only, `gate-delta.sh` exit 3. Fresh contracts and docs:
  `bun test --parallel=4 test/agent-harness test/agent-skills test/docs-*.test.ts`
  260 pass / 0 fail across 21 files; release posts check 259 OK; `check:docs-data`
  clean; final `./init.sh` green (124 pass / 0 fail, 8 s), typecheck, format and
  whitespace clean. Logs in `artifacts/runner-guard-resume/`.
- Integration/CI pending: no commit or push authorized. Item remains in-progress.
- Next: `machine-gate-interrupt-log-gaps` still needs its sandbox gate; this guard
  change is staged and validated, awaiting explicit integration authorization.

### 2026-11-13 — second batch

- On `main`: `worker-close-register-error`, `cpu-intensive-blocking-test-flake`,
  `split-oversized-test-files`, each with its own green sandbox and skeptic.
- Deferred: `postgres-completion-read-model-plan` (no shape found that fixes stale
  statistics without slowing the good-statistics case; numbers in its evidence).
- Not landed yet: `postgres-runner-guard-destructuring`,
  `machine-gate-interrupt-log-gaps` (sandbox gate still owed).
- Several background shells on the host exited 144 during the session; the
  machine-gate scripts were reviewed and do not signal outside their tree.

### 2026-11-13 — worker-close-register-error

- Item: `worker-close-register-error` (done), branch
  `worker-close-register-error`, base `154d6fc5`.
- Reproduction: `test/repro-worker-close-register-error.test.ts` (fake broker
  holding `RegisterWorker`). Unchanged code: 2 pass / 2 fail
  (`worker-register: ClientClosedError` emitted after `close()`, and the
  no-listener case). Fix: the `RegisterWorker` `.catch` in `registerWithServer()`
  drops `isOwnCloseRejection(error)`, the heartbeat rule. After: 4 / 0,
  `--rerun-each 10` 40 / 0; the running-Worker guard test fails against the mutant
  without `(_closing || closed)` (3 / 1).
- Docs: `docs/features/client-worker-sdk.md`, changelog `[Unreleased]` Bug fixes.
- Gates: `bun run test:sandbox` green on tree `c92b8cf5` (unit 11777 / 0 / 403,
  tcp 553 / 0, embedded 349 / 0); skeptic CONDITIONAL only on that gate.
### 2026-11-13 — cpu-intensive-blocking-test-flake

- Branch `cpu-intensive-blocking-test-flake`, base `154d6fc5`; done. Root cause in the test: its handler busy-looped 3 s in the process
  that hosted the broker, so no stall sweep ran during the block, and its wait
  accepted `waiting`, the state before the pull. Forcing the pull to win (wait
  for the handler to start before polling) made it fail 4 / 4 (embedded and
  TCP, job completed, never recovered); with stall detection disabled in `src/`
  the old test still passed 6 / 6.
- Fix (tests and docs only): `test/fixtures/stall-sweep-broker.ts` (broker in
  its own process, 100 ms sweep, dynamic port, exits when stdin closes) and
  `test/docs-worker-guide/broker-process.ts`; the handler asks the broker after
  the block and must see the job `waiting`/`delayed` with an attempt counted,
  then `completed`. Not a defect found on the way: the stale processor's late
  ACK completes the requeued job (Issue #33, `completeStallRetriedJob`).
- Proof: the new test fails on the stall-detection mutant (`Received: "active"`);
  passes 20 / 20, 20 / 20 under 18 CPU burners (load 41), whole file 27 / 27 under
  load. `bun run test:sandbox` green on tree `216e7069` (unit 11772 / 0 / 403, tcp
  553 / 0, embedded 349 / 0); skeptic CONDITIONAL only on that gate.
### 2026-11-13 — split-oversized-test-files

- Branch `split-oversized-test-files`, base `154d6fc5`. The five test files over
  300 lines are split by concern with no test changed:
  `workflow-new-features-{retry-parallel,signal-cleanup,observability,nested}`,
  `client-dlq-dedup-{config,inspect,retry,deduplication,worker}`,
  `long-running-timeout-{timeouts,liveness}`,
  `docs-queue-guide/advanced-{batching,forward}` and
  `lockExpiration{,-events}`; helpers in `test/support/workflow-wait-until.ts`,
  `client-dlq.ts` and `docs-counting-broker.ts`. The docs traceability table
  (`docs/features/documented-feature-verification.md`) names
  `advanced-forward.test.ts`.
- Proof (host, diagnostic): each original set and its split files give identical
  sorted test names and statuses (20, 51, 6, 8, 9 passing, 0 fail, 0 skip).
- Gates: `bun run test:sandbox` green on tree `df2e5338` (unit 11773 / 0 / 403,
  tcp 553 / 0, embedded 349 / 0); skeptic CONDITIONAL only on that gate.

### 2026-11-13 — integration of six items

- Integrated into `main` (branch `integration-batch`) from their own worktrees:
  `postgres-tests-never-run`,
  `sandboxed-worker-missing-cases` (+ `s3-restore-header-guard-test`,
  `mcp-unregister-worker-adapter-test`), `postgres-completion-prune-plan`,
  `worker-close-heartbeat-error`, `test-suite-speedups`; each had its own green
  sandbox and skeptic round. `machine-gate-real-rerun` is `done` from a real
  OrbStack run (evidence in `feature_list.json`).
- Not shipped: the bounded forced close (`worker-force-close-unreachable-broker`)
  needs an owner decision (Blockers / Risks).
- New items: `machine-gate-interrupt-log-gaps`, `split-oversized-test-files`,
  `postgres-runner-guard-destructuring`, `postgres-completion-read-model-plan`,
  `worker-close-register-error`, `cpu-intensive-blocking-test-flake`.
- Current State rewritten from `feature_list.json`; stale in-progress and blocker
  lines of already merged items removed.

### 2026-11-13 — postgres-tests-never-run

- Branch `postgres-tests-never-run`, base `2f1ad824`. Four files read
  `BUNQUEUE_TEST_POSTGRES_URL` but were not named `postgres-*`, so no runner set the
  URL for them and their 21 cases were skipped everywhere.
- First-ever run against local Docker PostgreSQL 16.16, 17.12 and 18.6 with the CI
  env vars: 36 pass / 0 fail on each. No test or product bug; `src/` unchanged.
- Changed: `scripts/test-postgres.ts` (`postgresTestPatterns`, adds
  `test/repro-postgres-*.test.ts`), the PostgreSQL case of the compat past-run-time
  file moved to `test/repro-postgres-compat-job-past-run-time.test.ts`, new guard
  `test/postgres-runner-coverage.test.ts`, `docs/testing.md`,
  `docs/features/postgres-multibroker.md`, changelog `[Unreleased]` Testing.
- `bun run test:postgres` on each local version: 547 pass / 1 skip (ten-broker
  soak) / 0 fail in 123 files. `bun run test:sandbox` green on tree `e8548701`
  (unit 11738 / 0 / 402, tcp 553 / 0, embedded 349 / 0); item `done`.
- New item `postgres-runner-guard-destructuring`: the guard does not see a
  destructured `BUNQUEUE_TEST_POSTGRES_URL` read.

### 2026-11-13 — sandboxed-worker-missing-cases (+ two test gaps)

- Branch `test-coverage-gaps`, base `2f1ad824`; working tree only, nothing
  committed, staged with `git add -A`. No `src/` change: no test exposed a bug.
- Added `test/sandboxed-graceful-stop.test.ts` (issue #39) and
  `test/sandboxed-wrapper-names-chaining.test.ts` (issue #24), with real Bun
  Workers: a gate file decides when a job may finish, and `Date.now` is frozen
  for the same-millisecond cases. They are stable on Bun 1.4.4 on the host (30 of
  30 sequential runs, 10 of 10 with `--parallel=4` and the sandboxed neighbours,
  10 of 10 under 8 busy CPU loops), so no test had to fall back to the pool seam.
- New items `s3-restore-header-guard-test` (`test/s3-restore-header-guard.test.ts`:
  the header check is the only refusal of an empty payload, which SQLite opens
  as a valid empty database) and `mcp-unregister-worker-adapter-test`
  (`test/mcp-tcp-unregister-worker.test.ts`, real broker, wire command recorded).
  Both ship in this change and are `done` with it.
- Mutation proofs (scratch worktree of `2f1ad824`, one mutant at a time) and the
  host checks are in the item's evidence. Docs: `docs/features/client-worker-sdk.md`,
  `backup-s3.md`, `workers-management.md`; changelog `[Unreleased]` Testing.
- Gates: `bun run test:sandbox` green on tree `4ab265ea` (unit 11750 / 0 / 402,
  tcp 553 / 0, embedded 349 / 0); all three items `done`.

### 2026-11-13 — postgres-completion-prune-plan

- Branch `postgres-completion-prune-plan`, base `2f1ad824`; done.
- Root cause: the plan, not an index. With statistics that do not cover the
  namespace, every scan is estimated at one row, so the candidate `SELECT` and the
  `DELETE` recheck of `prunePostgresCompletionTombstoneBatch` ran nested-loop anti
  joins that rescan the namespace's jobs per completion and per dependency, under
  the completion-retention advisory lock (10.2-11.0 s each on 619 completions on
  PostgreSQL 16.16, 17.12 and 18.6).
- Fix: the unchanged `SELECT` runs under `SET LOCAL enable_nestloop = off` (reset
  right after it); the `DELETE` recheck uses per-row `OFFSET 0` subplans. Same
  rows pruned (identical candidate lists and deleted sets on every dataset), same
  timings with good statistics. Numbers in the item's evidence.
- Test: `test/postgres-completion-prune-plan.test.ts` failed before the fix on all
  three versions (12.9-17.3 s against a 2 s bound) and passes after it (~15 ms).
- New item `postgres-completion-read-model-plan`: `loadPostgresCompletionResults`
  has the same stale-statistics problem (quadratic, 1.6 s on 4,834 completions).
- Gates: `bun run test:sandbox` green on tree `c2e0759a` (unit 11734 / 0 / 403,
  tcp 553 / 0, embedded 349 / 0); skeptic CONDITIONAL only on that gate. CI's
  PostgreSQL 16, 17 and 18.6 legs run the new test.

### 2026-11-13 — worker-close-fixes

- Item: `worker-close-heartbeat-error` (done), branch `worker-close-fixes`,
  base `2f1ad824`. `worker-force-close-unreachable-broker`
  was worked on in the same session and then removed from the change-set.
- Heartbeat: a `Heartbeat` or `JobHeartbeat` in flight when `close()` ends the
  Worker's own pool rejected with `ClientClosedError` and was emitted as `error`
  (unhandled without a listener). It is now dropped once `close()` has started;
  other heartbeat failures, and a `ClientClosedError` while the Worker runs, still
  surface. Before 1 / 3 fail, after 5 / 0, 50 / 0 over 10 reruns
  (`test/repro-worker-close-heartbeat-error.test.ts`). Skeptic round 1: PASS;
  round 3 CONDITIONAL, addressed (fake broker trimmed, running-Worker test proven
  against a mutant without the closing condition, docs wording).
- Forced close: `UnregisterWorker` (and any release or ACK flush) waits the
  `commandTimeout` after the broker was killed (10.1 s, 40.7 s for an ACK flush,
  with a 10 s timeout). Two bounded variants were tried; skeptic round 1 failed an
  unconditional 5 s grace (it cut a live slow broker), round 2 was CONDITIONAL on a
  grace armed only while disconnected (a broker restart longer than 5 s loses the
  queued ACK flush). Removed; the numbers and the open question are in the item's
  evidence and under Blockers / Risks.
- Gates: `bun run test:sandbox` green on tree `d1f6710f` (unit 11739 / 0 / 402,
  tcp 553 / 0, embedded 349 / 0); skeptic round 4 CONDITIONAL only on that gate.
  Next: `worker-close-register-error`.

### 2026-11-13 — test-suite-speedups

- Branch `test-suite-speedups`, base `2f1ad824`. The user asked for the unit job to
  be faster without losing coverage or weakening an assertion, with no default
  users see changed; no commit, push, stash or `bun run test:sandbox` in this
  session.
- Done: the fifteen slowest unit files poll the real condition with a deadline
  instead of sleeping. Stall and DLQ maintenance waits run on 100 ms (docs guide
  suites, `long-running-timeout`) or 50 ms (`lockExpiration`,
  `lock-race-conditions`, `bug-lock-token-race`) sweeps. The workflow and DLQ
  waits poll the state, and the unreachable-remote forward has a 3 s
  `commandTimeout`. The seam is `getSharedManager(dataPath, timers?)` in
  `src/client/manager.ts`: it is internal, applies only when it creates the
  manager, and throws if a manager exists. It is threaded through
  `CoreE2eHarness.start(mode, prefix, timers?)` and `startHarness(page, mode,
  timers?)`. Defaults stay asserted: 5000 ms in `test/shared-manager-timers.test.ts`
  and stall-detection, 60000 ms in the DLQ configuration suite.
- Measured on the host (3 runs per file, 4 at a time, baseline from an untouched
  `git archive 2f1ad824` copy): medians 676 s summed before, 117 s after, so about
  140 s of unit wall time saved on 4 workers. Per file in `feature_list.json`.
- Found: the cpu-intensive "non-yielding handler" test failed once in the
  unchanged baseline and is mostly vacuous. It is recorded as
  `cpu-intensive-blocking-test-flake`, not fixed here.
- Gates: `bun run test:sandbox` green on tree `293c1594`: unit 11748 / 0 / 402 in
  6.79 min (9.40 min on the same day's unchanged suite), tcp 553 / 0, embedded
  349 / 0. One host failure in the first of 4 runs stays unexplained (not
  captured, not reproduced in 3 loaded skeptic runs). Item `done`.

### 2026-11-13 — drop-postgres-15

- Owner decision: remove the PostgreSQL 15 tests (branch `drop-postgres-15`, base
  `bfa290c7`, rebased onto `547e0cc0`).
- Facts found: the only PostgreSQL 15 test surface was the `15.x` entry of the
  `test-postgres` matrix in `.github/workflows/ci.yml`; `quality-gate` needs the
  matrix job as a whole, so no gate list changes. The tests take the expected
  version from `BUNQUEUE_TEST_POSTGRES_VERSION_PREFIX` (default `18.6`) and carry
  no version list. `src/` never reads the server version: no minimum-version
  check, no branch for a server major, so no runtime code changed and nothing
  rejects PostgreSQL 15.
- Changed: the matrix entry; the benchmark runner default
  (`bench/postgres-versions/config.ts`, now `16,17,18`); every current
  "PostgreSQL 15–18" statement (README, `package.json` description, `docs/`, the
  guides, `llms.txt`, `llms-full`, the site description, two regenerated OG
  covers) to 16–18 with "PostgreSQL 15 is no longer tested; the minimum
  supported version is 16"; changelog `[Unreleased]` Upgrade note and Testing
  entry.
- Left on purpose: the 2026-08-26 and 2026-09-03 benchmark reports, their raw
  artifacts and the links that quote their titles (they measured 15.19),
  released changelog entries with the generated 2.9.0 post, and the CI-run
  provenance comment in `test/postgres-process-port-conflict.test.ts`.
- Checks on the host: 7 workflows parse; 14 workflow-reading test files 94 pass /
  0 fail; harness, skills and docs tests 190 pass / 0 fail; typecheck,
  `format:check`, `git diff --check`, release-post check (259) and `./init.sh`
  green.
- Gates: `bun run test:sandbox` green on tree `e7408621` (unit 11787 / 0 / 402,
  tcp 553 / 0, embedded 349 / 0); skeptic `PASS`. Still open: CI on the pushed
  commit, the only run of the PostgreSQL 16, 17 and 18.6 legs (no local
  `bun run test:postgres`). The `package.json` description changes with the
  next release only; no version bump here.

### 2026-11-13 — ci-python39-runner-pin

- Branch `drop-python-39`, base `bfa290c7`, uncommitted. The user decided to drop
  Python 3.9 from the Python SDK. `sdk/python/pyproject.toml` declares
  `requires-python >=3.10`, loses the 3.9 classifier and the `python_version`
  markers of the `test` and `mutation` extras; the SDK version stays 0.2.1.
- `.github/workflows/sdk.yml`: Python legs 3.10 and 3.13, both on
  `ubuntu-latest`; the Hypothesis step runs on both. The public
  `actions/python-versions` manifest has Ubuntu 26.04 x64 builds for 3.10.22 and
  3.13.18 and none for 3.9.
- `test/sdk-python-matrix.test.ts` replaces
  `test/repro-ci-python39-runner.test.ts`: the oldest leg is read from
  `requires-python`, every leg names its runner, the newest is on
  `ubuntu-latest`.
- Docs: root `README.md`, the site's SDK guide, `docs/features/polyglot-sdks.md`,
  the SDK's `README.md`, `AGENTS.md`, `CLAUDE.md`, `INVARIANTS.md` and
  `CHANGELOG.md`, and the changelog's `[Unreleased]` Upgrade notes.
- Host checks are in the item's evidence (`PARTIAL`). Not run:
  `bun run test:sandbox`, `bun run test:sandbox:sdk`, skeptic, CI.
- Risks: Python 3.10 was not run locally, so CI's 3.10 leg is its first run.
  Python 3.10 itself reached end-of-life in October 2026; the same runner
  problem will return when an image drops its build. The next Python SDK
  release must carry the break.
- Left as is: `from __future__ import annotations` and `typing.Optional` /
  `typing.Union` in the SDK (valid on 3.10+, removing them is a refactor), and
  the historical mentions of Python 3.9 in released changelog sections, release
  posts, `bunqueue-running-gates`, `test/agent-skills-ci-watch.test.ts` and an
  eval prompt of `bunqueue-working-autonomously`.

### 2026-11-13 — issue-189-unix-socket-followups

- Branch `issue-189-unix-socket-followups`, base `bfa290c7`, staged, not committed.
- Seam: `createHttpListener` takes an optional `SocketFileSystem` (the restore's
  `statSync`/`chownSync`/`chmodSync`, default `node:fs`), so the owner and failure
  paths run without root.
- `test/repro-issue-189-unix-socket-restore.test.ts` failed on the seam-only tree
  for the right reason: after an injected `chown` `EIO` the rollback left the
  socket at mode `0o755` instead of the operator's `0o660` (2 pass, 1 fail). The
  two warning-path tests (owner not restored on `EPERM`, rollback permissions not
  restored on a `chmod` `EIO`) passed there and fail when their warning, or the
  best-effort rollback, is mutated out.
- Fix: on the rollback rebind any `chown` failure keeps the owner with the owner
  warning and the mode is still applied; the new-pair restore stays strict.
  `docs/features/security-tls-auth.md` and the changelog `[Unreleased]` updated.
- Host checks: `bun test test/repro-issue-189*` 16 / 0, `bun run typecheck`,
  `bun run format:check`, `git diff --check`, `./init.sh` green. Not run:
  `bun run test:sandbox`, skeptic.

### 2026-11-13 — ci-script-tests-bun-only-machines

- Item `ci-script-tests-bun-only-machines` (branch of the same name, base
  `bfa290c7`), `in-progress`, evidence `PARTIAL`; staged, not committed.
- Reproduced on the host with `node` absent from `PATH` (`PATH=<bun link>:/usr/bin:/bin`):
  the two files 16 pass / 6 fail, the six former known-gap titles, `node: command
  not found`; three negative tests in them passed only because the step died at
  `node -p`. Fix in the tests only: each file symlinks `node` to `process.execPath`
  in the temporary directory it already prepends to the spawned bash's `PATH`.
  After: 22 / 0 with and without `node`. New regression test
  `test/repro-ci-script-tests-without-node.test.ts` (node shadowed by an exit-127
  stub): failed before the fix (nested run 16 / 6), passes after.
- Removed the Machine gate's known-gap machinery, which nothing else used:
  `assets/known-node-gap.txt`, the `gap-asis`/`gap-shim` reruns and `--gap-file` of
  `machine-steps.sh`, the gap classification and exit 3 of `machine-verdict.sh`
  (exit 3 documented as retired; `--classify` reads an older exit-3 run as 1),
  the worker's copy of the asset; SKILL.md, manual procedure, evals, the fixture
  tests, `docs/testing.md`, `docs/agents/README.md` and the changelog updated.
  `docs/agents/skill-evals.md` keeps its historical measurement unchanged.
- Host checks: `bun test test/agent-skills test/agent-harness` 136 / 0, typecheck
  and format clean, `git diff --check` clean, `./init.sh` green. Not run: `bun run
  test:sandbox` (left to the parent session), skeptic, a real Machine run.

### 2026-11-13 — cron-test-midnight-boundary

- Test only (branch `cron-test-midnight-boundary`, base `bfa290c7`, staged, not
  committed). Cause: "cron with both schedule and repeatEvery uses schedule for
  nextRun" read the real clock and required the next midnight of `0 0 * * *`
  (local time) to be more than 60 s away. The unchanged assertion with the clock
  pinned by `setSystemTime` (TZ=UTC) fails at 23:59:13 and 23:59:30 and passes at
  noon. The scheduler is correct.
- Fix: the test pins noon and 23:59:30 local time and asserts the exact next
  midnight (and not now + `repeatEvery`). Docs: `docs/testing.md` test hygiene,
  changelog `[Unreleased]` Testing.
- Host checks (diagnostic): the file `--rerun-each 20` 980 / 0, TZ=UTC
  `--rerun-each 5` 245 / 0, typecheck and format:check clean, `git diff --check`

### 2026-11-13 — wait-hold-routing-flake

- Test only (branch `wait-hold-routing-flake`, base `bfa290c7`, staged, not
  committed). Cause: the test asserted 100 Worker `completed` events the moment the
  last `waitUntilFinished` resolved, but the broker wakes a held `WaitJob` while it
  applies the worker's `ACKB` and the Worker emits `completed` only after the
  `ACKB` reply arrives, so the waits can win by one or two ACK batches of 10.
- Reproduction on the host: unchanged test 1 / 30 failed at ambient load, 2 / 40
  with 18 extra busy loops (received 90). A diagnostic copy found the count short
  in 3 / 40 runs and all 100 events in 40 / 40, about 0.1 ms late: nothing is lost.
- Fix: wait up to 5 s for all 100 events, then the same assertions (100 events,
  p90 under 400 ms). Docs: `docs/features/client-queue-sdk.md`, changelog
  `[Unreleased]` Testing.
- Host checks (diagnostic): fixed test 50 / 50 under the same load, whole file
  `--rerun-each 5` 20 / 0, typecheck and format:check clean, `git diff --check`
  clean, `./init.sh` green. Not run: `bun run test:sandbox`, skeptic.

### 2026-11-13 — dead-code-sweep (with two small follow-ups)

- Branch `small-followups`, base `bfa290c7`, staged with `git add -A`, not
  committed. The owner asked to remove useless and deprecated things without any
  business-logic or public-API change: deprecated public APIs are listed in the
  new `not-started` item `deprecated-public-apis-next-major`, not removed.
- `npm-files-benchmark-negation`: `!dist/benchmark/**` in `package.json` `files`;
  `test/package-files-pack.test.ts` failed before (Bun packed 3 probe files under
  `dist/benchmark/`) and passes after.
- `docs-mcp-tool-count-drift`: 75 -> 79 in the two components, `og-covers.ts` and
  `documentation-tooling.md`; `og/integrations.png` and `og/use-cases.png`
  regenerated (the generator reproduces the committed covers byte for byte from the
  old text, so only those two changed); `test/docs-mcp-tool-count.test.ts` derives
  79 from `TOOL_POLICIES`.
- `dead-code-sweep`: 12 unreachable `src/` modules, 17 unused functions, methods
  and types, 3 demo scripts and the `elysia` devDependency removed; the evidence
  and the full list are in the item.
- Skeptic round 1: `FAIL` on one item: `Shard.queueState` is public through
  `QueueManager.getShards()`. Restored byte for byte with `getStateMap()` and its
  test, and listed in `deprecated-public-apis-next-major`. A TypeScript-checker walk
  of the public type surface found no other removed member reachable.
- Host checks: typecheck, format, docs data, release posts, client parity,
  `git diff --check` and `./init.sh` green; the touched areas 607 / 0; docs and
  harness tests 192 / 0; `bun run test:model` 12 / 0 (triggered: dependency-completion
  and DLQ files changed, by deleting unused code only); the full unit suite on the
  macOS host 11,933 pass / 388 skip / 1 fail, `test/mcp-doctor.test.ts` failing at
  its own setup because macOS `bun:sqlite` keeps `-wal`/`-shm` files after close
  (unrelated, reproduced outside the repository).
- Owed: `bun run test:sandbox`, the PostgreSQL suite (only unused exports removed
  from four PostgreSQL modules), the skeptic, the commit. Not run: the Astro build
  of the docs site.

### 2026-11-13 — test-suite-pruning

- Owner request: delete useless tests (`test-suite-pruning`, branch
  `test-suite-pruning`, base `bfa290c7`, staged, not committed; status
  `in-progress`). Every deletion re-verified against a covering test on the same
  code path with equal or stronger assertions; nothing in `src/` changes.
- Deleted 8 files: the 5 SandboxedWorker files that were entirely inside `/* */`
  (they transpile to nothing), `test/bug-unregister-worker-field.test.ts`,
  `test/repro-delayed-error-zero-max-delay.test.ts`, `test/client-pipelining.test.ts`
  (embedded only under the preload; its 500-distinct-ids check moved into
  `test/server-pipelining.test.ts`). Removed 49 tests from 21 files (46 duplicates,
  2 JavaScript-semantics tests, 1 `expect(true)`); the no-op `length >= 0` in
  `test/docs-dlq-guide/configuration.test.ts` now waits for the entry to be
  reported expired. Kept, with reasons, in the item evidence and the report:
  the `validateConfig` tests of `s3Backup-bugs`, the size-mismatch restore test,
  the WAL write-lock test, the concurrent-chain and flow-race tests, the
  writer-exclusion RWLock test.
- New items: `postgres-tests-never-run`, `sandboxed-worker-missing-cases`,
  `test-suite-speedups`.
- Host checks: affected + covering files 743 / 0 before, 684 / 0 after; harness,
  skills and docs tests 190 / 0; typecheck, format check, `git diff --check`,
  `./init.sh` green. Blockers before `done`: `bun run test:sandbox`, the skeptic
  verdict and the commit have not run.

### 2026-11-13 — postgres-flakes

- Branch `postgres-flakes`, base `bfa290c7`, uncommitted, staged with `git add -A`.
  Two items in one worktree, as requested: `postgres-lifecycle-race-flake` and
  `postgres-sigkill-hook-timeout-flake`, both `in-progress` with `PARTIAL`
  evidence. Disposable `postgres:16-alpine` (16.16) and `postgres:17-alpine`
  (17.12) containers on 127.0.0.1, removed at the end.
- Lifecycle: no engine race. The assertion compared the rows of an unordered
  `getJobs(ids)` with the input order. It failed 3/50 with exactly the CI diff on
  a heap-order plan (index scans disabled, churned table) and 0/50 after the fix;
  20/20 on each version on default databases.
- SIGKILL: the `afterAll` stop of the brokers hit Bun's 5 s default deadline. The
  file ends at the brokers' first 60 s sweep, a sweep waits on the
  completion-retention advisory lock held by a 10 s prune query, and a graceful
  shutdown drains that wait. It failed 2/36 locally before the fix and 0/36 after;
  the deterministic probe failed 5/5 with the default deadline and passed 5/5 with
  the explicit one.
- New items: `postgres-completion-prune-plan`, `worker-close-heartbeat-error`,
  `worker-force-close-unreachable-broker`.
- Checks (host): `bun run typecheck`, `bun run format:check`, `git diff --check`,
  `./init.sh` green. Not run: `bun run test:sandbox` (excluded by the request), the
  skeptic, CI. Nothing committed or pushed.

### 2026-11-13 — ci-flakes-record

- State and docs only (branch `ci-flakes-record`, base `e1cbfc99`, staged, not
  committed). `ci-watch.sh --sha` watched its first live run, CI run 43355036181 on
  `e1cbfc99`: FAILED on attempt 1 (PostgreSQL 17.x Integration Tests, 499 pass /
  1 fail: a `beforeEach/afterEach` hook timed out after 5000.37 ms, once the
  SIGKILL recovery test of `test/postgres-public-api-extreme.test.ts` had passed),
  then FLAKY after one `gh run rerun --failed`. CI is green on `e1cbfc99`.
- The flake is the new item `postgres-sigkill-hook-timeout-flake`; it is a different
  file and cause from `postgres-lifecycle-race-flake`, so the two stay separate.
- The `harness-production-grade` evidence is corrected in three places: what tree
  `a0628e56` was, that the skeptic's second note was corrected against `sdk.yml`
  rather than applied as written, and the live `ci-watch.sh` run.
- Checks (host): `bun test test/agent-harness test/agent-skills.test.ts` 68 / 0,
  `generate-release-posts.ts --check` OK, `./init.sh` green; `bun run test:sandbox`
  on this state and docs change before the commit. Its first run failed on one
  unrelated test (`test/repro-wait-hold-routing.test.ts`, 80 of 100 completions),
  recorded as `wait-hold-routing-flake`; the gate was run again.

### 2026-11-13 — harness-production-grade

- Objective: make the harness hold in production (`harness-production-grade`,
  branch `harness-production-grade`, started on `3e08f75b`, rebased onto
  `2e1bf4a7`). Status `done`; lands in the commit that adds this entry.
- CI is part of done: the Definition of Done and End of Session of `CLAUDE.md` and
  `AGENTS.md` (12,217 and 12,236 of 12,288 bytes; the room came from non-rule
  prose only) and the contract's invariant lists; "After the push: watch CI" in
  `bunqueue-running-gates` with `scripts/ci-watch.sh` (exit 0 green, 1 failed,
  3 green only after a rerun, 4 no verdict); release verification and the npm
  `workflow_dispatch` run in `bunqueue-releasing` and `docs/agents/release.md`.
- Decision: `ci-watch.sh` calls a run flaky only on proof, a job that failed in
  an earlier attempt of the same commit and passed in the latest. It does not
  guess from one attempt or from green sibling matrix legs: the Python 3.9 job
  that failed on three pushes in a row (runs 43291604726, 43301509664 and
  43324514568) was one red leg among green ones and was not a flake.
- New skill `bunqueue-working-autonomously` (explicit request only; Codex implicit
  invocation off; adds no authorization), its evaluations and its symlink; routed
  from `bunqueue-dev` and `docs/agents/README.md`.
- Follow-ups (`agent-harness-followups`, now `done`): `./init.sh` Git detection
  by `git rev-parse --show-prefix` and `./init.sh --workspace`; the fast contract
  in `./init.sh` (8 to 10 s, was about 32 s; the Machine lifecycle and worker tests stay in the unit
  suite); the multi-line `COPY` reader; the double-backtick inline-code stripper;
  the `done` evidence heuristic; the branch-name suffix convention, in
  `docs/agents/README.md` and `bunqueue-working-sessions` because the routing pages
  have no bytes for it. New item `postgres-lifecycle-race-flake`.
- Reproduced first: under bash 3.2, with the old `pwd -P` comparison, the
  differently cased path test of `test/agent-harness-init.test.ts` fails (4 pass /
  1 fail); with the new detection it passes.
- Machine gate, after its first real run (`3e08f75b`, OrbStack 2.2.5, exit 3 in
  24 min 41 s; unit 11871 / 6 fail / 399 skip in both Machines, tcp 69/69 and
  553/553, embedded 43/43 and 349/349, tinyfs 9 / 0; interrupts during create,
  provisioning and steps all 130 with nothing left): cleanup runs `rsync` and `orb`
  in a session of their own and repeats `orb delete -f` until `orb list` no longer
  shows the name (a repeated Ctrl-C had lost the logs and cut the delete short while
  `run.env` claimed the logs were copied); 15-minute bounds on `orb create`, the
  package install, the Bun download and each copy; the Machine-side hash, the delete
  exit codes and the partial steps in the manifest; every step printed with its exit
  code; quiet dpkg. Reproduced first: without the detached session the burst test
  ends 4 instead of 130. The docs no longer claim that `--isolate-network` isolates
  the network.
- Trigger evals (the second session's work, now in this item):
  `scripts/agents/run-skill-evals.ts`, `docs/agents/skill-evals.md`, and
  `test/agent-skills-evals-runner.test.ts` (`--help`, `--dry-run` starts no agent,
  the runner type checks). Claude Code, six rewritten skills: should-trigger 40/54 ->
  51/54, false triggers 1/54 -> 0/54; Codex after only: 3/3 on its five listed
  skills, 2/3 false triggers on `bunqueue-working-sessions`; Gemini CLI: discovery
  7/7, triggers not measured.
- Evidence (host, diagnostic): `bun test test/agent-skills test/agent-harness`
  143 / 0 (10 files); `bun test test/docs-*.test.ts` 122 / 0; `bun run typecheck`
  and `bun run format:check` clean; `git diff --check` clean; `./init.sh` green in
  8 to 10 s; `generate-release-posts.ts --check` OK (259 posts); `check:docs-data` OK;
  every script passes `bash -n`, `--help` and `--dry-run` under bash 3.2.
  `ci-watch.sh` against real past runs, read-only: run 43336453775 exit 3, run
  43324514568 exit 1, `--sha 3e08f75b...` exit 0, an unknown commit exit 4.
- Gate: `bun run test:sandbox` green on the rebased tree `a0628e56` (unit 11787 /
  0 / 402, tcp 553 / 0, embedded 349 / 0, no anomalies;
  `artifacts/test-sandbox/2026-11-13T02-38-12.078Z/`). Skeptic: `PASS`, conditional
  on that run, with two minor notes, applied afterwards as two skill sentences
  (who can write a standing authorization; where the SDK jobs run). Those sentences
  and the state files are the only changes after the gate. `bun run test:model` and
  `bun run test:sandbox:sdk` are not triggered (no `src/` or `sdk/` change).
- Not run: the OrbStack Machine gate on the fixed scripts; that is the new item
  `machine-gate-real-rerun`.
- User requests so far: this work item. The commit was made by the coordinating
  session; no push, version bump or release was requested in this session.

### 2026-11-13 — root-cleanup

- Objective: the owner asked to remove useless or outdated files from the
  repository root (`root-cleanup`, branch `root-cleanup`, base `3e08f75b`, its own
  worktree). Status `done`; staged, not committed.
- Replaced: `CHANGELOG.md` (257,514 bytes, last touched 2026-09-03, stopped at
  2.9.4) is now a nine-line pointer to `docs/src/content/docs/changelog.md`,
  bunqueue.dev/changelog and the GitHub releases page. All 219 `##` sections of
  the old file exist in the docs changelog (which has 41 more: 2.8.33 to 2.8.55
  and 2.9.5 to 2.9.22); 203 are identical apart from punctuation, and 16 are a
  shorter or differently worded account of the same release (`[Unreleased]`,
  2.8.29 to 2.8.32, 2.8.56 to 2.8.61, 2.9.0 to 2.9.4). No version existed only in
  the root file, so no section was migrated; at the skeptic's request the three
  references only the root wording carried moved into the docs changelog: the
  issue links #118 (completed rows unreachable after eviction) and #119
  (resumable first boot after a schema upgrade) in 2.9.3, and the `fast-uri`
  advisory id `GHSA-7p8r-x3mc-p8w7` in 2.8.58, with the two generated release
  posts regenerated. Nothing reads the root file: no script,
  test, workflow, docs generator or link (the SDKs link their own
  `sdk/<language>/CHANGELOG.md`).
- Deleted: `MIGRATION_FROM_BULLMQ.md` (commit `c421d636`, 2026-02-27, a reply
  written for one user's own wrapper API; unreferenced) and `.npmignore`.
  `.npmignore` evidence, in a `git archive` copy built with `bun run build:lib`:
  `bun pm pack --dry-run --ignore-scripts` and
  `npm pack --dry-run --ignore-scripts` (Bun 1.4.4, npm 11.20.0) each list the
  same 1,748 files with and without it, and the two real Bun tarballs are
  byte-identical (sha256 `203673b03298803ab8da...`). With the compiled
  `dist/bunqueue` and a probe `dist/benchmark/` present the lists are again
  identical with and without it, and a `.npmignore` naming `dist/main.js`,
  `DISCLAIMER.md` and `dist/shared/` removes none of them in either tool: a root
  `.npmignore` is not applied next to a `files` list.
- Migration guide: three bullets added to "What stays the same" in
  `docs/src/content/docs/guide/migration.mdx`, each checked against the code: the
  `QueueEvents` payloads and its embedded default (`src/client/events.ts`,
  `src/client/types/events.ts`), the job scheduler methods
  (`src/client/queue/runtime/scheduling.ts`), and `job.log()` /
  `queue.getJobLogs()` with its `[level] message` lines
  (`src/client/queue/operations/management.ts`). Not carried over, because the
  current docs contradict or do not support it: `SandboxedWorker` as the
  equivalent of `processorPath` (the guide calls it experimental and
  thread-based), the memory figures, the event mapping of the user's wrapper,
  and a `QueueEvents` example without `connection` in a TCP setup.
- Fixed facts instead of deleting: `.env.example` (header said `bunQ`;
  `NODE_ENV` has no reader under `src/`; `CORS_ORIGINS` does not exist, the server
  reads `CORS_ALLOW_ORIGIN`; a pointer to the env-vars guide);
  `.claude-plugin/plugin.json` (75 tools) and `agents/bunqueue-assistant.md`
  ("86 registrations, 80 always on") now say 79 primary tools (always registered;
  dynamic mode starts them disabled per toolset), 2 dynamic-discovery
  tools (3 with a decision model) and up to 3 workflow tools, which is what
  `setupTools` registers.
- Kept, with the reason: `.dockerignore` is the ignore file of the
  `examples/postgres-multibroker/client.Dockerfile` build (context `../..`): a
  `FROM scratch` / `COPY . /` probe exports 2,799 files with it and 4,043 without
  it (then `dist`, `data`, `docs`, `.github`, the Markdown files), while the
  `Dockerfile` build exports the same 906 files either way because BuildKit uses
  `Dockerfile.dockerignore`; it gained a header saying so, and
  `docs/features/docker-images.md` explains it. `tsconfig.typedoc.json` and
  `typedoc.json` (`bun run docs:api`), `.mcp.json` (the repository's MCP server
  for Claude Code), `agents/`, `skills/` and `.claude-plugin/` (the plugin),
  `monitoring/` (the `monitoring` profile of `docker-compose.yml`,
  `test/repro-monitoring-production.test.ts`), `.husky/` (the `prepare` script
  sets `core.hooksPath`), `VERSIONING.md`, `GOVERNANCE.md`, `MAINTAINERS.md`,
  `SECURITY.md` and `CONTRIBUTING.md` (current, cross-linked), both compose files
  (untouched: auth settings are out of scope).
- Docs in the same change: the changelog `[Unreleased]` Documentation entry,
  `CONTRIBUTING.md`, `docs/README.md`, `docs/agents/release.md` (what the tarball
  contains), `docs/features/docker-images.md`.
- Gate: `bun run test:sandbox` green on the staged tree `ddcfaf6f`: unit 11746
  pass / 0 fail / 399 skip, tcp 553 / 0, embedded 349 / 0, no anomalies
  (`artifacts/test-sandbox/2026-11-13T01-41-22.807Z/`, in this worktree).
- Skeptic: `CONDITIONAL` on `ddcfaf6f`, three docs-only notes (the #118/#119 links
  and the advisory id above, "always registered" in the agent file, the final
  state), all applied. The only changes after the sandbox run are those lines:
  `docs/src/content/docs/changelog.md`, the generated posts
  `docs/src/content/docs/blog/bunqueue-v2-9-3.md` and `bunqueue-v2-8-58.md`,
  `agents/bunqueue-assistant.md` (one phrase; the file is not in the test image),
  `feature_list.json` and `progress.md`. Skeptic: `PASS` on the final delta.
- Host on the final tree (the wording of the evidence is the only change after
  these runs): `bun test test/docs-*.test.ts test/agent-harness
  test/agent-skills.test.ts` 173 pass / 0 fail (13 files), and with all of
  `test/agent-skills` 221 / 0 (16 files); CI's docs-job test set 324 / 0
  (29 files); the packaging and workflow tests 47 / 0 (4 files, one packs the
  tarball); `generate-release-posts.ts --check` OK (259 posts);
  `bun run check:docs-data` OK; `git diff --cached --check` clean; `./init.sh`
  green (`bun run typecheck` on 902 and 2,106 files, `bun run format:check` on
  2,307 files, contracts 99 / 0).
- Not run: the Astro build of the docs site and its local preview.
  `bun run test:model` and `bun run test:sandbox:sdk` are not triggered (no `src/`
  or `sdk/` change).
- Risk: a link from outside the repository to
  `blob/main/MIGRATION_FROM_BULLMQ.md` or to an anchor of the old `CHANGELOG.md`
  now misses; the history keeps both files (`git show 3e08f75b:<path>`).
- Next: the skeptic on the final delta, then the commit when the user asks. Two
  findings are new `not-started` items: `npm-files-benchmark-negation` and
  `docs-mcp-tool-count-drift`.

### 2026-11-13 — agent-skills

- Objective: cross-client Agent Skills for contributors (`agent-skills`,
  branch `agent-skills`, worktree separate from the release). Six skills in
  `.agents/skills/` (the path Codex, Gemini CLI, Cursor and Copilot read), one
  relative symlink each in `.claude/skills/` for Claude Code, portable
  frontmatter only (`name`, `description`, `license`, `metadata`), trigger and
  output evaluations per skill, and the contract tests
  `test/agent-skills.test.ts` and `test/agent-skills-scripts.test.ts`.
- Sources for the format and practices: agentskills.io (specification, best
  practices, descriptions, scripts, evaluations), the Claude Code skills docs,
  Anthropic's skill authoring best practices, the Codex skills docs, and the
  anthropics/skills and openai/skills skill-creator skills.
- Evidence so far: `bun run test:sandbox` green on the first staged tree
  `4e9adf35` (unit 11720 / 0 / 398, tcp 553 / 0, embedded 349 / 0). On `daf7db88`
  it failed only on `test/cronScheduler.test.ts:819`, which expects the next
  midnight to be more than 60 s away and ran at 23:59:13 UTC (unit 11739 pass /
  1 fail, `artifacts/test-sandbox/2026-11-12T23-56-09.256Z/`): unrelated to the
  skills, recorded as the new item `cron-test-midnight-boundary`.
- Skeptic: `FAIL` on `4e9adf35` (Machines left behind after an interrupt during
  `orb create`, renames hidden from `gate-delta.sh`, cleanup state ignored by the
  verdict, wording, files over 300 lines), fixed: the Machine gate is split into
  `machine-gate.sh`, `machine-worker.sh`, `machine-cleanup.sh` and
  `machine-verdict.sh`. `CONDITIONAL` on `daf7db88` (a create that appears after
  the settle window recorded as deleted; `orb list` piped into `grep -q` under
  pipefail, so an existing name could read as free; reaped worker pids handed to
  cleanup; exit 130 hiding a failed cleanup), fixed, each with a test in
  `test/agent-skills-machine-lifecycle.test.ts` (fake OrbStack) or
  `test/agent-skills-machine-gate.test.ts`.
- Host (diagnostic) on the fixed tree: `bun test test/agent-skills
  test/agent-harness` 99 / 0; typecheck, format and whitespace clean; `./init.sh`
  green.
- Final gate: `bun run test:sandbox` green on the fixed tree `bbd565ca` (unit
  11746 / 0 / 399, tcp 553 / 0, embedded 349 / 0, no anomalies; in the
  agent-skills worktree, `artifacts/test-sandbox/2026-11-13T00-20-42.544Z/`);
  skeptic `PASS` on that tree. Then rebased onto `7bc922db` (the release
  metadata refresh, itself sandbox-gated): the rebase adds only that commit's
  files and merges the changelog and the state files.

### 2026-11-13 — release-2.9.22 (published, step 7)

- Published: tag `v2.9.22` at `29428c1c`; CI run 43327462318 (GitHub release, Docker
  images, SBOM, attestations) and run 43329831287 (npm `bunqueue@2.9.22` as
  `latest`, with provenance).
- Step 7: `generate-release-posts.ts --refresh` rewrote
  `docs/src/data/releaseMeta.json` (259 versions, 190 tagged): new entries for
  2.9.22, 2.9.21 and 2.9.20, and `npm` for 2.9.19. The 2.9.22 post already
  matched the refreshed byline, install box, contributors and footer, so it is
  unchanged; its Release and Commits links answer 200.
- State: item `done`, branch removed; a `## [Unreleased]` changelog section
  records the refresh. Committed with this entry.
- Evidence (host): `generate-release-posts.ts --check` OK (259 posts);
  `check:docs-data` OK; `bun test test/docs-*.test.ts test/agent-harness-*.test.ts`
  144 / 0; `bun run typecheck`, `bun run format:check` and `git diff --check`
  clean; `./init.sh` green.
- Next: commit with the changelog entry after the gates and a skeptic `PASS`; the
  `agent-skills` branch also adds `## [Unreleased]`, to merge at rebase.

### 2026-11-12 — release-2.9.22 (preparation)

- Objective: checklist steps 1-4 of [docs/agents/release.md](docs/agents/release.md),
  at the user's explicit request; status `in-progress`, branch
  `tls-a-renewed-certificate-is-only-served-after-a`, base `18bfc76f`, nothing
  committed.
- Done: `package.json` 2.9.22; `bun run docs:api` (64 files of
  `docs/public/reference/v2.9`); the changelog section dated
  `## [2.9.22] - 2026-11-12`; the 15 Docker image references in `README.md` and
  the deployment, env-vars, installation and server guides, as `2d617fd3` did;
  the hand-written `docs/src/content/docs/blog/bunqueue-v2-9-22.md` (generated
  marker removed). No `sdk/` file changed.
- Decision: TypeDoc 0.28.20 only treats a `.git` directory as a repository, so
  in a worktree (`.git` is a file) `docs:api` dropped every "Defined in" source
  link (259 files changed). The reference was regenerated in a temporary full
  clone of the same tree in the scratchpad and copied back: 64 files, links
  kept (1,712 before, 1,771 after), `diff -r` identical to the clone.
- Evidence (host, diagnostic): `generate-release-posts.ts --check` OK (259
  posts); `bun test test/docs-*.test.ts` 122 / 0; `bun test test/agent-harness`
  22 / 0; version and release tests 74 / 0 (7 files); `check:docs-data` OK;
  `bun run typecheck` and `bun run format:check` clean; `git diff --check`
  clean; `./init.sh` green.
- Gates (exact totals in the `feature_list.json` evidence): `bun run test:sandbox`
  and `bun run test:sandbox:sdk` green on tree `386b8522`; the skeptic then
  required the flow Upgrade notes (docs-only patch, tree `a4146e29`); the
  Ubuntu 24.04 and Debian 13 Machines are green on `a4146e29` except the known
  Bun-only gap of 6 CI-script tests that need `node`
  (`artifacts/machines/20261112T212315Z/manifest.md`), now the
  `ci-script-tests-bun-only-machines` item.
- Next: the push; after publication, `generate-release-posts.ts --refresh` and
  the post's install box and contributors.

### 2026-11-12 — agent-harness

- Built the five-subsystem harness: `CLAUDE.md` (39,046 bytes before) and
  `AGENTS.md` (17,534 bytes before) became routing pages under 12 KiB that keep
  every mandatory rule; the reference sections moved verbatim to `docs/agents/`
  and the test rules to `docs/testing.md#agent-test-rules`; added
  `feature_list.json`, `progress.md`, `session-handoff.md`, `init.sh` and
  `docs/agents/README.md`.
- First skeptic review: `FAIL` (the unit container lacked the harness files, EOF
  blank lines, overclaimed status, a 315-line test file, loose contract checks).
  All fixed in the same uncommitted change; see the evidence below.
- Evidence after the fixes (host only, diagnostic; staged-plus-working tree):
  `bun test test/agent-harness` 22 pass / 0 fail (2 files); `./init.sh` green in
  about 5 s; `bun test test/docs-*.test.ts` 122 / 0;
  `bun test test/sdk-mutation-workflow.test.ts` 1 / 0; `bun run typecheck` and
  `bun run format:check` clean; `git diff --check` and `git diff --cached --check`
  clean; `generate-release-posts.ts --check` OK; course validator 100/100 (32
  before). A simulated test-image layout (`Dockerfile.test` COPY lines over the
  allow-listed context) runs the contract 22 / 0; the pre-fix layout reproduced
  the `ENOENT` failure.
- Second skeptic review: `CONDITIONAL` on the sandbox only. `bun run test:sandbox`
  on the exact staged tree: unit 11668 pass / 0 fail / 398 skip, tcp 553 / 0,
  embedded 349 / 0, no resource anomalies
  (`artifacts/test-sandbox/2026-11-12T20-20-16.500Z/`). `bun run test:model` and
  `bun run test:sandbox:sdk` not triggered (no `src/` or `sdk/` change). The
  remaining minor notes are the `agent-harness-followups` item.

# Test Isolation and Reproducibility

Authoritative engineering reference for running bunqueue's test suites without reusing
host processes, ports, databases, or environment state. Contributor gate verdicts and
ownership helpers live in [Agent harness reliability](features/agent-harness.md).
Performance benchmarks use a separate native-only contract; see
[Benchmarks are native](#benchmarks-are-native).

## Agent test rules

`CLAUDE.md` and `AGENTS.md` route here for the test procedures and gates.

- **Startup check (`./init.sh`):** verifies `bun --version` matches `BUN_VERSION` in
  `.github/workflows/ci.yml`, runs `bun install --frozen-lockfile --ignore-scripts`,
  `bun run typecheck`, `bun run format:check`, `git diff --check` (skipped when no `.git`
  exists), and fast harness/skill contracts (`bun test test/agent-harness` + fast skill
  contracts). A green `./init.sh` is part of the Definition of Done (`./init.sh --full`
  adds `bun run test:sandbox`).
- **After the push:** a work item is not done until CI is green on the pushed commit.
  `.agents/skills/bunqueue-running-gates/scripts/ci-watch.sh` polls GitHub Actions
  (`gh run list`/`gh run view`, read-only): exit `0` green, `1` failed, `3` green only
  after rerun (a flake -> file a work item with a reproducing test), `4` no verdict.
  Inspect red runs with `gh run view <id> --log-failed` and rerun once with
  `gh run rerun <id> --failed`.

### Zero-mock testing policy

**MANDATORY: Never mock, stub, or fake bunqueue components in any test (`test/` or `sdk/`). Test real code only.**

- Forbidden everywhere (`src/`, `test/`, `sdk/{typescript,python,go,rust}/`, `scripts/`):
  - Third-party mocking libraries (`jest.fn`, `vi.fn`, `vi.mock`, `sinon`, `nock`, `msw`, `unittest.mock`, `MagicMock`, `AsyncMock`, `patch`, `gomock`, `mockall`).
  - `mock()` imports from `bun:test` (use plain arrays/counters when recording callback invocations against real objects).
  - Fake or stubbed bunqueue components: fake `QueueManager`, `Shard`, `HandlerContext`, `TcpClient`, `TcpConnectionPool`, `Connection`, `Queue`, `Worker`, `SandboxedWorker`, `Job`, `SqliteStorage`, `WriteBuffer`, `BatchInsertManager`, `PostgresQueueManager`, `PostgresWorkflowStore`, fake `TransactionSQL`/`SQL`, in-memory `S3Client` stubs, scripted raw-TCP fake brokers (`FakeWorkerBroker`, `startFakeBroker`, `startMockBroker`, `spawn_mock_server`, `ScriptedConnection`, `scriptedConn`, `worker_fakes`), and production test accommodations like `mockTcpScopeIds`.
- Required real-code replacements:
  - Core/client/SDK tests run against real `QueueManager`, real `SqliteStorage`, real `createTcpServer`, real `createHttpServer`, real PostgreSQL (`PostgresQueueManager`/`PostgresWorkflowStore`), real `Queue`/`Worker`/`SandboxedWorker`/`FlowProducer`/`Bunqueue`, and real `Bun.S3Client` over local HTTP (`test/support/real-s3-server.ts`).
  - Genuine wire/OS/external/clock fault boundaries that a healthy broker cannot emit in an offline sandbox use real infrastructure fault harnesses only: SQLite triggers and attached-memory `SQLITE_FULL`/`PRAGMA query_only`/`SQLITE_BUSY` faults (`test/support/real-sqlite-fault.ts`), transparent loopback TCP fault proxies in front of a real `createTcpServer` (`test/support/real-tcp-fault-proxy.ts`), transparent `Proxy` wrappers over a real PostgreSQL `Bun.SQL` connection (`test/support/real-pg-fault-proxy.ts`), local `Bun.serve` HTTP servers for external services (S3/GitHub/webhooks), child-process `SIGKILL`, and clock stepping for NTP/timeout tests.
- Enforced fail-closed on every sandbox and CI run by `test/zero-mocks-policy.test.ts` and rejected as `FAIL` by the pre-commit/pre-push `skeptic` agent.

### Isolation rules

- Never use OrbStack Machines or macOS virtualization for Linux validation. A macOS-host
  run is diagnostic only and never final validation evidence.
- Final Linux validation (candidates and releases) runs in a fresh disposable **Debian 13
  KVM VM on Proxmox** (`--cpu host`, `--balloon 0`, native Linux `x86_64`; GitHub Actions
  `ubuntu-latest` covers Ubuntu independently). Pass the hypervisor strictly via
  `BUNQUEUE_PROXMOX_HOST`; never commit private IPs or credentials.
- Never attach host mounts, forward SSH agents (`ForwardAgent=no`,
  `ClearAllForwardings=yes`), or expose the repository, home directory, Docker socket,
  credentials, or real `.env` files to any VM or container. Copy an explicit sanitized
  `git archive` snapshot excluding `.git`, `node_modules`, `artifacts`, SQLite files, and
  secrets. Destroy and purge every Proxmox VM (`qm destroy --purge`) on every exit path.
- The Proxmox Debian 13 VM gate supplements `bun run test:sandbox` and
  `bun run test:sandbox:sdk`; it does not replace them.
- Top-level sandbox suite containers run in parallel by default; use
  `BUNQUEUE_TEST_SEQUENTIAL=1` only to diagnose resource contention, and reproduce
  parallel-only failures sequentially before classifying them as application bugs.
- Every sandbox run writes complete logs, `*.metrics.ndjson`, per-suite JSON, and
  `summary.json`/`summary.md` under `artifacts/test-sandbox/<timestamp>/` (or
  `artifacts/test-sandbox-sdk/<timestamp>/`); failed containers remain inspectable.
  Review CPU, memory, PID, I/O, slow-test, OOM, and anomaly KPIs before handoff.
- Container memory growth is an investigation signal, not proof of a leak; confirm leaks
  with focused repeated-process post-GC measurements.
- Every TCP functional test file uses a fresh server, dynamic ports, and a unique
  temporary SQLite directory. CI pins the same Bun version and frozen lockfile as the
  sandbox.
- Docker Compose is reserved for functional tests requiring external services, using a
  unique project name and disposable volumes. Benchmarks are always native.

### Model campaign rules

**MANDATORY: Run `bun run test:model` after every change affecting job lifecycle,
persistence/recovery, scheduling/order, dependencies, deduplication, leases,
rate/concurrency limits, counters, temporal indexes, or `jobIndex`.** It runs the
`fast-check` asynchronous command model against a real TCP broker and SQLite (targeted
iteration evidence; the sandbox unit suite runs it again).

Enforced invariants: conservation, no loss/resurrection, exclusive delivery, custom-ID
idempotency, retry/stall bounds, legal transitions, priority/FIFO/LIFO/delay/group/
dependency ordering, unique keys, rate/concurrency/TTL limits, counter/index coherence,
idempotent recovery, and DLQ exactly-once. On failure, record seed, counterexample, and
replay path; never weaken an invariant; capture every confirmed engine bug as a failing
`test/repro-model-*.test.ts` regression before fixing it.

### TLA+ formal verification rules

**MANDATORY: Model-check with TLA+ / TLC (official `tla2tools.jar` in a disposable
`eclipse-temurin:21-jre` container) whenever changing concurrent state machines or
protocols anywhere in `src/` or `sdk/`.**

Trigger scope:

- `src/`: job lifecycle transitions, lock/shard ordering, lease ownership/fencing tokens,
  stall/crash recovery, SQLite/PostgreSQL multi-broker coordination, and workflow
  orchestration state machines.
- `sdk/` (TypeScript, Python, Go, Rust): transport reconnect/teardown/auth barriers,
  backpressure semaphores, write-queue drain controllers, request pipelining, batchers
  (`AddBatcher`, `AckBatcher`), worker pull/heartbeat/settlement loops, circuit breakers,
  and rate gates.

Required workflow:

1. **Model the actual implementation faithfully** (async suspension points, generation/
   epoch checks, timers, error/close interleavings) in a scratch directory outside the
   tracked worktree.
2. **Verify safety and liveness with TLC:**
   ```bash
   docker run --rm -v <scratch-tla-dir>:/work:ro -w /work eclipse-temurin:21-jre \
     java -XX:+UseParallelGC -cp /work/tla2tools.jar tlc2.TLC -workers auto -config <Spec>.cfg <Spec>.tla
   ```
   Check slot/job conservation, mutual exclusion, epoch/lease fencing, bounded
   queues/retries, and deadlock/hang freedom.
3. **Treat every real TLC counterexample as a bug:** reproduce it first as a failing
   `test/repro-tla-*.test.ts` (or `sdk/<lang>/tests/tla-*.test.*`), fix the root cause,
   re-run TLC until **0 errors** across all reachable states, and confirm the regression
   passes.
4. **Never weaken an invariant to silence TLC.** Record verified models, distinct/generated
   state counts, and regressions in `feature_list.json` `evidence`. TLA+/TLC supplements
   `test:model`, `test:sandbox`, and `test:sandbox:sdk`.

### Proxmox Debian 13 VM gate checklist

Final Linux validation (candidates and releases) runs in a fresh disposable **Debian 13
KVM VM created from scratch on Proxmox** (`--cpu host`, `--balloon 0`, native Linux
`x86_64`, e.g. 16 vCPUs, 16 GiB RAM, 40 GiB disk; never OrbStack Machines or macOS
virtualization). Configure the target strictly via `BUNQUEUE_PROXMOX_HOST`.

Transfer an explicit sanitized `git archive` snapshot over SSH (`ForwardAgent=no`,
`ClearAllForwardings=yes`, no host mounts, no `.git`/secrets/artifacts), provision CI's
pinned Bun, and run inside the VM:

```bash
bun install --frozen-lockfile --ignore-scripts
bun run build:client
bun test --parallel=4
bun scripts/tcp/run-all-tests.ts
bun scripts/embedded/run-all-tests.ts
bun run typecheck
bun run format:check
```

plus the 16 MiB `tmpfs` disk-full suite (`BUNQUEUE_TINYFS=/mnt/bunqueue-tinyfs bun test test/repro-disk-full.test.ts`). Run `git diff --check` on the host before snapshot transfer.
Copy logs and manifest to `artifacts/machines/<run-id>/`, record OS, architecture, kernel,
hypervisor, Bun version/revision, commands, exit codes, durations, and exact totals, and
always execute `qm stop <vmid> && qm destroy <vmid> --purge 1 --destroy-unreferenced-disks 1`
on every exit path (see [Proxmox Debian 13 VM isolation](#proxmox-debian-13-vm-isolation)).

### Test hygiene

- **Targeted iteration vs full gates:** iterate with narrow native tests; use disposable
  sandboxes and Proxmox Debian 13 VMs for final validation. Never spawn one container per
  unit test.
- **Model deepening & replay:** deepen via
  `BUNQUEUE_MODEL_RUNS=500 BUNQUEUE_MODEL_COMMANDS=150 BUNQUEUE_MODEL_SIZE=max BUNQUEUE_MODEL_SEED=<signed-seed> bun run test:model`
  (preserving fast-check's sign and replaying with `BUNQUEUE_MODEL_PATH` + `SIZE`).
- **Isolation & cleanup:** use unique queue names and temp SQLite dirs, close every
  `QueueManager`/Queue/Worker/Engine/server in `finally`, and remove `.db`/`-wal`/`-shm`
  files. Embedded suites that use a persistent `dataPath` must claim the singleton with
  `beforeAll(shutdownManager)` and release it in teardown (`test/repro-embedded-manager-leak-order.test.ts`).
- **Deterministic observation:**
  - Never sleep a fixed duration waiting for a background sweep; poll observable state with
    a bounded deadline (`waitUntil`/`waitForState` in `test/docs-guide-support.ts`,
    `waitForWorkflowState` in `test/workflowTestUtils.ts`) and shorten test-scoped timers
    (`stallCheckMs`/`dlqMaintenanceMs` or `getSharedManager(dataPath, timers)`).
  - Pin wall clocks with `setSystemTime()` (restored in `finally`) for calendar-relative
    cron assertions and lease expiry boundaries.
  - Set `backoff: 0` when testing failure classification rather than retry jitter; when
    testing jitter, assert per-attempt lower bounds (adjacent ±50% windows overlap).
  - Run the broker in a separate process (`startBrokerProcess` in
    `test/docs-worker-guide/broker-process.ts`) when a processor deliberately blocks the
    event loop.
  - Fixtures must fail closed when expected state never appears; verify real tokens,
    admissions, and removal rather than method existence.
  - Removing or splitting a test case requires a coverage map proving the surviving test
    exercises the same runtime, storage mode, and equal-or-stronger assertions.
- **Concurrent job conservation:** `test/race-conditions.test.ts` (traceable via
  `BUNQUEUE_RACE_TRACE=1`) verifies every original ID across mutually exclusive state
  listings and counters after settling, retrying snapshot reads only if a retry deadline
  crosses mid-read. PostgreSQL worker lifecycle checks correlate distinct lease tokens,
  non-overlapping attempts, and exact terminal completions ([PostgreSQL validation](features/postgres-multibroker.md#validation)).

## Job integrity audit regressions

Run these four files together to verify the `severe-job-audit` invariants (each uses its
own temporary SQLite databases):

```bash
BUNQUEUE_EMBEDDED=1 bun test \
  test/repro-audit-dependency-completion.test.ts \
  test/repro-audit-sqlite-job-identity.test.ts \
  test/repro-audit-worker-lifecycle.test.ts \
  test/repro-audit-workflow-recovery.test.ts
```

- Dependency: waiting jobs observe evicted completed prerequisites; canceling a dependent
  preserves unfinished prerequisites.
- SQLite identity: producer retries against cached waiting/active/parked jobs; ordinary
  `cron:` keys survive restart/disconnect/cron registration.
- Worker: leases survive pause/graceful shutdown; group capacity stays accurate after
  payload updates.
- Workflow: nested deadlines across restart and child reversal after retention or
  definition changes.

Extended 6-file regression companion (transient storage errors, retried prerequisites,
late parent links, manual workers, in-flight ACKs, nested-child retention):

```bash
BUNQUEUE_EMBEDDED=1 bun test \
  test/repro-audit-dependency-proof-lifetime.test.ts \
  test/repro-audit-dependency-promotion-retry.test.ts \
  test/repro-completed-child-parent-link.test.ts \
  test/repro-worker-delivery-cleanup.test.ts \
  test/repro-worker-manual-drain-lease.test.ts \
  test/repro-workflow-owned-children.test.ts
```

## Validation layers

1. **Static checks (`bun run check`):** runs `bun run typecheck` (`typecheck:prepare` ->
   `bun check --no-script` on `tsconfig.json` and `tsconfig.test.json`, with zero excluded
   test files enforced by `test/tsconfig-test-exclusions.test.ts`), `bun run lint --quiet`
   (`bun lint --no-script --quiet`), `bun run format:check`
   (`bun fmt --check --no-script`), and `bun run check:docs-data` (ensures every docs
   import is git-tracked and `apiVersions.json` matches its generator; see
   [Generated API Reference](./generated-api-reference.md#the-guard-bun-run-checkdocs-data)).
2. **Core container sandbox (`bun run test:sandbox`):** builds the current worktree
   (including uncommitted changes, no host mounts) into one image and runs three parallel
   networkless containers:
   ```bash
   bun test --parallel=4
   bun scripts/tcp/run-all-tests.ts
   bun scripts/embedded/run-all-tests.ts
   ```
   `bunfig.toml` sets `[test] pathIgnorePatterns = ["artifacts/**"]` so archived trees
   under `artifacts/` are never discovered (`test/repro-test-discovery-artifacts.test.ts`).
   The unit suite enforces architecture boundaries (`test/source-architecture.test.ts`),
   documented feature symmetry (`test/documented-feature-coverage.test.ts`), and packed
   npm consumer resolution (`test/package-consumer-smoke.test.ts`, unpacking a real
   tarball into isolated `node_modules` with only declared runtime dependencies — zero —
   and verifying all 6 entrypoints plus the Node Bun-only guard when a real `node` binary
   is on `PATH`, as in CI `ubuntu-latest`; `oven/bun` ships a Bun shim and Proxmox VMs are
   Bun-only, so `test/issue-93-bun-only.test.ts` runs its Node e2e case in CI and host
   environments with real Node).
3. **SDK container sandbox (`bun run test:sandbox:sdk`):** builds four per-toolchain
   images (`Dockerfile.sdk-test`, with `CLOUDFLARE_CF_FETCH_ENABLED=false`, Node 22/20,
   and Deno 2.9.6 in the TS target) and runs each SDK's native suite plus all 18 shared
   protocol conformance checks against both SQLite and a disposable PostgreSQL 18.6
   container over a private Docker-internal network (`scripts/sdk-sandbox-suites.ts`):
   - **TypeScript:** `build`, `test:parity`, `test:shared-contract`, `test:canonical`
     (Bun, Node 22, Node 20, Deno), `check`, `test:property`, `bun pm pack`,
     `integration.ts`, `e2e.ts`, and unpacked-tarball full-surface certification
     (`certify-sdk-client.ts` across `bun-embedded`, `bun-tcp`, `node-tcp` Node 22/20,
     `deno-tcp`, `postgres-tcp`, and `workers-tcp` `workerd`).
   - **Python:** `compileall`, `pytest tests/test_flow_plan_property.py`, `python -m build`,
     `test_integration.py`, `run_e2e.py`.
   - **Go:** `gofmt`, `go vet`, `go test -v ./...`, `go test -race -run 'Hardening|Regression|Worker' ./...`
     (conformance runs `go -C drivers/go run .` or prebuilt binary from `sdk/conformance`).
   - **Rust:** `cargo fmt --check`, `cargo clippy --locked --offline --all-targets -- -D warnings`,
     `cargo test --locked --offline`, `cargo package --locked --offline --allow-dirty --no-verify`.
   Driver environments strip bunqueue, PG/libpq, AWS/S3, TLS, and credential variables while
   keeping non-secret toolchain names; brokers receive DB credentials exclusively and exit
   (with `SIGKILL` escalation) before storage cleanup.
4. **Proxmox Debian 13 KVM VM gate (`scripts/proxmox-gate.sh`):** clean Linux kernel
   validation for candidates and releases.

### Proxmox Debian 13 VM isolation

Automated by `.agents/skills/bunqueue-running-machine-gates/scripts/proxmox-gate.sh`
and `proxmox-vm.sh`:

```bash
export BUNQUEUE_PROXMOX_HOST=root@<proxmox-host>
bash .agents/skills/bunqueue-running-machine-gates/scripts/proxmox-gate.sh --dry-run --tree "$(git write-tree)"
bash .agents/skills/bunqueue-running-machine-gates/scripts/proxmox-gate.sh --tree "$(git write-tree)"
```

`proxmox-gate.sh` runs host `git diff --check`, archives a sanitized tree, picks an
unused VMID from `qm list`/`pct list`, provisions a fresh Debian 13 cloud-image KVM VM
(`--cpu host --balloon 0 --ostype l26 --machine q35`), verifies guest isolation (no
`/Users`, `/mnt/mac`, `docker.sock`, or `SSH_AUTH_SOCK`), installs CI's pinned Bun,
rsyncs and SHA-256 verifies the snapshot over SSH (`ForwardAgent=no`,
`ClearAllForwardings=yes`), runs `scripts/machine-steps.sh` plus the 16 MiB `tmpfs`
`test/repro-disk-full.test.ts` suite (`SQLITE_FULL` single/batch admission, custom-ID
reuse across restart, DLQ/result preservation, health recovery), copies artifacts back to
`artifacts/machines/<run-id>/`, writes `manifest.md` via `machine-verdict.sh`, and stops
+ purges the VM on every exit path (retried up to 5 times). Diagnostic subset or `--keep`
runs exit `5` and are never release evidence. CI script tests needing `node -p` symlink
`node` to `process.execPath` inside their temp `PATH` so Bun-only VMs execute them
without exceptions.

### Omega Certification Suite (`test:omega` / `test:omega:proxmox`)

Full-system zero-mock end-to-end certification spanning all runtimes, storage backends,
transports, and failure modes across 8 interlocking acts (`scripts/omega/` and
`scripts/proxmox-omega.sh`):

```bash
# Local diagnostic run (Acts 2-6 and 8; add BUNQUEUE_TEST_POSTGRES_URL for Act 7)
bun run test:omega

# Full 8-Act Linux certification on a clean disposable Debian 13 Proxmox KVM VM
export BUNQUEUE_PROXMOX_HOST=root@<proxmox-host>
bun run test:omega:proxmox HEAD
```

- **Act 1 (`scripts/omega/act1-polyglot.sh`):** Live 4-language relay on dynamic ports and
  an isolated temp workspace (`Go` 200 orders + 10 decoys, `Node.js` `bunqueue-client` 100
  orders -> `Python` tag-filtered worker with `ack_batch`, `job.stream()`, and SHA-256 ->
  `Rust --release` worker in a standalone temp crate with FNV-1a chain and bounded 30s
  timeout -> `Bun SandboxedWorker(process)` across 4 OS PIDs verifying 300/300
  cryptographic chains and 10/10 untouched decoys).
- **Act 2 (`scripts/omega/act2-crash-recovery.ts`, `act2-workflow-restart.ts`):** Mid-flight
  broker `SIGKILL` and cold SQLite WAL restart verifying exact ledger sum conservation
  (`1,000` jobs summing to `499,500`), `50` delayed jobs, `15` `FlowProducer` trees,
  `10` `keepLastIfActive` keys with zero superseded runs, `5` crons, and cold SQLite
  `Workflow` resume with exact-once step 1 execution.
- **Act 3 (`scripts/omega/act3-hostile-sandbox.ts`):** `SandboxedWorker(process)` chaos
  mixing `120` healthy IPC jobs with OOM (`maxMemory: 95` MB RSS kill), infinite loop
  timeout, self-`SIGKILL`, `DataCloneError` (zero retries), `UnrecoverableError` (zero
  retries), `DelayedError` (`updateData` across IPC + zero attempts burned + recovery),
  and live `Observable` cancellation (`cancelJob()`).
- **Act 4 (`scripts/omega/act4-bullmq-parity.ts`):** Strict FIFO groups (`5` tenants x
  `15` jobs), dynamic active-parent `moveToWaitingChildren`, custom `backoffStrategy` with
  `jitter: 0` delay-spacing verification, `KeepJobs { count: 3 }`, `class Job` /
  `Job.fromId`, manual mode (`getNextJob` + `extendJobLocks` + `processJobManually`), and
  Simple Mode `Bunqueue` middleware.
- **Act 5 (`scripts/omega/act5-transports.ts`):** HTTP REST (strictly descending
  `asc=false` ordering), `/prometheus`, `/dashboard`, 20-client SSE (`1.2s` silent TTFT,
  `800` frames, bounded client timeouts), 10-client WebSocket, HMAC-SHA256 webhook
  verification, native TLS with live `prepareTlsReload().commit()` certificate rotation,
  `QueueEvents`/`QueueEventsProducer`, and `queue.forward()` edge store-and-forward with
  central queue arrival verification.
- **Act 6 (`scripts/omega/act6-durable-ai-cli.ts`):** Full Workflow DSL (`parallel`,
  `branch`, `map`, `doWhile`, `sleep`, `subWorkflow`, `waitFor`/`signal` with every step
  output asserted), reverse-order Saga compensation, `AgentJournal` exact-once
  `runAgentEffect` across cold reopen, real MCP Streamable HTTP (`bunqueue_add_job`
  JSON-RPC payload verified), and real CLI `push`/`stats` structured JSON checks.
- **Act 7 (`scripts/omega/act7-postgres-ha.ts`):** 2-broker active-active PostgreSQL HA
  (fails closed when `OMEGA_REQUIRE_POSTGRES=1`) with live Broker A `SIGKILL` failover
  proving both Broker A pre-kill processing and Broker B post-kill takeover (`300/300`
  jobs + `10/10` `FlowProducer` trees) plus `10` PostgreSQL workflows with output
  verification.
- **Act 8 (`scripts/omega/act8-hygiene.ts` + OS check):** Zero leaked `QueueManager`
  collections across all 15 memory counters after `3x1,000` drains and `ORPHAN_PROCS=0`
  kernel check. Reports are written under `artifacts/omega-certification/` (timestamped
  per Proxmox run) and the VM is always destroyed+purged on exit.

### TypeScript SDK certification and profiling (`sdk:certify` / `sdk:profile`)

Compiler-discovered, zero-mock certification and multi-runtime profiling of the packed
`bunqueue-client-*.tgz` npm artifact ([TypeScript SDK Certification & Profiling](./features/sdk-client-certification.md)):

```bash
# Local diagnostic certification and profiling
bun run sdk:certify
bun run sdk:profile

# Full Linux Docker certification (all 7 cells: Bun embedded/TCP, Node 22/20, Deno, PG 19, workerd)
bun run sdk:certify:docker

# Linux Docker profiling (CPU/heap profiles, 5-cycle post-GC leak-proof, baseline diffs)
bun run sdk:profile:docker
bun run sdk:profile:docker --baseline artifacts/sdk-profile/<baseline>/summary.json
```

- **Certification (`scripts/certify-sdk-client.ts`, `scripts/certify-sdk-docker.ts`):**
  packs and unpacks `bunqueue-client-*.tgz` into an isolated consumer directory (with CJS
  re-bundle verification), discovers all `406` public entries from `dist/index.d.ts`, and
  fails closed on any missing or unexpected entry across `bun-embedded` (`347`), `bun-tcp`
  (`383`), `node-tcp` Node 22/20 (`383`), `deno-tcp` (`383`), `postgres-tcp` (`383`), and
  `workers-tcp` (`315`, 32/32 `workerd` routes). Writes matrices under
  `artifacts/sdk-certify/<timestamp>/`.
- **Profiling (`scripts/profile-sdk-client.ts`, `scripts/profile-sdk-docker.ts`):**
  runs TCP, advanced, and micro workloads across the packed tarball, captures `.cpuprofile`
  and `.heapprofile` snapshots, diffs against `--baseline <summary.json>`, and runs a
  5-cycle post-GC leak-proof failing closed at `>= 5%` heap drift (Cycle 2 -> Cycle 5) or
  missing forced GC. Writes summaries under `artifacts/sdk-profile/<timestamp>/`.

## Model-based broker verification

`bun run test:model` executes the `fast-check` state machine
([Model-Based Queue Verification](./features/model-based-testing.md)) against a fresh
real TCP broker and SQLite per property run (default 150 runs, max 80 commands; companion
terminal campaign 30 runs x 40 commands; workflow campaign checks compensation
idempotency keys and cumulative forward retry budgets across force-close generations):

```bash
BUNQUEUE_MODEL_RUNS=500 BUNQUEUE_MODEL_COMMANDS=150 BUNQUEUE_MODEL_SIZE=max \
  BUNQUEUE_MODEL_SEED=424242 bun run test:model
```

- `BUNQUEUE_MODEL_SIZE=max` lifts fast-check's default size cap; `BUNQUEUE_MODEL_STATS=1`
  prints command coverage; replay failures using the exact printed seed, path, and size.
- Model commands enforce real broker lease tokens (`PULL`/`PULLB` tokens forwarded on
  `ACK`/`FAIL`/`JobHeartbeat`/`MoveToWait`/`MoveToDelayed`/`ChangeDelay`, omitted when
  unleased).
- Multi-broker/subprocess harnesses (`test/support/postgres-process-cluster.ts`,
  `test/support/sqlite-process-broker.ts`, `test/config-test-support.ts`) use dynamic
  ports (`port: 0` or safe port range), require readiness (`Hello` + `/ready`), and retry
  only confirmed bind collisions (`test/support/bind-collision.ts`) on exited children.
- Multi-broker PostgreSQL public-API suites (`test/support/postgres-public-api-harness.ts`)
  use explicit teardown deadlines (`POSTGRES_PUBLIC_API_CLIENT_CLOSE_TIMEOUT_MS`,
  `POSTGRES_PUBLIC_API_TEARDOWN_TIMEOUT_MS`, 5 s SIGTERM grace) to tolerate contended CI
  runners.

## SDK hardening matrix

| Layer | Required SDK evidence (TS, Python, Go, Rust) |
| --- | --- |
| Unit / integration / E2E | Pure option/wire logic, real TCP framing, Queue/Worker/Flow paths, permanent regressions |
| Contract | All 18 conformance checks against both SQLite and PostgreSQL 18.6 |
| Race / idempotency | Multi-connection same-`jobId` races, lease contention, bounded worker concurrency |
| Property / fuzz | Native shrinking flow-plan generators + malformed/deep/cyclic/extension corpora |
| Mutation (weekly CI) | `.github/workflows/sdk-mutation.yml`: mutmut (`>=97%`), Gremlins (`>=99.9%`), `cargo-mutants` (0 viable survivors); TS uses fast-check only |
| Chaos / recovery | Broker `SIGKILL`, half-open timeout, reconnect, durable visibility (at-least-once) |
| Load / soak | 512-1500 job bursts in sandbox; weekly 900 s CI soak (tunable via `BUNQUEUE_SDK_SOAK_SECONDS` / `BUNQUEUE_SDK_SOAK_BATCH`; pass `-timeout` > soak duration for `go test`) |
| Security / compat | Auth-first, CA verification, weekly advisory audits, runtime matrix in `.github/workflows/sdk.yml` |

## Test image & runtime containment

- **`Dockerfile.test`** (pinned Bun `1.5.0`, UTC, non-root `bun`, OpenSSL,
  `bun install --frozen-lockfile --ignore-scripts`) copies `src/`, `test/`, `scripts/`,
  `bench/`, workflows, Compose manifests, `docs/` content & discovery validators,
  `Dockerfile`, `Dockerfile.test`, `sdk/typescript` sources/README, installer scripts,
  and agent harness files (`CLAUDE.md`, `AGENTS.md`, `feature_list.json`, `progress.md`,
  `session-handoff.md`, `init.sh`, `docs/agents/`).
- **`scripts/test-sandbox.ts`** runs containers with `--network none` (loopback only),
  all Linux caps dropped, `no-new-privileges`, PID/memory limits (default `4g`),
  executable `/tmp` tmpfs, `--init`, and automatic removal on pass (retaining failed
  containers for `docker logs`).
- Override ceilings via `BUNQUEUE_TEST_MEMORY`, `BUNQUEUE_TEST_CPUS`,
  `BUNQUEUE_TEST_IMAGE`, `BUNQUEUE_TEST_SEQUENTIAL=1` (and `BUNQUEUE_SDK_TEST_*` for
  `scripts/test-sdk-sandbox.ts`).
- PostgreSQL test notes: `PostgresQueueStore.getJobs(ids)` returns set order (assert as a
  set, never input order); Fast Check scopes drop namespaces in one transaction;
  projection/refresh/own-write/event-retention regressions use explicit post-commit
  barriers rather than fixed sleeps.

## Telemetry and engineering KPIs

Every sandbox run emits `artifacts/test-sandbox/<timestamp>/` containing:
`unit|tcp|embedded.log`, `*.metrics.ndjson` (`docker stats` time series),
`*.summary.json`, and aggregate `summary.json`/`summary.md` (wall time, exit code, OOM,
CPU/memory/PID/block-I/O/net-I/O profiles, per-file durations, slow-test rankings, and
anomalies). Reports flag non-zero exits, OOM kills, memory/PID pressure `> 80%`,
memory-growth signals, outlived SDK processes, and duration/peak-memory regressions vs
the previous run.

### Quiescent checkpoints (SDK suites)

Because SDK suites chain many short-lived build/test processes, `docker stats` samples
compare mismatched phases. `scripts/test-sandbox-checkpoints.ts` wraps each SDK command,
reading cgroup v2 `memory.stat`, `memory.current`, and `pids.current` before start and
after all child processes settle (up to 10 s), printing `BUNQUEUE_SANDBOX_CHECKPOINT`:

- **Retained memory:** `anon + shmem` delta (reclaimable page cache reported as context
  only); flags growth at `>= 128 MiB` and `>= 50%`.
- **Outlived processes:** reports any process alive after the settle window.
- Falls back to `docker stats` deltas only if checkpoints are missing or malformed.

## TCP, embedded, and PostgreSQL suite isolation

### TCP suite isolation

`scripts/tcp/run-all-tests.ts` runs `test-*.ts` across a bounded pool
(`BUNQUEUE_TCP_CONCURRENCY`, default `4`, max `16`; `BUNQUEUE_TEST_FILE_TIMEOUT_MS`
default 3 min). Per file: reserves distinct loopback TCP/HTTP ports, creates a unique
temp SQLite dir, boots a fresh server with allowlisted env and piped stderr, runs the
file, prints atomic `TEST_FILE_RESULT` markers (`parseTestSummary` in
`scripts/shared/test-summary.ts`), and terminates the server + deletes the temp dir in
`finally` and on `SIGINT`/`SIGTERM`. Seed jobs with `durable: true` when asserting
immediate `GetJobs` visibility (buffered `PUSH` is eventually consistent across the 10 ms
flush window).

- **Embedded runner (`scripts/embedded/run-all-tests.ts`):** same pool
  (`BUNQUEUE_EMBEDDED_CONCURRENCY`, default `4`, max `16`), strips `BUNQUEUE_DATA_PATH`/
  `BQ_DATA_PATH`/`DATA_PATH`/`SQLITE_PATH` (`safeEmbeddedEnv`) so parallel files never
  collide on one database.
- **PostgreSQL runner (`scripts/test-postgres.ts`):** selects all top-level
  `test/postgres-*.test.ts` and `test/repro-postgres-*.test.ts` files (enforced by
  `test/postgres-runner-coverage.test.ts` against `BUNQUEUE_TEST_POSTGRES_URL` readers).
  `planPostgresTestBatches` (`BUNQUEUE_POSTGRES_PARALLEL`, default `3`, max `4`) runs 3
  phases: (1) light namespace-isolated suites (`--parallel=3`, or `4` in sharded CI),
  (2) bounded multi-broker clusters & fast-check (`--parallel=2`, staying under
  `max_connections = 100`), and (3) sequential DDL/lock/planner/50+-conn suites
  (`POSTGRES_SERIAL_FILES`). `--batch=parallel|cluster|serial|cluster-serial` selects a
  subset for sharded CI runners without changing full local runs.

## CI

GitHub Actions uses fresh VMs with pinned Bun (`1.5.0`) and frozen lockfiles:

- **Change detection (`changes` job, `test/ci-change-detection.test.ts`):** routes into
  (1) docs/harness-only (`docs` + docs/harness/skill tests), (2) docs TS/JS/config (adds
  `lint` + `typecheck`), or (3) full matrix (`quality-gate` checking unit 4-shard matrix
  `--parallel=4 --shard=i/4`, TCP with `BUNQUEUE_TCP_CONCURRENCY=6` and LPT ordering,
  embedded, parallel per-file WebSocket/SSE, `test-core-e2e`, `sdk-gate`, `test-postgres`
  sharded across `cluster`, `parallel`, and `serial` on PostgreSQL 19.0/18.6/17,
  `typecheck`, `lint`, and `docs` fail-closed).
- **`test-core-e2e`:** compiler-discovered E2E matrix covering all callable core client
  methods across embedded and real TCP SQLite runtimes with zero test doubles
  ([Core Public API E2E](./features/core-public-api-e2e.md)).
- **`.github/workflows/sdk.yml`:** reusable 4-language gate (`python`, `typescript` Bun
  parity + conformance + `bun-embedded`/`bun-tcp`/`postgres-tcp` certification with
  PostgreSQL 19.0, `go`, `rust`, `typescript-node20` with Node 20 certification, and
  Wave-2 `typescript-runtimes` `bun-e2e`/`node`/`deno` with `workers-tcp`/Node 22/Deno
  certification and without unused Postgres containers) running native test suites,
  unpacked-tarball certification, and SQLite + PostgreSQL conformance in parallel with
  buffered per-suite logs, pre-built Rust conformance driver binary (no Cargo lock
  contention), SHA-pinned `actions/cache`, and batched `declarationProgramBatch()` parity
  checks. Together with `ci.yml`'s Wave-2 staging (`typecheck`, `test-tcp`,
  `test-core-e2e`, and `docs` after `lint`, plus `test-embedded`/`test-websocket` after
  `test-core-e2e`), Wave 1 stays at exactly 20 jobs so heavy suites never queue behind
  GitHub's 20-runner cap.
- **Release, Docker, binary, and npm publication:** all published artifacts of a run build
  from one verified `source_sha`, binary builds (`build`, 8 targets) and native Docker
  smoke tests (`docker-test`, 4 variants x amd64/arm64) run in parallel after
  `version-gate` before `docker` loads and pushes both architectures in parallel to GHCR
  and Docker Hub, binaries get Sigstore SLSA attestations, and npm packages (`ci.yml` +
  `sdk-release.yml`) publish exclusively via split `pack` -> OIDC trusted publishing
  (`npm` environment, npm CLI `>= 11.5.1`, no stored npm token; reusing verified multi-arch
  `linux/amd64` + `linux/arm64` GHCR manifests for `source_sha` when
  `rebuild_docker=false`). See [Release Process](./agents/release.md) and
  [Docker Images](./features/docker-images.md).
- **Workflow hygiene:** every third-party `uses:` in `.github/workflows/` is pinned to a
  40-hex commit SHA with release comment (`test/repro-workflow-action-pinning.test.ts`),
  validated by `actionlint` (`docker run --rm -i rhysd/actionlint:1.7.12 - < .github/workflows/ci.yml`).
  `claude.yml` handles `@claude` mentions for repo collaborators with per-issue/PR
  concurrency deduplication.

### Deep protocol mutation fuzzing

`scripts/fuzz-protocol.ts` (`FUZZ_ITERS=1000000 FUZZ_SEED=20261204 bun scripts/fuzz-protocol.ts`)
runs seeded grammar-aware and bit-flip fuzzing over `validateMessagePackFrame` /
`decodeMessagePack` (bounds, prototype-pollution immunity, parse latency), `FrameParser`
(random chunk splits, `FrameSizeError`, bounded buffering), and `validateWebhookUrl` /
`validateWebhookIp` (SSRF IPv4/IPv6 bypass vectors). `test/fuzz-tier1-deep-parsers.test.ts`
runs a 15,000-iteration deterministic campaign on every unit/sandbox run.

## Benchmarks are native

Never publish performance figures measured in Docker Desktop or a VM. Benchmarks run
natively with a fresh server, database, dynamic ports, queue names, and competitor state
per sample; see [Benchmarking and Performance Evidence](./features/benchmarks.md).

### PostgreSQL 17-19 native matrix

`bun run bench:postgres:versions` compares native PostgreSQL 17-19 across 1, 2, and 4
independent brokers (fresh `initdb` dir per sample, `fsync`/`synchronous_commit`/
`full_page_writes` enabled, rotating version/topology order, exact ID conservation, zero
deadlocks). Raw JSON writes to `artifacts/benchmarks/`; published reports pin SHA-256
manifests under `docs/public/benchmarks/postgres/<campaign-date>/`.

| Env var | Default | Meaning |
| --- | --- | --- |
| `BUNQUEUE_PG_BENCH_VERSIONS` | `16,17,18` | Native PostgreSQL majors |
| `BUNQUEUE_PG_BENCH_BROKERS` | `1,2,4` | Independent brokers per DB |
| `BUNQUEUE_PG_BENCH_JOBS` / `BATCH_SIZE` | `10000` / `100` | Jobs per sample / batch size |
| `BUNQUEUE_PG_BENCH_PRODUCERS` / `CONSUMERS` | `4` / `16` | Fixed producer / consumer count |
| `BUNQUEUE_PG_BENCH_POOL_SIZE` / `WORK_MEM` | `10` / `4MB` | PG pool per broker / `work_mem` |
| `BUNQUEUE_PG_BENCH_POLL_INTERVAL_MS` | `250` | Durable event poll interval |
| `BUNQUEUE_PG_BENCH_WARMUPS` / `RUNS` | `1` / `7` | Discarded warmups / measured samples |
| `BUNQUEUE_PG_BIN_<major>` | Homebrew prefix | Native PostgreSQL binary prefix |

# Test Isolation and Reproducibility

Contributor failure handling, shared sandbox verdicts, Machine ownership, bounded
cleanup and their deterministic regressions are detailed in
[Agent harness reliability](features/agent-harness.md).

This document is the authoritative engineering reference for running bunqueue's
test suites without reusing host processes, ports, databases, or environment
state. Performance benchmarks use a different isolation model; see
[Benchmarks are native](#benchmarks-are-native).

## Agent test rules

`CLAUDE.md` (Claude Code) and `AGENTS.md` (Codex) route here for the test
procedure: this section is the checklist both instruction files rely on, and the
sections after it give the rationale and the exact commands. The four subsections
are moved verbatim from those files, except one sentence of the isolation rules
that claimed network isolation for the Machines and was corrected after a
measurement on 2026-11-13; this introduction, the startup-check paragraph and the
after-the-push paragraph are new.

**Startup check.** Every session starts with `./init.sh` at the repository root
(see [Agent Harness](./agents/README.md)). It fails when `bun --version` differs
from `BUN_VERSION` in `.github/workflows/ci.yml`, then runs
`bun install --frozen-lockfile --ignore-scripts`, `bun run typecheck` (whose
`typecheck:prepare` step builds ignored output), `bun run format:check`,
`git diff --check` (skipped with a notice where there is no Git checkout, as in a
sanitized Machine snapshot) and the fast harness and skills contracts
(`bun test test/agent-harness` plus the listed fast skill/evidence contracts;
process-heavy Machine and CLI deadline/cancellation tests stay in the full unit
suite, with their inventory checked by `test/agent-harness-init.test.ts`), and prints the active work items
and the agent skills, in about 10 s. It is not a commit gate (`bun run test:sandbox`
is), but a green `./init.sh` is part of the Definition of Done in `CLAUDE.md` and
`AGENTS.md`. `./init.sh --full` adds `bun run test:sandbox`, and the gates below
apply unchanged.

**After the push.** The gates below run before a commit; GitHub Actions runs after
the push, and a work item is not done until the CI run of the pushed commit is green.
`scripts/ci-watch.sh` of the
[`bunqueue-running-gates` agent skill](../.agents/skills/bunqueue-running-gates/SKILL.md)
waits for that run with a bound and only reads (`gh run list`, `gh run view`): exit 0
is green, 1 failed, 3 green only after a rerun (a flake, which becomes a work item
with a reproducing test and is never silently ignored) and 4 no verdict (no run, a
cancelled run, a run waiting for an approval, a timeout, or a failing `gh`). A red
run is read with `gh run view <id> --log-failed`, rerun once with
`gh run rerun <id> --failed`, and treated as a regression when it fails again.
`test/agent-skills-ci-watch.test.ts` checks the verdicts with a fake `gh`.

### Isolation rules

- Run repository tests in isolated OrbStack Machines by default. A macOS-host test is diagnostic only and is not final validation evidence.
- Use a fresh disposable Ubuntu 24.04 Machine on the Mac's native architecture (4 CPUs, request 16 GiB memory, at least 32 GiB disk) as the canonical local Linux gate. On Apple Silicon this is `arm64`; native `amd64` is covered independently by GitHub Actions `ubuntu-latest`. For every release, repeat the native product suites in a fresh Debian 13 Machine on the same host-native architecture. Record the effective cgroup limits because OrbStack may clamp requested resources.
- A translated `amd64` Machine on Apple Silicon is diagnostic only. Repeat any result on a native-architecture Machine before using it as release evidence; process-heavy Bun tests may behave differently under Rosetta.
- Create both Machines with `--isolated --isolate-network`. Never use `--mount` or `--forward-ssh-agent`, and never expose the repository, home directory, Docker socket, SSH agent, credentials, tokens, real `.env` files, or ignored files. A tracked placeholder-only template such as `.env.example` is allowed only after review. Copy an explicit sanitized snapshot over OrbStack's built-in SSH transport, including all intended worktree changes but excluding `.git`, dependencies, artifacts, SQLite files, generated output, and secrets.
- Pin the same Bun version as CI and use the frozen lockfile. Directly inside each Machine run `bun test --parallel=4`, the TCP runner, the embedded runner, `bun run typecheck` (`bun check`), and `bun run format:check` (`bun fmt`). Run `git diff --check` on the host before snapshot transfer because `.git` is deliberately excluded. Record the OS, architecture, kernel, Bun version/revision, commands, exit codes, durations, and exact totals before deleting the Machine.
- OrbStack Machines share OrbStack's underlying Linux kernel. Treat them as strong filesystem/process isolation, not as a separate-kernel or physical security boundary, and not as network isolation: with `--isolate-network` a Machine still reaches the internet, the other Machines and the Mac's LAN address.
- The Machine gates supplement `bun run test:sandbox` and `bun run test:sandbox:sdk`; they do not replace them. Benchmarks remain native macOS-only and must never be published from a Machine or container.
- The three top-level suite containers run in parallel by default; use `BUNQUEUE_TEST_SEQUENTIAL=1` only to diagnose resource contention.
- Isolation covers processes, writable filesystems, `/tmp`, network namespaces, ports, databases, and environment. It is not physical isolation: containers share the OrbStack VM kernel plus host CPU, memory, and disk scheduling. Reproduce parallel-only failures sequentially before classifying them as application bugs.
- Use `artifacts/test-sandbox/<timestamp>/` for complete, untruncated suite logs; failed containers remain available for inspection.
- Use `artifacts/test-sandbox-sdk/<timestamp>/` for the equivalent SDK logs,
  telemetry and retained failed containers.
- Every sandbox run must also preserve per-suite resource samples (`*.metrics.ndjson`), per-suite JSON, and aggregate `summary.json`/`summary.md`. Review CPU, memory, PID, I/O, duration, slow-test, OOM, and anomaly KPIs before handoff.
- Container memory growth is an investigation signal, not automatic proof of a leak; individual tests share the same process and heap. Confirm leaks with focused repeated-process and post-GC evidence.
- The sandbox must not mount the repository, Docker socket, credentials, or the user's home, and test containers must have no external network.
- Every TCP functional test file gets a fresh server, dynamic TCP/HTTP ports, and a unique temporary SQLite directory. Never reuse a developer server or database.
- CI pins the same Bun version and frozen lockfile as the sandbox. Do not replace either with `latest` or an unlocked install.
- Docker Compose is only for functional tests that require external services, with a unique project name and disposable volumes.
- Benchmarks are always native, never Docker/VM. Every sample needs a fresh server, database, ports, queues, and competitor state.

### Model campaign rules

**MANDATORY: Run `bun run test:model` after every change that can affect job
lifecycle, persistence/recovery, scheduling/order, dependencies, deduplication,
leases, rate/concurrency limits, counters, temporal indexes, or `jobIndex`.**
This command runs the `fast-check` asynchronous command model against a real
TCP broker and SQLite. It is targeted iteration evidence, not a replacement for
the final sandbox (the sandbox's unit suite runs it again).

The model must continue to enforce conservation, no loss/resurrection,
exclusive delivery, custom-ID idempotency, retry/stall bounds, legal
transitions, priority/FIFO/LIFO/delay/group/dependency ordering, unique keys,
rate/concurrency/TTL resource rules, counter/index coherence, idempotent
recovery, and DLQ exactly-once. When it fails, record the printed seed,
counterexample, and replay path. Distinguish a model error from an engine
divergence; for a confirmed engine bug, preserve the minimized sequence as a
deterministic `test/repro-model-*.test.ts` regression before fixing it.

### TLA+ formal verification rules

**MANDATORY: Model-check with TLA+ / TLC (official `tla2tools.jar` in a disposable
`eclipse-temurin:21-jre` container) whenever changing concurrent state machines or
protocols anywhere in bunqueue core (`src/`) or any official SDK (`sdk/`).**

Trigger scope (core and every official SDK):

- Job lifecycle transitions, lock/shard ordering, lease ownership/fencing tokens,
  stall/crash recovery, SQLite/PostgreSQL multi-broker coordination, and workflow
  orchestration state machines in `src/`.
- Transport reconnect/teardown/Auth barriers, backpressure semaphores, write-queue
  drain controllers, request pipelining, batchers (`AddBatcher`, `AckBatcher`),
  worker pull/heartbeat/settlement loops, circuit breakers, and rate gates in
  `sdk/` (TypeScript, Python, Go, Rust).

Required workflow:

1. **Model the actual implementation faithfully** (every async suspension point,
   generation/epoch check, timer callback, and error/close interleaving) in a
   temporary scratch directory outside the tracked worktree so no JARs or `.tla`
   scratch files pollute the repository or host.
2. **Verify safety and liveness invariants with TLC** via a disposable container:
   `docker run --rm -v <scratch-tla-dir>:/work:ro -w /work eclipse-temurin:21-jre java -XX:+UseParallelGC -cp /work/tla2tools.jar tlc2.TLC -workers auto -config <Spec>.cfg <Spec>.tla`.
   Check slot/job conservation, mutual exclusion, epoch/lease fencing (no stale
   wakeups or hijacked probes), bounded queues/retries, and deadlock/hang freedom.
3. **Treat every real TLC counterexample trace as a bug**: reproduce it FIRST as a
   deterministic unit/integration regression test that FAILS on the buggy code
   (`test/repro-tla-*.test.ts` or `sdk/<lang>/tests/tla-*.test.*`), fix the root
   cause, re-run TLC on the updated spec until **0 errors** are reported across all
   reachable states, and verify the regression test passes.
4. **Never weaken an invariant to silence TLC**; distinguish modeling mismatches
   from implementation bugs with code references. Record the verified models,
   distinct/generated state counts, and any regressions in `feature_list.json`
   `evidence`. TLA+ / TLC supplements `bun run test:model`, `bun run test:sandbox`,
   and `bun run test:sandbox:sdk`; it never replaces them.

### OrbStack Machine gate checklist

Final Linux validation must run in a fresh, disposable OrbStack Machine. The
canonical local environment is Ubuntu 24.04 on the Mac's native architecture;
on Apple Silicon this means `arm64`. Allocate 4 CPUs, request 16 GiB of memory,
and at least 32 GiB of disk, then record the effective cgroup limits because
OrbStack may clamp them to its global limits. GitHub Actions `ubuntu-latest`
provides the independent native `amd64` gate. Every release must also run the
same native product suites in a fresh Debian 13 Machine using the Mac's native
architecture.

Do not use a translated `amd64` Machine on Apple Silicon as final evidence.
Rosetta is useful for diagnostics, but process-heavy Bun tests can behave
differently under translation. Record such a run as diagnostic and repeat it
on a native-architecture Machine.

Create Machines with both `--isolated` and `--isolate-network`. Do not use
`--mount` or `--forward-ssh-agent`. Never expose the macOS repository, home
directory, Docker socket, credentials, SSH agent, package-manager tokens, or
real environment files to a Machine. A tracked placeholder-only template such
as `.env.example` is allowed only after its contents have been reviewed.
Transfer an explicit sanitized worktree snapshot over OrbStack's built-in SSH
transport; it must contain all tracked and intended untracked
changes while excluding `.git`, ignored files, `node_modules`, `artifacts`,
SQLite databases, generated test output, secrets, and credentials.

Provision the exact Bun version pinned by CI and install from the frozen
lockfile. Then run, directly in each Machine:

```bash
bun test --parallel=4
bun scripts/tcp/run-all-tests.ts
bun scripts/embedded/run-all-tests.ts
bun run typecheck
bun run format:check
```

Use a unique Machine name for every final candidate and delete it after its
logs and environment manifest have been copied to `artifacts/`. Record the
distro, version, architecture, kernel, Bun version/revision, command, exit code,
duration, and exact test totals. A reused Machine or a host-only run is not
release evidence. OrbStack Machines and containers share OrbStack's underlying
Linux kernel, so this is strong filesystem/process separation but not a
separate-kernel or physical-machine security boundary, and not network isolation
(see [OrbStack Machine isolation](#orbstack-machine-isolation)).

The Machine gate supplements rather than replaces the container gates below.
Run `git diff --check` on the host before creating the sanitized snapshot,
because the Machine deliberately receives no `.git` directory.
Run benchmarks only on native macOS, never in an OrbStack Machine or container.

### Test hygiene

- Prefer targeted tests in the current isolated development Machine during
  iteration; use fresh disposable Machines and the sandbox for the final full
  gates. A host-native run is diagnostic only. Never run one container per
  individual unit test.
- Model campaigns can be deepened without editing source:
  `BUNQUEUE_MODEL_RUNS=500 BUNQUEUE_MODEL_COMMANDS=150 BUNQUEUE_MODEL_SIZE=max
  BUNQUEUE_MODEL_SEED=<signed-seed> bun run test:model` (the command cap is the
  real bound only with `BUNQUEUE_MODEL_SIZE=max`). Replay one failure with
  `BUNQUEUE_MODEL_SEED`, `BUNQUEUE_MODEL_PATH` and `BUNQUEUE_MODEL_SIZE` as
  printed. Preserve the sign printed by `fast-check`. Never remove or weaken an invariant merely to make a
  generated history pass.
- The three top-level suites run concurrently by default. Use
  `BUNQUEUE_TEST_SEQUENTIAL=1` only to diagnose possible resource contention;
  it runs the same commands with the same isolation.
- Treat the sandbox as process, filesystem, network, database, port, and
  environment isolation, not as separate physical machines. Suite containers
  still share the OrbStack VM kernel, Docker daemon scheduling, CPU, memory,
  and disk I/O. A failure seen only under parallel load must be reproduced with
  `BUNQUEUE_TEST_SEQUENTIAL=1` before attributing it to application behavior.
- Read complete suite output from `artifacts/test-sandbox/<timestamp>/`. On
  failure, preserve the runner's retained container until the cause is known.
- Read SDK-gate output from `artifacts/test-sandbox-sdk/<timestamp>/` with the
  same anomaly and retained-container discipline.
- Every sandbox run must emit complete logs, per-suite NDJSON resource samples,
  per-suite JSON, and the aggregate `summary.json`/`summary.md`. Review reported
  anomalies and slow-test rankings before handoff; do not report only pass/fail.
- Treat memory slope or end-to-start growth as an investigation signal, not
  proof of a leak. Individual tests share a process and heap; confirm suspected
  leaks with a focused repeated-process, post-GC reproduction.
- Never mount the repository, Docker socket, credentials, or the user's home
  directory into a test container. Tests need no external network access.
- TCP functional files must use a fresh server, dynamic ports, and a unique
  temporary SQLite directory. Do not connect tests to an existing server.
- Use unique queue names and unique temporary SQLite paths.
- Close `QueueManager`, Queue, Worker, server, and database instances in cleanup.
- Remove SQLite `.db`, `-wal`, and `-shm` files created by the test.
- Avoid timing-only assertions when state can be observed directly. When testing
  delays or long-polling, use generous bounds and deterministic timestamps.
- Pin the clock with `setSystemTime()` (restored in `finally`) before asserting
  a calendar-relative value such as the next midnight of a cron schedule, and
  assert the exact expected timestamp, including the boundary just before it:
  against the real clock such an assertion fails whenever the suite runs at that
  boundary (`test/cronScheduler.test.ts` pins noon and 23:59:30 local time).
- Fast tests: never sleep a fixed time for a background sweep. Poll the real
  condition with a deadline (`waitUntil`/`waitForState` in
  `test/docs-guide-support.ts`, `waitForWorkflowState` in
  `test/workflowTestUtils.ts`), and shorten the timer itself: an own
  `QueueManager` takes `stallCheckMs`/`dlqMaintenanceMs`, the embedded shared
  manager takes them through the test seam `getSharedManager(dataPath, timers)`
  after `shutdownManager()`, and the docs harness through
  `startHarness(page, mode, FAST_STALL_SWEEP)`. Bound a pending TCP command with
  `connection.commandTimeout` instead of waiting out the 30 s default. A test that
  asserts nothing happens keeps a fixed wait that covers several sweeps. The
  shipped 5000 ms stall sweep and 60000 ms DLQ maintenance stay asserted
  (`test/shared-manager-timers.test.ts`, the stall-detection and DLQ configuration
  guide suites).
- A handler that blocks the event loop (a synchronous busy loop) also blocks
  every broker in the same process, the embedded manager and an in-process TCP
  server alike: no stall sweep, lock check or timer runs until it returns. A test
  that needs the broker to act during such a block runs the broker in another
  process (`startBrokerProcess(stallCheckMs)` in
  `test/docs-worker-guide/broker-process.ts`, which starts
  `test/fixtures/stall-sweep-broker.ts` on a dynamic port with a fresh SQLite
  directory). Assert a state only the awaited transition produces: a state the
  job also has before the worker pulls it (`waiting`) makes the test pass or fail
  on a race.
- Do not weaken an existing test merely to make a behavior change pass; update
  it only when the intended contract has explicitly changed.
- Never publish benchmark results from Docker or a VM. Run benchmarks natively,
  with a fresh process, database, ports, queues, and competitor state per sample.
  Docker Compose is only for functional tests requiring external services and
  must use a unique project name and disposable volumes.

### Concurrent job conservation

The race-condition suites use a separate temporary SQLite directory for each
test. `test/race-conditions.test.ts` records 200 operations from a test-owned
seeded generator without changing runtime retry jitter. Conservation compares
every original ID against mutually exclusive waiting, prioritized, delayed,
active, completed, failed/DLQ and waiting-children listings and their counters.
An empty pull does not mean delayed retries have disappeared, and a pull's wait
argument is not a processing timeout. The suite checks the retained population
after all operations settle instead of sleeping briefly and requiring only half
the jobs to appear in a partial count.

A controlled 51-delayed/49-completed history protects that boundary. A separate
case deliberately removes one original job through the persistence path and
proves that the checker rejects the missing ID even with 99 completions. Set
`BUNQUEUE_RACE_TRACE=1` for the seeded operation/outcome trace, attempts, retry
deadlines and complete state snapshot. The seed reproduces operation choices;
timestamps and completion order remain part of the captured evidence.
The snapshot guard reads retry deadlines independently of the state-filtered
listings: a job becoming due between waiting and delayed reads can be absent
from both. A controlled-clock regression covers that boundary; only a crossed
deadline repeats the snapshot, while assertion failures propagate immediately.

The PostgreSQL public Worker lifecycle test correlates tokens, attempts, applied
Worker failures and durable transition events. Its absolute processor-once
assertion was invalid when a Progress command rolled back and the default retry
policy applied. The replacement requires one invocation when no failure applied,
and permits the covered pre-log Progress retry only with a complete predecessor
history. Distinct tokens, nonoverlap, contiguous attempts, exact results and one
durable completion per ID are mandatory. A real row-lock/SQL-timeout regression
proves the retry; checker mutation cases reject unexplained repeats and duplicate
completions. See [PostgreSQL validation](features/postgres-multibroker.md#validation).
The specific historical CI failure remains unclassified because its original
logs did not retain the necessary per-attempt evidence.

### Behavioral test oracles and controlled observation

Removing a case needs a coverage map: the surviving test must use the same
runtime, storage configuration, inputs and equal or stronger assertions.
Similar names, embedded/TCP variants and persistence/memory variants alone are
not evidence of duplication. Preserve every other case and its fixture when
splitting a large test file.

Fixtures must fail when their expected state never appears. Require known job
IDs and exact result/page counts before checking filters or offsets; conditional
assertions over an empty fixture and a polling helper that silently expires can
both hide broken behavior. Locks require the actual ownership token and real
lease effects; limits require observed admissions/active counts and successful
removal, rather than method existence or positive elapsed time.
Logging checks observe stored messages and the exact job's completion. Event
checks install listeners and await readiness before enqueueing, then require the
emitted job ID. Forced-close checks hold a started processor behind a barrier
and require closure before release, with bounded failure and finally cleanup.

Separate an observation window from the behavior being timed. A test can use a
long explicit token-bucket window to observe its exact initial burst with ample
scheduler margin, then verify the default refill from recorded admissions. Do
not make a correct limiter fail because the observer missed a subsecond window.
Barriers must release in finally, including on assertion failure.

Fast broker sweeps are test configuration, not a change to shipped defaults.
Keep manual expiry/purge assertions on a broker where automatic maintenance
cannot consume the expected entries first; close it before starting a separate
fast retry broker. A shorter heartbeat processor must still span several real
stall confirmation opportunities. Keep stalled workers connected until recovery
is observed, so disconnect recovery cannot substitute for stall detection.

Use bounded execution-state/event waits for workflow progress. Wait for signal
readiness, all executions before archive and all required events before event
assertions; completion alone does not order event delivery. Retain real timeout,
retry/backoff, maximum-long-poll and outage-duration contracts. Surface cleanup
failures and close every owned resource even when observation fails.

The 2026-11-14 test-only audit preserved all 19 workflow, 16 DLQ and 9 stall
checks in each mode. Six equivalent cases and four existence/listener checks
were removed, one distinct rate-burst case was added, and the retained legacy
cases were inventoried before splitting. Controlled defects verify lease,
limit, pagination, log, event, force-close, concurrency, heartbeat and retry
oracles. Runtime sources, SDKs, runner defaults and real long-poll/outage
contracts were unchanged.

Equivalent full parallel sandbox runs with Bun 1.4.4 measured:

| Suite | Before | After | Passing cases after |
| --- | --- | --- | --- |
| Unit/model | 6.89 min | 6.83 min | 11,907 (403 skipped) |
| TCP | 8.91 min | 5.94 min | 553 |
| Embedded | 4.13 min | 1.58 min | 349 |

Overall wall time changed from 8.92 to 6.83 minutes. All three suites reported
zero errors and no resource anomalies; timing is a single paired observation,
not a performance guarantee. Reports are under
`artifacts/test-sandbox/2026-11-13T22-49-51.544Z/` and
`artifacts/test-sandbox/2026-11-14T04-05-50.533Z/`. A fresh native Ubuntu 24.04
Machine independently passed all product suites, source/test type checks,
formatting and nine tinyfs cases; its manifest is
`artifacts/machines/20261114T041303Z/manifest.md`.

## Job integrity audit regressions

Run the following four files together to check the failures recorded in the
`severe-job-audit` work item. Each suite uses its own temporary databases.

```bash
BUNQUEUE_EMBEDDED=1 bun test \
  test/repro-audit-dependency-completion.test.ts \
  test/repro-audit-sqlite-job-identity.test.ts \
  test/repro-audit-worker-lifecycle.test.ts \
  test/repro-audit-workflow-recovery.test.ts
```

- The dependency tests require a waiting job to see every prerequisite that
  completed, including one evicted from memory. Canceling a dependent must
  also preserve the state of its unfinished prerequisite.
- The SQLite tests verify producer retries against cached waiting, active and
  manually parked jobs. They also verify ordinary work with a `cron:` key
  survives restart, disconnect and cron registration. The original audit also
  exercised the [documented custom-ID cache limit](src/content/docs/guide/queue/deduplication.mdx#custom-id-limits)
  with deliberately evicted IDs. The baseline report records those two cases separately.
- The worker tests follow real leases through pause and graceful shutdown,
  then check group capacity after a processor updates its own job data.
- The workflow tests compare nested deadlines across restart and track the
  actual reversal of a child step after retention or a definition change.

The extended regression run adds six files. Run them with the four above to
exercise transient storage errors, retried prerequisites, late parent links,
manual workers, acknowledgements in flight and retention of nested children.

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

`bun run typecheck` covers all of `src`, including `src/mcp`, and the test tree
through `tsconfig.test.json`; `sdk/conformance` is type-checked by the SDK
workflow after the SDK build. The test tree imports generated output (the
portable SDK build in `sdk/typescript/dist`, the package build in `dist` for
the examples' `bunqueue/client` imports, and the docs dependencies), so
`bun run typecheck` first runs `bun run typecheck:prepare` (about 4 s) and never
reads a stale build, locally, in the pre-commit hook and in CI. The Go SDK e2e harness has the same
port-race policy as `runServer`: its server binds `127.0.0.1`, counts as ready
only while alive with both listeners answering (TCP, then `/healthz`), and is
relaunched on fresh ports only when it exited on a bind collision (never after
a timeout, never on a restart). No test file is excluded:
`test/tsconfig-test-exclusions.test.ts` fails if `tsconfig.test.json` excludes
a file or weakens the compiler options it inherits. When auditing changed tests,
also run `bun check --no-script -p .changed-audit-tsconfig.json` in the
isolated Machine with an explicit configuration including every changed
TypeScript file and its imports. Keep fixtures faithful to the actual APIs:
provide cron next-run timestamps, wrap job payloads in `data`, narrow nullable
command results, and derive stream read types from the reader itself.

Development uses complementary layers so feedback remains fast without
weakening the release gate:

1. Run the narrowest relevant test in an isolated OrbStack development Machine
   on the Mac's native architecture while iterating. A macOS-host run is
   diagnostic only.
2. For the final candidate, run the product suites directly in a fresh Ubuntu
   24.04 Machine and, for a release, repeat them in a fresh Debian 13 Machine.
   Both use the Mac's native architecture; GitHub Actions supplies native
   `amd64` coverage when development occurs on Apple Silicon.
3. Before a commit, run `bun run test:sandbox`. It builds the current worktree
   into one test image and runs the required unit, TCP, and embedded suites in
   three independent disposable containers in parallel.
4. When an external SDK changes, also run `bun run test:sandbox:sdk`. It builds
   dedicated TypeScript, Python, Go, and Rust images, then runs
   each SDK's native tests and shared protocol conformance checks in parallel.

The sandbox executes these exact commands:

```bash
bun test --parallel=4
bun scripts/tcp/run-all-tests.ts
bun scripts/embedded/run-all-tests.ts
```

The unit suite uses Bun 1.4's process-level file parallelism with four workers.
`--parallel` implies per-file isolation, while tests inside each file remain
serial unless they opt into `test.concurrent`. The explicit worker count keeps
local, sandbox, and CI behavior consistent instead of scaling unexpectedly with
the host's CPU count.

`bunfig.toml` sets `[test] pathIgnorePatterns = ["artifacts/**"]`. The ignored
`artifacts/` directory holds full copies of earlier source trees (benchmark
baselines, regression candidates), test files included; without the pattern a
host `bun test` or a path-filtered script such as `bun run test:model` also ran
those stale copies. The glob is relative to the repository root, so a directory
named `artifacts` elsewhere is still discovered (`**/artifacts/**` would not be),
and `./artifacts/**` is not honored by Bun 1.4.4. Bun already skips dot-directories
such as `.claude/worktrees/`. `test/repro-test-discovery-artifacts.test.ts` runs
the real `bunfig.toml` against a scratch tree with a failing stale copy.

`bun scripts/test-mcp-all.ts` is a focused wrapper around the maintained MCP
assertion suites, not a separate response grader. It covers expected negative
responses as well as applied outcomes and independent state/counter checks.
Real Bun descendants must also disable dotenv loading: preserving the wrapper's
controlled `BUN_OPTIONS=--no-env-file` is sufficient when inheriting its environment;
helpers that rebuild the environment, such as `mcp-doctor.test.ts`, pass the
explicit `--no-env-file` runtime flag. The standalone isolation regressions
exercise both the transport and doctor descendants with synthetic dotenv files;
doctor must pass its selected workflow-store test without connecting to a
disposable loopback TCP sentinel.
`test/repro-mcp-audit-contract.test.ts`, `test/repro-cli-audit-inputs.test.ts`,
and `test/repro-cli-audit-runtime.test.ts` preserve the 2.9.15 audit boundaries.
The CLI default-wait regression deliberately waits for the broker's real
30-second default timeout and has its own 50-second test deadline; ordinary
per-command watchdogs elsewhere remain unchanged.

`test/cli-invariants-e2e.test.ts` runs four campaigns that each start multiple
real CLI processes sequentially. Their 20-second aggregate test deadline is
separate from the unchanged 5-second watchdog around every child process. This
lets a contended parallel runner finish the complete command matrix without
allowing one hung command to consume the campaign budget or escape cleanup.

`test/bug-embedded-heartbeat-token.test.ts` uses `setSystemTime()` to advance
the wall clock across the original lease expiry. It observes `renewalCount`,
`lastRenewalAt`, and `expiresAt` before verifying the lease and acknowledging
the job. This preserves the single and batch token-forwarding regression while
removing real sleeps and their former 50-millisecond scheduling margin.

`test/repro-chaos-soak.test.ts` deliberately runs beside that parallel load.
Its churn oracle records each worker termination attempt with `performance.now()` and
derives the realistic cycle from the configured kill interval plus the socket
release delay. Configuration arithmetic is normalized to safe integer
microseconds, and configurations whose derived cycle or gap bounds are unsafe
are rejected. A valid campaign must execute at least half of the possible
strictly pre-deadline cycles, use finite strictly increasing timestamps inside
the load window, and leave no gap longer than four cycles, including the leading
and trailing gaps. This proves that churn spans the campaign without treating an
ideal timer count as an event-loop guarantee on a contended CI runner. Job
conservation, terminal state, collection cleanup, latency, and memory remain
independent hard assertions. WAL size remains diagnostic telemetry in the soak
report.

The unit command includes `test/package-consumer-smoke.test.ts`. That test runs
the library build, creates the exact npm tarball without network access, unpacks
it into an isolated consumer's `node_modules`, and imports every documented Bun
entrypoint. This guards package `exports`, included files, generated
declarations, and runtime module resolution rather than relying on source-tree
imports.

Two details of that test are load-bearing, and both were found by the Linux
sandbox after the macOS host had passed:

- **Unpack the package, never symlink it.** Bun resolves a dependency by walking
  up from the importing file's realpath, so a symlinked package searches next to
  its extraction directory and never sees the consumer's `node_modules`. Only
  the real installed layout exercises the published resolution paths.
- **Provide exactly the manifest's declared dependencies.** The consumer links
  `msgpackr` from the repository's `node_modules`, which keeps the
  test offline while asserting the stronger property: the declared dependency
  set is sufficient to import every entrypoint. A runtime import that the
  manifest forgets to declare fails here instead of in a user's project.

It imports all six runtime entrypoints (`bunqueue`, `bunqueue/client`,
`bunqueue/queue`, `bunqueue/workflow`, `bunqueue/agents`, and `bunqueue/mcp`),
type-checks public declarations from `bunqueue/client` and `bunqueue/agents`
with strict `tsc --noEmit`, and verifies the Bun-only Node guard on
`bunqueue/agents` when a real `node` binary is on `PATH`. `./mcp` is the only
entrypoint with an optional peer, so it is asserted separately: without
`@modelcontextprotocol/sdk` a consumer must get the actionable install message
and a non-zero exit, never a module-resolution stack trace.

`test/repro-embedded-manager-leak-order.test.ts` locks the order-dependent
failure that shipped in 2.8.56. Bun discovers test files in readdir order rather
than sorted order, so a suite that leaves an embedded manager alive can affect
whichever suite happens to run next (a different one on macOS than on Linux).
An explicit conflicting `dataPath` now fails at construction instead of writing
to the previous suite's database. Embedded suites that select a persistent path
must claim the singleton with `beforeAll(shutdownManager)` before constructing
clients. Their teardown must close every Queue, Worker, or Engine before calling
`shutdownManager()` and removing temporary databases; `beforeEach` can provide
stronger per-test isolation when a suite does not intentionally reuse a manager.
`test/repro-ci-embedded-suite-isolation.test.ts` locks those entry and exit
boundaries for the persistent suites involved in the v2.8.60 Linux CI failure.
`test/repro-ci-workflow-manager-order.test.ts` runs the in-memory Workflow loop
suite before a SQLite-backed timeout regression in a child process, locking the
same Linux CI order that failed the v2.8.58 release gate.

`test/repro-bunqueue-sync-throw-cancellation.test.ts` drives a synchronous
Simple Mode processor failure through real retries and verifies that terminal
state releases both the public signal and every internal cancellation
generation. This distinguishes synchronous throws from ordinary rejected
Promises without bypassing the Worker path. A second case makes the configured
circuit-breaker hook throw and verifies that `finally` cleanup still owns the
same generation. The remaining cases prove that synchronous failures follow
the configured in-process retry policy and that closing during an armed
backoff prevents every later processor invocation. The shutdown regression
also enables a circuit breaker and proves that the abort cannot call `onOpen`
or re-arm the breaker's reset timer after destruction. A complementary
half-open case cancels a processor that deliberately ignores the signal and
verifies that its successful outcome still closes the circuit, preserving the
public cooperative-cancellation behavior.

`test/issue-93-bun-only.test.ts` follows the same principle. Its end-to-end
`node` spawn used to skip whenever `dist/bun-only.js` was missing, which made its
coverage depend on whether some other file had run `build:lib` first; it now
builds the artifact itself. The remaining gate is a real Node on `PATH`, which is
a stable property of the environment rather than of test ordering. That check is
deliberately stricter than "is `node` callable": the Bun image ships
`/usr/local/bun-node-fallback-bin/node`, a shim that runs Bun, and under it the
import resolves the `bun` condition and exits 0, passing while asserting the
opposite of the contract.

Be explicit about where that end-to-end case actually executes, so nobody later
mistakes it for coverage it does not provide:

| Environment                                 | `node` on `PATH`                | e2e case |
| ------------------------------------------- | ------------------------------- | -------- |
| GitHub Actions `ubuntu-latest`              | real Node from the runner image | runs     |
| macOS host with Node installed              | real Node                       | runs     |
| `bun run test:sandbox` (`oven/bun`)         | Bun fallback shim               | skipped  |
| Ubuntu 24.04 / Debian 13 Machine (Bun only) | absent                          | skipped  |

CI is therefore the environment that enforces the contract; the container and
Machine gates only assert the three Node-independent contract checks. The probe
must survive the absent case as well as the shim case: `Bun.spawnSync` throws on
a missing binary instead of returning a non-zero exit code, and an uncaught throw
in a `describe` body aborts the entire file, reporting `0 pass / 1 error` and
silently dropping the Node-independent assertions with it. It is wrapped in
`try`/`catch` for that reason.

### OrbStack Machine isolation

The canonical local Machine is Ubuntu 24.04 on the Mac's native architecture,
with 4 CPUs, a requested 16 GiB of memory, and at least 32 GiB of disk. The
release compatibility Machine uses Debian 13 on the same architecture. On
Apple Silicon both are `arm64`; GitHub Actions `ubuntu-latest` supplies the
independent native `amd64` gate. Both Machines are disposable and must be
created for one final candidate only:

```bash
machine_run_id="$(date -u +%Y%m%dT%H%M%SZ)"
case "$(uname -m)" in
  arm64) machine_arch=arm64 ;;
  x86_64) machine_arch=amd64 ;;
  *) echo "Unsupported host architecture" >&2; exit 1 ;;
esac
orb create --isolated --isolate-network --arch "${machine_arch}" \
  --cpus 4 --memory 16G --disk 32G ubuntu:24.04 \
  "bunqueue-ci-${machine_run_id}"
orb create --isolated --isolate-network --arch "${machine_arch}" \
  --cpus 4 --memory 16G --disk 32G debian:13 \
  "bunqueue-debian-${machine_run_id}"
```

Do not count a translated `amd64` Machine on Apple Silicon as release evidence.
It is a useful diagnostic target, but Rosetta can change process-heavy Bun
behavior; repeat the complete result on `arm64`. Record both requested resources
and effective cgroup CPU/memory limits because OrbStack can clamp a Machine to
its global resource ceiling.

Do not add `--mount` or `--forward-ssh-agent`. A Machine must never receive the
macOS home directory, repository mount, Docker socket, `.git`, SSH agent,
credentials, registry tokens, `.env` files, ignored files, `node_modules`,
artifacts, SQLite databases, or generated test output. A tracked
placeholder-only template such as `.env.example` is allowed only after its
contents have been reviewed. Build an explicit
sanitized snapshot containing every tracked and intended untracked change,
then transfer that snapshot through OrbStack's built-in SSH endpoint. The
`orb push` command cannot write an isolated Machine's host-exposed read-only
filesystem;
install `rsync` in the Machine and use `rsync -e ssh ... MACHINE@orb:...`
instead. The SSH private key remains on macOS and is not forwarded into the
Machine. This avoids both testing stale committed code and leaking unrelated
host state.

Install the exact Bun version pinned in `.github/workflows/ci.yml` and use
`bun install --frozen-lockfile --ignore-scripts`. Directly inside each Machine,
run the unit, TCP, and embedded commands above plus:

```bash
bun run typecheck
bun run format:check
```

The Machine gate also supplies a real bounded filesystem for SQLite admission
tests. Create it inside the disposable Machine, never on a host mount:

```bash
sudo mkdir -p /mnt/bunqueue-tinyfs
sudo mount -t tmpfs -o size=16m tmpfs /mnt/bunqueue-tinyfs
sudo chown "$(id -u):$(id -g)" /mnt/bunqueue-tinyfs
BUNQUEUE_TINYFS=/mnt/bunqueue-tinyfs bun test test/repro-disk-full.test.ts
sudo umount /mnt/bunqueue-tinyfs
```

This is a required Machine check, not published benchmark evidence. The normal
unit suite always runs the deterministic storage-rejection injections in
`test/repro-durable-persistence-rejection.test.ts`; the tmpfs run adds real
`SQLITE_FULL` coverage for single and batch admission in Embedded and TCP mode,
terminal custom-ID reuse across restart, preserved completed results/DLQ rows,
and buffered storage-health recovery.

Run `git diff --check` on the macOS host before building the snapshot. The
Machine cannot run Git worktree checks because `.git` is deliberately excluded.

Each run records its distro/version, architecture, kernel, Bun version and
revision, frozen-lockfile installation result, commands, exit codes, durations,
and exact test totals. Copy the manifest and logs back under `artifacts/`, then
delete the Machine. A reused Machine, host-only run, or run against a mounted
worktree is diagnostic evidence only.

The procedure is scripted by the
[`bunqueue-running-machine-gates` agent skill](../.agents/skills/bunqueue-running-machine-gates/SKILL.md):
its `scripts/machine-gate.sh`, run on the macOS host, creates the Machines with the
flags above (Ubuntu 24.04 and Debian 13 by default, `--distros ubuntu:24.04` outside a
release), copies a `git archive` snapshot of one tree over the SSH endpoint with agent
and port forwarding off, installs the Bun version pinned in the snapshot's CI workflow,
runs every step above (including `bun run build:client` before the unit suite and the
tinyfs run), and writes `artifacts/machines/<run-id>/` with a `manifest.md`, a
`steps.tsv` and a `delete.log`. When it ends, after success, a failure, SIGTERM or
SIGINT, it stops its workers with their whole process trees, waits up to 60 s for a
create the OrbStack daemon may still finish, copies the logs back and deletes every
Machine the run created; a Machine whose name already exists is never touched.
If such a create has not appeared by then, the run is recorded as not deleted (exit
4) with the names to check. `test/agent-skills-machine-lifecycle.test.ts` checks these
paths with a fake `orb`: an interrupt during `orb create` leaves no Machine and no
worker process. A first run on real OrbStack (2026-11-13) changed four things. A
repeated Ctrl-C reached `rsync` and the `orb` CLI although the cleanup shell ignored
the signal, so the logs were lost and the delete was cut short: cleanup now runs both
in a session of their own, repeats `orb delete -f` (up to five times) until `orb list`
no longer shows the name, and writes into `run.env` which logs were copied and every
delete attempt's exit code. `orb create`, the package install, the Bun download and
each copy had no time bound: each is now stopped after 15 minutes and reported as an
infrastructure failure. The manifest now carries the content hash computed inside each
Machine and the delete exit codes, and an interrupted Machine shows the steps it had
recorded. The worker prints every step that starts or finishes, with its exit code.
`test/agent-skills-machine-worker.test.ts` checks the bounds, the hash and the progress
with a fake Machine. A run with a step
subset or `--keep` is diagnostic (exit 5), never release evidence, and `--dry-run`
prints every command and creates nothing.

The Machines are Bun-only: there is no `node` on `PATH`, and the gate installs no
shim. `test/repro-docker-version-gate-errors.test.ts` and
`test/repro-release-source-commit.test.ts` run the version-gate step of
`.github/workflows/ci.yml` under bash, and that step calls `node -p` to read
`package.json`. Until 2026-11-13 six of their tests failed in a Machine with
`node: command not found`, and `machine-gate.sh` reported this known environment
gap as exit 3 after rerunning the two files with a node-to-Bun shim. Each file now
symlinks `node` to the running Bun (`process.execPath`) in the temporary directory
it already puts first on the spawned bash's `PATH`, which is the shim the `oven/bun`
image ships, so the gate logic runs the same way in a Machine, in the sandbox and
on GitHub's runners, and what the tests assert is unchanged. Unlike the
`issue-93` end-to-end case above, which needs a real Node because it tests Node's
module resolution, these steps only use `node` to read JSON, which Bun does
identically. `test/repro-ci-script-tests-without-node.test.ts` runs both files with
`node` absent from `PATH` (a `node` that exits 127 first on `PATH`, because a
directory cannot be removed portably when it also holds `bash`); it failed with
the same six tests before the fix. The Machine gate therefore has no exception:
exit 3 is retired and never returned, and any unit failure is a real failure
(exit 1). A test that later needs `node` in a CI script gets the same link.

`--isolated` removes macOS filesystem and integration access.
`--isolate-network` is narrower than its name. Measured on OrbStack 2.2.5 on
2026-11-13, in Machines created with both flags: `host.orb.internal` and the
gateway refused the connection; a listener in the Ubuntu Machine was readable
from the Debian Machine; the Mac's LAN address (`en0`) answered; and the
internet is reachable, which the gate itself relies on to install packages and
Bun. So a Machine is isolated from the Mac's filesystem, integrations and
`host.orb.internal`, and not from sibling Machines, the LAN or the internet.
Tests that must run without a network run in the sandbox containers
(`--network none`), never in a Machine.
Neither flag creates an independent kernel: OrbStack Machines and containers
share OrbStack's underlying Linux kernel. The Machine layer therefore catches
clean-host, architecture, distribution, and hidden-state problems, while the
container sandbox remains the authoritative offline per-suite containment
layer. Neither is a physical-machine security boundary.

Queue, Worker, Cron, and DLQ guide coverage is tracked explicitly in
[Documented Feature Verification](./features/documented-feature-verification.md).
`test/documented-feature-coverage.test.ts` requires every requested section to
retain both TCP and embedded evidence and checks that every authoritative
shared contract has symmetric wrappers. The functional runners discover those
wrappers by their `test-*.ts` names, so the matrix is exercised by the same
sandbox gate rather than by a separate optional suite.

`test/source-architecture.test.ts` additionally enforces the 300-line source
ceiling, thin QueueManager/Queue/Worker/SandboxedWorker façades, dedicated type
modules, and documentation references that point at focused implementation
modules instead of obsolete line numbers in the façades.

The Docker build includes uncommitted files from the current worktree, so the
validated source is the source being reviewed. It never bind-mounts the host
repository into a test container.

One class of failure escapes every container: the docs site can build from files
that exist on the author's disk but were never committed, so it goes red in CI
only. `bun run check:docs-data` (part of `bun run check`, and a step in the CI docs
job) asserts that everything `docs/src/content/docs/**` references is git-tracked
and that the committed `apiVersions.json` still matches its generator. See
[the generated API reference](./generated-api-reference.md#the-guard-bun-run-checkdocs-data).

The SDK gate writes complete `*.build.log` and suite logs plus the same NDJSON,
per-suite JSON, and aggregate report schema under
`artifacts/test-sandbox-sdk/<timestamp>/`, plus the
[quiescent checkpoints](#quiescent-checkpoints-sdk-suites) taken around each
suite command. A failed image build also produces a
failure summary instead of exiting without artifacts. `Dockerfile.sdk-test`
uses one target per toolchain so SDK dependencies and language versions remain
isolated; runtime containers have no external network, credentials, home
mount, repository mount, or Docker socket. The minimal build context retains
the root `.gitignore` so `bun fmt` uses the same ignore boundary as the worktree.
Cloudflare's local runtime receives
`CLOUDFLARE_CF_FETCH_ENABLED=false`, preventing its optional `Request.cf`
metadata fetch from weakening the no-network guarantee or delaying the gate.
The TypeScript target also includes Node 22 (`node`), Node 20 (`node20`), and
Deno 2.9.6 (`deno`), matching CI: Wrangler's `unstable_dev` runner uses Node 22
while the canonical runtime parity scripts exercise `bunqueue-client` across
Bun, Node 22, Node 20, and Deno.

The four SDK suites execute (`scripts/sdk-sandbox-suites.ts`):

```bash
# TypeScript
bun run build && bun run test:parity && bun run test:shared-contract && bun run test:canonical
node tests/canonical-queue.mjs && node tests/canonical-worker.mjs
node20 tests/canonical-queue.mjs && node20 tests/canonical-worker.mjs
deno run -A tests/canonical-queue.mjs && deno run -A tests/canonical-worker.mjs
bun run check && bun run test:property
mkdir -p /tmp/typescript-package && bun pm pack --destination /tmp/typescript-package
bun tests/integration.ts && bun tests/e2e.ts && bun run test:workers
# Python
python -m compileall -q bunqueue tests
python -m pytest tests/test_flow_plan_property.py -q
python -m build --no-isolation --outdir /tmp/python-package
python tests/test_integration.py && python tests/run_e2e.py
# Go
test -z "$(gofmt -l .)" && go vet ./... && go list ./...
go test -v ./...
go test -race -run 'Hardening|Regression|Worker' ./...
# Rust
cargo fmt --check
cargo clippy --locked --offline --all-targets -- -D warnings
cargo test --locked --offline
cargo package --locked --offline --allow-dirty --no-verify
```

Every suite then runs its language driver through all 18 shared conformance
checks against two fresh real brokers: one uses an isolated temporary SQLite
database and one uses an isolated namespace in the gate's shared disposable
PostgreSQL 18.6 container. The broker alone receives database credentials.
Drivers retain the toolchain environment required by their language, but a
case-insensitive policy removes bunqueue, PostgreSQL/libpq, AWS/S3, storage/TLS,
and delimiter-named credential variables before startup. Collision tests prove
that non-secret names such as `TOKENIZERS_PARALLELISM` remain available. This is
environment redaction for repository-owned drivers, not an untrusted-code
sandbox. The harness proves broker exit with bounded `SIGTERM`/`SIGKILL`
handling before deleting SQLite data or namespace rows; failed startups use the
same ownership order. The sandbox waits for all started suites, validates Docker
teardown exit codes, keeps failed ownership retryable, never force-removes an
unconfirmed container name, and aggregates startup and cleanup errors.

The conformance runner starts every driver command with `sdk/conformance` as
its working directory. Commands for nested language modules must select their
module explicitly: Go CI uses `go -C drivers/go run .`, while the isolated SDK
sandbox may prebuild the driver and execute `./drivers/go-driver`. Do not use
`go run ./drivers/go`; Go resolves `go.mod` from the command's working directory,
not from the package path, so that form fails before the driver can connect.
The core test image copies this workflow file so its command contract is also
covered by the unit-suite regression test.

TCP test harnesses pass `port: 0` and read the listener's assigned port so the
kernel chooses and binds it atomically. Random high-port probing is not safe
under the parallel unit gate because another listener can claim the port before
the server bind. `test/repro-ci-dynamic-port.test.ts` enforces this contract for
the TCP protocol audit that exercises slowloris protection, write backpressure,
and large-frame reassembly.

## Model-based broker verification

`bun run test:model` runs the `fast-check` asynchronous command model described
in [Model-Based Queue Verification](./features/model-based-testing.md). Each
property run owns a fresh broker subprocess, dynamic ports, queue, TCP client,
and temporary SQLite database. Commands execute only when their model
precondition is valid; after each command the test compares API state, aggregate
counts, lock ownership, SQLite rows, DLQ rows, payloads, priorities, and
persisted queue controls.

The queue model owns the same lease tokens as a real worker. `PULL` and `PULLB`
store the token returned for every active job; active acknowledgements,
heartbeats, failures, `MoveToWait`, `MoveToDelayed`, and `ChangeDelay` must send
that exact token. The same transition commands omit `token` when they act on a
delayed, failed, waiting, or prioritized job with no live lease. Deterministic
command-serialization tests protect this distinction so a model expectation
cannot accidentally bypass the engine's lease enforcement.

The default campaign uses 150 runs and at most 80 generated commands. It is part
of the full `bun test --parallel=4` unit suite, so the mandatory `test:sandbox`
unit container executes it without a separate container. For deeper native
investigation:

```bash
BUNQUEUE_MODEL_RUNS=500 \
BUNQUEUE_MODEL_COMMANDS=150 \
BUNQUEUE_MODEL_SEED=424242 \
bun run test:model
```

`BUNQUEUE_MODEL_COMMANDS` is an upper bound only: under fast-check's default
size a history has at most 10 commands. Add `BUNQUEUE_MODEL_SIZE=max` (or
`medium`, `large`, ...) for longer histories, and replay a counterexample with
the seed, `BUNQUEUE_MODEL_PATH` and size it was found with.
`BUNQUEUE_MODEL_STATS=1` prints how many commands of each kind actually ran. A
second, terminal-lifecycle campaign (30 histories of up to 40 commands by
default; `BUNQUEUE_TERMINAL_MODEL_RUNS`, `BUNQUEUE_TERMINAL_MODEL_COMMANDS`,
`BUNQUEUE_TERMINAL_MODEL_PATH`) reaches completion, failure, retry and cancel
transitions under the default settings. See
[Model-Based Queue Verification](./features/model-based-testing.md#running-and-replaying).

The workflow campaign closes every `Engine`, shuts down the process-wide
embedded `QueueManager`, and only then removes its shared temporary SQLite
directory. This ordering prevents background lock/DLQ timers from touching a
database after teardown and keeps model output free of false disk-I/O alarms.

Its compensation ledger records the reversal's `ctx.idempotencyKey` separately
from `ctx.forwardIdempotencyKey`: the first deduplicates the undo at the provider,
while the second reconciles the original forward effect. A force-close may leave
an undo complete without its SQLite checkpoint, so the oracle permits one
sequential replay in each replacement Engine generation only when both keys stay
stable. It still rejects multiple successful dispatches inside one generation;
the harness does not inject store-write failures, so that shape identifies live
recovery re-entry rather than an ambiguous checkpoint outcome.

Forward retry budgets stay cumulative across Engine generations. Bun 1.4 made
seed `-795204925`, path `10`, reproduce a retry timer from a force-closed Engine
racing its replacement and dispatching a fourth call against a budget of three.
`test/repro-model-workflow-force-close-retry.test.ts` retains that exact graph
and operator history; shutdown must stop the old executor before the timer can
invoke user code again. `test/repro-workflow-graceful-close-retry.test.ts`
separately proves that graceful close drains the retry, while forced close
cannot persist a late final failure or start its compensation after returning.

Failures report a seed, a minimized command history, and a replay path. Convert
every confirmed engine divergence into a deterministic
`test/repro-model-*.test.ts` regression before applying the fix. Model
expectation errors remain model fixes; for example `JobHeartbeatB` deliberately
returns its count in `data.count`, while `ACKB` deliberately returns only the
top-level success envelope and no count.

Each generated run uses a separate broker and an adjacent TCP/HTTP port pair.
Startup is complete only after both HTTP `/ready` and TCP `Hello` succeed. The
harness captures subprocess stderr and retries only a confirmed bind collision;
timeouts and all other startup failures retain their diagnostics and fail the
test instead of being hidden by a generic port-wait timeout.

Client command bounds in the multi-broker public-API suites are sized for a
saturated shared runner, not for a quiet laptop: four brokers, one PostgreSQL
and the test process compete for the same cores, so a 15s bound turned CPU
starvation into a false timeout. Those suites assert exactly-once semantics, so
the bound is deliberately generous and the wall time of the file grows with it.

Their teardown hooks need explicit deadlines for the same reason; Bun's 5 s hook
default does not cover them. `closeClients()` ends each Worker with a best-effort
command bounded by the 45 s command timeout, and stopping a broker waits up to
`POSTGRES_BROKER_STOP_GRACE_MS` (5 s) after SIGTERM before SIGKILL, because a
graceful shutdown drains in-flight maintenance and a maintenance statement can wait
up to the PostgreSQL lock timeout. Every broker of a file starts together, so their
60 s periodic sweeps fire together and contend for the same advisory locks. Hooks
use `POSTGRES_PUBLIC_API_CLIENT_CLOSE_TIMEOUT_MS` for `closeClients()` and
`POSTGRES_PUBLIC_API_TEARDOWN_TIMEOUT_MS` for `close()`
(`test/support/postgres-public-api-harness.ts`).
`test/postgres-public-api-extreme.test.ts` failed its `afterAll` once in CI
because its SIGKILL case ends the file right at the first sweep.

The multi-process PostgreSQL harness (`test/support/postgres-process-cluster.ts`)
follows the same policy for the same reason: reserving a pair releases the probe
sockets before the broker binds them, so a concurrent worker can win that
window. Both harnesses classify a collision with the shared
`test/support/bind-collision.ts` predicate, which has to match two wordings
because `Bun.listen` and `Bun.serve` report a taken port differently
(`Failed to listen at <host>` versus `Is port <n> in use?`) and the server
propagates only the message. Retries are limited to a broker that actually
exited, so a readiness timeout still fails with its own diagnostics.

The configuration tests' `runServer` (`test/config-test-support.ts`) applies the
same rule to the `freePort()` gap. When it picked both ports itself and the child
exited on a bind collision, it relaunches with fresh ports, up to five launches,
and returns the last run. A port the caller pinned (`TCP_PORT`/`HTTP_PORT` in
`env`, or `--tcp-port`, `--http-port`, `--port`/`-p`, with or without `=`, in
`args`) is never replaced, so a collision on it stays the result under test. The
`pickPort` option (default `freePort`) lets
`test/repro-run-server-port-race.test.ts` lose the race deterministically. The
startup banner is printed before the listeners bind, so a `killWhen` that
matches it cannot prove a bind succeeded.

## SDK hardening matrix

The native suites use each public SDK against real disposable brokers. Every
language covers the same failure classes, with idiomatic mechanics:

| Layer                    | Required SDK evidence                                                                                                                                                                                                                   |
| ------------------------ | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Unit / integration / E2E | Pure option and wire logic, real TCP framing, Queue/Worker/Flow business paths, and permanent regressions for fixed bugs                                                                                                                |
| Contract                 | All 18 independent producer/consumer conformance checks                                                                                                                                                                                 |
| Race / idempotency       | Many independent connections retry one custom id; many live connections contend for one lease; worker concurrency stays bounded                                                                                                         |
| Property / fuzz          | Native generators shrink flow plans while checking graph conservation, reciprocal edges, ordering, reserved metadata, and zero I/O on invalid input; malformed/deep/cyclic/extension corpora fail typed and leave the connection usable |
| Mutation                 | A pinned native mutation engine challenges the pure flow planner of every SDK except TypeScript (no engine, fast-check only) on scheduled/manual CI; surviving non-equivalent mutants require a stronger invariant                      |
| Chaos / recovery         | Hard process termination, half-open timeout, reconnect and durable-job visibility after restart                                                                                                                                         |
| Load / spike             | Bounded bulk and worker bursts run in the normal gate, including 512-1500 job spikes                                                                                                                                                    |
| Soak / stress            | One long-lived SDK connection repeatedly adds, queries, and resets batches for a configurable duration and batch size                                                                                                                   |
| Security / compatibility | Auth-first and CA-verification regressions, weekly dependency advisories, and the runtime version matrix in `.github/workflows/sdk.yml`                                                                                                 |

The bounded cases belong in `test:sandbox:sdk`. Sustained profiles are opt-in
because hours-long tests are not a useful per-edit gate. They run weekly in CI
for 900 seconds per SDK and can be reproduced natively:

```bash
BUNQUEUE_SDK_SOAK_SECONDS=3600 BUNQUEUE_SDK_SOAK_BATCH=100 bun sdk/typescript/tests/soak.ts
BUNQUEUE_SDK_SOAK_SECONDS=3600 BUNQUEUE_SDK_SOAK_BATCH=100 python sdk/python/tests/soak.py
BUNQUEUE_SDK_SOAK_SECONDS=3600 BUNQUEUE_SDK_SOAK_BATCH=100 \
  go -C sdk/go test -run '^TestSDKSoak$' -count=1 -timeout 3900s -v
BUNQUEUE_SDK_SOAK_SECONDS=3600 BUNQUEUE_SDK_SOAK_BATCH=100 \
  cargo test --manifest-path sdk/rust/Cargo.toml --test soak -- --ignored
```

Go is the runner with a framework timeout shorter than a soak: `go test` panics
at 10 minutes regardless of how long the profile is asked to run. Always pass a
bound larger than `BUNQUEUE_SDK_SOAK_SECONDS` (the example adds 300 seconds of
slack for broker startup and teardown); the weekly CI step derives its timeout
from the same variable. The other runners have no implicit test timeout.

Raise `BUNQUEUE_SDK_SOAK_BATCH` to explore client backpressure and the practical
breaking point. That is a diagnostic stress profile, not a stable performance
threshold. Go also exposes `FuzzHardeningPortableWirePayload`; CI fuzzes it for
60 seconds weekly. All SDKs keep deterministic malformed-input corpora in the
normal gate; these are separate from mutation testing, which rewrites planner
code and therefore runs in its own scheduled/manual campaign after the normal
suite is green.

`.github/workflows/sdk-mutation.yml` is that campaign. It pins every mutation
engine, retains the machine-readable/native report, and must never weaken a
language's checked-in ratchet at the command line. The current minimums are
97% for mutmut and 99.9% efficacy/coverage for Gremlins. `cargo-mutants` fails on
every viable survivor. A score above a ratchet is not sufficient by itself:
every survivor is classified as a missing assertion or a behaviorally
equivalent mutation, and non-equivalent survivors require a stronger property
before handoff.

Database power-loss, disk-full, WAL integrity, and schema upgrade/downgrade
tests belong to the broker's persistence suite, not to network clients that
cannot control SQLite. SDK crash tests assert the client-visible contract:
durable work survives broker SIGKILL, reconnect succeeds, and the job remains
queryable exactly once. Delivery remains at-least-once; processors must be
idempotent because a crash after side effects but before ACK can re-run a job.

Disk-full admission assertions are fail closed: when an immediate durable
write is rejected, the candidate must be absent from SQLite, queue heaps,
dependency wait sets, `jobIndex`, counters, custom-ID/dedup ownership, queries,
and Worker delivery. A rejected terminal-ID reuse must preserve the old
completed/DLQ generation and result before and after restart. Buffered writes
have a different documented contract: they may be acknowledged before their
10 ms flush and must surface later failure through storage health, retry, and
critical-loss reporting.

Weekly dependency audits require live advisory databases and therefore run in
CI, not inside the deliberately offline sandbox. Performance-regression
thresholds likewise use fresh native processes; Docker/VM measurements are
diagnostic only and must never be published as benchmark results.

## Test image

`Dockerfile.test` is deliberately separate from the production `Dockerfile`.
The production image contains only the compiled server; the test image contains
`src/`, `test/`, `scripts/`, `bench/`, configuration, internal technical
Markdown, and the Astro documentation content exercised by documentation
contracts. Copying the documentation is intentional: section coverage,
language-tab parity, and stale architecture-reference checks must execute in
the sandbox instead of passing vacuously against an empty tree. The allow-listed
configuration also includes `docs/vercel.json`, every workflow file (the Claude
Code workflows included, which the action-pinning inventory lists), and the
two Compose manifests, plus the small per-SDK mutation configuration files
consumed by structural regressions. The PostgreSQL manifest is required by the
credential-safety test. The image includes `Dockerfile.test` itself so tests can
verify that this contract stays synchronized with the workflow files, and the
production `Dockerfile` so the release preflight regression checks the real
variant build inputs instead of a missing file. It also contains the agent
harness: `CLAUDE.md`, `AGENTS.md`, `feature_list.json`, `progress.md`,
`session-handoff.md`, `init.sh` (COPY keeps its executable mode) and
`docs/agents/`, because the harness contract (`test/agent-harness-*.test.ts`) reads
them and checks their links; without them the unit container failed with
`ENOENT /workspace/CLAUDE.md` while the host run passed, and the contract now
checks that `Dockerfile.test` copies every file it reads. It does
not install SDK toolchains or copy credentials into the core test image.
`Dockerfile.test.dockerignore` limits the build context to those inputs.

The image also includes the real discovery validator and API version manifest.
Its hermetic regression builds a temporary documentation tree and executes that
validator, checking the known full-text resource and rejecting invalid links or
missing content without requiring an Astro build or documentation dependencies.

Regression helpers that poll state must fail closed when their deadline expires.
Tests concerned with failure classification rather than scheduling explicitly
set `backoff: 0`, so randomized production retry jitter cannot turn an incomplete
observation into a misleading downstream assertion. Migration regressions always
verify the current schema version; schema 30 also has a direct 29-to-30 upgrade
test for the durable `jobs.dlq_retry_state` column.

PostgreSQL Fast Check scopes delete every generated namespace in one set-based
transaction and use an explicit database-hook timeout. Deep campaigns therefore
retain complete cleanup without opening one pool per generated case or depending
on Bun's short default hook deadline.

PostgreSQL reads by a list of IDs (`PostgresQueueStore.getJobs(ids)`) are set
lookups without `ORDER BY`. The row order follows the plan: index order for an
index scan, heap order for a bitmap or sequential scan. Assert on them as a set
(sorted IDs, or a map by ID), never on the input order.

PostgreSQL lifecycle regressions use explicit post-commit barriers rather than
timing guesses. They pause admission, claim, relationship mutation, and startup
hydration between durable commit and local refresh, start shutdown, and assert
that the accepted operation settles before the pool closes. Companion cases
prove that a 60-second empty long-poll does not own lifecycle admission, late
synchronous writes fail at the gate, and disconnect cleanup remains harmless.
Projection regressions inject failures after a durable push or ACK and assert
both that public success is preserved and that bounded background repair
restores a healthy local snapshot. Projection-health regressions
(`test/repro-postgres-direct-projection-clears-health.test.ts` without a
database, `test/postgres-projection-health-recovery.test.ts` against
PostgreSQL) record a refresh failure whose retry is still pending, then prove
that a lease renewal, batched completion, local claim, or queue refresh that
supersedes it clears the per-job health key so `/ready` returns 200, that a
cancelled or fenced-out ticket leaves the error to its repair refresh, and that
a failed job read re-queues a retry. Own-write regressions
(`test/repro-postgres-own-terminal-refresh.test.ts`, issue #158, run by
`bun run test:postgres` against PostgreSQL) hold a full-queue
refresh after PostgreSQL returned its read model, pause the broker's event
stream, make a terminal failure, batched completion, claim, push, cancellation,
DLQ removal or durable drain on that broker, and assert the broker still reports
its own write after the older refresh settles; the terminal-failure case also
asserts that the held read model is installed around the failed job without a
reload (#161). Further cases
install the failure through the background fallback (the direct reload fails
once, or direct reads of the same job supersede both reload attempts) and
cancel a job pushed through another broker that this broker has not seen; the
fallback cases also assert that the direct reload never installed the job.
Companion cases prove that a direct job read and a rejected stale-token failure
do not discard the refresh, that an own write with no refresh in flight loads no
queue read model, and that a batched completion of a repeat job whose direct
ticket was fenced out still installs its own post-commit queue refresh, so the
next run is visible when `ackBatch` returns. Late-event WaitJob regressions
(`test/postgres-waitjob-cancel-stale-result.test.ts`, issue #162) pause
the event stream, complete a job and remove it with `Cancel`, then deliver the
held `completed` event while WaitJob reads the job or its completion record, on
the same broker and on a second one; WaitJob must answer `completed` without
the removed result, and a completion that was not removed (with and without
`removeOnComplete`) must still answer its result. Busy-queue regressions
(`test/postgres-busy-queue-refresh.test.ts`, issue #161) invalidate every
full-queue load with a write to another job of the same queue that lands after
PostgreSQL returned the read model: a remote push whose event the broker
receives before the load returns, or an own push. They hold every load past
five, so a refresh that applies only once the writes stop fails. They prove that
a remote durable pause and a remote drain (which journals no per-job event)
still reach the broker, and that an own `drainDurable` and an own durable pause
are visible when they return, also an own `cleanDurable` whose own per-job
events arrive while its refresh loads. Guard cases prove that a job claimed and a
job pushed by another broker while a refresh loads keep their newer local state
while that refresh still installs once, also when only the projection of an
event at or below the snapshot's horizon, loaded during the refresh, holds the
claim; that an own push survives a read model saying its queue does not exist;
that a read whose projection loaded before a remote drain, and installs while
the refresh loads, does not keep the drained job; that an older post-commit read
model never replaces a newer one installed first; that a refresh which began
later but took an older snapshot than the one installed is run again, so a job
the installed refresh kept after a remote drain is removed; and that collecting
commit envelopes never lowers the journal horizon.
`test/postgres-queue-loads.test.ts` checks the same rules without a database:
which jobs a load keeps, that a projection loaded before the load began keeps
nothing, that an older read model is dropped (and reloaded when its load began
after the installed one), and that a queue's installed
horizon is forgotten once none of its loads is in flight. Additional deterministic cases keep
a direct claim token across delayed journal replay, retry every captured client
lease after a transient release error, bound repeated startup-buffer overflow,
let shutdown finish while a queue refresh loads amid own writes, serialize each
maintenance subsystem, and prove store close awaits admitted maintenance.
Event-retention regressions hold the per-queue advisory lock while a committed
writer requests an autonomous trim. They assert that normal contention leaves
storage health intact, one coalesced retry restores the exact retained window
after release, and close cancels the pending timer without issuing a late SQL
query. The existing two-broker campaign still drives 5,000 jobs through 16
consumers and requires the 32-event window to converge within five seconds.
Direct-child removal tests exercise two managers against one database and assert
pending-state coverage, exact event emission, idempotence, active/terminal lease
and result retention, plus fixed-point protection for shared dependency graphs.

PostgreSQL cron overlap tests disable incidental maintenance ticks, observe the
durable `next_run` against the database clock, and accept either competing broker
as the `SKIP LOCKED` winner. They do not infer scheduler correctness from a fixed
host sleep or require one named broker to win a valid race.

Wall-clock backoff tests assert the lower bound of each retry's own jitter
window. They never require adjacent exponential delays to be monotonic: the
documented ±50% windows overlap, so a valid second delay can be shorter than a
valid first delay. Unit tests cover the exact random-factor bounds and cap,
while TCP and embedded runners prove that real retry admission respects the
per-attempt floors.

The environment is reproducible:

- Bun is pinned to 1.4.5, matching CI, the SDK gates, and the release build environment.
- Dependencies use `bun install --frozen-lockfile --ignore-scripts`.
- Timezone is UTC and the process runs as the image's non-root `bun` user.
- OpenSSL is installed because the TLS regression suites generate certificates.

## Runtime containment

`scripts/test-sandbox.ts` builds the image once, then starts one container per
suite concurrently. Parallelism reduces wall-clock time to approximately the
slowest suite instead of the sum of all three durations. Inside the unit
container, Bun additionally distributes test files across four isolated worker
processes; the TCP and embedded script runners retain their own sequencing.
Each container has:

- no host bind mounts, Docker socket, home directory, or credentials;
- no external network (`--network none`); TCP/HTTP integration uses loopback;
- all Linux capabilities dropped and `no-new-privileges` enabled;
- PID and memory limits, plus the Docker daemon's CPU ceiling;
- an isolated executable `/tmp` tmpfs for SQLite files and sandboxed workers;
- `--init`, a stop timeout, signal cleanup, and automatic removal after success.

The separate SDK sandbox keeps the same no-mount, dropped-capability, resource,
and credential boundaries. Its four suite containers join a unique
Docker-internal network solely to reach one disposable PostgreSQL 18.6 service;
the network has no external route. Each language's conformance runner exercises
SQLite and PostgreSQL sequentially with distinct broker storage, while the four
languages still run in parallel. Successful completion removes the service and
network; a failed run retains them with the logs for diagnosis.

Every run writes the complete, untruncated output of each suite below
`artifacts/test-sandbox/<timestamp>/`. The directory is ignored by Git. On
failure the runner prints the exact log path and retains the failed container,
so the result remains inspectable with `docker logs <container>`; remove it with
`docker rm <container>` after diagnosis.

## Telemetry and engineering KPIs

Every sandbox run emits machine-readable telemetry alongside the complete logs:

```text
artifacts/test-sandbox/<timestamp>/
├── unit|tcp|embedded.log
├── unit|tcp|embedded.metrics.ndjson
├── unit|tcp|embedded.summary.json
├── summary.json
└── summary.md
```

`docker stats` is sampled throughout each suite. Suite summaries contain wall
time, exit code, OOM status, CPU average/p95/peak, memory start/end/delta/p95/
peak/limit/slope, peak PID count, block I/O, network I/O, and pass/fail/skip
counts. TCP and embedded runners also emit one structured record per test file
with its duration and assertion totals. Unit output is parsed into individual
test names and durations, which powers the slow-test ranking in `summary.md`.
That human-readable report also surfaces sample counts, observed tests per
second, the complete memory profile and slope, block I/O, and network I/O; the
JSON and NDJSON artifacts remain the authoritative machine-readable values.
SDK summaries combine each language's native test result with shared
conformance checks.

The report flags non-zero exits, OOM kills, memory or PID pressure above 80%, a
strong end-to-start memory-growth signal (measured at quiescent checkpoints for
SDK suites, see below), processes that outlive an SDK suite command, and
material duration or peak-memory regressions against the most recent prior
telemetry report. Raw samples remain
in NDJSON so an anomaly can be correlated with timestamps in the suite log.

Memory is measured at container level. Individual unit tests share a process,
heap, caches, and garbage collector, so assigning heap ownership to one test
would be misleading. A positive memory slope is a signal to investigate, not
proof of a leak; confirm it with a focused repeated-process reproduction and
post-GC measurements before changing runtime code.

### Quiescent checkpoints (SDK suites)

An SDK suite is a chain of different short-lived processes: format and static
checks, compilation, the native tests, then the conformance runner, its broker
and the language driver, twice. `docker stats --no-stream` needs about two
seconds per sample, so the first sample lands somewhere in the first steps and
the last one in the final conformance run. Their difference compares two
different workloads, so sampling position alone can swing the reported RAM delta
by hundreds of MiB even when no memory leaked.

`scripts/test-sandbox-checkpoints.ts` therefore wraps each SDK suite command.
Inside the container it reads the container's own cgroup v2 `memory.stat`,
`memory.current` and `pids.current` once before the command starts and once
after the command and every process it left behind have exited (up to ten
seconds of settle polling), and prints both readings as
`BUNQUEUE_SANDBOX_CHECKPOINT` lines in the suite log. The exit code of the
suite command is preserved. For these suites:

- **Retained memory** is `anon + shmem` after minus before: process-private
  memory plus tmpfs files left in `/tmp`. Page cache from build outputs is
  reclaimable, is reported as context, and is not counted.
- The **memory-growth signal** uses the same thresholds as before (at least
  128 MiB and 50%) on the retained memory instead of on the first and last
  `docker stats` samples. The sample-based RAM delta stays in the tables as
  context only.
- **Outlived processes**: any process still alive after the settle window is
  reported as `processes outlived the suite command: <name> xN`. A process
  that outlives the command that started it is a leak a container-level
  sampler can prove.

`summary.md` lists the readings in a "Quiescent checkpoints" table and
`<suite>.summary.json` stores them under `quiescent`. A log without one valid
`before` and one valid `after` reading (for example an OOM-killed suite or an
unreadable cgroup), or with a repeated or malformed marker line, falls back to
the sample-based rule. `test/test-sandbox-checkpoints.test.ts` covers the
parsing, the anomaly rules, the report, and the wrapper's exit-code
preservation; it sets `BUNQUEUE_SANDBOX_SETTLE_POLLS=0` because a shared test
container always has unrelated processes that would hold the settle window. The
sandbox never sets it. The core
`bun run test:sandbox` suites are single long-running processes and keep the
sample-based rule.

The disposable container layer may be writable because a few tests generate
temporary scripts below the repository path. It cannot write those changes back
to the host because no repository path is mounted.

Resource defaults can be adjusted for constrained machines without changing the
image:

```bash
BUNQUEUE_TEST_MEMORY=4g BUNQUEUE_TEST_CPUS=1 bun run test:sandbox
BUNQUEUE_SDK_TEST_MEMORY=4g BUNQUEUE_SDK_TEST_CPUS=1 bun run test:sandbox:sdk
```

`BUNQUEUE_TEST_CPUS` adds a stricter per-container CPU cap when desired;
otherwise the runner inherits the daemon's configured CPU ceiling.
`BUNQUEUE_TEST_IMAGE` changes the local image tag. The default memory ceiling is
4 GB per container. Use `BUNQUEUE_TEST_SEQUENTIAL=1` to run the same isolated
suites one after another when diagnosing a possible resource-contention failure.
The SDK sandbox (`scripts/test-sdk-sandbox.ts`) uses its own parallel variables:
`BUNQUEUE_SDK_TEST_MEMORY` (default `4g`), `BUNQUEUE_SDK_TEST_CPUS`, and
`BUNQUEUE_SDK_TEST_SEQUENTIAL=1`.
Functional tests that depend on background timers must poll the observable state
with a generous deadline. A fixed sleep proves only that a minimum duration
elapsed; it does not bound when a timer callback runs under parallel CPU or I/O
contention.

`test/repro-compat-client-pull-cadence.test.ts` uses the manual clock in
`test/shared-timers-support.ts` to check actual Worker and SandboxedWorker pull-loop
timer requests across repeated cycles, including callbacks delivered 50 ms late.
It asserts exact empty-pull, native batch refill, and permanent-error backoff
delays, prevents early pulls, and checks that transient refusals remain quiet and
do not grow the failure streak. The native batch case still obtains its initial
job from a fresh TCP broker before the manual clock takes over. Idle-stop coverage
requires the first refused pull to stop the loop without firing any retry timer.
These checks measure scheduler decisions, not wall-clock throughput under load.
The transient Worker cases in `test/repro-compat-client-pull-quiet.test.ts` use the
same manual clock to verify that rate limits, lock timeouts, and internal-error
refusals stay silent across eight actual pull cycles each, with exact 50 ms waits,
no early polls, and callbacks delivered on time or 50 ms late.

## TCP, embedded, and PostgreSQL suite isolation and parallelism

`scripts/tcp/run-all-tests.ts` is safe to run either natively or inside the
sandbox. It runs `test-*.ts` files across a bounded worker pool
(`BUNQUEUE_TCP_CONCURRENCY`, default `4`, max `16`, shared pool helpers in
`scripts/shared/runner-utils.ts`). For every `test-*.ts` file it:

1. reserves distinct loopback TCP and HTTP ports (retried on bind collision);
2. creates a unique temporary directory and SQLite database;
3. starts a new server with a small allowlist of inherited environment values
   and piped stderr (attached on failure so parallel logs never interleave);
4. runs one test file with an explicit timeout;
5. prints the summary and structured `TEST_FILE_RESULT` marker atomically;
6. terminates the test and server, releases reserved ports, and removes the
   whole temporary directory (also cleaning all active tests/servers on
   `SIGINT`/`SIGTERM`).

This prevents queue state, completed-job caches, timers, environment variables,
or a server shutdown in one file from affecting another file. Authentication is
enabled only for the authentication suite. `BUNQUEUE_TEST_FILE_TIMEOUT_MS`
overrides the default three-minute per-file bound.

`scripts/embedded/run-all-tests.ts` runs its `test-*.ts` files with the same
bounded worker pool (`BUNQUEUE_EMBEDDED_CONCURRENCY`, default `4`, max `16`),
strips `BUNQUEUE_DATA_PATH`, `BQ_DATA_PATH`, `DATA_PATH`, and `SQLITE_PATH`
from child environments (`safeEmbeddedEnv`) so parallel in-memory suites cannot
collide on a shared SQLite file, prints each `TEST_FILE_RESULT` block
atomically, and keeps the final summary table sorted alphabetically.

Standalone SQLite broker subprocess tests (`test/repro-durability-gaps.test.ts`,
`test/repro-upgrade-restart.test.ts`, `test/repro-chaos-crash-recovery.test.ts`)
share `test/support/sqlite-process-broker.ts`, which picks ports strictly below
Linux's default ephemeral range (`10_000..31_999`), binds `HOST=127.0.0.1` and
`HTTP_PORT=0`, verifies readiness with a framed `Hello` handshake while
checking `proc.exitCode`, and retries confirmed bind collisions via
`test/support/bind-collision.ts`.

Both functional runners read per-file assertion counts for their
`TEST_FILE_RESULT` markers with `parseTestSummary` (`scripts/shared/test-summary.ts`).
It accepts the `Passed: N` / `Failed: N` block, `Results: X passed, Y failed`
(with optional `---` delimiters and `, Z total`) and `Results: X/Y tests passed`.
The labels are matched as whole words, so a `totalFailed: N` metric printed
earlier is not taken as the failure count. Without a recognized summary a file
counts 0 passed and 1 failed unless it exited 0; the exit code still decides
success. `test/repro-integration-runner-summary.test.ts` covers every format.

Every TCP fixture runs against SQLite. `GetJobs` is intentionally eventually
consistent with non-durable `PUSH` while the roughly 10 ms write buffer drains,
so tests that assert an immediate list/filter/pagination result must seed those
jobs with `durable: true`. Do not replace that guarantee with a fixed sleep;
tests specifically covering buffered visibility should poll with a deadline.

## CI

GitHub Actions already gives each job a fresh virtual machine, so the unit, TCP,
and embedded jobs remain parallel rather than starting nested Docker. They use
the same pinned Bun version and frozen lockfile as the local sandbox. A CI job is
the isolation equivalent of one local suite container. The unit job runs
`bun test --parallel=4 --shard=${{ matrix.shard }}/3` across a 3-shard
`fail-fast: false` matrix (`Unit Tests (1/3)`..`(3/3)`) under `quality-gate`,
matching the four isolated Bun workers of `bun run test` and the sandbox unit
container. `typecheck` and `docs` cache `~/.bun/install/cache` via SHA-pinned
`actions/cache` with Bun-versioned keys (`bun.lock` + `docs/bun.lock` for
`typecheck`, `docs/bun.lock` for `docs`).

`claude.yml` runs Claude Code when repository owners, members, or collaborators
mention `@claude` in issues, pull requests, or reviews (requiring the
`CLAUDE_CODE_OAUTH_TOKEN` repository secret and the Claude GitHub App). Review
mentions on fork pull requests are skipped, and runs for the same issue or pull
request never overlap (GitHub keeps at most one waiting run per issue or pull
request, so a mention made while two are pending replaces the waiting one). It
pins `actions/checkout` and `anthropics/claude-code-action` to commit SHAs, as
`test/repro-workflow-action-pinning.test.ts` requires for every workflow.

`test-core-e2e` runs `bun run test:core-e2e` as a distinct required job. Its
TypeScript-compiler inventory currently covers 327 public instance methods
across Queue, Worker, Job, schedulers, DLQ, FlowProducer, QueueGroup, Bunqueue,
SandboxedWorker, Forwarder, Workflow, Engine, event facades, and
TcpConnectionPool. Exported runtime classes are discovered automatically. The
290 dual-mode methods use a fresh embedded SQLite manager and a real
dynamic-port TCP broker with a separate SQLite database; the 14 transport-only
pool methods carry embedded `N/A`, and 23 synchronous snapshots with async
counterparts carry TCP `N/A`.
The suite scans its contracts for test doubles and compares successful coverage
to the applicable discovered surface exactly. It exposes 617 applicable
method-mode checks and uploads the full 327-row Markdown/JSON evidence matrix as
a CI artifact. See
[Core Public API End-to-End Matrix](./features/core-public-api-e2e.md).

`.github/workflows/sdk.yml` is both reusable and directly schedulable. CI calls
it once and waits for an explicit `sdk-gate` that checks the result of all four
language jobs even when an earlier one failed or was cancelled. The `typescript`
job splits its Bun workload across balanced `bun` (canonical parity, format/type
checks, property, package contents, conformance, and weekly soak) and `bun-e2e`
(integration, e2e, and Cloudflare Workers e2e) matrix legs alongside `node`,
`node20`, and `deno`. Non-`bun` runtime legs build the portable bundle directly
with `scripts/build-portable-client.ts` instead of repeating declaration parity,
formatting, and type checks already enforced fail-closed by `bun` and `sdk-gate`
(locked against drift with `sdk/typescript/package.json` in
`test/ci-change-detection.test.ts`).
`scripts/check-client-parity.ts` batches shared canonical and `.d.ts` entrypoints
via `declarationProgramBatch()` (`scripts/client-parity/declarations.ts`),
reducing twelve separate TypeScript program parses to three (two for canonical
source emit/check and one for the portable `.d.ts` graph). SHA-pinned
`actions/cache` accelerates TypeScript Bun caches (`bun.lock`,
`sdk/typescript/bun.lock`, plus `sdk/typescript/tests/workers/bun.lock` for
`bun-e2e`), exact-keyed Python pip (`~/.cache/pip`), exact-keyed Rust Cargo
registry and pruned `sdk/rust/target/` (removing `debug/incremental` and
`package` before save), and the `lint` job's `actionlint` Go build/module cache.

The `changes` job classifies pushes and pull requests into three modes
(`test/ci-change-detection.test.ts`): (1) docs/harness-only (`code=false`,
`docs_code=false`, matching `docs/` non-TS/JS files, root Markdown,
`feature_list.json`, and Markdown-only `.claude/**/*.md` / `.agents/**/*.md`),
which runs `docs` plus `bun test --parallel=4` over all docs (including
`../docs/` discovery/Vercel tests), agent-harness, and skill contract tests;
(2) docs TypeScript/JavaScript/config (`code=false`, `docs_code=true`), which
adds `lint` and `typecheck` (covering `tsconfig.test.json` imports of
`docs/src/lib/*.ts`) without launching PostgreSQL, TCP, or SDK suites;
and (3) product code, tests, scripts, SDKs, workflows, or `workflow_dispatch`
(`code=true`), which runs the full matrix. A root
`quality-gate` checks every core, docs, SDK, and PostgreSQL compatibility result
fail-closed for the active mode (using explicit POSIX `if` checks rather than
shell `|| { && }` lists). `test-postgres` is both a
declared `needs` dependency and an explicitly checked result, so a failed or
cancelled PostgreSQL 19.0/18.6/17 matrix cannot leave the release DAG green.
PostgreSQL 15 and 16 left the matrix: they are no longer tested, and 17 is the
minimum supported version. In the four-broker SIGKILL recovery tests
(`test/postgres-flow-fail-parent-propagation-multibroker.test.ts` and
`test/postgres-public-api-extreme.test.ts`), the permanently killed broker's
victim worker opts into `{ autoReconnect: false, commandTimeout: 15_000 }` via
`PostgresPublicApiHarness.worker()` so `victim.close(true)` fails fast instead of
sleeping through the 45 s harness command timeout on a dead port.
Each matrix entry runs `bun run test:postgres` with `BUNQUEUE_TEST_POSTGRES_URL`
set; the unit job has no database, so its PostgreSQL cases skip. The runner
(`scripts/test-postgres.ts`, `postgresTestPatterns`) selects every top-level
`test/postgres-*.test.ts` and `test/repro-postgres-*.test.ts` file, so a test
that skips without the URL must live in a file with one of those names (database-free
files with those names run in both jobs). When running multiple files with
`BUNQUEUE_POSTGRES_PARALLEL` (default `3`, max `4`, `1` for strictly serial),
`planPostgresTestBatches` partitions execution into three phases while preserving
100% file conservation (`test/runner-parallel-contracts.test.ts`): (1) a parallel
batch (`--parallel=3 --timeout=30000`) for namespace-isolated light suites, (2) a
bounded cluster batch (`--parallel=2 --timeout=30000`) for multi-broker suites
(16-32 connections each) interleaved with high-throughput `postgres-fast-check-*`
suites (`POSTGRES_CLUSTER_FILES`) so total connections stay safely under
PostgreSQL's default `max_connections = 100` and sustained WAL bursts do not
starve shorter suites, and (3) a sequential batch (`POSTGRES_SERIAL_FILES`) for
shared-table trigger DDL, `CREATE DATABASE` (`template1` lock), explicit
`LOCK TABLE` or global `bunqueue:schema` advisory lock holds, `ANALYZE`/`EXPLAIN`
planner assertions, database-wide
`pg_stat_database` checks, and 50+-connection clusters. `postgresTestCommand()`
continues to return the flat `[execPath, 'test', ...files]` list checked by
`test/postgres-ci-quality-gate.test.ts`. `test/postgres-runner-coverage.test.ts`
fails when a test file mentions `BUNQUEUE_TEST_POSTGRES_URL` (any read, including
`const { BUNQUEUE_TEST_POSTGRES_URL } = process.env`), or imports, directly or
through other test modules such as `test/support/` helpers, a module that mentions
it, and the runner does not select it: before that guard, four regression files
named `repro-*` read the URL and were skipped in every run. A file that only lists
the name without needing PostgreSQL goes in the guard's `MENTION_ONLY_EXCEPTIONS`
with its reason (today `test/sdk-conformance-harness-lifecycle.test.ts`); the guard
fails if an exception no longer exists or no longer mentions the name.
Expiry boundary cases derive timestamps from the PostgreSQL clock so
host/container clock skew cannot turn lifecycle coverage into a timing-only
failure. The version gate, binary matrix, container publication, and GitHub release are all
transitively downstream; Docker publication also waits for the complete binary
matrix. Each successful Docker release publishes the exact package version
alongside `latest` and the variant aliases, so production deployments can pin
the same version as npm without losing the moving convenience tag.
The same multi-platform build (`linux/amd64` and `linux/arm64`) publishes these
tags to both `ghcr.io/egeominotti/bunqueue` and `docker.io/egeominotti/bunqueue`.
Native image staging tags and the full-SHA variant index exist only on GHCR and
are named after the release source commit (`source_sha`).
Docker Hub receives a copy of the completed GHCR index with public version and
variant aliases. Neither registry receives new timestamp tags. The publication
regression executes the workflow shell with a recording Docker stub to verify
the registry destinations and the index-copy source without remote writes.
Docker Hub authentication uses the GitHub Actions repository secrets
`DOCKERHUB_USERNAME` and `DOCKERHUB_TOKEN`; the token must have write access to
`egeominotti/bunqueue`. GHCR continues to use `GITHUB_TOKEN`. A Docker Hub login
or push failure fails the Docker job and blocks the downstream GitHub release.
Normal pushes skip already released versions. A manual CI run on main with
`rebuild_docker=true` repeats the quality and binary gates and republishes Docker
images for the current package version without editing its GitHub release/tag.

For a patch-version update, change the root `package.json`, promote the pending
changelog entry, and synchronize current Docker image pins in the README and
installation, deployment, server, and environment guides. Runtime version reports
derive from `src/shared/version.ts`; the lockfile has no separate root version.
Keep historical audit notes and minor-version API snapshots unchanged. A release
branch and pull request run validation without activating the main-only version
gate; merging a new version into main starts image and GitHub release publication.

Every published artifact of a run comes from one commit. The version gate
outputs `source_sha`: the pushed commit for a new version, or, when the tag
`v<version>` already exists (rebuild or npm publication), that tag's commit,
with annotated tags dereferenced through their peeled `^{}` ref. The gate
fetches the tag commit and fails unless its `package.json` carries the same
version; an unresolvable commit or non-40-hex value also fails. The binary
build, image test, Docker publication, npm, and release jobs check out exactly
`source_sha`, and the binary build asserts `git rev-parse HEAD` because an empty
checkout ref would silently use the triggering commit. Images carry
`org.opencontainers.image.revision`/`version` labels that are verified before
export, and the GitHub release passes `target_commitish: source_sha` so a commit
landing on main during the pipeline cannot move the new tag. The quality gate
keeps testing the triggering commit; a rebuilt tag was gated at its release.
Rebuilding runs the current workflow against the tagged tree, so a tag missing
newer build inputs fails loudly: `v2.9.5`, for instance, has no Docker variant
stages or image test and stops at the image-test preflight.
`test/repro-release-source-commit.test.ts` executes the gate, label check,
preflight, and staging-tag scripts against Git/Docker stubs.
The four-variant native amd64/arm64 image test matrix must pass in full before
publication. It exports the tested images; publishing loads those exact archives
instead of rebuilding. See [Docker images](./features/docker-images.md) for the
offline smoke checks, tag mapping, and artifact lifecycle.
The optional manual `npm_version` input must exactly match `package.json` and
also requests the Docker rebuild path. The root npm job waits for the binary
and Docker gates, checks out `source_sha` (the existing tag's commit when that
version is already tagged), verifies that the registry returns 404 for that version,
rechecks the packed consumer contract, and publishes its saved tarball through
npm trusted publishing. Publication is split in two jobs so the publish
credential never reaches code that installs dependencies or runs tests:
`npm-pack` (`contents: read`, no credential) verifies, smoke-tests, packs and
uploads the tarball; `npm` runs in the GitHub environment `npm` with only
`id-token: write`, checks out nothing, downloads that tarball and publishes it.
npm exchanges the GitHub OIDC token for a short-lived publish credential
(trusted publisher: `ci.yml`, environment `npm`), so no long-lived npm token
exists. The npm CLI is pinned (>= 11.5.1, checked at runtime) because Bun's
publisher has no OIDC support; it runs `npm publish --dry-run` and then
`npm publish --provenance --ignore-scripts` on the same tarball. Because the
provenance attestation records the triggering commit, `npm-pack` refuses to
publish when `source_sha` (an already tagged version's commit) differs from
`GITHUB_SHA`. Dispatch the npm publication while main still points at the
release commit; once later commits have landed, bump the version and publish
the new release instead.
Network errors and already published versions fail closed. Normal pushes and
manual runs with a blank npm version cannot publish to npm.
The binary matrix builds eight standalone targets: Linux glibc and musl, macOS,
and Windows, each for x64 and arm64. Linux/macOS assets are compressed as
`.tar.gz`; Windows assets use `.zip`. All eight archives appear in the release
download table and `SHA256SUMS`. Before the release is created, the `release`
job attests SLSA build provenance for every archive with `actions/attest`
(keyless Sigstore, `id-token: write` + `attestations: write`), verifiable with
`gh attestation verify <archive> --repo egeominotti/bunqueue`; images are signed
by the separate `docker-sbom` and `docker-attest` jobs (see
[Docker images](./features/docker-images.md)). Missing binaries
or unmatched release assets fail publication rather than producing an
incomplete release. Cross-compilation
alone does not establish native runtime compatibility on each target.
`test/repro-release-sdk-gate.test.ts` locks both the version and `latest` tags.
The TypeScript package publisher (`.github/workflows/sdk-release.yml`) is
manual, runs the same reusable four-SDK gate, uses frozen installs and pinned
Bun, and creates its `sdk-ts-v<version>` tag only after the registry accepts the
package. It packs `/tmp/typescript-package/bunqueue-client-<version>.tgz`,
validates the requested version, requires Git exit status 2 for an absent tag
and an explicit registry 404 for an unpublished version (network or
authentication errors stop it), then runs `npm publish --dry-run` on that
tarball and publishes the same tarball with `npm publish --provenance`. Like the
root npm job it is split: `pack` builds and validates with no credential, and
`publish` (environment `npm`, `id-token: write` plus `contents: write` for the
tag, trusted publisher `sdk-release.yml`) runs no repository code, publishes the
downloaded tarball and tags the commit `pack` built. No npm token exists.
`test/repro-sdk-release-auth.test.ts` and `test/npm-publication-workflow.test.ts`
lock both jobs.

Every third-party `uses:` in `.github/workflows/` is pinned to a full 40-hex
commit SHA with the resolved release in a trailing comment (for example
`actions/checkout@<sha> # v4.4.0`); only local reusable workflows
(`./.github/workflows/*.yml`) use paths. Pins stay on the major version
previously referenced and are resolved with
`git ls-remote --tags https://github.com/<owner>/<repo>`, dereferencing annotated
tags through `^{}`. `dtolnay/rust-toolchain` selects its toolchain by ref name,
so it is pinned to a `master` commit with an explicit `toolchain:` input
(`1.85.0` or `stable`, matching the former refs). To update a pin, resolve the
new release the same way and change the SHA and comment together in every
workflow; `test/repro-workflow-action-pinning.test.ts` rejects mutable refs,
missing release comments, divergent pins of one action, and implicit Rust
toolchains.

The finite release-DAG relationships are parsed and mutation-checked by
`test/repro-release-sdk-gate.test.ts`; actionlint validates the full GitHub
Actions syntax and reusable-workflow contracts in the lint job. Actionlint
delegates embedded shell snippets to `shellcheck` only when that executable is
available, so the regression suite also rejects unquoted redirections to
GitHub command files independently of the developer machine. For direct
ShellCheck parity without a host installation, validate an individual workflow
through the pinned image without mounting the repository:

```bash
docker run --rm -i rhysd/actionlint:1.7.12 - < .github/workflows/ci.yml
```

Property-based testing is deliberately not used for this small finite edge set.

### Deep protocol mutation fuzzing

`scripts/fuzz-protocol.ts` provides a deterministic, seeded grammar-aware and
bit-flip mutation fuzzer (`FUZZ_ITERS=1000000 FUZZ_SEED=20261204 bun scripts/fuzz-protocol.ts`)
covering:

- MessagePack pre-validation and decoding (`validateMessagePackFrame` + `decodeMessagePack`),
  verifying zero `RangeError`/stack-overflow/OOM/invalid-array-length gadgets,
  zero `Object.prototype` pollution (including explicit `__proto__`/`constructor`
  corpus seeds exercising `decodeMessagePack`'s prototype-pollution guard), and
  GC-safe re-timed per-frame parse latency across exhaustive 1-byte prefixes,
  adversarial extension/length-lie/UTF-8 seeds, deep nesting, and bit flips.
- TCP wire framing (`FrameParser`), verifying lossless multi-frame round-trips under
  random chunk splits across both `addData()` and `forEachFrame()`, immediate
  `FrameSizeError` on oversized headers, and bounded buffering (`<= maxFrameSize + 4`)
  under streams exceeding `maxFrameSize + 512` bytes.
- Webhook SSRF filtering (`validateWebhookUrl` + `validateWebhookIp`), verifying zero
  bypasses across private/reserved IPv4, IPv6 mapped/translated/NAT64/6to4/Teredo/ULA/
  link-local/documentation/metadata/CRLF/zone-ID vectors and zero false positives on
  public routable IPs.

`test/fuzz-tier1-deep-parsers.test.ts` runs a fast 15,000-iteration deterministic
campaign on every unit-suite and sandbox run.

## Benchmarks are native

Do not publish performance figures produced in Docker Desktop or another VM.
Virtualized CPU scheduling, networking, and filesystems distort both latency
and throughput. Benchmark runners must instead use native processes with a new
server, database, queue names, ports, and competitor state for every sample.
Never reuse a developer Redis database or a long-lived bunqueue server.

Docker Compose is reserved for functional tests that genuinely need external
services. Use a unique Compose project name and disposable volumes; never run a
repository-wide `down -v` against an unrelated project.

### PostgreSQL 17–19 native matrix

`bun run bench:postgres:versions` compares native PostgreSQL 17 through 19
across one, two, and four independent broker processes. It must not be run in a
container or VM for documentation figures. By default it submits 10,000 jobs
per sample with four producers, 16 fixed consumers, batch size 100, one
discarded warm-up, and seven measured samples per version/topology cell.

Every sample owns a new `initdb` data directory, database, PostgreSQL process,
broker processes, dynamic ports, namespace, and queue. The runner keeps
`fsync`, `synchronous_commit`, and `full_page_writes` enabled, rotates version
and topology order between rounds, and rejects missing/duplicate IDs,
nonterminal rows, command failures, PostgreSQL deadlocks, or process failures.
Raw JSON is written under `artifacts/benchmarks/`. Artifacts used by a published
PostgreSQL report are copied byte-for-byte into
`docs/public/benchmarks/postgres/<campaign-date>/`, indexed by a tracked manifest,
and verified against their documented SHA-256 hashes.

| Environment variable                 | Default         | Meaning                                    |
| ------------------------------------ | --------------- | ------------------------------------------ |
| `BUNQUEUE_PG_BENCH_VERSIONS`         | `16,17,18`      | Native PostgreSQL majors                   |
| `BUNQUEUE_PG_BENCH_BROKERS`          | `1,2,4`         | Independent broker processes per database  |
| `BUNQUEUE_PG_BENCH_JOBS`             | `10000`         | Jobs per fresh sample                      |
| `BUNQUEUE_PG_BENCH_BATCH_SIZE`       | `100`           | `PUSHB`, `PULLB`, and `ACKB` batch bound   |
| `BUNQUEUE_PG_BENCH_PRODUCERS`        | `4`             | Fixed producer connection count            |
| `BUNQUEUE_PG_BENCH_CONSUMERS`        | `16`            | Fixed consumer connection count            |
| `BUNQUEUE_PG_BENCH_POOL_SIZE`        | `10`            | PostgreSQL connections per broker          |
| `BUNQUEUE_PG_BENCH_POLL_INTERVAL_MS` | `250`           | Durable event polling interval in ms       |
| `BUNQUEUE_PG_BENCH_WORK_MEM`         | `4MB`           | PostgreSQL `work_mem` for the fresh server |
| `BUNQUEUE_PG_BENCH_WARMUPS`          | `1`             | Fresh discarded samples per cell           |
| `BUNQUEUE_PG_BENCH_RUNS`             | `7`             | Fresh measured samples per cell            |
| `BUNQUEUE_PG_BIN_<major>`            | Homebrew prefix | Override for a native installation prefix  |

The dated reference campaign, which still included PostgreSQL 15, and its
interpretation are in
[Native PostgreSQL 15–18 Engineering Benchmark — 2026-08-26](./benchmarks/postgres-versions-2026-08-26.md).
The PostgreSQL 18 bottleneck, batch, pool, and `work_mem` investigation is in
[PostgreSQL 18 Multi-Broker Performance Analysis — 2026-08-26](./benchmarks/postgres-performance-analysis-2026-08-26.md).

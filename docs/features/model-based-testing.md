# Model-Based Queue Verification

## Purpose

The state-machine suites in `test/model-based/` verify bunqueue, S3
backup/restore, and monitoring aggregates by comparing implementations with
small executable specifications. They use
`fast-check` commands, preconditions, shrinking, and seed replay. The primary
queue command model is not mocked: every property run starts `src/main.ts`, uses
the public MessagePack TCP protocol, writes a fresh SQLite database, and can
terminate the process with `SIGKILL` before reconnecting. A crash restart kills
the broker while the model client is still connected and closes the client only
afterwards (`stopModelBroker`): closing it first would let the broker persist a
disconnect release, so whether a held job is charged would depend on which of
the socket close and the signal the broker saw first. Focused workflow and
FlowProducer models use their real embedded engines so they can run many
structural cases cheaply; dedicated E2E suites cover their TCP boundary.

The model complements example-based unit and integration tests. Examples prove
known scenarios; generated command histories explore valid interleavings and
shrink a failure to the shortest reproducible history.

### Focused backup and monitoring models

`backup-model.test.ts` drives a real SQLite database and an in-memory S3
contract through inserts, WAL-pinning readers, backup, restore, retention and
corrupt payloads. After every generated command it verifies source rows,
published payload/metadata pairing, exact point-in-time restore, stale-sidecar
isolation, retention order, and failure atomicity. The default campaign is 50
histories of up to 30 commands.

`monitoring-model.test.ts` drives `WorkerManager` through register,
re-register, heartbeat, active-job increment, complete/fail and unregister
transitions. For 500 histories of up to 80 actions it asserts that registered
workers, active jobs, concurrency slots and outcome counters equal a simple map
model, then checks the Prometheus gauges against the same aggregates.

`enterprise-telemetry-model.test.ts` generates 500 histories of backup
start/success/failure/overlap/scheduler actions and 1,000 queue-cardinality
cases. It asserts attempt conservation, exact scheduler/activity state,
compressed-size/timestamp/duration fidelity, exact overlap accounting, bounded
queue selection, subset order, and `exported + omitted == registered`.

### Workflow command model

`workflow-model.test.ts` builds generated workflow graphs into the real
embedded `Engine` and a real SQLite store. Every case starts a run even when
the generated command history is empty, so the campaign cannot pass vacuously.
Graphs include retrying/failing steps, parallel groups, total and missing
branch choices, timed/untimed gates, `forEach`, successful/failing `map`
transforms, pivots, child workflows and fallible compensation.

Commands interleave signals, time for progress, graceful restart/recovery, live
recovery while another driver exists, recovery during unwind, and operator
resume/abandon. After every action the oracle checks:

- signal fidelity and first-writer-wins payloads;
- monotonic cursor progress and no terminal resurrection;
- gate and branch ordering;
- cumulative retry bounds plus stable idempotency keys;
- durable-name and counter/index domains;
- exactly-once compensation outcomes, pivot cutoff and rollback coherence;
- parent/child ownership and no independent live-child unwind;
- `map` exclusive delivery plus coherent completed/failed records;
- final non-vacuous liveness after opening untimed gates and resolving parked
  compensation.

Bun 1.4 changed timer scheduling enough to make seed `-795204925`, path `10`,
deterministically expose an old Engine's retry backoff waking after
`close(true)` while its replacement recovered the same node. The preserved
`repro-model-workflow-force-close-retry.test.ts` history verifies that the old
executor stops before another handler dispatch and that the cumulative retry
budget remains authoritative across the replacement.

The same file runs focused Fast-Check properties for every filtered execution
page against the SQLite oracle (`createdAt DESC, id DESC`) and for invalid
timeout/iteration/child-poll bounds. The harness reads all pages rather than
silently checking only the default first 100 executions.

### FlowProducer graph model

`flow-producer-model.test.ts` generates one to three bounded-depth trees with
random payloads, priorities, and queue ownership. Every node receives a
shrink-friendly deterministic custom ID. The public `FlowProducer.addBulk`
result is compared with real manager state and `getFlow` traversal.

Each run checks:

- global ID uniqueness and exact node conservation across queue counts;
- symmetric `parentId`, `childrenIds`, and `dependsOn` edges;
- actual cross-queue ownership and correct initial
  `waiting`/`prioritized`/`waiting-children` state;
- `depth` and `maxChildren`, including zero, against the generated tree;
- whole-batch rejection: a late custom-ID collision cannot publish an earlier
  valid root.

Use `BUNQUEUE_FLOW_MODEL_SEED` and `BUNQUEUE_FLOW_MODEL_RUNS` for deterministic
replay or deeper campaigns. `flow-producer-real-e2e.test.ts` complements the
model with a dynamic-port TCP broker, SQLite, multi-queue workers, failure
metadata, and a full broker restart.

### Isolated broker startup

Every property run probes an adjacent TCP/HTTP port pair, starts its own broker,
waits for the unauthenticated HTTP `/ready` response, and then verifies the TCP
`Hello` identity before executing commands. The harness watches the subprocess
exit code and drains stderr while it starts. A confirmed bind collision is
retried on a fresh pair up to five times. A failed TCP handshake after apparent
HTTP readiness is retried too, because another process may own that `/ready`
endpoint even when Bun's reusable-port probe succeeded. Timeouts and non-bind
failures before readiness still fail immediately. Exhausted retries retain the
phase, both ports, prior retry count, exit diagnostics, and captured stderr. This
removes both probe-to-bind and foreign-readiness races without silently ignoring
schema or configuration failures.

## Covered state

`QueueModel` records:

- logical API state (`waiting`, `prioritized`, `waiting-children`, `delayed`,
  `active`, `completed`, or `failed`);
- the physical SQLite representation, which intentionally differs for retry
  backoff (`GetState=delayed`, `jobs.state=waiting`) but preserves authoritative
  initial `prioritized` and `waiting-children` states;
- accepted and removed lifecycle generations, payload generation, terminal
  generations, retry attempts, stall count, bounds, and priority for every
  custom job ID;
- live lock tokens, pause, concurrency, rate-limit configuration and remaining
  rate tokens;
- generation history even after drain, purge, cancel, or obliterate, allowing
  recycled custom IDs to expose stale-row resurrection.

Generated commands cover single and batch push/pull/ack, retryable and terminal
failure, progress, payload update, priority and delay changes, promote,
`MoveToWait`, cancel/discard, cancel of a completed job (row, result and
projections removed, payload-free proof kept, the generation never delivered
again, `cancel-commands.ts`) and the refused cancel of an active or failed job
(`Job cannot be cancelled: not in queue (current state: <state>)`; both run under
the default settings through the terminal-lifecycle campaign), per-job and aggregate
DLQ/completed retry, DLQ
purge, pause/resume, drain/obliterate, concurrency and rate limits, batched lock
heartbeats, parent/child dependency release and failure policies, and actual
crash/restart. Focused contract commands also cover FIFO/LIFO priority ties,
delays, TTL expiry, FIFO groups, unique keys, exclusive leases, and
rate-limit/concurrency token rollback.
Generated discard commands carry the captured lease token when the modeled job
is active, matching the same fencing contract as ACK, FAIL, delay, and retry
transitions; waiting and delayed administrative discards remain tokenless.
The minimized seed `676055362` is also preserved as a deterministic SQLite
regression: DLQ and completed retries must restore custom-ID and unique-key
ownership, reject ownership conflicts without removing terminal work, and
leave RAM plus disk unchanged when persistence fails.

`cross-queue-invariants.ts` adds a second generated history over four queues.
Names are selected at runtime so two queues share an owning shard and, when the
host has multiple shards, at least one is on a different shard. Histories
interleave durable push/complete, pause/resume, `CompactMemory`, and real
process restart. This covers both accidental cross-queue mutation within one
shard and accidental cross-shard/global-index corruption.

## Oracle checks

After every executed command, `RealQueue.assertConsistent` checks all observable
layers:

1. Lifecycle conservation: accepted minus explicitly removed generations equals
   all live states, with failed jobs counted once as DLQ.
2. `GetState` and `GetJob` for every modeled job, including payload, priority,
   attempts, maximum attempts, and cumulative stall count.
3. No terminal generation can be delivered again, no job can hold two active
   leases, and every modeled active job has exactly one live token.
4. `Count`, `GetJobCounts`, and `GetCountsPerPriority`, including paused and
   `waiting-children` views.
5. Exact membership and state in SQLite `jobs` and `dlq`, with at most one DLQ
   row per job.
6. MessagePack payload, retry metadata, priority, `queue_state.paused`,
   concurrency, rate-limit and stall-policy persistence.
7. Internal `/stats` collection cardinalities for `jobIndex`, shard queue
   counters, processing maps, waiting dependencies, completed jobs, and locks.

The cross-queue oracle additionally reconciles every queue's paused, waiting,
and completed counts; ID-to-queue ownership and payload through TCP; the entire
`jobs` table through a read-only SQLite connection; and global `jobIndex`,
queued, completed, processing, and lock cardinalities through `/stats` after
every operation. `CompactMemory` is checked as an observable no-op, not merely
as a command that does not throw.

The generated transitions also assert the following contracts:

- only legal state-graph edges occur;
- custom IDs are idempotent while live within the generated campaign's retained
  ownership working set, and terminal reuse creates a new generation; this does
  not prove ordinary memory/SQLite admission safe after ownership-cache eviction;
- `attempts <= maxAttempts` and `stallCount <= maxStalls`; exceeding either
  bound is terminal;
- crash recovery increments the persisted counters, never leaves a ghost
  `active` row, and is idempotent across consecutive restarts;
- priority, FIFO/LIFO, delay, groups, dependencies and unique keys preserve
  their documented delivery rules;
- concurrency and rate tokens remain bounded and are rolled back when a pull
  cannot acquire every required resource;
- retrying a completed job clears its result and execution metadata in memory
  and SQLite before the waiting generation becomes visible (attempts, stall
  count, progress reset to 0 and the progress message to `null`, as
  [Dead Letter Queue](./dead-letter-queue.md#retrycompleted) specifies; a DLQ
  retry keeps both), and restart cannot restore the retired completed result;
- expired jobs are never delivered and are deleted exactly once from memory,
  counters, indexes, the write buffer and SQLite.

Priority pulls must always select the highest currently ready priority. Batch
responses must have matching job/token lengths and observe concurrency and rate
capacity. Assertions preserve the public wire envelope instead of flattening
handler payloads: `JobHeartbeatB` reports renewed jobs as
`{ ok: true, data: { ok: true, count } }`, so the model reads `data.count`;
`ACKB` instead returns top-level `{ ok: true }` with no `count` or `data`
payload. The ACK model requires that exact success envelope and sends
`ids`/`tokens`/`results` in the same index order. A crash clears tokens, reloads
persisted queue controls, resets the rate bucket, and reclassifies active rows
through the broker's recovery backoff.

## Running and replaying

The bounded broker default is 150 property runs with up to 80 generated
commands. The same command also runs the focused backup, worker-monitoring and
enterprise-telemetry models, the 60-run FlowProducer graph model
(`test/model-based/flow-producer-model.test.ts`), and 40 workflow graphs with up
to 12 commands:

```bash
bun run test:model
```

`BUNQUEUE_MODEL_COMMANDS` is only an upper bound: fast-check draws each
history's length from its `size`, and its default size (`small`) caps a history
at 10 commands whatever the bound. Most lifecycle commands need an earlier push,
pull or completion, so under the default size a 150-run campaign executes about
two commands per history, and completion, failure, progress, retry and cancel
commands run rarely or never. `BUNQUEUE_MODEL_SIZE`
(`xsmall`/`small`/`medium`/`large`/`xlarge`/`max`, or a relative `-4`..`+4`/`=`)
sets that size; `max` makes the command bound the real cap. `BUNQUEUE_MODEL_PATH`
replays the `path` fast-check prints with a counterexample. Generation depends on
the command vocabulary, the bound and the size, so replay a counterexample with
the seed, path and size it was found with, on the same command set:

```bash
BUNQUEUE_MODEL_SEED=11 \
BUNQUEUE_MODEL_PATH=67 \
BUNQUEUE_MODEL_SIZE=medium \
bun run test:model
```

A path needs its seed. The broker campaign stops after 120 s
(`interruptAfterTimeLimit`), and fast-check reports an interrupted campaign as
passed, so a large size can run fewer histories than requested.
`BUNQUEUE_MODEL_STATS=1` prints, per campaign, how many runs started and how
many generated commands of each kind passed their precondition and ran
(`command-coverage.ts`). It only maps generated values, so draws, shrinking and
replay are unchanged.

The model has no clock, so every modeled job, flow child and parent included,
uses a 60 s retry backoff: a crash- or retry-delayed job must not become ready
while a history is still running.

The command also runs 24 cross-queue histories of up to 30 operations. Tune
that campaign independently with:

```bash
BUNQUEUE_CROSS_QUEUE_RUNS=100 \
BUNQUEUE_CROSS_QUEUE_COMMANDS=100 \
bun run test:model
```

Tune a focused campaign without editing the test (add `BUNQUEUE_MODEL_SIZE`
for histories longer than 10 commands):

```bash
BUNQUEUE_MODEL_RUNS=500 \
BUNQUEUE_MODEL_COMMANDS=150 \
BUNQUEUE_MODEL_SEED=424242 \
bun run test:model
```

Tune only the workflow campaign with:

```bash
BUNQUEUE_WF_MODEL_RUNS=500 \
BUNQUEUE_WF_MODEL_COMMANDS=150 \
BUNQUEUE_WF_MODEL_SEED=-1267197984 \
bun run test:model
```

`fast-check` prints the seed, counterexample, and replay path for every failure.
The broker campaigns run with `endOnFailure`, so fast-check does not shrink the
counterexample; minimize it by hand to the commands that matter. Preserve the
minimized history as a deterministic `test/repro-model-*.test.ts` regression
before changing runtime code. The default unit suite, and therefore
`bun run test:sandbox`, includes this state machine automatically.

### Terminal-lifecycle campaign

A second broker campaign in `queue-model.test.ts` uses only the commands that
move a job into, out of and away from a terminal state
(`terminal-lifecycle-commands.ts`): push, pull/pull batch, ack/ack batch, retry
and terminal failure, progress, promote, completed and DLQ retry, waiting
cancel, DLQ removal, a flow with its acknowledgement, `SIGKILL` restart, cancel
of a completed job and the refused cancel of an active or failed job. Slot
commands run on the `pick`-th slot whose precondition holds, and the draw is
weighted towards the steps that reach a terminal state, so these transitions run
under the default settings: 30 histories of up to 40 commands (size `max`),
about 6 s. With `BUNQUEUE_MODEL_STATS=1` thirteen seeds executed 3-13 cancels of a
completed job, 6-17 refused cancels of an active job and 1-4 of a failed job per
campaign; the lifecycle campaign executed none. It uses the same harness, oracle
and `BUNQUEUE_MODEL_SEED`, with its own bound, run count and replay path:

```bash
BUNQUEUE_TERMINAL_MODEL_RUNS=100 \
BUNQUEUE_TERMINAL_MODEL_COMMANDS=60 \
BUNQUEUE_TERMINAL_MODEL_PATH=12 \
BUNQUEUE_MODEL_SEED=424242 \
bun run test:model
```

## Defects found by the model

The expanded campaign and its full-suite gate found fourteen classes of lifecycle,
durability, recovery, and persistence-boundary defects:

- `Update` changed data only in memory; restart restored the old payload.
- `ChangePriority` reordered the live heap but did not persist priority/LIFO;
  restart restored the old scheduling order.
- repeated crash recovery reset `stallCount`, allowing a job to evade
  `maxStalls`;
- crash recovery ignored `maxAttempts`, so work could be requeued beyond its
  delivery bound;
- TTL cleanup removed a job from live indexes and counters but could leave its
  SQLite row or buffered insert behind, making the expired job observable again.
- `Obliterate` cleared the run heap but left dependency-gated parents in
  `waitingDeps`/`waitingChildren` and their reverse dependency index, so an
  empty queue still reported and returned a ghost `waiting-children` job.
- manual and age-based DLQ purge cleared the shard entries but left dangling
  `jobIndex` and auxiliary state, so a permanently deleted job still reported
  `failed` and could retain durable rows.
- reusing a terminal custom ID admitted the new live generation without
  retiring its prior DLQ generation, breaking conservation and global ID
  uniqueness.
- moving an active job back to delayed released scheduling resources but left
  its live lease and TCP-client ownership entries behind.
- moving an active job back to waiting updated memory, counters, ownership, and
  delivery state but left its durable row `active`, so restart charged a
  phantom crash attempt instead of restoring ready work.
- adding persisted `stall_count` made legacy and low-level jobs without an
  explicit `stallCount` fail the SQLite `NOT NULL` constraint. The persistence
  boundary now normalizes only an omitted value to zero for single, buffered,
  batch, retry, and decode paths.
- startup recovery re-checkpointed every pending job with dependencies, even
  one already persisted as ready, so a flow parent recovered from `active`
  was rewritten from the retry representation (`waiting`, future `run_at`) to
  `delayed`, unlike any other stalled job (seed `278702072` at size `max`;
  `repro-model-flow-parent-stall-recovery.test.ts`). Recovery now checkpoints
  only the promotions it decides.
- a completed retry reset `attempts` but kept the previous generation's
  `stallCount`, in memory and in SQLite, while a DLQ retry and the PostgreSQL
  engine's completed retry reset both budgets, so a job that stalled before it
  completed reached `maxStalls` early in its next execution (terminal-lifecycle
  seed `1047906753`, path `29`, found by the first default run of that campaign;
  `repro-model-retry-completed-stall-count.test.ts`).
- a queue concurrency limit set while jobs of the queue were already active
  started a fresh limiter at zero, so push, pull, `setConcurrency(2)` and
  `pullBatch(2)` left three jobs active under a limit of two; a job active
  before the limit then released a slot it never held, and clear-then-set
  forgot the running jobs (seed `418721315`, path `108`, size `max`;
  `repro-model-concurrency-limit-active-jobs.test.ts`). The limiter now holds
  one slot per active job id and is seeded from the queue's active set when it
  is created, matching BullMQ, which counts the whole active list toward global
  concurrency.

The permanent regressions exercise the public TCP and real persistence paths.
The fixes persist effective mutations, retry/stall metadata and stall policy,
enforce both terminal bounds in every recovery path, restore the DLQ exactly
once, cancel buffered inserts when TTL expires, fully delete purged DLQ
generations, and purge dependency maps plus their global and persisted state
during obliteration. Terminal-ID reuse locks the target and prior-owner shards
in deterministic order and exposes exactly one generation. Management commands
that claim active work now release lease and client ownership through one
idempotent transition.

Not every divergence is an engine defect. Seed `11`, path `67` at size `medium`
(push batch, pull, progress, ack batch, `retryCompleted`) expected the progress
message to survive a completed retry, while the engine resets it to `null`
together with progress: the documented completed-retry contract, already pinned
by `repro-model-retry-completed-persistence.test.ts`. The model was corrected.
BullMQ does not decide the question: its `reprocessJob` script deletes only
`finishedOn`, `processedOn`, the return value and, on request, the attempt
counters, keeps `progress`, and has no progress message.

The workflow model additionally found or permanently covers duplicate live
node execution, independent child recovery causing double compensation,
timeout failure reasons omitted from persistence, cumulative retry budgets
reset on re-entry, non-journaled control-flow decisions, and missing durable
records for failed maps. Confirmed engine divergences are preserved as
`test/repro-model-workflow-*.test.ts` before their runtime fix.

## 71-invariant coverage register

The project tracks the executable production checklist as 71 invariants in 19
categories. The number is a coverage register, not a claim that one property
tests every subsystem. The main lifecycle state machine owns the invariants
that can be checked deterministically after each generated command; focused
state machines and integration suites own wall-clock, protocol, cron,
migration, and worker-runtime contracts.

| IDs   | Category                                                         | Primary verification                                                                                                                                 |
| ----- | ---------------------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------- |
| 1-8   | Core safety                                                      | lifecycle command model after every command                                                                                                          |
| 9-13  | Ordering and scheduling                                          | model contract commands plus scheduling regressions                                                                                                  |
| 14-16 | Limits and expiry                                                | model limiter/TTL commands plus concurrency races                                                                                                    |
| 17-18 | Counters and indexes                                             | model `/stats`, API, heap, and SQLite oracle                                                                                                         |
| 19-20 | Crash loop and DLQ exactly-once                                  | real `SIGKILL` model commands and crash regressions                                                                                                  |
| 21-23 | Cron                                                             | focused cron, overlap, removal, and restart suites                                                                                                   |
| 24-27 | Flow and parent/child                                            | model dependency policies plus focused workflow suites                                                                                               |
| 28-29 | Active DLQ behavior                                              | model retry/purge commands plus DLQ retention suites                                                                                                 |
| 30-32 | Pause, resume, drain, obliterate                                 | lifecycle model and dependency-cleanup regressions                                                                                                   |
| 33-34 | Backoff and recovery time                                        | retry/backoff and persisted-recovery suites                                                                                                          |
| 35-37 | Timeout, heartbeat, stall fencing                                | worker/lock integration and duplicate-execution suites                                                                                               |
| 38-39 | Results and cleanup                                              | dependency/result retention and removal suites                                                                                                       |
| 40-42 | TCP/HTTP/serialization                                           | protocol integration, batch, and MessagePack property coverage                                                                                       |
| 43-45 | Storage, migrations, WAL                                         | SQLite migration, integrity, restart, and checkpoint suites                                                                                          |
| 46    | Quiescent equivalence                                            | clean-restart snapshot comparisons in model and recovery tests                                                                                       |
| 47    | Same-shard queue isolation                                       | generated four-queue TCP/SQLite campaign                                                                                                             |
| 48    | Cross-shard queue isolation                                      | runtime shard-aware queue selection and generated campaign                                                                                           |
| 49    | Global multi-queue conservation                                  | per-queue model vs complete SQLite table and `/stats`                                                                                                |
| 50    | Queue ownership immutability                                     | every ID and payload stays owned by its admitting queue                                                                                              |
| 51    | Maintenance non-interference                                     | `CompactMemory` preserves every modeled observation                                                                                                  |
| 52    | Queue-local control persistence                                  | pause/resume affects only its queue and survives restart                                                                                             |
| 53    | Durable retention boundary                                       | low-cap eviction/restart regression over state, payload, result, and SQLite membership                                                               |
| 54    | Correlated overload response                                     | real TCP limiter regression requires the triggering `reqId`                                                                                          |
| 55    | Complete stale-dependency GC                                     | shard, reverse index, ownership, write buffer, and SQLite regression                                                                                 |
| 56    | Live dependency result retention and durable completion evidence | low-cap fan-in/fan-out, ACK/ACKB, `removeOnComplete`, live-edge pinning, eviction, restart, and transaction-fault regressions                        |
| 57    | Durable progress mutation                                        | model oracle plus active-job restart regression                                                                                                      |
| 58    | Durable per-queue DLQ policy                                     | queue-state restart regression                                                                                                                       |
| 59    | Durable manual active-to-waiting transition                      | generated lifecycle model plus restart regression                                                                                                    |
| 60-69 | CLI determinism and complete surface                             | generated argv/flag properties, exact command/MessagePack fixtures, real CLI/API/SQLite parity, interruption recovery, and full E2E command matrices |
| 70    | Backup telemetry conservation                                    | generated attempt/success/failure/overlap model, including scheduler and last-outcome fidelity                                                       |
| 71    | Prometheus queue-cardinality bound                               | generated selection/subset/exported-plus-omitted model                                                                                               |

Adding an invariant to this register requires an executable assertion and a
named owning suite. Specialist coverage is not silently presented as part of
`fc.commands`; future cron, migration, or network models should remain focused
unless they can preserve deterministic shrinking.

## Retention-boundary invariant

`test/repro-retention-boundary-invariants.test.ts` forces
`maxCompletedJobs=3` and `maxJobResults=2`, completes twelve durable jobs, and
checks the boundary before and after restart. Hot collections stay within their
configured caps, while every job state, payload, and result remains observable
through SQLite and durable `jobs`/`job_results` membership is conserved. This
suite covers retained jobs and distinguishes permitted cache eviction from
durable data loss.

`test/repro-dependency-completion-retention.test.ts` and
`test/repro-dependency-completion-pinning.test.ts` separately exercise the
payload-free `removeOnComplete` contract. They prove the SQLite table and RAM
tracker retain the same newest unpinned FIFO window, a batch larger than the cap
cannot evict proofs owned by unresolved parents, a late parent pins an existing
proof, shared ownership lasts through the final waiter, a lower restart cap
cannot prune before reverse-edge reconstruction, an evicted proof cannot
regress a checkpointed parent, obliteration releases the correct ownership, a
custom-ID generation cannot inherit an older completion, a late stall ACK
survives restart, and an injected SQLite failure cannot delete the job without
creating its proof.

## Candidate invariants not yet enforceable

The audit does not count a desired property as covered when current behavior
violates it or the required state is not observable.

| Candidate | Desired invariant                                                                                                                                     | Current blocker                                                                                       |
| --------- | ----------------------------------------------------------------------------------------------------------------------------------------------------- | ----------------------------------------------------------------------------------------------------- |
| C6        | Every persisted lifecycle transition is atomic under injected I/O failure                                                                             | Existing failure tests are examples, not a transition-by-transition storage fault model               |
| C7        | Pagination has a no-duplicate/no-skip contract under concurrent mutation                                                                              | Static ordering is deterministic, but no snapshot/cursor contract exists for mutating result sets     |
| C8        | Strong custom-ID/unique-key idempotency holds for every live job                                                                                      | Ordinary memory/SQLite custom-ID checks depend on a bounded ownership LRU; evicted-live correctness needs its own regression/investigation. Unique-key trimming separately ends ownership. |
| C9        | Internal resource conservation is directly observable for unique keys, groups, limiter tokens, temporal reverse indexes, and dependency reverse edges | `/stats` exposes aggregate subsets, so exact independent cardinality oracles need diagnostic counters |
| C10       | JSON monitoring totals remain exact across the full `bigint` range                                                                                    | TCP/HTTP stats convert to `number` and lose precision above 2^53                                      |

C1-C3 are now executable invariants 54-56, and C4-C5 are now covered by the
workflow state-machine model (`test/model-based/workflow-model.test.ts`). C6-C10
remain open candidates that require a core contract decision, new observability,
or a fault-injection seam before a non-flaky invariant can be mandatory. None is
weakened into a characterization test merely to keep the gate green.

## Extension rule

When a new queue transition or persisted control is added, introduce a command,
model transition, and post-command oracle here. Keep feature-specific timing
systems such as cron and workflow execution in focused state machines rather
than adding wall-clock assumptions to this lifecycle model.

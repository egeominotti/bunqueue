# Workflow Engine (saga orchestration)

> **Category:** Orchestration · **Source:** `src/client/workflow/`. The facade and
> graph live in `engine.ts`, `engineBootstrap.ts`, `engineRuntime.ts`, and
> `workflow.ts`; lifecycle dispatch is split across
> `executor*.ts`, `executionFence.ts`, `cancelExecution.ts`, `waitCompletion.ts`,
> `sleepNode.ts`, `errors.ts`, `runner*.ts`, `loops.ts`,
> `forEachRunner.ts`, `mapRunner.ts`,
> `subWorkflowRunner.ts`, `waitFor.ts` and `workflowDecisions.ts`; durability is
> split across `storeBackend*.ts`, `store*.ts` (SQLite), `postgres*.ts`
> (PostgreSQL 17–19 multi-pod store, leases, signals, orphan/wait sweepers, and
> maintenance), `definitionGuard.ts` and `workflowDefinition.ts`;
> rollback is split across `compensator.ts`, `compensation*.ts`,
> `compensationClaim.ts`, `unwindPlan.ts` and `rollbackControl.ts`.

## Purpose

A lightweight multi-step orchestration layer built on top of a bunqueue `Queue`/`Worker` pair. A `Workflow` is a pure DSL builder that produces an ordered array of typed nodes (steps, branches, parallel groups, sub-workflows, signal waits, loops, maps). The `Engine` drives those nodes node-by-node by enqueuing one job per node onto an internal queue; each job advances the execution exactly one node forward. State is persisted either in a dedicated local SQLite database (`dataPath`) or in shared PostgreSQL (`postgres`, using Bun's built-in `SQL` driver for multi-pod Kubernetes deployments), and saga-style compensation rolls back completed steps in reverse order on failure. It exists to give bunqueue users orchestration primitives (retries, parallelism, human-in-the-loop signals, nested workflows) without pulling in an external workflow runtime.

## Responsibilities & Scope

Owns:

- The workflow **DSL** (`Workflow` builder) and its node model (`src/client/workflow/workflow.ts`).
- **Execution scheduling**: turning nodes into `__wf:steps` jobs and walking `currentNodeIndex` forward (`executor.ts`).
- **Step execution semantics**: retry with exponential backoff, per-step timeout, input/output schema validation (`runner.ts`).
- **Saga compensation** in reverse order (`compensator.ts`).
- **Loops & transforms**: `doUntil`/`doWhile` (`loops.ts`), `forEach`
  (`forEachRunner.ts`) and durable `map` lifecycle handling (`mapRunner.ts`).
- **Crash recovery** of orphaned executions (`recovery.ts`).
- **Persistence** of execution rows + archival/cleanup (`store.ts` for local SQLite, or `postgresStore.ts` + `postgres*.ts` for shared multi-pod PostgreSQL behind `storeBackend.ts`).
- **Typed observability events** (`emitter.ts`, 16 event types, including `workflow:cancelled` and four `compensation:*`).
- **Operational controls & durability** (`cancelExecution.ts`, `waitCompletion.ts`, `sleepNode.ts`, `engineRuntime.ts`, `postgresRecoverySweeper.ts`): idempotent starts, execution-level deadlines, explicit cancellation with optional saga compensation, durable `.sleep()` / `.sleepUntil()` timers, multi-version rolling-deploy registration (`{ legacy: true }`), background orphaned-run and compensation auto-recovery on PostgreSQL, periodic retention, health probes (`getHealth()`), and aggregate stats (`getStats()` / `getStatsAsync()`).
- **Idempotency identity** per step and direction (`identity.ts`).
- **Operator control of a parked unwind** (`rollbackControl.ts`).

Does NOT own:

- Job storage, sharding, priority, DLQ, ack/fail: delegated to the underlying [Core Queue Engine](./core-queue-engine.md), [Job Lifecycle](./job-lifecycle.md) and [Persistence](./persistence.md) via the embedded `Queue`/`Worker`.
- Pulling/leasing/heartbeats of step jobs: handled by the [Client SDK: Worker](./client-worker-sdk.md).
- Parent/child job graphs (a different feature): see [FlowProducer & Job Dependencies](./flow-producer.md).
- The schema validation library itself: any object with a `.parse()` method works (Zod/ArkType/Valibot), duck-typed via `SchemaLike`.

## Dependencies

Internal:

- `../queue/queue` (`Queue`) and `../worker/worker` (`Worker`): the engine instantiates one of each on the `__wf:steps` queue ([Client SDK: Queue](./client-queue-sdk.md), [Client SDK: Worker](./client-worker-sdk.md)).
- `../types` (`ConnectionOptions`) for TCP connection config.
- `../../require-bun`: Bun-only runtime guard imported first in `index.ts:21`.

External / runtime:

- `bun:sqlite` (`Database`): the `WorkflowStore` opens its own connection in WAL
  mode (`store.ts`) when `postgres` is not configured. In Embedded mode the Engine
  passes the same `dataPath` to the store and Queue/Worker, so two connections share
  one file. In TCP mode `dataPath` is client-local workflow state and the broker owns
  a different persistence file.
- `bun` (`SQL`): `PostgresWorkflowStore` (`postgresStore.ts`) connects directly to
  PostgreSQL 17–19 when `EngineOptions.postgres` is set, initializing the
  `bunqueue_workflow_*` schema under an advisory transaction lock (`postgresSchema.ts`)
  and coordinating multi-pod execution leases, signals, wait expiries, and maintenance.
- `msgpackr` (`Packr`/`Unpackr`, `structuredClone: true`): serializes
  `input`/`steps`/`signals`/`meta` blobs (`storeCodec.ts`) identically for both SQLite
  `BLOB` and PostgreSQL `BYTEA` columns.
- Bun/JS `setTimeout` for backoff, step timeouts, lease renewals, wait sweeper ticks,
  and signal-timeout timers.

## Public Interface

Exported from `bunqueue/workflow` (`index.ts`): classes `Workflow`, `Engine`, `WorkflowEmitter`, `NonRetryableError`, `WorkflowLeaseLostError`, `WorkflowDefinitionMismatchError`, plus the types below.

### `Workflow<TInput, TSteps>` builder (`workflow.ts`)

Each method mutates `this.nodes` and returns a re-typed `this` so step results accumulate into `TSteps`:

- `step(name, handler, options?)`: `options`: `retry` (default `3`), `timeout` (default `30_000` ms), `backoff` (`number | RetryBackoffOptions` overriding exponential base/max/jitter), `retryIf` (`(error, attempt) => boolean` predicate), `compensate`, `inputSchema`, `outputSchema`. Throwing `NonRetryableError` or failing `inputSchema` validation fails fast on attempt 1 without wasting retries.
- `branch(condition)` then `path(name, builder)`: `path()` throws `"path() must follow a branch() call"` if not preceded by a branch.
- `parallel(builder)`: requires ≥1 step or throws.
- `subWorkflow(name, inputMapper, { timeout?, pollInterval? })`: result stored
  under key `sub:<name>`; defaults are five minutes and 100 ms. A cancelled child
  fails the parent promptly instead of waiting for `timeout`.
- `waitFor(event, { timeout? })`.
- `sleep(name, durationMs)` / `sleepUntil(name, target)`: durable timer nodes that
  park the execution in `state='waiting'` with an indexed `wait_deadline_at`,
  releasing the Worker concurrency slot and PostgreSQL lease until the wake time
  arrives (returning `{ sleptMs, wakeAt }` as `ctx.steps[name]`).
- `doUntil(condition, builder, { maxIterations? })`: default `maxIterations` `100`.
- `doWhile(condition, builder, { maxIterations? })`: default `100`.
- `forEach(items, name, handler, options?)`: default `maxIterations` `1000`.
- `pivot()`: marks the point of no return. Once passed, `committedAt` is set and NOTHING is eligible for rollback, including steps before it.

`path()`, `parallel()`, `doUntil()` and `doWhile()` reject any non-step node
their builder produced (`onlySteps`). A branch path name can be declared once;
redeclaring it is an error rather than a silent `Map.set()` replacement.
Registration rejects duplicate names, the reserved `__*` and `sub:*`
namespaces, loop `name:index` collisions, and duplicate `waitFor` events.
`retry` and iteration limits must be positive safe integers. Timeouts and
`sleep()` durations must be finite and non-negative; child timeout/poll intervals
must be greater than zero.
- `map(name, transform)`: synchronous/async transform stored under `name`.
- `getStepNames()`: flat list used for duplicate detection.

### `Engine` facade (`engine.ts`)

```ts
constructor(opts: EngineOptions = {})
register(workflow: Workflow, options?: RegisterOptions): this  // `{ legacy: true }` for rolling deploys
ready(): Promise<void>                                          // initializes storage, verifies definitions, starts worker when `autoStart: false`
start(workflowName: string, input?: unknown, options?: StartOptions): Promise<RunHandle>
waitForCompletion(executionId: string, options?: WaitForCompletionOptions): Promise<Execution>
cancel(executionId: string, options?: CancelOptions): Promise<CancelResult>
getExecution(id: string): Execution | null                    // SQLite only (throws on PostgreSQL)
getExecutionAsync(id: string): Promise<Execution | null>      // SQLite & PostgreSQL
listExecutions(workflowName?, state?, { limit?, offset? }): Execution[]
listExecutionsAsync(workflowName?, state?, { limit?, offset? }): Promise<Execution[]>
getStats(workflowName?: string): WorkflowEngineStats          // SQLite only
getStatsAsync(workflowName?: string): Promise<WorkflowEngineStats>
getHealth(): Promise<WorkflowEngineHealth>
signal(executionId: string, event: string, payload?: unknown): Promise<void>
recover(): Promise<RecoverResult>
resumeCompensation(executionId: string): Promise<void>
abandonCompensation(executionId: string): Promise<void>
on(type, listener) / onAny(listener) / off(type, listener) / offAny(listener): this
subscribe(executionId: string, callback): () => void   // per-execution unsubscribe fn
cleanup(maxAgeMs: number, states?): number             // default states: ['completed', 'failed', 'cancelled']
cleanupAsync(maxAgeMs: number, states?): Promise<number>
archive(maxAgeMs: number, states?): number             // default states: ['completed', 'failed', 'cancelled']
archiveAsync(maxAgeMs: number, states?): Promise<number>
getArchivedCount(): number
getArchivedCountAsync(): Promise<number>
close(force = false): Promise<void>
```

Execution pages default to 100 rows, accept 1–1000 rows, and order by
`created_at DESC, id DESC`. Offset pagination is deterministic for a stable
dataset; it is not a snapshot/cursor guarantee while rows are being inserted.

`EngineOptions`: `embedded?`, `dataPath?`, `postgres?` (`string | WorkflowPostgresOptions`, mutually exclusive with `dataPath`), `connection?`, `queueName?` (default `__wf:steps`), `concurrency?` (default `5`), `autoStart?` (default `true`; `false` defers Worker and sweeper startup until `await engine.ready()`), `retention?` (`WorkflowRetentionOptions` for periodic background `cleanup` or `archive`), `onEvent?`.

`WorkflowPostgresOptions`: `url`, `namespace?` (default `'default'`), `poolSize?` (default `10`), `statementTimeoutMs?` (default `30_000`), `lockTimeoutMs?` (default `10_000`), `idleTransactionTimeoutMs?` (default `30_000`), `leaseDurationMs?` (default `30_000`), `waitSweepIntervalMs?` (default `1_000`; `0` disables), `recoverySweepIntervalMs?` (default `5_000`; `0` disables background orphaned-run and compensation auto-recovery), `orphanGraceMs?` (default `min(leaseDurationMs, 5_000)`).

### Internal queue/job names

- Queue name: `__wf:steps` (`DEFAULT_QUEUE_NAME`, `engineBootstrap.ts`).
- Every top-level node is enqueued as job name `wf:step` with `StepJobData`
  payload. Inline branch, parallel and loop steps run within that node job.
- The internal Queue sets `defaultJobOptions: { removeOnComplete: true, durable: true }`.
  `durable: true` bypasses both client `AddBatcher` and the SQLite broker's
  in-memory `WriteBuffer` so every `wf:step` job commits synchronously to SQLite
  WAL before `start()`, `advanceWorkflowExecution()`, `signal()`, or recovery
  returns, preventing a broker `SIGKILL` from dropping a step job and leaving
  the execution wedged in `running` (`test/repro-workflow-step-durability.test.ts`).
  Successful node jobs are transport records, so their payload and result are
  discarded after ACK (`removeOnComplete: true`); the authoritative execution
  state and step results remain in `WorkflowStore`. These defaults cover
  ordinary advancement, recovery, signal resumes and timeout resumes in both
  embedded and TCP modes. Failed queue jobs retain the standard queue policy
  because `removeOnFail` is not enabled.

### Events emitted (`WorkflowEventType`, 16 total)

`step:started`, `step:completed`, `step:failed`, `step:retry`,
`workflow:started`, `workflow:completed`, `workflow:failed`, `workflow:cancelled`,
`workflow:compensating`, `workflow:waiting`, `signal:received`,
`signal:timeout`, and `compensation:started|completed|failed|skipped`. See
[Webhooks, Events & Job Logs](./webhooks-and-events.md) for the independent
queue-level event system.

### Operator control of a parked unwind (`rollbackControl.ts`)

- `Engine.resumeCompensation(id)`: retry the handler that parked a `compensation-stuck` run, then finish the unwind.
- `Engine.abandonCompensation(id)`: record every outstanding eligible step as `compensation-skipped` and make the run terminal.

### Step context additions

`StepContext` carries a cooperative `AbortSignal` plus `idempotencyKey` on
every ordinary step attempt. Compensate handlers additionally receive
`forwardIdempotencyKey` (the key the forward execution used) so a rollback
can reconcile with the provider when the forward outcome is in doubt.

## Data Models

See [data-model](../data-model.md) for full definitions. Key shapes (`types.ts`):

- `Execution`: `{ id, workflowName, state, input, steps, currentNodeIndex,
  resolvedSteps?, decisions?, definitionHash?, rollbackStatus?, failureReason?,
  committedAt?, deadlineAt?, idempotencyKey?, cancelled?, signals,
  parentExecutionId?, createdAt, updatedAt }`.
  `decisions` journals branch, loop, item-extraction, `sleepUntil`, and
  child-input choices so re-entry does not re-evaluate non-deterministic control
  flow. `definitionHash` binds the row to the sealed structural graph and
  explicit workflow `revision`. `deadlineAt` enforces an execution-wide timeout
  from `StartOptions.timeoutMs`.
- `ExecutionState`: `running` | `waiting` | `completed` | `failed` | `cancelled` | `compensating` | `compensation-stuck`. `compensation-stuck` is deliberately **non-terminal**: a definitive compensation failure parks the run for an operator.
- `StepRecord` (`executionTypes.ts`): `{ status, result?, error?, startedAt?, completedAt?, attempts?, compensatable?, loopItem?, loopIndex?, compensation?, idempotencyKey?, childExecutionId?, occurrence?, wakeAt? }`.
  - `loopItem`/`loopIndex` persist a loop iteration's `__item`/`__index` so compensation reconstructs per-iteration context. Written in `forEachRunner.ts:72-118` on both success and failure after a guarded `try`/`catch` (not a `finally`): the step error is captured first, the in-memory fields are stamped unconditionally, and `updateFn` runs inside its own `try`/`catch` that swallows non-close storage errors when the step already threw, so a SQLite failure cannot replace the step error in `failureReason` while a failed iteration still carries its item context for rollback.
  - `doUntil`/`doWhile` write the per-iteration mirror `name:N` (`loops.ts:79-152`) with the same guarded post-`catch` pattern rather than a `finally` so a store error cannot mask the step error. `unwindSet` drops the bare `name` mirror whenever a `name:0` sibling exists, because that mirror is a copy of the LAST iteration and compensating it too would undo that iteration twice. Written only on success, the iteration that *threw* existed under the bare name alone and the two rules combined to lose it entirely: a loop that charged every turn and failed on turn 2 refunded turns 0 and 1, left turn 2 standing, and still reported `rollbackStatus: 'completed'`. That record was unreachable even by `abandonCompensation`, which walks the same set.
  - `compensation` is `{ status: 'compensated' | 'compensation-failed' | 'compensation-skipped', at, error? }`. Exactly one per eligible step, discharged when the run terminates.
  - `idempotencyKey` is `run:step#occurrence:direction` (`identity.ts`), persisted with the START record so a rollback can reconcile even when the body never got to write an output.
  - `childExecutionId` on a `sub:<name>` record is the handle used to run the child's own unwind. The record is written `running` as soon as the child is claimed and settled `completed` or `failed` when the child ends. Settling on failure is load-bearing: `unwindSet` drops anything that is neither `completed` nor `failed` before the `sub:` branch can admit it, so a record left `running` took the child out of the parent's unwind and the parent reported `rollbackStatus: 'completed'` over a child parked with resources still held.
  - `compensatable` (`executionTypes.ts:50`) records whether the step ran with a `compensate` handler. Nothing else can tell "never owed a reversal" from "owed one and the handler has since been renamed away", and both `unwindSet` and `owesOutcome` read it for the vanished-definition case. They must agree: while `owesOutcome` answered from the definition alone it walked past exactly the record `unwindSet` had kept, and `abandonCompensation` ended a terminal run with a step carrying no outcome.
- `StepContext` (`stepTypes.ts`): `{ input, steps, signals, executionId,
  signal?, idempotencyKey?, forwardIdempotencyKey? }`; `steps` contains only
  **completed** step results.
- `WorkflowNode` discriminated union (`stepTypes.ts`): `step | branch |
  waitFor | sleep | sleepUntil | parallel | subWorkflow | doUntil | doWhile |
  forEach | map | pivot`.
- `StepJobData` (`executionTypes.ts:109-114`):
  `{ executionId, workflowName, nodeIndex }`, the on-the-wire job payload.

SQLite tables `workflow_executions` (id PK, workflow_name, state,
input/steps/resolved_steps/signals/meta BLOBs, current_node_index, created_at,
updated_at) plus `workflow_executions_archive` (same + `archived_at`).
PostgreSQL tables `bunqueue_workflow_executions` (PK `(namespace, id)`, plus
indexed `parent_execution_id`, `wait_deadline_at`, and `lease_*` columns),
`bunqueue_workflow_executions_archive`, and `bunqueue_workflow_schema_migrations`.
`meta` contains rollback state, failure reason, pivot, parent, decision journal
and definition hash. Composite indexes cover every filtered list order,
parent-child lookups, wait-deadline sweeps, and recoverable-state ordering.

## Business Logic / Control Flow

**Registration/start** (`executor.ts`, `executorLifecycle.ts`): registration
validates and seals the definition. Its SHA-256 structural identity includes
node options plus the explicit `revision`; a different definition cannot be
registered while a live execution is bound to the old one. `start()` mints an
opaque `wf_` plus 16 CSPRNG bytes, persists the execution and its definition
hash, then publishes the first job. If publication fails, the new row is
removed so the caller is not handed an unreachable execution.

**Per-node loop** (`processStep`/`runNode`, `executor.ts`): the worker handler calls `processStep(data)`. It loads the execution; if it is absent or not in `running`/`waiting` it returns `null` (execution-level idempotency guard: re-delivered jobs for terminal executions are no-ops). A `waiting` execution is flipped back to `running` so the `waitFor` node re-checks its timeout. `runNode` dispatches the node via `executeWorkflowNode` (`executorNodes.ts`), which calls `advance(idx+1)` after every non-`waitFor` node (`runWaitFor` owns advancing when a signal is already present).

**advance** (`advanceWorkflowExecution`, `executorQueue.ts`): bumps `currentNodeIndex`, persists via `lease.advanceAndRelease()`, and if past the last node sets `completed` + emits `workflow:completed`; otherwise publishes the next step job via `enqueueWorkflowStep()`. Once `advanceAndRelease()` has committed the next cursor, a transient queue-publication failure (such as a broker `"Internal server error"` during a PostgreSQL crash/failover) never transitions the execution to `failed` or triggers Saga compensation; instead it schedules a retry via `scheduleTimeoutCheck()` while `PostgresRecoverySweeper` remains an independent distributed backup. Similarly, transient internal PostgreSQL store/lease errors (`WorkflowStoreTransientError` / `isTransientWorkflowPgError()` across `08*`, `25006`, `40001`, `40P01`, `55P03`, `57P01`/`57P02`/`57P03`, Bun `ERR_POSTGRES_CONNECTION_CLOSED` / `ERR_POSTGRES_CONNECTION_TIMEOUT` / `ERR_POSTGRES_CONNECTION_REFUSED` / `ERR_POSTGRES_CONNECTION_FAILED` / `ERR_POSTGRES_IDLE_TIMEOUT` / `ERR_POSTGRES_LIFETIME_TIMEOUT`, and `ECONNREFUSED`/`ECONNRESET`/`ETIMEDOUT`/`EPIPE`, unwrapping `error.cause` up to depth 4) and transient TCP broker enqueue errors (`isTransientWorkflowEnqueueError()`, including `"Failed to connect"`, `"Connection timeout"`, `"Connection error:"`, `"Connection closed"`, `"Connection lost"`, `"Not connected"`, `"Command timeout"`, `"Request timeout"`, `"Socket closed"`, `"Internal server error"`, and `"Storage unavailable"`) are isolated from user step errors so they release the lease best-effort and schedule a re-check instead of failing the workflow, while user step handlers throwing identical errors still fail and unwind normally (`test/repro-workflow-transient-enqueue-store-failure.test.ts`, `test/repro-workflow-pg-transient-connect.test.ts`). `waitForWorkflowCompletion()` (`waitCompletion.ts`) also rides out transient PostgreSQL disconnects on both `ensureReady()` and read polls until `timeoutMs` expires (`test/repro-workflow-wait-completion-transient-pg.test.ts`), and `PostgresWorkflowStore` (`postgresConnection.ts`, `postgresStore.ts`) automatically falls back to pooler-safe startup parameters (`application_name` only + best-effort initial-connection `SET` session timeouts; configure role/database timeouts under transaction poolers) when PgBouncer or a managed proxy rejects startup timeout parameters (`08P01`, `test/repro-postgres-pgbouncer-startup-params.test.ts`).

**Step** (`executeStepWithRetry`, `runner.ts`): attempt count is cumulative
across re-entry, and a completed occurrence is not dispatched again. The
running record, stable idempotency key and attempt count are persisted before
the handler. Input parsing/coercion is cached once for that retry episode;
output parsing applies per handler result. Timeout uses chunked timers and
aborts `ctx.signal`, so handlers can cancel cooperative downstream I/O. Failure
writes preserve the handler error even if the diagnostic store write also
fails.

**Branch** (`executorNodes.ts`, `workflowDecisions.ts`): the selected path is
journaled before its effects run. A non-string or undeclared path fails
explicitly; it is never treated as an empty branch.

**Parallel** (`executeParallelSteps`, `runner.ts:196-216`): runs all steps via `Promise.allSettled`; if any rejected, throws an `AggregateError` of the collected errors.

**Sub-workflow** (`executorNodes.ts`, `subWorkflowRunner.ts`): mapped input is
journaled. The parent claims the child ID before polling and adopts an existing
child inside `runSubWorkflow`'s failure handler on re-entry; a durable running
child whose first queue publication was lost is republished, and an owned child
found in `compensating` or uncompensated `failed`/`cancelled` state
(`rollbackStatus === undefined`) has its owed compensation resumed via
`recoverExecutionCompensation` before polling so a restarted parent does not
time out waiting for a skipped child unwind (and any non-close error during
adoption settles `sub:<name>` as `failed` so parent rollback preserves
`compensation-stuck` inheritance). Poll interval and timeout come from the node definition.
The deadline is based on the child's original `createdAt`, so restart does not
reset it. Completion returns the child's completed result map; failure,
`compensation-stuck`, or deadline expiry settles the parent record as failed. A
child whose `createdAt` is not a number fails the node with
`Sub-workflow "<name>" (<id>) has an invalid start time (NaN)` instead of polling
without a deadline (`test/repro-workflow-subworkflow-nan-start.test.ts`).

**Loops/map** (`loops.ts`, `forEachRunner.ts`, `mapRunner.ts`): loop conditions
and `forEach` item snapshots are journaled; completed indexed occurrences are
memoised. `doUntil`, `doWhile`, and `forEach` write the indexed `step:iteration`
record and its bare `step` mirror in one atomic `store.update` call, and
`forEach` persists `loopItem`/`loopIndex` on the step record so crash recovery
neither re-executes completed iterations nor loses compensation context.
`map` persists `running` before transformation, then a terminal completed or
failed record and matching event. A persisted completed map is not transformed
again after recovery.

**waitFor** (`waitFor.ts`): if the signal is already present, advance.
Otherwise `parkForSignal` atomically verifies
`state IN ('running', 'waiting')` and the expected `current_node_index` while
merging `__waitFor:<event>` into `steps` inside one immediate transaction
(rejecting stale parks on completed or already advanced executions), unless a
matching signal won the race.
For a timed gate it persists `__waitFor:<event>` with the original start time
and arms only the remaining delay. At expiry the signal check and the failing
write are one claim, `WorkflowStore.expireWait` (`storeWaitExpiry.ts`), taken in
the same IMMEDIATE transaction as `SignalCoordinator.record`, so a signal from
another connection (a second app process, or the MCP `bunqueue_signal_workflow`
tool) and the timeout cannot both win. The claim returns `expired` (the row is
durably `failed`; a later signal is rejected with "cannot receive the signal"),
`signalled` (nothing written; the worker advances past the gate, and a resume job
published by the signaller is dropped by admission as a duplicate) or `moved`
(another driver already advanced or finished the run; the worker stands down).
Only after `expired` does it emit `signal:timeout`, compensate, emit
`workflow:failed` and throw `WaitForSignalError`; a signal that wins never sees a
timeout event. A persisted start time that is not a finite number (a corrupted
row) leaves the budget unmeasurable: the gate expires through the same claim with
the reason `Signal "<event>" wait has an invalid start time (<value>); ...`
instead of parking behind a `NaN` timer, recovery re-runs such a node rather than
arming it, and `scheduleTimeoutCheck` treats a `NaN` delay as "re-check now"
(`test/repro-workflow-waitfor-nan-start.test.ts`). The sentinel is caught by `processStep`, so normal parking acks
the node job without treating the pause as a workflow failure.

**signal** (`executorLifecycle.ts` → `SignalCoordinator.record`): delivery,
first-writer-wins payload acceptance and the single resume claim occur inside
one immediate SQLite transaction. A resume claim passes a `shouldResume` predicate matching the parked gate's
`node.type === 'waitFor' && node.event === event` (`executorLifecycle.ts`), so
an unrelated signal is recorded without waking a gate waiting on another event. A second delivery for
the same event is rejected and cannot replace the accepted payload. Presence is
tested by own key, not value, so an explicit `undefined` payload still opens
the gate. The pending timeout timer is cleared only after the resume job is
durably enqueued; if enqueueing fails, the execution is restored to `waiting`
while retaining both the durable signal and the active timeout timer.

**Compensation** (`runCompensation`, `compensator.ts`): builds the unwind set, reverses it (insertion order = start order, so this is reverse *start* order, deterministic where completion order is not), sets state `compensating`, and settles each step with exactly one outcome.

Eligibility: user steps only (no `__` bookkeeping), status `completed` **or `failed`**; the failing step is the one most likely to need undoing, because a charge that reached the provider and then lost its response is recorded failed while the money has moved. Nothing is eligible once `committedAt` is set: past the pivot the saga is committed and recovery is forward-only.

- **Never twice after a persisted outcome.** A step already carrying a
  `compensation` outcome is skipped. A handler interrupted after its external
  undo but before that outcome write can replay, so compensations remain
  idempotent at the provider boundary.
- **Park, do not plough on.** A handler that throws settles as `compensation-failed` and the loop **breaks**. The remaining steps are left *without* an outcome on purpose: the run is parked (`compensation-stuck`, `rollbackStatus: 'stuck'`), not finished, and pre-marking them skipped would make a later resume believe they were handled.
- **Bounded like the forward path, and bounded even when the forward path is not.** The bound comes from `decideUnwindAction` (`unwindPlan.ts:51,142`) as `def.timeout > 0 ? def.timeout : DEFAULT_COMPENSATE_TIMEOUT_MS`, so the 30 s default from `workflow.ts:97` applies to a reversal too, and a timeout settles as `compensation-failed` (`error: 'Step timed out after Nms'`) exactly like a throw. `timeout: 0` disables the bound on the forward path only: an unbounded reversal would hold the process-global compensation claim forever, locking operator control and, after force-close, preventing a replacement Engine from recovering the run. A hung HTTP call to a provider that is down (precisely when rollbacks run) must instead settle as a failed reversal and park the run in `compensation-stuck`, where an operator can resume or abandon it.
- **Nested sagas.** A `sub:<name>` record is compensated by running the CHILD's `runCompensation` (`unwindChild`). When the child currently holds a local compensation claim (for example after a parent sub-workflow timeout while the child is still unwinding), `unwindChild` and `resumeCompensation` wait for that claim to settle and reload the durable child row before deciding whether reversal is still owed. A child that parks makes the parent's sub-step throw, so the parent parks too rather than reporting a clean rollback over a half-undone child. Resuming an ancestor may retry a child that is still `compensation-stuck`; it may not reopen a child explicitly abandoned to the terminal `failed` + `rollbackStatus: 'stuck'` pair.
  Before dispatching child reversals, the engine checks the child's stored definition hash against the registered workflow. A mismatch parks the parent with a failed `sub:<name>` compensation. For older children without a hash, the step journal identifies outstanding reversals whose handler has disappeared. Restoring the original child definition lets an operator resume the parent.
- **Operator exits** (`rollbackControl.ts`): `resumeCompensation` asks for the retry with a FLAG (`retryFailed`) rather than clearing the failed outcome, so the operator's record survives until a real outcome replaces it. Clearing was worse than it looked: it persisted the wipe before running anything, so a resume that met a failing store left a durable row with the diagnostic gone and the run marked `compensating`, re-driven at every startup, and guarding that needed a deep snapshot, a restore path and a second write that could mask the original error. `abandonCompensation` records every outstanding eligible step as `compensation-skipped` and makes the run terminal; this is where "exactly one outcome" is discharged. That terminal decision is monotonic: a later parent retry parks on the abandoned child instead of dispatching its reversal again.

Triggered from the generic `processStep` catch, the `waitFor` timeout path, and recovery.

**Recovery** (`recovery.ts`): scans `running`, `waiting`, `compensating`, and
failed rows whose unwind never began. Running work is re-enqueued; waiting
timeouts retain their original start time; a delivered signal resumes
immediately; failed-before-unwind rows enter compensation. Compensation is
idempotent at the persisted outcome level. A recovery call on the same live
Engine skips an unwind already owned by that Engine and reports no recovered
work; it never waits for user compensation code. If a force-closed Engine leaves
its JavaScript compensation handler alive briefly, a replacement Engine in the
same process waits on that exact claim owner's completion latch, reloads the
durable row through its own store, and retries only when compensation is still
owed. This prevents both a self-deadlock and a lost wake-up without treating the
process-local claim as a distributed lock. Definitions are rebound only when a
legacy row has no hash; a hashed row with a different registered graph fails
closed.

A parent owns its child's forward execution and rollback while the parent is
still actively driving it (`parentDrivesChild` in `storeExecutionCodec.ts`:
`parent.state === 'running'` for a `running` child, or `running`,
`compensating`, or unrolled `failed` for a compensating/unrolled child; a
`waiting` parent does not drive a child). Re-entry resumes the
claimed child. If the parent died between child persistence and claim persistence,
it adopts the child by `parentExecutionId` and workflow name. When a parent is
already parked in `compensation-stuck`, `recover()` drives a still-`running`
child independently so the child can finish and allow `resumeCompensation` to
unwind the parent cleanly. During recovery
the engine also restores parked signal gates at every nesting depth, including
when the parent is parked for operator intervention. A timed gate keeps its
original deadline. A legacy gate lacking a start record uses its stored
`updatedAt` as the start. A child whose parent row is gone becomes recoverable
as a top-level execution.

## Concurrency & Locking

**SQLite mode:** There is no cross-process workflow lock. Inside one executor,
`nodesInFlight` holds a claim for `<executionId>:<nodeIndex>` while the node is
running. Together with state and cursor admission checks, this rejects
overlapping duplicate deliveries without using a queue deduplication ID that
could suppress a legitimate later re-enqueue. Compensation uses a process-global
`Map<executionId, claim>` (`compensationClaim.ts`) so a forced Engine close and
a replacement Engine in the same process coordinate handoff through a completion
latch.

**PostgreSQL multi-pod mode:** Multiple Kubernetes pods share one PostgreSQL
namespace and one TCP bunqueue step queue (`__wf:steps`, typically backed by
multi-broker PostgreSQL servers):

- **Schema bootstrap & failover retry (`postgresSchema.ts`, `storeSchema.ts`, `postgresConfig.ts`, `postgresStore.ts`, `postgresMaintenance.ts`)**:
  Concurrent pod startups serialize DDL under
  `pg_advisory_xact_lock(hashtextextended(postgresAdvisoryLockName('workflow', 'schema'), 0))`
  (`bunqueue:workflow:6:schema`), fast-path returning when version `2` and all
  required tables, columns, and indexes (`hasCurrentWorkflowSchema()`) are
  present (backfilling only `bunqueue_workflow_schema_migrations.min_compatible_version`
  without locking live tables on existing v2 databases), and otherwise
  creating/migrating the schema (backfilling `needs_rollback`,
  `idempotency_key`, `definition_hash`, and O(active) partial indexes on v1→v2
  upgrade) and recording version `2` with `min_compatible_version = 2`. Shared
  `evaluatePostgresSchemaCompatibility()` (and the matching SQLite
  `workflow_schema_migrations` / `workflow_executions`-scoped `PRAGMA user_version`
  guard in `initSqliteWorkflowSchema()` in `src/client/workflow/storeSchema.ts`,
  which sets `busy_timeout = 5000`, enables `journal_mode = WAL` when not in-memory,
  applies WAL performance PRAGMAs `synchronous = NORMAL`, `wal_autocheckpoint = 8000`,
  `journal_size_limit = 67108864`, `cache_size = -64000`, `temp_store = MEMORY`, and
  `mmap_size = 268435456`, wraps migrations in a single immediate
  transaction, closes the handle in `WorkflowStore` on init failure, and
  propagates non-duplicate `ALTER TABLE` errors instead of swallowing
  `SQLITE_READONLY`/`SQLITE_BUSY`) allows additive future `vN+1` schemas when
  every newer row declares `1 <= min_compatible_version <= vN` and all required
  `vN` objects exist (22 execution / 16 archive columns + 10 valid/ready indexes
  on PostgreSQL; 14 execution / 14 archive columns + 10 table-scoped indexes on
  SQLite), while failing closed on breaking/`NULL`/`<= 0` bumps or
  drifted objects. `PostgresWorkflowStore` connects with `connectionTimeout: 5` s
  and applies single-level jittered `runWorkflowPgFailoverRetry()` (up to 4
  attempts, re-checking `isClosed()` after backoff sleep) strictly on
  rollback-certain pre-commit failover errors (`ERR_POSTGRES_CONNECTION_TIMEOUT`,
  `ERR_POSTGRES_CONNECTION_REFUSED`, `ERR_POSTGRES_CONNECTION_FAILED`,
  SQLSTATE `08001`, `08004`, `25006`, `57P03`, unwrapping `error.cause` up to
  depth 4; post-establishment pool timeouts `ERR_POSTGRES_IDLE_TIMEOUT` and
  `ERR_POSTGRES_LIFETIME_TIMEOUT` stay transient-only and are never replayed):
  cold `ensureReady(true)` and
  single-operation store queries retry at `run()` level (never nesting
  `this.get()` inside `listRecoverable()` / `listOrphanedCompensations()`),
  multi-batch `cleanup()` / `archive()` retry per-batch inside `runWorkflowPgTx`
  so committed counts and the 1,000-row archive cap stay exact across mid-loop
  failovers, and `ping()` calls uncoalesced `ensureReady(false)` without retries
  so health probes fail fast without poisoning or blocking behind concurrent
  retrying cold starts (`test/repro-workflow-pg-failover-retry.test.ts`,
  `test/repro-workflow-pg-transient-connect.test.ts`,
  `test/repro-workflow-sqlite-schema-guard.test.ts`).
- **Node execution leases (`postgresLeases.ts`, `postgresLeaseSql.ts`)**:
  `acquireNodeClaim` locks the row `FOR UPDATE`, verifies liveness, cursor, and
  that no unexpired lease holds the row, then stamps `lease_kind='node'`,
  `lease_owner`, `lease_token`, `lease_node_index`, and `lease_until`. A
  background heartbeat renews `lease_until` every `leaseDurationMs / 3` and
  aborts the cooperative `AbortSignal` (`ctx.signal`) immediately if renewal
  returns `false` (takeover or cross-pod `cancel()`) or if a sustained network
  partition pushes `clock().now()` past the lease's last renewed expiry. Every
  step/decision write is serialized per lease (so concurrent `parallel` branches
  cannot commit out-of-order snapshots) and fenced by `WHERE lease_token = $token`;
  a stalled pod that loses its lease raises `WorkflowLeaseLostError` and stands
  down without failing or clobbering the new owner. `advanceWorkflowExecution`
  persists the next cursor and clears the lease atomically before enqueuing the
  successor job so any replica can claim the next node immediately; a failed
  enqueue only marks the row failed while `lease_token IS NULL`.
- **Compensation leases (`postgresLeases.ts`, `compensator.ts`)**:
  `acquireCompensationClaim` combines an instance-local claim map with a
  PostgreSQL `lease_kind='compensation'` lease and rejects live (`running`/
  `waiting`) rows. `runCompensation` acquires the claim before reloading the
  authoritative row so stale pre-claim snapshots can never double-compensate or
  reopen an abandoned rollback. A second pod attempting `resumeCompensation` or
  `abandonCompensation` while the first pod holds an active lease fails fast
  without spawning background pollers; `recover()` skips rows whose
  `lease_until > now` and uses conditional unleased updates (`wakeWaiting`,
  `updateIfUnleased`) so live work is never disrupted. `unwindChild` lazily
  awaits remote lease clearance (`settled`, interruptible on `close()`) before
  reloading the authoritative child row. Final compensation settlement
  (`compensation-stuck`, `failed`, or `cancelled` via `claim.update(exec, true)`)
  clears the PostgreSQL compensation lease atomically in the same fenced
  `UPDATE`, eliminating any cross-pod window where a parked run appears
  `compensation-stuck` while still carrying a non-null `lease_until`.
- **Signals, parking, and expiry (`postgresSignals.ts`)**: `recordSignal`,
  `restoreSignalWait`, `parkForSignal`, `parkForSleep`, and `expireWait` each lock `(namespace, id)`
  with `SELECT ... FOR UPDATE` inside a rollback-certain retry transaction
  (`40001`/`40P01`/`55P03`). `restoreSignalWait` requires `lease_token IS NULL`
  so a late rollback cannot revert a row already claimed by another pod.
  `parkForSignal` and `parkForSleep` persist `wait_deadline_at` and clear the node lease so any
  pod can claim a signal resume or wake timer immediately.
- **Single-statement auto-commit writes & inline database clock (`postgresConfig.ts`, `postgresClock.ts`, `postgresLeaseSql.ts`, `postgresMutations.ts`, `postgresQueries.ts`, `postgresLeases.ts`, `postgresSignals.ts`)**:
  Single-statement PostgreSQL workflow writes and point queries execute via
  `runWorkflowPgStatement` auto-commit statements rather than multi-round-trip
  transactions, computing timestamps inline with
  `FLOOR(EXTRACT(EPOCH FROM clock_timestamp()) * 1000)::BIGINT` +
  `RETURNING id, updated_at` when `isRealClock()` is true, while transactional
  row locks (`postgresLeases.ts`, `postgresSignals.ts`) project inline
  `__now_ms` inside `SELECT ... FOR UPDATE` (`resolvePgRowNow` in
  `postgresClock.ts`) when `isRealClock()` is true.
- **Distributed `waitFor` / `sleep` sweeper (`postgresWaitSweeper.ts`)**:
  Every `waitSweepIntervalMs` (default `1_000` ms), each replica claims up to 50
  due waiting rows for its registered workflows with `FOR UPDATE SKIP LOCKED`,
  advances `wait_deadline_at` by a 5 s re-check backoff (leaving the true
  `__waitFor:<event>.startedAt` / `wakeAt` budget untouched), and enqueues `wf:step`
  (breaking early on broker outage so sweeps do not stall sequentially). Even
  if the pod that parked a `waitFor` or `.sleep()` is `SIGKILL`'d, a surviving
  pod expires or resumes the node automatically without manual `recover()`.
- **Distributed auto-recovery sweeper (`postgresRecoverySweeper.ts`)**:
  Every `recoverySweepIntervalMs` (default `5_000` ms; `0` disables), each
  replica claims up to 50 expired-lease or unleased-past-`orphanGraceMs`
  `running` rows with `FOR UPDATE SKIP LOCKED`, clears stale lease columns and
  re-enqueues `wf:step`, and drives orphaned `compensating` or `needs_rollback`
  executions via `recoverOrphanedCompensation` (skipping parent-owned children).
  Both sweepers expose live telemetry (`enabled`, `lastRunAt`, `lastError`,
  `processedCount`) via `engine.getHealth()`.
- **Multi-version rolling deploy (`executorRegistry.ts`)**:
  Registering previous workflow revisions with `engine.register(v1, { legacy: true })`
  alongside the primary `v2` allows in-flight `v1` executions to finish steps,
  signals, and compensations by matching `definitionHash` while all new
  `engine.start()` calls use `v2`.
- **Maintenance (`postgresMaintenance.ts`)**: `cleanupAsync` and `archiveAsync`
  validate finite `maxAgeMs`, scan eligible terminal rows (`['completed', 'failed', 'cancelled']`
  by default) in 1,000-row keyset batches locked with `FOR UPDATE SKIP LOCKED`,
  skip rows with active leases, and enforce the exact same parent/child and
  uncompensated-failure retention rules as SQLite. Optional `EngineOptions.retention`
  schedules periodic `cleanup` or `archive` ticks automatically.

Within a single execution, nodes are serialized because each `advance()` enqueues
exactly one successor job, and a single in-flight job mutates the in-memory
`Execution` object then persists it via `WorkflowStore.update` (`store.ts:192-203`)
or its fenced PostgreSQL lease update (`postgresLeaseSql.ts`). A `parallel` node
is the only intra-node concurrency, fanning out via `Promise.allSettled` inside
one job.

Local signal-timeout timers live in an in-memory `Map<execId, timer>`. Scheduling
a replacement clears the previous handle; `Engine.close()` stops the PostgreSQL
wait sweeper and clears the timer map before closing the worker, queue, and store.

## Edge Cases & Failure Modes

- **Interrupted work is at-least-once.** A persisted completed step or map is
  skipped on re-entry, and cumulative attempt counts cannot exceed `retry`.
  Work left `running` still has an unknown external outcome and may run again.
  `ctx.idempotencyKey` stays stable so the provider can absorb that replay.
- **Loop iterations are memoised.** `runIteration` (`loops.ts`) skips an iteration whose `name:iteration` record is already `completed`, restoring the base-name record so the condition and downstream steps see it. Only `completed` is skipped; an iteration left `running` by a crash is genuinely unfinished. Without this a loop replayed from zero on every re-entry, and the restarted in-memory counter overwrote earlier per-iteration records with later content, corrupting the transcript it was meant to preserve.
- **Duplicate/concurrent `signal()` cannot double-execute.** Signal insertion
  and the `waiting -> running` resume claim share one immediate SQLite
  transaction. The first payload for an event wins; a duplicate event is
  rejected without overwriting it. Different early events may be recorded, but
  only one caller can claim a parked node's resume. A signal accepted before
  the run parks is consumed when that gate is reached.
- **Timeout-timer vs. `signal()` race (closed by a per-node claim).** `signal()` clears the pending timeout timer, so a signal that wins the race cancels the timeout. If the timer had *already fired* and enqueued a job at the `waitFor` node while `signal()` also enqueued, both jobs used to pass the `running`/`waiting` guard under `concurrency > 1` and advance the run twice. `processStep` now holds `nodesInFlight`, a claim keyed `<executionId>:<nodeIndex>` for the duration of the node, so the second job returns immediately. Two guards, different jobs: the cursor check (`data.nodeIndex !== exec.currentNodeIndex`) drops a job for a node the run has already left; the claim drops a concurrent second job for the node it is on. A deterministic `jobId` was tried instead and removed because dedup at the queue can swallow a *legitimate* re-enqueue and wedge the run, whereas a dropped duplicate cannot.
- **One `Engine` per process (enforced for conflicting paths).**
  `src/client/manager.ts` memoises a process-global `QueueManager`. A later
  engine with a different explicit `dataPath` now throws synchronously instead
  of sharing the first engine's queue while opening a separate workflow store.
  `Engine.close()` does not reset that process-wide manager; close all embedded
  clients and call `shutdownManager()` before switching paths. Engines using
  the same or omitted path still lack independent coordination, so treat one
  engine per process as a hard requirement.

- **In-memory store when `dataPath` is omitted.** `WorkflowStore` opens `dataPath ?? ':memory:'` (`store.ts:77`). In TCP/`connection` mode (no `dataPath`) execution state is in-memory only; it is lost on restart and `recover()` finds nothing. Persistence requires passing `dataPath` (typically with `embedded: true`).
- **Retry vs. compensation.** A step failing all `retry` attempts throws out of `processStep`, which sets `failed`, persists, emits `workflow:failed`, runs compensation, then re-throws, failing the underlying `wf:step` job. If the queue retries that job, `processStep` short-circuits because the execution is now `failed`, so compensation does not double-run via that path.
- **Forced-close generation fence.** `WorkflowExecutor.close(true)` aborts the
  shared `WorkflowExecutionFence` before Worker teardown. Admission and every
  asynchronous continuation check that fence before mutating the execution,
  writing SQLite, publishing a node, arming a timeout, emitting an event, or
  starting new user code. It covers retry backoff, maps, loops and journaled
  decisions, sub-workflow start/adoption/polling, `waitFor`, lifecycle calls,
  and recovery. The close sentinel passes through parallel `AggregateError`
  and error-preservation catches without being recorded as an application
  failure. A child that completes after its old parent closes therefore cannot
  advance that parent, and a late map error cannot start rollback. Work already
  inside a forward handler cannot be cancelled; its external effect remains
  at-least-once and must use the stable idempotency key. A compensation handler
  that already owns the process-local claim may checkpoint its outcome and
  release that claim, but the fence prevents the old Engine from starting the
  next reversal. Graceful `close()` does not abort the fence and drains the
  active control flow normally.
- **Crash or force-close mid-compensation** leaves state `compensating`;
  `recover()` re-enters the unwind, but per-step outcomes are checkpointed, so
  only steps without a settled outcome are attempted again. When an old Engine's
  JavaScript handler is still alive in the same process, its replacement waits
  for the exact claim to settle before re-reading and deciding whether a retry is
  owed; recovery on the same live Engine skips its own in-flight unwind.
- **Parallel partial failure** rejects the whole node with `AggregateError`; already-completed sibling steps remain `completed` and become candidates for compensation.
- **Loop guards.** `doUntil`/`doWhile` throw on `maxIterations` (default `100`), which fails the run and triggers the unwind; `forEach` throws if `items` is not an array, and then if `items.length` exceeds `maxIterations` (default `1000`), both *before* running any iteration. `Array.isArray` is the predicate deliberately: the old `.length` duck-test accepted a number (zero iterations, run still `completed`) and a string (one iteration per character). Proxied and cross-realm arrays still pass, since `Array.isArray` tests the internal slot; typed arrays and other array-likes no longer do.
- **Loop iterations are the unwind set, not the mirror.** Every iteration is recorded under `name:iteration` *and* mirrored under the bare `name` so the loop condition and downstream steps can read the last result. On rollback the **indexed records are compensated** (`findStepDef` resolves `turn:0` in a second, iteration-only pass), and `unwindSet` excludes the bare mirror so the final iteration is not compensated twice.
- **Sub-workflow timeout is configurable, not cancellation.** On expiry the
  parent fails, but a still-running child is not forcibly cancelled. Rolling a
  live child back would race its forward executor, so the parent may park in
  `compensation-stuck` until the child settles and an operator resumes or
  abandons the unwind.
- **Compensation never rolls back internal bookkeeping steps** (names prefixed `__`, e.g. `__waitFor:*`).
- **Sub-builders accept steps only.** `path()`, `parallel()`, `doUntil()` and `doWhile()` throw at build time if the builder produced any non-step node (`onlySteps`, `workflow.ts`). These bodies execute inline inside one job, so a `waitFor` there has no node index to park at and a nested `branch` has no dispatcher. They used to be filtered out silently, which turned an approval gate written inside a path into a no-op the run sailed straight through.
- **Loop index namespace is reserved.** `register()` rejects a step whose name matches `<loopStep>:<digits>` (`assertNoIndexCollision`). Both silent outcomes are corruption: the loop overwrites the user's step, or (with memoisation) mistakes it for its own completed work and skips the iteration.
- **The `signals` column is owned by `storeSignals.ts` alone.** `store.update()` never writes it. A worker holds one in-memory `Execution` for a whole node, so rewriting `signals` from that stale snapshot destroyed payloads delivered mid-step and parked runs forever. `recordSignal`/`parkForSignal` read-modify-write it inside a transaction, and the resume is claimed with a conditional state UPDATE so duplicate signals collapse to exactly one resume. The third transition that pairs with a signal, the expiry of a timed gate (`expireWait`, `storeWaitExpiry.ts`), only reads the column inside its IMMEDIATE transaction and never writes it.
- **`waitFor` timer handles are chunked** at `2**31-1` ms while the original
  persisted deadline remains unchanged; without chunking, larger timer values
  wrap and fire immediately. `waitFor.ts`, `runnerTiming.ts` (step timeouts) and
  `subWorkflowRunner.ts` (child polling) pass each delay through
  `clampTimerDelay` ([Shared Timers](./shared-timers.md)) to the engine clock's
  `setTimeout`, so a simulated clock still drives them, and re-check what remains
  when the timer fires.
- **List pages are bounded.** The default is 100 and the maximum is 1000;
  callers retrieve later deterministic pages with `offset`. Offset pages do not
  promise snapshot stability under concurrent insertion. `archive` moves at
  most 1000 rows per call.
- **Retention** applies an inclusive cutoff (`updated_at <= Date.now() - maxAgeMs`).
  Within one SQLite write transaction, cleanup and archival retain executions
  whose failure still owes rollback, children whose parent still needs to read
  their result, and descendants reachable by an outstanding ancestor unwind.
  A completed intermediate can own such descendants. A pivot ends that
  ancestor's rollback obligation. The archive counts its batch of 1000 after
  checking eligibility, in `updated_at, id` order.
  Maintenance caches each parent's child statuses and rollback boundary. It
  releases decoded step results and decision payloads as it scans other parents.
  The regression freezes the clock around synchronous store operations, verifies
  the exact-cutoff row is removed once, and checks that newer and nonterminal
  rows survive. It does not depend on completing SQLite work within one
  wall-clock millisecond.
- **Listener safety:** emitter dispatch wraps each listener in try/catch so a throwing observer cannot break event delivery (`emitter.ts:121-139`).
- **Duplicate step names** across the whole node graph are rejected at `register()` (`executorRegistry.ts`).
- **PostgreSQL lease self-fencing under silent TCP blackholes** (`postgresLeaseWait.ts`, `postgresLeases.ts`, `compensator.ts`, `compensationPass.ts`): both node leases and compensation leases run `startLeaseRenewalWithWatchdog`, which arms an independent local deadline timer (`expiryTimer` via `clampTimerDelay`) alongside the renewal loop and re-arms it on every confirmed renewal. If packets to PostgreSQL are silently dropped while `renewLeaseToken` hangs, the watchdog aborts `claim.signal` when `leaseExpiresAt` elapses so handlers and compensators self-fence before any surviving pod can take over (`test/repro-postgres-workflow-lease-blackhole.test.ts`).
- **PostgreSQL multi-pod enterprise hardening** (`postgresClock.ts`, `postgresMutations.ts`, `postgresQueries.ts`, `postgresLeaseSql.ts`, `postgresLeaseWait.ts`, `postgresLeases.ts`, `postgresOrphanQueries.ts`, `postgresSignals.ts`, `postgresMaintenance.ts`, `executorLifecycle.ts`, `cancelExecution.ts`, `engine.ts`, `engineRuntime.ts`, `postgresWaitSweeper.ts`, `postgresRecoverySweeper.ts`):
  - **Read-only standby detection & boot-recovery readiness**: `pingPostgresWorkflowStore()` checks `NOT pg_is_in_recovery() AND current_setting('transaction_read_only') <> 'on'` so `Engine.getHealth()` returns `storageOk: false` / `healthy: false` against read-only standbys instead of reporting healthy on `SELECT 1`. On `autoStart: true` engines, `Engine.getHealth()` promotes `ready` to `true` once `store.ping()` succeeds after a transient startup error or concurrent boot check.
  - **Graceful close & rolling-deploy start safety**: `Engine.close(false)` drains in-flight `waitSweeper`, `recoverySweeper`, and `retentionScheduler` ticks before closing `queue` and `store`. `startExecution()` never deletes an execution row once `enqueue()` has already published the step, and `removePostgresExecution()` guards its `DELETE` with `state = 'running' AND current_node_index = 0 AND lease_token IS NULL`.
  - **Fenced write retries & rapid lease-renewal retries**: `updateExecutionFenced()` and `failReleasedExecution()` execute inside `runWorkflowPgTx()` to retry rollback-certain `40001`/`40P01`/`55P03` errors without losing completed step state; failed lease renewals retry rapidly (`50–500 ms`, bounded by remaining lease and normal interval) instead of sleeping a full `leaseDurationMs / 3` straight into watchdog abort.
  - **Cross-pod OS clock-skew immunity**: when the default real clock is active (`isRealClock()`), `workflowPgNow()` reads PostgreSQL `FLOOR(EXTRACT(EPOCH FROM clock_timestamp()) * 1000)::BIGINT` for leases, wait/sleep deadlines, execution deadlines, orphan recovery, and retention while anchoring local watchdogs to `localBefore + leaseDurationMs` so `±60 s` Kubernetes node clock skew cannot cause lease theft, premature wait expiry, or watchdog self-aborts (simulated clocks via `setClock()` continue to use `clock().now()`).
  - **Non-overlapping cross-pod `cancel()`**: `cancelPostgresExecution()` preserves an active `node` lease token while marking `state = 'cancelled'`, causing the remote pod's next renewal/fenced write to fail with `WorkflowLeaseLostError` and clear the lease in `finally`; `cancelWorkflowExecution()` awaits `claim.settled` before running saga compensation so compensation never overlaps with an active step handler (`test/repro-postgres-workflow-enterprise-wave-c.test.ts`).

## Configuration

The engine is configured via `EngineOptions` (no dedicated env vars):

| Option | Default | Effect |
| ------ | ------- | ------ |
| `embedded` | `undefined` | Run the internal `Queue`/`Worker` in-process vs. against a TCP server. |
| `dataPath` | `undefined` | SQLite path for both the queue and `WorkflowStore`; **omit → `:memory:`** when `postgres` is unset. Mutually exclusive with `postgres`. |
| `postgres` | `undefined` | PostgreSQL connection URL or `WorkflowPostgresOptions` (`url`, `namespace`, `poolSize`, `statementTimeoutMs`, `lockTimeoutMs`, `idleTransactionTimeoutMs`, `leaseDurationMs`, `waitSweepIntervalMs`, `recoverySweepIntervalMs`, `orphanGraceMs`) for multi-pod persistence and coordination. Mutually exclusive with `dataPath`. |
| `connection` | `undefined` | `ConnectionOptions` for TCP mode (host/port/tls). |
| `queueName` | `__wf:steps` | Internal queue name for step jobs. |
| `concurrency` | `5` | Worker concurrency for `wf:step` jobs. |
| `autoStart` | `true` | Start the Worker and background sweepers/retention immediately. Set `false` to register workflows and await `engine.ready()` before pulling jobs. |
| `retention` | `undefined` | Optional `WorkflowRetentionOptions` (`intervalMs`, `maxAgeMs`, `mode?: 'cleanup' | 'archive'`, `states?`) for periodic background retention. |
| `onEvent` | `undefined` | Catch-all listener registered via `emitter.onAny`. |

The internal `Queue`/`Worker` inherit standard bunqueue connection/persistence behavior; see [Configuration & Entrypoint](./configuration.md) for the global env vars that affect the underlying server (e.g. `BUNQUEUE_DATA_PATH`, `TCP_PORT`).

Step-level knobs are set per `.step()`: `retry` (default `3`), `timeout`
(default `30_000`ms, `0` disables the forward bound),
`inputSchema`/`outputSchema`, `compensate`. Loop bounds:
`doUntil`/`doWhile` `maxIterations` `100`, `forEach` `maxIterations` `1000`.
`subWorkflow` defaults to `timeout: 300_000` and `pollInterval: 100`.

## Why this is Bun-only, and what porting it would take

The engine is not exposed over the wire protocol and is not implemented in any of the four clients (verified: zero files matching `workflow` or `compensate` under `sdk/*`). That is a consequence of the DSL, not an oversight:

```ts
BranchCondition = (ctx) => string              // arbitrary closure
LoopCondition   = (ctx, iteration) => boolean  // arbitrary closure
```

`branch()` and `doUntil()` take **functions, not data**, so a server can never evaluate them. A Temporal-style split (server orchestrates, clients supply handlers) would require a serialisable DSL, which is a breaking change to the public builder API.

What *is* portable: the step job payload is only `{ executionId, workflowName, nodeIndex }` (no code crosses a boundary) and handlers resolve from an in-process registry. The single blocker is that `WorkflowStore` opens a local `bun:sqlite` file, so execution state is unreachable from another process or language.

So the shape a port must take is: **the server owns execution state**, and each SDK reimplements the DSL and node walk natively, where handlers and conditions are ordinary functions in that language.

The server surface needed mirrors `WorkflowStore`'s 15 data methods (`store.ts:141-285`: `save`, `get`, `findChild`, `remove`, `update`, `recordSignal`, `restoreSignalWait`, `parkForSignal`, `expireWait`, `list`, `listActive`, `listRecoverable`, `cleanup`, `archive`, `getArchivedCount`). Three of those **must stay atomic server-side**: `recordSignal` and `parkForSignal` are a read-modify-write on one row from concurrent connections, and `expireWait` decides a timed gate's expiry against a concurrent signal. An SDK that rebuilds `recordSignal` or `parkForSignal` as a get plus an update reintroduces the lost-update bug where a signal delivered while the run is parking is silently dropped and the execution waits forever (`storeSignals.ts` exists precisely to make that one transaction); rebuilding `expireWait` that way lets a signal be accepted as resuming a run that the timeout then fails and compensates.

Note that adding those commands to `src/domain/types/command.ts` is not a free first step: `docs/protocol.md` designates that file as the normative source for client authors, and `tsconfig.build.json` emits all of `src/**` into the published package. Command types without handlers would ship to npm as a public promise the server answers with `Unknown command`. Land the types, the handlers, `protocol.md` and the conformance driver together.

## Agent framework integrations

The engine has **no dependency on any agent framework**. Integration is always the same seam: one agent turn becomes one `.step()`, whose `compensate` handler reads the effects the step *returned* (never a closure variable, which is empty after a restart while the effect still stands).

Five frameworks are covered by executable examples. All are devDependencies only.

| Framework | Package | Verified by |
|---|---|---|
| Vercel AI SDK | `ai` | `test/workflow-ai-sdk-agent.test.ts` (mock model), `scripts/ai-sdk/saga-live-e2e.ts` (live) |
| Claude Agent SDK | `@anthropic-ai/claude-agent-sdk` | `scripts/agent-sdks/claude-agent-live.ts` (live; needs network + Claude Code harness), plus the journaling seam in `test/workflow-agent-sdks.test.ts` |
| OpenAI Agents SDK | `@openai/agents` | `test/workflow-agent-sdks.test.ts`, real `Agent`/`tool`/`run` with a scripted `Model` |
| Mastra | `@mastra/core` | `test/workflow-agent-sdks.test.ts`, real agent with `MockLanguageModelV3` |
| LangGraph | `@langchain/langgraph` | `test/workflow-agent-sdks.test.ts`, real compiled graph, no model needed |

Two constraints worth recording, both found by running the code:

- **Mastra hands the validated input straight to `execute`**, not wrapped in `{ context }`. Destructuring `{ context }` yields `undefined` and the tool silently does nothing.
- **OpenAI Agents' `setDefaultModelProvider` is process-global**, and it is asked for a model on *every* turn. Returning a fresh scripted model from it resets the script cursor and the agent loops until `MaxTurnsExceeded`; the registration also leaks across tests. Pass the model to `new Agent({ model })` instead.

User-facing page: `docs/src/content/docs/guide/workflow/agent-sdks.md`.

## The two decisions that are pure functions

Every rollback and duplicate-execution defect this engine shipped lived in decision
logic, not in I/O, and while the two were tangled the only way to test a decision was to
stand up an Engine, a database and a real race, then infer it from side effects. Both
are now values.

**`unwindPlan.decideUnwindAction(wf, name, record, halted, retryFailed?)`** returns what
to do with one eligible record: `skip`, `stop`, `halt-vanished`, `halt-failed`,
`unwind-child`, or `compensate` with its bound. The ORDER of its checks is load-bearing
and each one earned its place by breaking (`unwindPlan.ts:94-143`):

1. a non-child record whose step or `compensate` handler no longer resolves halts
   (`halt-vanished`) only when a reversal is still owed (`compensation-failed`, or
   `compensation === undefined && compensatable === true`), checked BEFORE the settled
   test so an unfinished or previously failed reversal cannot be skipped; already-settled
   `compensated` or `compensation-skipped` records do not halt here and fall through to
   check 2 (`already-settled`) so a completed reversal is never overwritten or run twice;
2. a settled record (`compensated` or `compensation-skipped`) is never re-run, while a
   `compensation-failed` record is retried only when an operator explicitly asked for the
   retry (`retryFailed`);
3. an unresolved `compensation-failed` HALTS (`halt-failed`) rather than being skipped,
   or a second pass after a crash walks past a refund that never went through;
4. once halted, the rest return `stop` and are left without an outcome so a resume can
   still reach them.

**`admission.decideAdmission(exec, nodeIndex, inFlight)`** returns whether a node job may
run, with the rejection reason distinguished: `missing`, `not-live`, `stale-cursor`,
`already-in-flight`. Delivery is at-least-once, so the same job arrives twice routinely,
and a missing guard let a duplicate re-run the node and every node after it. `recovery.ts`
consults the same function before re-enqueuing, so `RecoverResult` counts work that
actually happened.

Both are covered by generated inputs in `test/workflow-properties.test.ts`.

## Determinism: the injected clock

Every timestamp, retry-jitter draw, entropy read, `setTimeout` and
`clearTimeout` in this module
goes through `clock()` (`clock.ts`). The default is the real clock and is installed by
default, so nothing changes for a caller who does not ask otherwise.

The reason is evidence, not taste. Each crash-window defect this engine shipped took a
property-based campaign roughly one run in eleven to surface, and the seed that
produced it did NOT replay it: the seed drove the command sequence while the
interleaving came from real timers. A failing seed you cannot replay is a bug report
you cannot act on. With `simulatedClock(seed)` installed, retry backoff, signal
timeouts, execution IDs and every persisted timestamp become functions of that seed.
The simulator keeps ID entropy on a separate deterministic stream so minting an
ID does not perturb the retry-jitter sequence. The real clock obtains 16 bytes
from Web Crypto for every execution ID.

Scope, stated so a green run is not over-read: SQLite, the embedded queue's worker loop
and the OS scheduler are still real, so a whole `Engine` is not deterministic. What is
deterministic is the engine's own contribution, which is where its bugs have lived.

Measured on a live engine, a run with two retries at the default backoff:

| clock | attempts | wall time | simulated time |
|---|---:|---:|---:|
| real | 3 | 1794 ms | n/a |
| simulated | 3 | 66 ms | 18000 ms |

`test/workflow-dst.test.ts` covers the clock itself and that live case.
`test/workflow-properties.test.ts` covers the pure core with generated inputs; it found
the inherited-member gate defect on its 202nd case.

## Documentation example verification

User-facing examples are executable specifications, with external providers
replaced only at their boundary:

| Documentation surface | Executable evidence |
| --- | --- |
| Quick start, steps, rollback, durability, approval and Vercel AI SDK | `test/workflow-docs-examples.test.ts` |
| Pagination, map lifecycle, schema parse count, builder bounds, definition sealing and child deadlines | `test/repro-workflow-api-hardening.test.ts`, `test/repro-workflow-durability-gaps.test.ts`, `test/repro-workflow-production-safety.test.ts` |
| OpenAI Agents SDK, Claude session seam, Mastra and LangGraph | `test/workflow-agent-sdks.test.ts` using the installed packages |
| Live Claude/Vercel provider calls and real process kill | opt-in scripts under `scripts/agent-sdks/` and `scripts/ai-sdk/`; offline equivalents own the isolated CI gate |
| Historical workflow blog | reuses the same builder forms and scenarios above; no separate pseudo-API |

Short fragments that only inspect an already-tested execution (for example
`exec.rollbackStatus`) are assertions in those suites. Live scripts require
credentials and network and are never presented as part of the isolated,
credential-free sandbox result.

## Performance evidence

`bench/workflow-engine.ts` measures linear, inline-parallel, compensation, and
wait/signal workflows through this public Engine facade. Every sample receives
a fresh process and SQLite state; TCP samples additionally receive a fresh
broker, broker database, queue, and dynamic ports. The runner validates every
persisted terminal execution plus exact lifecycle, step, signal, and
compensation event counts.

On the 2026-07-30 native Ryzen 9 campaign, the tuned single-engine linear
workload measured 2,700 workflows/s Embedded (`concurrency:128`) and 3,187
workflows/s TCP (`concurrency:64`), with 21 measured 1,000-execution processes
per mode. The TCP topology can be faster for no-op nodes because the broker and
Workflow Store use separate processes and SQLite files; this is not evidence
that network transport is cheaper.

`bench/workflow-engine/scale.ts` starts 1/4/8/12 independent engines behind a
common barrier. With 5,000 executions per instance and the TCP protocol safety
limit explicitly raised to one million requests per window, median x12
throughput was 25,873 workflows/s Embedded and 17,496 TCP. TCP was already at
17,407 at x8, so the shared host was saturated.

The default TCP safety cap is operationally visible: 3,000 linear workflows
completed in 749 ms, while 3,500 crossed the default 10,000 requests/client/
60-second window and completed in about 60.16 seconds with `Rate limit
exceeded` on ACK batches. Raising only `RATE_LIMIT_MAX_REQUESTS` restored a
3,855 workflows/s median. Default and tuned results are deliberately reported
separately.

See [Benchmarking and Performance Evidence](./benchmarks.md) for runner controls
and [Native Engineering Benchmark (2026-07-30)](../benchmarks/native-engineering-2026-07-30.md)
for distributions, latency, scale-out resources, causal diagnostics, and
integrity totals.

## Related Docs

- [Client SDK: Queue](./client-queue-sdk.md) and [Client SDK: Worker](./client-worker-sdk.md): the primitives the engine wraps.
- [FlowProducer & Job Dependencies](./flow-producer.md): the other orchestration feature (parent/child job graphs).
- [Simple Mode (Bunqueue all-in-one)](./simple-mode.md): Queue+Worker convenience wrapper.
- [Persistence](./persistence.md) and [Job Lifecycle](./job-lifecycle.md): how the underlying step jobs are stored and processed.
- [Concurrency & Locking](./concurrency-and-locking.md), [Rate Limiting & Concurrency Control](./rate-limiting-and-concurrency.md): worker concurrency model.
- [Webhooks, Events & Job Logs](./webhooks-and-events.md): queue-level events (distinct from workflow events).
- [Benchmarking and Performance Evidence](./benchmarks.md): benchmark contract and maintained runner catalogue.
- [Native MCP Server](./mcp-server.md): opt-in workflow tools (`BUNQUEUE_MCP_WORKFLOW_DB` for SQLite or `BUNQUEUE_MCP_WORKFLOW_POSTGRES_URL` for PostgreSQL) that list and inspect executions and deliver signals through the same transactional signal coordinator.
- [architecture](../architecture.md), [data-model](../data-model.md).

# Workflow Engine (saga orchestration)

> **Category:** Orchestration · **Source:** `src/client/workflow/` (`engine.ts`, `engineBootstrap.ts`, `engineRuntime.ts`, `workflow.ts`, `executor*.ts`, `executionFence.ts`, `cancelExecution.ts`, `waitCompletion.ts`, `sleepNode.ts`, `errors.ts`, `runner*.ts`, `loops.ts`, `forEachRunner.ts`, `mapRunner.ts`, `subWorkflowRunner.ts`, `waitFor.ts`, `workflowDecisions.ts`, `storeBackend*.ts`, `store*.ts`, `postgres*.ts`, `definitionGuard.ts`, `workflowDefinition.ts`, `compensator.ts`, `compensation*.ts`, `compensationClaim.ts`, `unwindPlan.ts`, `rollbackControl.ts`, `clock.ts`)

## Purpose

Multi-step saga orchestration built on a bunqueue `Queue`/`Worker` pair. A `Workflow` DSL
produces an ordered array of typed nodes; `Engine` drives executions one top-level node
per `__wf:steps` job, persists state to local SQLite (`dataPath`) or shared multi-pod
PostgreSQL 17-19 (`postgres` via Bun's native `SQL` driver), and compensates completed or
failed steps in reverse start order when an execution fails or is cancelled.

## Responsibilities & Scope

Owns:

- Typed `Workflow` DSL builder, structural validation, and definition sealing (`workflow.ts`, `workflowDefinition.ts`, `definitionGuard.ts`).
- Per-node scheduling (`executor.ts`), step retry/backoff/timeout/schema validation (`runner.ts`), loops & transforms (`loops.ts`, `forEachRunner.ts`, `mapRunner.ts`), durable timers (`sleepNode.ts`), signal gates (`waitFor.ts`), and sub-workflows (`subWorkflowRunner.ts`).
- Reverse-order saga compensation (`compensator.ts`, `unwindPlan.ts`) and operator controls (`rollbackControl.ts`).
- SQLite (`store*.ts`) and multi-pod PostgreSQL (`postgres*.ts`) durability behind `storeBackend.ts`, crash recovery (`recovery.ts`), and background wait/recovery/retention sweepers.
- 16 typed observability events (`emitter.ts`), deterministic idempotency keys (`identity.ts`), execution deadlines, cancellation, rolling-deploy legacy definitions, health probes, and aggregate stats.

Does NOT own:

- Underlying job queueing, sharding, leasing, or DLQ ([Core Queue Engine](./core-queue-engine.md), [Client SDK: Worker](./client-worker-sdk.md)).
- Parent/child job DAGs ([FlowProducer](./flow-producer.md)).
- Schema validation libraries (accepts any `{ parse(v): T }` object such as Zod/Valibot/ArkType).

## Dependencies & Codec

- Internal: `Queue`/`Worker` on `__wf:steps` (`defaultJobOptions: { removeOnComplete: true, durable: true }`), `ConnectionOptions`, Bun runtime guard (`src/require-bun.ts`), and `clampTimerDelay` ([Shared Timers](./shared-timers.md)).
- Storage: `bun:sqlite` WAL (`WorkflowStore`, sharing `dataPath` with embedded Queue/Worker or client-local in TCP mode) or Bun's native `SQL` driver (`PostgresWorkflowStore`, `bunqueue_workflow_*` tables).
- Codec (`storeCodec.ts`, `storeCodecLegacy.ts`, `storeCodecRefs.ts`): zero-dependency `structuredClone`-compatible MessagePack codec with disjoint `0xd4 0x76 0x01` v1 header encoding `Date`, `Map`, `Set`, `RegExp`, `Error`, `TypedArray`/`ArrayBuffer`/`DataView`, arbitrary `BigInt`, `undefined`, and shared/cyclic graphs identically for SQLite `BLOB` and PostgreSQL `BYTEA`, while decoding pre-existing `msgpackr { structuredClone: true }` records backward-compatibly.

## Public Interface

Exported from `bunqueue/workflow`: `Workflow`, `Engine`, `WorkflowEmitter`,
`NonRetryableError`, `WorkflowLeaseLostError`, `WorkflowDefinitionMismatchError`, and types.

### `Workflow<TInput, TSteps>` builder

- `step(name, handler, options?)`: `retry` (default `3`), `timeout` (default `30_000` ms;
  `0` disables forward bound only), `backoff` (`number | RetryBackoffOptions`), `retryIf`,
  `compensate`, `inputSchema`, `outputSchema`. `NonRetryableError` and `inputSchema`
  failures fail fast on attempt 1.
- `branch(condition)` -> `path(name, builder)` (must follow `branch()`; duplicate path
  names throw).
- `parallel(builder)` (requires >= 1 step; runs via `Promise.allSettled`, throwing
  `AggregateError` on partial failure).
- `subWorkflow(name, inputMapper, { timeout?, pollInterval? })`: defaults 300,000 ms and
  100 ms; result stored under `sub:<name>`; cancelled child fails parent promptly.
- `waitFor(event, { timeout? })`, `sleep(name, durationMs)`, `sleepUntil(name, target)`
  (durable `waiting` park with indexed `wait_deadline_at`, releasing worker slot and PG
  lease; returns `{ sleptMs, wakeAt }`).
- `doUntil(condition, builder, { maxIterations? = 100 })`, `doWhile(...)`,
  `forEach(items, name, handler, { maxIterations? = 1000 })`, `map(name, transform)`.
- `pivot()`: sets `committedAt`; once passed, no prior or subsequent step is compensated.

Builder/registration invariants: `path()`, `parallel()`, `doUntil()`, and `doWhile()`
accept step nodes only (`onlySteps`). Registration rejects duplicate names, reserved
`__*`/`sub:*` prefixes, `<loopStep>:<digits>` collisions, duplicate `waitFor` events,
non-positive integer retry/iteration caps, and invalid/negative durations.

### `Engine` facade

```ts
constructor(opts: EngineOptions = {})
register(workflow: Workflow, options?: RegisterOptions): this  // { legacy: true } for rolling deploys
ready(): Promise<void>                                         // init storage, verify defs, start worker
start(workflowName: string, input?: unknown, options?: StartOptions): Promise<RunHandle>
waitForCompletion(executionId: string, options?: WaitForCompletionOptions): Promise<Execution>
cancel(executionId: string, options?: CancelOptions): Promise<CancelResult>
getExecution(id: string): Execution | null                     // SQLite only (throws on PG)
getExecutionAsync(id: string): Promise<Execution | null>       // SQLite & PG
listExecutions(workflowName?, state?, { limit?, offset? }): Execution[]
listExecutionsAsync(workflowName?, state?, { limit?, offset? }): Promise<Execution[]>
getStats(workflowName?: string): WorkflowEngineStats           // SQLite only
getStatsAsync(workflowName?: string): Promise<WorkflowEngineStats>
getHealth(): Promise<WorkflowEngineHealth>
signal(executionId: string, event: string, payload?: unknown): Promise<void>
recover(): Promise<RecoverResult>
resumeCompensation(executionId: string): Promise<void>         // retry parked compensation-stuck run
abandonCompensation(executionId: string): Promise<void>        // mark remaining steps compensation-skipped & terminate
on/onAny/off/offAny / subscribe(executionId, cb): () => void
cleanup / cleanupAsync / archive / archiveAsync(maxAgeMs, states?): number | Promise<number>
getArchivedCount / getArchivedCountAsync(): number | Promise<number>
close(force = false): Promise<void>
```

- List queries default to 100 rows (bounds 1-1000), ordered `created_at DESC, id DESC`.
- Internal queue jobs (`__wf:steps`, job name `wf:step`, payload `{ executionId, workflowName, nodeIndex }`)
  always use `{ removeOnComplete: true, durable: true }` so `wf:step` commits
  synchronously to WAL before returning (surviving broker `SIGKILL`); failed jobs retain
  default queue policy.
- **16 events (`WorkflowEventType`):** `step:started`, `step:completed`, `step:failed`,
  `step:retry`, `workflow:started`, `workflow:completed`, `workflow:failed`,
  `workflow:cancelled`, `workflow:compensating`, `workflow:waiting`, `signal:received`,
  `signal:timeout`, `compensation:started`, `compensation:completed`,
  `compensation:failed`, `compensation:skipped`.
- **`StepContext`:** `{ input, steps, signals, executionId, signal, idempotencyKey, forwardIdempotencyKey? }`
  (`steps` exposes only completed results; `signal` is a cooperative `AbortSignal`).

## Data Models & Storage Tables

- **`ExecutionState` (7 states):** `running | waiting | completed | failed | cancelled | compensating | compensation-stuck` (`compensation-stuck` is non-terminal).
- **`Execution`:** `{ id, workflowName, state, input, steps, currentNodeIndex, resolvedSteps?, decisions?, definitionHash?, rollbackStatus?, failureReason?, committedAt?, deadlineAt?, idempotencyKey?, cancelled?, signals, parentExecutionId?, createdAt, updatedAt }`.
  `decisions` journals branch, loop, `forEach` items, `sleepUntil`, and child-input
  choices for deterministic replay. `definitionHash` is the SHA-256 of the sealed graph
  and explicit `revision`.
- **`StepRecord`:** `{ status, result?, error?, startedAt?, completedAt?, attempts?, compensatable?, loopItem?, loopIndex?, compensation?, idempotencyKey?, childExecutionId?, occurrence?, wakeAt? }`:
  - `idempotencyKey` (`run:step#occurrence:direction`) is persisted at START before user
    code runs.
  - `loopItem`/`loopIndex` and `doUntil`/`doWhile` `name:N` mirrors are persisted on both
    success and failure (inside guarded post-`catch` storage writes so a store error never
    masks the step error), ensuring failed iterations remain compensatable with item
    context. `unwindSet` compensates indexed `name:N` entries and excludes the bare mirror.
  - `childExecutionId` on `sub:<name>` is written `running` upon child claim and always
    settled `completed` or `failed` when the child terminates so parent unwind never skips
    a failed or stuck child.
  - `compensatable` records whether a step had a `compensate` handler at execution time so
    `unwindSet` and `owesOutcome` agree when a handler is later renamed away.
  - `compensation`: `{ status: 'compensated' | 'compensation-failed' | 'compensation-skipped', at, error? }` (exactly one per eligible step upon terminal exit).
- **Tables:**
  - SQLite (`storeSchema.ts`): `workflow_executions` (14 cols),
    `workflow_executions_archive` (14 cols + `archived_at`), `workflow_schema_migrations`,
    plus 10 table-scoped indexes. Sets `busy_timeout = 5000`, `WAL`, `synchronous = NORMAL`,
    `wal_autocheckpoint = 8000`, `journal_size_limit = 64 MB`, `cache_size = -64000`,
    `temp_store = MEMORY`, `mmap_size = 256 MB`.
  - PostgreSQL (`postgresSchema.ts`): `bunqueue_workflow_executions` (22 cols, PK
    `(namespace, id)`, indexed `parent_execution_id`, `wait_deadline_at`, `lease_*`,
    `needs_rollback`, `idempotency_key`, `definition_hash`),
    `bunqueue_workflow_executions_archive` (16 cols), `bunqueue_workflow_schema_migrations`
    (version 2, `min_compatible_version = 2`), plus 10 partial/composite indexes.

## Control Flow & Pure Core Decisions

1. **Start & advancement:** `start()` mints `wf_` + 16 CSPRNG bytes, persists the row with
   its `definitionHash`, and enqueues node `0` (deleting the row only if `enqueue()` fails
   before publication while `state = 'running' AND current_node_index = 0 AND lease_token IS NULL`).
   Each job runs through `decideAdmission(exec, nodeIndex, inFlight)` (`missing | not-live | stale-cursor | already-in-flight`), executes the node, and calls `advanceAndRelease()` to
   commit `currentNodeIndex + 1` and release the lease before enqueuing the next step.
2. **Transient infrastructure isolation:** after `advanceAndRelease()` commits, transient
   queue enqueue errors (`isTransientWorkflowEnqueueError`) and transient PG store/lease
   errors (`WorkflowStoreTransientError` / `isTransientWorkflowPgError`, unwrapping
   `error.cause` up to depth 4) release the lease best-effort and schedule a re-check rather
   than failing or compensating the workflow (user step errors still fail/compensate
   normally). `waitForCompletion()` rides out transient PG disconnects until `timeoutMs`.
   `PostgresWorkflowStore` falls back to pooler-safe startup parameters (`application_name`
   only) when PgBouncer rejects startup timeout parameters (`08P01`).
3. **Steps, branches, loops, maps, sub-workflows:**
   - Steps persist cumulative attempt counts and cache `inputSchema` parsing per retry
     episode; timeouts abort `ctx.signal` via chunked timers.
   - Completed indexed loop iterations and `map` nodes are memoised and skipped on
     re-entry.
   - Sub-workflows claim `childExecutionId` before polling, anchor timeout deadlines to
     `child.createdAt` (failing immediately if `createdAt` is non-finite), adopt existing
     children on re-entry, and resume owed child compensation before polling.
4. **Signals & `waitFor` (`waitFor.ts`, `storeSignals.ts`, `storeWaitExpiry.ts`, `postgresSignals.ts`):**
   - `signals` is owned exclusively by transactional signal operations (`store.update()`
     never overwrites it).
   - `parkForSignal`, `recordSignal` (first-writer-wins; own-key check so explicit
     `undefined` payload opens the gate; `shouldResume` matches the parked event), and
     `expireWait` execute inside the same `IMMEDIATE` SQLite transaction (or PG
     `SELECT ... FOR UPDATE` transaction), making timeout expiry and concurrent signal
     delivery mutually exclusive (`expired | signalled | moved`).
   - Corrupted non-finite wait start times fail immediately through `expireWait` rather
     than parking behind a `NaN` timer.
   - If resume-job enqueue fails after signal delivery, `restoreSignalWait` (guarded by
     `lease_token IS NULL` on PG) restores `waiting` while retaining the durable signal.
5. **Compensation (`compensator.ts`, `unwindPlan.ts`, `rollbackControl.ts`):**
   - Runs eligible user steps (excluding `__*` bookkeeping) with status `completed` or
     `failed` in reverse start order unless `committedAt` is set.
   - Pure function `decideUnwindAction(wf, name, record, halted, retryFailed?)` enforces a
     strict 4-step precedence: (1) vanish-check (`halt-vanished` if handler missing and
     reversal still owed — checked before settled check); (2) skip `compensated` /
     `compensation-skipped` and retry `compensation-failed` only when `retryFailed` is
     true; (3) halt (`halt-failed`) on unresolved `compensation-failed`; (4) once halted,
     return `stop` leaving remaining steps untouched so resume can reach them.
   - Reversals are always timeout-bounded (`def.timeout > 0 ? def.timeout : 30_000` ms)
     even when forward `timeout: 0`, preventing hung providers from locking compensation
     claims forever.
   - Nested `sub:<name>` steps unwind the child recursively after verifying the child's
     `definitionHash` and waiting for any active child compensation claim. A parked or
     abandoned child parks the parent; `abandonCompensation` is monotonic and terminal.
   - `resumeCompensation` uses the `retryFailed` flag without wiping prior error records.
6. **Recovery (`recovery.ts`):** scans `running`, `waiting`, `compensating`, and unrolled
   `failed` rows; re-enqueues running work, restores parked signal/sleep deadlines at all
   nesting depths, resumes owed compensations, and skips active parent-owned children
   (`parentDrivesChild`). Fails closed on `definitionHash` mismatch unless an older
   revision is registered via `{ legacy: true }`.

## Concurrency, Multi-Pod PostgreSQL & Invariants

- **SQLite mode:** single-engine-per-process (`src/client/manager.ts` rejects conflicting
  explicit `dataPath` values). Uses `nodesInFlight` (`<executionId>:<nodeIndex>`) to drop
  duplicate deliveries and a process-global `compensationClaim.ts` latch for force-close
  handoff. Omitting `dataPath` opens `:memory:`.
- **PostgreSQL multi-pod mode:**
  - **Schema bootstrap & compatibility:** serializes DDL under
    `pg_advisory_xact_lock(hashtextextended(postgresAdvisoryLockName('workflow', 'schema'), 0))`
    (`bunqueue:workflow:6:schema`). Both PG and SQLite validate `min_compatible_version`
    and required columns/indexes, allowing additive `vN+1` schemas while failing closed on
    breaking/drifted schemas.
  - **Failover retry:** single-level jittered `runWorkflowPgFailoverRetry` (up to 4
    attempts) strictly on rollback-certain pre-commit errors (`08001`, `08004`, `25006`,
    `57P03`, `ERR_POSTGRES_CONNECTION_*`); `ping()` runs uncoalesced with no retries and
    checks `NOT pg_is_in_recovery() AND current_setting('transaction_read_only') <> 'on'`
    so standbys report `storageOk: false`.
  - **Node & compensation leases (`postgresLeases.ts`):** acquired via `SELECT ... FOR UPDATE`
    and fenced on `WHERE lease_token = $token` (serialized per lease for `parallel`
    steps). `startLeaseRenewalWithWatchdog` renews every `leaseDurationMs / 3` (retrying
    failed renewals rapidly at 50-500 ms) alongside an independent local `clampTimerDelay`
    watchdog that aborts `ctx.signal` on silent TCP blackholes before another pod can take
    over. Final settlement clears the lease atomically in the same fenced `UPDATE`.
  - **Auto-commit & database clock (`postgresClock.ts`):** single-statement writes use
    `runWorkflowPgStatement` with inline `clock_timestamp()` ms (`isRealClock()`), and
    local watchdogs anchor to `localBefore + leaseDurationMs` for `+/- 60 s` OS clock-skew
    immunity.
  - **Non-overlapping cross-pod `cancel()`:** marks `state = 'cancelled'` while preserving
    an active `node` lease so the remote pod hits `WorkflowLeaseLostError`, then awaits
    `claim.settled` before running compensation.
  - **Background sweepers & maintenance:** `postgresWaitSweeper` (default 1 s, 50 rows via
    `FOR UPDATE SKIP LOCKED`, 5 s re-check backoff), `postgresRecoverySweeper` (default
    5 s, 50 expired/orphan rows past `orphanGraceMs`), and `postgresMaintenance` (1,000-row
    `SKIP LOCKED` batches protecting uncompensated failures and active parent/child
    descendants). `close(false)` drains all in-flight sweeper/retention ticks before
    closing queue and store; `close(true)` aborts `WorkflowExecutionFence` immediately so
    late continuations cannot mutate storage or emit events.

## Configuration

| Option (`EngineOptions`) | Default | Effect |
| --- | --- | --- |
| `embedded` | `undefined` | Run internal `Queue`/`Worker` in-process vs TCP server. |
| `dataPath` | `undefined` | SQLite path (omit -> `:memory:` when `postgres` unset); mutually exclusive with `postgres`. |
| `postgres` | `undefined` | PG URL or `WorkflowPostgresOptions` (`namespace='default'`, `poolSize=10`, `statementTimeoutMs=30_000`, `lockTimeoutMs=10_000`, `idleTransactionTimeoutMs=30_000`, `leaseDurationMs=30_000`, `waitSweepIntervalMs=1_000`, `recoverySweepIntervalMs=5_000`, `orphanGraceMs=min(lease,5_000)`). |
| `connection` | `undefined` | `ConnectionOptions` for TCP step queue. |
| `queueName` / `concurrency` | `__wf:steps` / `5` | Internal step queue name and worker concurrency. |
| `autoStart` | `true` | Set `false` to register workflows and await `engine.ready()` before starting workers/sweepers. |
| `retention` | `undefined` | Periodic `{ intervalMs, maxAgeMs, mode?: 'cleanup' \| 'archive', states? }`. |
| `onEvent` | `undefined` | Catch-all `emitter.onAny` listener (all listeners wrapped in `try/catch`). |

## Determinism, Portability & Verification

- **Injected clock (`clock.ts`):** all timestamps, retry-jitter draws, CSPRNG IDs, and
  timers route through `clock()`. `simulatedClock(seed)` separates ID entropy from jitter
  streams for deterministic seed replay (`test/workflow-dst.test.ts`,
  `test/workflow-properties.test.ts`).
- **Why Bun-only:** `branch()` and `doUntil()` accept arbitrary JS closures and `WorkflowStore`
  uses `bun:sqlite`/Bun `SQL`. Porting to polyglot SDKs requires moving the 15 store
  operations server-side — critically keeping `recordSignal`, `parkForSignal`, and
  `expireWait` atomic in the broker — and landing protocol types, handlers, `protocol.md`,
  and conformance tests together.
- **Agent framework integrations:** zero runtime dependency; each agent turn runs inside a
  `.step()` whose `compensate` reads persisted return values (never closures). Covered by
  `test/workflow-ai-sdk-agent.test.ts` (Vercel AI SDK) and `test/workflow-agent-sdks.test.ts`
  (Claude Agent SDK, OpenAI Agents SDK — pass `new Agent({ model })` rather than global
  `setDefaultModelProvider`, Mastra — `execute` receives validated input directly rather
  than `{ context }`, and LangGraph).
- **Executable docs & performance:** guide examples are verified by
  `test/workflow-docs-examples.test.ts` and `test/repro-workflow-*.test.ts`. Native
  throughput/scale runners live in `bench/workflow-engine.ts` and
  `bench/workflow-engine/scale.ts`; see [Benchmarks](./benchmarks.md) for methodology and
  dated reports.

## Related Docs

- [Client SDK: Queue](./client-queue-sdk.md), [Client SDK: Worker](./client-worker-sdk.md)
- [FlowProducer](./flow-producer.md), [Simple Mode](./simple-mode.md), [Persistence](./persistence.md)
- [Native MCP Server](./mcp-server.md) (`BUNQUEUE_MCP_WORKFLOW_DB` / `BUNQUEUE_MCP_WORKFLOW_POSTGRES_URL`)
- [Architecture](../architecture.md), [Data Model](../data-model.md)

# FlowProducer and Job Dependencies

> **Category:** Orchestration · **Source:** `src/client/{flow,flowOptions,flowPlan,flowNodeBuilder,flowAtomic,flowReader,flowResults,flowJobCoreMethods,flowJobMoveMethods}.ts`, `src/application/operations/{flowPush,pushBatchReconcile,removeUnprocessedChildren,flowValidation,flowTopologyValidation,parentLink}.ts`, `src/application/{flowFailureRecovery,flowChildFailure,flowFailureRepair}.ts`, `src/domain/job/{flowFailureRepair,flowFailureMessage}.ts`, `src/infrastructure/persistence/postgres/{flowFailures,flowFailurePropagation,flowFailureRepair,flowFailureRepairEdges,flowFailureMaintenance}.ts`

## Purpose & Contract

`FlowProducer` creates multi-queue dependency graphs atomically via `PUSHF`. The BullMQ-compatible `add`/`addBulk` shape is children-first (leaves run immediately while parents wait in `waiting-children`); legacy `addChain`, `addBulkThen`, and parent-first `addTree` compile into the same atomic batch primitive while keeping their documented ordering.

**Atomicity contract:**
- `add`, `addBulk`, `addChain`, `addBulkThen`, and `addTree` commit the entire graph or nothing; no worker can observe a leaf before every node and edge exists.
- SQLite commits the graph before RAM publication; PostgreSQL commits jobs, edges, and events in one database transaction; memory-only mode publishes atomically under locks.
- Returned `JobNode` instances are built from committed broker snapshots (never synthetic defaults) after verifying exact cardinality and ID equality.
- Any ID owned by live or retained state (job/DLQ row, completion/timeout tombstone, retained result, or unresolved dependency) rejects the entire request without rewriting existing topology.
- Target queues are reference-counted before registration and lock waits (released in `finally`) so empty-queue cleanup cannot drop an earlier queue during flow admission.

Standalone `Queue.add()` / `Queue.addBulk()` also accept `parent: { id, queue }` to link children to an existing pending **or active** parent atomically (cross-queue and concurrent sibling links supported; missing or terminal parents reject). Active parents stay in `active` state with their lease intact until the processor calls `job.moveToWaitingChildren(token, opts?)`, which atomically transitions the parent into `waitingDeps` (or returns `false` if all attached children already completed, keeping the parent active).

## Public API

```typescript
new FlowProducer(options?)
add<T>(flow: FlowJob<T>, options?: FlowOpts): Promise<JobNode<T>>
addBulk<T>(flows: FlowJob<T>[]): Promise<JobNode<T>[]>
getFlow<T>(options: GetFlowOpts): Promise<JobNode<T> | null>
addChain<T>(steps: FlowStep<T>[]): Promise<{ jobIds: string[] }>
addBulkThen<T>(parallel: FlowStep<T>[], final: FlowStep<T>): Promise<{ parallelIds: string[]; finalId: string }>
addTree<T>(root: FlowStep<T>): Promise<{ jobIds: string[] }>
getParentResult<R>(id: string): R | undefined | Promise<R | undefined>
getParentResults<R>(ids: string[]): Map<string, R> | Promise<Map<string, R>>
waitUntilReady(): Promise<void>; opts: FlowProducerOptions; closing: Promise<void> | null; close(): Promise<void>; disconnect(): Promise<void>
```

- `getParentResult` / `getParentResults` are authoritative in both modes (sync in embedded, Promise in TCP; portable callers should `await`). `getParentResults` preserves input order and falsy values (`0`, `false`, `''`, `null`), omitting missing IDs; a single missing ID returns `undefined` (distinct from persisted `null`).
- `close()` / `disconnect()` memoize one shutdown promise (exposed via `closing`), release a shared pool reference at most once, and propagate rejection consistently to concurrent callers.
- Queue/Job introspection surface: `getDependencies`, `getJobDependencies`, `getJobDependenciesCount`, `getWaitingChildren`, `getWaitingChildrenCount`, `moveJobToWaitingChildren`. Dependency keys use `queueName:jobId` (actual child queue), sorted before pagination; missing parents return empty collections and zero counts.

## Creation Pipeline

### 1. Client Planning (`flowPlan.ts`, `flowOptions.ts`, `flowNodeBuilder.ts`)

`planFlows` walks all roots before any I/O:
- Applies `FlowProducerOptions` (`prefix`/`prefixKey`, `dataPath`, `defaultJobOptions` merged below `FlowOpts.queuesOptions` and `node.opts`, rejecting `jobId` in `defaultJobOptions` and `queuesOptions`).
- Preallocates every node ID (no placeholder parent IDs) and allows root-node `deduplication` (without `replace: true` or `keepLastIfActive: true`) and `debounce` while rejecting `deduplication`/`debounce` on child nodes.
- Stores `name` separately from payload and injects engine-owned `__parentId`, `__parentQueue`, and `__childrenIds` (plus legacy `__flowParentId` for chain/tree planners) with symmetric `parentId`/`childrenIds` and `dependsOn` edges.
- Rejects cycles, shared node objects, duplicate IDs, caller keys starting with `__`, depth > 100 edges below root (root = depth 0), > 10,000 jobs, empty/`jobId` containing `:`, and unsupported atomic-flow options (`repeat`, child deduplication/debounce, root `deduplication.replace: true` or `deduplication.keepLastIfActive: true`, explicit `opts.parent`). Maps and validates group `id`, `priority`, and `maxSize`.

### 2. Broker Validation (`flowValidation.ts`, `flowTopologyValidation.ts`)

Re-validates wire payloads independently in linear time (ID map): strict types, shared `validateJobOptions` rules ([Job Options Validation](./job-options-validation.md); object `backoff` without `delay` defaults to 1000 ms, `maxDelay` in `0..86_400_000` ms), JSON string length limits (`10 MiB` chars per job, `64 MiB` chars per graph), unique IDs, no duplicate edges or cycles, symmetric back-references, root-only non-replacing deduplication, and mutually exclusive failure policies.

### 3. Atomic Commit

- **Memory / SQLite (`flowPush.ts`):** acquires `customIdLock` (if any custom ID exists) then all touched `shardLocks` in ascending order; checks root `uniqueKey` deduplication before inserting any children (suppressing the whole graph with 0 duplicate children inserted, honoring `extend` TTL, broadcasting `duplicated`/`deduplicated`, and returning the existing root snapshot); rechecks in-memory and SQLite ownership (including DLQ); commits `insertFlowJobsBatch(jobs)` (clearing stale `flow_failures` for reused IDs) in one immediate transaction before publishing to `waitingDeps`, heaps, counters, unique keys, reverse indexes, `jobIndex`, and `customIdMap` (no `await` inside publication). Emits post-commit `pushed` events via one ordered `broadcastBatch` call after lock release.
- **PostgreSQL (`PostgresQueueStore.insertFlow`):** runs one retried transaction locking queue, dependency-completion, parent, and admission-key domains in canonical order, checking root `uniqueKey` deduplication before inserting any children, retiring conflicting completions, and committing jobs, edges, unique keys, and events together. Post-commit refreshes only affected job IDs via `refreshJobs()` (no full queue reload).
- **Legacy `UpdateParent` compatibility:** if the parent already declares the child in `childrenIds`, only replaces the child's legacy `pending` marker (accepting queued, active, completed, DLQ, or `removeOnComplete`-proof children, re-keying pending `flow_failures` atomically, and applying already-failed child policies idempotently). Adding a new edge requires a queued parent.

## Dependency Lifecycle

Parents with unresolved `dependsOn` live in `shard.waitingDeps` and the reverse dependency index (not counted as runnable). On child completion, the broker locates consumers via the reverse index, verifies readiness under the parent shard write lock, checkpoints the promoted state in SQLite before unregistering edges, and moves the parent into the run queue exactly once.

- **Completion proofs & pinning:** in memory-only mode, evicted completed IDs stay pinned while a parent waits. On SQLite, `removeOnComplete` atomically writes a payload-free `dependency_completions` row (`pinned` while referenced by any `waitingDeps` parent, else bounded by `maxCompletedJobs` FIFO). Re-parking a promoted parent via new child attachment re-pins already-completed sibling proofs atomically. `pushJobBatch` reconciles forward dependencies on custom IDs retired later in the same batch (`pushBatchReconcile.ts`).
- **Recovery:** treats `jobs.state='completed'` and loaded completion proofs (never `job_results` alone) as completion evidence, reconstructs reverse edges before pruning unreferenced proofs, and respects already-checkpointed `waiting`/`prioritized`/`delayed` or explicit `waiting-children` states without regressing them.
- **Protected results:** `DependencyResultTracker` keeps completed child results in RAM while a live parent can read them, releasing them when the consumer completes, fails, is removed, or detaches (`removeOnComplete` keeps no durable result on disk).
- **Detaching & cleanup:** `removeChildDependency()` atomically updates both sides, reverse indexes, protected results, and SQLite, promoting the parent if the last edge cleared. `removeUnprocessedChildren()` locks affected shards, detaches pending children still depended on by external live consumers instead of deleting them, atomically deletes unprotected pending children + `flow_failures`, and promotes the parent when all remaining edges resolve.

## Failure policies and recovery

At most one policy may be enabled on a child:

| Option | Terminal child effect |
| --- | --- |
| `failParentOnFailure` | Move parent to failed/DLQ (`Child job <id> failed: <error>`) |
| `removeDependencyOnFailure` | Remove failed edge and promote parent if remaining prerequisites are complete |
| `ignoreDependencyOnFailure` | Remove edge and record error for `getIgnoredChildrenFailures` |
| `continueParentOnFailure` | Release all remaining dependencies and record error for `getFailedChildrenValues` |

All four flags are persisted in `jobs`. Every terminal child failure path — worker `FAIL`, lock expiry (`lockManager.ts`), stall detection / orphan recovery (`stallDetection.ts`), and startup active-job recovery (`background/recovery/active.ts`) — commits the `flow_failures` outbox row in the same transaction as its DLQ move, then applies the policy after lock release.

- **Multi-level propagation:** a parent moved to DLQ by `failParentOnFailure` has failed terminally itself, so its own policy propagates up the tree iteratively (with a visited set, stopping at any non-queued parent). Under concurrent sibling failures, only the call that transitions the queued parent under its shard lock emits `failed`/`flow:failed` and continues climbing.
- **PostgreSQL propagation:** commits level 1 in the terminal transaction and writes the parent's pending `bunqueue_flow_failures` row when it carries a policy; `flowFailurePropagation.ts` applies subsequent levels in separate transactions in canonical lock order (replays are idempotent no-ops; any broker's lease-recovery sweep finishes levels after a crash). `getIgnoredChildrenFailures()` / `getFailedChildrenValues()` ignore records whose edge still exists.
- **Outbox hygiene:** startup runs `recoverFlowFailures` (worklist replay) before workers start; records for missing or already-terminal parents are deleted (preserving `'pending'` placeholders for legacy `backpatchFlowChild`). `ignore`/`continue` records persist while the parent is live and clear when it completes, fails, is removed, retried, or obliterated.

### Startup repair of parents stuck by older versions

Pure rule `missingFlowFailureRecord` (`src/domain/job/flowFailureRepair.ts`, shared by SQLite and PostgreSQL): identifies a `waiting-children` parent whose edge targets a child in the DLQ still linked via `parentId` with no `flow_failures` record, returning the missing record unless:
- the child has no failure policy;
- the DLQ reason is missing or `unknown` without the `Child job ` prefix (excludes `discardJob` and corrupt-`depends_on` quarantine while including child-failed parents);
- the parent did not stay waiting since the child's failure (`stayedWaitingSince`: last timeline entry before failure was `active`, any transition at/after failure is not `waiting-children`, or `lastHeartbeat >= failureAt`; equal timestamps are never repaired). Known boundary: a full 20-entry timeline can obscure prior `active`/retry entries unless `lastHeartbeat` caught the retry.

SQLite (`application/flowFailureRepair.ts`) runs once at the start of `recoverFlowFailures`, inserts missing rows with `ON CONFLICT DO NOTHING` in one transaction, logs the count and up to 20 pairs, and feeds them into the normal worklist replay (throwing aborts startup). PostgreSQL (`postgres/flowFailureRepair.ts`, `flowFailureMaintenance.ts`) runs one sliced pass per broker process (see [PostgreSQL Multi-Broker](./postgres-multibroker.md)). Children removed via `removeOnFail` or purged from DLQ cannot be repaired.

## Reading Flows & Returned Jobs

`getFlow({ id, queueName, depth, maxChildren })` returns `null` for missing root or queue mismatch; validates non-negative integer (or `Infinity`) bounds (`maxChildren: 0` omits children); and fails explicitly on cycles, malformed `childrenIds`, broken parent back-pointers, missing children, or non-not-found TCP errors.

- `updateData(userData)` on flow jobs preserves broker-owned `__*` topology metadata atomically and rejects caller keys starting with `__` (ordinary non-flow jobs may still use custom `__*` keys).
- TCP and embedded flow `Job` mutations follow unified error semantics: `extendLock` returns `0` on missing lease; `remove()` resolves on removed/not-found (checking `GetState` on legacy `Job not found or cannot be cancelled` replies) and rejects on refused states; `promote`, `updateProgress`, `changePriority`, and `changeDelay` resolve without change when out of mutable state; `changeDelay`/`moveToDelayed`/`extendLock` validate arguments first; `discard()` is synchronous fire-and-forget.

## Persistence & Wire Summary

- Wire command: `PUSHF` with `AtomicFlowBatchInput` (`{ id, queue, input }[]`), returning `DataResponse<AtomicFlowBatchResult>`.
- SQLite tables/columns: `jobs.{parent_id, children_ids, depends_on, fail_parent_on_failure, remove_dependency_on_failure, ignore_dependency_on_failure, continue_parent_on_failure}`, `flow_failures`, and `dependency_completions`.
- PostgreSQL tables: `bunqueue_jobs`, `bunqueue_dependencies`, `bunqueue_completions`, `bunqueue_flow_failures`, `bunqueue_events`.

See [Data Model](../data-model.md), [Persistence](./persistence.md), [TCP Protocol](./tcp-protocol.md), [Job Lifecycle](./job-lifecycle.md), [Concurrency & Locking](./concurrency-and-locking.md), [Model-Based Testing](./model-based-testing.md), and [Workflow Engine](./workflow-engine.md).

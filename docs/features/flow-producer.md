# FlowProducer and Job Dependencies

> **Category:** Orchestration · **Primary sources:** `src/client/flow.ts`,
> `src/client/flowPlan.ts`, `src/client/flowAtomic.ts`,
> `src/application/operations/flowPush.ts`,
> `src/application/operations/pushBatchReconcile.ts`,
> `src/application/operations/removeUnprocessedChildren.ts`,
> `src/application/operations/flowValidation.ts`,
> `src/application/operations/flowTopologyValidation.ts`,
> `src/client/flowReader.ts`,
> `src/client/flowResults.ts`,
> `src/application/flowFailureRecovery.ts`,
> `src/application/flowChildFailure.ts`,
> `src/application/flowFailureRepair.ts`,
> `src/domain/job/flowFailureRepair.ts`,
> `src/infrastructure/persistence/postgres/flowFailureRepair.ts`,
> `src/infrastructure/persistence/postgres/flowFailureRepairEdges.ts`,
> `src/infrastructure/persistence/postgres/flowFailureMaintenance.ts`

## Purpose and contract

`FlowProducer` creates dependency graphs spanning one or more queues. The
BullMQ-compatible `add` shape is children-first: every leaf can run immediately,
while each parent remains in `waiting-children` until its children finish.
Legacy `addChain`, `addBulkThen`, and parent-first `addTree` use the same broker
primitive but retain their documented ordering.

The Bun client has a strong creation contract:

- `add`, `addBulk`, `addChain`, `addBulkThen`, and `addTree` commit one complete
  graph or commit nothing;
- no worker can observe a leaf before every node and edge exists;
- when SQLite is configured, the graph is committed there before it is
  published in memory; PostgreSQL commits the graph and ownership rows in one
  database transaction; a manager without either backend is intentionally
  memory-only;
- returned `Job` objects are built from the committed broker snapshots, not
  synthetic defaults;
- an ID owned by live or retained state in the selected backend (including a
  job/DLQ row, completion or timeout tombstone, retained result, or unresolved
  dependency) rejects the complete request. Existing topology is never rewritten
  implicitly.

This is implemented by the `PUSHF` command. The Bun client and all four official
external SDKs plan the complete graph locally and submit that single command.
After whole-graph validation, the broker reference-counts every unique target
queue before registering any of them or awaiting the flow locks. Cleanup cannot
drop an earlier flow queue while a `queue:created` callback runs for a later
queue, and all counts are released in `finally` on commit or failure.
`UpdateParent` remains protocol-compatible for previously published clients
that composed flows from multiple `PUSH` calls, but it cannot turn those
already-observable calls into an atomic batch retroactively.

Standalone `Queue.add()` and `Queue.addBulk()` also accept `parent: { id,
queue }` for linking children to an existing pending parent. This uses the same
dependency representation and atomic backend update as FlowProducer. The
memory/SQLite manager locks both shards and commits SQLite before publication;
PostgreSQL locks authoritative parent/dependency rows and commits the link in
the database. Both append the child to `childrenIds`/`dependsOn` and park the
parent in `waiting-children`. Cross-queue and concurrent sibling links are
supported. Parents that are missing or no longer pending are rejected; use
`FlowProducer` when all graph nodes are new.

## Public API

```typescript
new FlowProducer(options?)

add<T>(flow: FlowJob<T>, options?: FlowOpts): Promise<JobNode<T>>
addBulk<T>(flows: FlowJob<T>[]): Promise<JobNode<T>[]>
getFlow<T>(options: GetFlowOpts): Promise<JobNode<T> | null>

addChain<T>(steps: FlowStep<T>[]): Promise<{ jobIds: string[] }>
addBulkThen<T>(parallel: FlowStep<T>[], final: FlowStep<T>):
  Promise<{ parallelIds: string[]; finalId: string }>
addTree<T>(root: FlowStep<T>): Promise<{ jobIds: string[] }>

getParentResult<R>(id: string): R | undefined | Promise<R | undefined>
getParentResults<R>(ids: string[]): Map<string, R> | Promise<Map<string, R>>
waitUntilReady(): Promise<void>
closing: Promise<void> | null
close(): Promise<void>
disconnect(): Promise<void>
```

`getParentResult` and `getParentResults` are authoritative in both runtimes.
They remain synchronous in embedded mode for backwards compatibility and return
a Promise in TCP mode; portable code should always `await` them. The multi-read
preserves input order and all completed values, including `0`, `false`, `''`,
and persisted `null`, while omitting IDs that have no result. A single missing
ID resolves to `undefined`, which remains distinct from persisted `null`.
`FlowProducer` extends `EventEmitter`; queue lifecycle events still originate
from the broker rather than from this object.
`closing` is `null` while the producer is live. The first `close()` or
`disconnect()` call installs and returns the one shutdown promise; every later
call returns that same promise, including when connection teardown rejects.

The ordinary `Queue` and returned `Job` surfaces expose graph introspection in
both runtimes:

```typescript
queue.getDependencies(parentId, type?, start?, end?)
queue.getJobDependencies(parentId, opts?)
queue.getJobDependenciesCount(parentId, opts?)
queue.getWaitingChildren(start?, end?)
queue.getWaitingChildrenCount()
queue.moveJobToWaitingChildren(id, token?, opts?)
```

Dependency keys use the actual child queue, are sorted before pagination, and
separate completed/failed children from unresolved children. The TCP transition
uses `MoveToWaitingChildren`; reads reuse authoritative job/result commands.
A dependency query for a missing parent returns empty processed/unprocessed
collections (and zero counts) in both embedded and TCP modes.

## Creation pipeline

### 1. Client planning

`planFlows` walks all roots before contacting the broker. It:

- preallocates the real ID of every node, eliminating placeholder parent IDs;
- rejects `jobId` in `FlowOpts.queuesOptions` because queue defaults cannot
  assign a per-job identity, then merges the remaining queue defaults below
  node-specific options;
- stores `name` separately from user data and injects `__parentId`,
  `__parentQueue`, and `__childrenIds` where the graph owns those links;
- emits symmetric `parentId`/`childrenIds` and `dependsOn` edges;
- rejects cycles, shared node objects, duplicate IDs, reserved `__*` data keys, a
  depth greater than 100 edges below a root (the root is depth 0), or more than
  10,000 jobs;
- validates the legacy planners to the same bounds; nested `children` are
  accepted by `addTree`, not silently ignored by flat chain/fan-in methods.

The legacy planners compile their ordering into the same
`AtomicFlowBatchInput`. `addChain` records predecessor dependencies;
`addBulkThen` records every parallel job as a child/dependency of the final
job; `addTree` records parent-first dependencies. Every non-root chain/tree
step carries both the legacy `__flowParentId` and the exact
BullMQ-compatible `__parentId` / `__parentQueue`; roots keep the historical
`__flowParentId: null`. Cross-queue parent metadata names the predecessor's
actual queue.

Atomic flows intentionally reject `repeat`, deduplication, debounce, and an
explicit `opts.parent`. Those options require independent ownership/lifetime
semantics and cannot be made part of this graph transaction. `jobId` is allowed,
but it must be non-empty and cannot contain `:`. Group `id`, `priority`, and
`maxSize` are mapped into every planned node and validated before the graph is
admitted, so an invalid or full group rejects the complete flow.

### 2. Broker validation

`validateAtomicFlowBatch` validates the wire payload again. Client validation is
not trusted. It checks:

- strict runtime types for queue names, string IDs, link arrays, booleans, tags,
  internal metadata, and JSON-serializable payloads;
- numeric option rules through the shared `validateJobOptions`, the same
  validator as `PUSH`, `PUSHB` and embedded `Queue.add`, with messages that name the
  FlowProducer option (see [Job Options Validation](./job-options-validation.md)):
  for example `attempts must be a number` and `timestamp` within ±4.32e15; values
  2.9.10's embedded add ran (`attempts: 0` or `-1`, a 25 h timeout, priority 2,097,152) are
  admitted, and an object-form `backoff` without `delay` uses the 1000 ms default
  base (`{ type: 'fixed' }` used to be admitted and then fail the SQLite commit on
  `NOT NULL`); `backoff.delay` must be a finite number `>= 0` and `backoff.maxDelay`
  `0..86_400_000` ms. Unsupported repeat, deduplication and debounce inputs are
  rejected before the rules;
- a JSON string length bound of 10 × 1024 × 1024 characters per job and
  64 × 1024 × 1024 characters across the graph (not byte counts);
- unique IDs, dependencies, children, and parent/metadata back-references;
- duplicate edges and graph cycles;
- mutually exclusive failure policies;
- unsupported repeat/deduplication/debounce inputs.

Validation builds an ID map, so edge validation is linear in nodes plus edges
rather than repeatedly scanning a 10,000-job batch.

### 3. Atomic commit

#### Memory and SQLite

`pushFlowBatch` executes under:

1. the global custom-ID write lock when any node has a custom ID;
2. every affected queue-shard write lock in ascending shard order.

After acquiring locks it rechecks in-memory ownership/tombstones and, when
configured, SQLite ownership including DLQ rows. It then materializes every
`Job` and derives its initial state. With storage enabled,
`insertFlowJobsBatch(jobs)` commits every row and clears any stale
`flow_failures` rows for reused IDs in one immediate transaction
before `insertPreparedJobToShard` (`src/application/operations/pushInsert.ts:77`,
called from `flowPush.ts:55`) publishes any node to `waitingDeps`, the
delayed/prioritized heap, counters, reverse dependency indexes, `jobIndex`, or
`customIdMap`. Without a `dataPath`, the same locked publication is atomic in
memory but is not durable across process loss.

Workers require the same shard locks, so the first runnable leaf can only become
visible after the whole graph is present. Notifications, events, throughput,
and latency metrics run after lock release. There is no `await` inside the
synchronous publication section.

The post-commit `pushed` events use one ordered `broadcastBatch` call for the
whole graph. Durable SQLite telemetry can therefore commit the event journal in
one transaction, while ordinary subscribers and webhooks still receive one
event per job in graph order. Contexts without the optional batch hook retain
the scalar one-event-at-a-time fallback.

The server returns the committed job snapshots. The client verifies cardinality
and exact ID equality before constructing `JobNode` objects.

#### PostgreSQL

`PostgresQueueManager.pushFlow()` validates the same batch, then
`PostgresQueueStore.insertFlow()` runs one retried transaction. It locks queue,
dependency-completion, parent, and admission-key domains in canonical order;
retires conflicting completion generations; validates every referenced
dependency; and commits jobs, edges, queue registration, and durable events
together. Workers claim only committed rows with `SKIP LOCKED`. After commit,
the accepting broker refreshes only the affected job IDs per touched queue (plus
any external `parentId`s) via `refreshJobs()` instead of reloading full queue
projections, avoiding O(N²) read-model scans on large queues
(`test/repro-postgres-pushflow-no-full-queue-reload.test.ts`). The base shard
locks and SQLite write buffer are not used.

### 4. Legacy `UpdateParent`

`UpdateParent` remains for older SDKs and distinguishes two operations:

- if the parent already declares the child in `childrenIds`, the command only
  replaces the child's legacy `pending` marker. The parent may already be
  active or terminal; its state, run time, heap/index membership, counters, and
  dependency topology are not changed;
- adding a genuinely new edge is allowed only while the parent is still queued
  and uses the original two-sided topology update.

The compatibility back-patch accepts a declared child that is queued, active,
completed, or in the DLQ. A `removeOnComplete` child can also be acknowledged
through its retained completion proof, including if it disappears between
the initial lookup and lock acquisition. SQLite updates the child row or
serialized DLQ snapshot and re-keys any pending `flow_failures` outbox record
in the same transaction. A crash after that commit therefore replays the
failure against the real parent. Self-links, conflicting ownership, missing
undeclared nodes, and new topology on a non-queued parent still fail.

PostgreSQL applies the same compatibility contract through
`PostgresQueueStore.updateParent()`: it locks the authoritative child, parent,
dependency, and failure rows and commits the back-patch plus durable event in
the database before either projection is refreshed.

All affected shard and processing locks are acquired in deterministic order,
storage commits before in-memory mutation, and no `await` occurs inside the
synchronous mutation section. A child that already failed has its selected
failure policy and original DLQ error applied idempotently after the durable
parent-id back-patch; recovery exposes the same failure value as the live path.

It is a compatibility path, not the path used by the Bun `FlowProducer`.

## Dependency lifecycle

A parent with unresolved `dependsOn` entries is placed in the shard's
`waitingDeps` map and reverse dependency index. It is not counted as runnable.
On child completion, dependency processing:

1. finds consumers through the reverse index;
2. checks readiness under the parent shard write lock;
3. unregisters resolved edges;
4. moves the parent to the correct waiting/prioritized queue exactly once;
5. appends the transition once and synchronously persists the resolved parent
   state before notifying workers.

In memory-only mode, eviction of an ordinary completed job keeps its ID and
source queue while an admitted parent still waits on that prerequisite. The
last waiting parent releases the ID on promotion, cancellation, or removal.
These IDs occupy no slots in the FIFO for jobs removed on completion. With
SQLite, the completed job row supplies the same evidence even after cache
eviction or restart. PUSH, PUSHB, and the promotion check look up cold
prerequisites by ID. A completion notification triggers a fresh check of the
current generation, so retrying a prerequisite before promotion keeps its
parent blocked until the retried job completes.

For `removeOnComplete`, SQLite atomically replaces the deleted child row with a
payload-free `dependency_completions` record. The same transaction cannot
observe a deleted job without its completion proof. Unreferenced records follow
the `maxCompletedJobs` FIFO window. A record is `pinned` while any accepted
`waitingDeps` parent references it, including when that parent was added after
the child completed. Parent promotion checkpoints SQLite before unregistering
edges; only the final edge release unpins and re-applies FIFO pruning.
When a previously promoted parent re-enters `waiting-children` because a new
child is attached (`acceptParentedJob` or `updateJobParent`), already-completed
sibling dependencies are re-pinned atomically in SQLite (`completionPins`) and
RAM so LRU eviction cannot wedge the parent before the new child completes.
`pushJobBatch` also reconciles forward dependencies on custom IDs retired and
reused later in the same batch (`reconcileRetiredBatchDeps` in
`pushBatchReconcile.ts`), moving prematurely ready consumers into `waitingDeps`
and updating SQLite/pins before publication.
`removeUnprocessedChildren` (`removeUnprocessedChildrenOp` in
`removeUnprocessedChildren.ts`) locks all affected queue and processing shards,
protects pending children still depended on by external live consumers by
detaching them instead of deleting, removes unprotected pending children and
their `flow_failures` rows atomically (`commitRemoveUnprocessedChildren`), and
promotes a `waiting-children` parent once all remaining dependencies resolve.
Source-queue obliteration deletes the proof, while parent-queue obliteration
releases its ownership. Records intentionally expose no Job, state, result, or
completed count. A result remains protected only in memory while a live
consumer needs it; `removeOnComplete` does not acquire a new durable-result
contract.

Recovery treats `jobs.state='completed'` and all loaded completion records as
completion evidence. It reconstructs waiting reverse edges before reconciling
pins and pruning the unreferenced FIFO, so a lower restart cap cannot erase a
proof still needed by an accepted parent. A `job_results` row alone is not
evidence: it may be the first half of an interrupted legacy ACK while the job
row is still `active`.
Once a parent has been checkpointed as `waiting`, `prioritized`, or `delayed`,
that persisted ready state is authoritative on later restarts. Expiring the
bounded child proof therefore cannot regress an already-promoted parent to
`waiting-children`, and recovery does not rewrite it either: only a promotion
decided by the current recovery is checkpointed. Once promoted, a parent is an
ordinary job, so a stalled parent is recovered and persisted like any other job
(`jobs.state='waiting'` with the retry backoff in `run_at`). Reusing a normal Queue custom ID first invalidates the old
proof; reuse is rejected while an old dependency consumer is still unresolved.

An explicit `moveToWaitingChildren` transition is persisted as
`state='waiting-children'` with its active markers cleared. Recovery recognizes
that state as intentionally parked even when it has no unresolved dependency
edge; it does not enqueue the job as runnable after restart.

`DependencyResultTracker` protects completed child results while a live parent
may still read them. The ordinary result LRU remains bounded; protected results
are released when the consumer finishes, fails, is removed, or loses the edge.

## Failure policies and recovery

Exactly one of these child options may be enabled:

| Option | Terminal child effect |
| --- | --- |
| `failParentOnFailure` | Move the parent to failed/DLQ |
| `removeDependencyOnFailure` | Remove the failed edge and continue when ready |
| `ignoreDependencyOnFailure` | Remove the edge and expose the error through `getIgnoredChildrenFailures` |
| `continueParentOnFailure` | Release all remaining dependencies and expose the error through `getFailedChildrenValues` |

After removing a failed edge, promotion rechecks the current parent and
its remaining prerequisites under its shard lock. A sibling retried before
promotion keeps the parent in `waiting-children` until that sibling completes.
SQLite records the ready state on both live promotion and failure-policy replay.
A sibling retried after that checkpoint cannot block an already runnable parent
on a later restart.

All four flags are columns in `jobs` and survive active-job recovery. A terminal
child failure and its `flow_failures` outbox record are committed together.
The policy applies to every terminal child failure, not only a worker FAIL: a
child that exhausts its attempts (or `maxStalls`) through an expired lock
(`lockManager.ts`), stall detection or cleanup's orphan recovery
(`stallDetection.ts`), or startup recovery of work active at a crash
(`background/recovery/active.ts`) builds the same record
(`flowChildFailure.ts` `flowFailureRecord`) and commits it with its DLQ move
(`persistRecoveryDlqMove` → `commitFailedJob`). The runtime sweeps then apply
the policy to the parent in memory (`applyRecoveredChildFailurePolicy`, the
same `onChildTerminalFailure`/`onChildDependencyOption` callbacks as FAIL)
after releasing their shard and processing locks, and emit the child-level
`flow:failed` dashboard event; a policy that throws is logged and left to the
durable record. Startup recovery writes the record before the replay below
runs, so the replay applies it. Children without a parent or without a policy
keep the plain `saveDlqEntry` + `deleteJob` writes and emit no flow event.

A parent that `failParentOnFailure` moves to the DLQ (`moveParentToFailed` in
`queue-manager/flow-failures.ts`, message `Child job <id> failed: <error>`)
has failed terminally itself, so its own policy toward its parent applies in
turn, up the tree (BullMQ semantics). Each step (`failParentForChild`) builds
the parent's `flowFailureRecord` with that message and commits it with the
parent's DLQ move (`persistRecoveryDlqMove`); after the shard lock is
released, a `fail` record fails the next parent and the other modes run
`onChildDependencyOption` on it. The climb is an iterative loop with a visited
set, and it stops at a parent that is no longer queued, so a cycle or a deep
chain cannot recurse. A failed parent without a policy or without a parent
keeps the previous writes (`saveDlqEntry` + `deleteJob`) and events, and its
own parent keeps waiting. A failed parent that carries a policy also emits the
child-level `flow:failed` event toward its own parent, as a worker FAIL does,
so a `fail` chain reports each pair once at child level and once when the next
parent is failed. Only the call that actually moves a parent reports it:
when several siblings fail it at once, each step re-checks inside the shard
lock that the parent is still queued, and a step that finds it already moved
returns without the parent's `failed` event, its parent-level `flow:failed`
event, its in-memory cleanup or any further propagation, so subscribers,
webhooks and completion waiters see one failure with the winning child's
reason. The same rule holds for a child linked to a parent
after it already failed (`updateJobParent`). The startup replay
(`flowFailureRecovery.ts`) is a worklist: a parent it fails appends its own
committed record, which the same pass applies to the next parent, so a crash
between two levels leaves a durable record that the next start finishes.
PostgreSQL mode applies the same rule across brokers. `applyPostgresFlowFailure`
(`postgres/flowFailures.ts`) still applies the first level in the terminal
transaction (worker FAIL, lease expiry, late link). When it fails a parent that
carries a policy and has a parent, it also commits that parent's own record in
`bunqueue_flow_failures` (parent = the next parent, child = the failed parent,
mode = its policy, error = `Child job <id> failed: <error>`). A record is
pending while the next parent's dependency edge on that child exists.
`postgres/flowFailurePropagation.ts` applies each next level after the commit,
in its own transaction and in the order of a terminal child failure (child's
dependency-completion lock, next parent's flow lock, child row, parent row), so
no transaction takes a higher level's lock while it holds a lower level's
locks. Applying a record removes the edge (or fails the parent), so every
replay is a no-op: two brokers applying the same record serialize on the
child's dependency-completion lock and the second finds nothing to do. A crash
between two levels leaves the pending record, which the recovery sweep of any
broker (at startup and every lease-recovery tick) finishes.
`getIgnoredChildrenFailures()` / `getFailedChildrenValues()` skip a record
whose edge still exists, so a pending `ignore`/`continue` record is reported
only after it is applied.
The record is written only while that edge exists; a record that loses a race
to a sibling that failed or released the next parent first (edge gone, parent
`failed`, `completed` or missing) is dropped, so a failed or completed parent
never reports a phantom ignored or continued failure. A sibling that commits between two levels wins, unlike the
in-process SQLite loop; the ordering, sweep paging and mixed-version behavior
are described in [PostgreSQL multi-broker](./postgres-multibroker.md).

Startup calls `recoverFlowFailures` before workers start, then idempotently
fails, promotes, or detaches the parent. Outbox records whose parent is missing
or already terminal are deleted during both live failure handling and startup
replay (while preserving the legacy `'pending'` pre-link placeholder for
`backpatchFlowChild`) so stale records cannot affect a later generation reusing
that parent ID. `ignore` and `continue` records remain
available while the parent is live and are removed when that parent completes,
fails, is removed, retried, or obliterated.

### Startup repair of parents stuck by older versions

Before the two fixes above, a child exhausted by startup recovery, lock expiry
or stall detection, and a parent failed by its child's `failParentOnFailure`,
reached the DLQ without its outbox record, so the parent kept its edge on a
terminally failed child and waited forever. The repair rule is pure
(`domain/job/flowFailureRepair.ts` `missingFlowFailureRecord`, shared by both
backends): for a parent in `waiting-children` whose edge points at a child that
is in the DLQ, still linked to that parent (`parentId`), with no record for the
pair, it returns the record a terminal failure writes (mode by the same
precedence as `flowFailureRecord`, error = the DLQ entry's error or
`unknown error`, `createdAt` = the child's last failed attempt), or null when:

- the child carries no policy (the parent keeps waiting, the documented default);
- the DLQ reason is missing, or is `unknown` without a `Child job ` error: a
  discard (`discardJob`, `discardPostgresJob`) and the corrupt-`depends_on`
  quarantine never apply a policy, while a parent failed by a child is `unknown`
  with that message (`domain/job/flowFailureMessage.ts` `failedByChildMessage`
  builds it on both backends and the rule matches `FAILED_BY_CHILD_PREFIX`);
- the parent did not stay waiting since the child's failure
  (`stayedWaitingSince`), because someone acted on it or the failure was never
  eligible:
  - its last timeline transition before the failure is `active`: it was running,
    and no version applies a policy to a running parent;
  - a timeline transition at or after the failure is anything but
    `waiting-children` (linking a new child to a waiting parent records only
    that): a DLQ retry records `waiting`, a run `active`, a promotion its state;
  - its `lastHeartbeat` is at or after the failure: a DLQ retry (`prepareRetry`,
    the PostgreSQL retry plan) and a pull both stamp it, and the SQLite
    `requeueDlqJob` and the PostgreSQL payload persist it.

  A genuinely stranded parent has none of these: its last transition before the
  failure is its creation or `waiting-children`, nothing but new-child links
  follow, and its `lastHeartbeat` dates from its creation or an earlier run.
  Equal timestamps count as "after", so a same-millisecond tie is never
  repaired. Known limit: `MAX_TIMELINE_ENTRIES` is 20, and a full timeline
  records neither a DLQ retry nor a run. The `lastHeartbeat` check still
  recognizes the retry, but a parent that ran after the failure and ended in
  `moveToWaitingChildren` without a persisted heartbeat after the failure looks
  stranded and is repaired; a full timeline can also hide the `active` entry
  of a parent that was running at the failure.

SQLite (`application/flowFailureRepair.ts`, called at the start of
`recoverFlowFailures`) scans the recovered `waitingDeps` parents in memory,
resolves each dependency through `jobIndex` (`dlq` only) and the newest DLQ
entry of that job (one map per queue that needs it), inserts the missing
records in one transaction with `ON CONFLICT DO NOTHING`
(`insertMissingFlowFailures`), and reloads the outbox, so the regular
worklist replay applies them, a repaired `fail` included. It logs the count and
the first 20 repaired pairs with their mode. A write error stops startup, as the
replay's own writes do (constructor unwinding, then the error is rethrown). A
crash before the replay finishes leaves the durable records; an applied record
removed the edge or failed the parent, so a second start repairs nothing. A
child still queued or retrying is not in the DLQ and is never a candidate; a
parent promoted, active or in the DLQ is not in `waitingDeps`.

PostgreSQL (`postgres/flowFailureRepair.ts`, `postgres/flowFailureRepairEdges.ts`)
applies the same rule in one full pass per broker process: a slice at startup
before the recovery sweep, then one slice at a time (`flowFailureMaintenance.ts`)
until the pass ends,
as described in [PostgreSQL multi-broker](./postgres-multibroker.md). A child
removed on failure (`removeOnFail`) or purged from the DLQ leaves nothing to
repair from.

`removeChildDependency()` removes a live edge on both sides. Parent dependencies,
children IDs, child `parentId`, internal metadata, reverse indexes, protected
results, and SQLite rows transition together. If it was the last unresolved
edge, the parent is promoted. A later failure of the detached child cannot
affect its former parent.

`removeUnprocessedChildren()` cancels only queued/delayed children. Active and
terminal children are left untouched.

## Reading flows and returned jobs

`getFlow({ id, queueName, depth, maxChildren })` reads the authoritative graph:

- missing root or queue mismatch returns `null`;
- `depth` and `maxChildren` must be non-negative integers (or `Infinity`);
- `maxChildren: 0` returns the node without children;
- cycles, malformed `childrenIds`, and descendants whose parent metadata does
  not point back to the traversed parent fail explicitly;
- missing children or non-not-found TCP errors are not silently truncated.

Dependency keys use each child's actual queue (`queueName:jobId`), including
cross-queue graphs. Broker-backed Worker and Queue jobs expose the documented
engine-owned `FlowJobData` fields in `job.data`; caller-supplied keys beginning
with `__` are rejected when a flow is planned. `updateData(userData)` preserves
all existing topology fields atomically and rejects attempts to forge reserved
fields in both runtimes. Ordinary non-flow jobs may continue to use unrelated
keys such as `__custom`. FlowProducer's immediate and `getFlow()` node results
retain the caller payload shape while parent topology remains available through
the Job properties and graph structure. Reading that node back through
`Queue.getJob()` after `updateData()` returns the new caller fields plus the
preserved engine-owned topology fields; this is intentional and identical in
embedded and TCP runtimes. Every TCP-backed Job mutation and
`waitUntilReady()` checks `{ ok: false }` and throws the broker error, with
exceptions shared with embedded mode and BullMQ: `extendLock` resolves `0` when
the broker has no matching lease (`Lock not found or invalid token`); `remove()`
follows the Queue's removal rule (`src/client/jobRemoval.ts`, issue #155): it
resolves when the job was removed or does not exist (a `not found` reply) and
rejects with the broker's message when the job exists in a state Cancel refuses
(`Job cannot be cancelled: not in queue (current state: active)`). The legacy
`Job not found or cannot be cancelled` resolves only after a `GetState` reads the
job as `unknown`: a 2.9.13 broker sends that text for an active, a failed or a
completed job too, and its 2.9.13 `remove()` rejected on it, so a newer client
must not resolve without removing anything
(`test/repro-mixed-version-cancel-legacy-reply.test.ts`). A job built without
transport callbacks takes the same rule on its embedded fallback. In addition,
the setters `promote`, `updateProgress`, `changePriority`, and `changeDelay`
resolve without change when the job is no longer in a changeable state
(`src/client/flowJobCoreMethods.ts:34,101,109,120`,
`src/client/queue/commandArgs.ts:112-136`), and `discard()`
(`src/client/flowJobMoveMethods.ts:74-77`) is synchronous fire-and-forget.
Embedded flow jobs follow the same rules: `updateData` on a job it cannot change
throws the broker's message in both modes, while `promote`, `updateProgress`,
`changePriority`, and `changeDelay` on a job that is no longer delayed, active,
queued, or delay-mutable resolve without change (the setter outcome table in
[Job Options Validation](./job-options-validation.md)). `changeDelay`,
`moveToDelayed` and `extendLock` validate their argument first in both modes and
throw on invalid values (see
[Job Options Validation](./job-options-validation.md)); object
progress is carried as numeric progress plus a JSON message, matching the queue
client. `close()`/`disconnect()` share one stable, failure-preserving shutdown
promise, release a shared-pool reference at most once, and forward connection
TLS/timeout settings.

## Persistence and wire model

`AtomicFlowBatchInput` is a wire-neutral list of `{ id, queue, input }`.
`PUSHF` returns `DataResponse<AtomicFlowBatchResult>`, whose `jobs` array contains
one authoritative snapshot per input.

SQLite persists:

- `jobs.parent_id`, `jobs.children_ids`, and `jobs.depends_on`;
- explicit `jobs.state='waiting-children'` transitions made through the public
  move operation;
- the four failure-policy columns;
- `flow_failures(parent_id, child_id, child_queue, mode, error, created_at)`;
- payload-free
  `dependency_completions(sequence, job_id, queue, completed_at, pinned)`,
  with bounded unreferenced rows and live-edge pins.

PostgreSQL persists the equivalent topology in the encoded
`bunqueue_jobs` generations plus `bunqueue_dependencies`,
`bunqueue_completions`, and `bunqueue_flow_failures`. Ownership changes and the
corresponding `bunqueue_events` rows commit together, so another broker cannot
observe a half-updated graph.

See [Data Model](../data-model.md), [Persistence](./persistence.md), and
[TCP Protocol](./tcp-protocol.md).

## Verification

Coverage is deliberately layered:

- focused regressions:
  `repro-flow-producer-production-safety.test.ts`,
  `repro-flow-producer-boundaries.test.ts`,
  `repro-flow-producer-api-parity.test.ts`, and
  `repro-flow-producer-recovery.test.ts`; legacy SDK race/restart coverage lives
  in `repro-sdk-flow-late-parent-link.test.ts`; dependency checkpoint,
  ACK/ACKB crash, retention, custom-ID generation, stall-late-ACK, and
  transaction-fault coverage lives in
  `repro-model-flow-batch-parent-persistence.test.ts` and
  `repro-dependency-completion-retention.test.ts`; failure policies of a child
  exhausted by startup recovery, lock expiry or stall detection (including a
  crash between the DLQ move and the parent effect) live in
  `repro-flow-policy-on-recovery-exhaustion.test.ts` and
  `flow-policy-recovery-durability.test.ts`;
- `flow-docs-examples.test.ts` executes the Bun Quick Start, chain, fan-in,
  parent-first tree, option/traversal, and failure-policy examples;
- generated trees in `model-based/flow-producer-model.test.ts` check graph
  symmetry, cross-queue ownership, conservation, traversal limits, and failed
  batch atomicity with shrinking/seed replay;
- `flow-producer-real-e2e.test.ts` runs actual TCP clients against a dynamic-port
  broker and SQLite, including cross-queue execution and a full restart;
- `stub-contract/worker-dependency-stubs.test.ts` checks embedded/TCP dependency
  and waiting-children parity, while
  `stub-contract/move-waiting-children-persistence.test.ts` proves the explicit
  state survives SQLite restart;
- the final sandbox runs unit, TCP integration, and embedded integration suites
  in disposable containers.

## Related docs

- [Job Lifecycle](./job-lifecycle.md)
- [Core Queue Engine](./core-queue-engine.md)
- [Concurrency and Locking](./concurrency-and-locking.md)
- [Model-Based Verification](./model-based-testing.md)
- [Workflow Engine](./workflow-engine.md)

# BullMQ Worker Parity Block 1: `lockRenewalFailed` (#223), Lifecycle Events, and Control-Flow Errors

- **Date:** 2026-12-11
- **Branch:** `feat-bullmq-worker-parity-223`
- **Issue:** `#223`
- **Status:** Approved by user (part of zero-breaking-change BullMQ parity roadmap)

## Intent & Why

Long-running jobs (such as 1-hour GPU training jobs over unreliable networks in Issue `#223`) need immediate notification when the broker rejects a lease renewal so the processor can abort work and release resources before another worker claims the re-queued job. At the same time, BullMQ v5/v6 drop-in migrations expect `locksRenewed`, `paused`, `resumed`, `closing`, `worker.id`, `WorkerOptions.lockRenewTime`, and non-failing processor control-flow errors (`RateLimitError`, `WaitingError`, `WaitingChildrenError`).

## Goals

1. **Backward-compatible `JobHeartbeatB` stale reporting (`stale?: string[]`):**
   - Core (`QueueManagerLocks`), TCP handler (`handleJobHeartbeatBatch`), and PostgreSQL HA (`PostgresQueueManagerLease`) return `{ ok: true, count }` when every ID renews (wire-identical to today), and `{ ok: true, count, stale: [...] }` (preserving request order for rejected IDs) when one or more IDs fail renewal.
   - Zero SQLite/PostgreSQL schema changes; zero wire-v3 breaks.
2. **Delivery-fenced `lockRenewalFailed` and `locksRenewed` across every runtime:**
   - Core `Worker` (Embedded, TCP, PostgreSQL HA), `SandboxedWorker`, `Bunqueue` forwarding, and all 4 official SDKs (`sdk/typescript` canonical + legacy, `sdk/python`, `sdk/go`, `sdk/rust`) plus Conformance `C24` (SQLite + PostgreSQL).
   - Emit `lockRenewalFailed(jobIds: string[])` **at most once per delivery generation** and **only** on definitive broker rejection (`ok: false` on single `JobHeartbeat`, `stale` entry on `JobHeartbeatB`, or `false` in embedded mode).
   - Filter out deliveries that finished or were replaced locally between snapshot and response (no false positives on the ACK/heartbeat race).
   - Never emit `lockRenewalFailed` on transient transport errors/timeouts (those keep emitting `error` with `context: 'heartbeat'`).
   - Backward-compatible fallback if talking to an older broker that returns `JobHeartbeatB` with `count < ids.length` and omits `stale`: probe the batch IDs via single `JobHeartbeat` to identify definitively rejected IDs.
   - Emit `locksRenewed({ count, jobIds })` whenever one or more still-current deliveries succeed.
   - Never emit spurious `'error'` events alongside `lockRenewalFailed` (protects existing tests and prevents uncaught EventEmitter crashes).
3. **BullMQ processor control-flow errors (fixes real `RateLimitError` bug):**
   - Export `WaitingChildrenError` and `WaitingError` alongside `UnrecoverableError`, `DelayedError`, `RateLimitError` in `src/client/errors.ts` and `src/client/index.ts`.
   - Intercept `RateLimitError` (instanceof or `name === 'RateLimitError'`), `WaitingError`, and `WaitingChildrenError` in `src/client/worker/processorOutcome.ts`:
     - `RateLimitError` / `WaitingError`: move the active job back to wait (`moveActiveToWait` / `MoveToWait` with `token`, ignoring already-moved/not-found), without calling `FAIL`, incrementing `failedCount`, burning attempts, or emitting `failed`.
     - `WaitingChildrenError`: move to waiting-children (`moveToWaitingChildren` / `MoveToWaitingChildren` with `token`, ignoring already-moved/not-found), without calling `FAIL`, incrementing `failedCount`, or emitting `failed`.
4. **Worker lifecycle events and options parity (zero breaking changes):**
   - Expose `readonly id: string` on `Worker` (returns `this.workerId`) and `SandboxedWorker`.
   - Support `WorkerOptions.lockRenewTime?: number` (validated identically to `heartbeatInterval`; used only when `heartbeatInterval` is omitted; default stays `10_000` ms).
   - Emit `paused` when `pause()` transitions from running to paused (keeping `pause()` synchronous!).
   - Emit `resumed` when `resume()` resumes from paused.
   - Emit `closing('closing queue')` at the start of `_doClose()` (and `SandboxedWorker` teardown).
   - Forward `lockRenewalFailed`, `locksRenewed`, `paused`, `resumed`, `closing` on `Bunqueue`.

## Non-Goals & Anti-Goals (Zero Breaking Changes)

- Do **not** alter `maxStalledCount` vs broker `stallConfig.maxStalls` (`test/docs-worker-guide/options.test.ts:197` enforces this contract).
- Do **not** make `Worker.pause()` async (`test/docs-worker-guide/lifecycle.test.ts:62-63` asserts synchronous `isPaused()`).
- Do **not** change default `heartbeatInterval` (`10_000` ms) when `lockDuration` changes.
- Do **not** emit `'error'` on definitive lock-renewal rejection (`test/docs-worker-guide/lifecycle.test.ts:135` asserts empty `errors`).
- Do **not** change `Worker.extendJobLocks` return type (`Promise<number>` stays unchanged).

## Approaches Considered

- **Approach A (Chosen): Additive `stale?: string[]` on `JobHeartbeatB` + delivery-generation fencing.** Omitted on full success (zero hot-path overhead), 100% wire-v3 compatible, fallback for older brokers, clean TLA+ verification of the ACK/heartbeat/redelivery race.
- **Approach B (Rejected): Fail `JobHeartbeatB` with `ok: false` on partial loss.** Breaks existing clients expecting `{ ok: true, count }` and loses partial success counts.
- **Approach C (Rejected): Emit `'error'` + make `pause()` async.** Breaks existing `lifecycle.test.ts` and `options.test.ts` contracts.

## Constraints

- Runtime `src/` files `<= 300` lines; `sdk/typescript/src/` `<= 250` lines.
- Formal verification: TLA+/TLC (`WorkerLockRenewalFailed.tla` in scratch dir) with `0` errors before implementation.
- Strict TDD (`RED -> GREEN`), `bun check` / `bun fmt` only, zero em/en dashes in public docs/changelogs.
- Full verification: host checks + `test:model` + Proxmox Debian 13 KVM VM (`test:sandbox`, `test:sandbox:sdk`, PG `19.0`) + Skeptic `PASS`.

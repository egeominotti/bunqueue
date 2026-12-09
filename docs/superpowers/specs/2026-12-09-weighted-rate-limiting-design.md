# Weighted Rate Limiting (`weight` / TPM) — Design Spec

## Intent & Why

AI/LLM and GPU workloads are governed by **token/credit budgets** (TPM — tokens per minute, GPU-seconds, API credits) rather than uniform job counts. A 500-token prompt and an 80,000-token prompt cannot consume the same 1 unit of a queue or tenant rate limiter. Adding an optional positive safe integer `weight` per job (default `1`) lets bunqueue enforce exact token/cost rate limits natively across Embedded, SQLite, TCP, HTTP, PostgreSQL HA, and all 4 official SDKs with **zero breaking changes**.

## Goals, Non-Goals, and Anti-Goals

- **Goals:**
  - Optional `weight` on `JobInput` / `JobOptions` / `Job` (`1..Number.MAX_SAFE_INTEGER`, default `1`).
  - Omitted on `Job` / `CompactJob` / wire (`PUSH`/`PUSHB`/`PUSHF`/HTTP) when unset or `1` so default jobs pay **0 extra RAM bytes** and **0 wire changes** (`CompactJob` 47-field parity untouched).
  - Enforced atomically by:
    1. Core queue token-bucket `RateLimiter` (`src/domain/types/queue.ts`, `limiterManager.ts`, `pullStateTransition.ts`).
    2. Core per-group fixed-window `GroupLimiterManager` (`groupLimiterManager.ts`, `groupScheduler.ts`).
    3. PostgreSQL HA queue & group rate-limit claims (`claims.ts`, `claimBatch.ts`, `claimSelection.ts`, `groupClaims.ts`).
    4. Client-side `WorkerRateLimiter` (`workerRateLimiter.ts`, `execution.ts`, `polling.ts`) in O(1) memory per job (never O(`weight`) array entries!).
  - Full support across TypeScript (canonical + legacy), Python, Go, and Rust SDKs + cross-SDK Conformance `C20` on SQLite and PostgreSQL 19.0.
  - Non-destructive persistence: **zero SQLite DDL migration** (`SCHEMA_VERSION` stays `37`, stored in existing `extended_options BLOB` only when `weight > 1`); automatic idempotent **PostgreSQL schema v25** migration (`bunqueue_jobs.weight BIGINT NOT NULL DEFAULT 1`, `bunqueue_queue_state.rate_limit BIGINT`, `bunqueue_queue_state.rate_count BIGINT NOT NULL DEFAULT 0`).
- **Non-Goals:**
  - Concurrency slots remain strictly per-job (`1` slot per active job, never weighted).
  - Dynamic post-completion token refund/adjustment (out of scope; `weight` is declared at admission).
- **Anti-Goals:**
  - Never starve/deadlock an oversize job (`weight > rateLimit`) forever.
  - Never allocate `O(weight)` memory in any limiter (must stay O(1) per job even for `weight = 10_000_000`).
  - Never break existing SQLite/PG databases, existing migrations, or older wire clients/brokers.

## Approaches Considered

1. **Oversize admission on empty/full window (CHOSEN):**
   - Normal job (`weight <= max`): admitted iff remaining budget `>= weight`; deducts `weight`.
   - Oversize job (`weight > max`): admitted once the bucket is completely full (`tokens >= capacity`) or fixed window is empty (`used === 0`); consumes the full window (`tokens = 0` / `used += weight`), blocking further jobs until refill/window reset.
   - *Trade-off:* allows a single occasional prompt larger than the bucket cap to finish instead of permanently wedging the queue head.
2. **Strict oversize block (REJECTED):**
   - Any job with `weight > max` blocks its queue/group head forever until an operator manually raises the limit. Unacceptable in production LLM pipelines where prompt sizes vary.

## Persistence & Migration Contract

- **SQLite (`SCHEMA_VERSION = 37`, ZERO DDL):**
  - Store `weight?: number` in `extended_options` (`jobOptionsBlob.ts`) only when `weight > 1`. Existing v37 databases require zero DDL and read `weight` as `undefined` (resolved to `1`).
- **PostgreSQL (`POSTGRES_SCHEMA_VERSION = 25`, `POSTGRES_MIN_COMPATIBLE_SCHEMA_VERSION = 25`):**
  - Idempotent migration in `schema.ts`:
    - `ALTER TABLE bunqueue_jobs ADD COLUMN IF NOT EXISTS weight BIGINT NOT NULL DEFAULT 1;`
    - `ALTER TABLE bunqueue_queue_state ALTER COLUMN rate_limit TYPE BIGINT USING rate_limit::bigint;`
    - `ALTER TABLE bunqueue_queue_state ALTER COLUMN rate_count TYPE BIGINT USING rate_count::bigint;`
  - Fingerprinted in `schemaFingerprint.ts`. Existing v24 rows automatically inherit `weight = 1` and preserve all existing `rate_limit`/`rate_count` values with zero data loss.

## Validation & Concurrency Rules

- `weight`: if provided (`!== undefined && !== null`), must be a positive safe integer (`1..Number.MAX_SAFE_INTEGER`); `0`, negative, fractional, `NaN`, `Infinity`, non-numeric rejected across all paths (client, TCP, HTTP, embedded, PG, all 4 SDKs).
- `pullStateTransition.ts`: when a queue rate limit rejects a candidate of weight `w`, records `nextRunAt = min(nextRunAt, now + ttl)` when `ttl > 0` so long-poll pulls wake promptly once tokens refill.
- `GroupScheduler.peek`: passes `resolveJobWeight(job)` into `eligibility(groupId, weight)` so a group whose head job exceeds remaining group budget is skipped in round-robin (`retryAt = windowEnd`) without violating intra-group FIFO order or starving other groups.
- `WorkerExecution.startBatch`: stops adding more buffered jobs to a native batch once `batchCost + nextWeight > rateLimiter.getMaxLimit()` (after the first job) so weighted batches never deadlock waiting for more than `limiter.max`.
- TLA+ / TLC 2.19 model checks conservation, oversize liveness (no starvation), strict head-of-line order, and zero budget over-spend across concurrent weighted pulls and window resets.

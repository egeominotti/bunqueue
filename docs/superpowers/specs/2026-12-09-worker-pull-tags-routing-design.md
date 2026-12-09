# Stateless Capability / Tag Routing on `PULL`/`PULLB` — Design Spec

## Intent & Why

AI/GPU inference fleets run heterogeneous workers (H100 vs A100, EU vs US region, pre-warmed Llama-3 vs Flux weights) pulling from a single logical queue without creating dozens of fragmented queues. Jobs already carry `tags: string[]`. Adding stateless `tags?: readonly string[]` filtering to `PullFilterOptions` (`PULL`/`PULLB`/HTTP/Worker) lets each worker pull only jobs matching its capabilities, composing cleanly in `AND` with `minWaitMs`, `minWaiting`, `group`, and weighted rate limiting (`weight`) with **zero breaking changes**.

## Semantics & Validation

- **Containment (`ALL` / `@>`):** A pull with `tags: ['gpu:h100', 'region:eu']` matches a job iff **every** requested tag is present in `job.tags` (`requiredTags ⊆ job.tags`; PostgreSQL `job.tags @> $pullTags::text[]`).
- **Backward Compatibility:** Omitting `tags` or passing `tags: []` is unfiltered (pulls both tagged and untagged jobs) and **omits `tags` on the `PULL`/`PULLB` wire payload**.
- **Composition (`AND`):**
  - `tags` + `minWaitMs`: job must match all `tags` AND satisfy `job.runAt <= now - minWaitMs`.
  - `tags` + `minWaiting`: ready non-expired backlog count checks jobs matching `tags` (so an EU overflow worker does not wake on US backlog).
  - `tags` + FIFO `group`: strict intra-group FIFO head rule — a group's head job must match `tags` before later jobs in that group can be claimed, while matching groups proceed in round-robin.
  - `tags` + `WaiterManager`: tag-filtered workers route to the `deferred` waiter lane (`hasPullFilter(pullFilter) === true`), which broadcasts wakeups to all deferred waiters when no unfiltered immediate waiter claims the push — guaranteeing heterogeneous workers (`gpu:h100` + `gpu:a100`) never starve one another and `Shard.markExhausted` never suppresses non-matching jobs.
- **Validation (`src/domain/types/pullFilter.ts`):**
  - Optional array of at most `64` non-empty strings, each `1..256` UTF-16 code units with no NUL (`\0`) characters; duplicates deduplicated preserving order; empty array normalized to `undefined`.
  - Non-array, non-string element, empty string, `> 256` UTF-16 code units, NUL byte, or `> 64` tags rejected loudly (`TypeError`/`RangeError` client-side, `{ ok: false, error }` over TCP and HTTP `200` pull responses matching existing pull routes).

## Persistence & Migration Contract

- **SQLite (`SCHEMA_VERSION = 37`, ZERO DDL):** `jobs.tags` column already stores JSON tags; zero migration needed.
- **PostgreSQL (`POSTGRES_SCHEMA_VERSION = 26`, `POSTGRES_MIN_COMPATIBLE_SCHEMA_VERSION = 26`):**
  - Idempotent migration in `schema.ts`:
    - `ALTER TABLE bunqueue_jobs ADD COLUMN IF NOT EXISTS tags TEXT[] NOT NULL DEFAULT '{}';`
    - `CREATE INDEX IF NOT EXISTS bunqueue_jobs_tags_gin_idx ON bunqueue_jobs USING GIN (tags) WHERE state IN ('waiting', 'prioritized', 'delayed');`
  - **Zero-data-loss live-row backfill (`schemaInitialization.ts`):** when upgrading a pre-v26 database (`recordedVersion < 26`), decode `payload` for live rows (`state IN ('waiting','prioritized','delayed','waiting-children','active')`) where `tags = '{}'` and backfill `bunqueue_jobs.tags` inside the advisory-locked schema transaction so in-flight tagged jobs remain immediately routable after upgrade.
  - Fingerprinted in `schemaFingerprint.ts` (`bunqueue_jobs.tags` column + `bunqueue_jobs_tags_gin_idx`).

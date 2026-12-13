---
title: "bunqueue v2.9.31"
description: "PostgreSQL backpressure wire fix, SQLite schema v39 flow_failures(child_id) index, KeepJobs cleanup optimizations, and 128-row BatchInsertManager."
head:
  - tag: meta
    attrs:
      property: og:image
      content: https://bunqueue.dev/og/blog/bunqueue-v2-9-31.png
  - tag: meta
    attrs:
      property: og:type
      content: article
  - tag: meta
    attrs:
      property: article:published_time
      content: "2026-12-13"
---

<div class="bq-wrap bq-hero">
  <span class="bq-eyebrow">blog · release</span>
  <h1 class="bq-hero-h1 bq-bench-h1">bunqueue <em>v2.9.31</em></h1>
  <p class="bq-hero-sub">Exact PostgreSQL operation-gate backpressure and shutdown errors on the wire, faster memory and SQLite <code>KeepJobs</code> cleanup, automatic SQLite schema <code>v39</code> indexing <code>flow_failures(child_id)</code>, inline <code>CompactJob.completedAt</code>, and 128-row <code>BatchInsertManager</code> SQLite chunks.</p>
</div>

<p class="bq-release-byline"><img src="https://github.com/egeominotti.png?size=64" alt="" width="28" height="28" loading="lazy" /> <a class="bq-release-author" href="https://github.com/egeominotti">egeominotti</a></p>

bunqueue v2.9.31 includes 2 commits since v2.9.30 with zero breaking API changes and an automatic additive SQLite schema migration (`v38 -> v39`, zero PostgreSQL DDL changes). Every observable error, schema, and batching change is listed in [Before you upgrade](#before-you-upgrade).

#### To install bunqueue v2.9.31

```bash title="curl"
curl -fsSL https://bunqueue.dev/install.sh | sh -s -- --version 2.9.31
```

```powershell title="powershell"
$env:BUNQUEUE_VERSION="2.9.31"; irm https://bunqueue.dev/install.ps1 | iex
```

```bash title="bun"
bun add bunqueue@2.9.31
```

```bash title="npm"
npm install bunqueue@2.9.31
```

```bash title="docker"
TAG=2.9.31
docker run -p 6789:6789 -p 6790:6790 ghcr.io/egeominotti/bunqueue:$TAG
```

#### To upgrade bunqueue

```bash
bunqueue update
```

## Faster KeepJobs retention, SQLite schema v39, and batching improvements

### In-memory and SQLite KeepJobs cleanup without full-index sorts or per-ACK prepares

Workloads that configure BullMQ-compatible `KeepJobs` retention (`removeOnComplete: { count }` or `{ age, limit }`) prune completed jobs on the hot completion path. Before v2.9.31, in-memory cleanup scanned and sorted the entire `jobIndex` map on every prune, and SQLite cleanup recompiled prepared statements and a transaction wrapper on every pruning call while `DELETE FROM flow_failures WHERE parent_id = ? OR child_id = ?` performed a full `SCAN flow_failures`.

In v2.9.31, `completedCleanup.ts` iterates `completedJobs` directly and skips `.sort()` whenever completions are already monotonic by `(completedAt, jobId)`. On SQLite, `SqliteCompleted` lazily caches its cleanup prepared statements, single-queue count query, global and per-queue candidate page queries, and transaction wrapper per storage instance, while SQLite schema migration `39` (`SCHEMA_VERSION = 39`) adds `idx_flow_failures_child` on `flow_failures(child_id)` so flow-failure cleanup uses index seeks.

| Component | Before (v2.9.30) | After (v2.9.31) |
| --- | --- | --- |
| Memory `KeepJobs` scan | Iterates and sorts full `jobIndex` | Iterates `completedJobs`; skips `.sort()` when monotonic by `(completedAt, jobId)` |
| SQLite `KeepJobs` cleanup | Recompiles prepared statements and transaction wrapper per prune | Lazily cached prepared statements, single-queue count query, and transaction wrapper |
| `flow_failures` delete plan | Full `SCAN flow_failures` on `child_id` predicate | Index seek via `idx_flow_failures_child` (`SCHEMA_VERSION = 39`) |
| `CompactJob.completedAt` | Added dynamically on ACK (JSC `StructureID` transition) | Initialized inline in free slot `15/18` (`0` extra bytes, constant `StructureID`) |
| `BatchInsertManager` chunk cap | Legacy `26` rows per multi-row `INSERT` | `128` rows (`4,864` bind params, cached tx, bounded `16`-entry remainder cache) |

<figure class="bqd not-content k8s-iso">
<div class="k8s-iso-head">
<span class="k8s-iso-eyebrow">Core Queue &amp; SQLite v39 Hotpaths</span>
<p class="k8s-iso-title">Cached KeepJobs Cleanup, Indexed flow_failures &amp; Verbatim PG Backpressure</p>
</div>
<div class="k8s-iso-body">
<svg class="k8s-iso-svg" viewBox="0 0 760 320" role="img" aria-labelledby="v2931-iso-core-title">
<title id="v2931-iso-core-title">2.5D isometric diagram of KeepJobs retention caching, SQLite schema v39 indexing, BatchInsertManager 128-row chunks, and verbatim PostgreSQL backpressure errors in bunqueue v2.9.31</title>
<rect x="12" y="12" width="362" height="296" rx="12" fill="var(--bqd-panel)" stroke="var(--bqd-line)" stroke-width="1.2" />
<text x="28" y="34" fill="var(--bqd-tone-emerald)" font-size="9.4" font-weight="740" class="k8s-iso-mono">A · KEEPJOBS &amp; SQLITE SCHEMA V39</text>
<g stroke-width="1.2">
<polygon points="88,76 134,92 88,108 42,92" class="iso-top-teal" />
<polygon points="42,92 88,108 88,126 42,110" class="iso-left-teal" />
<polygon points="88,108 134,92 134,110 88,126" class="iso-right-teal" />
<text x="88" y="95" text-anchor="middle" fill="var(--bqd-ink)" font-size="8.2" font-weight="740">ACK Path</text>
<polygon points="193,76 239,92 193,108 147,92" class="iso-top-indigo" />
<polygon points="147,92 193,108 193,126 147,110" class="iso-left-indigo" />
<polygon points="193,108 239,92 239,110 193,126" class="iso-right-indigo" />
<text x="193" y="95" text-anchor="middle" fill="var(--bqd-ink)" font-size="8.2" font-weight="740">Cached Stmt</text>
<polygon points="298,76 344,92 298,108 252,92" class="iso-top-pink" />
<polygon points="252,92 298,108 298,126 252,110" class="iso-left-pink" />
<polygon points="298,108 344,92 344,110 298,126" class="iso-right-pink" />
<text x="298" y="95" text-anchor="middle" fill="var(--bqd-ink)" font-size="8.2" font-weight="740">v39 Index</text>
<path d="M 136 94 L 145 94" class="iso-flow" stroke="var(--bqd-tone-emerald)" />
<path d="M 241 94 L 250 94" class="iso-flow" stroke="var(--bqd-tone-indigo)" />
</g>
<text x="28" y="156" fill="var(--bqd-ink)" font-size="10" font-weight="660">1. Iterate completedJobs, skip monotonic sort</text>
<text x="28" y="182" fill="var(--bqd-ink)" font-size="10" font-weight="660">2. Reuse cached SqliteCompleted stmts + tx</text>
<text x="28" y="208" fill="var(--bqd-ink)" font-size="10" font-weight="660">3. idx_flow_failures_child eliminates table scan</text>
<text x="28" y="234" fill="var(--bqd-ink)" font-size="10" font-weight="660">4. CompactJob.completedAt inline (slot 15/18)</text>
<text x="28" y="260" fill="var(--bqd-ink)" font-size="10" font-weight="660">5. BatchInsertManager 26 -&gt; 128-row chunks</text>
<text x="28" y="290" fill="var(--bqd-muted)" font-size="8.6" class="k8s-iso-mono">SQLite v39 (additive) · PG stays v28 · 0 breaking APIs</text>
<rect x="386" y="12" width="362" height="296" rx="12" fill="var(--bqd-panel)" stroke="var(--bqd-line)" stroke-width="1.2" />
<text x="402" y="34" fill="var(--bqd-tone-indigo)" font-size="9.4" font-weight="740" class="k8s-iso-mono">B · POSTGRES OPERATION-GATE WIRE ERRORS</text>
<g stroke-width="1.2">
<polygon points="462,76 508,92 462,108 416,92" class="iso-top-teal" />
<polygon points="416,92 462,108 462,126 416,110" class="iso-left-teal" />
<polygon points="462,108 508,92 508,110 462,126" class="iso-right-teal" />
<text x="462" y="95" text-anchor="middle" fill="var(--bqd-ink)" font-size="8.2" font-weight="740">Op Gate</text>
<polygon points="567,76 613,92 567,108 521,92" class="iso-top-indigo" />
<polygon points="521,92 567,108 567,126 521,110" class="iso-left-indigo" />
<polygon points="567,108 613,92 613,110 567,126" class="iso-right-indigo" />
<text x="567" y="95" text-anchor="middle" fill="var(--bqd-ink)" font-size="8.2" font-weight="740">Sanitizer</text>
<polygon points="672,76 718,92 672,108 626,92" class="iso-top-pink" />
<polygon points="626,92 672,108 672,126 626,110" class="iso-left-pink" />
<polygon points="672,108 718,92 718,110 672,126" class="iso-right-pink" />
<text x="672" y="95" text-anchor="middle" fill="var(--bqd-ink)" font-size="8.2" font-weight="740">5 SDKs</text>
<path d="M 510 94 L 519 94" class="iso-flow" stroke="var(--bqd-tone-emerald)" />
<path d="M 615 94 L 624 94" class="iso-flow" stroke="var(--bqd-tone-indigo)" />
</g>
<text x="402" y="156" fill="var(--bqd-ink)" font-size="10" font-weight="660">1. Exact backpressure / shutdown allowlist</text>
<text x="402" y="182" fill="var(--bqd-ink)" font-size="10" font-weight="660">2. Redact if code, errno, routine, where, name</text>
<text x="402" y="208" fill="var(--bqd-ink)" font-size="10" font-weight="660">3. Raw SQLSTATE and host:port stay redacted</text>
<text x="402" y="234" fill="var(--bqd-ink)" font-size="10" font-weight="660">4. Preserves retry classification in all 5 SDKs</text>
<text x="402" y="260" fill="var(--bqd-ink)" font-size="10" font-weight="660">5. Verified on live TCP handlers + Postgres gate</text>
<text x="402" y="290" fill="var(--bqd-muted)" font-size="8.6" class="k8s-iso-mono">TCP &amp; HTTP boundary · zero driver metadata leakage</text>
</svg>
</div>
<figcaption class="k8s-iso-caption"><strong>Verified core hotpath and boundary fixes:</strong> KeepJobs pruning, SQLite v39 flow-failure deletion, CompactJob completion slots, 128-row SQLite upserts, and PostgreSQL operation-gate error forwarding all landed with reproducing tests first.</figcaption>
</figure>

### Inline `CompactJob.completedAt` and 128-row `BatchInsertManager` SQLite chunks

`CompactJob` now initializes `completedAt: number | null = null` directly in an existing free inline JSC slot (`15/18`, zero extra bytes), eliminating the `StructureID` shape transition that previously occurred when stamping `job.completedAt = now` on completion.

`BatchInsertManager` raises its multi-row SQLite upsert chunk size from the legacy `26`-row limit to `128` rows (`4,864` bind parameters per statement, well below SQLite's `32,766` variable limit), reuses a pre-compiled transaction wrapper without `jobs.slice()`, and keeps remainder statement sizes (`33..127`) in a bounded `16`-entry cache that calls `.finalize()` immediately on eviction while preserving per-row conflict and transient failure isolation.

## Other improvements

- **Post-release `v2.9.30` metadata refresh and verified-findings discipline:** Refreshed `docs/src/data/releaseMeta.json` (`268` versions, `198` tagged) after live `v2.9.30` publication across GitHub Release (`11` assets), Docker (`linux/amd64` + `linux/arm64`), Homebrew Tap, and npm (`371` files, SLSA OIDC Sigstore `#4374400315`), and codified the verify-findings-before-reporting rule across `CLAUDE.md`, `AGENTS.md`, `.agents/skills/bunqueue-profiling/SKILL.md`, and `docs/agents/debugging.md`.

## Bugfixes

### PostgreSQL & server errors

- Fixed: `sanitizeServerError()` previously matched `/Postgres(?:SQL)?/i` and redacted intentional `PostgresOperationGate` backpressure (`'PostgreSQL operation queue is saturated'`) and shutdown (`'PostgreSQL queue manager is shutting down'`) errors into opaque `'Internal server error'` responses, hiding saturation status and preventing retry matching across clients and SDKs. Exact allowlisted messages now pass through when free of driver or SQLSTATE metadata while raw infrastructure diagnostics stay redacted.

## Before you upgrade

- **Automatic SQLite schema migration `v38 -> v39` (additive index only; zero PostgreSQL DDL changes):** Core SQLite advances `SCHEMA_VERSION` from `38` to `39` on startup inside a transaction, adding `CREATE INDEX IF NOT EXISTS idx_flow_failures_child ON flow_failures(child_id)`. Existing SQLite databases upgrade in place automatically; do not downgrade a migrated `v39` SQLite database back to `v2.9.30` (which enforces `<= 38`). PostgreSQL stays on `POSTGRES_SCHEMA_VERSION = 28` (`POSTGRES_MIN_COMPATIBLE_SCHEMA_VERSION = 28`), Workflow SQLite stays on `v3`, and Workflow PostgreSQL stays on `v2`.
- **PostgreSQL operation-gate saturation and shutdown errors now reach callers verbatim:** `sanitizeServerError()` previously redacted `'PostgreSQL operation queue is saturated'` and `'PostgreSQL queue manager is shutting down'` into `'Internal server error'`. Both exact messages now pass through on TCP and HTTP responses when no SQLSTATE (`code`/`errno`), `routine`, `where`, or driver error `name` is present, restoring automatic retry classification across all 5 clients and SDKs while keeping raw PostgreSQL, SQLite, SQLSTATE, and host diagnostics redacted.
- **Zero breaking API, CLI, environment variable, or protocol changes:** `BatchInsertManager` raises its internal SQLite multi-row upsert chunk size from `26` to `128` rows (`4,864` bind parameters, well below SQLite's `32,766` variable limit) while preserving per-row conflict and transient failure isolation.

## Thanks to 1 contributor!

- [@egeominotti](https://github.com/egeominotti)

---

[← bunqueue v2.9.30](/blog/bunqueue-v2-9-30/) · [Release on GitHub](https://github.com/egeominotti/bunqueue/releases/tag/v2.9.31) · [Commits since v2.9.30](https://github.com/egeominotti/bunqueue/compare/v2.9.30...v2.9.31) · [Full changelog](/changelog/) · [All posts](/blog/)

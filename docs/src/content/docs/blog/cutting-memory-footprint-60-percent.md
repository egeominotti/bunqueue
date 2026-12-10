---
title: "Cutting bunqueue's 1M-Job Memory Footprint by 60.5%"
description: "How we cut bunqueue's 1M-job in-memory RSS by 60.5% (1,965.5 to 775.9 MiB), GC objects by 79.7%, and TCP 10k/s p99 pickup latency by 64.6%."
head:
  - tag: meta
    attrs:
      property: og:image
      content: https://bunqueue.dev/og/blog/cutting-memory-footprint-60-percent.png
  - tag: meta
    attrs:
      property: og:type
      content: article
  - tag: meta
    attrs:
      property: article:published_time
      content: "2026-12-07"
  - tag: meta
    attrs:
      name: keywords
      content: "bunqueue memory optimization, job queue ram footprint, javascriptcore gc optimization, bun performance, compact job prototype, priority queue parallel arrays, float64array temporal index, redis memory comparison"
---

<div class="bq-wrap bq-hero">
  <span class="bq-eyebrow">blog · performance</span>
  <h1 class="bq-hero-h1 bq-bench-h1">Cutting 1M-job RAM by <em>60.5%</em>, zero logic changes.</h1>
  <p class="bq-hero-sub">Holding 1,000,000 queued jobs in bunqueue dropped from 1,965.5 MiB RSS (2,032 B/job) to 775.9 MiB (784 B/job), with 79.7% fewer GC objects, 64.6% lower TCP p99 pickup latency, and 24.7% faster 1M bulk pushes while keeping every scheduling, wire, and persistence invariant byte-for-byte intact.</p>
</div>

<p class="bq-release-byline"><img src="https://github.com/egeominotti.png?size=64" alt="" width="28" height="28" loading="lazy" /> <a class="bq-release-author" href="https://github.com/egeominotti">egeominotti</a></p>

In our initial `v2.9.26` [bunqueue vs BullMQ + Redis 8.10 benchmark](/guide/bullmq-benchmark/), bunqueue outperformed BullMQ + Redis on 13 of 15 in-memory metrics (up to **3.87x** faster bulk enqueue and **11.95x** lower delayed-job lateness). The two remaining spots where Redis edged ahead were high-rate tail latency (`p99` at `5,000` and `10,000 jobs/s`), and every high-backlog queue running in a garbage-collected runtime eventually hits the same ceiling: **live heap object count drives both RSS and GC pause tails.**

Before touching a single line of code, we profiled a live 1,000,000-job in-memory backlog with Bun's `heapStats()` and discovered that **each queued job carried `25.04` JavaScriptCore heap objects** and **`2,032 B` of RSS** (`1,965.5 MiB` total). Almost none of that memory was user payload: it was structural overhead duplicated across four internal data structures. In our separate Linux Ryzen 9 9950X [BullMQ benchmark campaign](/guide/bullmq-benchmark/), that overhead put pre-optimization `v2.9.26` at `2,392-2,473 MiB` RSS for 1M jobs versus `578-586 MiB` for C Redis 8.10 + BullMQ 6.7.12. Re-running the same pinned-core Linux Ryzen 9 9950X campaign on `v2.9.27` cut 1M-job broker RSS to **`1,180 MiB`** in memory (`-50.7%`) and **`1,319 MiB`** durable (`-46.7%`) versus Redis `594-607 MiB`, and kept `v2.9.27` ahead on **13 of 15** in-memory cells with wider margins (including **4.59x** bulk enqueue, **13.04x** delayed accuracy, and `1K/s p99`).

We set one strict engineering constraint: **zero business-logic changes.** Priority ordering, LIFO/FIFO tie-breaking, FIFO groups, retries, lease fencing, deduplication, flows, JSON/MessagePack wire format, SQLite WAL, and PostgreSQL 17-19 persistence all had to remain 100% identical.

<figure class="bqd not-content k8s-iso">
<div class="k8s-iso-head">
<span class="k8s-iso-eyebrow">Before vs After · 1,000,000 Queued Jobs</span>
<p class="k8s-iso-title">Isometric Memory Footprint Collapse: 1,965.5 MiB -&gt; 775.9 MiB RSS (-60.5%)</p>
</div>
<div class="k8s-iso-body">
<svg class="k8s-iso-svg" viewBox="0 0 760 444" role="img" aria-labelledby="ram-iso-overview-title">
<title id="ram-iso-overview-title">2.5D isometric before and after comparison showing bunqueue 1M-job RSS dropping from 1,965.5 MiB and 25.04 objects per job to 775.9 MiB and 5.08 objects per job</title>
<rect x="12" y="10" width="322" height="304" rx="12" fill="var(--bqd-panel)" stroke="var(--bqd-tone-rose)" stroke-opacity="0.45" stroke-width="1.2" />
<text x="26" y="34" fill="var(--bqd-tone-rose)" font-size="11.2" font-weight="780" class="k8s-iso-mono">BEFORE · 1,965.5 MiB RSS</text>
<text x="26" y="51" fill="var(--bqd-muted)" font-size="10.2" class="k8s-iso-mono">2,032 B/job · 25.04 objects/job</text>
<g stroke-width="1.25">
<polygon points="98,242 152,262 98,282 44,262" class="iso-platform" />
<polygon points="98,214 140,229 98,244 56,229" class="iso-top-neutral" />
<polygon points="56,229 98,244 98,264 56,249" class="iso-left-neutral" />
<polygon points="98,244 140,229 140,249 98,264" class="iso-right-neutral" />
<polygon points="98,178 140,193 98,208 56,193" class="iso-top-amber" />
<polygon points="56,193 98,208 98,236 56,221" class="iso-left-amber" />
<polygon points="98,208 140,193 140,221 98,236" class="iso-right-amber" />
<polygon points="98,132 140,147 98,162 56,147" class="iso-top-pink" />
<polygon points="56,147 98,162 98,200 56,185" class="iso-left-pink" />
<polygon points="98,162 140,147 140,185 98,200" class="iso-right-pink" />
<polygon points="98,70 140,85 98,100 56,85" class="iso-top-rose" />
<polygon points="56,85 98,100 98,154 56,139" class="iso-left-rose" />
<polygon points="98,100 140,85 140,139 98,154" class="iso-right-rose" />
<text x="98" y="89" text-anchor="middle" fill="var(--bqd-tone-rose)" font-size="10.2" font-weight="780" class="k8s-iso-mono">47 fields</text>
<line x1="144" y1="112" x2="162" y2="112" stroke="var(--bqd-tone-rose)" stroke-width="1.2" stroke-dasharray="3 3" />
<text x="167" y="108" fill="var(--bqd-ink)" font-size="10.8" font-weight="720" class="k8s-iso-mono">Plain Job + 4 []</text>
<text x="167" y="123" fill="var(--bqd-muted)" font-size="9.6" class="k8s-iso-mono">36 defaults/job</text>
<line x1="144" y1="164" x2="162" y2="164" stroke="var(--bqd-tone-pink)" stroke-width="1.2" stroke-dasharray="3 3" />
<text x="167" y="160" fill="var(--bqd-ink)" font-size="10.8" font-weight="720" class="k8s-iso-mono">Heap + BigInt</text>
<text x="167" y="175" fill="var(--bqd-muted)" font-size="9.6" class="k8s-iso-mono">Entry + Indexed</text>
<line x1="144" y1="208" x2="162" y2="208" stroke="var(--bqd-tone-amber)" stroke-width="1.2" stroke-dasharray="3 3" />
<text x="167" y="205" fill="var(--bqd-ink)" font-size="10.8" font-weight="720" class="k8s-iso-mono">SkipList nodes</text>
<text x="167" y="220" fill="var(--bqd-muted)" font-size="9.6" class="k8s-iso-mono">Node + next[]</text>
<line x1="144" y1="246" x2="162" y2="246" stroke="var(--bqd-line-strong)" stroke-width="1.2" stroke-dasharray="3 3" />
<text x="167" y="249" fill="var(--bqd-ink)" font-size="10.8" font-weight="720" class="k8s-iso-mono">JobLocation x1M</text>
<text x="26" y="301" fill="var(--bqd-tone-rose)" font-size="10.8" font-weight="760" class="k8s-iso-mono">JS Heap: 1,403.3 MiB (1,471 B/job)</text>
</g>
<g stroke-width="1.4">
<path d="M 338 164 L 422 164" class="iso-flow" stroke="var(--bqd-tone-emerald)" />
<circle r="3.6" fill="var(--bqd-tone-emerald)">
<animateMotion dur="1.4s" repeatCount="indefinite" path="M 338 164 L 422 164" />
</circle>
<rect x="340" y="114" width="80" height="40" rx="8" fill="var(--bqd-panel)" stroke="var(--bqd-tone-emerald)" stroke-width="1.4" />
<text x="380" y="132" text-anchor="middle" fill="var(--bqd-tone-emerald)" font-size="12.5" font-weight="800" class="k8s-iso-mono">-60.5%</text>
<text x="380" y="147" text-anchor="middle" fill="var(--bqd-muted)" font-size="9.5" font-weight="700" class="k8s-iso-mono">-1.16 GiB</text>
<text x="380" y="186" text-anchor="middle" fill="var(--bqd-tone-emerald)" font-size="10" font-weight="760" class="k8s-iso-mono">-79.7% objs</text>
<text x="380" y="202" text-anchor="middle" fill="var(--bqd-muted)" font-size="9.5" class="k8s-iso-mono">0 logic diffs</text>
</g>
<rect x="426" y="10" width="322" height="304" rx="12" fill="var(--bqd-panel)" stroke="var(--bqd-tone-emerald)" stroke-opacity="0.55" stroke-width="1.2" />
<text x="440" y="34" fill="var(--bqd-tone-emerald)" font-size="11.2" font-weight="780" class="k8s-iso-mono">AFTER · 775.9 MiB RSS</text>
<text x="440" y="51" fill="var(--bqd-muted)" font-size="10.2" class="k8s-iso-mono">784 B/job · 5.08 objects/job</text>
<g stroke-width="1.25">
<text x="587" y="96" text-anchor="middle" fill="var(--bqd-tone-emerald)" font-size="17" font-weight="820" class="k8s-iso-mono">-1,189.6 MiB saved</text>
<text x="587" y="116" text-anchor="middle" fill="var(--bqd-muted)" font-size="10.4" class="k8s-iso-mono">2.53x less RSS · 4.93x fewer GC objects</text>
<polygon points="510,242 564,262 510,282 456,262" class="iso-platform" />
<polygon points="510,228 552,243 510,258 468,243" class="iso-top-neutral" />
<polygon points="468,243 510,258 510,264 468,249" class="iso-left-neutral" />
<polygon points="510,258 552,243 552,249 510,264" class="iso-right-neutral" />
<polygon points="510,212 552,227 510,242 468,227" class="iso-top-indigo" />
<polygon points="468,227 510,242 510,254 468,239" class="iso-left-indigo" />
<polygon points="510,242 552,227 552,239 510,254" class="iso-right-indigo" />
<polygon points="510,192 552,207 510,222 468,207" class="iso-top-teal" />
<polygon points="468,207 510,222 510,238 468,223" class="iso-left-teal" />
<polygon points="510,222 552,207 552,223 510,238" class="iso-right-teal" />
<polygon points="510,158 552,173 510,188 468,173" class="iso-top-teal" />
<polygon points="468,173 510,188 510,214 468,199" class="iso-left-teal" />
<polygon points="510,188 552,173 552,199 510,214" class="iso-right-teal" />
<text x="510" y="177" text-anchor="middle" fill="var(--bqd-ink)" font-size="10" font-weight="780" class="k8s-iso-mono">Compact</text>
<line x1="556" y1="184" x2="574" y2="184" stroke="var(--bqd-tone-emerald)" stroke-width="1.2" stroke-dasharray="3 3" />
<text x="579" y="188" fill="var(--bqd-ink)" font-size="10.6" font-weight="720" class="k8s-iso-mono">CompactJob proto</text>
<line x1="556" y1="210" x2="574" y2="210" stroke="var(--bqd-tone-emerald)" stroke-width="1.2" stroke-dasharray="3 3" />
<text x="579" y="214" fill="var(--bqd-ink)" font-size="10.6" font-weight="720" class="k8s-iso-mono">Flat heap cols</text>
<line x1="556" y1="234" x2="574" y2="234" stroke="var(--bqd-tone-indigo)" stroke-width="1.2" stroke-dasharray="3 3" />
<text x="579" y="238" fill="var(--bqd-ink)" font-size="10.6" font-weight="720" class="k8s-iso-mono">Float64(128)</text>
<line x1="556" y1="256" x2="574" y2="256" stroke="var(--bqd-line-strong)" stroke-width="1.2" stroke-dasharray="3 3" />
<text x="579" y="260" fill="var(--bqd-ink)" font-size="10.6" font-weight="720" class="k8s-iso-mono">Frozen flyweight</text>
<text x="440" y="301" fill="var(--bqd-tone-emerald)" font-size="10.8" font-weight="760" class="k8s-iso-mono">JS Heap: 536.0 MiB (562 B/job, -61.8%)</text>
</g>
<g stroke-width="1.2">
<rect x="12" y="328" width="178" height="104" rx="10" fill="var(--bqd-panel)" stroke="var(--bqd-tone-emerald)" stroke-opacity="0.55" />
<text x="24" y="350" fill="var(--bqd-tone-emerald)" font-size="10" font-weight="760" class="k8s-iso-mono">1M QUEUED RSS</text>
<text x="24" y="380" fill="var(--bqd-ink)" font-size="22" font-weight="800">-60.5%</text>
<text x="24" y="401" fill="var(--bqd-muted)" font-size="9.8" class="k8s-iso-mono">1,965.5 -&gt; 775.9 MiB</text>
<text x="24" y="420" fill="var(--bqd-tone-emerald)" font-size="10" font-weight="740" class="k8s-iso-mono">784 B/job (2.59x)</text>
<rect x="198" y="328" width="178" height="104" rx="10" fill="var(--bqd-panel)" stroke="var(--bqd-tone-indigo)" stroke-opacity="0.55" />
<text x="210" y="350" fill="var(--bqd-tone-indigo)" font-size="10" font-weight="760" class="k8s-iso-mono">GC HEAP OBJECTS</text>
<text x="210" y="380" fill="var(--bqd-ink)" font-size="22" font-weight="800">-79.7%</text>
<text x="210" y="401" fill="var(--bqd-muted)" font-size="9.8" class="k8s-iso-mono">25.04 -&gt; 5.08 / job</text>
<text x="210" y="420" fill="var(--bqd-tone-indigo)" font-size="10" font-weight="740" class="k8s-iso-mono">4.93x fewer marks</text>
<rect x="384" y="328" width="178" height="104" rx="10" fill="var(--bqd-panel)" stroke="var(--bqd-tone-pink)" stroke-opacity="0.55" />
<text x="396" y="350" fill="var(--bqd-tone-pink)" font-size="10" font-weight="760" class="k8s-iso-mono">TCP 10K/S P99</text>
<text x="396" y="380" fill="var(--bqd-ink)" font-size="22" font-weight="800">-64.6%</text>
<text x="396" y="401" fill="var(--bqd-muted)" font-size="9.8" class="k8s-iso-mono">70.73 -&gt; 25.02 ms</text>
<text x="396" y="420" fill="var(--bqd-tone-pink)" font-size="10" font-weight="740" class="k8s-iso-mono">p95: 36.3 -&gt; 14.3 ms</text>
<rect x="570" y="328" width="178" height="104" rx="10" fill="var(--bqd-panel)" stroke="var(--bqd-tone-amber)" stroke-opacity="0.55" />
<text x="582" y="350" fill="var(--bqd-tone-amber)" font-size="10" font-weight="760" class="k8s-iso-mono">1M BULK PUSH</text>
<text x="582" y="380" fill="var(--bqd-ink)" font-size="22" font-weight="800">+24.7%</text>
<text x="582" y="401" fill="var(--bqd-muted)" font-size="9.8" class="k8s-iso-mono">1.19M -&gt; 1.48M/s</text>
<text x="582" y="420" fill="var(--bqd-tone-amber)" font-size="10" font-weight="740" class="k8s-iso-mono">100K drain: +8.4%</text>
</g>
</svg>
</div>
<figcaption class="k8s-iso-caption"><strong>Measured before vs after on native macOS (Bun 1.4.5):</strong> cutting <code>~20</code> redundant heap allocations per queued job (<code>25.04</code> to <code>5.08</code>) brought bunqueue's 1M-job in-memory RSS down from <code>1,965.5 MiB</code> to <strong><code>775.9 MiB</code> (<code>784 B/job</code>, <code>-1.16 GiB</code>)</strong> while accelerating bulk throughput by <code>+24.7%</code> and cutting TCP <code>p99</code> latency by <code>-64.6%</code>.</figcaption>
</figure>

## Where 25.04 heap objects per job actually came from

Before optimizing, we profiled a 200,000-job snapshot in JavaScriptCore (`bun:jsc`'s `heapStats()`) during our local `0def20f6` profiling session. The breakdown was unambiguous:

- **`1,601,988` `Object` instances** (~8 per job): every queued job allocated a 47-property plain `Job` object (even when 36 optional fields were still at their defaults), a `{ state: 'waiting', timestamp }` timeline entry, a `HeapEntry` wrapper, an `IndexedJob` wrapper, a `SkipList` node, a temporal entry object, and a `{ type: 'queue', shardIdx, queueName }` `JobLocation` wrapper.
- **`1,200,268` `Array` instances** (~6 per job): fresh empty arrays for `dependsOn: []`, `childrenIds: []`, `tags: []`, a 1-element `timeline: [...]` array, and per-node `next[]` level arrays in `TemporalIndex`'s `SkipList`.
- **`200,005` `BigInt` allocations** (1 per job): `IndexedPriorityQueue` used a monotonic `bigint` generation counter on every single heap entry.

In JavaScriptCore, every one of those `25` objects is not just extra bytes: it is another node the concurrent marker must trace on every full GC cycle, directly inflating tail pickup latency under sustained load.

## Pillar 1: `CompactJob`: hot slots inline, 36 defaults on the prototype

Most queued jobs carry only a handful of hot own fields (`id`, `name`, `queue`, `data`, `priority`, `createdAt`, `runAt`, `startedAt`, `attempts`, `lastHeartbeat`, plus their initial timeline slots). The remaining 36 fields (`maxAttempts`, `backoff`, `completedAt`, `progress`, `progressMessage`, `customId`, `uniqueKey`, `parentId`, `groupId`, `repeat`, `stackTraceLimit`, empty arrays, etc.) remain at their defaults unless explicitly overridden at admission time.

`CompactJob` (`src/domain/job/compactJob.ts`) keeps the hot scheduling fields as own inline slots, stores the initial timeline entry directly in two primitive slots (`_tlState`, `_tlTs`) alongside a lazy `_tl` array slot (`undefined` until expanded) instead of allocating an array plus an object, and inherits every unchanged default from `CompactJob.prototype`, using shared frozen `EMPTY_JOB_IDS` and `EMPTY_TAGS` constants.

<figure class="bqd not-content k8s-iso">
<div class="k8s-iso-head">
<span class="k8s-iso-eyebrow">Pillar 1 · CompactJob Representation</span>
<p class="k8s-iso-title">From 6+ Heap Allocations per Job to Hot Inline Slots + Shared Prototype</p>
</div>
<div class="k8s-iso-body">
<svg class="k8s-iso-svg" viewBox="0 0 760 368" role="img" aria-labelledby="ram-iso-compactjob-title">
<title id="ram-iso-compactjob-title">2.5D isometric anatomy comparing a 47-field plain Job object with separate empty arrays and timeline objects against CompactJob with inline hot slots, shared prototype defaults, and wire-identical materialization</title>
<rect x="12" y="10" width="328" height="348" rx="12" fill="var(--bqd-panel)" stroke="var(--bqd-tone-rose)" stroke-opacity="0.45" stroke-width="1.2" />
<text x="26" y="34" fill="var(--bqd-tone-rose)" font-size="10.8" font-weight="780" class="k8s-iso-mono">BEFORE · 6+ ALLOCS / JOB</text>
<g stroke-width="1.2">
<polygon points="98,60 158,80 98,100 38,80" class="iso-top-rose" />
<polygon points="38,80 98,100 98,148 38,128" class="iso-left-rose" />
<polygon points="98,100 158,80 158,128 98,148" class="iso-right-rose" />
<text x="98" y="84" text-anchor="middle" fill="var(--bqd-ink)" font-size="11.2" font-weight="760">Plain Job</text>
<text x="172" y="76" fill="var(--bqd-tone-rose)" font-size="10.2" font-weight="740" class="k8s-iso-mono">47 own slots</text>
<text x="172" y="94" fill="var(--bqd-body)" font-size="10" class="k8s-iso-mono">36 defaults/push</text>
<text x="172" y="114" fill="var(--bqd-tone-rose)" font-size="9.8" font-weight="720" class="k8s-iso-mono">out-of-line slots</text>
<path d="M 80 142 L 66 184" stroke="var(--bqd-tone-rose)" stroke-width="1.3" stroke-dasharray="3 3" />
<path d="M 98 148 L 166 184" stroke="var(--bqd-tone-rose)" stroke-width="1.3" stroke-dasharray="3 3" />
<path d="M 122 140 L 266 184" stroke="var(--bqd-tone-rose)" stroke-width="1.3" stroke-dasharray="3 3" />
<polygon points="68,184 114,199 68,214 22,199" class="iso-top-amber" />
<polygon points="22,199 68,214 68,230 22,215" class="iso-left-amber" />
<polygon points="68,214 114,199 114,215 68,230" class="iso-right-amber" />
<text x="68" y="203" text-anchor="middle" fill="var(--bqd-ink)" font-size="9.6" font-weight="740" class="k8s-iso-mono">deps[]</text>
<polygon points="172,184 222,199 172,214 122,199" class="iso-top-amber" />
<polygon points="122,199 172,214 172,230 122,215" class="iso-left-amber" />
<polygon points="172,214 222,199 222,215 172,230" class="iso-right-amber" />
<text x="172" y="203" text-anchor="middle" fill="var(--bqd-ink)" font-size="9.6" font-weight="740" class="k8s-iso-mono">kids[]</text>
<polygon points="278,184 326,199 278,214 230,199" class="iso-top-amber" />
<polygon points="230,199 278,214 278,230 230,215" class="iso-left-amber" />
<polygon points="278,214 326,199 326,215 278,230" class="iso-right-amber" />
<text x="278" y="203" text-anchor="middle" fill="var(--bqd-ink)" font-size="9.6" font-weight="740" class="k8s-iso-mono">tags[]</text>
<polygon points="172,250 258,270 172,290 86,270" class="iso-top-pink" />
<polygon points="86,270 172,290 172,308 86,288" class="iso-left-pink" />
<polygon points="172,290 258,270 258,288 172,308" class="iso-right-pink" />
<text x="172" y="274" text-anchor="middle" fill="var(--bqd-ink)" font-size="10.2" font-weight="740" class="k8s-iso-mono">timeline[ &#123;s, ts&#125; ]</text>
<text x="26" y="340" fill="var(--bqd-tone-rose)" font-size="10.2" font-weight="740" class="k8s-iso-mono">6M+ objects/1M jobs pre-queue</text>
</g>
<rect x="354" y="10" width="394" height="348" rx="12" fill="var(--bqd-panel)" stroke="var(--bqd-tone-emerald)" stroke-opacity="0.55" stroke-width="1.2" />
<text x="370" y="34" fill="var(--bqd-tone-emerald)" font-size="10.8" font-weight="780" class="k8s-iso-mono">AFTER · COMPACTJOB + PROTOTYPE</text>
<g stroke-width="1.2">
<polygon points="448,60 518,80 448,100 378,80" class="iso-top-teal" />
<polygon points="378,80 448,100 448,126 378,106" class="iso-left-teal" />
<polygon points="448,100 518,80 518,106 448,126" class="iso-right-teal" />
<text x="448" y="84" text-anchor="middle" fill="var(--bqd-ink)" font-size="11" font-weight="780">CompactJob</text>
<text x="532" y="68" fill="var(--bqd-tone-emerald)" font-size="9.8" font-weight="740" class="k8s-iso-mono">hot own slots only</text>
<text x="532" y="85" fill="var(--bqd-body)" font-size="9.8" class="k8s-iso-mono">id, queue, data, prio</text>
<text x="532" y="102" fill="var(--bqd-body)" font-size="9.8" class="k8s-iso-mono">createdAt, runAt, att</text>
<text x="532" y="119" fill="var(--bqd-tone-emerald)" font-size="9.8" font-weight="740" class="k8s-iso-mono">_tlState + _tlTs inline</text>
<path d="M 448 128 L 448 164" class="iso-flow" stroke="var(--bqd-tone-indigo)" />
<circle r="3" fill="var(--bqd-tone-indigo)">
<animateMotion dur="1.5s" repeatCount="indefinite" path="M 448 128 L 448 164" />
</circle>
<text x="462" y="150" fill="var(--bqd-tone-indigo)" font-size="9.6" font-weight="740" class="k8s-iso-mono">[[Prototype]] (1x shared)</text>
<polygon points="452,164 536,188 452,212 368,188" class="iso-top-indigo" />
<polygon points="368,188 452,212 452,232 368,208" class="iso-left-indigo" />
<polygon points="452,212 536,188 536,208 452,232" class="iso-right-indigo" />
<text x="452" y="185" text-anchor="middle" fill="var(--bqd-ink)" font-size="10.5" font-weight="760">Prototype</text>
<text x="452" y="200" text-anchor="middle" fill="var(--bqd-tone-indigo)" font-size="9.5" font-weight="720" class="k8s-iso-mono">36 defaults</text>
<path d="M 538 188 L 584 188" class="iso-flow" stroke="var(--bqd-tone-emerald)" />
<circle r="3" fill="var(--bqd-tone-emerald)">
<animateMotion dur="1.5s" begin="0.3s" repeatCount="indefinite" path="M 538 188 L 584 188" />
</circle>
<polygon points="660,162 736,188 660,214 584,188" class="iso-top-teal" />
<polygon points="584,188 660,214 660,234 584,208" class="iso-left-teal" />
<polygon points="660,214 736,188 736,208 660,234" class="iso-right-teal" />
<text x="660" y="184" text-anchor="middle" fill="var(--bqd-ink)" font-size="10.5" font-weight="760">Wire / API</text>
<text x="660" y="199" text-anchor="middle" fill="var(--bqd-tone-emerald)" font-size="9.5" font-weight="720" class="k8s-iso-mono">47 fields</text>
<rect x="370" y="254" width="362" height="90" rx="8" fill="var(--bqd-canvas)" stroke="var(--bqd-line)" stroke-width="1" />
<text x="384" y="276" fill="var(--bqd-ink)" font-size="10.4" font-weight="740" class="k8s-iso-mono">Zero-leak boundary invariants:</text>
<text x="384" y="296" fill="var(--bqd-body)" font-size="9.6" class="k8s-iso-mono">• toJSON + MSGPACK_REWRITE_SOURCE parity</text>
<text x="384" y="314" fill="var(--bqd-body)" font-size="9.6" class="k8s-iso-mono">• createJob / getNextJob =&gt; mutable []</text>
<text x="384" y="332" fill="var(--bqd-tone-emerald)" font-size="9.6" font-weight="720" class="k8s-iso-mono">• all internal spreads use cloneJob()</text>
</g>
</svg>
</div>
<figcaption class="k8s-iso-caption"><strong>Hidden-class compact storage without API leakage:</strong> internal queue storage uses <code>createCompactJob()</code>, while JSON/MessagePack serialization (including non-byte <code>TypedArray</code> and <code>DataView</code> rewriting via <code>MSGPACK_REWRITE_SOURCE</code>), public <code>createJob()</code>, and embedded <code>Worker.getNextJob()</code> materialize full 47-field plain objects with fresh mutable arrays.</figcaption>
</figure>

Two subtle edge cases surfaced during adversarial review and were closed cleanly:

1. **Non-byte `ArrayBufferView` serialization (`BigInt64Array`, `Float64Array`, `DataView`):** `msgpackr` calls `toJSON()` on class instances, but our binary-view pre-rewriter (`src/shared/msgpackByteViewRewrite.ts`) intentionally skips opaque class instances. Adding an opt-in `MSGPACK_REWRITE_SOURCE` symbol hook on `CompactJob.prototype` restored **byte-for-byte identical** frames across TCP, SQLite DLQ, and PostgreSQL with zero overhead on normal frames.
2. **Zero prototype leakage on public or internal clones:** Every internal `{ ...job }` spread across `src/application/` and `src/infrastructure/persistence/postgres/` was replaced with `cloneJob(job, overrides)`, and embedded `Worker.getNextJob()` (`src/client/worker/runtime/manual.ts`) materializes via `materializeJob(job)` so user code always receives standard mutable arrays and never sees internal `_tl*` slots.

## Pillars 2, 3 & 4: Flat column heap, chunked temporal index, and flyweight locations

Shrinking the `Job` object alone removes ~6 allocations per job. The other ~14 allocations lived inside the three index structures wrapping every queued job:

- **Pillar 2 (`PriorityHeapStorage` in `src/domain/queue/priorityHeapStorage.ts`, `priorityQueue.ts`):** Replaced per-entry `HeapEntry` objects, `IndexedJob` wrappers, and `BigInt` generation counters with five parallel column arrays (`jobId[]`, `priority[]`, `runAt[]`, `lifo[]`, `gen[]`), lazy sparse `genOverride` (deleted immediately on `pop()`/`remove()` so steady-state memory stays bounded), per-ID `staleCounts` on default queues (preserving exact `getStaleRatio()` and `compact()` behavior without ever losing re-pushed or updated jobs), and zero-allocation scratch `HeapEntry` adapters for custom `GroupScheduler` comparators.
- **Pillar 3 (Chunked `TemporalIndex` in `src/domain/queue/temporalChunk.ts`, `temporalIndex.ts`):** Replaced the per-queue pointer-heavy `SkipList` (one node + one `next[]` level array + one entry wrapper per job) with sorted **128-entry chunks** backed by a dense `Float64Array(128)` timestamp buffer and a parallel `JobId[]` array, with head-cursor compaction on FIFO drain and 64/64 splits for out-of-order timestamps.
- **Pillar 4 (`JobLocation` flyweights in `src/domain/queue/jobLocation.ts`):** Interned frozen `{ type: 'queue', shardIdx, queueName }` and `{ type: 'dlq', queueName }` descriptors across queue admission and all `7` DLQ index sites (bounded at `16,384` entries). Crucially, **`type: 'processing'` locations are NEVER interned**: every pull still allocates a fresh per-delivery object so `clientOwnership.ts` and `cleanupTasks.ts` preserve strict delivery-identity fencing.

<figure class="bqd not-content k8s-iso">
<div class="k8s-iso-head">
<span class="k8s-iso-eyebrow">Pillars 2, 3 &amp; 4 · Structural Index Redesign</span>
<p class="k8s-iso-title">Parallel Heap Columns, 128-Entry Float64Array Chunks &amp; Fencing-Safe Flyweights</p>
</div>
<div class="k8s-iso-body">
<svg class="k8s-iso-svg" viewBox="0 0 760 400" role="img" aria-labelledby="ram-iso-indexes-title">
<title id="ram-iso-indexes-title">2.5D isometric three-pillar comparison of PriorityHeapStorage parallel column arrays, Float64Array 128-entry TemporalIndex chunks, and frozen queue/dlq JobLocation flyweights preserving fresh processing identity</title>
<rect x="12" y="10" width="238" height="380" rx="11" fill="var(--bqd-panel)" stroke="var(--bqd-line)" stroke-width="1.2" />
<text x="26" y="34" fill="var(--bqd-tone-emerald)" font-size="10.5" font-weight="780" class="k8s-iso-mono">PILLAR 2 · PRIORITY HEAP</text>
<g stroke-width="1.15">
<text x="26" y="58" fill="var(--bqd-tone-rose)" font-size="9.6" font-weight="740" class="k8s-iso-mono">BEFORE: 3 ALLOCS/JOB</text>
<polygon points="74,70 116,84 74,98 32,84" class="iso-top-rose" />
<polygon points="32,84 74,98 74,114 32,100" class="iso-left-rose" />
<polygon points="74,98 116,84 116,100 74,114" class="iso-right-rose" />
<text x="74" y="88" text-anchor="middle" fill="var(--bqd-ink)" font-size="9.5" font-weight="740" class="k8s-iso-mono">Entry</text>
<polygon points="178,70 226,84 178,98 130,84" class="iso-top-pink" />
<polygon points="130,84 178,98 178,114 130,100" class="iso-left-pink" />
<polygon points="178,98 226,84 226,100 178,114" class="iso-right-pink" />
<text x="178" y="88" text-anchor="middle" fill="var(--bqd-ink)" font-size="9.5" font-weight="740" class="k8s-iso-mono">Indexed</text>
<text x="131" y="134" text-anchor="middle" fill="var(--bqd-tone-rose)" font-size="9.6" class="k8s-iso-mono">+ BigInt gen / push</text>
<path d="M 131 144 L 131 172" class="iso-flow" stroke="var(--bqd-tone-emerald)" />
<circle r="2.8" fill="var(--bqd-tone-emerald)">
<animateMotion dur="1.4s" repeatCount="indefinite" path="M 131 144 L 131 172" />
</circle>
<text x="26" y="190" fill="var(--bqd-tone-emerald)" font-size="9.6" font-weight="760" class="k8s-iso-mono">AFTER: FLAT COLUMNS</text>
<rect x="26" y="202" width="38" height="86" rx="5" class="iso-top-teal" />
<text x="45" y="249" text-anchor="middle" fill="var(--bqd-ink)" font-size="9.5" font-weight="760" class="k8s-iso-mono">id</text>
<rect x="69" y="202" width="38" height="86" rx="5" class="iso-top-teal" />
<text x="88" y="249" text-anchor="middle" fill="var(--bqd-ink)" font-size="9.5" font-weight="760" class="k8s-iso-mono">prio</text>
<rect x="112" y="202" width="38" height="86" rx="5" class="iso-top-teal" />
<text x="131" y="249" text-anchor="middle" fill="var(--bqd-ink)" font-size="9.5" font-weight="760" class="k8s-iso-mono">run</text>
<rect x="155" y="202" width="38" height="86" rx="5" class="iso-top-teal" />
<text x="174" y="249" text-anchor="middle" fill="var(--bqd-ink)" font-size="9.5" font-weight="760" class="k8s-iso-mono">lifo</text>
<rect x="198" y="202" width="38" height="86" rx="5" class="iso-top-indigo" />
<text x="217" y="249" text-anchor="middle" fill="var(--bqd-ink)" font-size="9.5" font-weight="760" class="k8s-iso-mono">gen</text>
<text x="26" y="314" fill="var(--bqd-body)" font-size="9.6" class="k8s-iso-mono">0 per-job wrappers</text>
<text x="26" y="334" fill="var(--bqd-body)" font-size="9.6" class="k8s-iso-mono">Sparse genOverride</text>
<text x="26" y="354" fill="var(--bqd-body)" font-size="9.6" class="k8s-iso-mono">Per-ID staleCounts</text>
<text x="26" y="376" fill="var(--bqd-tone-emerald)" font-size="9.8" font-weight="760" class="k8s-iso-mono">35,000-op fuzz: 0 diffs</text>
</g>
<rect x="261" y="10" width="238" height="380" rx="11" fill="var(--bqd-panel)" stroke="var(--bqd-line)" stroke-width="1.2" />
<text x="275" y="34" fill="var(--bqd-tone-indigo)" font-size="10.5" font-weight="780" class="k8s-iso-mono">PILLAR 3 · TEMPORAL</text>
<g stroke-width="1.15">
<text x="275" y="58" fill="var(--bqd-tone-rose)" font-size="9.6" font-weight="740" class="k8s-iso-mono">BEFORE: SKIPLIST</text>
<polygon points="306,74 334,85 306,96 278,85" class="iso-top-amber" />
<polygon points="278,85 306,96 306,110 278,99" class="iso-left-amber" />
<polygon points="306,96 334,85 334,99 306,110" class="iso-right-amber" />
<line x1="336" y1="88" x2="354" y2="88" stroke="var(--bqd-tone-amber)" stroke-width="1.4" />
<polygon points="382,74 410,85 382,96 354,85" class="iso-top-amber" />
<polygon points="354,85 382,96 382,110 354,99" class="iso-left-amber" />
<polygon points="382,96 410,85 410,99 382,110" class="iso-right-amber" />
<line x1="412" y1="88" x2="430" y2="88" stroke="var(--bqd-tone-amber)" stroke-width="1.4" />
<polygon points="458,74 486,85 458,96 430,85" class="iso-top-amber" />
<polygon points="430,85 458,96 458,110 430,99" class="iso-left-amber" />
<polygon points="458,96 486,85 486,99 458,110" class="iso-right-amber" />
<text x="380" y="134" text-anchor="middle" fill="var(--bqd-tone-rose)" font-size="9.6" class="k8s-iso-mono">Node + next[] / job</text>
<path d="M 380 144 L 380 172" class="iso-flow" stroke="var(--bqd-tone-indigo)" />
<circle r="2.8" fill="var(--bqd-tone-indigo)">
<animateMotion dur="1.4s" begin="0.2s" repeatCount="indefinite" path="M 380 144 L 380 172" />
</circle>
<text x="275" y="190" fill="var(--bqd-tone-indigo)" font-size="9.6" font-weight="760" class="k8s-iso-mono">AFTER: 128-CHUNKS</text>
<polygon points="380,200 484,224 380,248 276,224" class="iso-top-indigo" />
<polygon points="276,224 380,248 380,270 276,246" class="iso-left-indigo" />
<polygon points="380,248 484,224 484,246 380,270" class="iso-right-indigo" />
<text x="380" y="223" text-anchor="middle" fill="var(--bqd-ink)" font-size="10.2" font-weight="760" class="k8s-iso-mono">Float64(128)</text>
<text x="380" y="237" text-anchor="middle" fill="var(--bqd-tone-indigo)" font-size="9.5" font-weight="720" class="k8s-iso-mono">+ JobId[128]</text>
<text x="380" y="290" text-anchor="middle" fill="var(--bqd-muted)" font-size="9.5" class="k8s-iso-mono">~7,813 chunks / 1M jobs</text>
<text x="275" y="314" fill="var(--bqd-body)" font-size="9.6" class="k8s-iso-mono">~128x fewer allocs</text>
<text x="275" y="334" fill="var(--bqd-body)" font-size="9.6" class="k8s-iso-mono">Head-cursor compact</text>
<text x="275" y="354" fill="var(--bqd-body)" font-size="9.6" class="k8s-iso-mono">64/64 OOO splits</text>
<text x="275" y="376" fill="var(--bqd-tone-indigo)" font-size="9.8" font-weight="760" class="k8s-iso-mono">16,000-op fuzz: 0 diffs</text>
</g>
<rect x="510" y="10" width="238" height="380" rx="11" fill="var(--bqd-panel)" stroke="var(--bqd-line)" stroke-width="1.2" />
<text x="524" y="34" fill="var(--bqd-tone-pink)" font-size="10.5" font-weight="780" class="k8s-iso-mono">PILLAR 4 · LOCATION</text>
<g stroke-width="1.15">
<text x="524" y="58" fill="var(--bqd-tone-rose)" font-size="9.6" font-weight="740" class="k8s-iso-mono">BEFORE: 1M CLONES</text>
<polygon points="566,74 606,86 566,98 526,86" class="iso-top-neutral" />
<polygon points="526,86 566,98 566,112 526,100" class="iso-left-neutral" />
<polygon points="566,98 606,86 606,100 566,112" class="iso-right-neutral" />
<polygon points="629,74 669,86 629,98 589,86" class="iso-top-neutral" />
<polygon points="589,86 629,98 629,112 589,100" class="iso-left-neutral" />
<polygon points="629,98 669,86 669,100 629,112" class="iso-right-neutral" />
<polygon points="692,74 732,86 692,98 652,86" class="iso-top-neutral" />
<polygon points="652,86 692,98 692,112 652,100" class="iso-left-neutral" />
<polygon points="692,98 732,86 732,100 692,112" class="iso-right-neutral" />
<text x="629" y="134" text-anchor="middle" fill="var(--bqd-tone-rose)" font-size="9.6" class="k8s-iso-mono">Fresh wrapper / job</text>
<path d="M 629 144 L 629 172" class="iso-flow" stroke="var(--bqd-tone-pink)" />
<circle r="2.8" fill="var(--bqd-tone-pink)">
<animateMotion dur="1.4s" begin="0.4s" repeatCount="indefinite" path="M 629 144 L 629 172" />
</circle>
<text x="524" y="190" fill="var(--bqd-tone-pink)" font-size="9.6" font-weight="760" class="k8s-iso-mono">AFTER: FLYWEIGHTS</text>
<polygon points="578,204 628,220 578,236 528,220" class="iso-top-teal" />
<polygon points="528,220 578,236 578,254 528,238" class="iso-left-teal" />
<polygon points="578,236 628,220 628,238 578,254" class="iso-right-teal" />
<text x="578" y="224" text-anchor="middle" fill="var(--bqd-ink)" font-size="9.5" font-weight="760" class="k8s-iso-mono">queue/dlq</text>
<polygon points="684,204 734,220 684,236 634,220" class="iso-top-pink" />
<polygon points="634,220 684,236 684,254 634,238" class="iso-left-pink" />
<polygon points="684,236 734,220 734,238 684,254" class="iso-right-pink" />
<text x="684" y="224" text-anchor="middle" fill="var(--bqd-ink)" font-size="9.5" font-weight="760" class="k8s-iso-mono">process</text>
<text x="578" y="274" text-anchor="middle" fill="var(--bqd-tone-emerald)" font-size="9.5" font-weight="740" class="k8s-iso-mono">1x frozen</text>
<text x="684" y="274" text-anchor="middle" fill="var(--bqd-tone-pink)" font-size="9.5" font-weight="740" class="k8s-iso-mono">fresh/pull</text>
<text x="524" y="314" fill="var(--bqd-body)" font-size="9.6" class="k8s-iso-mono">16,384 bounded cap</text>
<text x="524" y="334" fill="var(--bqd-body)" font-size="9.6" class="k8s-iso-mono">All 7 DLQ sites wired</text>
<text x="524" y="354" fill="var(--bqd-tone-pink)" font-size="9.6" font-weight="740" class="k8s-iso-mono">Identity fencing safe</text>
<text x="524" y="376" fill="var(--bqd-tone-pink)" font-size="9.6" font-weight="740" class="k8s-iso-mono">(zero ABA reuse)</text>
</g>
</svg>
</div>
<figcaption class="k8s-iso-caption"><strong>Three index structures redesigned without altering scheduling order:</strong> flat parallel column arrays eliminate per-job heap wrappers and <code>BigInt</code> allocations; <code>Float64Array(128)</code> chunks replace pointer-chasing skip lists; and frozen flyweights intern <code>queue</code>/<code>dlq</code> descriptors while keeping <code>processing</code> freshly allocated per delivery for strict identity fencing.</figcaption>
</figure>

## Why cutting heap objects dropped TCP p99 pickup latency by 64.6%

Reducing per-job heap objects from **`25.04`** to **`5.08`** does more than save **`1.16 GiB`** (`1,189.6 MiB`) of RSS and **`867.3 MiB`** of JavaScriptCore heap at 1,000,000 queued jobs. Under sustained TCP worker traffic (`10,000 jobs/s` across 4 workers), every job passing through admission, indexing, pulling, and acknowledgment generates short- and medium-lived allocations.

With ~5x fewer objects allocated per job lifecycle and ~5x fewer live nodes to mark, JavaScriptCore GC cycles shrink dramatically, cutting TCP pickup latency **`p95` from `36.30 ms` to `14.28 ms` (`-60.7%`)** and **`p99` from `70.73 ms` to `25.02 ms` (`-64.6%`)**.

<figure class="bqd not-content k8s-iso">
<div class="k8s-iso-head">
<span class="k8s-iso-eyebrow">GC Pause Compression &amp; Throughput</span>
<p class="k8s-iso-title">TCP 10k/s Pickup Latency, Bulk Throughput &amp; 1M JS Heap (Before vs After)</p>
</div>
<div class="k8s-iso-body">
<svg class="k8s-iso-svg" viewBox="0 0 760 374" role="img" aria-labelledby="ram-iso-gc-title">
<title id="ram-iso-gc-title">2.5D isometric GC pause compression pipeline and proportional before versus after bars for TCP 10k/s pickup latency, 1M bulk enqueue, 100K drain, and 1M JS heap size</title>
<polygon points="380,14 734,68 380,122 26,68" class="iso-platform" stroke-width="1.15" />
<g stroke-width="1.25">
<polygon points="116,40 184,58 116,76 48,58" class="iso-top-rose" />
<polygon points="48,58 116,76 116,94 48,76" class="iso-left-rose" />
<polygon points="116,76 184,58 184,76 116,94" class="iso-right-rose" />
<text x="116" y="62" text-anchor="middle" fill="var(--bqd-ink)" font-size="10.4" font-weight="760" class="k8s-iso-mono">25.04M objs</text>
<path d="M 188 64 L 294 64" class="iso-flow" stroke="var(--bqd-tone-emerald)" />
<circle r="3.4" fill="var(--bqd-tone-emerald)">
<animateMotion dur="1.4s" repeatCount="indefinite" path="M 188 64 L 294 64" />
</circle>
<text x="241" y="53" text-anchor="middle" fill="var(--bqd-tone-emerald)" font-size="9.6" font-weight="760" class="k8s-iso-mono">4.93x fewer</text>
<polygon points="380,40 462,58 380,76 298,58" class="iso-top-teal" />
<polygon points="298,58 380,76 380,94 298,76" class="iso-left-teal" />
<polygon points="380,76 462,58 462,76 380,94" class="iso-right-teal" />
<text x="380" y="62" text-anchor="middle" fill="var(--bqd-ink)" font-size="10.4" font-weight="760" class="k8s-iso-mono">5.08M objs</text>
<path d="M 466 64 L 568 64" class="iso-flow" stroke="var(--bqd-tone-pink)" />
<circle r="3.4" fill="var(--bqd-tone-pink)">
<animateMotion dur="1.4s" begin="0.3s" repeatCount="indefinite" path="M 466 64 L 568 64" />
</circle>
<text x="517" y="53" text-anchor="middle" fill="var(--bqd-tone-pink)" font-size="9.6" font-weight="760" class="k8s-iso-mono">-64.6% p99</text>
<polygon points="642,40 712,58 642,76 572,58" class="iso-top-pink" />
<polygon points="572,58 642,76 642,94 572,76" class="iso-left-pink" />
<polygon points="642,76 712,58 712,76 642,94" class="iso-right-pink" />
<text x="642" y="62" text-anchor="middle" fill="var(--bqd-ink)" font-size="10.4" font-weight="760" class="k8s-iso-mono">25.02 ms</text>
</g>
<rect x="14" y="138" width="358" height="224" rx="10" fill="var(--bqd-panel)" stroke="var(--bqd-line)" stroke-width="1.2" />
<text x="30" y="162" fill="var(--bqd-tone-pink)" font-size="10.6" font-weight="780" class="k8s-iso-mono">TCP 10K/S PICKUP LATENCY</text>
<text x="30" y="190" fill="var(--bqd-ink)" font-size="11" font-weight="700">p95</text>
<text x="356" y="190" text-anchor="end" fill="var(--bqd-tone-emerald)" font-size="10.4" font-weight="760" class="k8s-iso-mono">36.30 -&gt; 14.28 ms (-60.7%)</text>
<rect x="30" y="198" width="154" height="7" rx="3.5" fill="var(--bqd-tone-rose)" opacity="0.45" />
<rect x="30" y="208" width="61" height="7" rx="3.5" fill="var(--bqd-tone-emerald)" />
<text x="30" y="236" fill="var(--bqd-ink)" font-size="11" font-weight="700">p99</text>
<text x="356" y="236" text-anchor="end" fill="var(--bqd-tone-emerald)" font-size="10.4" font-weight="760" class="k8s-iso-mono">70.73 -&gt; 25.02 ms (-64.6%)</text>
<rect x="30" y="244" width="300" height="7" rx="3.5" fill="var(--bqd-tone-rose)" opacity="0.45" />
<rect x="30" y="254" width="106" height="7" rx="3.5" fill="var(--bqd-tone-emerald)" />
<text x="30" y="282" fill="var(--bqd-ink)" font-size="11" font-weight="700">p99.9</text>
<text x="356" y="282" text-anchor="end" fill="var(--bqd-tone-emerald)" font-size="10.4" font-weight="760" class="k8s-iso-mono">74.85 -&gt; 39.30 ms (-47.5%)</text>
<rect x="30" y="290" width="317" height="7" rx="3.5" fill="var(--bqd-tone-rose)" opacity="0.45" />
<rect x="30" y="300" width="166" height="7" rx="3.5" fill="var(--bqd-tone-emerald)" />
<text x="30" y="328" fill="var(--bqd-ink)" font-size="11" font-weight="700">Max</text>
<text x="356" y="328" text-anchor="end" fill="var(--bqd-tone-emerald)" font-size="10.4" font-weight="760" class="k8s-iso-mono">76.48 -&gt; 40.25 ms (-47.4%)</text>
<rect x="30" y="336" width="326" height="7" rx="3.5" fill="var(--bqd-tone-rose)" opacity="0.45" />
<rect x="30" y="346" width="172" height="7" rx="3.5" fill="var(--bqd-tone-emerald)" />
<rect x="388" y="138" width="358" height="224" rx="10" fill="var(--bqd-panel)" stroke="var(--bqd-line)" stroke-width="1.2" />
<text x="404" y="162" fill="var(--bqd-tone-emerald)" font-size="10.6" font-weight="780" class="k8s-iso-mono">THROUGHPUT &amp; 1M HEAP SIZE</text>
<text x="404" y="194" fill="var(--bqd-ink)" font-size="11" font-weight="700">1M Bulk Push</text>
<text x="730" y="194" text-anchor="end" fill="var(--bqd-tone-emerald)" font-size="10.4" font-weight="760" class="k8s-iso-mono">1.19M -&gt; 1.48M/s (+24.7%)</text>
<rect x="404" y="203" width="262" height="7" rx="3.5" fill="var(--bqd-line-strong)" opacity="0.6" />
<rect x="404" y="213" width="326" height="7" rx="3.5" fill="var(--bqd-tone-emerald)" />
<text x="404" y="248" fill="var(--bqd-ink)" font-size="11" font-weight="700">100K Drain</text>
<text x="730" y="248" text-anchor="end" fill="var(--bqd-tone-indigo)" font-size="10.4" font-weight="760" class="k8s-iso-mono">563K -&gt; 610K/s (+8.4%)</text>
<rect x="404" y="257" width="301" height="7" rx="3.5" fill="var(--bqd-line-strong)" opacity="0.6" />
<rect x="404" y="267" width="326" height="7" rx="3.5" fill="var(--bqd-tone-indigo)" />
<text x="404" y="302" fill="var(--bqd-ink)" font-size="11" font-weight="700">1M JS Heap</text>
<text x="730" y="302" text-anchor="end" fill="var(--bqd-tone-amber)" font-size="10.4" font-weight="760" class="k8s-iso-mono">1,403 -&gt; 536 MiB (-61.8%)</text>
<rect x="404" y="311" width="326" height="7" rx="3.5" fill="var(--bqd-tone-rose)" opacity="0.45" />
<rect x="404" y="321" width="125" height="7" rx="3.5" fill="var(--bqd-tone-amber)" />
<text x="404" y="349" fill="var(--bqd-muted)" font-size="9.6" class="k8s-iso-mono">1,471 -&gt; 562 B/job · -867.3 MiB heap</text>
</g>
</svg>
</div>
<figcaption class="k8s-iso-caption"><strong>Fewer live objects directly compress tail latency:</strong> top bars show before (rose/muted) and bottom bars show after (emerald/indigo/amber). Every latency percentile from <code>p95</code> through <code>max</code> dropped by 47%-65% while throughput climbed across both enqueue and drain.</figcaption>
</figure>

## Complete before vs after benchmark results

All measurements below were captured on native macOS with Bun `1.4.5` running the identical workload before and after the `CompactJob` redesign (commit [`0def20f6`](https://github.com/egeominotti/bunqueue/commit/0def20f6044bcfd8f21f3ebc17ddf4769ebdf299), shipping in [`bunqueue v2.9.27`](/blog/bunqueue-v2-9-27/)):

| Metric | Before (`v2.9.26`) | After (`v2.9.27` / `0def20f6`) | Delta |
| --- | ---: | ---: | ---: |
| **1M queued jobs RSS** | `1,965.5 MiB` | **`775.9 MiB`** | **`-60.5%`** (`-1.16 GiB`) |
| **1M queued jobs delta RSS** | `1,937.8 MiB` | **`748.0 MiB`** | **`-61.4%`** |
| **RSS per queued job** | `2,032 B/job` | **`784 B/job`** | **`-61.4%`** (`2.59x` denser) |
| **JS Heap size (1M jobs)** | `1,403.3 MiB` | **`536.0 MiB`** | **`-61.8%`** (`2.62x` smaller) |
| **JS Heap per queued job** | `1,471 B/job` | **`562 B/job`** | **`-61.8%`** |
| **Heap objects per job** | `25.04` | **`5.08`** | **`-79.7%`** (`4.93x` fewer) |
| **1M bulk enqueue throughput** | `1,188,427 jobs/s` (`841 ms`) | **`1,482,418 jobs/s`** (`675 ms`) | **`+24.7%`** faster |
| **100K drain from 1M backlog** | `563,142 jobs/s` (`178 ms`) | **`610,479 jobs/s`** (`164 ms`) | **`+8.4%`** faster |
| **TCP 10k/s pickup latency `p50`** | `9.32 ms` | `9.79 ms` | ~unchanged (`5 ms` wave pacing) |
| **TCP 10k/s pickup latency `p95`** | `36.30 ms` | **`14.28 ms`** | **`-60.7%`** (`2.54x` lower) |
| **TCP 10k/s pickup latency `p99`** | `70.73 ms` | **`25.02 ms`** | **`-64.6%`** (`2.83x` lower) |
| **TCP 10k/s pickup latency `p99.9`** | `74.85 ms` | **`39.30 ms`** | **`-47.5%`** |
| **TCP 10k/s pickup latency `max`** | `76.48 ms` | **`40.25 ms`** | **`-47.4%`** |

## Proving zero business-logic drift

Optimizing core data structures is only worthwhile if every scheduling, wire, and concurrency guarantee remains exact. Before merging `0def20f6` to `main`, the change passed every verification gate with zero modifications to existing test assertions:

- **Targeted invariant suite (`test/compact-job-memory-invariants.test.ts`):** Verifies 47-field JSON/MessagePack wire parity, `Float64Array` / `BigInt64Array` / `DataView` payloads through `MSGPACK_REWRITE_SOURCE` (complementing the existing 9-type `ArrayBufferView` suite `test/repro-typed-array-payload-bytes.test.ts`), fresh mutable arrays on public `createJob()` and embedded `Worker.getNextJob()`, treating `stackTraceLimit: null` as default `10`, `PriorityHeapStorage` churn/stale-drain/custom-comparator bounds, `TemporalIndex` `+Infinity` ordering and chunk drain, and frozen `queue`/`dlq` `JobLocation` flyweights (while existing ownership and cleanup suites keep `processing` identity fencing covered).
- **Adversarial differential fuzzing (pre-commit review probes):** `35,000` randomized operations on `IndexedPriorityQueue` (both default and custom-comparator `GroupScheduler` modes) and `16,000` randomized operations on `TemporalIndex` (including `±Infinity` and head-cursor compaction) against reference oracles with **`0` invariant mismatches.**
- **Property-based model checking (`bun run test:model`):** **`12/12` pass**, **`102,864` assertions** against real TCP and SQLite.
- **Full Linux Docker sandbox (`bun run test:sandbox`) & GitHub Actions CI ([`47768914033`](https://github.com/egeominotti/bunqueue/actions/runs/47768914033)):** `unit` **`12,387/0`**, `tcp` **`553/0`**, `embedded` **`349/0`** (`0` anomalies across all suites), plus PostgreSQL `17`/`18.6`/`19.0` and all four official SDKs green on attempt 1.

## Reproduce it yourself

```typescript
import { heapStats } from 'bun:jsc';
import { QueueManager } from 'bunqueue/queue';

const qm = new QueueManager();
const TOTAL = 1_000_000;
const BATCH = 1_000;

Bun.gc(true);
const rssBefore = process.memoryUsage().rss;
const t0 = performance.now();

for (let i = 0; i < TOTAL; i += BATCH) {
  const jobs = Array.from({ length: BATCH }, (_, j) => ({
    name: 'email',
    data: { to: `user${i + j}@example.com`, template: 'welcome', seq: i + j },
  }));
  await qm.pushBatch('bench-1m', jobs);
}

const pushMs = performance.now() - t0;
Bun.gc(true);
const mem = process.memoryUsage();
const stats = heapStats();

console.log({
  pushJobsPerSec: Math.round((TOTAL / pushMs) * 1000),
  rssMiB: +(mem.rss / 1048576).toFixed(1),
  bytesPerJobRss: Math.round((mem.rss - rssBefore) / TOTAL),
  heapMiB: +(stats.heapSize / 1048576).toFixed(1),
  objectsPerJob: +(stats.objectCount / TOTAL).toFixed(2),
});

qm.shutdown();
```

No configuration flags, no schema migrations, and no API changes are required: every embedded and server deployment gets the 60.5% RAM reduction and 64.6% p99 latency drop automatically.

---

[Read the BullMQ vs bunqueue benchmarks](/guide/bullmq-benchmark/) · [Explore internal data structures](/architecture/) · [View commit 0def20f6 on GitHub](https://github.com/egeominotti/bunqueue/commit/0def20f6044bcfd8f21f3ebc17ddf4769ebdf299) · [Full changelog](/changelog/) · [All posts](/blog/)

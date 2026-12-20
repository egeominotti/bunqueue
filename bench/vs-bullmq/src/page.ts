/**
 * Generates docs/src/content/docs/guide/bullmq-benchmark.mdx directly from
 * docs/src/data/benchmark-vs-bullmq.json (produced by export.ts).
 * Combines 2.5D isometric engineering diagrams, dynamic metric charts,
 * honest architectural trade-offs, and complete plain Markdown tables.
 *
 *   bun src/page.ts
 */
import { readFileSync, writeFileSync } from 'node:fs';
import { fileURLToPath } from 'node:url';
import { advantage, byKey, fmtX, ms, num, ratio, type BenchData } from './pageFormat.ts';

const DATA = fileURLToPath(
  new URL('../../../docs/src/data/benchmark-vs-bullmq.json', import.meta.url)
);
const PAGE = fileURLToPath(
  new URL('../../../docs/src/content/docs/guide/bullmq-benchmark.mdx', import.meta.url)
);

const data = JSON.parse(readFileSync(DATA, 'utf8')) as BenchData;
const v = data.versions;

const date = new Intl.DateTimeFormat('en-US', {
  month: 'long',
  day: 'numeric',
  year: 'numeric',
  timeZone: 'UTC',
}).format(new Date(data.date));

const fp = data.footprint;
const fpRow = (m: 'memory' | 'durable') =>
  fp[m].bunqueue && fp[m].redis
    ? `| ${m === 'memory' ? 'In memory' : 'Durable'} | ${num(fp[m].bunqueue.idleMiB)} MiB | ${num(fp[m].bunqueue.backlogMiB)} MiB | ${num(fp[m].redis.idleMiB)} MiB | ${num(fp[m].redis.backlogMiB)} MiB |`
    : '';

const mBulk = byKey(data.memory, 'add-bulk');
const mConc = byKey(data.memory, 'add-concurrent');
const mDrain4 = byKey(data.memory, 'drain-4');
const mDelay50 = byKey(data.memory, 'delayed-p50');
const mP50_1k = byKey(data.memory, 'latency-1k-p50');
const mP99_1k = byKey(data.memory, 'latency-1k-p99');
const mP99_5k = byKey(data.memory, 'latency-5k-p99');
const mP50_10k = byKey(data.memory, 'latency-10k-p50');
const mP99_10k = byKey(data.memory, 'latency-10k-p99');
const dSerial = byKey(data.durable, 'add-serial');
const dConc = byKey(data.durable, 'add-concurrent');
const dBulk = byKey(data.durable, 'add-bulk');
const dDrain4 = byKey(data.durable, 'drain-4');
const dP50_1k = byKey(data.durable, 'latency-1k-p50');
const dDelay50 = byKey(data.durable, 'delayed-p50');

const dDrain4Factor = 1 / (advantage(dDrain4) ?? 1);
const p99_10kAdv = advantage(mP99_10k) ?? 0;
const p99Note =
  p99_10kAdv >= 1
    ? `At 1,000-10,000 jobs/s open-loop arrival, bunqueue stays sub-millisecond at p50 (\`${ms(mP50_1k.bunqueue!.median)}-${ms(mP50_10k.bunqueue!.median)} ms\` vs \`${ms(mP50_1k.bullmq!.median)}-${ms(mP50_10k.bullmq!.median)} ms\`) and leads p99 at both 1,000/s (\`${ms(mP99_1k.bunqueue!.median)} ms\` vs \`${ms(mP99_1k.bullmq!.median)} ms\`) and 10,000/s (\`${ms(mP99_10k.bunqueue!.median)} ms\` vs \`${ms(mP99_10k.bullmq!.median)} ms\`), while BullMQ + Redis leads p99 at 5,000/s (\`${ms(mP99_5k.bullmq!.median)} ms\` vs \`${ms(mP99_5k.bunqueue!.median)} ms\`).`
    : `At 1,000-10,000 jobs/s open-loop arrival, bunqueue stays sub-millisecond at p50 (\`${ms(mP50_1k.bunqueue!.median)}-${ms(mP50_10k.bunqueue!.median)} ms\`) while BullMQ + Redis keeps tighter p99 tails at 5,000-10,000 jobs/s (\`${ms(mP99_5k.bullmq!.median)}-${ms(mP99_10k.bullmq!.median)} ms\` vs \`${ms(mP99_5k.bunqueue!.median)}-${ms(mP99_10k.bunqueue!.median)} ms\`).`;

const fpMemBq = fp.memory.bunqueue?.backlogMiB ?? 0;
const fpDurBq = fp.durable.bunqueue?.backlogMiB ?? 0;
const fpMemRd = fp.memory.redis?.backlogMiB ?? 0;
const fpDurRd = fp.durable.redis?.backlogMiB ?? 0;
const fpMemRatio = fpMemRd > 0 ? (fpMemBq / fpMemRd).toFixed(2) : '0';
const fpDurRatio = fpDurRd > 0 ? (fpDurBq / fpDurRd).toFixed(2) : '0';
const cpuShort = data.machine.cpu.split(',')[0].trim();

const page = `---
title: 'bunqueue vs BullMQ Benchmark (Redis ${v.redis})'
description: 'Head-to-head benchmark: bunqueue ${v.bunqueue} vs BullMQ ${v.bullmq} on Redis ${v.redis}. Throughput, pickup latency, delayed job accuracy, retries, and 1M-job RAM.'
head:
  - tag: meta
    attrs:
      property: og:image
      content: https://bunqueue.dev/og/guide/bullmq-benchmark.png
---

{/* Generated from docs/src/data/benchmark-vs-bullmq.json. */}

import BenchScorecard from '@components/diagrams/BenchScorecard.astro';
import BenchIsoChart from '@components/diagrams/BenchIsoChart.astro';
import BenchIsoDiagram from '@components/diagrams/BenchIsoDiagram.astro';
import BenchMetricBars from '@components/diagrams/BenchMetricBars.astro';
import BenchCompareTable from '@components/diagrams/BenchCompareTable.astro';

Head-to-head comparison of **bunqueue ${v.bunqueue}** against **BullMQ ${v.bullmq} on Redis ${v.redis}** (measured ${date} on ${cpuShort} with isolated broker and client CPUs, ${data.reps} runs per cell, exact-once delivery verification). Ratios always compare bunqueue against the **faster** of BullMQ on Node.js ${v.node} or Bun ${v.bun}.

<BenchScorecard title="bunqueue ${v.bunqueue} vs BullMQ ${v.bullmq} executive scorecard" />

## In-memory comparison

Both engines run purely in RAM (Redis \`--save '' --appendonly no\`) on isolated broker and client CPUs (${data.machine.pinning}):

<BenchIsoChart
  variant="throughput"
  eyebrow="3D Isometric Throughput · Higher Is Better"
  title="In-memory throughput: bunqueue ${v.bunqueue} vs best BullMQ ${v.bullmq}"
  caption="<strong>Visualizing the gap:</strong> zero-dependency native MessagePack batching and zero Redis Lua round-trips give bunqueue ${ratio(mBulk)} faster bulk add, ${ratio(mConc)} faster 64-in-flight enqueue, and ${ratio(mDrain4)} faster 4-worker drain."
/>

<BenchIsoChart
  variant="precision"
  eyebrow="3D Isometric Timer Accuracy · Lower Is Better"
  title="Delayed job lateness: event-driven timer wheel vs periodic promotion"
  caption="<strong>Why shorter columns win:</strong> bunqueue dispatches delayed jobs via an event-driven timer wheel (${ms(mDelay50.bunqueue!.median)} ms p50) instead of polling a delayed sorted set (${ms(mDelay50.bullmq!.median)} ms p50)."
/>

<BenchMetricBars
  section="memory-pickup"
  title="Pickup latency p50 and p99 from 1,000 to 10,000 jobs/s"
/>

<BenchCompareTable mode="memory" title="Complete in-memory benchmark matrix" />

${p99Note}

## Durable comparison: SQLite WAL vs Redis AOF

Both engines persist to the same NVMe volume: bunqueue SQLite WAL (\`synchronous = NORMAL\`) vs Redis AOF (\`appendonly yes\`, \`appendfsync everysec\`).

<BenchIsoDiagram
  variant="durability"
  eyebrow="Persistence Mechanics · ACID WAL vs 1-Second AOF"
  title="Why SQLite WAL and Redis AOF behave differently under sustained drain"
  caption="<strong>Durability trade-off:</strong> bunqueue commits completed job state into a single ACID SQLite file; Redis appends RESP commands sequentially in memory and calls fsync() once per second."
/>

<BenchMetricBars
  section="durable-throughput"
  title="On-disk throughput"
/>

<BenchCompareTable mode="durable" title="Complete durable benchmark matrix" />

bunqueue leads durable bulk add (\`${num(dBulk.bunqueue!.median)}\` vs \`${num(dBulk.bullmq!.median)} jobs/s\`, \`${ratio(dBulk)}\`), 64-in-flight concurrent add (\`${num(dConc.bunqueue!.median)}\` vs \`${num(dConc.bullmq!.median)} jobs/s\`, \`${ratio(dConc)}\`), serial add (\`${num(dSerial.bunqueue!.median)}\` vs \`${num(dSerial.bullmq!.median)} jobs/s\`, \`${ratio(dSerial)}\`), 1,000/s pickup p50 (\`${ms(dP50_1k.bunqueue!.median)} ms\` vs \`${ms(dP50_1k.bullmq!.median)} ms\`, \`${ratio(dP50_1k)}\`), and delayed precision (\`${ms(dDelay50.bunqueue!.median)} ms\` vs \`${ms(dDelay50.bullmq!.median)} ms\` p50, \`${ratio(dDelay50)}\`), while Redis AOF \`everysec\` drains backlogs faster (\`${num(dDrain4.bullmq!.median)}\` vs \`${num(dDrain4.bunqueue!.median)} jobs/s\`, \`${fmtX(dDrain4Factor)}x\` at 4 workers) and keeps tighter pickup tails at 5,000-10,000 jobs/s by syncing an append log once per second (accepting up to a 1-second window on sudden power loss).

## Broker memory at 1,000,000 queued jobs

<BenchMetricBars
  section="footprint"
  title="Resident memory (RSS) with 1,000,000 queued jobs"
/>

| Mode | bunqueue idle | bunqueue with 1M jobs | Redis idle | Redis with 1M jobs |
| --- | ---: | ---: | ---: | ---: |
${fpRow('memory')}
${fpRow('durable')}

Redis C structures use \`${fpMemRatio}x\` less RSS in memory (\`${num(fpMemRd)}\` vs \`${num(fpMemBq)} MiB\`) and \`${fpDurRatio}x\` less in durable mode (\`${num(fpDurRd)}\` vs \`${num(fpDurBq)} MiB\`) per million queued jobs than a JS heap. For multi-million-job durable backlogs across multiple hosts, deploy bunqueue with [PostgreSQL 17-19](/guide/databases/).

## Summary: when to pick each

| Dimension | bunqueue ${v.bunqueue} | BullMQ ${v.bullmq} + Redis ${v.redis} |
| --- | --- | --- |
| Wire protocol & footprint | Zero-dep native MessagePack (\`:6789\`), embedded or 1 binary | Redis RESP + Lua scripts + managed Redis / Cluster |
| Single-node persistence | SQLite WAL, single ACID file (\`~${Math.round(dConc.bunqueue!.median / 1000)}K/s\` add, \`~${(dDrain4.bunqueue!.median / 1000).toFixed(1)}K/s\` 4-worker drain) | Redis AOF \`everysec\` (\`~${(dDrain4.bullmq!.median / 1000).toFixed(1)}K/s\` 4-worker drain, 1s window) |
| Horizontal HA | Stateless brokers over PostgreSQL 17-19 | Redis Sentinel / Redis Cluster |
| Delayed timer accuracy | Event-driven wheel (\`${ms(mDelay50.bunqueue!.median)} ms\` p50) | Periodic sorted-set promotion (\`${ms(mDelay50.bullmq!.median)} ms\` p50) |
| 1M-job broker RSS | \`${num(fpMemBq)} MiB\` RAM / \`${num(fpDurBq)} MiB\` SQLite | \`${num(fpMemRd)} MiB\` RAM / \`${num(fpDurRd)} MiB\` AOF |

## Test rig & reproduction

<BenchIsoDiagram
  variant="rig"
  eyebrow="Test Rig Topology · CPU Isolation"
  title="Isolated broker CPUs vs client CPUs on shared NVMe"
  caption="<strong>Zero noisy-neighbor distortion:</strong> broker and clients run on disjoint taskset CPU sets inside a fresh disposable KVM VM, and every run verifies exact-once delivery."
/>

<details>
<summary>Exact hardware specs, package versions, and CLI reproduction</summary>

- **Hardware:** ${data.machine.cpu}; ${data.machine.memory}; ${data.machine.disk}; ${data.machine.os}.
- **CPU isolation:** ${data.machine.pinning}.
- **Run discipline & provenance:** ${data.machine.shared}.
- **Versions:** bunqueue \`${v.bunqueue}\` (\`RATE_LIMIT_WINDOW_MS=0\`, \`pollTimeout: 5000\`, Bun \`${v.bun}\`, zero runtime deps), BullMQ \`${v.bullmq}\` + \`ioredis ${v.ioredis}\` (Node.js \`${v.node}\` and Bun \`${v.bun}\`), Redis \`${v.redis}\`.
- **Reproduce:** \`cd bench/vs-bullmq && bun install --frozen-lockfile && bun src/run.ts\` (~55-70 min on Linux with Docker and \`taskset\`). Raw JSONL results live in [\`bench/vs-bullmq/results/\`](https://github.com/egeominotti/bunqueue/tree/main/bench/vs-bullmq/results).

</details>

Next: [bunqueue vs BullMQ feature comparison](/guide/comparison/) · [Migrate from BullMQ](/guide/migration/) · [Full Benchmarks](/guide/benchmarks/)
`;

writeFileSync(PAGE, page);
console.log(`wrote ${PAGE}`);

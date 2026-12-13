import type {
  CpuProfileSummary,
  ProfileRuntime,
  ProfileSummaryJson,
  RuntimeProfileOutput,
  WorkloadResult,
} from './types';

function fmtOps(ops: number): string {
  return Math.round(ops).toLocaleString('en-US');
}

function fmtDelta(current: number, prior: number | undefined): string {
  if (prior === undefined || prior <= 0) return 'N/A';
  const pct = ((current - prior) / prior) * 100;
  const sign = pct > 0 ? '+' : '';
  return `${sign}${pct.toFixed(1)}%`;
}

function workloadMap(output?: RuntimeProfileOutput): Map<string, WorkloadResult> {
  const map = new Map<string, WorkloadResult>();
  if (!output) return map;
  for (const w of output.workloads) map.set(w.name, w);
  return map;
}

function collectWorkloadOrder(summary: ProfileSummaryJson): string[] {
  const seen = new Set<string>();
  const order: string[] = [];
  for (const rt of summary.runtimes) {
    const out = summary.results[rt];
    if (!out) continue;
    for (const w of out.workloads) {
      if (!seen.has(w.name)) {
        seen.add(w.name);
        order.push(w.name);
      }
    }
  }
  return order;
}

function renderThroughputTable(
  summary: ProfileSummaryJson,
  order: readonly string[],
  baseline?: ProfileSummaryJson
): string[] {
  const runtimes = summary.runtimes;
  const hasBase = Boolean(baseline);
  const cols: string[] = ['Workload'];
  for (const rt of runtimes) {
    cols.push(`${rt} ops/s`);
    if (hasBase) cols.push(`${rt} delta`);
  }
  const lines = [
    '## Throughput Comparison (ops/sec)',
    '',
    `| ${cols.join(' | ')} |`,
    `| ${cols.map((_, idx) => (idx === 0 ? '---' : '---:')).join(' | ')} |`,
  ];

  const currMaps = new Map<ProfileRuntime, Map<string, WorkloadResult>>();
  const baseMaps = new Map<ProfileRuntime, Map<string, WorkloadResult>>();
  for (const rt of runtimes) {
    currMaps.set(rt, workloadMap(summary.results[rt]));
    if (baseline) baseMaps.set(rt, workloadMap(baseline.results[rt]));
  }

  for (const name of order) {
    const row: string[] = [`\`${name}\``];
    for (const rt of runtimes) {
      const curr = currMaps.get(rt)?.get(name);
      if (!curr) {
        row.push('N/A');
        if (hasBase) row.push('N/A');
        continue;
      }
      row.push(fmtOps(curr.opsPerSec));
      if (hasBase) {
        const prior = baseMaps.get(rt)?.get(name);
        row.push(fmtDelta(curr.opsPerSec, prior?.opsPerSec));
      }
    }
    lines.push(`| ${row.join(' | ')} |`);
  }
  lines.push('');
  return lines;
}

function renderLatencyTable(
  summary: ProfileSummaryJson,
  order: readonly string[],
  baseline?: ProfileSummaryJson
): string[] {
  const runtimes = summary.runtimes;
  const hasBase = Boolean(baseline);
  const cols: string[] = ['Workload'];
  for (const rt of runtimes) {
    cols.push(`${rt} p50/p95/p99 (ms)`);
    if (hasBase) cols.push(`${rt} p95 delta`);
  }
  const lines = [
    '## Latency Comparison (p50 / p95 / p99 ms)',
    '',
    `| ${cols.join(' | ')} |`,
    `| ${cols.map((_, idx) => (idx === 0 ? '---' : '---:')).join(' | ')} |`,
  ];

  const currMaps = new Map<ProfileRuntime, Map<string, WorkloadResult>>();
  const baseMaps = new Map<ProfileRuntime, Map<string, WorkloadResult>>();
  for (const rt of runtimes) {
    currMaps.set(rt, workloadMap(summary.results[rt]));
    if (baseline) baseMaps.set(rt, workloadMap(baseline.results[rt]));
  }

  for (const name of order) {
    const row: string[] = [`\`${name}\``];
    for (const rt of runtimes) {
      const curr = currMaps.get(rt)?.get(name);
      if (!curr) {
        row.push('N/A');
        if (hasBase) row.push('N/A');
        continue;
      }
      row.push(`${curr.p50Ms.toFixed(2)} / ${curr.p95Ms.toFixed(2)} / ${curr.p99Ms.toFixed(2)}`);
      if (hasBase) {
        const prior = baseMaps.get(rt)?.get(name);
        row.push(fmtDelta(curr.p95Ms, prior?.p95Ms));
      }
    }
    lines.push(`| ${row.join(' | ')} |`);
  }
  lines.push('');
  return lines;
}

function renderLeakProofSection(summary: ProfileSummaryJson): string[] {
  const lines = ['## 5-Cycle Leak-Proof Results', ''];
  let any = false;
  for (const rt of summary.runtimes) {
    const lp = summary.results[rt]?.leakProof;
    if (!lp) continue;
    any = true;
    const status = lp.leaked ? 'LEAK (>= 5% drift)' : 'PASS (< 5% drift)';
    lines.push(
      `### ${rt} (${status}, cycle 2 -> 5 drift: ${lp.cycle2To5DriftPct}%, GC forced: ${lp.gcAvailable})`,
      '',
      '| Cycle | RSS (MiB) | Heap Used (MiB) | Active Handles |',
      '| ---: | ---: | ---: | ---: |'
    );
    for (const c of lp.cycles) {
      lines.push(
        `| ${c.cycle} | ${c.rssMiB.toFixed(2)} | ${c.heapUsedMiB.toFixed(2)} | ${c.activeHandles ?? 'N/A'} |`
      );
    }
    lines.push('');
  }
  if (!any) lines.push('No leak-proof cycles recorded.', '');
  return lines;
}

function renderCpuProfile(rt: ProfileRuntime, cpu: CpuProfileSummary): string[] {
  const lines = [
    `### ${rt} (${cpu.file})`,
    '',
    `- Total sampled: ${cpu.totalMs.toFixed(2)} ms | Active: ${cpu.activeMs.toFixed(2)} ms | Idle/Synthetic: ${cpu.idleMs.toFixed(2)} ms | Samples: ${cpu.sampleCount}`,
    '',
    '| # | Function | Location | Self (ms) | Self (%) | Total (ms) | Total (%) | Hits |',
    '| ---: | --- | --- | ---: | ---: | ---: | ---: | ---: |',
  ];
  for (let i = 0; i < cpu.topSelf.length; i++) {
    const r = cpu.topSelf[i];
    const fnSafe = r.fn.replaceAll('|', '/');
    const locSafe = r.location.replaceAll('|', '/');
    lines.push(
      `| ${i + 1} | \`${fnSafe}\` | \`${locSafe}\` | ${r.selfMs.toFixed(2)} | ${r.selfPct.toFixed(1)}% | ${r.totalMs.toFixed(2)} | ${r.totalPct.toFixed(1)}% | ${r.hits} |`
    );
  }
  if (cpu.topSelf.length === 0) {
    lines.push('| - | (no active samples) | - | 0.00 | 0.0% | 0.00 | 0.0% | 0 |');
  }
  lines.push('');
  return lines;
}

export function renderProfileMarkdown(
  summary: ProfileSummaryJson,
  baseline?: ProfileSummaryJson,
  baselinePath?: string
): string {
  const lines: string[] = [
    '# bunqueue-client Multi-Runtime Profile Report',
    '',
    `- Run ID: \`${summary.runId}\``,
    `- Generated: ${summary.generatedAt}`,
    `- Host: ${summary.hostPlatform}`,
    `- Runtimes: ${summary.runtimes.join(', ')}`,
    `- Status: ${summary.ok ? 'PASS' : 'ERRORS'}`,
  ];
  if (baseline) {
    lines.push(`- Baseline: \`${baselinePath ?? baseline.runId}\` (${baseline.generatedAt})`);
  }
  lines.push('');

  lines.push(
    '## Runtime Overview',
    '',
    '| Runtime | Version | Workloads | Wall (ms) | CPU Profile | Heap Profile | Errors |',
    '| --- | --- | ---: | ---: | --- | --- | ---: |'
  );
  for (const rt of summary.runtimes) {
    const out = summary.results[rt];
    if (!out) continue;
    lines.push(
      `| ${rt} | ${out.runtimeVersion} | ${out.workloads.length} | ${out.wallMs.toFixed(1)} | ${out.cpuProfile?.file ?? 'N/A'} | ${out.heapProfileFile ?? 'N/A'} | ${out.errors.length} |`
    );
  }
  lines.push('');

  const order = collectWorkloadOrder(summary);
  lines.push(...renderThroughputTable(summary, order, baseline));
  lines.push(...renderLatencyTable(summary, order, baseline));
  lines.push(...renderLeakProofSection(summary));

  lines.push('## Top-20 CPU Hotspots (by Self Time)', '');
  let anyCpu = false;
  for (const rt of summary.runtimes) {
    const cpu = summary.results[rt]?.cpuProfile;
    if (!cpu) continue;
    anyCpu = true;
    lines.push(...renderCpuProfile(rt, cpu));
  }
  if (!anyCpu) lines.push('No CPU profiles captured.', '');

  const allErrors: string[] = [];
  for (const rt of summary.runtimes) {
    for (const err of summary.results[rt]?.errors ?? []) {
      allErrors.push(`- [${rt}] ${err}`);
    }
  }
  if (allErrors.length > 0) {
    lines.push('## Errors', '', ...allErrors, '');
  }

  return `${lines.join('\n')}\n`;
}

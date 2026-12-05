import rawData from '../data/benchmark-vs-bullmq.json';
import { fmtMs, fmtTimes, metricLead, type BenchDataset, type BenchStat } from './benchFormat';

const data = rawData as unknown as BenchDataset;
const num = (v: number) => Math.round(v).toLocaleString('en-US');

const fmtCell = (unit: 'jobs/s' | 'ms', s: BenchStat | null | undefined) =>
  !s
    ? '-'
    : unit === 'ms'
      ? `${fmtMs(s.median)} ms (${fmtMs(s.min)}-${fmtMs(s.max)})`
      : `${num(s.median)} (${num(s.min)}-${num(s.max)})`;

/** Render a complete plain-Markdown comparison table for llms-full.txt and .md twins. */
export function renderBenchTableMarkdown(mode: string, indent: string): string[] {
  if (mode !== 'memory' && mode !== 'durable') {
    throw new Error(`Unsupported BenchCompareTable mode: ${mode}`);
  }
  const rows = mode === 'durable' ? data.durable : data.memory;
  const lines = [
    '',
    `${indent}| Scenario | bunqueue | BullMQ on Node.js | BullMQ on Bun | bunqueue vs best BullMQ |`,
    `${indent}| --- | --- | --- | --- | --- |`,
  ];
  for (const m of rows) {
    const lead = metricLead(m);
    const ratioStr = !lead
      ? '-'
      : lead.bqLeads
        ? fmtTimes(lead.factor)
        : `BullMQ ${fmtTimes(lead.factor)}`;
    const unit = m.unit === 'ms' ? 'ms, lower better' : 'jobs/s';
    lines.push(
      `${indent}| ${m.title} (${unit}) | ${fmtCell(m.unit, m.bunqueue)} | ${fmtCell(m.unit, m.bullmqNode)} | ${fmtCell(m.unit, m.bullmqBun)} | **${ratioStr}** |`
    );
  }
  lines.push('');
  return lines;
}

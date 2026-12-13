import { existsSync, readFileSync } from 'node:fs';
import { basename } from 'node:path';
import { round2, type CpuHotspotRow, type CpuProfileSummary } from './types';

interface RawCallFrame {
  functionName?: string;
  scriptId?: string;
  url?: string;
  lineNumber?: number;
  columnNumber?: number;
}

interface RawCpuNode {
  id: number;
  callFrame?: RawCallFrame;
  hitCount?: number;
  children?: number[];
}

interface RawCpuProfile {
  nodes?: RawCpuNode[];
  startTime?: number;
  endTime?: number;
  samples?: number[];
  timeDeltas?: number[];
}

const SYNTHETIC_FRAMES = new Set(['(root)', '(idle)', '(program)']);

function normalizeUrl(rawUrl: string): string {
  if (!rawUrl) return '<native>';
  const cleaned = rawUrl.replace(/^file:\/\//, '');
  const pkgIdx = cleaned.indexOf('node_modules/bunqueue-client/');
  if (pkgIdx >= 0) return cleaned.slice(pkgIdx + 'node_modules/'.length);
  const runnerIdx = cleaned.indexOf('profile-runner.mjs');
  if (runnerIdx >= 0) return cleaned.slice(runnerIdx);
  const sdkIdx = cleaned.indexOf('sdk/typescript/');
  if (sdkIdx >= 0) return cleaned.slice(sdkIdx);
  const srcIdx = cleaned.indexOf('/src/');
  if (srcIdx >= 0) return cleaned.slice(srcIdx + 1);
  if (cleaned.startsWith('node:') || cleaned.startsWith('ext:')) return cleaned;
  return basename(cleaned);
}

function formatLocation(frame: RawCallFrame | undefined): string {
  const url = normalizeUrl(frame?.url ?? '');
  const line =
    typeof frame?.lineNumber === 'number' && frame.lineNumber >= 0 ? frame.lineNumber + 1 : 0;
  return line > 0 ? `${url}:${line}` : url;
}

function formatFnName(frame: RawCallFrame | undefined): string {
  const name = frame?.functionName?.trim();
  return name && name.length > 0 ? name : '(anonymous)';
}

function isSynthetic(fnName: string): boolean {
  return SYNTHETIC_FRAMES.has(fnName);
}

interface AggEntry {
  fn: string;
  location: string;
  selfMs: number;
  totalMs: number;
  hits: number;
}

interface SampleWeight {
  nodeId: number;
  deltaMs: number;
  hits: number;
}

function safeDeltaMs(deltaUs: unknown): number {
  return typeof deltaUs === 'number' && Number.isFinite(deltaUs) && deltaUs > 0
    ? deltaUs / 1_000
    : 0;
}

export function parseCpuProfile(filePath: string, topN = 20): CpuProfileSummary | null {
  if (!existsSync(filePath)) return null;
  let raw: RawCpuProfile;
  try {
    const parsed = JSON.parse(readFileSync(filePath, 'utf8')) as unknown;
    if (!parsed || typeof parsed !== 'object') return null;
    raw = parsed as RawCpuProfile;
  } catch {
    return null;
  }
  const nodes = Array.isArray(raw.nodes) ? raw.nodes : [];
  if (nodes.length === 0) return null;

  const nodeById = new Map<number, RawCpuNode>();
  const parentById = new Map<number, number>();
  for (const node of nodes) {
    nodeById.set(node.id, node);
    if (Array.isArray(node.children)) {
      for (const childId of node.children) parentById.set(childId, node.id);
    }
  }

  const samples = Array.isArray(raw.samples) ? raw.samples : [];
  const timeDeltas = Array.isArray(raw.timeDeltas) ? raw.timeDeltas : [];

  const sampleWeights: SampleWeight[] = [];
  let fromSamples = false;
  let preSampleMs = 0;

  if (samples.length > 0 && timeDeltas.length > 0) {
    fromSamples = true;
    const count = Math.min(samples.length, timeDeltas.length);
    let sumUs = 0;
    for (let i = 0; i < count; i++) sumUs += safeDeltaMs(timeDeltas[i]) * 1_000;
    // CDP/V8 timeDeltas[0] is pre-sample delay (t_0 - startTime); samples[i] covers timeDeltas[i+1].
    preSampleMs = safeDeltaMs(timeDeltas[0]);
    const endSpanUs =
      typeof raw.startTime === 'number' && typeof raw.endTime === 'number'
        ? raw.endTime - (raw.startTime + sumUs)
        : 0;
    const tailMs = safeDeltaMs(endSpanUs);
    for (let i = 0; i < count; i++) {
      const deltaMs = i + 1 < count ? safeDeltaMs(timeDeltas[i + 1]) : tailMs;
      sampleWeights.push({ nodeId: samples[i], deltaMs, hits: 1 });
    }
  } else {
    const totalHits = nodes.reduce((sum, n) => sum + Math.max(0, n.hitCount ?? 0), 0);
    const spanMs =
      typeof raw.startTime === 'number' &&
      typeof raw.endTime === 'number' &&
      raw.endTime > raw.startTime
        ? (raw.endTime - raw.startTime) / 1_000
        : totalHits;
    const msPerHit = totalHits > 0 ? spanMs / totalHits : 1;
    for (const node of nodes) {
      const hits = Math.max(0, node.hitCount ?? 0);
      if (hits > 0) sampleWeights.push({ nodeId: node.id, deltaMs: hits * msPerHit, hits });
    }
  }

  let hasIdleSamples = false;
  const positiveDeltas: number[] = [];
  if (fromSamples) {
    for (const { nodeId, deltaMs } of sampleWeights) {
      const fn = formatFnName(nodeById.get(nodeId)?.callFrame);
      if (fn === '(idle)') hasIdleSamples = true;
      else if (deltaMs > 0) positiveDeltas.push(deltaMs);
    }
    positiveDeltas.sort((a, b) => a - b);
  }
  const medianDeltaMs =
    positiveDeltas.length > 0 ? positiveDeltas[Math.floor(positiveDeltas.length / 2)] : 1;
  const jscIdleCapMs = Math.max(medianDeltaMs * 4, 8);

  let totalMs = preSampleMs;
  let idleMs = preSampleMs;
  let sampleCount = 0;
  const agg = new Map<string, AggEntry>();

  const getOrCreate = (fn: string, location: string): AggEntry => {
    const key = `${fn}\u0000${location}`;
    let entry = agg.get(key);
    if (!entry) {
      entry = { fn, location, selfMs: 0, totalMs: 0, hits: 0 };
      agg.set(key, entry);
    }
    return entry;
  };

  for (const { nodeId, deltaMs, hits } of sampleWeights) {
    const leaf = nodeById.get(nodeId);
    if (!leaf) continue;
    totalMs += deltaMs;
    sampleCount += hits;
    const leafFn = formatFnName(leaf.callFrame);
    if (isSynthetic(leafFn)) {
      idleMs += deltaMs;
      continue;
    }

    let activeDeltaMs = deltaMs;
    if (fromSamples && !hasIdleSamples && deltaMs > jscIdleCapMs) {
      // JSC omits (idle) samples across I/O waits and sleeps; excess gap is idle time.
      activeDeltaMs = medianDeltaMs;
      idleMs += deltaMs - medianDeltaMs;
    }

    const leafEntry = getOrCreate(leafFn, formatLocation(leaf.callFrame));
    leafEntry.selfMs += activeDeltaMs;
    leafEntry.hits += hits;

    const visited = new Set<string>();
    let curId: number | undefined = nodeId;
    let guard = 0;
    while (curId !== undefined && guard++ < 512) {
      const curNode = nodeById.get(curId);
      if (!curNode) break;
      const fn = formatFnName(curNode.callFrame);
      if (!isSynthetic(fn)) {
        const loc = formatLocation(curNode.callFrame);
        const key = `${fn}\u0000${loc}`;
        if (!visited.has(key)) {
          visited.add(key);
          getOrCreate(fn, loc).totalMs += activeDeltaMs;
        }
      }
      curId = parentById.get(curId);
    }
  }

  const activeMs = Math.max(0, totalMs - idleMs);
  const denom = activeMs > 0 ? activeMs : totalMs > 0 ? totalMs : 1;

  const toRow = (e: AggEntry): CpuHotspotRow => ({
    fn: e.fn,
    location: e.location,
    selfMs: round2(e.selfMs),
    selfPct: round2((e.selfMs / denom) * 100),
    totalMs: round2(e.totalMs),
    totalPct: round2((e.totalMs / denom) * 100),
    hits: e.hits,
  });

  const rows = [...agg.values()].map(toRow);
  const topSelf = [...rows]
    .filter((r) => r.selfMs > 0 || r.hits > 0)
    .sort((a, b) => b.selfMs - a.selfMs || b.hits - a.hits)
    .slice(0, topN);
  const topTotal = [...rows]
    .filter((r) => r.totalMs > 0)
    .sort((a, b) => b.totalMs - a.totalMs || b.selfMs - a.selfMs)
    .slice(0, topN);

  return {
    file: basename(filePath),
    totalMs: round2(totalMs),
    activeMs: round2(activeMs),
    idleMs: round2(idleMs),
    sampleCount,
    topSelf,
    topTotal,
  };
}

import { afterEach, describe, expect, test } from 'bun:test';
import { mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { findProfileFile } from '../scripts/sdk-profile/cli-helpers';
import { parseCpuProfile } from '../scripts/sdk-profile/cpuprofile-parse';
import { isProfileSummaryOk } from '../scripts/sdk-profile/report';
import {
  validateLeakProof,
  type CpuProfileSummary,
  type LeakProofResult,
  type RuntimeProfileOutput,
} from '../scripts/sdk-profile/types';

const tempDirs: string[] = [];

function makeTempDir(): string {
  const dir = mkdtempSync(join(tmpdir(), 'bq-prof-test-'));
  tempDirs.push(dir);
  return dir;
}

afterEach(() => {
  while (tempDirs.length > 0) {
    const dir = tempDirs.pop();
    if (dir) rmSync(dir, { recursive: true, force: true });
  }
});

describe('cpuprofile-parse', () => {
  test('does not bill pre-sample timeDeltas[0] to samples[0] (Deno/V8 CDP shape)', () => {
    const dir = makeTempDir();
    const profilePath = join(dir, 'deno-tcp.cpuprofile');
    // Reproduces the deno-tcp.cpuprofile shape where timeDeltas[0] (12.118ms) is startup delay
    // before samples[0] (`post`), followed by `(idle)` and two `tryParseJson` samples.
    const profile = {
      nodes: [
        {
          id: 1,
          callFrame: { functionName: '(root)', scriptId: '0', url: '', lineNumber: -1 },
          children: [2, 3, 4],
        },
        {
          id: 2,
          callFrame: { functionName: '(idle)', scriptId: '0', url: '', lineNumber: -1 },
        },
        {
          id: 3,
          callFrame: {
            functionName: 'post',
            scriptId: '1',
            url: 'ext:deno_node/inspector.js',
            lineNumber: 0,
          },
        },
        {
          id: 4,
          callFrame: {
            functionName: 'tryParseJson',
            scriptId: '2',
            url: 'file:///tmp/node_modules/bunqueue-client/dist/index.js',
            lineNumber: 0,
          },
        },
      ],
      startTime: 1_000_000,
      endTime: 1_024_164, // total span = 24.164ms; sum(timeDeltas) = 22.164ms => tail = 2.000ms
      samples: [3, 2, 4, 4],
      timeDeltas: [12_118, 4_601, 2_445, 3_000],
    };
    writeFileSync(profilePath, JSON.stringify(profile), 'utf8');

    const summary = parseCpuProfile(profilePath, 10);
    expect(summary).not.toBeNull();
    expect(summary!.sampleCount).toBe(4);
    expect(summary!.totalMs).toBe(24.16);
    // Active: post gets timeDeltas[1] (4.601ms), tryParseJson gets timeDeltas[3] (3.0ms) + tail (2.0ms) = 5.0ms.
    // Idle: pre-sample timeDeltas[0] (12.118ms) + (idle) sample timeDeltas[2] (2.445ms) = 14.563ms.
    expect(summary!.activeMs).toBe(9.6);
    expect(summary!.idleMs).toBe(14.56);
    expect(summary!.topSelf[0].fn).toBe('tryParseJson');
    expect(summary!.topSelf[0].selfMs).toBe(5);
    expect(summary!.topSelf[0].hits).toBe(2);
    expect(summary!.topSelf[1].fn).toBe('post');
    expect(summary!.topSelf[1].selfMs).toBe(4.6);
    expect(summary!.topSelf[1].hits).toBe(1);
  });

  test('hitCount-only fallback preserves exact hits, sampleCount, and un-clamped hot totals', () => {
    const dir = makeTempDir();
    const profilePath = join(dir, 'hitcount-only.cpuprofile');
    const profile = {
      nodes: [
        {
          id: 1,
          callFrame: { functionName: '(root)', scriptId: '0', url: '', lineNumber: -1 },
          hitCount: 0,
          children: [2, 3],
        },
        {
          id: 2,
          callFrame: {
            functionName: 'readMap',
            scriptId: '2',
            url: 'file:///tmp/node_modules/bunqueue-client/dist/index.js',
            lineNumber: 10,
          },
          hitCount: 120,
        },
        {
          id: 3,
          callFrame: {
            functionName: 'writeString',
            scriptId: '2',
            url: 'file:///tmp/node_modules/bunqueue-client/dist/index.js',
            lineNumber: 20,
          },
          hitCount: 30,
        },
      ],
      startTime: 0,
      endTime: 150_000,
    };
    writeFileSync(profilePath, JSON.stringify(profile), 'utf8');

    const summary = parseCpuProfile(profilePath, 10);
    expect(summary).not.toBeNull();
    expect(summary!.sampleCount).toBe(150);
    expect(summary!.activeMs).toBe(150);
    expect(summary!.idleMs).toBe(0);
    expect(summary!.topSelf[0]).toMatchObject({
      fn: 'readMap',
      selfMs: 120,
      selfPct: 80,
      hits: 120,
    });
    expect(summary!.topSelf[1]).toMatchObject({
      fn: 'writeString',
      selfMs: 30,
      selfPct: 20,
      hits: 30,
    });
  });

  test('returns null cleanly on truncated or invalid JSON instead of throwing', () => {
    const dir = makeTempDir();
    const corruptPath = join(dir, 'corrupt.cpuprofile');
    writeFileSync(corruptPath, '{"nodes": [', 'utf8');
    expect(parseCpuProfile(corruptPath)).toBeNull();
  });
});

describe('profile artifact discovery and fail-closed validation', () => {
  test('findProfileFile never returns a stale file already in beforeSet', () => {
    const dir = makeTempDir();
    const stale = join(dir, 'bun-tcp.cpuprofile');
    writeFileSync(stale, '{}', 'utf8');
    const beforeSet = new Set(['bun-tcp.cpuprofile']);

    expect(findProfileFile(dir, 'bun-tcp.cpuprofile', beforeSet, '.cpuprofile')).toBeNull();

    const fresh = join(dir, 'CPU.new.cpuprofile');
    writeFileSync(fresh, '{}', 'utf8');
    expect(findProfileFile(dir, 'bun-tcp.cpuprofile', beforeSet, '.cpuprofile')).toBe(fresh);
  });

  test('validateLeakProof and isProfileSummaryOk fail closed on leak, missing GC, bad heap, or missing CPU profile', () => {
    const okLeak: LeakProofResult = {
      cycles: [],
      cycle2HeapMiB: 10,
      cycle5HeapMiB: 10.2,
      cycle2To5DriftPct: 2,
      leaked: false,
      gcAvailable: true,
    };
    const fakeCpu: CpuProfileSummary = {
      file: 'bun-tcp.cpuprofile',
      totalMs: 100,
      activeMs: 80,
      idleMs: 20,
      sampleCount: 50,
      topSelf: [],
      topTotal: [],
    };
    const baseOut = (overrides: Partial<RuntimeProfileOutput> = {}): RuntimeProfileOutput => ({
      runtime: 'bun-tcp',
      runtimeVersion: 'bun 1.4.5',
      platform: 'linux-arm64',
      workloads: [],
      leakProof: okLeak,
      errors: [],
      cpuProfile: fakeCpu,
      wallMs: 100,
      ...overrides,
    });

    expect(validateLeakProof(okLeak)).toEqual([]);
    expect(validateLeakProof({ ...okLeak, leaked: true, cycle2To5DriftPct: 7.5 }).length).toBe(1);
    expect(validateLeakProof({ ...okLeak, gcAvailable: false }).length).toBe(1);
    expect(validateLeakProof({ ...okLeak, cycle2HeapMiB: 0 }).length).toBe(1);

    expect(isProfileSummaryOk(['bun-tcp'], { 'bun-tcp': baseOut() })).toBe(true);
    expect(
      isProfileSummaryOk(['bun-tcp'], {
        'bun-tcp': baseOut({ leakProof: { ...okLeak, leaked: true, cycle2To5DriftPct: 6.1 } }),
      })
    ).toBe(false);
    expect(
      isProfileSummaryOk(['bun-tcp'], {
        'bun-tcp': baseOut({ leakProof: { ...okLeak, gcAvailable: false } }),
      })
    ).toBe(false);
    expect(
      isProfileSummaryOk(['bun-tcp'], {
        'bun-tcp': baseOut({ cpuProfile: null }),
      })
    ).toBe(false);
    expect(
      isProfileSummaryOk(['workers'], {
        workers: baseOut({ runtime: 'workers', leakProof: null, cpuProfile: null }),
      })
    ).toBe(true);
  });
});

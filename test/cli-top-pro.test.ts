import { describe, expect, test } from 'bun:test';
import { diffSnapshotEvents } from '../src/cli/top/activity';
import { renderBrailleChart, renderStackedBar } from '../src/cli/top/braille';
import { parsePaletteCommand } from '../src/cli/top/commandPalette';
import { createDemoDataSource } from '../src/cli/top/demo';
import { parseJobInspect } from '../src/cli/top/parseDetails';
import { createThemePalette, nextTheme, parseTheme } from '../src/cli/top/themes';
import type { TopSnapshot } from '../src/cli/top/types';
import { WEBHOOK_EVENTS } from '../src/domain/types/webhook';

function baseSnapshot(overrides: Partial<TopSnapshot> = {}): TopSnapshot {
  return {
    connected: true,
    host: '127.0.0.1',
    port: 6789,
    serverVersion: '2.9.23',
    timestamp: 1_700_000_000_000,
    stats: {
      waiting: 50,
      active: 4,
      delayed: 2,
      completed: 1000,
      dlq: 3,
      totalPushed: 1060,
      totalPulled: 1010,
      totalCompleted: 1000,
      totalFailed: 3,
      uptime: 120,
    },
    throughput: { pushPerSec: 120, pullPerSec: 118, completePerSec: 115, failPerSec: 1 },
    latency: {
      averages: { pushMs: 0.4, pullMs: 0.3, ackMs: 0.5 },
      percentiles: {
        push: { p50: 0.4, p95: 1.0, p99: 2.0 },
        pull: { p50: 0.3, p95: 0.8, p99: 1.5 },
        ack: { p50: 0.5, p95: 1.2, p99: 2.4 },
      },
    },
    memory: { heapUsed: 32, heapTotal: 64, rss: 70 },
    storage: { diskFull: false, error: null, since: null },
    queues: [
      {
        name: 'billing',
        waiting: 50,
        prioritized: 0,
        delayed: 2,
        active: 4,
        dlq: 3,
        paused: false,
      },
    ],
    workers: { total: 1, active: 1, list: [] },
    crons: [],
    webhooks: [],
    ...overrides,
  };
}

describe('bunqueue top pro: themes and Braille area charts', () => {
  test('cycles through all 4 curated themes and produces ANSI-free palette when color=false', () => {
    expect(parseTheme('cyber')).toBe('cyber');
    expect(parseTheme('tokyo')).toBe('tokyo');
    expect(parseTheme('amber')).toBe('amber');
    expect(parseTheme('mono')).toBe('mono');
    expect(nextTheme('cyber')).toBe('tokyo');
    expect(nextTheme('mono')).toBe('cyber');

    const plain = createThemePalette('cyber', false);
    expect(plain.accent).toBe('');
    expect(plain.reset).toBe('');

    const colored = createThemePalette('cyber', true);
    expect(colored.accent).toContain('\x1b[');
  });

  test('renderBrailleChart emits exact dimensions, Braille glyphs, and zero ANSI when plain', () => {
    const series = [0, 50, 120, 400, 900, 1400, 1100, 700, 300, 800, 1600, 1200];
    const failSeries = [0, 0, 10, 40, 20, 0, 5, 15, 60, 10, 0, 5];

    const plainRows = renderBrailleChart(series, failSeries, 24, 4, false, 'cyber');
    expect(plainRows).toHaveLength(4);
    for (const line of plainRows) {
      expect(line).not.toContain('\x1b');
      expect(Bun.stringWidth(line)).toBe(24);
    }
    expect(plainRows.join('')).toMatch(/[\u2800-\u28ff]/);

    const colorRows = renderBrailleChart(series, failSeries, 24, 4, true, 'tokyo');
    expect(colorRows).toHaveLength(4);
    for (const line of colorRows) {
      expect(line).toContain('\x1b[38;2;');
      expect(Bun.stringWidth(line)).toBe(24);
    }
  });

  test('renderStackedBar fits exact width and stays ANSI-free when plain', () => {
    const plain = createThemePalette('cyber', false);
    const bar = renderStackedBar(
      [
        { value: 60, color: plain.cyan },
        { value: 20, color: plain.green },
        { value: 20, color: plain.red },
      ],
      20,
      plain
    );
    expect(bar).not.toContain('\x1b');
    expect(Bun.stringWidth(bar)).toBe(20);
  });
});

describe('bunqueue top pro: snapshot activity diff & k9s command palette', () => {
  test('diffSnapshotEvents detects DLQ spikes, pause transitions, new queues, and queue deltas', () => {
    const prev = baseSnapshot();
    const next = baseSnapshot({
      timestamp: prev.timestamp + 1000,
      queues: [
        {
          name: 'billing',
          waiting: 75,
          prioritized: 0,
          delayed: 2,
          active: 4,
          dlq: 8,
          paused: true,
        },
        {
          name: 'emails',
          waiting: 10,
          prioritized: 0,
          delayed: 0,
          active: 1,
          dlq: 0,
          paused: false,
        },
      ],
      storage: { diskFull: true, error: 'ENOSPC', since: prev.timestamp + 1000 },
    });

    const { events, queueDeltas } = diffSnapshotEvents(prev, next);
    expect(queueDeltas.billing).toBe(25);
    expect(events.some((e) => e.message.includes('DLQ +5') && e.message.includes('billing'))).toBe(
      true
    );
    expect(events.some((e) => e.message.includes('paused') && e.message.includes('billing'))).toBe(
      true
    );
    expect(events.some((e) => e.message.includes('emails'))).toBe(true);
    expect(events.some((e) => e.level === 'error' && e.message.includes('Disk full'))).toBe(true);
  });

  test('parsePaletteCommand parses views, themes, queue ops, compact, and rejects unknown', () => {
    expect(parsePaletteCommand('workers')).toEqual({ kind: 'view', view: 'workers' });
    expect(parsePaletteCommand('wh')).toEqual({ kind: 'view', view: 'webhooks' });
    expect(parsePaletteCommand('act')).toEqual({ kind: 'view', view: 'activity' });
    expect(parsePaletteCommand('dlq billing')).toEqual({ kind: 'dlq', queue: 'billing' });
    expect(parsePaletteCommand('theme amber')).toEqual({ kind: 'theme', theme: 'amber' });
    expect(parsePaletteCommand('pause billing')).toEqual({
      kind: 'pause',
      queue: 'billing',
      pause: true,
    });
    expect(parsePaletteCommand('resume billing')).toEqual({
      kind: 'pause',
      queue: 'billing',
      pause: false,
    });
    expect(parsePaletteCommand('compact')).toEqual({ kind: 'compact' });
    expect(parsePaletteCommand('q')).toEqual({ kind: 'quit' });
    expect(parsePaletteCommand('wf')).toEqual({ kind: 'view', view: 'workflows' });
    expect(parsePaletteCommand('nonsense')).toEqual({
      kind: 'error',
      message:
        'Unknown command ":nonsense". Try :queues, :workers, :crons, :dlq, :webhooks, :activity, :workflows, :nodes, :node <id|all>, :theme, :pause, :compact, :quit',
    });
    expect(parsePaletteCommand('constructor').kind).toBe('error');
    expect(parsePaletteCommand('__proto__').kind).toBe('error');
    expect(parsePaletteCommand('toString').kind).toBe('error');
  });
});

describe('bunqueue top pro: interactive --demo simulator', () => {
  test('generates live waves and supports real pause, limits, push, DLQ retry/purge, and job inspect', async () => {
    const demo = createDemoDataSource();
    const snap1 = await demo.fetchSnapshot();
    const snap2 = await demo.fetchSnapshot();
    expect(snap1.queues.length).toBeGreaterThanOrEqual(4);
    expect(snap1.workers.list.length).toBeGreaterThanOrEqual(3);
    expect(snap1.crons.length).toBeGreaterThanOrEqual(2);
    expect(snap1.webhooks.length).toBeGreaterThanOrEqual(2);
    expect(snap2.timestamp).toBeGreaterThanOrEqual(snap1.timestamp);

    await demo.togglePause('billing-webhooks', true);
    const pausedSnap = await demo.fetchSnapshot();
    expect(pausedSnap.queues.find((q) => q.name === 'billing-webhooks')?.paused).toBe(true);

    await demo.setRateLimit('billing-webhooks', 40);
    await demo.setConcurrency('billing-webhooks', 12);
    const detail = await demo.fetchQueueDetail('billing-webhooks');
    expect(detail.limits?.rateLimit).toBe(40);
    expect(detail.limits?.concurrencyLimit).toBe(12);

    const jobId = await demo.pushJob('billing-webhooks', { test: true });
    expect(jobId.length).toBeGreaterThan(0);

    const triage = await demo.fetchDlqTriage('billing-webhooks', 200);
    expect(triage.clusters.length).toBeGreaterThanOrEqual(2);
    const sampleId = triage.clusters[0].sampleJobIds[0];
    const jobDetail = await demo.fetchJobDetail(sampleId);
    expect(jobDetail.id).toBe(sampleId);
    expect(jobDetail.logs.length).toBeGreaterThan(0);

    const retried = await demo.retryDlqJob('billing-webhooks', sampleId);
    expect(retried).toBe(1);
    const afterTriage = await demo.fetchDlqTriage('billing-webhooks', 200);
    expect(afterTriage.totalInDlq).toBe(triage.totalInDlq - 1);

    // Hyphenated queue job inspect preserves full queue name
    const synthJob = await demo.fetchJobDetail('billing-webhooks-act-1');
    expect(synthJob.queue).toBe('billing-webhooks');

    // Demo webhooks only use valid real WEBHOOK_EVENTS
    const validEvents = new Set<string>(WEBHOOK_EVENTS);
    for (const wh of snap1.webhooks) {
      for (const ev of wh.events) {
        expect(validEvents.has(ev)).toBe(true);
      }
    }

    demo.close();
  });

  test('parseJobInspect handles shared DAG refs, Date, Uint8Array, and true cycles', () => {
    const shared = { region: 'eu-west' };
    const cyclic: Record<string, unknown> = { ok: true };
    cyclic.self = cyclic;
    const job = parseJobInspect(
      {
        ok: true,
        job: {
          id: 'j-dag',
          name: 'sync',
          queue: 'ops',
          state: 'active',
          data: {
            a: shared,
            b: shared,
            when: new Date('2026-01-02T03:04:05.000Z'),
            bytes: new Uint8Array([1, 2, 3, 4]),
            cyclic,
          },
          createdAt: 1_700_000_000_000,
          startedAt: Number.NaN,
        },
      },
      null
    );
    expect(job.startedAt).toBeNull();
    expect(job.dataPreview).toContain('2026-01-02T03:04:05.000Z');
    expect(job.dataPreview).toContain('<Buffer 4 bytes>');
    // Shared non-circular DAG reference must NOT be labeled [Circular]
    const parsed = JSON.parse(job.dataPreview) as {
      a: { region: string };
      b: { region: string };
      cyclic: { self: string };
    };
    expect(parsed.a).toEqual({ region: 'eu-west' });
    expect(parsed.b).toEqual({ region: 'eu-west' });
    expect(parsed.cyclic.self).toBe('[Circular]');
  });
});

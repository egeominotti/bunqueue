import { describe, expect, test } from 'bun:test';
import {
  formatClock,
  formatCountdown,
  formatCount,
  formatMs,
  formatRate,
  formatRelativeAge,
  formatUptime,
  padRight,
  sparkline,
  truncate,
} from '../src/cli/top/ansi';
import { renderStackedBar } from '../src/cli/top/braille';
import { renderFrame } from '../src/cli/top/render';
import { applySnapshot, createInitialState, reduceKey } from '../src/cli/top/state';
import { createThemePalette, lerpRgb } from '../src/cli/top/themes';
import type { DlqTriageSummary, QueueInspectData, TopSnapshot } from '../src/cli/top/types';

function sampleSnapshot(): TopSnapshot {
  return {
    connected: true,
    host: '127.0.0.1',
    port: 6789,
    serverVersion: '2.9.23',
    timestamp: 1_700_000_000_000,
    stats: {
      waiting: 842,
      active: 48,
      delayed: 312,
      completed: 145_200,
      dlq: 420,
      totalPushed: 150_000,
      totalPulled: 148_000,
      totalCompleted: 145_200,
      totalFailed: 420,
      uptime: 15_120,
    },
    throughput: {
      pushPerSec: 1240.4,
      pullPerSec: 1238.1,
      completePerSec: 1210.0,
      failPerSec: 28.1,
    },
    latency: {
      averages: { pushMs: 0.4, pullMs: 0.3, ackMs: 0.5 },
      percentiles: {
        push: { p50: 0.4, p95: 1.1, p99: 2.3 },
        pull: { p50: 0.3, p95: 0.9, p99: 1.8 },
        ack: { p50: 0.5, p95: 1.4, p99: 3.1 },
      },
    },
    memory: { heapUsed: 44, heapTotal: 64, rss: 82 },
    storage: { diskFull: false, error: null, since: null },
    queues: [
      {
        name: 'billing-webhooks',
        waiting: 842,
        prioritized: 12,
        delayed: 40,
        active: 18,
        dlq: 420,
        paused: false,
      },
      {
        name: 'pdf-render',
        waiting: 68,
        prioritized: 0,
        delayed: 82,
        active: 0,
        dlq: 0,
        paused: true,
      },
    ],
    workers: {
      total: 2,
      active: 1,
      list: [
        {
          id: 'w1',
          name: 'billing-worker-1',
          queues: ['billing-webhooks'],
          lastSeen: 1_699_999_998_000,
          activeJobs: 18,
          processedJobs: 4200,
          failedJobs: 12,
        },
        {
          id: 'w2',
          name: 'stale-worker-2',
          queues: ['pdf-render'],
          lastSeen: 1_699_999_000_000,
          activeJobs: 0,
          processedJobs: 300,
          failedJobs: 0,
        },
      ],
    },
    crons: [
      {
        name: 'daily-reconcile',
        queue: 'billing-webhooks',
        schedule: '0 2 * * *',
        repeatEvery: null,
        nextRun: 1_700_003_600_000,
        executions: 42,
      },
    ],
    webhooks: [
      {
        id: 'wh-ops',
        url: 'https://hooks.internal/ops',
        events: ['job.failed'],
        queue: 'billing-webhooks',
        enabled: true,
        successCount: 99,
        failureCount: 1,
        lastTriggered: 1_699_999_990_000,
      },
    ],
  };
}

function sampleState() {
  let state = createInitialState({
    intervalMs: 1000,
    once: false,
    demo: false,
    view: 'queues',
    theme: 'cyber',
    dlqLimit: 200,
  });
  for (const rate of [100, 400, 800, 1240]) {
    state = applySnapshot(state, {
      ...sampleSnapshot(),
      throughput: {
        pushPerSec: rate,
        pullPerSec: rate * 0.98,
        completePerSec: rate * 0.95,
        failPerSec: rate * 0.02,
      },
    });
  }
  return state;
}

describe('bunqueue top: ansi and formatting helpers', () => {
  test('sparkline renders proportional Unicode blocks and handles empty/zero series', () => {
    expect(sparkline([0, 2, 4, 8], 4)).toBe('▁▃▅█');
    expect(sparkline([0, 0, 0], 5)).toBe('▁▁▁▁▁');
    expect(sparkline([], 6)).toBe('▁▁▁▁▁▁');
  });

  test('truncate and padRight respect ANSI codes and display width', () => {
    expect(truncate('hello world', 5)).toBe('hell…');
    expect(Bun.stringWidth(padRight('\x1b[32mOK\x1b[0m', 6))).toBe(6);
    expect(formatCount(1_450_000)).toBe('1.5M');
    expect(formatRate(1240.4)).toBe('1.2k/s');
    expect(formatMs(1.234)).toBe('1.2');
    expect(formatUptime(15_120)).toBe('4h 12m');
  });
});

describe('bunqueue top: frame renderer', () => {
  test('renders plain text with zero ANSI escapes when color=false and fits 80x24 and 130x34', () => {
    const state = sampleState();
    for (const [cols, rows] of [
      [80, 24],
      [130, 34],
    ] as const) {
      const frame = renderFrame(state, cols, rows, false);
      expect(frame).not.toContain('\x1b');
      const lines = frame.split('\n');
      expect(lines.length).toBeLessThanOrEqual(rows);
      for (const line of lines) {
        expect(Bun.stringWidth(line)).toBeLessThanOrEqual(cols);
      }
      expect(frame).toContain('bunqueue top');
      expect(frame).toContain('billing-webhooks');
      expect(frame).toContain('PAUSED');
      if (cols >= 96) {
        expect(frame).toContain('LOAD      ');
        expect(frame).not.toContain('LOAD    …');
      }
    }
  });

  test('renders colored frame with ANSI sequences and Braille graph glyphs when color=true', () => {
    const frame = renderFrame(sampleState(), 120, 30, true);
    expect(frame).toContain('\x1b[38;2;');
    expect(frame).toMatch(/[\u2800-\u28ff]/);
    expect(frame).toContain('LIVE');
    expect(frame).toContain('Selected Queue Preview');
    for (const line of frame.split('\n')) {
      expect(Bun.stringWidth(line)).toBeLessThanOrEqual(120);
    }
  });

  test('renders workers, crons, DLQ triage, inspect drill-down, help, confirm, and frozen states', () => {
    const base = sampleState();

    const workersFrame = renderFrame(
      reduceKey(base, { name: 'char', char: '2' }).state,
      110,
      28,
      false
    );
    expect(workersFrame).toContain('billing-worker-1');
    expect(workersFrame).toContain('ACTIVE');
    expect(workersFrame).toContain('STALE');

    const cronsFrame = renderFrame(
      reduceKey(base, { name: 'char', char: '3' }).state,
      110,
      28,
      false
    );
    expect(cronsFrame).toContain('daily-reconcile');
    expect(cronsFrame).toContain('0 2 * * *');

    const dlqTriage: DlqTriageSummary = {
      queue: 'billing-webhooks',
      totalInDlq: 420,
      analyzed: 200,
      byReason: { max_attempts_exceeded: 380, explicit_fail: 40 },
      oldestEntry: 1_699_996_000_000,
      newestEntry: 1_699_999_999_000,
      clusters: [
        {
          fingerprint: 'fp1',
          normalizedError: 'StripeRateLimitError: <num> Too Many Requests',
          count: 180,
          share: 0.9,
          primaryReason: 'max_attempts_exceeded',
          reasons: { max_attempts_exceeded: 180 },
          firstSeen: 1_699_996_000_000,
          lastSeen: 1_699_999_999_000,
          sampleJobIds: ['job-9812', 'job-9811'],
          attemptPattern: 'explicit_fail → explicit_fail',
        },
      ],
      loadedAt: 1_700_000_000_000,
    };
    const dlqState = { ...base, view: 'dlq' as const, dlqQueue: 'billing-webhooks', dlqTriage };
    const dlqFrame = renderFrame(dlqState, 120, 30, false);
    expect(dlqFrame).toContain('DLQ Triage: billing-webhooks');
    expect(dlqFrame).toContain('StripeRateLimitError');
    expect(dlqFrame).toContain('job-9812');

    const inspectData: QueueInspectData = {
      name: 'billing-webhooks',
      paused: false,
      counts: {
        waiting: 842,
        prioritized: 12,
        delayed: 40,
        active: 18,
        completed: 1000,
        failed: 420,
        paused: 0,
      },
      limits: { rateLimit: 50, concurrencyLimit: 20, activeCount: 18 },
      jobs: {
        active: [
          {
            id: 'job-1',
            priority: 5,
            createdAt: 1_699_999_990_000,
            runAt: 1_699_999_990_000,
            attempts: 1,
            progress: 60,
          },
        ],
        waiting: [
          {
            id: 'job-2',
            priority: 0,
            createdAt: 1_699_999_995_000,
            runAt: 1_699_999_995_000,
            attempts: 0,
            progress: 0,
          },
        ],
        delayed: [],
        paused: [],
      },
      dlqPreview: [{ id: 'job-9812', attempts: 3, createdAt: 1_699_999_900_000 }],
      loadedAt: 1_700_000_000_000,
    };
    const inspectFrame = renderFrame(
      { ...base, inspectQueue: 'billing-webhooks', inspectData },
      120,
      30,
      false
    );
    expect(inspectFrame).toContain('Inspect Queue: billing-webhooks');
    expect(inspectFrame).toContain('50/s');
    expect(inspectFrame).toContain('18/20');
    expect(inspectFrame).toContain('job-1');

    const helpFrame = renderFrame({ ...base, showHelp: true }, 100, 28, false);
    expect(helpFrame).toContain('Keybindings');
    expect(helpFrame).toContain('Pause/resume');

    const webhooksFrame = renderFrame(
      reduceKey(base, { name: 'char', char: '5' }).state,
      110,
      28,
      false
    );
    expect(webhooksFrame).toContain('wh-ops');
    expect(webhooksFrame).toContain('https://hooks.internal/ops');

    const activityFrame = renderFrame(
      reduceKey(base, { name: 'char', char: '6' }).state,
      110,
      28,
      false
    );
    expect(activityFrame).toContain('Live Activity Feed');
    expect(activityFrame).toContain('Connected to 127.0.0.1:6789');

    const jobFrame = renderFrame(
      {
        ...base,
        inspectQueue: 'billing-webhooks',
        inspectJobId: 'job-1',
        inspectJobData: {
          id: 'job-1',
          name: 'charge',
          queue: 'billing-webhooks',
          state: 'active',
          priority: 5,
          attempts: 1,
          maxAttempts: 3,
          progress: 60,
          createdAt: 1_699_999_990_000,
          startedAt: 1_699_999_992_000,
          dataPreview: '{\n  "amount": 100\n}',
          logs: [{ timestamp: 1_699_999_995_000, level: 'info', message: 'Charging card' }],
          loadedAt: 1_700_000_000_000,
        },
      },
      120,
      30,
      false
    );
    expect(jobFrame).toContain('Inspect Job: job-1');
    expect(jobFrame).toContain('Charging card');

    const confirmFrame = renderFrame(
      {
        ...dlqState,
        confirm: {
          message: 'Retry canary DLQ job "job-9812" in "billing-webhooks"? [y/N]',
          action: { type: 'retry-dlq-job', queue: 'billing-webhooks', jobId: 'job-9812' },
        },
      },
      110,
      28,
      false
    );
    expect(confirmFrame).toContain('[y/N]');

    const frozenFrame = renderFrame({ ...base, frozen: true }, 110, 28, false);
    expect(frozenFrame).toContain('FROZEN');
  });

  test('strips hostile ANSI escapes from server-supplied queue names', () => {
    const hostileSnapshot = {
      ...sampleSnapshot(),
      queues: [
        {
          name: 'bad\x1b[31m\x07queue',
          waiting: 1,
          prioritized: 0,
          delayed: 0,
          active: 0,
          dlq: 0,
          paused: false,
        },
      ],
    };
    const state = applySnapshot(
      createInitialState({
        intervalMs: 1000,
        once: false,
        demo: false,
        view: 'queues',
        theme: 'cyber',
        dlqLimit: 200,
      }),
      hostileSnapshot
    );
    const frame = renderFrame(state, 100, 26, false);
    expect(frame).not.toContain('\x1b');
    expect(frame).not.toContain('\x07');
    expect(frame).toContain('bad queue');
  });

  test('scrubs hostile ANSI and OSC escapes inside inputPrompt labels', () => {
    const hostileSnapshot = {
      ...sampleSnapshot(),
      queues: [
        {
          name: 'bad\x1b[31m\x1b]0;HACK\x07q',
          waiting: 1,
          prioritized: 0,
          delayed: 0,
          active: 0,
          dlq: 0,
          paused: false,
        },
      ],
    };
    let state = applySnapshot(
      createInitialState({
        intervalMs: 1000,
        once: false,
        demo: false,
        view: 'queues',
        theme: 'cyber',
        dlqLimit: 200,
      }),
      hostileSnapshot
    );
    for (const key of ['l', 'c', 'n'] as const) {
      const prompted = reduceKey(state, { name: 'char', char: key }).state;
      const frame = renderFrame(prompted, 100, 26, false);
      expect(frame).not.toContain('\x1b');
      expect(frame).not.toContain('\x07');
      expect(frame).not.toContain('HACK');
    }
  });

  test('preserves ANSI color styling in truncate() and in 80x24 / 96x30 tab bars', () => {
    const clipped = truncate('\x1b[31mhello world\x1b[0m', 6);
    expect(clipped).toContain('\x1b[31m');
    expect(clipped.endsWith('\x1b[0m')).toBe(true);
    expect(Bun.stringWidth(clipped)).toBe(6);

    const state = sampleState();
    for (const [cols, rows] of [
      [80, 24],
      [96, 30],
    ] as const) {
      const frame = renderFrame(state, cols, rows, true);
      const lines = frame.split('\n');
      expect(lines.length).toBeLessThanOrEqual(rows);
      for (const line of lines) {
        expect(Bun.stringWidth(line)).toBeLessThanOrEqual(cols);
      }
      // Line index 7 is the tab bar (after 7-line header box)
      expect(lines[7]).toContain('\x1b[');
      expect(lines[7]).toContain('Queues');
    }
  });

  test('fits narrow terminals below 60x14 strictly within cols x rows without wrap corruption', () => {
    const state = sampleState();
    for (const [cols, rows] of [
      [40, 10],
      [50, 12],
      [25, 6],
    ] as const) {
      const frame = renderFrame(state, cols, rows, false);
      const lines = frame.split('\n');
      expect(lines.length).toBeLessThanOrEqual(rows);
      for (const line of lines) {
        expect(Bun.stringWidth(line)).toBeLessThanOrEqual(cols);
      }
      expect(frame.toLowerCase()).toContain('resize');
    }
  });

  test('guards NaN inputs in time/color/bar formatters and prototype queue names', () => {
    expect(formatClock(Number.NaN)).not.toContain('NaN');
    expect(formatRelativeAge(Number.NaN, 1_700_000_000_000)).not.toContain('NaN');
    expect(formatCountdown(Number.NaN, 1_700_000_000_000)).not.toContain('NaN');
    expect(lerpRgb([0, 0, 0], [255, 255, 255], Number.NaN)).toEqual([0, 0, 0]);
    const bar = renderStackedBar(
      [{ value: Number.NaN, color: '' }],
      10,
      createThemePalette('cyber', false)
    );
    expect(Bun.stringWidth(bar)).toBe(10);

    const protoSnap = {
      ...sampleSnapshot(),
      queues: [
        {
          name: 'constructor',
          waiting: 5,
          prioritized: 0,
          delayed: 0,
          active: 1,
          dlq: 0,
          paused: false,
        },
      ],
    };
    const protoState = applySnapshot(
      createInitialState({
        intervalMs: 1000,
        once: false,
        demo: false,
        view: 'queues',
        theme: 'cyber',
        dlqLimit: 200,
      }),
      protoSnap
    );
    const frame = renderFrame(protoState, 120, 30, false);
    expect(frame).toContain('constructor');
    expect(frame).not.toContain('NaN');
  });
});

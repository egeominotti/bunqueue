import { describe, expect, test } from 'bun:test';
import { CommandError } from '../src/cli/commands/types';
import { parseTopArgs, renderTopHelp } from '../src/cli/top/args';
import { parsePaletteCommand } from '../src/cli/top/commandPalette';
import { clusterDlqForTop, safeLabel, scrubTerminalText } from '../src/cli/top/dlqCluster';
import {
  MAX_SPARKLINE_HISTORY,
  applySnapshot,
  createInitialState,
  inspectJobRows,
  parseKeyChunk,
  reduceKey,
  visibleQueues,
} from '../src/cli/top/state';
import type { RawDlqRecord, TopSnapshot } from '../src/cli/top/types';

function makeSnapshot(overrides: Partial<TopSnapshot> = {}): TopSnapshot {
  return {
    connected: true,
    host: 'localhost',
    port: 6789,
    serverVersion: '2.9.23',
    timestamp: 1_700_000_000_000,
    stats: {
      waiting: 120,
      active: 14,
      delayed: 22,
      completed: 9800,
      dlq: 42,
      totalPushed: 10000,
      totalPulled: 9900,
      totalCompleted: 9800,
      totalFailed: 42,
      uptime: 3661,
    },
    throughput: {
      pushPerSec: 420.5,
      pullPerSec: 418.2,
      completePerSec: 410.0,
      failPerSec: 1.5,
    },
    latency: {
      averages: { pushMs: 0.4, pullMs: 0.3, ackMs: 0.6 },
      percentiles: {
        push: { p50: 0.3, p95: 0.9, p99: 1.8 },
        pull: { p50: 0.2, p95: 0.8, p99: 1.5 },
        ack: { p50: 0.5, p95: 1.2, p99: 2.4 },
      },
    },
    memory: { heapUsed: 32, heapTotal: 48, rss: 64 },
    storage: { diskFull: false, error: null, since: null },
    queues: [
      { name: 'emails', waiting: 40, prioritized: 2, delayed: 5, active: 6, dlq: 0, paused: false },
      {
        name: 'billing',
        waiting: 80,
        prioritized: 0,
        delayed: 17,
        active: 8,
        dlq: 42,
        paused: false,
      },
      { name: 'pdf', waiting: 0, prioritized: 0, delayed: 0, active: 0, dlq: 0, paused: true },
    ],
    workers: {
      total: 2,
      active: 1,
      list: [
        {
          id: 'w1',
          name: 'worker-a',
          queues: ['billing', 'emails'],
          lastSeen: 1_699_999_998_000,
          activeJobs: 8,
          processedJobs: 500,
          failedJobs: 2,
        },
        {
          id: 'w2',
          name: 'worker-b',
          queues: ['pdf'],
          lastSeen: 1_699_999_900_000,
          activeJobs: 0,
          processedJobs: 100,
          failedJobs: 0,
        },
      ],
    },
    crons: [
      {
        name: 'nightly',
        queue: 'billing',
        schedule: '0 0 * * *',
        repeatEvery: null,
        nextRun: 1_700_003_600_000,
        executions: 12,
      },
    ],
    webhooks: [
      {
        id: 'wh-1',
        url: 'https://hooks.internal/ops',
        events: ['job.failed'],
        queue: 'billing',
        enabled: true,
        successCount: 10,
        failureCount: 0,
        lastTriggered: 1_699_999_990_000,
      },
    ],
    ...overrides,
  };
}

describe('bunqueue top: argument parsing', () => {
  test('applies sensible defaults with no flags', () => {
    expect(parseTopArgs([])).toEqual({
      intervalMs: 1000,
      once: false,
      demo: false,
      view: 'queues',
      theme: 'cyber',
      queue: undefined,
      dlqLimit: 200,
    });
  });

  test('parses interval, once, demo, theme, queue, view, and limit flags', () => {
    expect(
      parseTopArgs([
        '-i',
        '500',
        '--once',
        '--demo',
        '--theme',
        'tokyo',
        '-q',
        'billing',
        '--view',
        'dlq',
        '--limit',
        '500',
      ])
    ).toEqual({
      intervalMs: 500,
      once: true,
      demo: true,
      view: 'dlq',
      theme: 'tokyo',
      queue: 'billing',
      dlqLimit: 500,
    });

    expect(
      parseTopArgs(['--interval=250', '--view=webhooks', '--theme=amber', '--queue=emails'])
    ).toEqual({
      intervalMs: 250,
      once: false,
      demo: false,
      view: 'webhooks',
      theme: 'amber',
      queue: 'emails',
      dlqLimit: 200,
    });
  });

  test('rejects invalid intervals, views, themes, limits, and unknown flags with CommandError', () => {
    expect(() => parseTopArgs(['--interval', '50'])).toThrow(CommandError);
    expect(() => parseTopArgs(['--interval', '999999'])).toThrow(CommandError);
    expect(() => parseTopArgs(['--interval', 'abc'])).toThrow(CommandError);
    expect(() => parseTopArgs(['--view', 'unknown'])).toThrow(CommandError);
    expect(() => parseTopArgs(['--theme', 'rainbow'])).toThrow(CommandError);
    expect(() => parseTopArgs(['--limit', '0'])).toThrow(CommandError);
    expect(() => parseTopArgs(['--limit', '5000'])).toThrow(CommandError);
    expect(() => parseTopArgs(['--bogus'])).toThrow(CommandError);
    expect(() => parseTopArgs(['extra-positional'])).toThrow(CommandError);
  });

  test('renderTopHelp documents flags and keybindings', () => {
    const help = renderTopHelp();
    expect(help).toContain('bunqueue top');
    expect(help).toContain('--interval');
    expect(help).toContain('--once');
    expect(help).toContain('--view');
    expect(help).toContain('DLQ triage');
  });
});

describe('bunqueue top: deterministic DLQ clustering and scrubbing', () => {
  test('scrubTerminalText removes ANSI escapes, control chars, and inline secrets', () => {
    const hostile =
      '\x1b[31mError\x1b[0m\x07 for alice@example.com with Bearer eyJhbGciOiJIUzI1NiJ9.aaa.bbb api_key=sk_live_1234567890abcd\nnext';
    const clean = scrubTerminalText(hostile);
    expect(clean).not.toContain('\x1b');
    expect(clean).not.toContain('\x07');
    expect(clean).not.toContain('\n');
    expect(clean).not.toContain('alice@example.com');
    expect(clean).not.toContain('eyJhbGciOiJIUzI1NiJ9');
    expect(clean).not.toContain('sk_live_1234567890abcd');
    expect(clean).toContain('[REDACTED]');

    const jsonSecret = scrubTerminalText('{"password":"supersecret123","api_key":"tok_999"}');
    expect(jsonSecret).not.toContain('supersecret123');
    expect(jsonSecret).not.toContain('tok_999');
    expect(jsonSecret).toContain('[REDACTED]');
  });

  test('collapses noisy dynamic values into sorted root-cause clusters', () => {
    const entries: RawDlqRecord[] = [];
    for (let i = 0; i < 15; i++) {
      entries.push({
        jobId: `stripe-${i}`,
        reason: 'max_attempts_exceeded',
        error: `StripeRateLimitError: 429 Too Many Requests at 2026-12-02T10:00:${String(i).padStart(2, '0')}Z req_a1b2c3d4e5f${i} from 10.0.1.${i + 1}`,
        enteredAt: 1_700_000_000_000 + i * 1000,
        retryCount: 0,
        attempts: [
          { attempt: 1, reason: 'explicit_fail', error: '429', duration: 25 },
          { attempt: 2, reason: 'explicit_fail', error: '429', duration: 30 },
        ],
      });
    }
    for (let i = 0; i < 4; i++) {
      entries.push({
        jobId: `schema-${i}`,
        reason: 'explicit_fail',
        error: `TypeError: expected integer at $.amount for user 550e8400-e29b-41d4-a716-44665544000${i}`,
        enteredAt: 1_700_000_020_000 + i * 1000,
        retryCount: 1,
        attempts: [
          { attempt: 1, reason: 'timeout', error: 'timeout', duration: 30000 },
          { attempt: 2, reason: 'explicit_fail', error: 'TypeError', duration: 12 },
        ],
      });
    }

    const clusters = clusterDlqForTop(entries);
    expect(clusters).toHaveLength(2);
    expect(clusters[0].count).toBe(15);
    expect(clusters[0].share).toBeCloseTo(15 / 19, 4);
    expect(clusters[0].primaryReason).toBe('max_attempts_exceeded');
    expect(clusters[0].sampleJobIds.length).toBeGreaterThan(0);
    expect(clusters[0].sampleJobIds.length).toBeLessThanOrEqual(5);

    expect(clusters[1].count).toBe(4);
    expect(clusters[1].normalizedError).toContain('<uuid>');
    expect(clusters[1].attemptPattern).toContain('timeout');
    expect(clusters[1].attemptPattern).toContain('explicit_fail');
  });
});

describe('bunqueue top: key parsing and state reducer', () => {
  test('parseKeyChunk decodes arrows, special keys, ctrl sequences, and printable chars', () => {
    expect(parseKeyChunk('\x1b[A')).toEqual([{ name: 'up' }]);
    expect(parseKeyChunk('\x1b[B')).toEqual([{ name: 'down' }]);
    expect(parseKeyChunk('\x1b[5~')).toEqual([{ name: 'pageup' }]);
    expect(parseKeyChunk('\x1b[6~')).toEqual([{ name: 'pagedown' }]);
    expect(parseKeyChunk('\x1b')).toEqual([{ name: 'escape' }]);
    expect(parseKeyChunk('\r')).toEqual([{ name: 'enter' }]);
    expect(parseKeyChunk('\x7f')).toEqual([{ name: 'backspace' }]);
    expect(parseKeyChunk('\x03')).toEqual([{ name: 'ctrl-c' }]);
    expect(parseKeyChunk(' ')).toEqual([{ name: 'space' }]);
    expect(parseKeyChunk('jk')).toEqual([
      { name: 'char', char: 'j' },
      { name: 'char', char: 'k' },
    ]);
  });

  test('applySnapshot maintains bounded sparkline ring buffers and preserves selected queue', () => {
    let state = createInitialState({
      intervalMs: 1000,
      once: false,
      demo: false,
      view: 'queues',
      theme: 'cyber',
      dlqLimit: 200,
    });
    for (let i = 0; i < MAX_SPARKLINE_HISTORY + 10; i++) {
      state = applySnapshot(
        state,
        makeSnapshot({
          throughput: {
            pushPerSec: i,
            pullPerSec: i * 2,
            completePerSec: i * 1.5,
            failPerSec: i % 3,
          },
        })
      );
    }
    expect(state.history.push).toHaveLength(MAX_SPARKLINE_HISTORY);
    expect(state.history.push[0]).toBe(10);
    expect(state.history.push[MAX_SPARKLINE_HISTORY - 1]).toBe(MAX_SPARKLINE_HISTORY + 9);

    // Default sort is dlq desc -> billing (dlq=42) is first.
    expect(visibleQueues(state)[0].name).toBe('billing');
    // Move selection to emails (index 1) and verify it stays pinned by name when sort changes.
    let res = reduceKey(state, { name: 'down' });
    state = res.state;
    expect(visibleQueues(state)[state.selectedIndex].name).toBe('emails');
    res = reduceKey(state, { name: 'char', char: 's' });
    state = res.state;
    expect(visibleQueues(state)[state.selectedIndex].name).toBe('emails');
  });

  test('reduceKey handles pause, inspect, DLQ triage, confirmed retry, filter, freeze, and quit', () => {
    let state = applySnapshot(
      createInitialState({
        intervalMs: 1000,
        once: false,
        demo: false,
        view: 'queues',
        theme: 'cyber',
        dlqLimit: 200,
      }),
      makeSnapshot()
    );

    // Pause selected queue (billing)
    let out = reduceKey(state, { name: 'char', char: 'p' });
    expect(out.action).toEqual({ type: 'toggle-pause', queue: 'billing', pause: true });

    // Enter queue inspect view
    out = reduceKey(state, { name: 'enter' });
    expect(out.state.inspectQueue).toBe('billing');
    expect(out.action).toEqual({ type: 'inspect-queue', queue: 'billing' });
    out = reduceKey(out.state, { name: 'escape' });
    expect(out.state.inspectQueue).toBeNull();

    // Jump into DLQ triage view with 'd'
    out = reduceKey(state, { name: 'char', char: 'd' });
    expect(out.state.view).toBe('dlq');
    expect(out.state.dlqQueue).toBe('billing');
    expect(out.action).toEqual({ type: 'load-dlq', queue: 'billing' });

    // Simulate loaded DLQ clusters and test confirmed canary retry ('R' -> 'n' cancels, 'R' -> 'y' confirms)
    const withDlq = {
      ...out.state,
      dlqTriage: {
        queue: 'billing',
        totalInDlq: 42,
        analyzed: 42,
        byReason: { explicit_fail: 42 },
        oldestEntry: 1_700_000_000_000,
        newestEntry: 1_700_000_050_000,
        clusters: [
          {
            fingerprint: 'fp1',
            normalizedError: 'TypeError',
            count: 42,
            share: 1,
            primaryReason: 'explicit_fail',
            reasons: { explicit_fail: 42 },
            firstSeen: 1_700_000_000_000,
            lastSeen: 1_700_000_050_000,
            sampleJobIds: ['job-1', 'job-2'],
            attemptPattern: 'explicit_fail',
          },
        ],
        loadedAt: 1_700_000_060_000,
      },
      selectedIndex: 0,
    };

    out = reduceKey(withDlq, { name: 'char', char: 'R' });
    expect(out.action).toBeNull();
    expect(out.state.confirm?.action).toEqual({
      type: 'retry-dlq-job',
      queue: 'billing',
      jobId: 'job-1',
    });

    // Cancel with 'n'
    const cancelled = reduceKey(out.state, { name: 'char', char: 'n' });
    expect(cancelled.state.confirm).toBeNull();
    expect(cancelled.action).toBeNull();

    // Confirm with 'y'
    const confirmed = reduceKey(out.state, { name: 'char', char: 'y' });
    expect(confirmed.state.confirm).toBeNull();
    expect(confirmed.action).toEqual({
      type: 'retry-dlq-job',
      queue: 'billing',
      jobId: 'job-1',
    });

    // Filter mode
    state = reduceKey(state, { name: 'char', char: '/' }).state;
    expect(state.filterActive).toBe(true);
    state = reduceKey(state, { name: 'char', char: 'p' }).state;
    state = reduceKey(state, { name: 'char', char: 'd' }).state;
    expect(state.filterText).toBe('pd');
    expect(visibleQueues(state).map((q) => q.name)).toEqual(['pdf']);
    state = reduceKey(state, { name: 'escape' }).state;
    expect(state.filterActive).toBe(false);
    expect(state.filterText).toBe('');

    // Freeze toggle, theme cycling, speed steps, palette command, and quit
    state = reduceKey(state, { name: 'space' }).state;
    expect(state.frozen).toBe(true);
    state = reduceKey(state, { name: 'char', char: 't' }).state;
    expect(state.theme).toBe('tokyo');
    const faster = reduceKey(state, { name: 'char', char: '+' });
    expect(faster.state.intervalMs).toBe(500);
    expect(faster.action).toEqual({ type: 'set-interval', intervalMs: 500 });

    // k9s `:` command palette -> `:theme amber`
    let pal = reduceKey(state, { name: 'char', char: ':' }).state;
    for (const ch of 'theme amber') {
      pal = reduceKey(pal, ch === ' ' ? { name: 'space' } : { name: 'char', char: ch }).state;
    }
    pal = reduceKey(pal, { name: 'enter' }).state;
    expect(pal.theme).toBe('amber');
    expect(pal.inputPrompt).toBeNull();

    // Rate limit prompt `l` -> `50` + Enter
    let lim = reduceKey(state, { name: 'char', char: 'l' }).state;
    lim = reduceKey(lim, { name: 'char', char: '5' }).state;
    lim = reduceKey(lim, { name: 'char', char: '0' }).state;
    const limSubmitted = reduceKey(lim, { name: 'enter' });
    expect(limSubmitted.action).toEqual({ type: 'set-rate-limit', queue: 'billing', limit: 50 });

    expect(reduceKey(state, { name: 'char', char: 'q' }).action).toEqual({ type: 'quit' });
    expect(reduceKey(state, { name: 'ctrl-c' }).action).toEqual({ type: 'quit' });
  });

  test('safeLabel and scrubTerminalText strip full OSC and DCS/APC payloads without leaks', () => {
    const osc = 'hello\x1b]0;FAKE_TITLE\x07world\x1b]52;c;Y2xpcGJvYXJk\x1b\\end\x1bP1$r\x1b\\ok';
    const cleaned = safeLabel(osc);
    expect(cleaned).toBe('helloworldendok');
    expect(cleaned).not.toContain('FAKE_TITLE');
    expect(cleaned).not.toContain('Y2xpcGJvYXJk');
    expect(scrubTerminalText(osc)).toBe('helloworldendok');
  });

  test('clusterDlqForTop safely handles Object.prototype reason keys', () => {
    const entries: RawDlqRecord[] = [
      {
        jobId: 'j-1',
        reason: 'constructor',
        error: 'proto error',
        enteredAt: 1_700_000_000_000,
        retryCount: 0,
        attempts: [],
      },
      {
        jobId: 'j-2',
        reason: 'toString',
        error: 'proto error',
        enteredAt: 1_700_000_001_000,
        retryCount: 0,
        attempts: [],
      },
    ];
    const clusters = clusterDlqForTop(entries);
    expect(clusters).toHaveLength(2);
    expect(clusters.every((c) => Number.isFinite(c.count) && c.count === 1)).toBe(true);
    const byReason = new Map(clusters.map((c) => [c.primaryReason, Object.entries(c.reasons)]));
    expect(byReason.get('constructor')).toEqual([['constructor', 1]]);
    expect(byReason.get('toString')).toEqual([['toString', 1]]);
  });

  test('parseKeyChunk consumes unrecognized CSI, SS3, mouse, and Alt sequences without leaking hotkeys', () => {
    expect(parseKeyChunk('\x1b[3~')).toEqual([]);
    expect(parseKeyChunk('\x1b[1;2D')).toEqual([]);
    expect(parseKeyChunk('\x1b[<0;1;1M')).toEqual([]);
    expect(parseKeyChunk('\x1bOP')).toEqual([]);
    expect(parseKeyChunk('\x1bq')).toEqual([]);
    // Lone Escape still decodes as escape
    expect(parseKeyChunk('\x1b')).toEqual([{ name: 'escape' }]);
  });

  test('prevents cross-queue stale DLQ triage and queue inspect actions', () => {
    const base = applySnapshot(
      createInitialState({
        intervalMs: 1000,
        once: false,
        demo: false,
        view: 'queues',
        theme: 'cyber',
        dlqLimit: 200,
      }),
      makeSnapshot()
    );

    const staleDlqState = {
      ...base,
      view: 'dlq' as const,
      dlqQueue: 'emails',
      dlqTriage: {
        queue: 'billing',
        totalInDlq: 42,
        analyzed: 42,
        byReason: { explicit_fail: 42 },
        oldestEntry: 1_700_000_000_000,
        newestEntry: 1_700_000_050_000,
        clusters: [
          {
            fingerprint: 'fp1',
            normalizedError: 'TypeError',
            count: 42,
            share: 1,
            primaryReason: 'explicit_fail',
            reasons: { explicit_fail: 42 },
            firstSeen: 1_700_000_000_000,
            lastSeen: 1_700_000_050_000,
            sampleJobIds: ['job-1'],
            attemptPattern: 'explicit_fail',
          },
        ],
        loadedAt: 1_700_000_060_000,
      },
      selectedIndex: 0,
    };

    // Must not allow R, A, P, or Enter while dlqTriage belongs to another queue
    expect(reduceKey(staleDlqState, { name: 'char', char: 'R' }).state.confirm).toBeNull();
    expect(reduceKey(staleDlqState, { name: 'char', char: 'A' }).state.confirm).toBeNull();
    expect(reduceKey(staleDlqState, { name: 'char', char: 'P' }).state.confirm).toBeNull();
    expect(reduceKey(staleDlqState, { name: 'enter' }).action).toBeNull();

    // Switching queue via 'd' clears stale dlqTriage
    const switched = reduceKey(
      { ...base, dlqQueue: 'billing', dlqTriage: staleDlqState.dlqTriage, selectedIndex: 1 },
      { name: 'char', char: 'd' }
    );
    expect(switched.state.dlqQueue).toBe('emails');
    expect(switched.state.dlqTriage).toBeNull();

    // inspectJobRows ignores stale inspectData from a different queue
    const staleInspect = {
      ...base,
      inspectQueue: 'emails',
      inspectData: {
        name: 'billing',
        paused: false,
        counts: {
          waiting: 1,
          prioritized: 0,
          delayed: 0,
          active: 0,
          completed: 0,
          failed: 0,
          paused: 0,
        },
        limits: null,
        jobs: {
          active: [],
          waiting: [
            { id: 'billing-job-1', priority: 0, createdAt: 1, runAt: 1, attempts: 0, progress: 0 },
          ],
          delayed: [],
          paused: [],
        },
        dlqPreview: [],
        loadedAt: 1,
      },
    };
    expect(inspectJobRows(staleInspect)).toEqual([]);
    expect(reduceKey(staleInspect, { name: 'enter' }).action).toBeNull();
    expect(reduceKey(staleInspect, { name: 'escape' }).state.inspectData).toBeNull();
  });

  test('supports q, r, ?, Space in Job Inspect, space in filter, :q arg rejection, and empty push {}', () => {
    const base = applySnapshot(
      createInitialState({
        intervalMs: 1000,
        once: false,
        demo: false,
        view: 'queues',
        theme: 'cyber',
        dlqLimit: 200,
      }),
      makeSnapshot()
    );
    const inJob = { ...base, inspectQueue: 'billing', inspectJobId: 'job-1' };
    expect(reduceKey(inJob, { name: 'char', char: 'q' }).action).toEqual({ type: 'quit' });
    expect(reduceKey(inJob, { name: 'char', char: 'r' }).action).toEqual({ type: 'refresh' });
    expect(reduceKey(inJob, { name: 'char', char: '?' }).state.showHelp).toBe(true);
    expect(reduceKey(inJob, { name: 'space' }).state.frozen).toBe(true);

    // Filter accepts spaces for multi-word search
    let filt = reduceKey(base, { name: 'char', char: '/' }).state;
    filt = reduceKey(filt, { name: 'char', char: 'a' }).state;
    filt = reduceKey(filt, { name: 'space' }).state;
    filt = reduceKey(filt, { name: 'char', char: 'b' }).state;
    expect(filt.filterText).toBe('a b');

    // `:q foo` must not silently switch to queues view
    expect(parsePaletteCommand('q foo').kind).toBe('error');

    // Quick push empty Enter sends `{}` as advertised by prompt label
    const pushPrompt = reduceKey(base, { name: 'char', char: 'n' }).state;
    const submitted = reduceKey(pushPrompt, { name: 'enter' });
    expect(submitted.action).toEqual({ type: 'push-job', queue: 'billing', data: {} });
  });

  test('redacts quoted secrets, rejects C1 control chars in parseKeyChunk, and redacts ANSI-obfuscated keys', async () => {
    const quoted = scrubTerminalText(
      'login failed password="supersecret99" token: \'tok_abc_123\''
    );
    expect(quoted).not.toContain('supersecret99');
    expect(quoted).not.toContain('tok_abc_123');
    expect(quoted).toContain('[REDACTED]');

    // C1 control characters (0x80..0x9f) must not pass through as printable key events
    expect(parseKeyChunk('\u0080\u009b\u009f')).toEqual([]);

    const { parseJobInspect } = await import('../src/cli/top/parseDetails');
    const detail = parseJobInspect(
      {
        ok: true,
        job: {
          id: 'j-sec',
          name: 'auth',
          queue: 'ops',
          state: 'active',
          data: { 'sec\x1b[31mret': 'leaked_value_999' },
          createdAt: 1_700_000_000_000,
        },
      },
      null
    );
    expect(detail.dataPreview).not.toContain('leaked_value_999');
    expect(detail.dataPreview).toContain('[REDACTED]');
  });

  test('scrubs ANSI escapes from webhook, cron, and palette drain confirm prompts', () => {
    const snap = makeSnapshot({
      webhooks: [
        {
          id: 'wh-\x1b[31mevil\x1b[0m',
          url: 'https://hooks.internal/ops',
          events: ['job.failed'],
          queue: 'billing',
          enabled: true,
          successCount: 0,
          failureCount: 0,
          lastTriggered: null,
        },
      ],
      crons: [
        {
          name: 'cron-\x1b]0;pwn\x07job',
          queue: 'billing',
          schedule: '0 * * * *',
          repeatEvery: null,
          nextRun: 1_700_003_600_000,
          executions: 1,
        },
      ],
    });
    const base = applySnapshot(createInitialState(parseTopArgs([])), snap);

    const whView = reduceKey(base, { name: 'char', char: '5' }).state;
    const whConfirm = reduceKey(whView, { name: 'char', char: 'X' }).state;
    expect(whConfirm.confirm?.message).toBe('Remove webhook "wh-evil"? [y/N]');
    expect(whConfirm.confirm?.message).not.toContain('\x1b');

    const cronView = reduceKey(base, { name: 'char', char: '3' }).state;
    const cronConfirm = reduceKey(cronView, { name: 'char', char: 'X' }).state;
    expect(cronConfirm.confirm?.message).toBe('Delete cron "cron-job"? [y/N]');
    expect(cronConfirm.confirm?.message).not.toContain('\x1b');

    const palette = reduceKey(base, { name: 'char', char: ':' }).state;
    const drainConfirm = reduceKey(
      {
        ...palette,
        inputPrompt: { ...palette.inputPrompt!, value: 'drain q-\x1b[31mbad\x1b[0m' },
      },
      { name: 'enter' }
    ).state;
    expect(drainConfirm.confirm?.message).toBe('Drain ALL waiting jobs from "q-bad"? [y/N]');
    expect(drainConfirm.confirm?.message).not.toContain('\x1b');
  });
});

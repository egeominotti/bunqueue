import { afterEach, describe, expect, test } from 'bun:test';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { QueueManager } from '../src/application/queueManager';
import { Queue, Worker } from '../src/client';
import { createTcpServer, type TcpServer } from '../src/infrastructure/server/tcp';

const REPO_ROOT = join(import.meta.dir, '..');
const ENTRY = join(REPO_ROOT, 'src/main.ts');

let tmpDir: string | null = null;
let qm: QueueManager | null = null;
let server: TcpServer | null = null;
const activeQueues: Array<{ close: () => void }> = [];
const activeWorkers: Array<{ close: (force?: boolean) => Promise<void> }> = [];

afterEach(async () => {
  while (activeWorkers.length > 0) {
    const w = activeWorkers.pop();
    if (w) await w.close(true).catch(() => {});
  }
  while (activeQueues.length > 0) {
    try {
      activeQueues.pop()?.close();
    } catch {
      // Already closed.
    }
  }
  server?.stop();
  server = null;
  qm?.shutdown();
  qm = null;
  if (tmpDir) {
    rmSync(tmpDir, { recursive: true, force: true });
    tmpDir = null;
  }
});

async function waitFor(predicate: () => boolean, timeoutMs = 8000, label = 'condition') {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    if (predicate()) return;
    await Bun.sleep(40);
  }
  throw new Error(`Timed out after ${timeoutMs}ms waiting for ${label}`);
}

function cleanCliEnv(): Record<string, string> {
  const env: Record<string, string> = {};
  for (const [k, v] of Object.entries(process.env)) {
    if (
      v !== undefined &&
      !['NO_COLOR', 'BQ_TOKEN', 'BUNQUEUE_TOKEN', 'BUNQUEUE_EMBEDDED'].includes(k)
    ) {
      env[k] = v;
    }
  }
  env.TERM = 'xterm-256color';
  env.COLORTERM = 'truecolor';
  return env;
}

describe('bunqueue top: realistic live TCP broker + SQLite + real OS PTY tests', () => {
  test('operates live TCP broker with real Queue/Worker traffic, SQLite, DLQ triage, and PTY controls', async () => {
    tmpDir = mkdtempSync(join(tmpdir(), 'bq-top-realistic-'));
    const dataPath = join(tmpDir, 'broker.db');
    const token = 'realistic-top-secret';

    qm = new QueueManager({ dataPath });
    server = createTcpServer(qm, { hostname: '127.0.0.1', port: 0, authTokens: [token] });
    const port = server.server.port;
    const conn = { host: '127.0.0.1', port, token };

    // Register realistic cron + webhook with query-string secret that top MUST scrub
    qm.addCron({
      name: 'daily-reconcile',
      queue: 'billing-webhooks',
      data: { kind: 'reconcile' },
      schedule: '0 2 * * *',
    });
    qm.webhookManager.add(
      'https://ops:supersecret@hooks.internal.local/alerts?token=wh_live_secret_999&env=prod',
      ['job.failed'],
      'billing-webhooks'
    );

    const emailQueue = new Queue<{ to: string }>('emails-transactional', {
      embedded: false,
      connection: conn,
    });
    const billingQueue = new Queue<{ kind: string; seq: number }>('billing-webhooks', {
      embedded: false,
      connection: conn,
    });
    const pdfQueue = new Queue<{ doc: string }>('pdf-render', {
      embedded: false,
      connection: conn,
    });
    activeQueues.push(emailQueue, billingQueue, pdfQueue);

    let emailsDone = 0;
    let billingHandled = 0;
    const emailWorker = new Worker<{ to: string }>(
      'emails-transactional',
      async (job) => {
        await job.updateProgress(100);
        emailsDone += 1;
        return { delivered: job.data.to };
      },
      { embedded: false, connection: conn, concurrency: 4, autorun: true }
    );
    const billingWorker = new Worker<{ kind: string; seq: number }>(
      'billing-webhooks',
      async (job) => {
        billingHandled += 1;
        await job.log(`Processing billing event #${job.data.seq}`);
        if (job.data.kind === 'stripe-429') {
          throw new Error(
            `StripeRateLimitError: 429 Too Many Requests (req_9af3c80${job.data.seq})`
          );
        }
        if (job.data.kind === 'schema-err') {
          throw new Error(
            'TypeError: expected integer cents at $.amount for alice@acme.it (Bearer eyJhbGciOiJIUzI1NiJ9.real.sig)'
          );
        }
        return { charged: true };
      },
      { embedded: false, connection: conn, concurrency: 4, autorun: true }
    );
    activeWorkers.push(emailWorker, billingWorker);

    // Push realistic mixed workload over TCP
    await Promise.all([
      ...Array.from({ length: 24 }, (_, i) =>
        emailQueue.add('send', { to: `user${i}@example.com` })
      ),
      ...Array.from({ length: 5 }, (_, i) =>
        billingQueue.add('stripe-fail', { kind: 'stripe-429', seq: i }, { attempts: 1 })
      ),
      ...Array.from({ length: 3 }, (_, i) =>
        billingQueue.add('schema-fail', { kind: 'schema-err', seq: i }, { attempts: 1 })
      ),
      ...Array.from({ length: 4 }, (_, i) => billingQueue.add('charge-ok', { kind: 'ok', seq: i })),
      pdfQueue.add('render', { doc: 'invoice-42.pdf' }, { delay: 60_000 }),
    ]);

    await waitFor(
      () => emailsDone >= 24 && qm!.getDlqStats('billing-webhooks').total >= 8,
      8000,
      'workers to process emails and move 8 failed billing jobs to DLQ'
    );
    expect(billingHandled).toBeGreaterThanOrEqual(12);

    // Spawn the real CLI `bunqueue top` connected over TCP inside a real 120x32 OS PTY
    let ptyOutput = '';
    const proc = Bun.spawn(
      [
        process.execPath,
        '--no-env-file',
        ENTRY,
        'top',
        '-H',
        '127.0.0.1',
        '-p',
        String(port),
        '-t',
        token,
        '-i',
        '200',
      ],
      {
        cwd: REPO_ROOT,
        env: cleanCliEnv(),
        terminal: {
          cols: 120,
          rows: 32,
          data(_term, data) {
            ptyOutput += new TextDecoder().decode(data);
          },
        },
      }
    );

    try {
      await waitFor(
        () => ptyOutput.includes('billing-webhooks') && ptyOutput.includes('LIVE'),
        5000,
        'initial live frame on PTY'
      );
      expect(ptyOutput).toContain('\x1b[?1049h\x1b[?25l');
      expect(ptyOutput).toMatch(/[\u2800-\u28ff]/);

      // Switch through live views: Workers (2), Crons (3), Webhooks (5), Activity (6), back to Queues (1)
      proc.terminal?.write('2');
      await waitFor(() => ptyOutput.includes('Workers'), 3000, 'Workers view');

      proc.terminal?.write('3');
      await waitFor(() => ptyOutput.includes('daily-reconcile'), 3000, 'Crons view');

      proc.terminal?.write('5');
      await waitFor(() => ptyOutput.includes('hooks.internal.local'), 3000, 'Webhooks view');
      expect(ptyOutput).not.toContain('supersecret');
      expect(ptyOutput).not.toContain('wh_live_secret_999');

      proc.terminal?.write('6');
      await waitFor(() => ptyOutput.includes('Live Activity Feed'), 3000, 'Activity view');

      // Return to Queues (billing-webhooks is first by default sort dlq desc) and toggle live pause/resume
      proc.terminal?.write('1');
      await waitFor(() => ptyOutput.includes('Selected Queue Preview'), 3000, 'Queues view');

      proc.terminal?.write('p');
      await waitFor(() => qm!.isPaused('billing-webhooks'), 3000, 'broker queue pause');

      proc.terminal?.write('p');
      await waitFor(() => !qm!.isPaused('billing-webhooks'), 3000, 'broker queue resume');

      // Enter Queue Inspect -> set rate limit 40/s + concurrency 8 -> exit back to Queues
      proc.terminal?.write('\r');
      await waitFor(
        () => ptyOutput.includes('Inspect Queue: billing-webhooks'),
        3000,
        'Queue Inspect pane'
      );
      proc.terminal?.write('l40\r');
      await waitFor(
        () => ptyOutput.includes('40/s'),
        3000,
        'live rate limit update in inspect pane'
      );
      proc.terminal?.write('c8\r');
      await waitFor(() => ptyOutput.includes('/8'), 3000, 'live concurrency update');
      proc.terminal?.write('\x1b');
      await Bun.sleep(100);

      // Enter DLQ Triage via 'd': verify clustered errors and scrubbed JWT/email
      proc.terminal?.write('d');
      await waitFor(
        () =>
          ptyOutput.includes('DLQ Triage: billing-webhooks') &&
          ptyOutput.includes('StripeRateLimitError'),
        4000,
        'DLQ Triage clusters'
      );
      expect(ptyOutput).toContain('TypeError');
      expect(ptyOutput).not.toContain('eyJhbGciOiJIUzI1NiJ9');
      expect(ptyOutput).not.toContain('alice@acme.it');

      // Canary single-job DLQ retry ('R' -> 'y') decrements broker DLQ from 8 -> 7
      const dlqBefore = qm.getDlqStats('billing-webhooks').total;
      // Pause first via command palette so worker doesn't immediately re-fail the retried canary!
      proc.terminal?.write(':pause billing-webhooks\r');
      await waitFor(() => qm!.isPaused('billing-webhooks'), 3000, 'palette pause');
      proc.terminal?.write('R');
      await waitFor(() => ptyOutput.includes('CONFIRM'), 2000, 'canary retry confirm modal');
      proc.terminal?.write('y');
      await waitFor(
        () => qm!.getDlqStats('billing-webhooks').total === dlqBefore - 1,
        4000,
        'canary retry decrementing DLQ'
      );

      // Live theme switch via k9s command palette + unrecognized CSI key ignored safely
      proc.terminal?.write(':theme tokyo\r');
      await waitFor(() => ptyOutput.includes('[tokyo]'), 3000, 'tokyo theme switch');
      proc.terminal?.write('\x1b[3~');
      await Bun.sleep(80);

      // Clean quit with 'q' restores alt-screen and cursor
      proc.terminal?.write('q');
      const exitCode = await proc.exited;
      expect(exitCode).toBe(0);
      expect(ptyOutput).toContain('\x1b[?25h\x1b[?1049l');
    } finally {
      if (proc.exitCode === null) proc.kill();
    }
  }, 15_000);

  test('runs --demo over real OS PTY and restores terminal cleanly on SIGTERM', async () => {
    let ptyOutput = '';
    const proc = Bun.spawn(
      [process.execPath, '--no-env-file', ENTRY, 'top', '--demo', '-i', '200'],
      {
        cwd: REPO_ROOT,
        env: cleanCliEnv(),
        terminal: {
          cols: 110,
          rows: 30,
          data(_term, data) {
            ptyOutput += new TextDecoder().decode(data);
          },
        },
      }
    );

    try {
      await waitFor(
        () => ptyOutput.includes('DEMO') && ptyOutput.includes('billing-webhooks'),
        4000,
        'demo PTY initial frame'
      );
      // Exercise palette `:dlq`, inspect sample job (`Enter`), freeze (`Space`), theme (`t`)
      proc.terminal?.write(':dlq\r');
      await waitFor(
        () => ptyOutput.includes('DLQ Triage: billing-webhooks'),
        3000,
        'demo DLQ view'
      );
      proc.terminal?.write('\r');
      await waitFor(() => ptyOutput.includes('Inspect Job:'), 3000, 'demo Job Inspect');
      proc.terminal?.write(' ');
      await waitFor(() => ptyOutput.includes('FROZEN'), 3000, 'frozen state in job inspect');
      proc.terminal?.write('t');
      await waitFor(() => ptyOutput.includes('[tokyo]'), 3000, 'theme toggle in job inspect');

      // Terminate via SIGTERM and verify clean exit + alt-screen restore
      proc.kill('SIGTERM');
      const exitCode = await proc.exited;
      expect(exitCode).toBe(0);
      expect(ptyOutput).toContain('\x1b[?1049h\x1b[?25l');
      expect(ptyOutput).toContain('\x1b[?25h\x1b[?1049l');
    } finally {
      if (proc.exitCode === null) proc.kill();
    }
  }, 10_000);
});

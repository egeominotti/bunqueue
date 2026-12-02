import { afterEach, describe, expect, test } from 'bun:test';
import { join } from 'node:path';
import { QueueManager } from '../src/application/queueManager';
import { createTcpServer, type TcpServer } from '../src/infrastructure/server/tcp';

const REPO_ROOT = join(import.meta.dir, '..');
const ENTRY = join(REPO_ROOT, 'src/main.ts');

let qm: QueueManager | null = null;
let server: TcpServer | null = null;

afterEach(() => {
  server?.stop();
  server = null;
  qm?.shutdown();
  qm = null;
});

async function runTopCli(
  args: string[],
  envOverrides: Record<string, string | undefined> = {}
): Promise<{ exitCode: number; stdout: string; stderr: string }> {
  const env: Record<string, string> = {};
  for (const [k, v] of Object.entries(process.env)) {
    if (v !== undefined && !['FORCE_COLOR', 'NO_COLOR', 'BQ_TOKEN', 'BUNQUEUE_TOKEN'].includes(k)) {
      env[k] = v;
    }
  }
  for (const [k, v] of Object.entries(envOverrides)) {
    if (v === undefined) delete env[k];
    else env[k] = v;
  }
  const proc = Bun.spawn([process.execPath, '--no-env-file', ENTRY, ...args], {
    cwd: REPO_ROOT,
    env,
    stdout: 'pipe',
    stderr: 'pipe',
  });
  const [stdout, stderr, exitCode] = await Promise.all([
    new Response(proc.stdout).text(),
    new Response(proc.stderr).text(),
    proc.exited,
  ]);
  return { exitCode, stdout, stderr };
}

describe('bunqueue top: CLI executable E2E against live TCP broker', () => {
  test('renders dedicated help text in plain and --json modes', async () => {
    const plain = await runTopCli(['top', '--help']);
    expect(plain.exitCode).toBe(0);
    expect(plain.stdout).toContain('Usage: bunqueue top');
    expect(plain.stdout).toContain('--interval');
    expect(plain.stdout).not.toContain('\x1b');

    const json = await runTopCli(['top', '--help', '--json']);
    expect(json.exitCode).toBe(0);
    const parsed = JSON.parse(json.stdout) as { ok: boolean; help: string };
    expect(parsed.ok).toBe(true);
    expect(parsed.help).toContain('Usage: bunqueue top');
  });

  test('reports invalid arguments with exit code 2 in plain and --json modes', async () => {
    const bad = await runTopCli(['top', '--interval', '10']);
    expect(bad.exitCode).toBe(2);
    expect(bad.stderr).toContain('Invalid interval');

    const badJson = await runTopCli(['top', '--view', 'invalid', '--json']);
    expect(badJson.exitCode).toBe(2);
    const parsed = JSON.parse(badJson.stderr) as { ok: boolean; error: string };
    expect(parsed.ok).toBe(false);
    expect(parsed.error).toContain('Invalid view');
  });

  test('renders live --once text, FORCE_COLOR styling, DLQ triage view, and --json snapshot', async () => {
    qm = new QueueManager();
    await qm.push('billing', { data: { amount: 100 } });
    await qm.push('emails', { data: { to: 'user@example.com' } });
    qm.pause('emails');
    const failedJob = await qm.push('billing', { data: { amount: '49,90' }, maxAttempts: 1 });
    const pulled = await qm.pull('billing');
    expect(pulled?.id).toBeTruthy();
    await qm.fail(
      failedJob.id === pulled?.id ? failedJob.id : pulled!.id,
      'TypeError: invalid amount (Bearer eyJhbGciOiJIUzI1NiJ9.secret.sig)'
    );
    // If pulled was the first job, also fail the second so DLQ has deterministic entry.
    if (pulled?.id !== failedJob.id) {
      const pulled2 = await qm.pull('billing');
      if (pulled2) {
        await qm.fail(
          pulled2.id,
          'TypeError: invalid amount (Bearer eyJhbGciOiJIUzI1NiJ9.secret.sig)'
        );
      }
    }

    server = createTcpServer(qm, {
      hostname: '127.0.0.1',
      port: 0,
      authTokens: ['e2e-token'],
    });
    const port = String(server.server.port);

    // Non-TTY --once plain text (no ANSI)
    const plain = await runTopCli([
      'top',
      '--once',
      '-H',
      '127.0.0.1',
      '-p',
      port,
      '-t',
      'e2e-token',
    ]);
    expect(plain.exitCode).toBe(0);
    expect(plain.stdout).not.toContain('\x1b');
    expect(plain.stdout).toContain('bunqueue top');
    expect(plain.stdout).toContain('billing');
    expect(plain.stdout).toContain('emails');
    expect(plain.stdout).toContain('PAUSED');

    // FORCE_COLOR=1 emits ANSI styling even on pipe
    const colored = await runTopCli(
      ['top', '--once', '-H', '127.0.0.1', '-p', port, '-t', 'e2e-token'],
      { FORCE_COLOR: '1' }
    );
    expect(colored.exitCode).toBe(0);
    expect(colored.stdout).toContain('\x1b[');

    // DLQ triage view via CLI scrubs inline JWT secrets
    const dlqView = await runTopCli([
      'top',
      '--once',
      '--view',
      'dlq',
      '--queue',
      'billing',
      '-H',
      '127.0.0.1',
      '-p',
      port,
      '-t',
      'e2e-token',
    ]);
    expect(dlqView.exitCode).toBe(0);
    expect(dlqView.stdout).toContain('DLQ Triage: billing');
    expect(dlqView.stdout).toContain('TypeError: invalid amount');
    expect(dlqView.stdout).not.toContain('eyJhbGciOiJIUzI1NiJ9');

    // --json emits one valid JSON document with snapshot + dlqTriage
    const jsonRes = await runTopCli([
      'top',
      '--json',
      '--view',
      'dlq',
      '--queue',
      'billing',
      '-H',
      '127.0.0.1',
      '-p',
      port,
      '-t',
      'e2e-token',
    ]);
    expect(jsonRes.exitCode).toBe(0);
    expect(jsonRes.stdout + jsonRes.stderr).not.toContain('\x1b');
    const doc = JSON.parse(jsonRes.stdout) as {
      ok: boolean;
      snapshot: { queues: Array<{ name: string }> };
      dlqTriage: { queue: string; clusters: unknown[] };
    };
    expect(doc.ok).toBe(true);
    expect(doc.snapshot.queues.map((q) => q.name).sort()).toEqual(['billing', 'emails']);
    expect(doc.dlqTriage.queue).toBe('billing');
    expect(doc.dlqTriage.clusters.length).toBeGreaterThanOrEqual(1);
  });

  test('fails deterministically with exit 1 when broker is unreachable', async () => {
    const res = await runTopCli(['top', '--once', '--json', '-H', '127.0.0.1', '-p', '1']);
    expect(res.exitCode).toBe(1);
    const doc = JSON.parse(res.stderr) as { ok: boolean; error: string };
    expect(doc.ok).toBe(false);
    expect(doc.error).toMatch(/connect|timeout/i);
  });

  test('runs built-in --demo simulator without any broker in --once and --json modes', async () => {
    const once = await runTopCli(['top', '--demo', '--once', '--theme', 'tokyo'], {
      FORCE_COLOR: '1',
    });
    expect(once.exitCode).toBe(0);
    expect(once.stdout).toContain('DEMO');
    expect(once.stdout).toContain('billing-webhooks');
    expect(once.stdout).toContain('[tokyo]');
    expect(once.stdout).toMatch(/[\u2800-\u28ff]/);

    const json = await runTopCli(['top', '--demo', '--view', 'dlq', '--json']);
    expect(json.exitCode).toBe(0);
    const doc = JSON.parse(json.stdout) as {
      ok: boolean;
      snapshot: { queues: unknown[]; webhooks: unknown[] };
      dlqTriage: { clusters: unknown[] };
    };
    expect(doc.ok).toBe(true);
    expect(doc.snapshot.queues.length).toBeGreaterThanOrEqual(4);
    expect(doc.snapshot.webhooks.length).toBeGreaterThanOrEqual(2);
    expect(doc.dlqTriage.clusters.length).toBeGreaterThanOrEqual(2);
  });
});

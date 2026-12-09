/**
 * Real-broker E2E verification that `sdk/conformance/drivers/typescript.ts`
 * forwards optional `weight` in `add` and `addBulk` (both inside `opts` and
 * top-level) and reflects `weight` on `getJob` when > 1.
 */

import { afterAll, beforeAll, describe, expect, test } from 'bun:test';
import { type ChildProcess, spawn } from 'node:child_process';
import { mkdtempSync, rmSync } from 'node:fs';
import { connect, createServer } from 'node:net';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';
import { createInterface } from 'node:readline';

const sleep = (ms: number) => new Promise<void>((r) => setTimeout(r, ms));
const freePort = () =>
  new Promise<number>((res, rej) => {
    const srv = createServer();
    srv.listen(0, '127.0.0.1', () => {
      const addr = srv.address();
      srv.close((e) => (e ? rej(e) : res(typeof addr === 'object' && addr ? addr.port : 0)));
    });
    srv.on('error', rej);
  });

const isListening = (port: number) =>
  new Promise<boolean>((res) => {
    const sock = connect({ host: '127.0.0.1', port });
    const done = (ok: boolean) => {
      sock.destroy();
      res(ok);
    };
    sock.once('connect', () => done(true));
    sock.once('error', () => done(false));
    sock.setTimeout(250, () => done(false));
  });

describe('TypeScript conformance driver weighted rate-limit forwarding', () => {
  const repoRoot = resolve(import.meta.dir, '../../..');
  let dir: string;
  let port: number;
  let proc: ChildProcess;

  beforeAll(async () => {
    dir = mkdtempSync(join(tmpdir(), 'bq-ts-drv-weight-'));
    port = await freePort();
    proc = spawn('bun', ['src/main.ts'], {
      cwd: repoRoot,
      env: {
        PATH: process.env.PATH,
        HOST: '127.0.0.1',
        TCP_PORT: String(port),
        HTTP_PORT: '0',
        BUNQUEUE_EMBEDDED: '0',
        BUNQUEUE_DATA_PATH: join(dir, 'broker.db'),
        LOG_LEVEL: 'error',
      },
      stdio: 'ignore',
    });
    const deadline = Date.now() + 15_000;
    while (!(await isListening(port))) {
      if (proc.exitCode !== null || Date.now() >= deadline) throw new Error('broker failed');
      await sleep(25);
    }
  }, 20_000);

  afterAll(async () => {
    proc?.kill('SIGTERM');
    await sleep(150);
    try {
      proc?.kill('SIGKILL');
    } catch {
      /* already exited */
    }
    rmSync(dir, { recursive: true, force: true });
  });

  test('forwards optional weight in add/addBulk, rejects invalid weight, and omits weight 1', async () => {
    const driver = spawn('bun', ['drivers/typescript.ts'], {
      cwd: resolve(repoRoot, 'sdk/conformance'),
      stdio: ['pipe', 'pipe', 'pipe'],
    });
    const rl = createInterface({ input: driver.stdout });
    const pending = new Map<number, (msg: Record<string, unknown>) => void>();
    rl.on('line', (line) => {
      const msg = JSON.parse(line) as Record<string, unknown>;
      pending.get(Number(msg.id))?.(msg);
      pending.delete(Number(msg.id));
    });
    let nextId = 1;
    const call = (req: Record<string, unknown>) =>
      new Promise<Record<string, unknown>>((resolveCall) => {
        const id = nextId++;
        pending.set(id, resolveCall);
        driver.stdin.write(`${JSON.stringify({ id, ...req })}\n`);
      });

    try {
      expect((await call({ op: 'connect', host: '127.0.0.1', port })).ok).toBe(true);
      const r1 = await call({ op: 'add', queue: 'cw', name: 'a', data: 1, opts: { weight: 700 } });
      const r2 = await call({ op: 'add', queue: 'cw', name: 'b', data: 2, weight: 500 });
      const rBulk = await call({
        op: 'addBulk',
        queue: 'cw',
        entries: [
          { name: 'b1', data: 3, opts: { weight: 400 } },
          { name: 'b2', data: 4, weight: 300 },
          { name: 'b3', data: 5, opts: { weight: 1 } },
        ],
      });
      const rBad = await call({ op: 'add', queue: 'cw', name: 'x', data: {}, opts: { weight: 0 } });
      expect([r1.ok, r2.ok, rBulk.ok, rBad.ok]).toEqual([true, true, true, false]);
      expect(String(rBad.error)).toMatch(/weight/i);

      await sleep(40);
      const ids = [r1.jobId, r2.jobId, ...(rBulk.ids as string[])];
      const jobs = await Promise.all(ids.map((jobId) => call({ op: 'getJob', jobId })));
      expect(jobs.slice(0, 4).map((r) => (r.job as { weight?: number }).weight)).toEqual([
        700, 500, 400, 300,
      ]);
      expect('weight' in (jobs[4].job as Record<string, unknown>)).toBe(false);
      await call({ op: 'close' });
    } finally {
      rl.close();
      driver.kill();
    }
  }, 15_000);
});

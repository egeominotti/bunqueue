import { describe, expect, test } from 'bun:test';
import { AckBatcher } from '../src/ack-batcher.js';
import type { Connection } from '../src/connection.js';
import { ConnectionPool } from '../src/connection-pool.js';
import { CommandError, ConnectionClosedError } from '../src/errors.js';
import { FlowProducer } from '../src/flow.js';
import { Job } from '../src/job.js';
import { Queue } from '../src/queue.js';
import { serializeCommand } from '../src/serialization.js';
import { Worker } from '../src/worker.js';

const sleep = (ms: number) => new Promise<void>((r) => setTimeout(r, ms));
type Cmd = Record<string, unknown>;
type CallFn = (cmd: Cmd, t?: number) => Promise<Cmd>;

function mockConn(fn: CallFn) {
  const cmds: Cmd[] = [];
  const conn = {
    isConnected: true,
    generation: 1,
    call: async (cmd: Cmd, t?: number) => {
      serializeCommand(cmd as { cmd: string }, '1');
      cmds.push(cmd);
      return fn(cmd, t);
    },
    ping: async () => true,
    connect: async () => {},
    close: () => {},
    on() {
      return this;
    },
  };
  return { conn, cmds };
}

function stubW(w: Worker, fn: CallFn) {
  const sent: Cmd[] = [];
  (w.connection as unknown as { call: CallFn }).call = async (c, t) => {
    serializeCommand(c as { cmd: string }, '1');
    sent.push(c);
    return fn(c, t);
  };
  return sent;
}

const pull = (ids: string[], q: string, tokens: string[]) => ({
  ok: true,
  jobs: ids.map((id) => ({ id, queue: q, data: {} })),
  tokens,
});
const empty = { ok: true, jobs: [], tokens: [] };
const opts = { autorun: false, heartbeatIntervalS: 0, pollTimeoutMs: 0 };

async function runOnce(q: string, proc: (j: Job) => Promise<unknown>, ids: string[], t: string[]) {
  let done = false;
  const w = new Worker(q, proc, opts);
  const sent = stubW(w, async (c) => {
    if (c.cmd === 'PULLB' && !done) return ((done = true), pull(ids, q, t));
    return c.cmd === 'PULLB' ? empty : { ok: true };
  });
  w.run();
  await w.waitUntilReady();
  await sleep(35);
  await w.close();
  return sent;
}

describe('W3-1: AckBatcher and Worker result/fallback/in-flight hardening', () => {
  test('ACKB omits results on void, preserves null, splits mixed, falls back on CommandError', async () => {
    const { conn, cmds } = mockConn(async () => ({ ok: true }));
    const b = new AckBatcher(conn as unknown as Connection, 10, 50);
    const ok: boolean[] = [];
    const add = (id: string, res: unknown) =>
      b.add({ id, token: `t-${id}`, result: res, onSettled: (e, a) => ok.push(!e && a === true) });
    add('u1', undefined);
    add('u2', undefined);
    await b.flush();
    expect(cmds[0]).toEqual({ cmd: 'ACKB', ids: ['u1', 'u2'], tokens: ['t-u1', 't-u2'] });
    expect('results' in cmds[0]).toBe(false);
    cmds.length = 0;
    add('n1', null);
    add('u3', undefined);
    add('v1', { ok: 1 });
    await b.flush();
    expect(cmds).toHaveLength(2);
    expect(cmds.find((c) => 'results' in c)?.results).toEqual([null, { ok: 1 }]);
    expect(cmds.find((c) => !('results' in c))?.ids).toEqual(['u3']);
    expect(ok.every(Boolean)).toBe(true);

    const fb = mockConn(async (c) => {
      if (c.cmd === 'ACKB' && (c.ids as string[]).includes('s')) throw new CommandError('bad');
      if (c.cmd === 'ACK' && c.id === 's') throw new CommandError('expired');
      return { ok: true };
    });
    const fbB = new AckBatcher(fb.conn as unknown as Connection, 10, 50);
    const out: Record<string, [unknown, boolean | undefined]> = {};
    const items: ReadonlyArray<[string, unknown]> = [
      ['g1', null],
      ['s', 1],
      ['g2', 'ok'],
    ];
    for (const [id, result] of items) {
      fbB.add({ id, token: `t-${id}`, result, onSettled: (e, a) => (out[id] = [e, a]) });
    }
    await fbB.flush();
    expect(out.g1).toEqual([undefined, true]);
    expect(out.g2).toEqual([undefined, true]);
    expect(out.s[0]).toBeInstanceOf(CommandError);
    expect(out.s[1]).toBeUndefined();
  });

  test('flushAll waits for in-flight ACKB and single ACK preserves null while omitting undefined', async () => {
    let release!: () => void;
    const { conn } = mockConn(() => new Promise((r) => (release = () => r({ ok: true }))));
    const b = new AckBatcher(conn as unknown as Connection, 1, 50);
    let flags = 0;
    b.add({ id: 'j1', token: 't1', result: 1, onSettled: () => (flags |= 1) });
    const waitP = b.flushAll().then(() => (flags |= 2));
    await sleep(15);
    expect(flags).toBe(0);
    release();
    await waitP;
    expect(flags).toBe(3);

    const fn = async (j: Job) => (j.id === 'jn' ? null : undefined);
    const sent = await runOnce('na', fn, ['jn', 'jv'], ['tn', 'tv']);
    expect(sent.find((c) => c.cmd === 'ACK' && c.id === 'jn')?.result).toBeNull();
    const v = sent.find((c) => c.cmd === 'ACK' && c.id === 'jv');
    expect(v).toEqual({ cmd: 'ACK', id: 'jv', token: 'tv' });
    expect(v && 'result' in v).toBe(false);
  });
});

describe('W3-2: Worker isolation, external transitions, registration, force close, redelivery', () => {
  test('throwing listener never sends FAIL; external transitions suppress ACK', async () => {
    let idx = 0;
    const w1 = new Worker('iso', async () => 'done', { ...opts, concurrency: 1 });
    w1.on('completed', () => {
      throw new Error('boom');
    });
    const s1 = stubW(w1, async (c) => {
      if (c.cmd === 'PULLB' && idx < 2) return pull([`j-${++idx}`], 'iso', [`t-${idx}`]);
      return c.cmd === 'PULLB' ? empty : { ok: true };
    });
    w1.run();
    await w1.waitUntilReady();
    await sleep(50);
    await w1.close();
    expect(s1.filter((c) => c.cmd === 'ACK')).toHaveLength(2);
    expect(s1.filter((c) => c.cmd === 'FAIL')).toHaveLength(0);

    const extFn = (j: Job) => (j.id === 'd1' ? j.moveToDelayed(5000) : j.moveToWaitingChildren());
    const s2 = await runOnce('ext', extFn, ['d1', 'w1'], ['td', 'tw']);
    expect(s2.some((c) => c.cmd === 'MoveToDelayed' && c.id === 'd1')).toBe(true);
    expect(s2.some((c) => c.cmd === 'MoveToWaitingChildren' && c.id === 'w1')).toBe(true);
    expect(s2.filter((c) => c.cmd === 'ACK')).toHaveLength(0);
  });

  test('register retry, canonical UnrecoverableError, ready leak guard, force close, redelivery', async () => {
    let reg = 0;
    let readyCount = 0;
    let pulled = false;
    const failUnrec = async () => {
      const e = new Error('canonical');
      e.name = 'UnrecoverableError';
      throw e;
    };
    const w = new Worker('reg', failUnrec, opts);
    w.on('ready', () => (readyCount += 1));
    const sent = stubW(w, async (c) => {
      if (c.cmd === 'RegisterWorker' && ++reg === 1) throw new ConnectionClosedError('down');
      if (c.cmd === 'PULLB' && !pulled) return ((pulled = true), pull(['u1'], 'reg', ['tu1']));
      return c.cmd === 'PULLB' ? empty : { ok: true };
    });
    w.run();
    await sleep(25);
    expect(readyCount).toBe(0);
    await w.waitUntilReady();
    await sleep(30);
    await w.close();
    expect(readyCount).toBe(1);
    expect(sent.find((c) => c.cmd === 'FAIL')?.unrecoverable).toBe(true);
    const before = w.listenerCount('ready');
    let replayed = 0;
    w.on('ready', () => (replayed += 1));
    expect([replayed, w.listenerCount('ready')]).toEqual([1, before]);

    const wf = new Worker('force', async () => 'ok', { ...opts, pollTimeoutMs: 30_000 });
    let rejPull: ((e: Error) => void) | null = null;
    stubW(wf, async (c) =>
      c.cmd === 'PULLB' ? new Promise((_r, j) => (rejPull = j)) : { ok: true }
    );
    (wf.connection as unknown as { close: () => void }).close = () =>
      rejPull?.(new ConnectionClosedError('closed'));
    wf.run();
    await wf.waitUntilReady();
    await sleep(15);
    const t0 = performance.now();
    await Promise.all([wf.close(false), wf.close(true)]);
    expect(performance.now() - t0).toBeLessThan(300);

    const hbs: Cmd[] = [];
    const fins: Array<() => void> = [];
    let pulls = 0;
    const rdProc = async () => (await new Promise<void>((r) => fins.push(r)), 'ok');
    const wr = new Worker('rd', rdProc, { ...opts, concurrency: 2, heartbeatIntervalS: 0.02 });
    stubW(wr, async (c) => {
      if (c.cmd === 'JobHeartbeatB') hbs.push(c);
      if (c.cmd === 'PULLB' && pulls < 2) return pull(['same'], 'rd', [`tok-${++pulls}`]);
      return c.cmd === 'PULLB' ? empty : { ok: true };
    });
    wr.run();
    await wr.waitUntilReady();
    await sleep(35);
    fins[0]?.();
    await sleep(15);
    hbs.length = 0;
    await sleep(45);
    expect(hbs.some((h) => JSON.stringify(h.tokens) === '["tok-2"]')).toBe(true);
    fins[1]?.();
    await wr.close();
  });
});

describe('W3-4: Queue, Job, Groups, Admin and FlowProducer hardening', () => {
  test('Queue pagination, waitForJob, GetDeduplicationJobId, addBulk, Job, Groups, Admin, Flow', async () => {
    const fixed: Record<string, Cmd> = {
      GetDeduplicationJobId: { ok: true, data: { jobId: 'dedup-42' } },
      GetJobs: { ok: true, jobs: [] },
      WaitJob: { ok: true, completed: false },
      GetResult: { ok: true, result: { ans: 7 } },
      PUSHB: { ok: true, ids: ['only-one'] },
      PauseGroup: { ok: true, data: { changed: true } },
      GetGroupConcurrency: { ok: true, data: { concurrency: 3 } },
      GetGroupsJobsCount: { ok: true, data: { count: 9 } },
      Prometheus: { ok: true, data: { metrics: 'bunqueue_up 1' } },
      StorageStatus: { ok: true, data: { diskFull: false } },
      ExtendLocks: { ok: true, count: 2 },
      TrimEvents: { ok: true, data: { removed: 4 } },
    };
    const { conn, cmds } = mockConn(async (c) =>
      c.cmd === 'GetState'
        ? { ok: true, state: c.id === 'done' ? 'completed' : 'unknown' }
        : (fixed[String(c.cmd)] ?? { ok: true, data: {} })
    );
    const q = new Queue('q', { connection: conn });
    expect(await q.getDeduplicationJobId('dk')).toBe('dedup-42');
    await q.getJobs({ start: 1500, end: -1, asc: false });
    expect(cmds[1]).toEqual({ cmd: 'GetJobs', queue: 'q', offset: 1500, limit: 1000, asc: false });
    expect(await q.waitForJob('done', 100)).toEqual({ ans: 7 });
    expect(await q.addBulk([])).toEqual([]);
    await expect(q.waitForJob('missing', 100)).rejects.toThrow(CommandError);
    const optA = { repeat: { every: 1000, limit: undefined }, groupMaxSize: 5 };
    await expect(
      q.addBulk([
        { name: 'a', data: undefined, opts: optA },
        { name: 'b', data: 1 },
      ])
    ).rejects.toThrow(CommandError);
    expect(await q.pauseGroup('g1')).toBe(true);
    expect(await q.getGroupConcurrency('g1')).toBe(3);
    expect(await q.getGroupsJobsCount()).toBe(9);
    expect(await q.getPrometheusMetrics()).toBe('bunqueue_up 1');
    expect(await q.getStorageStatus()).toEqual({ diskFull: false });
    expect(await q.extendJobLocks([{ id: '1', token: 't1', duration: 1000 }])).toBe(2);
    expect(await q.trimEvents(50)).toBe(4);

    const job = new Job({ id: 'j1', queue: 'q', data: { v: 1 }, progress: 0 }, conn);
    await expect(job.extendLock(5000)).rejects.toThrow(CommandError);
    await job.updateProgress(45);
    await job.updateData({ v: 2 });
    await job.heartbeat({ duration: 9000, token: 'tok-x' });
    expect([job.progress, job.data]).toEqual([45, { v: 2 }]);
    expect(cmds.at(-1)).toEqual({ cmd: 'JobHeartbeat', id: 'j1', token: 'tok-x', duration: 9000 });

    const pool = new ConnectionPool(2);
    new FlowProducer({ connection: pool }).close();
    pool.close();
    const g: Record<string, Cmd> = {
      root: { id: 'root', queue: 'a', data: {}, childrenIds: ['l', 'r'] },
      l: { id: 'l', queue: 'a', data: {}, childrenIds: ['s'] },
      r: { id: 'r', queue: 'a', data: {}, childrenIds: ['s'] },
      s: { id: 's', queue: 'a', data: {}, childrenIds: [] },
    };
    const fpConn = mockConn(async (c) => ({ ok: true, job: g[String(c.id)] ?? null })).conn;
    const fp = new FlowProducer({ connection: fpConn });
    expect((await fp.getFlow({ id: 'root', maxChildren: -1 }))?.children).toBeUndefined();
    expect(await fp.getFlow({ id: 'root', queueName: 'other' })).toBeNull();
    const d = await fp.getFlow({ id: 'root', queueName: 'a' });
    expect(d?.children?.map((c) => c.children?.[0].job.id)).toEqual(['s', 's']);
  });
});

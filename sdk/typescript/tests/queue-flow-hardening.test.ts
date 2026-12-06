import { describe, expect, test } from 'bun:test';
import { ConnectionPool } from '../src/connection-pool.js';
import { CommandError } from '../src/errors.js';
import { FlowProducer } from '../src/flow.js';
import { Job } from '../src/job.js';
import { Queue } from '../src/queue.js';
import { serializeCommand } from '../src/serialization.js';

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

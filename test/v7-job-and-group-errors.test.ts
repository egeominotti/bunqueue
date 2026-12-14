/**
 * BullMQ v7 Native Parity — Task 1:
 * - `GroupStatus`, `ConcurrencyOptions`, `GroupMetaOptions`
 * - `GroupMaxSizeExceededError` across Embedded, TCP, Queue.add, Queue.addBulk, FlowProducer.add
 * - `Job.gid` across Queue.add, Queue.addBulk, Queue.getJob, Worker, FlowProducer.add,
 *   Job.fromJSON, Job.fromJob, asJSON, asJSONSandbox, SandboxedWorker
 * - `Job.fromJob(queue, job)`, `job.asJSONSandbox()`, `job.setBatch(jobs)` / `job.getBatch()`
 */
import { afterEach, describe, expect, test } from 'bun:test';
import { mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import {
  BunqueueError,
  GroupMaxSizeExceededError,
  GroupStatus,
  Job,
  SandboxedWorker,
  type ConcurrencyOptions,
  type GroupMetaOptions,
  type JobJsonSandbox,
  type SandboxedJob,
} from '../src/client';
import {
  type CoreE2eHarness,
  MODES,
  closeHarness,
  startHarness,
  waitForState,
  waitUntil,
} from './docs-guide-support';

let harness: CoreE2eHarness | null = null;
const scratchDirs: string[] = [];
const sandboxWorkers: SandboxedWorker[] = [];

afterEach(async () => {
  for (const sw of sandboxWorkers.splice(0)) {
    await sw.stop(true).catch(() => undefined);
  }
  await closeHarness(harness);
  harness = null;
  for (const dir of scratchDirs.splice(0)) {
    rmSync(dir, { recursive: true, force: true });
  }
});

function writeProcessor(source: string): string {
  const dir = mkdtempSync(join(tmpdir(), 'bunqueue-v7-gid-sandbox-'));
  scratchDirs.push(dir);
  const filePath = join(dir, 'processor.ts');
  writeFileSync(filePath, source);
  return filePath;
}

describe('v7 GroupStatus & group option types', () => {
  test('GroupStatus exposes runtime enum values Waiting, Limited, Maxed, Paused', () => {
    expect(GroupStatus.Waiting).toBe('waiting');
    expect(GroupStatus.Limited).toBe('limited');
    expect(GroupStatus.Maxed).toBe('maxed');
    expect(GroupStatus.Paused).toBe('paused');
    expect(Object.values(GroupStatus).sort()).toEqual(['limited', 'maxed', 'paused', 'waiting']);

    const status: GroupStatus = GroupStatus.Waiting;
    const conc: ConcurrencyOptions = { ttlSeconds: 30 };
    const meta: GroupMetaOptions = { concurrency: 4, limit: { max: 10, duration: 1000 } };
    expect(status).toBe('waiting');
    expect(conc.ttlSeconds).toBe(30);
    expect(meta.concurrency).toBe(4);
  });

  test('GroupMaxSizeExceededError extends BunqueueError with stable name', () => {
    const err = new GroupMaxSizeExceededError('Group alpha has reached its maximum size of 2');
    expect(err).toBeInstanceOf(Error);
    expect(err).toBeInstanceOf(BunqueueError);
    expect(err).toBeInstanceOf(GroupMaxSizeExceededError);
    expect(err.name).toBe('GroupMaxSizeExceededError');
    expect(err.message).toBe('Group alpha has reached its maximum size of 2');
  });
});

for (const mode of MODES) {
  describe(`v7 GroupMaxSizeExceededError [${mode}]`, () => {
    test('queue.add throws GroupMaxSizeExceededError when group.maxSize is reached', async () => {
      harness = await startHarness('v7-maxsize-add', mode);
      const queue = harness.queue<{ seq: number }>('v7-maxsize-add-q');

      await queue.add('item', { seq: 1 }, { group: { id: 'tenant-1', maxSize: 2 } });
      await queue.add('item', { seq: 2 }, { group: { id: 'tenant-1', maxSize: 2 } });

      let caught: unknown;
      try {
        await queue.add('item', { seq: 3 }, { group: { id: 'tenant-1', maxSize: 2 } });
      } catch (err) {
        caught = err;
      }
      expect(caught).toBeInstanceOf(GroupMaxSizeExceededError);
      expect(caught).toBeInstanceOf(BunqueueError);
      expect((caught as Error).name).toBe('GroupMaxSizeExceededError');
      expect((caught as Error).message).toContain('tenant-1');
      expect((caught as Error).message).toContain('maximum size of 2');
    }, 15_000);

    test('queue.add throws GroupMaxSizeExceededError even when groupId contains infrastructure keywords', async () => {
      harness = await startHarness('v7-maxsize-keyword', mode);
      const queue = harness.queue<{ seq: number }>('v7-maxsize-keyword-q');

      await queue.add('item', { seq: 1 }, { group: { id: 'tenant:database', maxSize: 1 } });

      let caught: unknown;
      try {
        await queue.add('item', { seq: 2 }, { group: { id: 'tenant:database', maxSize: 1 } });
      } catch (err) {
        caught = err;
      }
      expect(caught).toBeInstanceOf(GroupMaxSizeExceededError);
      expect((caught as Error).name).toBe('GroupMaxSizeExceededError');
      expect((caught as Error).message).toBe(
        'Group tenant:database has reached its maximum size of 1'
      );
    }, 15_000);

    test('queue.addBulk throws GroupMaxSizeExceededError atomically when group.maxSize is exceeded', async () => {
      harness = await startHarness('v7-maxsize-bulk', mode);
      const queue = harness.queue<{ seq: number }>('v7-maxsize-bulk-q');

      await queue.add('seed', { seq: 1 }, { group: { id: 'bulk-g', maxSize: 2 } });

      let caught: unknown;
      try {
        await queue.addBulk([
          { name: 'b2', data: { seq: 2 }, opts: { group: { id: 'bulk-g', maxSize: 2 } } },
          { name: 'b3', data: { seq: 3 }, opts: { group: { id: 'bulk-g', maxSize: 2 } } },
        ]);
      } catch (err) {
        caught = err;
      }
      expect(caught).toBeInstanceOf(GroupMaxSizeExceededError);
      expect(caught).toBeInstanceOf(BunqueueError);
      expect((caught as Error).name).toBe('GroupMaxSizeExceededError');
      expect(await queue.getGroupJobsCount('bulk-g')).toBe(1);
    }, 15_000);

    test('FlowProducer.add throws GroupMaxSizeExceededError when flow exceeds group.maxSize', async () => {
      harness = await startHarness('v7-maxsize-flow', mode);
      const queue = harness.queue<{ seq: number }>('v7-maxsize-flow-q');
      const flow = harness.flow();

      await queue.add('seed', { seq: 1 }, { group: { id: 'flow-g', maxSize: 1 } });

      let caught: unknown;
      try {
        await flow.add({
          name: 'leaf',
          queueName: queue.name,
          data: { seq: 2 },
          opts: { group: { id: 'flow-g', maxSize: 1 } },
        });
      } catch (err) {
        caught = err;
      }
      expect(caught).toBeInstanceOf(GroupMaxSizeExceededError);
      expect((caught as Error).name).toBe('GroupMaxSizeExceededError');
    }, 15_000);
  });

  describe(`v7 Job ergonomics: gid, fromJob, asJSONSandbox, setBatch/getBatch [${mode}]`, () => {
    test('job.gid is populated across Queue.add, addBulk, getJob, Worker, FlowProducer.add, fromJSON, fromJob, asJSON, asJSONSandbox', async () => {
      harness = await startHarness('v7-job-gid', mode);
      const queue = harness.queue<
        { step: number },
        string,
        'task' | 'bulk' | 'flow-leaf' | 'flow-root'
      >('v7-job-gid-q');

      // 1. Queue.add with string group id
      const added = await queue.add(
        'task',
        { step: 1 },
        { group: { id: 'grp-alpha' }, priority: 3 }
      );
      expect(added.gid).toBe('grp-alpha');
      expect(added.asJSON().gid).toBe('grp-alpha');

      const sandboxJson: JobJsonSandbox<
        { step: number },
        string,
        'task' | 'bulk' | 'flow-leaf' | 'flow-root'
      > = added.asJSONSandbox();
      expect(sandboxJson.id).toBe(added.id);
      expect(sandboxJson.name).toBe('task');
      expect(sandboxJson.data).toEqual({ step: 1 });
      expect(sandboxJson.gid).toBe('grp-alpha');
      expect(sandboxJson.queueName).toBe(queue.name);
      expect(sandboxJson.queueQualifiedName).toBe(`bull:${queue.name}`);
      expect(sandboxJson.prefix).toBe('bull');
      expect(sandboxJson.priority).toBe(3);

      // 2. Ungrouped job has undefined gid
      const ungrouped = await queue.add('task', { step: 0 });
      expect(ungrouped.gid).toBeUndefined();
      expect(ungrouped.asJSON().gid).toBeUndefined();
      expect(ungrouped.asJSONSandbox().gid).toBeUndefined();

      // 3. Queue.addBulk with numeric group id -> stringified gid
      const [bulkJob] = await queue.addBulk([
        { name: 'bulk', data: { step: 2 }, opts: { group: { id: 909 } } },
      ]);
      expect(bulkJob.gid).toBe('909');
      expect(bulkJob.asJSON().gid).toBe('909');
      expect(bulkJob.asJSONSandbox().gid).toBe('909');

      // 4. Queue.getJob preserves gid
      const fetched = await queue.getJob(added.id);
      expect(fetched).not.toBeNull();
      expect(fetched?.gid).toBe('grp-alpha');
      expect(fetched?.asJSON().gid).toBe('grp-alpha');
      expect(fetched?.asJSONSandbox().gid).toBe('grp-alpha');

      // 5. Job.fromJSON preserves gid (from asJSON, toJSON, and opts.group fallback)
      const fromRaw = Job.fromJSON(queue, added.asJSON());
      expect(fromRaw.gid).toBe('grp-alpha');
      expect(fromRaw.asJSON().gid).toBe('grp-alpha');
      expect(fromRaw.asJSONSandbox().gid).toBe('grp-alpha');

      const fromOptsFallback = Job.fromJSON(queue, {
        id: 'manual-1',
        name: 'task',
        data: JSON.stringify({ step: 99 }),
        opts: JSON.stringify({ group: { id: 77 } }),
      });
      expect(fromOptsFallback.gid).toBe('77');

      // 6. Job.fromJob clones fields and binds queue
      const cloned = Job.fromJob(queue, added);
      expect(cloned).toBeInstanceOf(Job);
      expect(cloned).not.toBe(added);
      expect(cloned.id).toBe(added.id);
      expect(cloned.name).toBe(added.name);
      expect(cloned.data).toEqual(added.data);
      expect(cloned.gid).toBe('grp-alpha');
      expect(cloned.priority).toBe(3);
      expect(cloned.queueName).toBe(queue.name);
      expect(cloned.asJSON().gid).toBe('grp-alpha');
      expect(cloned.asJSONSandbox().gid).toBe('grp-alpha');

      // Mutating cloned opts does not mutate original
      cloned.opts.priority = 999;
      expect(added.opts.priority).toBe(3);

      // Bound queue operations work on cloned job
      expect(await cloned.getState()).toBe('prioritized');
      await cloned.log('logged-via-fromJob');
      const logs = await queue.getJobLogs(added.id);
      expect(logs.logs.some((line) => line.includes('logged-via-fromJob'))).toBe(true);

      // Invalid Job.fromJob input
      expect(() => Job.fromJob(queue, null as never)).toThrow(TypeError);

      // 7. FlowProducer.add preserves gid on parent & child
      const flow = harness.flow();
      const tree = await flow.add<{ step: number }, string, 'flow-root' | 'flow-leaf'>({
        name: 'flow-root',
        queueName: queue.name,
        data: { step: 4 },
        opts: { group: { id: 'grp-flow-parent' } },
        children: [
          {
            name: 'flow-leaf',
            queueName: queue.name,
            data: { step: 3 },
            opts: { group: { id: 'grp-flow-child' } },
          },
        ],
      });
      expect(tree.job.gid).toBe('grp-flow-parent');
      expect(tree.job.asJSON().gid).toBe('grp-flow-parent');
      expect(tree.job.asJSONSandbox().gid).toBe('grp-flow-parent');
      expect(tree.children?.[0]?.job.gid).toBe('grp-flow-child');
      expect(tree.children?.[0]?.job.asJSON().gid).toBe('grp-flow-child');
      expect(tree.children?.[0]?.job.asJSONSandbox().gid).toBe('grp-flow-child');

      // 8. Worker processor observes job.gid and job.asJSONSandbox().gid
      const seenGids = new Map<
        string,
        { gid: string | undefined; sandboxGid: string | undefined }
      >();
      const worker = harness.worker<
        { step: number },
        string,
        'task' | 'bulk' | 'flow-leaf' | 'flow-root'
      >(
        queue.name,
        async (job) => {
          seenGids.set(job.id, { gid: job.gid, sandboxGid: job.asJSONSandbox().gid });
          return `ok-${job.gid ?? 'none'}`;
        },
        { concurrency: 2 }
      );
      await waitForState(queue, added.id, 'completed', 10_000);
      await waitForState(queue, bulkJob.id, 'completed', 10_000);
      await waitForState(queue, ungrouped.id, 'completed', 10_000);
      await waitForState(queue, tree.job.id, 'completed', 10_000);
      await worker.close();

      expect(seenGids.get(added.id)).toEqual({ gid: 'grp-alpha', sandboxGid: 'grp-alpha' });
      expect(seenGids.get(bulkJob.id)).toEqual({ gid: '909', sandboxGid: '909' });
      expect(seenGids.get(ungrouped.id)).toEqual({ gid: undefined, sandboxGid: undefined });
      expect(seenGids.get(tree.children![0]!.job.id)).toEqual({
        gid: 'grp-flow-child',
        sandboxGid: 'grp-flow-child',
      });
      expect(seenGids.get(tree.job.id)).toEqual({
        gid: 'grp-flow-parent',
        sandboxGid: 'grp-flow-parent',
      });
    }, 20_000);

    test('SandboxedWorker processor receives job.gid and supports asJSONSandbox()', async () => {
      harness = await startHarness('v7-sandbox-gid', mode);
      const queue = harness.queue<{ val: number }>('v7-sandbox-gid-q');

      const procPath = writeProcessor(`
        export default async (job: {
          id: string;
          gid?: string;
          data: { val: number };
          asJSONSandbox: () => Promise<{ gid?: string; queueName: string; prefix: string }>;
        }) => {
          const sandboxJson = await job.asJSONSandbox();
          return {
            gid: job.gid ?? null,
            sandboxGid: sandboxJson.gid ?? null,
            queueName: sandboxJson.queueName,
            prefix: sandboxJson.prefix,
            val: job.data.val,
          };
        };
      `);

      const sw = new SandboxedWorker(queue.name, {
        processor: procPath,
        concurrency: 1,
        ...(mode === 'embedded'
          ? { embedded: true }
          : { embedded: false, connection: harness.connection() }),
      });
      sandboxWorkers.push(sw);

      let completedResult: unknown;
      sw.on('completed', (_job, result) => {
        completedResult = result;
      });
      await sw.start();

      const job = await queue.add('sb', { val: 42 }, { group: { id: 'sandbox-tenant' } });
      expect(job.gid).toBe('sandbox-tenant');
      await waitUntil(() => completedResult !== undefined, 'sandboxed completion', 10_000);
      await sw.stop();

      expect(completedResult).toEqual({
        gid: 'sandbox-tenant',
        sandboxGid: 'sandbox-tenant',
        queueName: queue.name,
        prefix: 'bull',
        val: 42,
      });

      // Compile-time type check that SandboxedJob exposes optional gid
      const typeCheck: SandboxedJob['gid'] = 'sandbox-tenant';
      expect(typeCheck).toBe('sandbox-tenant');
    }, 20_000);

    test('job.setBatch(jobs) and job.getBatch() round-trip, isolate copies, and work in batch Worker', async () => {
      harness = await startHarness('v7-job-batch', mode);
      const queue = harness.queue<{ idx: number }>('v7-job-batch-q');

      const j1 = await queue.add('b', { idx: 1 });
      const j2 = await queue.add('b', { idx: 2 });

      // Default unset returns empty array
      expect(j1.getBatch()).toEqual([]);

      // Round-trip & defensive copies
      const source = [j1, j2];
      j1.setBatch(source);
      source.push(j1);
      expect(j1.getBatch()).toHaveLength(2);
      expect(j1.getBatch().map((m) => m.id)).toEqual([j1.id, j2.id]);

      const returned = j1.getBatch();
      returned.pop();
      expect(j1.getBatch()).toHaveLength(2);

      // Works on frozen job via module-level WeakMap (distinct order from cloned [j1, j2])
      const frozen = Job.fromJob(queue, j1);
      Object.freeze(frozen);
      expect(frozen.getBatch().map((m) => m.id)).toEqual([j1.id, j2.id]);
      expect(() => frozen.setBatch([j2, j1])).not.toThrow();
      expect(frozen.getBatch().map((m) => m.id)).toEqual([j2.id, j1.id]);
      expect(j1.getBatch().map((m) => m.id)).toEqual([j1.id, j2.id]);

      // Works end-to-end inside a real batch Worker
      const observedBatches: string[][] = [];
      const worker = harness.worker<{ idx: number }, number>(
        queue.name,
        async (leader) => {
          const members = leader.getBatch();
          observedBatches.push(members.map((m) => m.id));
          return members.length;
        },
        {
          concurrency: 1,
          batch: { size: 2, minSize: 2, timeout: 100 },
        }
      );
      await waitForState(queue, j1.id, 'completed', 10_000);
      await waitForState(queue, j2.id, 'completed', 10_000);
      await worker.close();

      expect(observedBatches).toEqual([[j1.id, j2.id]]);
    }, 20_000);
  });
}

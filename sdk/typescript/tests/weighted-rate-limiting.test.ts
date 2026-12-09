/**
 * Unit tests for per-job `weight` (TPM / cost budgets) on the legacy SDK:
 * validation, wire omission at 1, PUSH/PUSHB/PUSHF forwarding, and Job reflection.
 */

import { describe, expect, test } from 'bun:test';
import { Bunqueue } from '../src/bunqueue/bunqueue.js';
import type { ConnectionLike, Response } from '../src/connection-types.js';
import { planFlows } from '../src/flow-plan.js';
import { Job } from '../src/job.js';
import { Queue } from '../src/queue.js';
import { type JobOptions, wireJobOptions } from '../src/types.js';

const noop = async () => 'ok';
const BAD_WEIGHTS: unknown[] = [
  0,
  -1,
  -500,
  1.5,
  Number.NaN,
  Number.POSITIVE_INFINITY,
  Number.NEGATIVE_INFINITY,
  Number.MAX_SAFE_INTEGER + 1,
  '5',
  null,
  true,
  {},
];

function mockConnection(responder: (cmd: Record<string, unknown>) => Response) {
  const sent: Array<Record<string, unknown>> = [];
  const conn: ConnectionLike = {
    isConnected: true,
    generation: 1,
    connect: async () => {},
    ping: async () => true,
    close: () => {},
    call: async <R = Response>(cmd: Record<string, unknown> & { cmd: string }) => {
      sent.push(cmd);
      return responder(cmd) as R;
    },
  };
  return { conn, sent };
}

describe('legacy weight validation & wire compatibility', () => {
  test('rejects invalid weights before sending on add, addBulk, flows, and schedulers', async () => {
    const { conn, sent } = mockConnection(() => ({ ok: true, id: 'j-1', ids: ['j-1'] }));
    const queue = new Queue('w-val', { connection: conn });

    for (const bad of BAD_WEIGHTS) {
      const weight = bad as number;
      expect(() => wireJobOptions({ weight })).toThrow(/weight/i);
      await expect(queue.add('op', { n: 1 }, { weight })).rejects.toThrow(/weight/i);
      await expect(
        queue.addBulk([
          { name: 'ok', data: { n: 1 }, opts: { weight: 10 } },
          { name: 'bad', data: { n: 2 }, opts: { weight } },
        ])
      ).rejects.toThrow(/jobs\[1\]:.*weight/i);
      expect(() =>
        planFlows([{ name: 'root', queueName: 'w-val', opts: { weight } }], undefined, () => 'f1')
      ).toThrow(/weight/i);
    }
    await expect(
      queue.upsertJobScheduler('s-bad', { every: 5000 }, { name: 't', opts: { weight: 256 } })
    ).rejects.toThrow(/weight/i);
    expect(sent).toHaveLength(0);
  });

  test('omits weight on wire when undefined or 1 and includes it when > 1', async () => {
    let seq = 0;
    const { conn, sent } = mockConnection((cmd) => {
      if (cmd.cmd === 'PUSH') return { ok: true, id: `id-${++seq}` };
      if (cmd.cmd === 'PUSHB') {
        return {
          ok: true,
          ids: Array.from({ length: (cmd.jobs as unknown[]).length }, () => `id-${++seq}`),
        };
      }
      if (cmd.cmd === 'Cron') return { ok: true, cron: { name: cmd.name, queue: cmd.queue } };
      return { ok: true };
    });
    const queue = new Queue('w-wire', { connection: conn });

    const jDef = await queue.add('a', 1);
    const jOne = await queue.add('b', 2, { weight: 1 });
    const jHeavy = await queue.add('c', 3, { weight: 4096 });
    const jMax = await queue.add('d', 4, { weight: Number.MAX_SAFE_INTEGER });
    expect(['weight' in sent[0], 'weight' in sent[1], sent[2].weight, sent[3].weight]).toEqual([
      false,
      false,
      4096,
      Number.MAX_SAFE_INTEGER,
    ]);
    expect([jDef.weight, 'weight' in jDef.opts, jOne.weight, 'weight' in jOne.opts]).toEqual([
      undefined,
      false,
      undefined,
      false,
    ]);
    expect([jHeavy.weight, jHeavy.opts.weight, jMax.opts.weight]).toEqual([
      4096,
      4096,
      Number.MAX_SAFE_INTEGER,
    ]);

    const bulk = await queue.addBulk([
      { name: 'b1', data: 1 },
      { name: 'b2', data: 2, opts: { weight: 1 } },
      { name: 'b3', data: 3, opts: { weight: 2048 } },
    ]);
    const bulkWire = sent[4].jobs as Array<Record<string, unknown>>;
    expect(['weight' in bulkWire[0], 'weight' in bulkWire[1], bulkWire[2].weight]).toEqual([
      false,
      false,
      2048,
    ]);
    expect([bulk[0].weight, bulk[1].weight, bulk[2].weight, bulk[2].opts.weight]).toEqual([
      undefined,
      undefined,
      2048,
      2048,
    ]);

    const plan = planFlows(
      [
        {
          name: 'p',
          queueName: 'w-wire',
          opts: { weight: 1 },
          children: [{ name: 'c', queueName: 'w-wire', opts: { weight: 512 } }],
        },
      ],
      undefined,
      () => `fid-${++seq}`
    );
    expect([plan.jobs[0].input.weight, 'weight' in plan.jobs[1].input]).toEqual([512, false]);
    await expect(
      queue.upsertJobScheduler('s2', { every: 5000 }, { name: 't', opts: { weight: 256 } })
    ).rejects.toThrow(/weight/i);
    expect(sent).toHaveLength(5);
  });

  test('Job reflects raw weight when > 1 and Bunqueue forwards defaultJobOptions.weight', async () => {
    const unit = new Job({ id: '2', queue: 'q', data: {}, weight: 1 });
    const heavy = new Job({ id: '3', queue: 'q', data: {}, weight: 8192 });
    expect([unit.weight, 'weight' in unit.opts, heavy.weight, heavy.opts.weight]).toEqual([
      undefined,
      false,
      8192,
      8192,
    ]);

    const app = new Bunqueue('simple-w', {
      processor: noop,
      autorun: false,
      defaultJobOptions: { weight: 500 } satisfies JobOptions,
    });
    const cmds: Array<Record<string, unknown>> = [];
    (app.queue.connection as unknown as { call: ConnectionLike['call'] }).call = (async (
      cmd: Record<string, unknown>
    ) => {
      cmds.push(cmd);
      return cmd.cmd === 'PUSHB' ? { ok: true, ids: ['b1', 'b2'] } : { ok: true, id: 's1' };
    }) as ConnectionLike['call'];
    try {
      const defJob = await app.add('p1', { x: 1 });
      const unitOverride = await app.add('p2', { x: 2 }, { weight: 1 });
      const bulkJobs = await app.addBulk([
        { name: 'b1', data: { x: 3 } },
        { name: 'b2', data: { x: 4 }, opts: { weight: 1200 } },
      ]);
      expect([cmds[0].weight, defJob.weight, defJob.opts.weight]).toEqual([500, 500, 500]);
      expect(['weight' in cmds[1], unitOverride.weight]).toEqual([false, undefined]);
      const bulkEntries = cmds[2].jobs as Array<Record<string, unknown>>;
      expect([bulkEntries[0].weight, bulkEntries[1].weight, bulkJobs[1].opts.weight]).toEqual([
        500, 1200, 1200,
      ]);
    } finally {
      await app.close(true);
    }
  });
});

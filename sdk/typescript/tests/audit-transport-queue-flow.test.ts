/**
 * Focused RED -> GREEN regressions for TypeScript SDK audit bugs #4, #7, #8:
 * - #4: Off-by-4-byte 64 MiB frame cap in transport.ts and validation.ts.
 * - #7: FlowProducer.getFlow NaN/negative depth/maxChildren & flow-plan Object.hasOwn.
 * - #8: Option-builder deep undefined stripping (addCron/setDlqConfig/setStallConfig)
 *       without weakening user job data validation.
 */

import { describe, expect, test } from 'bun:test';
import { createServer } from 'node:net';
import { BrokerAdmin } from '../src/admin.js';
import { createConnection } from '../src/canonical-transport/transport.js';
import type { ConnectionLike } from '../src/connection-types.js';
import { SerializationError } from '../src/errors.js';
import { FlowProducer } from '../src/flow.js';
import { planFlows } from '../src/flow-plan.js';
import { MAX_FRAME_SIZE } from '../src/frame.js';
import { Queue } from '../src/queue.js';
import { serializeCommand } from '../src/serialization.js';
import { resolveConnectionOptions } from '../src/validation.js';

type Cmd = Record<string, unknown>;

function mockConn(fn: (cmd: Cmd) => Promise<Cmd>) {
  const cmds: Cmd[] = [];
  const conn: ConnectionLike = {
    isConnected: true,
    generation: 1,
    connect: async () => {},
    ping: async () => true,
    close: () => {},
    on() {
      return this;
    },
    async call<R = Cmd>(cmd: Cmd) {
      serializeCommand(cmd as { cmd: string }, '1');
      cmds.push(cmd);
      return (await fn(cmd)) as R;
    },
  };
  return { conn, cmds };
}

describe('Audit #4: 64 MiB + 4-byte header write queue cap', () => {
  test('default maxWriteQueueBytes allows MAX_FRAME_SIZE payload + 4-byte header', async () => {
    const resolved = resolveConnectionOptions('Connection', {});
    expect(resolved.maxWriteQueueBytes).toBe(MAX_FRAME_SIZE + 4);

    const server = createServer((sock) => {
      sock.resume();
    });
    await new Promise<void>((r) => server.listen(0, '127.0.0.1', r));
    const port = (server.address() as { port: number }).port;
    const errors: Error[] = [];
    const { socket } = await createConnection({ host: '127.0.0.1', port }, 2000, {
      onData: () => {},
      onError: (err) => errors.push(err),
      onClose: () => {},
    });
    try {
      socket.write(Buffer.alloc(MAX_FRAME_SIZE + 4));
      await new Promise<void>((r) => setTimeout(r, 30));
      expect(errors).toHaveLength(0);
    } finally {
      socket.end();
      await new Promise<void>((r) => server.close(() => r()));
    }
  });
});

describe('Audit #7: FlowProducer.getFlow limits & flow-plan Object.hasOwn', () => {
  test('getFlow handles NaN/negative depth & maxChildren safely; planFlows ignores prototype keys', async () => {
    const graph: Record<string, Cmd> = {
      root: { id: 'root', queue: 'q', data: {}, childrenIds: ['c1', 'c2'] },
      c1: { id: 'c1', queue: 'q', data: {}, childrenIds: ['g1'] },
      c2: { id: 'c2', queue: 'q', data: {}, childrenIds: [] },
      g1: { id: 'g1', queue: 'q', data: {}, childrenIds: [] },
    };
    const { conn } = mockConn(async (c) => ({ ok: true, job: graph[String(c.id)] ?? null }));
    const fp = new FlowProducer({ connection: conn });

    expect((await fp.getFlow({ id: 'root', depth: Number.NaN }))?.children).toBeUndefined();
    expect((await fp.getFlow({ id: 'root', depth: -5 }))?.children).toBeUndefined();
    expect((await fp.getFlow({ id: 'root', maxChildren: Number.NaN }))?.children).toBeUndefined();
    expect((await fp.getFlow({ id: 'root', maxChildren: -Infinity }))?.children).toBeUndefined();

    const proto = { toString: { attempts: 9 }, inherited: { attempts: 7 } };
    const queuesOptions = Object.create(proto) as Record<string, { attempts?: number }>;
    queuesOptions.own = { attempts: 4 };
    const plan = planFlows(
      [
        { name: 'op', queueName: 'toString', data: { ok: 1 } },
        { name: 'op2', queueName: 'inherited', data: { ok: 2 } },
        { name: 'op3', queueName: 'own', data: { ok: 3 } },
      ],
      { queuesOptions }
    );
    expect(plan.jobs).toHaveLength(3);
    expect(plan.jobs[0].queue).toBe('toString');
    expect(plan.jobs[0].input.maxAttempts).toBeUndefined();
    expect(plan.jobs[1].input.maxAttempts).toBeUndefined();
    expect(plan.jobs[2].input.maxAttempts).toBe(4);
  });
});

describe('Audit #8: Strip undefined in option builders without weakening user data checks', () => {
  test('addCron, setDlqConfig, setStallConfig strip nested undefined; user data still rejects it', async () => {
    const { conn, cmds } = mockConn(async () => ({ ok: true, cron: { name: 'c1', queue: 'q' } }));
    const admin = new BrokerAdmin(conn);
    await admin.addCron({
      name: 'c1',
      queue: 'q',
      schedule: '* * * * *',
      dedup: { ttl: 1000, extend: undefined },
      jobOptions: {
        maxAttempts: 3,
        delay: undefined,
        backoff: { type: 'exponential', delay: 100, maxDelay: undefined },
      },
    });
    expect(cmds[0].dedup).toEqual({ ttl: 1000 });
    expect(cmds[0].jobOptions).toEqual({
      maxAttempts: 3,
      backoff: { type: 'exponential', delay: 100 },
    });

    const q = new Queue('q', { connection: conn });
    await q.setDlqConfig({ autoRetry: true, maxEntries: undefined });
    await q.setStallConfig({ stallInterval: 5000, gracePeriod: undefined });
    expect(cmds[1].config).toEqual({ autoRetry: true });
    expect(cmds[2].config).toEqual({ stallInterval: 5000 });

    await expect(q.add('job', { nested: undefined })).rejects.toBeInstanceOf(SerializationError);
  });
});

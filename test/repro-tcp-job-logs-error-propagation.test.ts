/**
 * Regression test for silent TCP error swallowing on job log operations:
 * - `Queue.getJobLogs` fabricated `{ logs: [], count: 0 }` on `{ ok: false, error }`
 * - `Queue.addJobLog` returned `0` on broker/storage errors (instead of only `'Job not found'`)
 * - `Worker` `job.log`, `createJobProxy().log`, and `createSimpleJob().log` ignored `{ ok: false }`
 *
 * Uncovered during the 24h Proxmox multi-VM soak when a PG job completed with 4 logs
 * written and `getJobLogs()` returned `{ logs: [], count: 0 }` on a transient broker error.
 */
import { describe, expect, test } from 'bun:test';
import { EventEmitter } from 'node:events';
import { createServer, type Socket } from 'node:net';
import { FrameParser } from '../src/infrastructure/server/protocol';
import { decodeMessagePack, encodeMessagePack } from '../src/shared/msgpack';
import { Queue } from '../src/client/queue';
import { createJobProxy, createSimpleJob } from '../src/client/queue/jobProxy';
import { processJob, type ProcessorConfig } from '../src/client/worker/processor';
import { AckBatcher } from '../src/client/worker/ackBatcher';
import { createJob, generateJobId } from '../src/domain/types/job';
import type { TcpConnection } from '../src/client/worker/types';
import { createMockCtx, createMockTcp, createSimpleCtx } from './support/job-proxy-doubles';

const SATURATED = 'PostgreSQL operation queue is saturated';

async function startScriptedBroker(
  respond: (cmd: Record<string, unknown>) => Record<string, unknown> | null
) {
  const sockets = new Set<Socket>();
  const server = createServer((socket) => {
    sockets.add(socket);
    const parser = new FrameParser();
    socket.on('data', (chunk: Buffer) => {
      for (const frame of parser.addData(chunk)) {
        const cmd = decodeMessagePack<Record<string, unknown>>(frame);
        const reply = respond(cmd);
        if (reply && !socket.destroyed) {
          socket.write(FrameParser.frame(encodeMessagePack({ ...reply, reqId: cmd.reqId })));
        }
      }
    });
    socket.on('close', () => sockets.delete(socket));
    socket.on('error', () => sockets.delete(socket));
  });
  await new Promise<void>((resolve) => server.listen(0, '127.0.0.1', resolve));
  const address = server.address();
  const port = typeof address === 'object' && address ? address.port : 0;
  return {
    port,
    async close() {
      for (const s of sockets) s.destroy();
      await new Promise<void>((resolve) => server.close(() => resolve()));
    },
  };
}

describe('TCP job logs error propagation', () => {
  test('Queue.getJobLogs and Queue.addJobLog propagate broker errors while preserving empty/not-found semantics', async () => {
    let mode: 'saturated' | 'bare-fail' | 'not-found' | 'ok-empty' | 'ok-data' = 'saturated';
    const broker = await startScriptedBroker((cmd) => {
      if (cmd.cmd === 'Hello') return { ok: true, protocolVersion: 2 };
      if (cmd.cmd === 'GetLogs') {
        if (mode === 'saturated') return { ok: false, error: SATURATED };
        if (mode === 'bare-fail') return { ok: false };
        if (mode === 'ok-empty') return { ok: true, data: { logs: [], count: 0 } };
        return {
          ok: true,
          data: {
            logs: [
              { timestamp: 1, level: 'info', message: 'hb-step-25' },
              { timestamp: 2, level: 'warn', message: 'hb-step-50' },
            ],
            count: 2,
          },
        };
      }
      if (cmd.cmd === 'AddLog') {
        if (mode === 'saturated') return { ok: false, error: SATURATED };
        if (mode === 'bare-fail') return { ok: false };
        if (mode === 'not-found') return { ok: false, error: 'Job not found' };
        return { ok: true, data: { added: true } };
      }
      return { ok: true };
    });

    const queue = new Queue('logs-err-prop', {
      embedded: false,
      connection: { host: '127.0.0.1', port: broker.port, poolSize: 1, pingInterval: 0 },
    });

    try {
      mode = 'saturated';
      await expect(queue.getJobLogs('job-1')).rejects.toThrow(SATURATED);
      await expect(queue.addJobLog('job-1', 'step')).rejects.toThrow(SATURATED);

      mode = 'bare-fail';
      await expect(queue.getJobLogs('job-1')).rejects.toThrow('GetLogs failed');
      await expect(queue.addJobLog('job-1', 'step')).rejects.toThrow('AddLog failed');

      mode = 'not-found';
      expect(await queue.addJobLog('missing-job', 'step')).toBe(0);

      mode = 'ok-empty';
      expect(await queue.getJobLogs('missing-job')).toEqual({ logs: [], count: 0 });

      mode = 'ok-data';
      expect(await queue.addJobLog('job-1', 'step')).toBe(1);
      expect(await queue.getJobLogs('job-1')).toEqual({
        logs: ['[info] hb-step-25', '[warn] hb-step-50'],
        count: 2,
      });
    } finally {
      queue.close();
      await broker.close();
    }
  });

  test('Worker job.log rejects on broker errors without emitting log event, and resolves on Job not found', async () => {
    let reply: Record<string, unknown> = { ok: false, error: SATURATED };
    const tcp: TcpConnection = {
      send: async (cmd) => {
        if (cmd.cmd === 'AddLog') return reply;
        return { ok: true };
      },
    };
    const ackBatcher = new AckBatcher({ batchSize: 1, interval: 10, embedded: false });
    ackBatcher.setTcp(tcp);

    const emittedLogs: string[] = [];
    const emitter = new EventEmitter();
    emitter.on('log', (_job, message: string) => emittedLogs.push(message));

    let caught: Error | null = null;
    const config: ProcessorConfig<unknown, void> = {
      name: 'logs-err-worker',
      processor: async (job) => {
        try {
          await job.log('should-fail');
        } catch (err) {
          caught = err as Error;
        }
        reply = { ok: false, error: 'Job not found' };
        await job.log('missing-job-noop');
        reply = { ok: true, data: { added: true } };
        await job.log('persisted-log');
      },
      embedded: false,
      tcp,
      ackBatcher,
      emitter,
      token: undefined,
    };

    try {
      await processJob(createJob(generateJobId(), 'logs-err-worker', { data: {} }), config);
      expect(caught).not.toBeNull();
      expect(caught!.message).toBe(SATURATED);
      expect(emittedLogs).not.toContain('should-fail');
      expect(emittedLogs).toContain('persisted-log');
    } finally {
      ackBatcher.stop();
    }
  });

  test('createJobProxy and createSimpleJob log() propagate broker errors and allow Job not found', async () => {
    let reply: Record<string, unknown> = { ok: false, error: SATURATED };
    const { tcp } = createMockTcp();
    tcp.send = async () => reply;

    const { ctx: proxyCtx } = createMockCtx({ tcp });
    const proxyJob = createJobProxy('j1', 'task', {}, proxyCtx);
    const simpleJob = createSimpleJob('j2', 'task', {}, Date.now(), {
      ...createSimpleCtx(),
      tcp,
    });

    for (const job of [proxyJob, simpleJob]) {
      reply = { ok: false, error: SATURATED };
      await expect(job.log('step-1')).rejects.toThrow(SATURATED);

      reply = { ok: false };
      await expect(job.log('step-2')).rejects.toThrow('AddLog failed');

      reply = { ok: false, error: 'Job not found' };
      await expect(job.log('step-3')).resolves.toBeUndefined();

      reply = { ok: true, data: { added: true } };
      await expect(job.log('step-4')).resolves.toBeUndefined();
    }
  });
});

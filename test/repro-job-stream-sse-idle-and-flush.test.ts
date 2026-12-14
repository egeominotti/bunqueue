import type { Database } from 'bun:sqlite';
import { afterEach, describe, expect, spyOn, test } from 'bun:test';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { QueueManager } from '../src/application/queueManager';
import { Queue, Worker } from '../src/client';
import { sanitizeServerError, serverErrorDiagnostics } from '../src/infrastructure/server/errors';
import { handleCommand } from '../src/infrastructure/server/handler';
import { createHttpServer } from '../src/infrastructure/server/http';
import { createTcpServer } from '../src/infrastructure/server/tcp';
import type { HandlerContext } from '../src/infrastructure/server/types';
import { Logger } from '../src/shared/logger';
import {
  installJobsInsertAbortTrigger,
  removeJobsInsertAbortTrigger,
} from './support/real-sqlite-fault';

interface ParsedSseEvent {
  id?: string;
  event: string;
  data: unknown;
}

function parseSseBlocks(rawText: string): ParsedSseEvent[] {
  const blocks = rawText
    .split('\n\n')
    .map((b) => b.trim())
    .filter(Boolean);
  const events: ParsedSseEvent[] = [];
  for (const block of blocks) {
    let id: string | undefined;
    let event = 'message';
    const dataLines: string[] = [];
    for (const line of block.split('\n')) {
      if (line.startsWith(':')) continue;
      if (line.startsWith('id:')) id = line.slice(3).trim();
      else if (line.startsWith('event:')) event = line.slice(6).trim();
      else if (line.startsWith('data:')) dataLines.push(line.slice(5).trim());
    }
    if (dataLines.length > 0) {
      events.push({ id, event, data: JSON.parse(dataLines.join('\n')) });
    }
  }
  return events;
}

async function readSseResponse(res: Response): Promise<{ raw: string; events: ParsedSseEvent[] }> {
  const raw = await res.text();
  return { raw, events: parseSseBlocks(raw) };
}

afterEach(() => {
  Logger.disableJsonMode();
  Logger.setLevel('info');
});

describe('SSE initial header flush, >10s idleTimeout survival, and PUSH/PUSHB diagnostics', () => {
  test('flushes HTTP 200 SSE headers in <500ms before first token and delivers all events intact', async () => {
    const tempDir = await mkdtemp(join(tmpdir(), 'bq-sse-flush-'));
    const qm = new QueueManager({ dataPath: join(tempDir, 'queue.db') });
    const tcpServer = createTcpServer(qm, { port: 0, hostname: '127.0.0.1' });
    const httpServer = createHttpServer(qm, { port: 0, hostname: '127.0.0.1' });
    const connection = { host: '127.0.0.1', port: tcpServer.server.port };
    const baseUrl = `http://127.0.0.1:${httpServer.server.port}`;
    const queueName = `sse-flush-${Date.now()}`;

    let markWorkerActive!: () => void;
    const workerActive = new Promise<void>((resolve) => {
      markWorkerActive = resolve;
    });
    let releaseWorker!: () => void;
    const workerGate = new Promise<void>((resolve) => {
      releaseWorker = resolve;
    });

    const queue = new Queue<{ prompt: string }>(queueName, { embedded: false, connection });
    const worker = new Worker<{ prompt: string }, string>(
      queueName,
      async (job) => {
        markWorkerActive();
        await workerGate;
        await job.stream('Hello', { event: 'token' });
        await job.stream(' world!', { event: 'token' });
        return 'Hello world!';
      },
      { embedded: false, connection }
    );

    const fetchAbort = new AbortController();
    try {
      const added = await queue.add('llm', { prompt: 'flush headers immediately' });
      await workerActive;

      const snapshotBefore = await queue.getJobStream(added.id);
      expect(snapshotBefore.chunks.length).toBe(0);

      const startedAt = performance.now();
      let flushTimer: ReturnType<typeof setTimeout> | undefined;
      const raced = await Promise.race([
        fetch(`${baseUrl}/jobs/${added.id}/stream`, { signal: fetchAbort.signal }),
        new Promise<'HEADER_FLUSH_TIMEOUT'>((resolve) => {
          flushTimer = setTimeout(() => resolve('HEADER_FLUSH_TIMEOUT'), 450);
        }),
      ]);
      clearTimeout(flushTimer);
      const elapsedMs = performance.now() - startedAt;

      if (raced === 'HEADER_FLUSH_TIMEOUT') {
        fetchAbort.abort();
        releaseWorker();
        throw new Error(`GET /jobs/:id/stream did not flush HTTP 200 headers within 450ms`);
      }

      expect(elapsedMs).toBeLessThan(500);
      expect(raced.status).toBe(200);
      expect(raced.headers.get('content-type')).toContain('text/event-stream');

      // Worker has STILL emitted 0 chunks when headers resolved
      const snapshotAtHeaders = await queue.getJobStream(added.id);
      expect(snapshotAtHeaders.chunks.length).toBe(0);

      // Now release worker to emit tokens and complete
      releaseWorker();
      const { raw, events } = await readSseResponse(raced);
      expect(raw.startsWith(':connected\n\n')).toBe(true);
      expect(events.map((e) => e.event)).toEqual(['token', 'token', 'done']);
      expect(events[0]).toMatchObject({
        id: '1',
        event: 'token',
        data: { seq: 1, event: 'token', data: 'Hello' },
      });
      expect(events[1]).toMatchObject({
        id: '2',
        event: 'token',
        data: { seq: 2, event: 'token', data: ' world!' },
      });
      expect(events[2]).toMatchObject({
        event: 'done',
        data: { jobId: added.id, state: 'completed', result: 'Hello world!' },
      });
    } finally {
      releaseWorker();
      fetchAbort.abort();
      await worker.close();
      queue.close();
      httpServer.stop();
      tcpServer.stop();
      qm.shutdown();
      await rm(tempDir, { recursive: true, force: true });
    }
  });

  test('survives >11.2s silent TTFT without Bun 10s idleTimeout ECONNRESET on /jobs/:id/stream and /events', async () => {
    const tempDir = await mkdtemp(join(tmpdir(), 'bq-sse-idle-'));
    const qm = new QueueManager({ dataPath: join(tempDir, 'queue.db') });
    const tcpServer = createTcpServer(qm, { port: 0, hostname: '127.0.0.1' });
    const httpServer = createHttpServer(qm, { port: 0, hostname: '127.0.0.1' });
    const connection = { host: '127.0.0.1', port: tcpServer.server.port };
    const baseUrl = `http://127.0.0.1:${httpServer.server.port}`;
    const queueName = `sse-idle-${Date.now()}`;

    let markWorkerActive!: () => void;
    const workerActive = new Promise<void>((resolve) => {
      markWorkerActive = resolve;
    });
    let releaseWorker!: () => void;
    const workerGate = new Promise<void>((resolve) => {
      releaseWorker = resolve;
    });

    const queue = new Queue<{ prompt: string }>(queueName, { embedded: false, connection });
    const worker = new Worker<{ prompt: string }, string>(
      queueName,
      async (job) => {
        markWorkerActive();
        await workerGate;
        await job.stream('token-after-11s', { event: 'token' });
        return 'done-after-11s';
      },
      { embedded: false, connection }
    );

    const subscribeSpy = spyOn(qm, 'subscribeJobStreamAsync');
    const eventsAbort = new AbortController();
    try {
      const added = await queue.add('slow-ttft', { prompt: 'think silently for >10s' });
      await workerActive;

      // Open both GET /events and GET /jobs/:id/stream before the silent window
      const eventsTask = (async (): Promise<{
        completedSeen: boolean;
        error?: unknown;
      }> => {
        try {
          const res = await fetch(`${baseUrl}/events`, { signal: eventsAbort.signal });
          if (res.status !== 200 || !res.body) {
            return { completedSeen: false, error: new Error(`Unexpected /events ${res.status}`) };
          }
          const reader = res.body.getReader();
          const decoder = new TextDecoder();
          let buffer = '';
          while (true) {
            const { value, done } = await reader.read();
            if (done) break;
            buffer += decoder.decode(value, { stream: true });
            const parsed = parseSseBlocks(buffer);
            const completed = parsed.find(
              (ev) =>
                ev.event === 'job:completed' &&
                typeof ev.data === 'object' &&
                ev.data !== null &&
                (ev.data as Record<string, unknown>)['jobId'] === added.id
            );
            if (completed) {
              return { completedSeen: true };
            }
          }
          return { completedSeen: false };
        } catch (error) {
          return { completedSeen: false, error };
        }
      })();

      const jobStreamTask = (async (): Promise<{
        events: ParsedSseEvent[];
        error?: unknown;
      }> => {
        try {
          const res = await fetch(`${baseUrl}/jobs/${added.id}/stream`);
          if (res.status !== 200) {
            return { events: [], error: new Error(`Unexpected status ${res.status}`) };
          }
          const { events } = await readSseResponse(res);
          return { events };
        } catch (error) {
          return { events: [], error };
        }
      })();

      // Hold active job completely silent past Bun's 10s default idleTimeout (+ uWS 4s timer wheel)
      await Bun.sleep(14_500);
      releaseWorker();

      const [jobStreamOutcome, eventsOutcome] = await Promise.all([jobStreamTask, eventsTask]);

      expect(jobStreamOutcome.error).toBeUndefined();
      expect(subscribeSpy).toHaveBeenCalledTimes(1);
      expect(jobStreamOutcome.events.map((e) => e.event)).toEqual(['token', 'done']);
      expect(jobStreamOutcome.events[0]).toMatchObject({
        id: '1',
        event: 'token',
        data: { seq: 1, event: 'token', data: 'token-after-11s' },
      });
      expect(jobStreamOutcome.events[1]).toMatchObject({
        event: 'done',
        data: { jobId: added.id, state: 'completed', result: 'done-after-11s' },
      });

      expect(eventsOutcome.error).toBeUndefined();
      expect(eventsOutcome.completedSeen).toBe(true);
    } finally {
      subscribeSpy.mockRestore();
      releaseWorker();
      eventsAbort.abort();
      await worker.close();
      queue.close();
      httpServer.stop();
      tcpServer.stop();
      qm.shutdown();
      await rm(tempDir, { recursive: true, force: true });
    }
  }, 25_000);

  test('handlePush and handlePushBatch redact wire error while logging serverErrorDiagnostics', async () => {
    // Pure production-code verification for PostgreSQL infrastructure error diagnostics
    const pgError = Object.assign(new Error('PostgreSQL operation queue is saturated'), {
      code: 'ERR_POSTGRES_SERVER_ERROR',
      errno: '53300',
      name: 'PostgresError',
      routine: 'InitProcess',
      where: 'bunqueue_enqueue_batch()',
    });
    expect(sanitizeServerError(pgError)).toBe('Internal server error');
    expect(serverErrorDiagnostics(pgError)).toEqual({
      error: 'PostgreSQL operation queue is saturated',
      name: 'PostgresError',
      code: 'ERR_POSTGRES_SERVER_ERROR',
      sqlState: '53300',
      where: 'bunqueue_enqueue_batch()',
      routine: 'InitProcess',
    });

    const tempDir = await mkdtemp(join(tmpdir(), 'bq-push-diag-'));
    const qm = new QueueManager({ dataPath: join(tempDir, 'queue.db') });
    const db = (qm as unknown as { storage: { db: Database } }).storage.db;
    const context: HandlerContext = {
      queueManager: qm,
      authTokens: new Set<string>(),
      authenticated: true,
      clientId: 'push-diagnostics-client',
    };

    const logged = spyOn(console, 'error').mockImplementation(() => undefined);
    try {
      installJobsInsertAbortTrigger(
        db,
        'SQLITE_FULL: database or disk is full at db.internal:5432'
      );

      const pushRes = await handleCommand(
        { cmd: 'PUSH', queue: 'orders', data: { amount: 42 }, durable: true, reqId: 'req-push-1' },
        context
      );
      expect(pushRes).toEqual({
        ok: false,
        error: 'Internal server error',
        reqId: 'req-push-1',
      });
      expect(JSON.stringify(pushRes)).not.toContain('SQLITE_FULL');
      expect(JSON.stringify(pushRes)).not.toContain('db.internal');

      const pushLogs = logged.mock.calls
        .map((call) => String(call[0]))
        .filter((line) => line.includes('[TCP] PUSH failed'));
      expect(pushLogs).toHaveLength(1);
      expect(pushLogs[0]).toContain('SQLITE_FULL: database or disk is full at db.internal:5432');
      expect(pushLogs[0]).toContain('"queue":"orders"');
      expect(pushLogs[0]).toContain('"reqId":"req-push-1"');

      const pushBatchRes = await handleCommand(
        {
          cmd: 'PUSHB',
          queue: 'orders-batch',
          jobs: [
            { data: { item: 1 }, durable: true },
            { data: { item: 2 }, durable: true },
          ],
          reqId: 'req-pushb-1',
        },
        context
      );
      expect(pushBatchRes).toEqual({
        ok: false,
        error: 'Internal server error',
        reqId: 'req-pushb-1',
      });
      expect(JSON.stringify(pushBatchRes)).not.toContain('SQLITE_FULL');
      expect(JSON.stringify(pushBatchRes)).not.toContain('db.internal');

      const pushBatchLogs = logged.mock.calls
        .map((call) => String(call[0]))
        .filter((line) => line.includes('[TCP] PUSHB failed'));
      expect(pushBatchLogs).toHaveLength(1);
      expect(pushBatchLogs[0]).toContain(
        'SQLITE_FULL: database or disk is full at db.internal:5432'
      );
      expect(pushBatchLogs[0]).toContain('"queue":"orders-batch"');
      expect(pushBatchLogs[0]).toContain('"batchSize":2');
      expect(pushBatchLogs[0]).toContain('"reqId":"req-pushb-1"');

      // Remove the SQLite fault: real domain rejections pass through without logging infra errors
      removeJobsInsertAbortTrigger(db);
      const countBeforeDomain = logged.mock.calls.length;
      const firstOk = await handleCommand(
        {
          cmd: 'PUSH',
          queue: 'orders-domain',
          data: { amount: 1 },
          groupId: 'g1',
          groupMaxSize: 1,
          reqId: 'req-push-ok',
        },
        context
      );
      expect(firstOk.ok).toBe(true);

      const domainRes = await handleCommand(
        {
          cmd: 'PUSH',
          queue: 'orders-domain',
          data: { amount: 99 },
          groupId: 'g1',
          groupMaxSize: 1,
          reqId: 'req-push-2',
        },
        context
      );
      expect(domainRes).toEqual({
        ok: false,
        error: 'Group g1 has reached its maximum size of 1',
        reqId: 'req-push-2',
      });
      expect(logged.mock.calls.length).toBe(countBeforeDomain);
    } finally {
      logged.mockRestore();
      qm.shutdown();
      await rm(tempDir, { recursive: true, force: true });
    }
  });
});

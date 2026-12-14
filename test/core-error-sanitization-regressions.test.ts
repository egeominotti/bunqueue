import type { Database } from 'bun:sqlite';
import { afterEach, describe, expect, test } from 'bun:test';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { QueueManager } from '../src/application/queueManager';
import type { JobId } from '../src/domain/types/job';
import { CloudAgent } from '../src/infrastructure/cloud/cloudAgent';
import { handleCommand as handleCloudCommand } from '../src/infrastructure/cloud/commandHandler';
import type { CloudConfig } from '../src/infrastructure/cloud/types';
import { sanitizeServerError } from '../src/infrastructure/server/errors';
import { handleCommand } from '../src/infrastructure/server/handler';
import {
  handleAck,
  handleAckBatch,
  handleFail,
  handlePush,
  handlePushBatch,
} from '../src/infrastructure/server/handlers/core';
import { createHttpServer } from '../src/infrastructure/server/http';
import type { HandlerContext } from '../src/infrastructure/server/types';
import { installJobsInsertAbortTrigger } from './support/real-sqlite-fault';

const STORAGE_DIAGNOSTIC = 'SQLITE_IOERR: connection terminated at db.internal:5432';

const managers: QueueManager[] = [];
const httpServers: ReturnType<typeof createHttpServer>[] = [];
const tempDirs: string[] = [];

async function sqliteManager(): Promise<{ qm: QueueManager; db: Database }> {
  const dir = await mkdtemp(join(tmpdir(), 'bq-err-sanitize-'));
  tempDirs.push(dir);
  const qm = new QueueManager({ dataPath: join(dir, 'queue.db') });
  managers.push(qm);
  const db = (qm as unknown as { storage: { db: Database } }).storage.db;
  return { qm, db };
}

function context(queueManager: QueueManager): HandlerContext {
  return { queueManager, authTokens: new Set(), authenticated: true };
}

function installJobsUpdateAbortTrigger(db: Database, message = STORAGE_DIAGNOSTIC): void {
  db.run(
    `CREATE TEMP TRIGGER bq_test_abort_jobs_update BEFORE UPDATE ON jobs
     BEGIN
       SELECT RAISE(ABORT, '${message.replaceAll("'", "''")}');
     END;`
  );
}

afterEach(async () => {
  for (const srv of httpServers.splice(0)) srv.stop();
  for (const queueManager of managers.splice(0)) queueManager.shutdown();
  for (const dir of tempDirs.splice(0)) {
    await rm(dir, { recursive: true, force: true });
  }
});

describe('core and WebSocket error sanitization', () => {
  test('redacts PostgreSQL connection diagnostics directly via sanitizeServerError', () => {
    const pgFailure = Object.assign(
      new Error('PostgreSQL connection terminated at db.internal:5432'),
      { name: 'PostgresError', code: '08006' }
    );
    expect(sanitizeServerError(pgFailure)).toBe('Internal server error');
  });

  test('redacts Cloud command and snapshot storage diagnostics', async () => {
    const { qm, db } = await sqliteManager();
    const job = await qm.push('q', { data: { v: 1 }, durable: true });

    const cloudConfig: CloudConfig = {
      url: 'http://127.0.0.1:1',
      apiKey: 'dk_test_123',
      signingSecret: null,
      instanceId: 'err-sanitize-inst',
      instanceName: 'err-sanitize',
      intervalMs: 15000,
      includeJobData: false,
      redactFields: [],
      eventFilter: [],
      bufferSize: 10,
      circuitBreakerThreshold: 5,
      circuitBreakerResetMs: 60000,
      useWebSocket: false,
      useHttp: false,
      remoteCommands: false,
      dataPath: null,
    };
    const agent = new CloudAgent(qm, cloudConfig);

    installJobsUpdateAbortTrigger(db);
    db.run('DROP TABLE completed_job_counts');

    const command = await handleCloudCommand(qm, {
      type: 'command',
      id: 'cloud-command-error',
      action: 'job:updateData',
      jobId: String(job.id),
      data: { v: 2 },
    });
    const snapshot = await handleCloudCommand(
      qm,
      { type: 'command', id: 'cloud-snapshot-error', action: 'snapshot:get' },
      { getSnapshot: () => agent.getSnapshot() }
    );

    expect([command, snapshot]).toEqual([
      {
        type: 'command_result',
        id: 'cloud-command-error',
        success: false,
        error: 'Internal server error',
      },
      {
        type: 'command_result',
        id: 'cloud-snapshot-error',
        success: false,
        error: 'Internal server error',
      },
    ]);
  });

  test('redacts PUSH storage diagnostics', async () => {
    const { qm, db } = await sqliteManager();
    installJobsInsertAbortTrigger(db, STORAGE_DIAGNOSTIC);

    expect(
      await handlePush({ cmd: 'PUSH', queue: 'q', data: {}, durable: true }, context(qm))
    ).toEqual({
      ok: false,
      error: 'Internal server error',
      reqId: undefined,
    });
  });

  test('turns PUSHB storage failures into sanitized protocol errors', async () => {
    const { qm, db } = await sqliteManager();
    installJobsInsertAbortTrigger(db, STORAGE_DIAGNOSTIC);

    expect(
      await handlePushBatch(
        { cmd: 'PUSHB', queue: 'q', jobs: [{ data: {}, durable: true }] },
        context(qm)
      )
    ).toEqual({ ok: false, error: 'Internal server error', reqId: undefined });
  });

  test('redacts authoritative dependency lookup failures for PUSH and PUSHB', async () => {
    const { qm, db } = await sqliteManager();
    db.run('DROP TABLE jobs');

    const responses = await Promise.all([
      handlePush({ cmd: 'PUSH', queue: 'q', data: {}, dependsOn: ['remote-parent'] }, context(qm)),
      handlePushBatch(
        {
          cmd: 'PUSHB',
          queue: 'q',
          jobs: [{ data: {}, dependsOn: ['remote-parent' as JobId] }],
        },
        context(qm)
      ),
    ]);
    expect(responses).toEqual([
      { ok: false, error: 'Internal server error', reqId: undefined },
      { ok: false, error: 'Internal server error', reqId: undefined },
    ]);
  });

  test('redacts ACK storage diagnostics', async () => {
    const { qm, db } = await sqliteManager();
    const job = await qm.push('q', { data: {}, durable: true });
    const pulled = await qm.pull('q', 0);
    expect(pulled?.id).toBe(job.id);

    installJobsUpdateAbortTrigger(db);

    expect(await handleAck({ cmd: 'ACK', id: String(job.id) }, context(qm))).toEqual({
      ok: false,
      error: 'Internal server error',
      reqId: undefined,
    });
  });

  test('redacts ACKB storage diagnostics', async () => {
    const { qm, db } = await sqliteManager();
    const job = await qm.push('q', { data: {}, durable: true });
    const pulled = await qm.pull('q', 0);
    expect(pulled?.id).toBe(job.id);

    installJobsUpdateAbortTrigger(db);

    expect(await handleAckBatch({ cmd: 'ACKB', ids: [String(job.id)] }, context(qm))).toEqual({
      ok: false,
      error: 'Internal server error',
      reqId: undefined,
    });
  });

  test('redacts FAIL storage diagnostics', async () => {
    const { qm, db } = await sqliteManager();
    const job = await qm.push('q', { data: {}, maxAttempts: 3, durable: true });
    const pulled = await qm.pull('q', 0);
    expect(pulled?.id).toBe(job.id);

    installJobsUpdateAbortTrigger(db);

    expect(await handleFail({ cmd: 'FAIL', id: String(job.id) }, context(qm))).toEqual({
      ok: false,
      error: 'Internal server error',
      reqId: undefined,
    });
  });

  test('redacts WebSocket command storage failures over real WebSocket transport', async () => {
    const { qm, db } = await sqliteManager();
    const server = createHttpServer(qm, { hostname: '127.0.0.1', port: 0 });
    httpServers.push(server);

    const wsUrl = `ws://127.0.0.1:${server.server.port}/ws`;
    const ws = new WebSocket(wsUrl);
    try {
      await new Promise<void>((resolve, reject) => {
        ws.addEventListener('open', () => resolve(), { once: true });
        ws.addEventListener('error', () => reject(new Error('WS connect failed')), { once: true });
      });

      installJobsInsertAbortTrigger(db, STORAGE_DIAGNOSTIC);
      db.run('DROP TABLE completed_job_counts');

      const sendAndRecv = (payload: Record<string, unknown>) =>
        new Promise<Record<string, unknown>>((resolve, reject) => {
          const timer = setTimeout(() => reject(new Error('WS reply timeout')), 2000);
          const onMessage = (ev: MessageEvent) => {
            const msg = JSON.parse(String(ev.data)) as Record<string, unknown>;
            if (msg.reqId === payload.reqId) {
              clearTimeout(timer);
              ws.removeEventListener('message', onMessage);
              resolve(msg);
            }
          };
          ws.addEventListener('message', onMessage);
          ws.send(JSON.stringify(payload));
        });

      const pushReply = await sendAndRecv({
        cmd: 'PUSH',
        queue: 'ws-q',
        data: { x: 1 },
        durable: true,
        reqId: 'ws-push-err',
      });
      expect(pushReply).toEqual({
        ok: false,
        error: 'Internal server error',
        reqId: 'ws-push-err',
      });

      const overviewReply = await sendAndRecv({
        cmd: 'DashboardOverview',
        reqId: 'ws-overview-err',
      });
      expect(overviewReply).toEqual({
        ok: false,
        error: 'Internal server error',
        reqId: 'ws-overview-err',
      });
    } finally {
      ws.close();
    }
  });

  test('redacts a DashboardOverview read failure at the command boundary', async () => {
    const { qm, db } = await sqliteManager();
    db.run('DROP TABLE completed_job_counts');

    expect(await handleCommand({ cmd: 'DashboardOverview' }, context(qm))).toEqual({
      ok: false,
      error: 'Internal server error',
      reqId: undefined,
    });
  });
});

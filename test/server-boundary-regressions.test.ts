import type { Database } from 'bun:sqlite';
import { afterEach, describe, expect, test } from 'bun:test';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { EventsManager } from '../src/application/eventsManager';
import { QueueManager } from '../src/application/queueManager';
import { WebhookManager } from '../src/application/webhookManager';
import { jobId } from '../src/domain/types/job';
import { sanitizeServerError } from '../src/infrastructure/server/errors';
import { handleCommand } from '../src/infrastructure/server/handler';
import { createHttpServer } from '../src/infrastructure/server/http';
import type { HandlerContext } from '../src/infrastructure/server/types';

const diagnostic =
  'relation bunqueue_jobs does not exist (SQLSTATE 42P01) at postgres.internal:5432';

const managers: QueueManager[] = [];
const httpServers: ReturnType<typeof createHttpServer>[] = [];
const tempDirs: string[] = [];

async function createSqliteManager(): Promise<{
  qm: QueueManager;
  db: Database;
  dataPath: string;
}> {
  const dir = await mkdtemp(join(tmpdir(), 'bq-boundary-'));
  tempDirs.push(dir);
  const dataPath = join(dir, 'queue.db');
  const qm = new QueueManager({ dataPath });
  managers.push(qm);
  const db = (qm as unknown as { storage: { db: Database } }).storage.db;
  return { qm, db, dataPath };
}

function context(manager: QueueManager): HandlerContext {
  return {
    queueManager: manager,
    authTokens: new Set<string>(),
    authenticated: true,
    clientId: 'boundary-client',
  };
}

function expectRedacted(response: unknown): void {
  expect(response).toMatchObject({ ok: false, error: 'Internal server error' });
  const serialized = JSON.stringify(response);
  expect(serialized).not.toContain('42P01');
  expect(serialized).not.toContain('bunqueue_jobs');
  expect(serialized).not.toContain('postgres.internal');
  expect(serialized).not.toContain('SQLITE');
  expect(serialized).not.toContain('completed_job_counts');
  expect(serialized).not.toContain('queue_metric_meta');
}

afterEach(async () => {
  for (const srv of httpServers.splice(0)) srv.stop();
  for (const m of managers.splice(0)) m.shutdown();
  for (const dir of tempDirs.splice(0)) {
    await rm(dir, { recursive: true, force: true });
  }
});

describe('server infrastructure-error boundaries', () => {
  test('cancels a completion waiter without retaining broadcast work', async () => {
    const events = new EventsManager(new WebhookManager());
    const controller = new AbortController();
    const waiting = events.waitForJobCompletion(
      jobId('cancelled-waiter'),
      30_000,
      controller.signal
    );
    expect(events.completionWaiterCount).toBe(1);

    controller.abort();

    expect(await waiting).toBe(false);
    expect(events.completionWaiterCount).toBe(0);
    expect(events.needsBroadcast()).toBe(false);
  });

  test('reads completed results through the async authoritative transport ports across cold restart', async () => {
    const { qm: first, dataPath } = await createSqliteManager();
    const pushed = await first.push('results', { data: { n: 1 }, durable: true });
    const pulled = await first.pull('results', 0);
    expect(pulled?.id).toBe(pushed.id);
    await first.ack(pushed.id, 15);
    managers.splice(managers.indexOf(first), 1);
    first.shutdown();

    // Fresh QueueManager has an empty in-memory jobResults LRU; GetResult & WaitJob read SQLite.
    const reopened = new QueueManager({ dataPath });
    managers.push(reopened);
    const id = String(pushed.id);

    expect(await handleCommand({ cmd: 'GetResult', id }, context(reopened))).toMatchObject({
      ok: true,
      result: 15,
    });
    expect(
      await handleCommand({ cmd: 'WaitJob', id, timeout: 100 }, context(reopened))
    ).toMatchObject({ ok: true, completed: true, result: 15 });

    // A held WaitJob on an active job wakes with the completed result once acked.
    const live = await reopened.push('results', { data: { n: 2 }, durable: true });
    const livePulled = await reopened.pull('results', 0);
    expect(livePulled?.id).toBe(live.id);
    const held = handleCommand(
      { cmd: 'WaitJob', id: String(live.id), timeout: 30_000 },
      context(reopened)
    );
    await Bun.sleep(15);
    await reopened.ack(live.id, 42);
    expect(await held).toMatchObject({ ok: true, completed: true, result: 42 });
  });

  test('recognizes completion-only jobs after removeOnComplete deletes the live row', async () => {
    const { qm } = await createSqliteManager();
    const pushed = await qm.push('removed-q', {
      data: { ephemeral: true },
      removeOnComplete: true,
      durable: true,
    });
    const pulled = await qm.pull('removed-q', 0);
    expect(pulled?.id).toBe(pushed.id);
    await qm.ack(pushed.id);

    expect(await qm.getJob(pushed.id)).toBeNull();

    const response = await handleCommand(
      { cmd: 'WaitJob', id: String(pushed.id), timeout: 30_000 },
      context(qm)
    );

    expect(response).toMatchObject({ ok: true, completed: true });
    expect(response).toHaveProperty('result', undefined);
  });

  test('keeps a missing job unknown when no durable completion exists', async () => {
    const { qm } = await createSqliteManager();
    expect(
      await handleCommand({ cmd: 'WaitJob', id: 'never-existed', timeout: 30_000 }, context(qm))
    ).toMatchObject({ ok: false, error: 'Job not found' });
  });

  test('reports pause state accurately and preserves persisted pause state across restart', async () => {
    const { qm, dataPath } = await createSqliteManager();
    expect(await handleCommand({ cmd: 'IsPaused', queue: 'durable' }, context(qm))).toMatchObject({
      ok: true,
      paused: false,
    });

    expect(await handleCommand({ cmd: 'Pause', queue: 'durable' }, context(qm))).toMatchObject({
      ok: true,
    });
    expect(await handleCommand({ cmd: 'IsPaused', queue: 'durable' }, context(qm))).toMatchObject({
      ok: true,
      paused: true,
    });
    managers.splice(managers.indexOf(qm), 1);
    qm.shutdown();

    const reopened = new QueueManager({ dataPath });
    managers.push(reopened);
    expect(
      await handleCommand({ cmd: 'IsPaused', queue: 'durable' }, context(reopened))
    ).toMatchObject({ ok: true, paused: true });

    expect(
      await handleCommand({ cmd: 'Resume', queue: 'durable' }, context(reopened))
    ).toMatchObject({ ok: true });
    expect(
      await handleCommand({ cmd: 'IsPaused', queue: 'durable' }, context(reopened))
    ).toMatchObject({ ok: true, paused: false });
  });

  test('recognizes relation, driver-host, and network diagnostics without losing string domains', () => {
    expect(
      sanitizeServerError(
        new Error('permission denied for relation secret_jobs at db.internal:5432')
      )
    ).toBe('Internal server error');
    expect(sanitizeServerError(new Error('getaddrinfo ENOTFOUND db.internal'))).toBe(
      'Internal server error'
    );
    expect(
      sanitizeServerError(
        Object.assign(new Error(diagnostic), { code: '42P01', name: 'PostgresError' })
      )
    ).toBe('Internal server error');
    expect(sanitizeServerError('Parent job is not waiting for children')).toBe(
      'Parent job is not waiting for children'
    );
  });

  test('redacts durable metrics and event-trim failures', async () => {
    const { qm, db } = await createSqliteManager();
    // Record events so TrimEvents executes DELETE FROM queue_event_counts
    await qm.push('boundary', { data: { n: 1 }, durable: true });
    await qm.push('boundary', { data: { n: 2 }, durable: true });

    db.run(
      `CREATE TEMP TRIGGER bq_test_abort_trim_events BEFORE DELETE ON queue_event_counts
       BEGIN
         SELECT RAISE(ABORT, '${diagnostic}');
       END;`
    );
    const trim = await handleCommand(
      { cmd: 'TrimEvents', queue: 'boundary', maxLength: 0 },
      context(qm)
    );
    expectRedacted(trim);

    db.run('DROP TABLE queue_metrics_meta');
    const metrics = await handleCommand(
      { cmd: 'Metrics', queue: 'boundary', type: 'completed' },
      context(qm)
    );
    expectRedacted(metrics);
  });

  test('reports dependency read failures instead of returning successful empty data', async () => {
    const { qm, db } = await createSqliteManager();
    db.run('DROP TABLE jobs');

    const response = await handleCommand(
      { cmd: 'GetChildrenValues', id: 'cold-parent' },
      context(qm)
    );
    expectRedacted(response);
  });

  test('redacts dependency mutation and parent-update failures', async () => {
    // 1. RemoveChildDependency & RemoveUnprocessedChildren against real SQLite fault triggers
    const { qm, db } = await createSqliteManager();
    const child = await qm.push('dep-child-q', { data: { role: 'child' }, durable: true });
    const parent = await qm.push('dep-parent-q', {
      data: { role: 'parent' },
      dependsOn: [child.id],
      childrenIds: [child.id],
      durable: true,
    });
    await qm.updateJobParent(child.id, parent.id);

    // 2. Separate unlinked child + parent for UpdateParent
    const unlinkedChild = await qm.push('dep-child-q', {
      data: { role: 'unlinked-child' },
      durable: true,
    });
    const waitingParent = await qm.push('dep-parent-q', {
      data: { role: 'waiting-parent' },
      durable: true,
    });

    db.run(
      `CREATE TEMP TRIGGER bq_test_abort_jobs_update BEFORE UPDATE ON jobs
       BEGIN
         SELECT RAISE(ABORT, '${diagnostic}');
       END;`
    );
    db.run(
      `CREATE TEMP TRIGGER bq_test_abort_jobs_delete BEFORE DELETE ON jobs
       BEGIN
         SELECT RAISE(ABORT, '${diagnostic}');
       END;`
    );

    const removeDepRes = await handleCommand(
      { cmd: 'RemoveChildDependency', id: String(child.id) },
      context(qm)
    );
    expectRedacted(removeDepRes);

    const removeUnprocessedRes = await handleCommand(
      { cmd: 'RemoveUnprocessedChildren', id: String(parent.id) },
      context(qm)
    );
    expectRedacted(removeUnprocessedRes);

    const updateParentRes = await handleCommand(
      {
        cmd: 'UpdateParent',
        childId: String(unlinkedChild.id),
        parentId: String(waitingParent.id),
      },
      context(qm)
    );
    expectRedacted(updateParentRes);
  });

  test('preserves actionable domain errors', async () => {
    const qm = new QueueManager();
    managers.push(qm);
    const standalone = await qm.push('domain-err-q', { data: {} });

    const noParent = await handleCommand(
      { cmd: 'RemoveChildDependency', id: String(standalone.id) },
      context(qm)
    );
    expect(noParent).toMatchObject({
      ok: false,
      error: `Job ${String(standalone.id)} has no parent`,
    });

    const selfParent = await handleCommand(
      { cmd: 'UpdateParent', childId: String(standalone.id), parentId: String(standalone.id) },
      context(qm)
    );
    expect(selfParent).toMatchObject({
      ok: false,
      error: 'A flow job cannot be its own parent',
    });
  });
});

describe('HTTP outer error boundary', () => {
  test('redacts infrastructure failures thrown outside command handlers', async () => {
    const { qm, db } = await createSqliteManager();
    const server = createHttpServer(qm, { hostname: '127.0.0.1', port: 0 });
    httpServers.push(server);

    // Dropping the SQLite completed_job_counts table causes real getStats() to throw SQLiteError
    db.run('DROP TABLE completed_job_counts');

    const response = await fetch(new URL('/stats', server.server.url));
    expect(response.status).toBe(500);
    expectRedacted(await response.json());
  });
});

describe('MoveToWait storage dispatch', () => {
  test('retries a failed DLQ job back to waiting state', async () => {
    const { qm } = await createSqliteManager();
    const pushed = await qm.push('failed-queue', {
      data: { payload: 'retry-me' },
      maxAttempts: 1,
      durable: true,
    });
    const pulled = await qm.pull('failed-queue', 0);
    expect(pulled?.id).toBe(pushed.id);
    await qm.fail(pushed.id, 'boom');
    expect(await qm.getJobState(pushed.id)).toBe('failed');
    expect(qm.getDlq('failed-queue')).toHaveLength(1);

    const response = await handleCommand({ cmd: 'MoveToWait', id: String(pushed.id) }, context(qm));
    expect(response.ok).toBe(true);
    expect(await qm.getJobState(pushed.id)).toBe('waiting');
    expect(qm.getDlq('failed-queue')).toHaveLength(0);
  });
});

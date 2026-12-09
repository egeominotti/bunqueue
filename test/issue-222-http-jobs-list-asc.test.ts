/**
 * Issue #222: GET /queues/:queue/jobs/list?asc=true|false
 *
 * Verifies ascending (oldest-first, default) and descending (newest-first) ordering,
 * pagination, state filtering, SQLite persistence (including buffered + DLQ jobs),
 * strict HTTP query validation (400 on invalid asc), and TCP/command boolean validation.
 */

import { afterAll, describe, expect, test } from 'bun:test';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { QueueManager } from '../src/application/queueManager';
import { handleCommand } from '../src/infrastructure/server/handler';
import { createHttpServer } from '../src/infrastructure/server/http';
import type { HandlerContext } from '../src/infrastructure/server/types';
import { jobId } from '../src/domain/types/job';

interface ListResponse {
  ok: boolean;
  jobs?: Array<{ id: string; data: { seq: number }; createdAt: number; state?: string }>;
  error?: string;
}

async function startHttpFixture(dataPath?: string) {
  const qm = new QueueManager(dataPath ? { dataPath } : {});
  const httpServer = createHttpServer(qm, { port: 0, hostname: '127.0.0.1' });
  const baseUrl = `http://127.0.0.1:${httpServer.server.port}`;
  return {
    qm,
    baseUrl,
    stop() {
      httpServer.stop();
      qm.shutdown();
    },
  };
}

describe('Issue #222: HTTP GET /queues/:queue/jobs/list?asc=true|false', () => {
  const tempDirs: string[] = [];

  afterAll(() => {
    for (const dir of tempDirs) {
      rmSync(dir, { recursive: true, force: true });
    }
  });

  test('in-memory: default and asc=true return oldest-first; asc=false returns newest-first with pagination and state filtering', async () => {
    const fixture = await startHttpFixture();
    try {
      const queue = 'issue-222-mem';
      const ids: string[] = [];
      for (let seq = 1; seq <= 4; seq++) {
        const job = await fixture.qm.push(queue, { data: { seq } });
        ids.push(job.id);
        await Bun.sleep(5);
      }

      const defRes = (await fetch(`${fixture.baseUrl}/queues/${queue}/jobs/list`).then((r) =>
        r.json()
      )) as ListResponse;
      expect(defRes.ok).toBe(true);
      expect(defRes.jobs?.map((j) => j.id)).toEqual(ids);

      const ascTrueRes = (await fetch(`${fixture.baseUrl}/queues/${queue}/jobs/list?asc=true`).then(
        (r) => r.json()
      )) as ListResponse;
      expect(ascTrueRes.ok).toBe(true);
      expect(ascTrueRes.jobs?.map((j) => j.id)).toEqual(ids);

      const ascFalseRes = (await fetch(
        `${fixture.baseUrl}/queues/${queue}/jobs/list?asc=false`
      ).then((r) => r.json())) as ListResponse;
      expect(ascFalseRes.ok).toBe(true);
      expect(ascFalseRes.jobs?.map((j) => j.id)).toEqual([...ids].reverse());

      // Pagination with asc=false: reverse is [4, 3, 2, 1], offset=1 limit=2 -> [3, 2]
      const pagedRes = (await fetch(
        `${fixture.baseUrl}/queues/${queue}/jobs/list?asc=false&offset=1&limit=2`
      ).then((r) => r.json())) as ListResponse;
      expect(pagedRes.ok).toBe(true);
      expect(pagedRes.jobs?.map((j) => j.data.seq)).toEqual([3, 2]);

      // Complete jobs 1 and 2, verify state filter + asc=false returns [2, 1]
      const pulled1 = await fixture.qm.pull(queue, 0);
      const pulled2 = await fixture.qm.pull(queue, 0);
      expect(pulled1).not.toBeNull();
      expect(pulled2).not.toBeNull();
      await fixture.qm.ack(jobId(pulled1!.id), { done: 1 });
      await fixture.qm.ack(jobId(pulled2!.id), { done: 2 });

      const completedDesc = (await fetch(
        `${fixture.baseUrl}/queues/${queue}/jobs/list?status=completed&asc=false`
      ).then((r) => r.json())) as ListResponse;
      expect(completedDesc.ok).toBe(true);
      expect(completedDesc.jobs?.map((j) => j.data.seq)).toEqual([2, 1]);

      const waitingDesc = (await fetch(
        `${fixture.baseUrl}/queues/${queue}/jobs/list?status=waiting&asc=false`
      ).then((r) => r.json())) as ListResponse;
      expect(waitingDesc.ok).toBe(true);
      expect(waitingDesc.jobs?.map((j) => j.data.seq)).toEqual([4, 3]);
    } finally {
      fixture.stop();
    }
  });

  test('SQLite: asc=false orders persisted, buffered, and DLQ jobs newest-first', async () => {
    const dir = mkdtempSync(join(tmpdir(), 'bq-issue-222-'));
    tempDirs.push(dir);
    const fixture = await startHttpFixture(join(dir, 'queue.db'));
    try {
      const queue = 'issue-222-sqlite';
      const j1 = await fixture.qm.push(queue, { data: { seq: 1 }, maxAttempts: 1 });
      await Bun.sleep(5);
      const j2 = await fixture.qm.push(queue, { data: { seq: 2 }, maxAttempts: 1 });
      await Bun.sleep(5);
      const j3 = await fixture.qm.push(queue, { data: { seq: 3 }, maxAttempts: 1 });

      // Move j1 to DLQ (failed) and flush persistence, then push j4 (buffered overlay)
      const claimed = await fixture.qm.pull(queue, 0);
      expect(claimed?.id).toBe(j1.id);
      await fixture.qm.fail(jobId(j1.id), 'boom');
      fixture.qm.flushPersistence();

      await Bun.sleep(5);
      const j4 = await fixture.qm.push(queue, { data: { seq: 4 }, maxAttempts: 1 });

      const descAll = (await fetch(`${fixture.baseUrl}/queues/${queue}/jobs/list?asc=false`).then(
        (r) => r.json()
      )) as ListResponse;
      expect(descAll.ok).toBe(true);
      expect(descAll.jobs?.map((j) => j.id)).toEqual([j4.id, j3.id, j2.id, j1.id]);

      const ascAll = (await fetch(`${fixture.baseUrl}/queues/${queue}/jobs/list?asc=true`).then(
        (r) => r.json()
      )) as ListResponse;
      expect(ascAll.ok).toBe(true);
      expect(ascAll.jobs?.map((j) => j.id)).toEqual([j1.id, j2.id, j3.id, j4.id]);

      const pagedSqlite = (await fetch(
        `${fixture.baseUrl}/queues/${queue}/jobs/list?asc=false&limit=2&offset=1`
      ).then((r) => r.json())) as ListResponse;
      expect(pagedSqlite.ok).toBe(true);
      expect(pagedSqlite.jobs?.map((j) => j.id)).toEqual([j3.id, j2.id]);
    } finally {
      fixture.stop();
    }
  });

  test('returns HTTP 400 for invalid or duplicate asc query parameter values', async () => {
    const fixture = await startHttpFixture();
    try {
      const queue = 'issue-222-invalid';
      const invalidQueries = [
        'asc=1',
        'asc=0',
        'asc=',
        'asc=foo',
        'asc=TRUE',
        'asc=FALSE',
        'asc=true&asc=false',
        'asc=true&asc=true',
      ];
      for (const qs of invalidQueries) {
        const res = await fetch(`${fixture.baseUrl}/queues/${queue}/jobs/list?${qs}`);
        expect(res.status).toBe(400);
        const body = (await res.json()) as ListResponse;
        expect(body.ok).toBe(false);
        expect(body.error).toBe('asc must be "true" or "false"');
      }
    } finally {
      fixture.stop();
    }
  });

  test('GetJobs command handler rejects non-boolean asc values', async () => {
    const qm = new QueueManager({});
    try {
      const ctx: HandlerContext = {
        queueManager: qm,
        authTokens: new Set(),
        authenticated: true,
        clientId: 'test-client',
      };
      const badString = await handleCommand(
        { cmd: 'GetJobs', queue: 'q', asc: 'false' as unknown as boolean },
        ctx
      );
      expect(badString.ok).toBe(false);
      expect((badString as { error?: string }).error).toBe('asc must be a boolean');

      const badNum = await handleCommand(
        { cmd: 'GetJobs', queue: 'q', asc: 0 as unknown as boolean },
        ctx
      );
      expect(badNum.ok).toBe(false);
      expect((badNum as { error?: string }).error).toBe('asc must be a boolean');
    } finally {
      qm.shutdown();
    }
  });
});

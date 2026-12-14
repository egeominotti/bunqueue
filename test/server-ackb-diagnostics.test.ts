import type { Database } from 'bun:sqlite';
import { afterEach, describe, expect, spyOn, test } from 'bun:test';
import { mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { QueueManager } from '../src/application/queueManager';
import { sanitizeServerError, serverErrorDiagnostics } from '../src/infrastructure/server/errors';
import { handleCommand } from '../src/infrastructure/server/handler';
import type { HandlerContext } from '../src/infrastructure/server/types';
import { Logger } from '../src/shared/logger';

afterEach(() => {
  Logger.disableJsonMode();
  Logger.setLevel('info');
});

describe('ACKB diagnostics and error redaction', () => {
  test('redacts ACKB infrastructure failures from real SQLite storage while logging diagnostics', async () => {
    const tempDir = await mkdtemp(join(tmpdir(), 'bq-ackb-diag-'));
    const qm = new QueueManager({ dataPath: join(tempDir, 'queue.db') });
    const db = (qm as unknown as { storage: { db: Database } }).storage.db;
    const context: HandlerContext = {
      queueManager: qm,
      authTokens: new Set<string>(),
      authenticated: true,
      clientId: 'ackb-diagnostics',
    };

    const logged = spyOn(console, 'error').mockImplementation(() => undefined);
    try {
      const pushed = await qm.push('ackb-diag-q', { data: { ok: true }, durable: true });
      const pulled = await qm.pull('ackb-diag-q', 0);
      expect(pulled?.id).toBe(pushed.id);

      db.run(
        `CREATE TEMP TRIGGER bq_test_abort_job_results_insert BEFORE INSERT ON job_results
         BEGIN
           SELECT RAISE(ABORT, 'SQLITE_IOERR: lock failure at db.internal:5432');
         END;`
      );

      const response = await handleCommand(
        {
          cmd: 'ACKB',
          ids: [String(pushed.id)],
          results: [{ done: true }],
          reqId: 'request-1',
        },
        context
      );
      expect(response).toEqual({
        ok: false,
        error: 'Internal server error',
        reqId: 'request-1',
      });
      expect(JSON.stringify(response)).not.toContain('SQLITE_IOERR');
      expect(JSON.stringify(response)).not.toContain('db.internal');

      const ackbLogs = logged.mock.calls
        .map((call) => String(call[0]))
        .filter((line) => line.includes('[TCP] ACKB failed'));
      expect(ackbLogs).toHaveLength(1);
      expect(ackbLogs[0]).toContain('SQLITE_IOERR: lock failure at db.internal:5432');
      expect(ackbLogs[0]).toContain('"batchSize":1');
      expect(ackbLogs[0]).toContain('"reqId":"request-1"');
    } finally {
      logged.mockRestore();
      qm.shutdown();
      await rm(tempDir, { recursive: true, force: true });
    }
  });

  test('redacts PostgreSQL 55P03 lock-timeout diagnostics via sanitizeServerError and serverErrorDiagnostics', () => {
    const error = Object.assign(new Error('canceling statement due to lock timeout'), {
      code: 'ERR_POSTGRES_SERVER_ERROR',
      errno: '55P03',
      name: 'PostgresError',
      routine: 'ProcessInterrupts',
      where: 'PL/pgSQL function bunqueue_assign_event_commit() line 5 at PERFORM',
    });

    expect(sanitizeServerError(error)).toBe('Internal server error');
    expect(serverErrorDiagnostics(error)).toEqual({
      error: 'canceling statement due to lock timeout',
      name: 'PostgresError',
      code: 'ERR_POSTGRES_SERVER_ERROR',
      sqlState: '55P03',
      where: 'PL/pgSQL function bunqueue_assign_event_commit() line 5 at PERFORM',
      routine: 'ProcessInterrupts',
    });
  });
});

/**
 * Regression test: preserve intentional PostgreSQL operation-gate backpressure
 * and shutdown errors across sanitizeServerError() and TCP command handlers
 * while continuing to redact raw PostgreSQL/driver/SQL infrastructure errors.
 */

import { describe, expect, test } from 'bun:test';
import { PostgresOperationGate } from '../src/application/postgres-queue-manager/operationGate';
import { sanitizeServerError } from '../src/infrastructure/server/errors';
import { handleCommand } from '../src/infrastructure/server/handler';
import type { HandlerContext } from '../src/infrastructure/server/types';

function makeContext(overrides: Record<string, unknown>): HandlerContext {
  return {
    queueManager: overrides as unknown as HandlerContext['queueManager'],
    authTokens: new Set<string>(),
    authenticated: true,
    clientId: 'repro-pg-backpressure',
  };
}

describe('PostgreSQL operation-gate error sanitization', () => {
  test('preserves exact backpressure and shutdown wire errors expected by all SDKs', () => {
    expect(sanitizeServerError(new Error('PostgreSQL operation queue is saturated'))).toBe(
      'PostgreSQL operation queue is saturated'
    );
    expect(sanitizeServerError(new Error('PostgreSQL queue manager is shutting down'))).toBe(
      'PostgreSQL queue manager is shutting down'
    );
  });

  test('still redacts driver, SQLSTATE, host, and composite PostgreSQL diagnostics', () => {
    const withSqlState = Object.assign(new Error('PostgreSQL operation queue is saturated'), {
      code: '53300',
    });
    expect(sanitizeServerError(withSqlState)).toBe('Internal server error');

    const withErrnoSqlState = Object.assign(new Error('PostgreSQL operation queue is saturated'), {
      errno: '53300',
    });
    expect(sanitizeServerError(withErrnoSqlState)).toBe('Internal server error');

    const withPgRoutine = Object.assign(new Error('PostgreSQL operation queue is saturated'), {
      routine: 'InitPostgres',
    });
    expect(sanitizeServerError(withPgRoutine)).toBe('Internal server error');

    const withDriverName = new Error('PostgreSQL operation queue is saturated');
    withDriverName.name = 'PostgresError';
    expect(sanitizeServerError(withDriverName)).toBe('Internal server error');

    expect(
      sanitizeServerError(
        new Error('PostgreSQL operation queue is saturated at 10.0.0.5:5432 relation jobs')
      )
    ).toBe('Internal server error');
    expect(sanitizeServerError(new Error('PostgreSQL connection terminated unexpectedly'))).toBe(
      'Internal server error'
    );
  });

  test('TCP handlers surface live PostgresOperationGate saturation and shutdown errors', async () => {
    const gate = new PostgresOperationGate(1, 0);
    let releaseFirst!: () => void;
    const first = gate.run(
      () =>
        new Promise<void>((resolve) => {
          releaseFirst = resolve;
        })
    );

    const ctx = makeContext({
      pushBatch: async () =>
        await gate.run(async () => {
          return [];
        }),
      getQueueMetricsDurable: async () =>
        await gate.run(async () => ({
          meta: { count: 0, prevTS: 0, prevCount: 0 },
          data: [],
          count: 0,
        })),
    });

    const pushResp = await handleCommand(
      { cmd: 'PUSHB', queue: 'q-sat', jobs: [{ data: { a: 1 } }] },
      ctx
    );
    expect(pushResp).toMatchObject({
      ok: false,
      error: 'PostgreSQL operation queue is saturated',
    });

    const metricsResp = await handleCommand(
      { cmd: 'Metrics', queue: 'q-sat', type: 'completed' },
      ctx
    );
    expect(metricsResp).toMatchObject({
      ok: false,
      error: 'PostgreSQL operation queue is saturated',
    });

    releaseFirst();
    await first;
    await gate.closeAndDrain();

    const shutdownResp = await handleCommand(
      { cmd: 'Metrics', queue: 'q-sat', type: 'completed' },
      ctx
    );
    expect(shutdownResp).toMatchObject({
      ok: false,
      error: 'PostgreSQL queue manager is shutting down',
    });
  });
});

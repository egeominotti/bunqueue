/**
 * Regression test: preserve intentional PostgreSQL operation-gate backpressure
 * and shutdown errors across sanitizeServerError() and TCP command handlers
 * while continuing to redact raw PostgreSQL/driver/SQL infrastructure errors.
 */

import { describe, expect, test } from 'bun:test';
import { PostgresOperationGate } from '../src/application/postgres-queue-manager/operationGate';
import { sanitizeServerError } from '../src/infrastructure/server/errors';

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

  test('PostgresOperationGate produces exact saturation and shutdown errors preserved by sanitizeServerError', async () => {
    const gate = new PostgresOperationGate(1, 0);
    let releaseFirst!: () => void;
    const first = gate.run(
      () =>
        new Promise<void>((resolve) => {
          releaseFirst = resolve;
        })
    );

    let satError: unknown = null;
    try {
      await gate.run(async () => undefined);
    } catch (err) {
      satError = err;
    }
    expect(satError).toBeInstanceOf(Error);
    expect(sanitizeServerError(satError)).toBe('PostgreSQL operation queue is saturated');

    releaseFirst();
    await first;
    await gate.closeAndDrain();

    let shutdownError: unknown = null;
    try {
      await gate.run(async () => undefined);
    } catch (err) {
      shutdownError = err;
    }
    expect(shutdownError).toBeInstanceOf(Error);
    expect(sanitizeServerError(shutdownError)).toBe('PostgreSQL queue manager is shutting down');
  });
});

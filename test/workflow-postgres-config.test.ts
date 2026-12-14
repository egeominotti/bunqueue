/**
 * Configuration validation and storage-agnostic async API tests for PostgreSQL
 * workflow engine support (GitHub issue #196).
 *
 * These tests run without a live PostgreSQL server so they execute in every unit
 * suite; live PostgreSQL and multi-pod tests live in test/postgres-workflow-engine.test.ts.
 */

import { afterEach, describe, expect, test } from 'bun:test';
import { Queue } from '../src/client';
import { shutdownManager } from '../src/client/manager';
import { Engine, Workflow } from '../src/client/workflow';
import { WorkflowExecutor } from '../src/client/workflow/executor';
import { resolveWorkflowPostgresOptions } from '../src/client/workflow/postgresConfig';
import { PostgresWorkflowStore } from '../src/client/workflow/postgresStore';

const engines: Engine[] = [];

afterEach(async () => {
  for (const engine of engines.splice(0)) {
    await engine.close(true);
  }
  shutdownManager();
});

describe('workflow PostgreSQL configuration validation', () => {
  test('resolves URL shorthand and options object with defaults', () => {
    const shorthand = resolveWorkflowPostgresOptions('postgres://user:pass@localhost:5432/app');
    expect(shorthand.url).toBe('postgres://user:pass@localhost:5432/app');
    expect(shorthand.namespace).toBe('default');
    expect(shorthand.poolSize).toBe(10);
    expect(shorthand.leaseDurationMs).toBe(30_000);
    expect(shorthand.waitSweepIntervalMs).toBe(1_000);
    expect(shorthand.ownerId.startsWith('wf:')).toBe(true);

    const custom = resolveWorkflowPostgresOptions({
      url: 'postgresql://user:pass@db.internal:5432/workflows',
      namespace: 'prod-k8s',
      poolSize: 16,
      statementTimeoutMs: 15_000,
      lockTimeoutMs: 5_000,
      idleTransactionTimeoutMs: 20_000,
      leaseDurationMs: 12_000,
      waitSweepIntervalMs: 0,
    });
    expect(custom.namespace).toBe('prod-k8s');
    expect(custom.poolSize).toBe(16);
    expect(custom.statementTimeoutMs).toBe(15_000);
    expect(custom.lockTimeoutMs).toBe(5_000);
    expect(custom.idleTransactionTimeoutMs).toBe(20_000);
    expect(custom.leaseDurationMs).toBe(12_000);
    expect(custom.waitSweepIntervalMs).toBe(0);
  });

  test('rejects invalid URLs, namespaces, and numeric bounds', () => {
    expect(() => resolveWorkflowPostgresOptions('')).toThrow(/non-empty/);
    expect(() => resolveWorkflowPostgresOptions('not-a-url')).toThrow(/not a valid URL/);
    expect(() => resolveWorkflowPostgresOptions('mysql://user:pass@localhost/db')).toThrow(
      /postgres:\/\/ or postgresql:\/\//
    );
    expect(() =>
      resolveWorkflowPostgresOptions({
        url: 'postgres://localhost/db',
        namespace: '   ',
      })
    ).toThrow(/namespace/);
    expect(() =>
      resolveWorkflowPostgresOptions({
        url: 'postgres://localhost/db',
        poolSize: 0,
      })
    ).toThrow(/poolSize/);
    expect(() =>
      resolveWorkflowPostgresOptions({
        url: 'postgres://localhost/db',
        leaseDurationMs: 100,
      })
    ).toThrow(/leaseDurationMs/);
    expect(() =>
      resolveWorkflowPostgresOptions({
        url: 'postgres://localhost/db',
        waitSweepIntervalMs: -1,
      })
    ).toThrow(/waitSweepIntervalMs/);
    expect(() => resolveWorkflowPostgresOptions({ url: undefined as unknown as string })).toThrow(
      /non-empty/
    );
    expect(() => resolveWorkflowPostgresOptions(null as unknown as string)).toThrow(
      /connection string or configuration object/
    );
    expect(() =>
      resolveWorkflowPostgresOptions({
        url: 'postgres://localhost/db',
        namespace: 42 as unknown as string,
      })
    ).toThrow(/namespace/);
  });

  test('rejects invalid postgres options in Engine constructor before opening resources', () => {
    expect(
      () =>
        new Engine({
          embedded: true,
          postgres: { url: 'http://not-postgres.local/db' },
        })
    ).toThrow(/postgres:\/\/ or postgresql:\/\//);
  });

  test('rejects configuring both postgres and dataPath simultaneously', () => {
    expect(
      () =>
        new Engine({
          embedded: true,
          dataPath: ':memory:',
          postgres: 'postgres://localhost:5432/bunqueue',
        })
    ).toThrow(/Cannot configure both "postgres" and "dataPath"/);
  });

  test('rejects synchronous SQLite-only read and maintenance calls on a PostgreSQL Engine', async () => {
    const engine = new Engine({
      embedded: true,
      postgres: {
        url: 'postgres://bunqueue:bunqueue@127.0.0.1:1/unreachable',
        waitSweepIntervalMs: 0,
      },
    });
    engines.push(engine);

    expect(() => engine.getExecution('wf_1')).toThrow(/getExecutionAsync/);
    expect(() => engine.listExecutions()).toThrow(/listExecutionsAsync/);
    expect(() => engine.cleanup(0)).toThrow(/cleanupAsync/);
    expect(() => engine.archive(0)).toThrow(/archiveAsync/);
    expect(() => engine.getArchivedCount()).toThrow(/getArchivedCountAsync/);

    const store = new PostgresWorkflowStore({
      url: 'postgres://bunqueue:bunqueue@127.0.0.1:1/unreachable',
      waitSweepIntervalMs: 0,
    });
    const queue = new Queue(`wf-pg-config-${Date.now()}`, { embedded: true });
    const executor = new WorkflowExecutor(store, queue);
    try {
      expect(() => executor.getExecution('wf_1')).toThrow(/getExecutionAsync/);
      expect(() => executor.listExecutions()).toThrow(/listExecutionsAsync/);
    } finally {
      executor.close(true);
      queue.close();
      await store.close();
    }
  });

  test('async Engine read and maintenance APIs work identically on SQLite', async () => {
    const engine = new Engine({ embedded: true, queueName: `wf-async-sqlite-${Date.now()}` });
    engines.push(engine);

    const wf = new Workflow<{ x: number }>('sqlite-async-parity').step('double', (ctx) => ({
      out: ctx.input.x * 2,
    }));
    engine.register(wf);
    await engine.ready();

    const done = new Promise<void>((resolve) => {
      engine.on('workflow:completed', () => resolve());
    });
    const run = await engine.start('sqlite-async-parity', { x: 21 });
    await done;

    const fetched = await engine.getExecutionAsync(run.id);
    expect(fetched?.state).toBe('completed');
    expect(fetched?.steps.double?.result).toEqual({ out: 42 });

    const listed = await engine.listExecutionsAsync('sqlite-async-parity', 'completed', {
      limit: 10,
      offset: 0,
    });
    expect(listed.map((e) => e.id)).toEqual([run.id]);

    expect(await engine.archiveAsync(0)).toBe(1);
    expect(await engine.getArchivedCountAsync()).toBe(1);
    expect(await engine.getExecutionAsync(run.id)).toBeNull();
    expect(await engine.cleanupAsync(0)).toBe(0);
  });
});

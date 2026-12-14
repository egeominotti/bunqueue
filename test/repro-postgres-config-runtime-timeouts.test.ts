/**
 * Repro: the PostgreSQL Cloud adapter previously hardcoded a 30 s worker freshness window
 * instead of honouring `WORKER_TIMEOUT_MS`. Verified here against a real PostgreSQL
 * broker and real `bunqueue_workers` rows.
 */
import { afterAll, expect, test } from 'bun:test';
import { join } from 'node:path';
import { makeSandbox, REPO, runChild } from './config-test-support';
import { cleanupPostgresNamespace } from './support/postgres-event-race';

const postgresUrl = Bun.env.BUNQUEUE_TEST_POSTGRES_URL;
const box = makeSandbox('bunqueue-pg-runtime-timeouts-');
const namespaces: string[] = [];

afterAll(async () => {
  box.cleanup();
  if (!postgresUrl) return;
  for (const namespace of namespaces) {
    await cleanupPostgresNamespace(postgresUrl, namespace);
  }
});

test.skipIf(!postgresUrl)(
  'the PostgreSQL Cloud adapter uses the configured worker freshness window',
  async () => {
    const namespace = `repro-pg-cloud-worker-timeout-${Date.now()}-${crypto.randomUUID().slice(0, 8)}`;
    namespaces.push(namespace);
    const script = box.writeFile(
      'pg-adapter.ts',
      `
import { SQL } from 'bun';
import { PostgresQueueManager } from ${JSON.stringify(join(REPO, 'src/application/postgresQueueManager.ts'))};
import { PostgresCloudQueueAdapter } from ${JSON.stringify(join(REPO, 'src/infrastructure/cloud/queueAdapter/postgres.ts'))};

const url = Bun.env.BUNQUEUE_TEST_POSTGRES_URL!;
const namespace = ${JSON.stringify(namespace)};
const manager = new PostgresQueueManager({
  postgres: { url, namespace, brokerId: 'cloud-worker-timeout', pollIntervalMs: 60_000 },
});
const sql = new SQL(url, { max: 1 });

try {
  await manager.waitUntilReady();
  await manager.registerWorkerDurable('fresh', ['q'], 2, { workerId: 'fresh' });
  await manager.registerWorkerDurable('quiet', ['q'], 2, { workerId: 'quiet' });
  await manager.registerWorkerDurable('gone', ['q'], 2, { workerId: 'gone' });

  const now = Date.now();
  await sql\`
    UPDATE bunqueue_workers SET last_seen = \${now - 1_000}
    WHERE namespace = \${namespace} AND id = 'fresh'
  \`;
  await sql\`
    UPDATE bunqueue_workers SET last_seen = \${now - 45_000}
    WHERE namespace = \${namespace} AND id = 'quiet'
  \`;
  await sql\`
    UPDATE bunqueue_workers SET last_seen = \${now - 75_000}
    WHERE namespace = \${namespace} AND id = 'gone'
  \`;

  const source = await new PostgresCloudQueueAdapter(manager).readSnapshotSource();
  console.log(JSON.stringify(source.workerStats));
} finally {
  await Promise.allSettled([manager.shutdownPostgres(), sql.close({ timeout: 5 })]);
}
`
    );

    const run = await runChild([script], {
      cwd: box.dir,
      env: {
        WORKER_TIMEOUT_MS: '60000',
        BUNQUEUE_TEST_POSTGRES_URL: postgresUrl!,
        LOG_LEVEL: 'error',
      },
      killAfterMs: 15_000,
    });
    const line = run.output.split('\n').find((item) => item.startsWith('{'));
    expect(line, run.output).toBeDefined();
    expect(JSON.parse(line!)).toMatchObject({ total: 3, active: 2, concurrencySlots: 4 });
  },
  20_000
);

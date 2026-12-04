import { afterAll, describe, expect, test } from 'bun:test';
import { join } from 'node:path';
import { SQL } from 'bun';
import { PostgresQueueManager } from '../src/application/postgresQueueManager';
import { TopTcpClient } from '../src/cli/top/client';
import { TopClusterClient } from '../src/cli/top/clusterClient';
import type { TopSnapshot } from '../src/cli/top/types';
import { dashboardOverviewEndpoint } from '../src/infrastructure/server/httpDashboardEndpoints';
import { createTcpServer, type TcpServer } from '../src/infrastructure/server/tcp';
import { cleanupPostgresNamespace } from './support/postgres-event-race';

const REPO_ROOT = join(import.meta.dir, '..');
const ENTRY = join(REPO_ROOT, 'src/main.ts');
const postgresUrl = Bun.env.BUNQUEUE_TEST_POSTGRES_URL;
const namespaces: string[] = [];

function createNamespace(label: string): string {
  const ns = `test-top-cluster-${label}-${Date.now()}-${crypto.randomUUID()}`;
  namespaces.push(ns);
  return ns;
}

afterAll(async () => {
  if (!postgresUrl) return;
  for (const ns of namespaces) await cleanupPostgresNamespace(postgresUrl, ns);
});

describe('PostgreSQL multi-broker cluster introspection and `bunqueue top` multi-node', () => {
  test.skipIf(!postgresUrl)(
    'exposes live PostgreSQL cluster brokers & leases via DashboardOverview and aggregates cleanly in TopClusterClient without double-counting',
    async () => {
      const ns = createNamespace('pg-3node');
      const m1 = new PostgresQueueManager({
        postgres: { url: postgresUrl!, namespace: ns, brokerId: 'pod-alpha', pollIntervalMs: 25 },
      });
      const m2 = new PostgresQueueManager({
        postgres: { url: postgresUrl!, namespace: ns, brokerId: 'pod-beta', pollIntervalMs: 25 },
      });
      const m3 = new PostgresQueueManager({
        postgres: { url: postgresUrl!, namespace: ns, brokerId: 'pod-gamma', pollIntervalMs: 25 },
      });
      let s1: TcpServer | null = null;
      let s2: TcpServer | null = null;
      let singleClient: TopTcpClient | null = null;
      let clusterClient: TopClusterClient | null = null;

      try {
        await Promise.all([m1.waitUntilReady(), m2.waitUntilReady(), m3.waitUntilReady()]);
        s1 = createTcpServer(m1, { hostname: '127.0.0.1', port: 0, authTokens: ['pg-tok'] });
        s2 = createTcpServer(m2, { hostname: '127.0.0.1', port: 0, authTokens: ['pg-tok'] });

        // Push 5 jobs and claim 2 on pod-alpha + 1 on pod-beta so each broker owns distinct active leases
        for (let i = 0; i < 5; i++) {
          await m1.push('pg-orders', { data: { idx: i } });
        }
        await m1.pullWithLock('pg-orders', 'w-alpha', 0);
        await m1.pullWithLock('pg-orders', 'w-alpha', 0);
        await m2.pullWithLock('pg-orders', 'w-beta', 0);

        // 1. HTTP DashboardOverview exposes cluster peers & per-broker lease counts
        const httpResp = await dashboardOverviewEndpoint(m1);
        const httpBody = (await httpResp.json()) as {
          ok: boolean;
          cluster?: {
            mode: string;
            namespace: string;
            brokerId: string;
            nodes: Array<{
              brokerId: string;
              status: string;
              activeLeases: number;
              isSelf: boolean;
            }>;
          };
        };
        expect(httpBody.ok).toBe(true);
        expect(httpBody.cluster?.mode).toBe('postgres');
        expect(httpBody.cluster?.namespace).toBe(ns);
        expect(httpBody.cluster?.brokerId).toBe('pod-alpha');
        expect(httpBody.cluster?.nodes.map((n) => n.brokerId)).toEqual([
          'pod-alpha',
          'pod-beta',
          'pod-gamma',
        ]);
        expect(httpBody.cluster?.nodes.find((n) => n.brokerId === 'pod-alpha')?.activeLeases).toBe(
          2
        );
        expect(httpBody.cluster?.nodes.find((n) => n.brokerId === 'pod-beta')?.activeLeases).toBe(
          1
        );
        expect(httpBody.cluster?.nodes.find((n) => n.brokerId === 'pod-gamma')?.activeLeases).toBe(
          0
        );

        // 2. Single-VIP TopTcpClient auto-discovers all 3 PostgreSQL brokers with zero extra flags
        singleClient = new TopTcpClient({
          host: '127.0.0.1',
          port: s1.server.port,
          token: 'pg-tok',
        });
        const singleSnap = await singleClient.fetchSnapshot();
        expect(singleSnap.cluster?.mode).toBe('postgres-peers');
        expect(singleSnap.cluster?.sharedState).toBe(true);
        expect(singleSnap.cluster?.totalCount).toBe(3);
        expect(singleSnap.cluster?.onlineCount).toBe(3);
        expect(singleSnap.cluster?.nodes.find((n) => n.brokerId === 'pod-alpha')?.isSelf).toBe(
          true
        );

        // 3. Multi-node TopClusterClient connecting directly to s1 + s2 discovers pod-gamma as PG peer
        //    and does NOT double-count shared PostgreSQL queue/stats counts!
        clusterClient = new TopClusterClient({
          endpoints: [
            { id: 'alpha', label: 'alpha', host: '127.0.0.1', port: s1.server.port },
            { id: 'beta', label: 'beta', host: '127.0.0.1', port: s2.server.port },
          ],
          token: 'pg-tok',
        });
        const clusterSnap = await clusterClient.fetchSnapshot();
        expect(clusterSnap.cluster?.mode).toBe('cluster');
        expect(clusterSnap.cluster?.sharedState).toBe(true);
        expect(clusterSnap.cluster?.namespace).toBe(ns);
        expect(clusterSnap.cluster?.directCount).toBe(2);
        expect(clusterSnap.cluster?.totalCount).toBe(3);
        expect(clusterSnap.cluster?.onlineCount).toBe(3);
        expect(clusterSnap.stats.waiting).toBe(2);
        expect(clusterSnap.stats.active).toBe(3);
        const gamma = clusterSnap.cluster?.nodes.find((n) => n.brokerId === 'pod-gamma');
        expect(gamma?.direct).toBe(false);
        expect(gamma?.status).toBe('online');

        // 4. Mark pod-gamma heartbeat stale in PostgreSQL -> DashboardOverview & TopClusterClient classify it stale
        const sql = new SQL(postgresUrl!, { max: 1 });
        try {
          await sql`
            UPDATE bunqueue_brokers
            SET heartbeat_at = heartbeat_at - 120000
            WHERE namespace = ${ns} AND broker_id = 'pod-gamma'
          `;
        } finally {
          await sql.close({ timeout: 5 });
        }
        const staleSnap = await clusterClient.fetchSnapshot();
        expect(staleSnap.cluster?.onlineCount).toBe(2);
        expect(staleSnap.cluster?.totalCount).toBe(3);
        expect(staleSnap.cluster?.nodes.find((n) => n.brokerId === 'pod-gamma')?.status).toBe(
          'stale'
        );

        // 5. Real CLI subprocess `bunqueue top --json --nodes ... --view nodes` against both PG TCP brokers
        const proc = Bun.spawn(
          [
            process.execPath,
            '--no-env-file',
            ENTRY,
            'top',
            '--json',
            '--view',
            'nodes',
            '--nodes',
            `alpha@127.0.0.1:${s1.server.port},beta@127.0.0.1:${s2.server.port}`,
            '-t',
            'pg-tok',
          ],
          { cwd: REPO_ROOT, stdout: 'pipe', stderr: 'pipe' }
        );
        const [stdout, stderr, exitCode] = await Promise.all([
          new Response(proc.stdout).text(),
          new Response(proc.stderr).text(),
          proc.exited,
        ]);
        expect(exitCode).toBe(0);
        expect(stderr).toBe('');
        const doc = JSON.parse(stdout) as { ok: boolean; snapshot: TopSnapshot };
        expect(doc.ok).toBe(true);
        expect(doc.snapshot.cluster?.sharedState).toBe(true);
        expect(doc.snapshot.cluster?.namespace).toBe(ns);
        expect(doc.snapshot.cluster?.totalCount).toBe(3);
        expect(doc.snapshot.cluster?.onlineCount).toBe(2);
        expect(doc.snapshot.stats.waiting).toBe(2);
        expect(doc.snapshot.stats.active).toBe(3);
        expect(doc.snapshot.stats.uptime).toBeLessThan(60);
        expect(doc.snapshot.cluster?.nodes.every((n) => n.uptimeSec < 60)).toBe(true);

        // 6. Stopping s1 fails over seamlessly to s2 and suppresses duplicate pg:pod-alpha peer row
        s1.stop();
        s1 = null;
        const afterDrop = await clusterClient.fetchSnapshot();
        expect(afterDrop.cluster?.totalCount).toBe(3);
        expect(afterDrop.cluster?.onlineCount).toBe(1);
        expect(afterDrop.cluster?.nodes.filter((n) => n.brokerId === 'pod-alpha').length).toBe(1);
        expect(afterDrop.cluster?.nodes.find((n) => n.id === 'alpha')?.status).toBe('offline');
        await clusterClient.togglePause('pg-orders', true);
        expect(await m2.isPausedDurable('pg-orders')).toBe(true);
      } finally {
        singleClient?.close();
        clusterClient?.close();
        s1?.stop();
        s2?.stop();
        await Promise.allSettled([
          m1.shutdownPostgres(),
          m2.shutdownPostgres(),
          m3.shutdownPostgres(),
        ]);
      }
    }
  );
});

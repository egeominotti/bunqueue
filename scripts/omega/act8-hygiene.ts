/**
 * Act 8: Final zero-leak QueueManager collection hygiene check across 3x1,000 drain cycles.
 */
import { QueueManager } from '../../src/application/queueManager';
import { Queue, Worker } from '../../src/client';
import { createTcpServer } from '../../src/infrastructure/server/tcp';
import { assert, type OmegaContext, waitFor } from './harness';

export async function runAct8FinalHygiene(ctx: OmegaContext): Promise<Record<string, unknown>> {
  const qm = new QueueManager();
  const tcp = createTcpServer(qm, { port: 0, hostname: '127.0.0.1' });
  const conn = { host: '127.0.0.1', port: tcp.server.port, poolSize: 2 };
  const q = new Queue<{ i: number }>('omega-clean', { embedded: false, connection: conn });

  let mem: ReturnType<QueueManager['getMemoryStats']> | null = null;
  try {
    for (let c = 0; c < 3; c++) {
      await q.addBulk(
        Array.from({ length: 1000 }, (_, i) => ({
          name: 'j',
          data: { i },
          opts: { removeOnComplete: true },
        }))
      );
      let done = 0;
      const w = new Worker<{ i: number }>(
        'omega-clean',
        async () => {
          done++;
          return { ok: 1 };
        },
        { embedded: false, connection: conn, concurrency: 16 }
      );
      try {
        await waitFor(() => done === 1000, 10_000, `clean cycle ${c}`, ctx.failures);
      } finally {
        await w.close();
      }
    }
  } finally {
    await q.disconnect();
    tcp.stop();
    mem = qm.getMemoryStats();
    qm.shutdown();
  }

  const leaked =
    mem.jobIndex +
    mem.completedJobs +
    mem.jobResults +
    mem.jobLogs +
    mem.customIdMap +
    mem.jobLocks +
    mem.clientJobs +
    mem.clientJobsTotal +
    mem.pendingDepChecks +
    mem.stalledCandidates +
    mem.processingTotal +
    mem.queuedTotal +
    mem.waitingDepsTotal +
    mem.temporalIndexTotal +
    mem.delayedHeapTotal;
  assert(
    leaked === 0,
    `Leaked QueueManager collections after drain: ${JSON.stringify(mem)}`,
    ctx.failures
  );

  return { status: 'PASS', leakedCollections: leaked, mem };
}

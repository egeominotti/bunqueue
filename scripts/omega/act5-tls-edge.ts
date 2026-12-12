/**
 * Act 5 companion: Native TLS + live zero-drop certificate rotation,
 * QueueEvents/QueueEventsProducer over TLS, and Edge store-and-forward.
 */
import { join } from 'node:path';
import { Queue, QueueEvents, QueueEventsProducer, shutdownManager, Worker } from '../../src/client';
import type { TcpServer } from '../../src/infrastructure/server/tcp';
import { readTlsMaterial } from '../../src/infrastructure/server/tls';
import { assert, type OmegaContext, waitFor } from './harness';

export interface TlsEdgeResult {
  tlsDone: number;
  rotMs: number;
  fwdCount: number;
  centralWaiting: number;
}

export async function runAct5TlsAndEdge(
  ctx: OmegaContext,
  tcpSrv: TcpServer,
  tcpPort: number,
  cert1: string,
  cert2: string,
  key2: string
): Promise<TlsEdgeResult> {
  const tlsConn1 = {
    host: '127.0.0.1',
    port: tcpPort,
    token: 'omega-act5-tok',
    tls: { caFile: cert1 },
  };
  const tlsConn2 = {
    host: '127.0.0.1',
    port: tcpPort,
    token: 'omega-act5-tok',
    tls: { caFile: cert2 },
  };

  let qTls1: Queue<{ i: number }> | null = null;
  let qTls2: Queue<{ i: number }> | null = null;
  let qEdgeCentral: Queue<{ n: number }> | null = null;
  let qe: QueueEvents | null = null;
  let qep: QueueEventsProducer | null = null;
  let wTls: Worker<{ i: number }> | null = null;
  let qEdge: Queue<{ n: number }> | null = null;
  let fwd: ReturnType<Queue<{ n: number }>['forward']> | null = null;

  try {
    qTls1 = new Queue<{ i: number }>('omega-tls', { embedded: false, connection: tlsConn1 });
    await qTls1.addBulk(Array.from({ length: 50 }, (_, i) => ({ name: 't1', data: { i } })));

    const tRot = performance.now();
    tcpSrv.prepareTlsReload(readTlsMaterial({ certFile: cert2, keyFile: key2 })).commit();
    const rotMs = Number((performance.now() - tRot).toFixed(2));

    qTls2 = new Queue<{ i: number }>('omega-tls', { embedded: false, connection: tlsConn2 });
    qe = new QueueEvents('omega-tls', { embedded: false, connection: tlsConn2 });
    qep = new QueueEventsProducer('omega-tls', { embedded: false, connection: tlsConn2 });
    let customEventOk = false;
    qe.on('omega:ping', (payload: Record<string, unknown>) => {
      if (payload?.tag === 'tls-live') customEventOk = true;
    });
    await qe.waitUntilReady();
    await qep.publishEvent({ eventName: 'omega:ping', tag: 'tls-live' });
    await qTls2.addBulk(
      Array.from({ length: 50 }, (_, i) => ({ name: 't2', data: { i: 50 + i } }))
    );

    let tlsDone = 0;
    wTls = new Worker<{ i: number }>(
      'omega-tls',
      async () => {
        tlsDone++;
        return { ok: 1 };
      },
      { embedded: false, connection: tlsConn2, concurrency: 16 }
    );
    await waitFor(
      () => tlsDone === 100 && customEventOk,
      10_000,
      '100 TLS jobs + custom QueueEvents',
      ctx.failures
    );

    const edgeDb = join(ctx.workDir, 'act5-edge.sqlite');
    qEdge = new Queue<{ n: number }>('omega-edge', { embedded: true, dataPath: edgeDb });
    for (let i = 0; i < 50; i++) await qEdge.add('e', { n: i });
    fwd = qEdge.forward({ to: tlsConn2, queue: 'omega-edge-central', concurrency: 8 });
    let fwdCount = 0;
    fwd.on('forwarded', () => {
      fwdCount++;
    });
    await waitFor(() => fwdCount === 50, 10_000, '50/50 Edge Forwarder jobs', ctx.failures);

    qEdgeCentral = new Queue<{ n: number }>('omega-edge-central', {
      embedded: false,
      connection: tlsConn2,
    });
    const centralCounts = await qEdgeCentral.getJobCountsAsync('waiting');
    assert(
      centralCounts.waiting === 50,
      `Edge Forwarder central queue expected 50 waiting, got ${centralCounts.waiting}`,
      ctx.failures
    );

    return { tlsDone, rotMs, fwdCount, centralWaiting: centralCounts.waiting };
  } finally {
    await Promise.allSettled([
      wTls?.close(),
      fwd?.close(),
      qep?.close(),
      qTls1?.disconnect(),
      qTls2?.disconnect(),
      qEdgeCentral?.disconnect(),
    ]);
    qe?.close();
    qEdge?.close();
    shutdownManager();
  }
}

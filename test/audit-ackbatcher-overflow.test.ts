/**
 * AUDIT — BUG H4: AckBatcher overflow must not silently drop pending ACKs.
 *
 * Runs against a REAL QueueManager + REAL createTcpServer + REAL TcpConnectionPool,
 * with RealTcpFaultProxy delaying only the primer ACKB on the wire so the batcher
 * fills past MAX_PENDING_ACKS (10,000) while a flush is in-flight.
 *
 * Asserts every queued ACK reaches the real broker over TCP and transitions the job
 * to completed without silent drops.
 */

import { afterEach, describe, expect, test } from 'bun:test';
import { QueueManager } from '../src/application/queueManager';
import { closeAllSharedPools } from '../src/client';
import { TcpConnectionPool } from '../src/client/tcpPool';
import { AckBatcher } from '../src/client/worker/ackBatcher';
import { createTcpServer, type TcpServer } from '../src/infrastructure/server/tcp';
import { RealTcpFaultProxy } from './support/real-tcp-fault-proxy';

const MAX_PENDING_ACKS = 10_000;

let qm: QueueManager | null = null;
let server: TcpServer | null = null;
let proxy: RealTcpFaultProxy | null = null;
let pool: TcpConnectionPool | null = null;
let batcher: AckBatcher | null = null;

afterEach(() => {
  batcher?.stop();
  batcher = null;
  pool?.close();
  pool = null;
  proxy?.stop();
  proxy = null;
  server?.stop();
  server = null;
  qm?.shutdown();
  qm = null;
  closeAllSharedPools();
});

async function pushAndPullAll(
  manager: QueueManager,
  queue: string,
  count: number
): Promise<string[]> {
  const chunkSize = 1_000;
  for (let offset = 0; offset < count; offset += chunkSize) {
    const size = Math.min(chunkSize, count - offset);
    const batch = Array.from({ length: size }, (_, i) => ({
      customId: `j${offset + i}`,
      data: offset + i,
    }));
    await manager.pushBatch(queue, batch);
  }
  const ids: string[] = [];
  while (ids.length < count) {
    const pulled = await manager.pullBatch(queue, Math.min(chunkSize, count - ids.length), 0);
    if (pulled.length === 0) break;
    for (const job of pulled) ids.push(String(job.id));
  }
  if (ids.length !== count) {
    throw new Error(`Expected ${count} active jobs, got ${ids.length}`);
  }
  return ids;
}

describe('AUDIT BUG H4 — AckBatcher overflow must not silently drop ACKs', () => {
  test('every queued ack id eventually reaches the real broker when buffer overflows during in-flight flush', async () => {
    const TOTAL = MAX_PENDING_ACKS + 1_500; // 11,500 + 1 primer = 11,501
    const sentIds = new Set<string>();
    let firstAckDelayed = false;

    qm = new QueueManager();
    server = createTcpServer(qm, { hostname: '127.0.0.1', port: 0 });
    proxy = new RealTcpFaultProxy({
      upstreamPort: server.server.port,
      onRequest(cmd, payload) {
        if (cmd === 'ACKB') {
          for (const id of (payload.ids as string[]) ?? []) sentIds.add(id);
          if (!firstAckDelayed) {
            firstAckDelayed = true;
            // Delay the first real ACKB round-trip so the buffer fills past MAX_PENDING_ACKS
            // while a real TCP flush is in-flight.
            return { delayMs: 120 };
          }
        }
        return 'forward';
      },
    });
    pool = new TcpConnectionPool({
      host: '127.0.0.1',
      port: proxy.port,
      poolSize: 1,
      pingInterval: 0,
      commandTimeout: 30_000,
    });
    await pool.connect();

    const allIds = await pushAndPullAll(qm, 'audit-overflow-q', TOTAL + 1);
    const primerId = allIds[0]!;
    const remainingIds = allIds.slice(1);

    batcher = new AckBatcher({
      batchSize: 1_000_000,
      interval: 1_000_000,
      embedded: false,
    });
    batcher.setTcp(pool);

    const queuePromises: Array<Promise<void | boolean>> = [];
    const rejectedIds = new Set<string>();

    // Kick off one real in-flight TCP ACKB that is delayed on the wire by the fault proxy.
    queuePromises.push(
      batcher.queue(primerId, undefined).catch(() => {
        rejectedIds.add(primerId);
      })
    );
    const heldFlush = batcher.flush();

    // Fill the batcher well past MAX_PENDING_ACKS while the primer ACKB is in-flight.
    for (let i = 0; i < remainingIds.length; i++) {
      const id = remainingIds[i]!;
      queuePromises.push(
        batcher.queue(id, undefined).catch(() => {
          rejectedIds.add(id);
        })
      );
    }

    await heldFlush;

    for (let i = 0; i < 5; i++) {
      await batcher.waitForInFlight();
      await batcher.flush();
    }
    await Promise.allSettled(queuePromises);

    const neverSent = allIds.filter((id) => !sentIds.has(id));
    expect(rejectedIds.size).toBe(0);
    expect(neverSent).toEqual([]);
    expect(qm.getStats().completed).toBe(allIds.length);
  }, 30_000);
});

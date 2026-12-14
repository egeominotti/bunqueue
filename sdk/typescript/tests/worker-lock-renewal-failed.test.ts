import { describe, expect, test } from 'bun:test';
import { Connection } from '../src/connection.js';
import { CommandError, ConnectionClosedError } from '../src/errors.js';
import { Queue } from '../src/queue.js';
import { Worker } from '../src/worker.js';
import { parseBatchStaleIds, renewDeliveryChunk } from '../src/worker-lock-renewal.js';
import type { ActiveDelivery } from '../src/worker-types.js';
import { getSharedBrokerPort, startRealTcpProxy, uniqueQueue } from './real-tcp-proxy.js';

const sleep = (ms: number) => new Promise<void>((r) => setTimeout(r, ms));

async function waitUntil(check: () => boolean, timeoutMs = 4000): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (!check()) {
    if (Date.now() >= deadline) throw new Error('waitUntil timed out');
    await sleep(15);
  }
}

async function pullActive(
  conn: Connection,
  queueName: string,
  count: number,
  owner: string
): Promise<Array<{ id: string; token: string }>> {
  const res = await conn.call<{ jobs?: Array<{ id: string }>; tokens?: string[] }>({
    cmd: 'PULLB',
    queue: queueName,
    count,
    owner,
    timeout: 2000,
  });
  const jobs = res.jobs ?? [];
  const tokens = res.tokens ?? [];
  return jobs.map((j, i) => ({ id: String(j.id), token: String(tokens[i] ?? '') }));
}

describe('legacy TypeScript SDK lockRenewalFailed (#223)', () => {
  test('parseBatchStaleIds handles explicit stale, full success, and older-broker omission', () => {
    expect(parseBatchStaleIds({ ok: true, data: { ok: true, count: 2 } }, ['a', 'b'])).toEqual(
      new Set()
    );
    expect(
      parseBatchStaleIds({ ok: true, data: { ok: true, count: 1, stale: ['b'] } }, ['a', 'b'])
    ).toEqual(new Set(['b']));
    expect(parseBatchStaleIds({ ok: true, data: { ok: true, count: 1 } }, ['a', 'b'])).toBeNull();
  });

  test('emits lockRenewalFailed once per delivery, respects completion race, transient errors, and legacy fallback', async () => {
    const brokerPort = await getSharedBrokerPort();
    const qName = uniqueQueue('lock-renewal');
    const conn = new Connection({ host: '127.0.0.1', port: brokerPort });
    const queue = new Queue(qName, { connection: conn });

    let dropHeartbeat = false;
    let delayHeartbeatMs = 0;
    let stripStaleField = false;
    let probeTransientErr = false;
    const proxy = await startRealTcpProxy({
      upstreamPort: brokerPort,
      onRequest: (cmd) => {
        if (cmd === 'JobHeartbeatB' && dropHeartbeat) return 'drop';
        if (cmd === 'JobHeartbeatB' && delayHeartbeatMs > 0) return { delayMs: delayHeartbeatMs };
        if (cmd === 'JobHeartbeat' && probeTransientErr) {
          return { reply: { ok: false, error: 'Internal server error' } };
        }
        return 'forward';
      },
      onResponse: (payload) => {
        if (stripStaleField && payload.data && typeof payload.data === 'object') {
          const data = { ...(payload.data as Record<string, unknown>) };
          if (Array.isArray(data.stale)) {
            delete data.stale;
            return { reply: { ...payload, data } };
          }
        }
        return 'forward';
      },
    });
    const proxyConn = new Connection({ host: '127.0.0.1', port: proxy.port });

    try {
      // 1. Real broker explicit stale on j2: emits once and sets d2.lockLost = true
      await queue.add('j1', { n: 1 });
      await queue.add('j2', { n: 2 });
      const [p1, p2] = await pullActive(conn, qName, 2, 'owner-1');
      await queue.moveJobToWait(p2.id, p2.token); // j2 lock is now genuinely stale on the real broker

      const d1: ActiveDelivery = {
        id: p1.id,
        token: p1.token,
        cancelled: false,
        handledExternally: false,
      };
      const d2: ActiveDelivery = {
        id: p2.id,
        token: p2.token,
        cancelled: false,
        handledExternally: false,
      };
      const active = new Set<ActiveDelivery>([d1, d2]);
      const failed: string[][] = [];
      const renewed: string[][] = [];
      const errors: unknown[] = [];

      await renewDeliveryChunk(
        [d1, d2],
        active,
        (cmd) => conn.call(cmd),
        () => false,
        (e) => errors.push(e),
        (ids) => failed.push(ids),
        (ids) => renewed.push(ids)
      );
      expect(failed).toEqual([[p2.id]]);
      expect(renewed).toEqual([[p1.id]]);
      expect(d2.lockLost).toBe(true);
      expect(errors).toEqual([]);

      // 2. Re-running with d2 still active does NOT re-emit lockRenewalFailed
      await renewDeliveryChunk(
        [d1, d2],
        active,
        (cmd) => conn.call(cmd),
        () => false,
        (e) => errors.push(e),
        (ids) => failed.push(ids),
        (ids) => renewed.push(ids)
      );
      expect(failed).toEqual([[p2.id]]);
      expect(renewed).toEqual([[p1.id], [p1.id]]);

      // 3. Race: delivery completes locally during in-flight heartbeat -> zero emission
      const qRace = uniqueQueue('lock-race');
      const raceQueue = new Queue(qRace, { connection: conn });
      await raceQueue.add('race', {});
      const [pRace] = await pullActive(conn, qRace, 1, 'owner-race');
      await raceQueue.moveJobToWait(pRace.id, pRace.token);
      const dRace: ActiveDelivery = {
        id: pRace.id,
        token: pRace.token,
        cancelled: false,
        handledExternally: false,
      };
      active.add(dRace);
      delayHeartbeatMs = 45;
      const raceRun = renewDeliveryChunk(
        [dRace],
        active,
        (cmd) => proxyConn.call(cmd),
        () => false,
        (e) => errors.push(e),
        (ids) => failed.push(ids),
        (ids) => renewed.push(ids)
      );
      await sleep(10);
      active.delete(dRace);
      await raceRun;
      delayHeartbeatMs = 0;
      expect(failed).toEqual([[p2.id]]);
      raceQueue.close();

      // 4. Transient connection error -> onError only, never lockRenewalFailed
      const qNet = uniqueQueue('lock-net');
      const netQueue = new Queue(qNet, { connection: conn });
      await netQueue.add('net', {});
      const [pNet] = await pullActive(conn, qNet, 1, 'owner-net');
      const dNet: ActiveDelivery = {
        id: pNet.id,
        token: pNet.token,
        cancelled: false,
        handledExternally: false,
      };
      active.add(dNet);
      dropHeartbeat = true;
      await renewDeliveryChunk(
        [dNet],
        active,
        (cmd) => proxyConn.call(cmd),
        () => false,
        (e) => errors.push(e),
        (ids) => failed.push(ids),
        (ids) => renewed.push(ids)
      );
      dropHeartbeat = false;
      expect(errors.length).toBe(1);
      expect(errors[0]).toBeInstanceOf(ConnectionClosedError);
      expect(failed).toEqual([[p2.id]]);
      expect(dNet.lockLost).toBeUndefined();
      netQueue.close();

      // 5. Older broker omits stale with count < ids.length -> fallback JobHeartbeat probes real broker
      const qOld = uniqueQueue('lock-old');
      const oldQueue = new Queue(qOld, { connection: conn });
      await oldQueue.add('old-ok', {});
      await oldQueue.add('old-lost', {});
      const [pOldOk, pOldLost] = await pullActive(conn, qOld, 2, 'owner-old');
      await oldQueue.moveJobToWait(pOldLost.id, pOldLost.token);
      const dOldOk: ActiveDelivery = {
        id: pOldOk.id,
        token: pOldOk.token,
        cancelled: false,
        handledExternally: false,
      };
      const dOldLost: ActiveDelivery = {
        id: pOldLost.id,
        token: pOldLost.token,
        cancelled: false,
        handledExternally: false,
      };
      active.add(dOldOk);
      active.add(dOldLost);
      const legacyConn = new Connection({ host: '127.0.0.1', port: proxy.port });
      try {
        stripStaleField = true;
        await renewDeliveryChunk(
          [dOldOk, dOldLost],
          active,
          (cmd) => legacyConn.call(cmd),
          () => false,
          (e) => errors.push(e),
          (ids) => failed.push(ids),
          (ids) => renewed.push(ids)
        );
        stripStaleField = false;
        expect(failed).toEqual([[p2.id], [pOldLost.id]]);
        expect(renewed.at(-1)).toEqual([pOldOk.id]);

        // 7. Older-broker fallback probe with transient CommandError MUST NOT mark lockLost
        const qProbe = uniqueQueue('lock-probe-err');
        const probeQueue = new Queue(qProbe, { connection: conn });
        await probeQueue.add('probe-err', {});
        const [pProbeErr] = await pullActive(conn, qProbe, 1, 'owner-probe');
        await probeQueue.moveJobToWait(pProbeErr.id, pProbeErr.token);
        const dProbeErr: ActiveDelivery = {
          id: pProbeErr.id,
          token: pProbeErr.token,
          cancelled: false,
          handledExternally: false,
        };
        active.add(dProbeErr);
        const prevErrs = errors.length;
        const prevFailed = failed.length;
        stripStaleField = true;
        probeTransientErr = true;
        await renewDeliveryChunk(
          [dOldOk, dProbeErr],
          active,
          (cmd) => legacyConn.call(cmd),
          () => false,
          (e) => errors.push(e),
          (ids) => failed.push(ids),
          (ids) => renewed.push(ids)
        );
        stripStaleField = false;
        probeTransientErr = false;
        expect(errors.length).toBe(prevErrs + 1);
        expect(errors.at(-1)).toBeInstanceOf(CommandError);
        expect(failed.length).toBe(prevFailed);
        expect(dProbeErr.lockLost).toBeUndefined();
        probeQueue.close();
      } finally {
        legacyConn.close();
        oldQueue.close();
      }

      // 6. Same-jobId redelivery in one tick: stale old token MUST NOT kill healthy redelivery
      const qDup = uniqueQueue('lock-dup');
      const dupQueue = new Queue(qDup, { connection: conn });
      await dupQueue.add('dup', {});
      const [dupOld] = await pullActive(conn, qDup, 1, 'owner-dup-1');
      await dupQueue.moveJobToWait(dupOld.id, dupOld.token);
      const [dupNew] = await pullActive(conn, qDup, 1, 'owner-dup-2');
      expect(dupNew.id).toBe(dupOld.id);
      expect(dupNew.token).not.toBe(dupOld.token);

      const dDupOld: ActiveDelivery = {
        id: dupOld.id,
        token: dupOld.token,
        cancelled: false,
        handledExternally: false,
      };
      const dDupNew: ActiveDelivery = {
        id: dupNew.id,
        token: dupNew.token,
        cancelled: false,
        handledExternally: false,
      };
      active.add(dDupOld);
      active.add(dDupNew);
      const dupFailed: string[][] = [];
      const dupRenewed: string[][] = [];
      await renewDeliveryChunk(
        [dDupOld, dDupNew],
        active,
        (cmd) => conn.call(cmd),
        () => false,
        (e) => errors.push(e),
        (ids) => dupFailed.push(ids),
        (ids) => dupRenewed.push(ids)
      );
      expect(dDupOld.lockLost).toBe(true);
      expect(dDupNew.lockLost).toBeFalsy();
      expect(dupFailed).toEqual([[dupOld.id]]);
      expect(dupRenewed).toEqual([[dupNew.id]]);
      dupQueue.close();
    } finally {
      proxyConn.close();
      queue.close();
      conn.close();
      await proxy.close();
    }
  });

  test('live Worker emits lockRenewalFailed when broker revokes its active lease', async () => {
    const brokerPort = await getSharedBrokerPort();
    const qName = uniqueQueue('worker-lock-lost');
    const queue = new Queue(qName, { host: '127.0.0.1', port: brokerPort });
    let releaseJob!: () => void;
    const hold = new Promise<void>((r) => (releaseJob = r));
    let activeId = '';
    let activeToken = '';
    const lockFailedEvents: string[][] = [];

    const worker = new Worker(
      qName,
      async (job) => {
        activeId = job.id;
        activeToken = job.token ?? '';
        await hold;
        return 'late';
      },
      {
        host: '127.0.0.1',
        port: brokerPort,
        concurrency: 1,
        heartbeatIntervalS: 0.025,
        pollTimeoutMs: 50,
      }
    );
    worker.on('error', () => {});
    worker.on('lockRenewalFailed', (ids) => lockFailedEvents.push(ids));

    try {
      await worker.waitUntilReady();
      const pushed = await queue.add('hold-me', {});
      await waitUntil(() => activeId === pushed.id);
      // Revoke the worker's lease on the real broker via an out-of-band queue call.
      await queue.moveJobToWait(pushed.id, activeToken);
      await waitUntil(() => lockFailedEvents.length >= 1);
      await sleep(70);
      expect(lockFailedEvents).toEqual([[pushed.id]]);
      releaseJob();
      await worker.close(false);
    } finally {
      releaseJob();
      await worker.close(true);
      queue.close();
    }
  });

  test('legacy Worker exposes id and emits paused, resumed, and closing', async () => {
    const worker = new Worker('legacy-lc', async () => 'ok', { autorun: false });
    expect(worker.id).toBe(worker.workerId);
    const events: string[] = [];
    worker.on('paused', () => events.push('paused'));
    worker.on('resumed', () => events.push('resumed'));
    worker.on('closing', (msg) => events.push(`closing:${msg}`));

    worker.pause();
    worker.pause();
    worker.resume();
    worker.resume();
    await worker.close(true);
    expect(events).toEqual(['paused', 'resumed', 'closing:closing queue']);
  });
});

import { describe, expect, test } from 'bun:test';
import { AckBatcher } from '../src/ack-batcher.js';
import { Connection } from '../src/connection.js';
import { CommandError } from '../src/errors.js';
import type { Job } from '../src/job.js';
import { Queue } from '../src/queue.js';
import { Worker } from '../src/worker.js';
import { getSharedBrokerPort, startRealTcpProxy, uniqueQueue } from './real-tcp-proxy.js';

const sleep = (ms: number) => new Promise<void>((r) => setTimeout(r, ms));

async function waitUntil(check: () => boolean, timeoutMs = 4000): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (!check()) {
    if (Date.now() >= deadline) throw new Error('waitUntil timed out');
    await sleep(15);
  }
}

async function pullBatch(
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

describe('W3-1: AckBatcher and Worker result/fallback/in-flight hardening', () => {
  test('ACKB omits results on void, preserves null, splits mixed, falls back on CommandError', async () => {
    const brokerPort = await getSharedBrokerPort();
    const proxy = await startRealTcpProxy({ upstreamPort: brokerPort });
    const qName = uniqueQueue('ackb-split');
    const conn = new Connection({ host: '127.0.0.1', port: proxy.port });
    const queue = new Queue(qName, { host: '127.0.0.1', port: brokerPort });

    try {
      await queue.addBulk([
        { name: 'u1', data: {} },
        { name: 'u2', data: {} },
        { name: 'n1', data: {} },
        { name: 'u3', data: {} },
        { name: 'v1', data: {} },
      ]);
      const [u1, u2, n1, u3, v1] = await pullBatch(conn, qName, 5, 'ackb-owner');

      const b = new AckBatcher(conn, 10, 50);
      const ok: boolean[] = [];
      const add = (item: { id: string; token: string }, res: unknown) =>
        b.add({
          id: item.id,
          token: item.token,
          result: res,
          onSettled: (e, a) => ok.push(!e && a === true),
        });

      const mark1 = proxy.commands.length;
      add(u1, undefined);
      add(u2, undefined);
      await b.flush();
      const firstAckb = proxy.commands.slice(mark1).find((c) => c.cmd === 'ACKB')?.payload;
      expect(firstAckb).toMatchObject({
        cmd: 'ACKB',
        ids: [u1.id, u2.id],
        tokens: [u1.token, u2.token],
      });
      expect(firstAckb && 'results' in firstAckb).toBe(false);

      const mark2 = proxy.commands.length;
      add(n1, null);
      add(u3, undefined);
      add(v1, { ok: 1 });
      await b.flush();
      const mixedAckbs = proxy.commands
        .slice(mark2)
        .filter((c) => c.cmd === 'ACKB')
        .map((c) => c.payload);
      expect(mixedAckbs).toHaveLength(2);
      expect(mixedAckbs.find((c) => 'results' in c)?.results).toEqual([null, { ok: 1 }]);
      expect(mixedAckbs.find((c) => !('results' in c))?.ids).toEqual([u3.id]);
      expect(ok.every(Boolean)).toBe(true);
      expect(await queue.getResult(n1.id)).toBeNull();
      expect(await queue.getResult<{ ok: number }>(v1.id)).toEqual({ ok: 1 });

      // Real broker CommandError fallback: revoke s's lease and re-claim it under another owner
      // so ACKB rejects with a real lease-conflict CommandError and individual ACK settles g1 & g2.
      const fbQName = uniqueQueue('ackb-fb');
      const fbQueue = new Queue(fbQName, { host: '127.0.0.1', port: brokerPort });
      const thiefConn = new Connection({ host: '127.0.0.1', port: brokerPort });
      try {
        await fbQueue.addBulk([
          { name: 'g1', data: {} },
          { name: 's', data: {} },
          { name: 'g2', data: {} },
        ]);
        const [g1, s, g2] = await pullBatch(conn, fbQName, 3, 'fb-owner');
        await fbQueue.moveJobToWait(s.id, s.token);
        const [stolen] = await pullBatch(thiefConn, fbQName, 1, 'thief-owner');
        expect(stolen.id).toBe(s.id);

        const fbB = new AckBatcher(conn, 10, 50);
        const out: Record<string, [unknown, boolean | undefined]> = {};
        const items: ReadonlyArray<[string, { id: string; token: string }, unknown]> = [
          ['g1', g1, null],
          ['s', s, 1],
          ['g2', g2, 'ok'],
        ];
        for (const [label, entry, result] of items) {
          fbB.add({
            id: entry.id,
            token: entry.token,
            result,
            onSettled: (e, a) => (out[label] = [e, a]),
          });
        }
        await fbB.flush();
        expect(out.g1).toEqual([undefined, true]);
        expect(out.g2).toEqual([undefined, true]);
        expect(out.s[0]).toBeInstanceOf(CommandError);
        expect(out.s[1]).toBeUndefined();
        expect(await fbQueue.getJobState(g1.id)).toBe('completed');
        expect(await fbQueue.getJobState(g2.id)).toBe('completed');

        await thiefConn.call({ cmd: 'ACK', id: stolen.id, token: stolen.token });
      } finally {
        thiefConn.close();
        fbQueue.close();
      }
    } finally {
      queue.close();
      conn.close();
      await proxy.close();
    }
  });

  test('flushAll waits for in-flight ACKB and single ACK preserves null while omitting undefined', async () => {
    const brokerPort = await getSharedBrokerPort();
    let delayAckbMs = 70;
    const proxy = await startRealTcpProxy({
      upstreamPort: brokerPort,
      onRequest: (cmd) =>
        cmd === 'ACKB' && delayAckbMs > 0 ? { delayMs: delayAckbMs } : 'forward',
    });
    const qInFlight = uniqueQueue('ackb-inflight');
    const qSingle = uniqueQueue('ack-single');
    const conn = new Connection({ host: '127.0.0.1', port: proxy.port });
    const queue = new Queue(qInFlight, { host: '127.0.0.1', port: brokerPort });
    const singleQueue = new Queue<{ kind: string }>(qSingle, {
      host: '127.0.0.1',
      port: brokerPort,
    });

    try {
      await queue.add('j1', {});
      const [j1] = await pullBatch(conn, qInFlight, 1, 'inflight-owner');
      const b = new AckBatcher(conn, 1, 50);
      let flags = 0;
      b.add({ id: j1.id, token: j1.token, result: 1, onSettled: () => (flags |= 1) });
      const waitP = b.flushAll().then(() => (flags |= 2));
      await sleep(15);
      expect(flags).toBe(0);
      await waitP;
      expect(flags).toBe(3);
      expect(await queue.getJobState(j1.id)).toBe('completed');

      delayAckbMs = 0;
      const jn = await singleQueue.add('null-job', { kind: 'null' });
      const jv = await singleQueue.add('void-job', { kind: 'void' });
      let completedCount = 0;
      const w = new Worker<{ kind: string }, unknown>(
        qSingle,
        async (j) => (j.data.kind === 'null' ? null : undefined),
        {
          host: '127.0.0.1',
          port: proxy.port,
          autorun: false,
          heartbeatIntervalS: 0,
          pollTimeoutMs: 50,
        }
      );
      w.on('completed', () => (completedCount += 1));
      try {
        w.run();
        await w.waitUntilReady();
        await waitUntil(() => completedCount === 2);
        await w.close(false);
      } finally {
        await w.close(true);
      }
      const acks = proxy.commands.filter((c) => c.cmd === 'ACK').map((c) => c.payload);
      expect(acks.find((c) => c.id === jn.id)?.result).toBeNull();
      const v = acks.find((c) => c.id === jv.id);
      expect(v).toMatchObject({ cmd: 'ACK', id: jv.id });
      expect(v && 'result' in v).toBe(false);
    } finally {
      singleQueue.close();
      queue.close();
      conn.close();
      await proxy.close();
    }
  });
});

describe('W3-2: Worker isolation, external transitions, registration, force close, redelivery', () => {
  test('throwing listener never sends FAIL; external transitions suppress ACK', async () => {
    const brokerPort = await getSharedBrokerPort();
    const proxy = await startRealTcpProxy({ upstreamPort: brokerPort });
    const qIso = uniqueQueue('iso');
    const qExt = uniqueQueue('ext');
    const isoQueue = new Queue(qIso, { host: '127.0.0.1', port: brokerPort });
    const extQueue = new Queue<{ kind: string }>(qExt, { host: '127.0.0.1', port: brokerPort });

    try {
      const iso1 = await isoQueue.add('iso-1', {});
      const iso2 = await isoQueue.add('iso-2', {});
      const w1 = new Worker(qIso, async () => 'done', {
        host: '127.0.0.1',
        port: proxy.port,
        autorun: false,
        concurrency: 1,
        heartbeatIntervalS: 0,
        pollTimeoutMs: 50,
      });
      w1.on('error', () => {});
      w1.on('completed', () => {
        throw new Error('boom');
      });
      const mark1 = proxy.commands.length;
      try {
        w1.run();
        await w1.waitUntilReady();
        await waitUntil(
          () => proxy.commands.slice(mark1).filter((c) => c.cmd === 'ACK').length === 2
        );
        await w1.close(false);
      } finally {
        await w1.close(true);
      }
      const s1 = proxy.commands.slice(mark1);
      expect(s1.filter((c) => c.cmd === 'ACK')).toHaveLength(2);
      expect(s1.filter((c) => c.cmd === 'FAIL')).toHaveLength(0);
      expect(await isoQueue.getJobState(iso1.id)).toBe('completed');
      expect(await isoQueue.getJobState(iso2.id)).toBe('completed');

      const d1 = await extQueue.add('delay-me', { kind: 'delay' });
      const wJob = await extQueue.add('wait-children', { kind: 'wait' });
      let handled = 0;
      const extFn = async (j: Job<{ kind: string }>) => {
        if (j.data.kind === 'delay') await j.moveToDelayed(5000);
        else await j.moveToWaitingChildren();
        handled += 1;
      };
      const mark2 = proxy.commands.length;
      const w2 = new Worker(qExt, extFn, {
        host: '127.0.0.1',
        port: proxy.port,
        autorun: false,
        concurrency: 2,
        heartbeatIntervalS: 0,
        pollTimeoutMs: 50,
      });
      try {
        w2.run();
        await w2.waitUntilReady();
        await waitUntil(() => handled === 2);
        await w2.close(false);
      } finally {
        await w2.close(true);
      }
      const s2 = proxy.commands.slice(mark2);
      expect(s2.some((c) => c.cmd === 'MoveToDelayed' && c.payload.id === d1.id)).toBe(true);
      expect(s2.some((c) => c.cmd === 'MoveToWaitingChildren' && c.payload.id === wJob.id)).toBe(
        true
      );
      expect(s2.filter((c) => c.cmd === 'ACK')).toHaveLength(0);
      expect(await extQueue.getJobState(d1.id)).toBe('delayed');
      expect(await extQueue.getJobState(wJob.id)).toBe('waiting-children');
    } finally {
      extQueue.close();
      isoQueue.close();
      await proxy.close();
    }
  });

  test('register retry, canonical UnrecoverableError, ready leak guard, force close, redelivery', async () => {
    const brokerPort = await getSharedBrokerPort();

    // 1. RegisterWorker drops once -> retries -> ready fires once; canonical UnrecoverableError skips retries
    let regAttempts = 0;
    const regProxy = await startRealTcpProxy({
      upstreamPort: brokerPort,
      onRequest: (cmd) => {
        if (cmd === 'RegisterWorker' && ++regAttempts === 1) return 'drop';
        return 'forward';
      },
    });
    const qReg = uniqueQueue('reg');
    const regQueue = new Queue(qReg, { host: '127.0.0.1', port: brokerPort });
    let readyCount = 0;
    let failedEvent = false;
    const failUnrec = async () => {
      const e = new Error('canonical');
      e.name = 'UnrecoverableError';
      throw e;
    };
    const w = new Worker(qReg, failUnrec, {
      host: '127.0.0.1',
      port: regProxy.port,
      autorun: false,
      heartbeatIntervalS: 0,
      pollTimeoutMs: 50,
    });
    w.on('error', () => {});
    w.on('ready', () => (readyCount += 1));
    w.on('failed', () => (failedEvent = true));
    try {
      const u1 = await regQueue.add('unrec', {}, { attempts: 3 });
      w.run();
      await w.waitUntilReady();
      await waitUntil(() => failedEvent);
      await w.close(false);
      expect(regAttempts).toBeGreaterThanOrEqual(2);
      expect(readyCount).toBe(1);
      expect(regProxy.commands.find((c) => c.cmd === 'FAIL')?.payload.unrecoverable).toBe(true);
      expect(await regQueue.getJobState(u1.id)).toBe('failed');
      const before = w.listenerCount('ready');
      let replayed = 0;
      w.on('ready', () => (replayed += 1));
      expect([replayed, w.listenerCount('ready')]).toEqual([1, before]);
    } finally {
      await w.close(true);
      regQueue.close();
      await regProxy.close();
    }

    // 2. Force close interrupts a real 30s long-poll PULLB immediately
    const forceProxy = await startRealTcpProxy({ upstreamPort: brokerPort });
    const qForce = uniqueQueue('force');
    const wf = new Worker(qForce, async () => 'ok', {
      host: '127.0.0.1',
      port: forceProxy.port,
      autorun: false,
      heartbeatIntervalS: 0,
      pollTimeoutMs: 30_000,
    });
    wf.on('error', () => {});
    try {
      wf.run();
      await wf.waitUntilReady();
      await waitUntil(() => forceProxy.commands.some((c) => c.cmd === 'PULLB'));
      const t0 = performance.now();
      await Promise.all([wf.close(false), wf.close(true)]);
      expect(performance.now() - t0).toBeLessThan(500);
    } finally {
      await wf.close(true);
      await forceProxy.close();
    }

    // 3. Same-job redelivery: finishing delivery 1 must NOT stop heartbeats for delivery 2's token
    const rdProxy = await startRealTcpProxy({ upstreamPort: brokerPort });
    const qRd = uniqueQueue('rd');
    const rdQueue = new Queue(qRd, { host: '127.0.0.1', port: brokerPort });
    const fins: Array<() => void> = [];
    const tokensSeen: string[] = [];
    const rdProc = async (job: Job) => {
      if (job.token) tokensSeen.push(job.token);
      await new Promise<void>((r) => fins.push(r));
      return 'ok';
    };
    const wr = new Worker(qRd, rdProc, {
      host: '127.0.0.1',
      port: rdProxy.port,
      autorun: false,
      concurrency: 2,
      heartbeatIntervalS: 0.025,
      pollTimeoutMs: 50,
    });
    wr.on('error', () => {});
    try {
      const sameJob = await rdQueue.add('same', {});
      wr.run();
      await wr.waitUntilReady();
      await waitUntil(() => fins.length === 1);
      // Force broker redelivery of the exact same job while delivery 1 is still active.
      await rdQueue.moveJobToWait(sameJob.id, tokensSeen[0]);
      await waitUntil(() => fins.length === 2);
      expect(tokensSeen).toHaveLength(2);
      expect(tokensSeen[1]).not.toBe(tokensSeen[0]);

      // Finish delivery 1 (its stale ACK is rejected/ignored) and confirm delivery 2 keeps heartbeating.
      fins[0]();
      await sleep(30);
      const hbMark = rdProxy.commands.length;
      await waitUntil(() =>
        rdProxy.commands
          .slice(hbMark)
          .some(
            (c) =>
              c.cmd === 'JobHeartbeatB' &&
              JSON.stringify(c.payload.tokens) === JSON.stringify([tokensSeen[1]])
          )
      );
      fins[1]();
      await wr.close(false);
      expect(await rdQueue.getJobState(sameJob.id)).toBe('completed');
    } finally {
      for (const fin of fins) fin();
      await wr.close(true);
      rdQueue.close();
      await rdProxy.close();
    }
  });
});

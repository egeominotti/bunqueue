/**
 * Issue #223 & BullMQ Parity Block 1:
 * - JobHeartbeatB optional stale?: string[] envelope
 * - Worker lockRenewalFailed (once per lost delivery, race-safe, never on transient errors)
 * - Worker locksRenewed, paused, resumed, closing, id, lockRenewTime
 * - SandboxedWorker & Bunqueue forwarding
 */
import { afterEach, describe, expect, test } from 'bun:test';
import { EventEmitter } from 'node:events';
import { mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { QueueManager } from '../src/application/queueManager';
import { Bunqueue, SandboxedWorker, TcpConnectionPool, Worker } from '../src/client';
import { getSharedManager } from '../src/client/manager';
import { sendHeartbeat, type HeartbeatDeps } from '../src/client/worker/workerHeartbeat';
import { jobId } from '../src/domain/types/job';
import { createTcpServer } from '../src/infrastructure/server/tcp';
import { RealTcpFaultProxy } from './support/real-tcp-fault-proxy';
import {
  type CoreE2eHarness,
  FAST_STALL_SWEEP,
  MODES,
  closeHarness,
  startHarness,
  waitForState,
  waitUntil,
} from './docs-guide-support';
import { RealQueue } from './model-based/queue-model-harness';

async function revokeTcpLease(
  connection: { host: string; port: number },
  id: string,
  token: string
): Promise<void> {
  const pool = new TcpConnectionPool({ host: connection.host, port: connection.port, poolSize: 1 });
  try {
    const res = await pool.send({ cmd: 'MoveToWait', id, token });
    expect(res.ok).toBe(true);
  } finally {
    pool.close();
  }
}

let harness: CoreE2eHarness | null = null;
const tempDirs: string[] = [];

afterEach(async () => {
  await closeHarness(harness);
  harness = null;
  for (const dir of tempDirs.splice(0)) {
    rmSync(dir, { recursive: true, force: true });
  }
});

describe('JobHeartbeatB wire envelope stale reporting (#223)', () => {
  test('omits stale when all IDs renew and reports exact rejected IDs on partial/full loss', async () => {
    const real = await RealQueue.create(`hb-stale-${crypto.randomUUID()}`);
    try {
      const p1 = await real.send({ cmd: 'PUSH', data: { n: 1 }, durable: true, queue: real.queue });
      const p2 = await real.send({ cmd: 'PUSH', data: { n: 2 }, durable: true, queue: real.queue });
      const pull1 = await real.send({
        cmd: 'PULL',
        lockTtl: 60_000,
        owner: 'w-hb-1',
        queue: real.queue,
        timeout: 0,
      });
      const pull2 = await real.send({
        cmd: 'PULL',
        lockTtl: 60_000,
        owner: 'w-hb-1',
        queue: real.queue,
        timeout: 0,
      });
      const id1 = String((pull1.job as { id: string }).id);
      const id2 = String((pull2.job as { id: string }).id);
      const tok1 = String(pull1.token);
      const tok2 = String(pull2.token);

      expect([id1, id2].sort()).toEqual([String(p1.id), String(p2.id)].sort());

      // All valid -> stale omitted (wire-identical to pre-#223)
      const allOk = await real.send({
        cmd: 'JobHeartbeatB',
        ids: [id1, id2],
        tokens: [tok1, tok2],
      });
      expect(allOk.ok).toBe(true);
      expect(allOk.data).toEqual({ ok: true, count: 2 });

      // Partial loss (wrong token for id2) -> count: 1, stale: [id2]
      const partial = await real.send({
        cmd: 'JobHeartbeatB',
        ids: [id1, id2],
        tokens: [tok1, 'wrong-token'],
      });
      expect(partial.ok).toBe(true);
      expect(partial.data).toEqual({ ok: true, count: 1, stale: [id2] });

      // Empty token on locked job -> stale (consistent with PostgreSQL)
      const emptyTok = await real.send({
        cmd: 'JobHeartbeatB',
        ids: [id1, id2],
        tokens: [tok1, ''],
      });
      expect(emptyTok.ok).toBe(true);
      expect(emptyTok.data).toEqual({ ok: true, count: 1, stale: [id2] });

      // Full loss -> count: 0, stale: [id1, id2]
      const allStale = await real.send({
        cmd: 'JobHeartbeatB',
        ids: [id1, id2],
        tokens: ['bad-1', 'bad-2'],
      });
      expect(allStale.ok).toBe(true);
      expect(allStale.data).toEqual({ ok: true, count: 0, stale: [id1, id2] });
    } finally {
      await real.dispose();
    }
  });
});

describe('WorkerHeartbeat delivery-fenced lockRenewalFailed semantics (#223)', () => {
  test('emits lockRenewalFailed once per delivery, ignores completed-race and transient errors, and falls back when older broker omits stale', async () => {
    const emitter = new EventEmitter();
    const failedEvents: string[][] = [];
    const renewedEvents: Array<{ count: number; jobIds: string[] }> = [];
    const errors: Error[] = [];
    emitter.on('lockRenewalFailed', (ids: string[]) => failedEvents.push(ids));
    emitter.on('locksRenewed', (data: { count: number; jobIds: string[] }) =>
      renewedEvents.push(data)
    );
    emitter.on('error', (err: Error) => errors.push(err));

    const qm = new QueueManager();
    const server = createTcpServer(qm, { hostname: '127.0.0.1', port: 0 });
    let phase:
      | 'race'
      | 'drop'
      | 'legacy-strip'
      | 'transient-single'
      | 'transient-batch'
      | 'transient-probe' = 'race';
    let transientMsg = '';
    const commandsSeen: string[] = [];
    const stripStaleReqIds = new Set<unknown>();
    let onRaceInFlight: (() => void) | null = null;

    const proxy = new RealTcpFaultProxy({
      upstreamPort: server.server.port,
      onRequest(cmd, payload) {
        if (phase === 'legacy-strip') commandsSeen.push(cmd);
        if (phase === 'race' && cmd === 'JobHeartbeat') {
          onRaceInFlight?.();
          return 'forward';
        }
        if (phase === 'drop' && cmd === 'JobHeartbeat') {
          return 'drop';
        }
        if (phase === 'legacy-strip' && cmd === 'JobHeartbeatB') {
          stripStaleReqIds.add(payload.reqId);
          return 'forward';
        }
        if (phase === 'transient-single' && cmd === 'JobHeartbeat') {
          return { reply: { ok: false, error: transientMsg } };
        }
        if (phase === 'transient-batch' && cmd === 'JobHeartbeatB') {
          return { reply: { ok: false, error: transientMsg } };
        }
        if (phase === 'transient-probe') {
          if (cmd === 'JobHeartbeatB') {
            stripStaleReqIds.add(payload.reqId);
            return 'forward';
          }
          if (cmd === 'JobHeartbeat') {
            return { reply: { ok: false, error: transientMsg } };
          }
        }
        return 'forward';
      },
      onResponse(payload) {
        if (
          stripStaleReqIds.delete(payload.reqId) &&
          payload.ok === true &&
          payload.data &&
          typeof payload.data === 'object'
        ) {
          // Simulate an older broker protocol version that omits `stale` on JobHeartbeatB.
          const data = payload.data as Record<string, unknown>;
          return {
            reply: {
              ok: true,
              reqId: payload.reqId,
              data: { ok: true, count: data.count },
            },
          };
        }
        return 'forward';
      },
    });
    const pool = new TcpConnectionPool({
      host: '127.0.0.1',
      port: proxy.port,
      poolSize: 1,
      pingInterval: 0,
      autoReconnect: true,
      reconnectDelay: 20,
      maxReconnectDelay: 40,
    });
    const noReconnectPool = new TcpConnectionPool({
      host: '127.0.0.1',
      port: proxy.port,
      poolSize: 1,
      pingInterval: 0,
      autoReconnect: false,
    });

    try {
      await pool.connect();
      await noReconnectPool.connect();

      // 1. Race: delivery finishes locally while single-job heartbeat is in flight -> NO emission
      await qm.push('hb-unit-q', { data: { kind: 'race' } });
      const racePulled = await qm.pullWithLock('hb-unit-q', 'w1', 0, 30_000);
      const raceId = String(racePulled.job!.id);
      const raceTok = racePulled.token!;
      qm.removeLock(racePulled.job!.id); // Real broker will reject renewal with definitive lease loss
      const pulled = new Set([raceId]);
      const tokens = new Map([[raceId, raceTok]]);
      phase = 'race';
      onRaceInFlight = () => {
        pulled.delete(raceId);
        tokens.delete(raceId);
      };
      await sendHeartbeat({
        pulledJobIds: pulled,
        jobTokens: tokens,
        tcp: pool,
        useLocks: true,
        emitter,
      } as HeartbeatDeps);
      onRaceInFlight = null;
      expect(failedEvents).toEqual([]);
      expect(errors).toEqual([]);

      // 2. Transient transport error -> emits error(context:'heartbeat'), NEVER lockRenewalFailed
      await qm.push('hb-unit-q', { data: { kind: 'net' } });
      const netPulled = await qm.pullWithLock('hb-unit-q', 'w1', 0, 30_000);
      const netId = String(netPulled.job!.id);
      phase = 'drop';
      await sendHeartbeat({
        pulledJobIds: new Set([netId]),
        jobTokens: new Map([[netId, netPulled.token!]]),
        tcp: noReconnectPool,
        useLocks: true,
        emitter,
      } as HeartbeatDeps);
      expect(failedEvents).toEqual([]);
      expect(errors.length).toBe(1);
      expect((errors[0] as Error & { context?: string }).context).toBe('heartbeat');

      // 3. Older broker omits `stale` on JobHeartbeatB when count < ids.length -> fallback per-id probe
      await qm.push('hb-unit-q', { data: { kind: 'ok' } });
      await qm.push('hb-unit-q', { data: { kind: 'lost' } });
      const okPulled = await qm.pullWithLock('hb-unit-q', 'w1', 0, 30_000);
      const lostPulled = await qm.pullWithLock('hb-unit-q', 'w1', 0, 30_000);
      const okId = String(okPulled.job!.id);
      const lostId = String(lostPulled.job!.id);
      qm.removeLock(lostPulled.job!.id);
      phase = 'legacy-strip';
      await sendHeartbeat({
        pulledJobIds: new Set([okId, lostId]),
        jobTokens: new Map([
          [okId, okPulled.token!],
          [lostId, lostPulled.token!],
        ]),
        tcp: pool,
        useLocks: true,
        emitter,
      } as HeartbeatDeps);
      expect(commandsSeen).toEqual(['JobHeartbeatB', 'JobHeartbeat', 'JobHeartbeat']);
      expect(failedEvents).toEqual([[lostId]]);
      expect(renewedEvents).toEqual([{ count: 1, jobIds: [okId] }]);
      expect(errors.length).toBe(1); // no spurious error added for lock loss

      // 4. Transient broker/PG { ok: false } errors on single, batch, and probe MUST NOT emit lockRenewalFailed
      for (const msg of [
        'Internal server error',
        'PostgreSQL operation queue is saturated',
        'Unauthorized',
      ]) {
        transientMsg = msg;
        const prevErrCount = errors.length;
        const prevFailCount = failedEvents.length;

        // Single JobHeartbeat transient broker refusal
        phase = 'transient-single';
        await sendHeartbeat({
          pulledJobIds: new Set([okId]),
          jobTokens: new Map([[okId, okPulled.token!]]),
          tcp: pool,
          useLocks: true,
          emitter,
        } as HeartbeatDeps);
        expect(failedEvents.length).toBe(prevFailCount);
        expect(errors.length).toBe(prevErrCount + 1);
        expect((errors.at(-1) as Error & { context?: string }).context).toBe('heartbeat');

        // Batch JobHeartbeatB transient broker refusal
        phase = 'transient-batch';
        await sendHeartbeat({
          pulledJobIds: new Set([okId, lostId]),
          jobTokens: new Map([
            [okId, okPulled.token!],
            [lostId, lostPulled.token!],
          ]),
          tcp: pool,
          useLocks: true,
          emitter,
        } as HeartbeatDeps);
        expect(failedEvents.length).toBe(prevFailCount);
        expect(errors.length).toBe(prevErrCount + 2);

        // Legacy per-ID probe receiving transient broker error
        phase = 'transient-probe';
        await sendHeartbeat({
          pulledJobIds: new Set([okId, lostId]),
          jobTokens: new Map([
            [okId, okPulled.token!],
            [lostId, lostPulled.token!],
          ]),
          tcp: pool,
          useLocks: true,
          emitter,
        } as HeartbeatDeps);
        expect(failedEvents.length).toBe(prevFailCount);
        expect(errors.length).toBe(prevErrCount + 3);
      }
    } finally {
      noReconnectPool.close();
      pool.close();
      proxy.stop();
      server.stop();
      qm.shutdown();
    }
  });

  test('throwing closing listener does not abort Worker or SandboxedWorker teardown', async () => {
    harness = await startHarness('issue-223-throwing-closing', 'embedded');
    const queue = harness.queue('throwing-closing');
    const workerErrors: Array<Error & { context?: string }> = [];

    const worker = harness.worker(queue.name, async () => true);
    worker.on('error', (err) => workerErrors.push(err as Error & { context?: string }));
    worker.on('closing', () => {
      throw new Error('boom in closing listener');
    });

    await worker.waitUntilReady();
    await worker.close();
    expect(worker.isClosed()).toBe(true);
    expect(worker.isRunning()).toBe(false);
    expect(workerErrors.some((e) => e.message.includes('boom in closing listener'))).toBe(true);

    const dir = mkdtempSync(join(tmpdir(), 'bq-sb-closing-'));
    tempDirs.push(dir);
    const procPath = join(dir, 'proc.ts');
    writeFileSync(procPath, `export default async () => 'ok';\n`);

    const sbErrors: Array<Error & { context?: string }> = [];
    const sb = new SandboxedWorker(queue.name, { processor: procPath, concurrency: 1 });
    harness.addCleanup(() => sb.stop(true));
    sb.on('error', (err) => sbErrors.push(err as Error & { context?: string }));
    sb.on('closing', () => {
      throw new Error('boom in sandboxed closing');
    });

    await sb.start();
    await sb.stop(true);
    expect(sb.isRunning()).toBe(false);
    expect(sb.getStats().total).toBe(0);
    expect(sbErrors.some((e) => e.message.includes('boom in sandboxed closing'))).toBe(true);
  }, 20_000);
});

for (const mode of MODES) {
  describe(`Worker #223 & lifecycle parity [${mode}]`, () => {
    test('emits lockRenewalFailed exactly once on definitive lease loss and locksRenewed on healthy ticks', async () => {
      harness = await startHarness('issue-223-single', mode);
      const queue = harness.queue('single-loss');
      const lockFailed: string[][] = [];
      const locksRenewed: Array<{ count: number; jobIds: string[] }> = [];
      const errors: Error[] = [];
      const releaseJob = Promise.withResolvers<void>();
      const jobActive = Promise.withResolvers<{ id: string; token: string }>();

      const worker = harness.worker(
        queue.name,
        async (job) => {
          jobActive.resolve({ id: job.id, token: job.token ?? '' });
          await releaseJob.promise;
          return 'done';
        },
        {
          heartbeatInterval: 40,
          lockDuration: 30_000,
          useLocks: true,
        }
      );
      worker.on('lockRenewalFailed', (ids) => lockFailed.push(ids));
      worker.on('locksRenewed', (data) => locksRenewed.push(data));
      worker.on('error', (err) => errors.push(err));

      const added = await queue.add('gpu-train', { epoch: 1 }, { durable: true });
      const active = await jobActive.promise;
      expect(active.id).toBe(added.id);

      // Wait for at least one successful lock renewal tick
      await waitUntil(
        () => locksRenewed.some((ev) => ev.count === 1 && ev.jobIds.includes(added.id)),
        'locksRenewed event for active job',
        10_000
      );

      // Force broker-side lock loss while worker is still processing
      if (mode === 'embedded') {
        getSharedManager().removeLock(jobId(added.id));
      } else {
        await revokeTcpLease(harness.connection(), added.id, active.token);
      }

      // Wait for definitive lockRenewalFailed emission
      await waitUntil(
        () => lockFailed.length >= 1,
        'lockRenewalFailed event after lease loss',
        10_000
      );

      // Allow multiple additional heartbeat ticks to confirm at-most-once per delivery
      await Bun.sleep(160);
      expect(lockFailed).toEqual([[added.id]]);
      expect(errors).toEqual([]);

      releaseJob.resolve();
      await worker.close(true);
    }, 30_000);

    test('multi-job batch emits lockRenewalFailed only for lost job and locksRenewed for healthy sibling', async () => {
      harness = await startHarness('issue-223-batch', mode);
      const queue = harness.queue('batch-loss');
      const lockFailed: string[][] = [];
      const locksRenewed: Array<{ count: number; jobIds: string[] }> = [];
      const errors: Error[] = [];
      const activeTokens = new Map<string, string>();
      const releaseAll = Promise.withResolvers<void>();

      const worker = harness.worker(
        queue.name,
        async (job) => {
          activeTokens.set(job.id, job.token ?? '');
          await releaseAll.promise;
          return 'ok';
        },
        {
          concurrency: 2,
          heartbeatInterval: 40,
          lockDuration: 30_000,
          useLocks: true,
        }
      );
      worker.on('lockRenewalFailed', (ids) => lockFailed.push(ids));
      worker.on('locksRenewed', (data) => locksRenewed.push(data));
      worker.on('error', (err) => errors.push(err));

      const j1 = await queue.add('job-1', { idx: 1 }, { durable: true });
      const j2 = await queue.add('job-2', { idx: 2 }, { durable: true });
      await waitUntil(() => activeTokens.size === 2, 'both jobs active', 10_000);

      // Wait for a batch renewal of both jobs
      await waitUntil(
        () => locksRenewed.some((ev) => ev.count === 2),
        'locksRenewed for both jobs',
        10_000
      );

      // Lose only j2's lease on broker
      if (mode === 'embedded') {
        getSharedManager().removeLock(jobId(j2.id));
      } else {
        await revokeTcpLease(harness.connection(), j2.id, activeTokens.get(j2.id) ?? '');
      }

      await waitUntil(() => lockFailed.length >= 1, 'lockRenewalFailed for j2', 10_000);
      const countAfterLoss = locksRenewed.length;
      await waitUntil(
        () =>
          locksRenewed
            .slice(countAfterLoss)
            .some((ev) => ev.count === 1 && ev.jobIds.includes(j1.id)),
        'sibling j1 continues renewing',
        10_000
      );

      await Bun.sleep(120);
      expect(lockFailed).toEqual([[j2.id]]);
      expect(errors).toEqual([]);

      releaseAll.resolve();
      await worker.close(true);
    }, 30_000);

    test('exposes worker.id, lockRenewTime alias, and emits paused, resumed, closing', async () => {
      harness = await startHarness('issue-223-lifecycle', mode);
      const queue = harness.queue('lifecycle-events');
      const events: string[] = [];

      const worker = harness.worker(queue.name, async () => true, {
        lockRenewTime: 250,
      });
      expect(typeof worker.id).toBe('string');
      expect(worker.id.length).toBeGreaterThan(0);
      expect(worker.opts.heartbeatInterval).toBe(250);

      worker.on('paused', () => events.push('paused'));
      worker.on('resumed', () => events.push('resumed'));
      worker.on('closing', (msg) => events.push(`closing:${msg}`));
      worker.on('closed', () => events.push('closed'));

      await worker.waitUntilReady();

      // pause() stays synchronous
      worker.pause();
      expect(worker.isPaused()).toBe(true);
      expect(events).toEqual(['paused']);

      // Idempotent pause does not double-emit
      worker.pause();
      expect(events).toEqual(['paused']);

      worker.resume();
      expect(worker.isPaused()).toBe(false);
      expect(events).toEqual(['paused', 'resumed']);

      await worker.close();
      expect(events).toEqual(['paused', 'resumed', 'closing:closing queue', 'closed']);

      // heartbeatInterval takes precedence over lockRenewTime when both are set
      const worker2 = harness.worker(queue.name, async () => true, {
        autorun: false,
        heartbeatInterval: 150,
        lockRenewTime: 500,
      });
      expect(worker2.opts.heartbeatInterval).toBe(150);
    }, 20_000);

    test('Bunqueue forwards lockRenewalFailed, locksRenewed, paused, resumed, closing, and lockRenewTime', async () => {
      harness = await startHarness('issue-223-bunqueue', mode);
      const queueName = `bq-fwd-${crypto.randomUUID().slice(0, 8)}`;
      const events: string[] = [];
      const lockFailed: string[][] = [];
      const release = Promise.withResolvers<void>();
      const active = Promise.withResolvers<{ id: string; token: string }>();

      const app = new Bunqueue(queueName, {
        ...(mode === 'embedded'
          ? { embedded: true }
          : { embedded: false, connection: harness.connection() }),
        lockRenewTime: 40,
        processor: async (job) => {
          active.resolve({ id: job.id, token: job.token ?? '' });
          await release.promise;
          return 'ok';
        },
      });
      harness.addCleanup(() => app.close(true));

      app.on('paused', () => events.push('paused'));
      app.on('resumed', () => events.push('resumed'));
      app.on('closing', (msg) => events.push(`closing:${msg}`));
      app.on('lockRenewalFailed', (ids) => lockFailed.push(ids));

      const job = await app.add('task', { x: 1 }, { durable: true });
      const activeInfo = await active.promise;

      if (mode === 'embedded') {
        getSharedManager().removeLock(jobId(job.id));
      } else {
        await revokeTcpLease(harness.connection(), job.id, activeInfo.token);
      }

      await waitUntil(() => lockFailed.length >= 1, 'Bunqueue lockRenewalFailed', 10_000);
      expect(lockFailed).toEqual([[job.id]]);

      app.pause();
      app.resume();
      release.resolve();
      await app.close(true);
      expect(events).toEqual(['paused', 'resumed', 'closing:closing queue']);
    }, 30_000);
  });
}

describe('SandboxedWorker #223 parity [embedded]', () => {
  test('emits lockRenewalFailed once and locksRenewed on healthy tick, plus id and closing', async () => {
    harness = await startHarness('issue-223-sandboxed', 'embedded');
    const queue = harness.queue('sandbox-loss');
    const dir = mkdtempSync(join(tmpdir(), 'bq-sb-223-'));
    tempDirs.push(dir);
    const procPath = join(dir, 'proc.ts');
    writeFileSync(
      procPath,
      `export default async () => { await Bun.sleep(4000); return 'ok'; };\n`
    );

    const lockFailed: string[][] = [];
    const locksRenewed: Array<{ count: number; jobIds: string[] }> = [];
    const events: string[] = [];

    const sb = new SandboxedWorker(queue.name, {
      processor: procPath,
      concurrency: 1,
      heartbeatInterval: 40,
      timeout: 10_000,
    });
    harness.addCleanup(() => sb.stop(true));

    expect(typeof sb.id).toBe('string');
    expect(sb.id.length).toBeGreaterThan(0);

    sb.on('lockRenewalFailed', (ids) => lockFailed.push(ids));
    sb.on('locksRenewed', (data) => locksRenewed.push(data));
    sb.on('closing', (msg) => events.push(`closing:${msg}`));

    await sb.start();
    const job = await queue.add('sb-job', {}, { durable: true });
    await waitForState(queue, job.id, 'active', 10_000);

    await waitUntil(
      () => locksRenewed.some((ev) => ev.jobIds.includes(job.id)),
      'SandboxedWorker locksRenewed',
      10_000
    );

    getSharedManager().removeLock(jobId(job.id));

    await waitUntil(() => lockFailed.length >= 1, 'SandboxedWorker lockRenewalFailed', 10_000);
    await Bun.sleep(120);
    expect(lockFailed).toEqual([[job.id]]);

    await sb.stop(true);
    expect(events).toEqual(['closing:closing queue']);
  }, 30_000);
});

describe('Worker real broker lock-TTL expiry triggers lockRenewalFailed (#223) [tcp]', () => {
  test('emits lockRenewalFailed when broker expires lease before delayed heartbeat arrives', async () => {
    harness = await startHarness('issue-223-real-expiry', 'tcp', FAST_STALL_SWEEP);
    const queue = harness.queue('real-expiry');
    await queue.setStallConfigAsync({
      enabled: true,
      stallInterval: 40,
      maxStalls: 5,
      gracePeriod: 0,
    });

    const lockFailed: string[][] = [];
    const aborted = Promise.withResolvers<string>();
    const job = await queue.add('gpu-1h', { step: 0 }, { durable: true });
    let worker!: Worker;

    worker = new Worker(
      queue.name,
      async (j, ctx) => {
        await new Promise<void>((resolve) => {
          ctx?.signal.addEventListener('abort', () => {
            aborted.resolve(j.id);
            resolve();
          });
        });
        return 'cancelled';
      },
      {
        ...harness.workerOptions({
          lockDuration: 80,
          heartbeatInterval: 240, // deliberately > lockDuration so broker expires lease first
          useLocks: true,
        }),
      }
    );
    harness.addCleanup(() => worker.close(true));

    // Exact Issue #223 user pattern: cancel local GPU job on lockRenewalFailed
    worker.on('lockRenewalFailed', (ids) => {
      lockFailed.push(ids);
      for (const id of ids) worker.cancelJob(id, 'lock lost');
    });

    const abortedId = await aborted.promise;
    expect(abortedId).toBe(job.id);
    expect(lockFailed).toEqual([[job.id]]);

    await worker.close(true);
  }, 30_000);
});

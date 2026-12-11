/**
 * Regression: Worker TCP heartbeat tick-drop idle amplification under slow RTT.
 * Uncovered at t=558.5m of Proxmox Soak v3 under tc netem (120ms +-80ms, 1.5% loss).
 */
import { afterEach, describe, expect, test } from 'bun:test';
import { EventEmitter } from 'node:events';
import type { Socket, TCPSocketListener } from 'bun';
import { decodeMessagePack as unpack, encodeMessagePack as pack } from '../src/shared/msgpack';
import { Worker } from '../src/client/worker';
import { startHeartbeat, type HeartbeatDeps } from '../src/client/worker/workerHeartbeat';
import type { TcpConnection } from '../src/client/worker/types';
import { FrameParser } from '../src/infrastructure/server/protocol';

interface SlowLeaseBrokerOpts {
  readonly leaseTtlMs: number;
  readonly requestDelayMs: number;
  readonly replyDelayMs: number;
}

class SlowLeaseBroker {
  readonly port: number;
  readonly heartbeatTimes: number[] = [];
  leaseExpiredAt: number | null = null;
  private leaseUntil = 0;
  private readonly server: TCPSocketListener<{ parser: FrameParser }>;
  private readonly jobs: Array<{ id: string }> = [];
  private readonly timers = new Set<ReturnType<typeof setTimeout>>();

  constructor(private readonly opts: SlowLeaseBrokerOpts) {
    this.server = Bun.listen<{ parser: FrameParser }>({
      hostname: '127.0.0.1',
      port: 0,
      socket: {
        open: (socket) => {
          socket.data = { parser: new FrameParser() };
        },
        data: (socket, data) => {
          for (const frame of socket.data.parser.addData(new Uint8Array(data))) {
            this.handle(socket, unpack(frame) as Record<string, unknown>);
          }
        },
      },
    });
    this.port = this.server.port;
  }

  offerJob(id: string): void {
    this.jobs.push({ id });
  }

  stop(): void {
    for (const timer of this.timers) clearTimeout(timer);
    this.timers.clear();
    this.server.stop(true);
  }

  private schedule(fn: () => void, ms: number): void {
    const timer = setTimeout(() => {
      this.timers.delete(timer);
      fn();
    }, ms);
    this.timers.add(timer);
  }

  private send(socket: Socket<{ parser: FrameParser }>, payload: Record<string, unknown>): void {
    try {
      socket.write(FrameParser.frame(pack(payload)));
    } catch {
      // Closed during teardown
    }
  }

  private handle(socket: Socket<{ parser: FrameParser }>, payload: Record<string, unknown>): void {
    const cmd = String(payload.cmd);
    const reqId = payload.reqId;
    if (cmd === 'PULL' || cmd === 'PULLB') {
      const job = this.jobs.shift();
      if (!job) {
        const empty = cmd === 'PULL' ? { job: null } : { jobs: [], tokens: [] };
        return this.send(socket, { reqId, ok: true, ...empty });
      }
      this.leaseUntil = Date.now() + this.opts.leaseTtlMs;
      const wire = { id: job.id, data: {}, attempts: 0, maxAttempts: 3 };
      const body =
        cmd === 'PULL'
          ? { job: wire, token: `tok-${job.id}` }
          : { jobs: [wire], tokens: [`tok-${job.id}`] };
      return this.send(socket, { reqId, ok: true, ...body });
    }
    if (cmd === 'JobHeartbeat' || cmd === 'JobHeartbeatB') {
      return this.schedule(() => {
        const arrivedAt = Date.now();
        this.heartbeatTimes.push(arrivedAt);
        if (this.leaseUntil > 0 && arrivedAt > this.leaseUntil && this.leaseExpiredAt === null) {
          this.leaseExpiredAt = arrivedAt - this.leaseUntil;
        }
        const ok = this.leaseExpiredAt === null;
        if (ok) this.leaseUntil = arrivedAt + this.opts.leaseTtlMs;
        const reply = ok
          ? { reqId, ok: true, count: 1 }
          : { reqId, ok: false, error: 'Job not found or not active (or invalid token)' };
        this.schedule(() => this.send(socket, reply), this.opts.replyDelayMs);
      }, this.opts.requestDelayMs);
    }
    this.send(socket, { reqId, ok: true });
  }
}

const brokers: SlowLeaseBroker[] = [];
const workers: Worker[] = [];

afterEach(async () => {
  await Promise.all(workers.splice(0).map((w) => w.close(true).catch(() => {})));
  for (const b of brokers.splice(0)) b.stop();
});

function makeDeps(send: TcpConnection['send'], extra: Partial<HeartbeatDeps> = {}): HeartbeatDeps {
  const emitter = extra.emitter ?? new EventEmitter();
  if (emitter.listenerCount('error') === 0) emitter.on('error', () => {});
  return {
    pulledJobIds: new Set(['job-1']),
    jobTokens: new Map([['job-1', 'tok-1']]),
    tcp: { send },
    useLocks: true,
    emitter,
    ...extra,
  };
}

describe('Worker heartbeat overdue catch-up under slow RTT', () => {
  test('catches up immediately instead of sitting idle when a heartbeat RTT exceeds heartbeatInterval', async () => {
    const starts: number[] = [];
    const finishes: number[] = [];
    let inFlight = 0;
    let maxInFlight = 0;
    const doneThree = Promise.withResolvers<undefined>();

    const deps = makeDeps(async () => {
      const idx = starts.length;
      starts.push(performance.now());
      inFlight++;
      maxInFlight = Math.max(maxInFlight, inFlight);
      await Bun.sleep(115);
      inFlight--;
      finishes.push(performance.now());
      if (idx === 2) doneThree.resolve(undefined);
      return { ok: true };
    });

    const timer = startHeartbeat(deps, 100);
    try {
      await doneThree.promise;
    } finally {
      timer.clear();
    }

    expect(maxInFlight).toBe(1);
    expect(starts[1] - finishes[0]).toBeLessThan(35);
    expect(starts[2] - finishes[1]).toBeLessThan(35);
  });

  test('TCP Worker keeps a tight lease alive when heartbeat RTT slightly exceeds heartbeatInterval', async () => {
    // interval=150ms, RTT=160ms (80ms up + 80ms down), leaseTtl=280ms.
    // HB #1 arrives <=230ms (50ms margin) -> leaseUntil<=510ms, reply at ~310ms.
    // Buggy safeInterval drops the 300ms tick -> HB #2 fires at 450ms -> arrives 530ms > 510ms (EXPIRED!).
    // Overdue catch-up fires HB #2 at ~310ms -> arrives ~390ms <= 510ms (120ms margin).
    const broker = new SlowLeaseBroker({ leaseTtlMs: 280, requestDelayMs: 80, replyDelayMs: 80 });
    brokers.push(broker);
    broker.offerJob('slow-rtt-job');

    const release = Promise.withResolvers<undefined>();
    const worker = new Worker(
      'repro-heartbeat-catchup',
      async () => {
        await release.promise;
        return { ok: true };
      },
      {
        embedded: false,
        useLocks: true,
        lockDuration: 280,
        heartbeatInterval: 150,
        connection: {
          host: '127.0.0.1',
          port: broker.port,
          pingInterval: 0,
          commandTimeout: 5_000,
        },
      }
    );
    workers.push(worker);
    worker.on('error', () => {});

    const deadline = Date.now() + 4_000;
    while (broker.heartbeatTimes.length < 5 && Date.now() < deadline) await Bun.sleep(20);
    release.resolve(undefined);

    expect(broker.heartbeatTimes.length).toBeGreaterThanOrEqual(5);
    expect(broker.leaseExpiredAt).toBeNull();
  });

  test('backs off for a full heartbeatInterval after slow thrown and resolved { ok: false } errors', async () => {
    for (const mode of ['throw', 'ok-false'] as const) {
      const starts: number[] = [];
      const finishes: number[] = [];
      const doneTwo = Promise.withResolvers<undefined>();

      const deps = makeDeps(async () => {
        const idx = starts.length;
        starts.push(performance.now());
        await Bun.sleep(110);
        finishes.push(performance.now());
        if (idx === 1) doneTwo.resolve(undefined);
        if (mode === 'throw') throw new Error('simulated transport error');
        return { ok: false, error: 'Storage unavailable' };
      });

      const timer = startHeartbeat(deps, 100);
      try {
        await doneTwo.promise;
      } finally {
        timer.clear();
      }
      expect(starts[1] - finishes[0]).toBeGreaterThanOrEqual(75);
    }
  });

  test('survives frozen errors and throwing isExpectedFailure without killing the heartbeat loop', async () => {
    let calls = 0;
    const doneThree = Promise.withResolvers<undefined>();
    const emitted: Error[] = [];
    const emitter = new EventEmitter();
    emitter.on('error', (err: Error) => emitted.push(err));

    const deps = makeDeps(
      async () => {
        calls++;
        if (calls === 1) throw Object.freeze(new Error('frozen transport error'));
        if (calls === 2) throw new Error('expected-check-throws');
        doneThree.resolve(undefined);
        return { ok: true };
      },
      {
        emitter,
        isExpectedFailure: (err) => {
          if (err instanceof Error && err.message === 'expected-check-throws') {
            throw new Error('predicate exploded');
          }
          return false;
        },
      }
    );

    const timer = startHeartbeat(deps, 30);
    try {
      await Promise.race([
        doneThree.promise,
        Bun.sleep(600).then(() => {
          throw new Error(`heartbeat loop died after ${calls} calls`);
        }),
      ]);
    } finally {
      timer.clear();
    }

    expect(calls).toBeGreaterThanOrEqual(3);
    expect(emitted.some((e) => e.message === 'frozen transport error')).toBe(true);
  });

  test('clear() while a slow heartbeat is in flight prevents any follow-up catch-up renewal', async () => {
    const firstEntered = Promise.withResolvers<undefined>();
    const releaseFirst = Promise.withResolvers<undefined>();
    let calls = 0;

    const deps = makeDeps(async () => {
      calls++;
      if (calls === 1) {
        firstEntered.resolve(undefined);
        await releaseFirst.promise;
      }
      return { ok: true };
    });

    const timer = startHeartbeat(deps, 40);
    await firstEntered.promise;
    await Bun.sleep(60);
    timer.clear();
    releaseFirst.resolve(undefined);
    await Bun.sleep(80);

    expect(calls).toBe(1);
  });
});

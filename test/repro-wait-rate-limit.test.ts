import { afterEach, describe, expect, setDefaultTimeout, test } from 'bun:test';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { Queue, QueueEvents } from '../src/client';
import { waitJobUntilFinished } from '../src/client/jobWait';
import { TcpClient } from '../src/client/tcp/client';
import { QueueManager } from '../src/application/queueManager';
import { EventType } from '../src/domain/types/queue';
import type { JobId } from '../src/domain/types/job';
import { createTcpServer, type TcpServer } from '../src/infrastructure/server/tcp';
import { RealTcpFaultProxy, type ProxyAction } from './support/real-tcp-fault-proxy';

// Found by the skeptic review of the v2 job wait: every event-driven TCP wait re-read its
// job 5, 15 and 35 s after it started and then every 30 s, waits started together read in
// the same tick, and any failed re-read rejected the wait. The broker allows each
// connection 10,000 requests per 60 s, so 4,000 QueueEvents waits with a 20 s TTL had
// 2,001 rejected with "Rate limit exceeded" and a later queue.add failed too (HEAD let all
// of them reach their TTL). Re-reads are now budgeted per connection, jittered, and a
// transient failure (rate limit, timeout, lost connection) is retried instead of fatal.

setDefaultTimeout(60_000);

function outcome(wait: Promise<unknown>): Promise<{ value: unknown } | { error: string }> {
  return wait.then(
    (value) => ({ value }),
    (error: unknown) => ({ error: (error as Error).message })
  );
}

async function waitFor(condition: () => boolean, timeoutMs = 3_000): Promise<void> {
  const deadline = performance.now() + timeoutMs;
  while (!condition()) {
    if (performance.now() > deadline) throw new Error('Timed out waiting for condition');
    await Bun.sleep(5);
  }
}

function broadcastStalled(manager: QueueManager, queue: string, id: JobId): void {
  const eventsManager = (
    manager as unknown as {
      eventsManager: {
        broadcast: (event: {
          eventType: EventType;
          queue: string;
          jobId: JobId;
          timestamp: number;
        }) => void;
      };
    }
  ).eventsManager;
  eventsManager.broadcast({
    eventType: EventType.Stalled,
    queue,
    jobId: id,
    timestamp: Date.now(),
  });
}

interface RealWaitRig {
  manager: QueueManager;
  server: TcpServer;
  cmdProxy: RealTcpFaultProxy;
  evtProxy: RealTcpFaultProxy;
  tcp: TcpClient;
  events: QueueEvents;
  reads: number[];
  close: () => void;
}

async function startRealWaitRig(options: {
  queue: string;
  commandTimeout?: number;
  maxInFlight?: number;
  autoReconnect?: boolean;
  dropCompletedEvents?: boolean;
  onCommand?: (cmd: string, readIndex: number, payload: Record<string, unknown>) => ProxyAction;
}): Promise<RealWaitRig> {
  const manager = new QueueManager();
  const server = createTcpServer(manager, { hostname: '127.0.0.1', port: 0 });
  const reads: number[] = [];
  const cmdProxy = new RealTcpFaultProxy({
    upstreamPort: server.server.port,
    onRequest: (cmd, payload) => {
      let readIndex = reads.length;
      if (cmd === 'GetState') {
        reads.push(Date.now());
        readIndex = reads.length;
      }
      return options.onCommand?.(cmd, readIndex, payload) ?? 'forward';
    },
  });
  const evtProxy = new RealTcpFaultProxy({
    upstreamPort: server.server.port,
    onResponse: options.dropCompletedEvents
      ? (payload) => {
          if (
            payload.type === 'event' &&
            typeof payload.event === 'object' &&
            payload.event !== null &&
            (payload.event as { eventType?: string }).eventType === 'completed'
          ) {
            return 'hold';
          }
          return 'forward';
        }
      : undefined,
  });
  const tcp = new TcpClient({
    host: '127.0.0.1',
    port: cmdProxy.port,
    commandTimeout: options.commandTimeout ?? 5_000,
    pingInterval: 0,
    autoReconnect: options.autoReconnect ?? true,
    reconnectDelay: 20,
    maxInFlight: options.maxInFlight ?? 100,
  });
  tcp.on('error', () => {});
  await tcp.connect();
  const events = new QueueEvents(options.queue, {
    embedded: false,
    connection: { host: '127.0.0.1', port: evtProxy.port },
  });
  events.on('error', () => {});
  await events.waitUntilReady();

  return {
    manager,
    server,
    cmdProxy,
    evtProxy,
    tcp,
    events,
    reads,
    close: () => {
      events.close();
      tcp.close();
      evtProxy.stop();
      cmdProxy.stop();
      server.stop();
      manager.shutdown();
    },
  };
}

describe('a transient failure of a re-read does not reject the wait', () => {
  const rigs: RealWaitRig[] = [];

  afterEach(() => {
    for (const rig of rigs.splice(0).reverse()) rig.close();
  });

  for (const [label, secondReadFault] of [
    ['a rate-limit refusal', { reply: { ok: false, error: 'Rate limit exceeded' } } as ProxyAction],
    ['a command timeout', 'hold' as ProxyAction],
    ['a lost connection', 'drop' as ProxyAction],
  ] as const) {
    test(label, async () => {
      const queue = `transient-${label.replaceAll(/\s+/g, '-')}`;
      const rig = await startRealWaitRig({
        queue,
        commandTimeout: label === 'a command timeout' ? 120 : 5_000,
        dropCompletedEvents: true,
        onCommand: (cmd, readIndex) =>
          cmd === 'GetState' && readIndex === 2 ? secondReadFault : 'forward',
      });
      rigs.push(rig);

      const job = await rig.manager.push(queue, { data: { label } });
      const wait = outcome(waitJobUntilFinished({ tcp: rig.tcp }, job.id, rig.events, 0));
      await waitFor(() => rig.reads.length >= 1);

      // A broker stalled event hints a re-read: the second read fails transiently and the wait goes on.
      broadcastStalled(rig.manager, queue, job.id);
      await waitFor(() => rig.reads.length >= 2);
      expect(await Promise.race([wait, Bun.sleep(200).then(() => 'pending')])).toBe('pending');
      if (label === 'a lost connection') {
        await waitFor(() => rig.tcp.isConnected(), 2_000);
      }

      // Complete the real job (with completed event withheld to exercise the re-read path).
      const pulled = await rig.manager.pull(queue, 0);
      expect(pulled?.id).toBe(job.id);
      await rig.manager.ack(job.id, 'done');

      // The next stalled hint triggers a real GetState + GetResult and resolves the wait.
      broadcastStalled(rig.manager, queue, job.id);
      expect(await Promise.race([wait, Bun.sleep(3_000).then(() => 'pending')])).toEqual({
        value: 'done',
      });
      expect(rig.reads.length).toBe(3);
    });
  }

  test('a permanent refusal of a re-read still rejects the wait', async () => {
    const queue = 'permanent-refusal';
    const rig = await startRealWaitRig({
      queue,
      onCommand: (cmd, readIndex) =>
        cmd === 'GetState' && readIndex === 2
          ? { reply: { ok: false, error: 'Not authenticated' } }
          : 'forward',
    });
    rigs.push(rig);

    const job = await rig.manager.push(queue, { data: { permanent: true } });
    const wait = outcome(waitJobUntilFinished({ tcp: rig.tcp }, job.id, rig.events, 0));
    await waitFor(() => rig.reads.length >= 1);

    broadcastStalled(rig.manager, queue, job.id);

    expect(await wait).toEqual({ error: 'Not authenticated' });
  });

  test('a rate-limited first read is retried too', async () => {
    // HEAD let such a wait run on events (its state read swallowed the refusal): with
    // 14,000 waits on one connection, rejecting would turn 4,000 of them into errors.
    const refused: ProxyAction = { reply: { ok: false, error: 'Rate limit exceeded' } };
    const queue = 'rate-limited-first';
    const rigWithEvents = await startRealWaitRig({
      queue,
      dropCompletedEvents: true,
      onCommand: (cmd, readIndex) => (cmd === 'GetState' && readIndex === 1 ? refused : 'forward'),
    });
    rigs.push(rigWithEvents);

    const job1 = await rigWithEvents.manager.push(queue, { data: { n: 1 } });
    const pulled1 = await rigWithEvents.manager.pull(queue, 0);
    await rigWithEvents.manager.ack(pulled1!.id, 'done');

    const wait = outcome(
      waitJobUntilFinished({ tcp: rigWithEvents.tcp }, job1.id, rigWithEvents.events, 0)
    );
    await waitFor(() => rigWithEvents.reads.length >= 1);
    broadcastStalled(rigWithEvents.manager, queue, job1.id);
    expect(await wait).toEqual({ value: 'done' });
    expect(rigWithEvents.reads.length).toBe(2);

    // Without events the scheduled reads (1 s in, jittered) retry it.
    let waitJobSeen = 0;
    const rigWithoutEvents = await startRealWaitRig({
      queue: `${queue}-no-events`,
      onCommand: (cmd, readIndex) => {
        if (cmd === 'GetState' && readIndex === 1) return refused;
        if (cmd === 'WaitJob' && ++waitJobSeen === 1) return refused;
        return 'forward';
      },
    });
    rigs.push(rigWithoutEvents);

    const job2 = await rigWithoutEvents.manager.push(`${queue}-no-events`, { data: { n: 2 } });
    const pulled2 = await rigWithoutEvents.manager.pull(`${queue}-no-events`, 0);
    await rigWithoutEvents.manager.ack(pulled2!.id, 'done');

    expect(
      await outcome(waitJobUntilFinished({ tcp: rigWithoutEvents.tcp }, job2.id, null, 10_000))
    ).toEqual({ value: 'done' });
    // Either the scheduled GetState retry or the WaitJob retry may win after both first attempts are refused.
    expect(rigWithoutEvents.reads.length).toBeGreaterThanOrEqual(1);
    expect(rigWithoutEvents.reads.length + waitJobSeen).toBeGreaterThanOrEqual(3);
  });
});

test('waits started together spread their safety-net reads within a per-connection budget', async () => {
  const queue = 'budget-spread';
  const rig = await startRealWaitRig({ queue, maxInFlight: 500 });
  try {
    const ids = await rig.manager.pushBatch(
      queue,
      Array.from({ length: 300 }, (_, i) => ({ data: { i } }))
    );
    const waits = ids.map((id) =>
      outcome(waitJobUntilFinished({ tcp: rig.tcp }, id, rig.events, 7_500))
    );
    await waitFor(() => rig.reads.length >= 300, 5_000);
    const started = Date.now();
    expect(rig.reads.length).toBe(300);

    await Promise.all(waits);
    const background = rig.reads.slice(300).filter((at) => at >= started);
    const perSecond = new Map<number, number>();
    for (const at of background) {
      const second = Math.floor((at - started) / 1000);
      perSecond.set(second, (perSecond.get(second) ?? 0) + 1);
    }
    // Budget: about 20 re-reads per second per connection, never 300 in one tick.
    expect(Math.max(0, ...perSecond.values())).toBeLessThanOrEqual(45);
    expect(background.length).toBeLessThanOrEqual(220);
    // Jitter: the re-reads that did run are not all in the same instant.
    expect(Math.max(...background) - Math.min(...background)).toBeGreaterThanOrEqual(500);
  } finally {
    rig.close();
  }
});

describe('event-driven waits against the broker rate limiter', () => {
  let dir = '';
  let manager: QueueManager | null = null;
  let server: TcpServer | null = null;

  afterEach(() => {
    server?.stop();
    manager?.shutdown();
    if (dir) rmSync(dir, { recursive: true, force: true });
  });

  test('6,000 QueueEvents waits on one connection reach their TTL and leave room for traffic', async () => {
    dir = mkdtempSync(join(tmpdir(), 'wait-rate-limit-'));
    manager = new QueueManager({ dataPath: join(dir, 'q.db') });
    server = createTcpServer(manager, { hostname: '127.0.0.1', port: 0 });
    const connection = { host: '127.0.0.1', port: server.server.port, poolSize: 1 };
    // embedded: false is explicit, as the test preload sets BUNQUEUE_EMBEDDED=1.
    const queue = new Queue('rate-limited', {
      embedded: false,
      connection,
      autoBatch: { enabled: false },
    });
    const events = new QueueEvents('rate-limited', { embedded: false, connection });
    try {
      await events.waitUntilReady();
      // 6,000 initial reads + 6,000 unbudgeted reads at the first 5 s safety-net tick
      // would exceed the 10,000/60 s broker rate limit; budgeted reads stay well below it.
      const jobs = await queue.addBulk(
        Array.from({ length: 6_000 }, (_, i) => ({ name: 'job', data: { i } }))
      );

      const outcomes = await Promise.all(
        jobs.map((job) => outcome(queue.waitJobUntilFinished(job.id, events, 7_000)))
      );

      const summary: Record<string, number> = {};
      for (const result of outcomes) {
        const key = 'error' in result ? result.error.replace(/Job \S+ /, 'Job <id> ') : 'value';
        summary[key] = (summary[key] ?? 0) + 1;
      }
      expect(summary).toEqual({ 'Job <id> timed out after 7000ms': 6_000 });
      expect((await queue.add('after', {})).id).toBeString();
    } finally {
      events.close();
      await queue.close();
    }
  });
});

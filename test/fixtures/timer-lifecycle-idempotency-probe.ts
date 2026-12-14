import { mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { QueueManager } from '../../src/application/queueManager';
import { shutdownManager } from '../../src/client';
import { PriorityAger } from '../../src/client/bunqueue/aging';
import { CancellationManager } from '../../src/client/bunqueue/cancellation';
import { Queue } from '../../src/client/queue/queue';
import { S3BackupManager } from '../../src/infrastructure/backup/s3Backup';
import { CloudAgent } from '../../src/infrastructure/cloud/cloudAgent';
import { createTcpServer } from '../../src/infrastructure/server/tcp';
import { decodeMessagePack } from '../../src/shared/msgpack';
import { startLocalS3Server } from '../support/real-s3-server';
import { RealTcpFaultProxy } from '../support/real-tcp-fault-proxy';

const scenario = process.argv[2];
const originalSetTimeout = globalThis.setTimeout;
const originalClearTimeout = globalThis.clearTimeout;
const originalSetInterval = globalThis.setInterval;
const originalClearInterval = globalThis.clearInterval;
const timeouts = new Set<ReturnType<typeof setTimeout>>();
const intervals = new Set<ReturnType<typeof setInterval>>();
const timeoutDelays = new Map<ReturnType<typeof setTimeout>, number>();

type TimerCallback = (...args: unknown[]) => void;
let lastTimeoutCallback: TimerCallback | null = null;
let lastIntervalCallback: TimerCallback | null = null;

function installTimerTracking(): void {
  globalThis.setTimeout = ((callback: TimerCallback, delay = 0, ...args: unknown[]) => {
    let handle: ReturnType<typeof setTimeout>;
    const wrapped = () => {
      timeouts.delete(handle);
      timeoutDelays.delete(handle);
      callback(...args);
    };
    lastTimeoutCallback = wrapped;
    handle = originalSetTimeout(wrapped, delay);
    timeouts.add(handle);
    timeoutDelays.set(handle, delay);
    return handle;
  }) as typeof setTimeout;

  globalThis.clearTimeout = ((handle: ReturnType<typeof setTimeout>) => {
    timeouts.delete(handle);
    timeoutDelays.delete(handle);
    originalClearTimeout(handle);
  }) as typeof clearTimeout;

  globalThis.setInterval = ((callback: TimerCallback, delay = 0, ...args: unknown[]) => {
    const wrapped = () => callback(...args);
    lastIntervalCallback = wrapped;
    const handle = originalSetInterval(wrapped, delay);
    intervals.add(handle);
    return handle;
  }) as typeof setInterval;

  globalThis.clearInterval = ((handle: ReturnType<typeof setInterval>) => {
    intervals.delete(handle);
    originalClearInterval(handle);
  }) as typeof clearInterval;
}

function realPause(ms: number): Promise<void> {
  return new Promise((resolve) => originalSetTimeout(resolve, ms));
}

async function waitUntil(check: () => boolean, label: string, timeoutMs = 3_000): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (!check()) {
    if (Date.now() > deadline) throw new Error(`Timed out waiting for ${label}`);
    await realPause(5);
  }
}

function print(result: Record<string, number>): void {
  console.log(JSON.stringify(result));
}

const cleanups: Array<() => Promise<void> | void> = [];

try {
  switch (scenario) {
    case 'cancellation': {
      installTimerTracking();
      const manager = new CancellationManager();
      manager.register('job-1');
      manager.cancel('job-1', 60_000);
      manager.cancel('job-1', 120_000);
      const afterRepeatedCancel = timeouts.size;
      const gracePeriodAfterLaterCancel = Math.max(...timeoutDelays.values());
      manager.cancel('job-1', 30_000);
      const afterEarlierCancel = timeouts.size;
      const gracePeriodAfterEarlierCancel = Math.max(...timeoutDelays.values());
      manager.unregister('job-1');
      const afterUnregister = timeouts.size;
      manager.register('job-2');
      manager.cancel('job-2', 60_000);
      manager.destroyAll();
      print({
        afterRepeatedCancel,
        gracePeriodAfterLaterCancel,
        afterEarlierCancel,
        gracePeriodAfterEarlierCancel,
        afterUnregister,
        afterDestroy: timeouts.size,
      });
      break;
    }
    case 'aging': {
      const queue = new Queue('timer-lifecycle-aging', { embedded: true });
      cleanups.push(() => queue.close());
      cleanups.push(() => shutdownManager());
      installTimerTracking();
      const ager = new PriorityAger({ interval: 60_000 }, queue);
      ager.start();
      ager.start();
      const afterRepeatedStart = intervals.size;
      ager.destroy();
      const afterDestroy = intervals.size;
      ager.start();
      const afterRestart = intervals.size;
      ager.destroy();
      print({
        afterRepeatedStart,
        afterDestroy,
        afterRestart,
        afterRestartDestroy: intervals.size,
      });
      break;
    }
    case 'aging-stale': {
      const manager = new QueueManager();
      cleanups.push(() => manager.shutdown());
      const server = createTcpServer(manager, { hostname: '127.0.0.1', port: 0 });
      cleanups.push(() => server.stop());
      let warmup = true;
      let queries = 0;
      const proxy = new RealTcpFaultProxy({
        upstreamPort: server.server.port,
        onRequest: (cmd) => {
          if (!warmup && cmd === 'GetJobs') queries++;
          return 'forward';
        },
      });
      cleanups.push(() => proxy.stop());
      const queue = new Queue('timer-lifecycle-aging-stale', {
        embedded: false,
        connection: {
          host: '127.0.0.1',
          port: proxy.port,
          poolSize: 1,
          pingInterval: 0,
          commandTimeout: Infinity,
        },
      });
      cleanups.push(() => queue.close());
      await queue.getWaitingAsync(0, 1);
      warmup = false;

      installTimerTracking();
      const ager = new PriorityAger({ interval: 60_000 }, queue);
      ager.start();
      const staleCallback = lastIntervalCallback as TimerCallback | null;
      ager.destroy();
      staleCallback?.();
      await realPause(25);
      print({ queriesAfterDestroy: queries });
      break;
    }
    case 'backup': {
      const dir = mkdtempSync(join(tmpdir(), 'bunqueue-timer-backup-'));
      cleanups.push(() => rmSync(dir, { recursive: true, force: true }));
      const dbPath = join(dir, 'timer-lifecycle.db');
      writeFileSync(dbPath, 'SQLite format 3\0');
      const s3 = startLocalS3Server('backups');
      cleanups.push(() => s3.stop());

      installTimerTracking();
      const manager = new S3BackupManager(s3.createConfig(dbPath, { intervalMs: 60_000 }));
      manager.start();
      manager.start();
      const staleInitialBackup = lastTimeoutCallback as TimerCallback | null;
      const stalePeriodicBackup = lastIntervalCallback as TimerCallback | null;
      const timeoutsAfterRepeatedStart = timeouts.size;
      const intervalsAfterRepeatedStart = intervals.size;
      manager.stop();
      const timeoutsAfterStop = timeouts.size;
      const intervalsAfterStop = intervals.size;
      manager.start();
      const timeoutsAfterRestart = timeouts.size;
      const intervalsAfterRestart = intervals.size;
      staleInitialBackup?.();
      stalePeriodicBackup?.();
      await realPause(25);
      manager.stop();
      const scheduledBackupsAfterStaleCallbacks = s3.requests.filter(
        (req) => req.method === 'PUT'
      ).length;
      print({
        timeoutsAfterRepeatedStart,
        intervalsAfterRepeatedStart,
        timeoutsAfterStop,
        intervalsAfterStop,
        timeoutsAfterRestart,
        intervalsAfterRestart,
        timeoutsAfterRestartStop: timeouts.size,
        intervalsAfterRestartStop: intervals.size,
        scheduledBackupsAfterStaleCallbacks,
      });
      break;
    }
    case 'cloud': {
      const cloudManager = new QueueManager();
      cleanups.push(() => cloudManager.shutdown());
      let periodicSnapshots = 0;
      const ingestServer = Bun.serve({
        hostname: '127.0.0.1',
        port: 0,
        async fetch(req: Request): Promise<Response> {
          const compressed = new Uint8Array(await req.arrayBuffer());
          const raw = new Uint8Array(await Bun.zstdDecompress(compressed));
          const payload = decodeMessagePack(raw) as { shutdown?: boolean };
          if (!payload.shutdown) periodicSnapshots++;
          return new Response(JSON.stringify({ ok: true }), {
            status: 200,
            headers: { 'Content-Type': 'application/json' },
          });
        },
      });
      cleanups.push(() => ingestServer.stop(true));

      const baselineSubscribers = cloudManager.getCloudTelemetry([]).eventSubscribers;
      const activeSubscriptions = () =>
        cloudManager.getCloudTelemetry([]).eventSubscribers - baselineSubscribers;

      installTimerTracking();
      const agent = new CloudAgent(cloudManager, {
        url: ingestServer.url.origin,
        apiKey: 'test',
        instanceId: 'timer-probe',
        signingSecret: null,
        instanceName: 'timer-probe',
        intervalMs: 60_000,
        includeJobData: false,
        redactFields: [],
        eventFilter: [],
        bufferSize: 100,
        circuitBreakerThreshold: 3,
        circuitBreakerResetMs: 60_000,
        useWebSocket: false,
        useHttp: true,
        dataPath: null,
        remoteCommands: false,
      });

      agent.start();
      agent.start();
      await waitUntil(
        () => timeouts.size === 1 && periodicSnapshots === 1,
        'initial cloud snapshot and scheduled timer'
      );
      const staleSnapshotTimer = lastTimeoutCallback as TimerCallback | null;
      const timeoutsAfterRepeatedStart = timeouts.size;
      const subscriptionsAfterRepeatedStart = activeSubscriptions();
      await agent.stop();
      const timeoutsAfterStop = timeouts.size;
      const subscriptionsAfterStop = activeSubscriptions();
      staleSnapshotTimer?.();
      await realPause(25);
      agent.start();
      await realPause(25);
      print({
        timeoutsAfterRepeatedStart,
        subscriptionsAfterRepeatedStart,
        timeoutsAfterStop,
        subscriptionsAfterStop,
        timeoutsAfterRestartAttempt: timeouts.size,
        subscriptionsAfterRestartAttempt: activeSubscriptions(),
        snapshotSendsAfterStaleTimer: periodicSnapshots,
      });
      break;
    }
    default:
      throw new Error(`Unknown timer lifecycle scenario: ${scenario}`);
  }
} finally {
  globalThis.setTimeout = originalSetTimeout;
  globalThis.clearTimeout = originalClearTimeout;
  globalThis.setInterval = originalSetInterval;
  globalThis.clearInterval = originalClearInterval;
  for (const timer of timeouts) originalClearTimeout(timer);
  for (const timer of intervals) originalClearInterval(timer);
  while (cleanups.length > 0) await cleanups.pop()!();
}

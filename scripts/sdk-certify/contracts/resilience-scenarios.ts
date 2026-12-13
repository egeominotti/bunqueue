import { rmSync } from 'node:fs';
import { CoverageTracker, ensure, eventually, sleep } from '../../../test/core-e2e/support/tracker';
import type { BrokerProcessManager } from '../broker-process';
import type { SdkClientModule } from './types';

export function resilienceTag(prefix: string): string {
  return `${prefix}-${Date.now().toString(36)}-${Math.random().toString(36).slice(2, 7)}`;
}

export async function expectRejection(fn: () => Promise<unknown>, label: string): Promise<unknown> {
  try {
    await fn();
  } catch (err) {
    return err;
  }
  throw new Error(`Expected rejection for ${label}`);
}

export async function verifyAuthResilience(
  client: SdkClientModule,
  brokers: BrokerProcessManager,
  tracker: CoverageTracker
): Promise<void> {
  const validToken = 'cert-valid-secret-9f3a';
  const wrongToken = 'cert-wrong-secret-0b1c';
  const broker = await brokers.startBroker({ authTokens: [validToken] });
  let badConn: InstanceType<SdkClientModule['Connection']> | null = null;
  let goodConn: InstanceType<SdkClientModule['Connection']> | null = null;
  let badQueue: InstanceType<SdkClientModule['Queue']> | null = null;
  let goodQueue: InstanceType<SdkClientModule['Queue']> | null = null;

  try {
    const events: unknown[] = [];
    const logEntries: Array<{ level: string; msg: string; meta?: Record<string, unknown> }> = [];
    const captureLogger = {
      debug: (msg: string, meta?: Record<string, unknown>) =>
        logEntries.push({ level: 'debug', msg, meta }),
      info: (msg: string, meta?: Record<string, unknown>) =>
        logEntries.push({ level: 'info', msg, meta }),
      warn: (msg: string, meta?: Record<string, unknown>) =>
        logEntries.push({ level: 'warn', msg, meta }),
      error: (msg: string, meta?: Record<string, unknown>) =>
        logEntries.push({ level: 'error', msg, meta }),
    };

    badConn = new client.Connection({
      host: broker.host,
      port: broker.port,
      token: wrongToken,
      connectTimeoutMs: 3_000,
      logger: captureLogger,
      onTelemetry: (ev) => events.push(ev),
    });
    goodConn = new client.Connection({
      host: broker.host,
      port: broker.port,
      token: validToken,
      connectTimeoutMs: 3_000,
      logger: captureLogger,
      onTelemetry: (ev) => events.push(ev),
    });
    badQueue = new client.Queue<{ ok: boolean }>(`auth-bad-${resilienceTag('q')}`, {
      connection: {
        host: broker.host,
        port: broker.port,
        token: wrongToken,
        poolSize: 1,
        connectTimeout: 2_000,
        commandTimeout: 2_000,
        maxReconnectAttempts: 3,
        reconnectDelay: 50,
      },
    });
    goodQueue = new client.Queue<{ ok: boolean }>(`auth-good-${resilienceTag('q')}`, {
      connection: { host: broker.host, port: broker.port, token: validToken, poolSize: 1 },
    });

    const authErr = await expectRejection(() => badConn!.connect(), 'Connection bad auth');
    tracker.callKey('AuthError', () => {
      ensure(authErr instanceof client.AuthError, `Expected AuthError, got ${String(authErr)}`);
    });
    ensure(badConn.isBackedOff === false, 'Auth failure must not schedule reconnect backoff');
    await sleep(150);
    const reconnects = events.filter(
      (ev) =>
        typeof ev === 'object' &&
        ev !== null &&
        (ev as { type?: unknown }).type === 'reconnect_scheduled'
    );
    ensure(
      reconnects.length === 0,
      `Unexpected reconnect loop after AuthError: ${reconnects.length}`
    );

    const queueAuthErr = await expectRejection(
      () => badQueue!.add('denied', { ok: false }),
      'Queue bad auth'
    );
    ensure(queueAuthErr instanceof Error, 'Queue bad auth must reject with Error');
    const commandsAtReject = badQueue.getHealth()?.totalCommands ?? 0;
    await sleep(250);
    const commandsAfterWait = badQueue.getHealth()?.totalCommands ?? 0;
    ensure(
      commandsAfterWait === commandsAtReject,
      `Queue entered reconnect loop after auth failure: commands grew from ${commandsAtReject} to ${commandsAfterWait}`
    );

    const ok = await tracker.invoke('Connection', 'ping', () => goodConn!.ping());
    ensure(ok === true, 'Valid token Connection.ping failed');

    const pushed = await tracker.invoke('Queue', 'add', () => goodQueue!.add('ok', { ok: true }));
    const fetched = await tracker.invoke('Queue', 'getJob', () => goodQueue!.getJob(pushed.id));
    ensure(fetched?.id === pushed.id, 'Valid token Queue roundtrip failed');

    const serialized = [
      JSON.stringify(events),
      JSON.stringify(logEntries),
      JSON.stringify(goodConn),
      JSON.stringify(badConn),
      String(authErr),
      String(queueAuthErr),
    ].join('\n');
    ensure(!serialized.includes(validToken), 'Valid auth token leaked in logs/telemetry/JSON');
    ensure(!serialized.includes(wrongToken), 'Wrong auth token leaked in logs/telemetry/JSON');
  } finally {
    badConn?.close();
    goodConn?.close();
    badQueue?.close();
    goodQueue?.close();
    await broker.stop();
  }
}

export async function verifyBrokerRestart(
  client: SdkClientModule,
  brokers: BrokerProcessManager,
  tracker: CoverageTracker
): Promise<void> {
  const broker = await brokers.startBroker();
  const dataDir = broker.dataDir;
  let queue: InstanceType<SdkClientModule['Queue']> | null = null;
  let restarted: Awaited<ReturnType<BrokerProcessManager['startBroker']>> | null = null;

  try {
    queue = new client.Queue<{ marker: string }>(`restart-${resilienceTag('q')}`, {
      connection: {
        host: broker.host,
        port: broker.port,
        poolSize: 1,
        commandTimeout: 3_000,
        reconnectDelay: 100,
      },
    });
    const job = await tracker.invoke('Queue', 'add', () =>
      queue!.add('durable-job', { marker: 'survived-sigterm' }, { durable: true })
    );
    ensure((await queue.getJob(job.id))?.id === job.id, 'Pre-restart getJob failed');

    await broker.stop({ keepDataDir: true, signal: 'SIGTERM' });
    restarted = await brokers.startBroker({
      host: broker.host,
      port: broker.port,
      dataPath: broker.dataPath,
    });

    const recovered = (await eventually(
      () => queue!.getJob(job.id).catch(() => null),
      (val) => val !== null,
      'Queue did not reconnect and recover persisted job after SIGTERM restart',
      15_000
    )) as { id: string; data: { marker: string } };
    ensure(
      recovered.id === job.id && recovered.data.marker === 'survived-sigterm',
      'Persisted job payload mismatch after restart'
    );
  } finally {
    queue?.close();
    try {
      await restarted?.stop();
    } finally {
      try {
        await broker.stop();
      } finally {
        rmSync(dataDir, { recursive: true, force: true });
      }
    }
  }
}

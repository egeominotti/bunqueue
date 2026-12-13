import { CoverageTracker, ensure, eventually } from '../../../test/core-e2e/support/tracker';
import type { BrokerProcessManager } from '../broker-process';
import { expectRejection, resilienceTag } from './resilience-scenarios';
import type { SdkClientModule } from './types';

export async function verifyLeaseFencing(
  client: SdkClientModule,
  brokers: BrokerProcessManager,
  tracker: CoverageTracker
): Promise<void> {
  const broker = await brokers.startStallSweepBroker(100);
  const queueName = `fence-${resilienceTag('q')}`;
  let workerA: InstanceType<SdkClientModule['Connection']> | null = null;
  let workerB: InstanceType<SdkClientModule['Connection']> | null = null;

  try {
    workerA = new client.Connection({ host: broker.host, port: broker.port });
    workerB = new client.Connection({ host: broker.host, port: broker.port });
    await workerA.connect();
    await workerB.connect();

    const pushed = await tracker.invoke('Connection', 'call', () =>
      workerA!.call<{ id?: string }>({
        cmd: 'PUSH',
        queue: queueName,
        data: { step: 'lease-fence' },
        stallTimeout: 150,
        maxAttempts: 3,
      })
    );
    const jobId = String(pushed.id ?? '');
    ensure(jobId.length > 0, 'PUSH did not return job id');

    const pulledA = await workerA.call<{ job?: { id: string }; token?: string }>({
      cmd: 'PULL',
      queue: queueName,
      owner: 'worker-a',
      timeout: 1_000,
      lockTtl: 150,
    });
    const tokenA = pulledA.token ?? '';
    ensure(pulledA.job?.id === jobId && tokenA.length > 0, 'Worker A pullWithLock failed');

    const badExtend = await expectRejection(
      () =>
        workerA!.call({ cmd: 'ExtendLock', id: jobId, token: 'wrong-lock-token', duration: 200 }),
      'ExtendLock wrong token'
    );
    tracker.callKey('CommandError', () => {
      ensure(
        badExtend instanceof client.CommandError,
        `Expected CommandError, got ${String(badExtend)}`
      );
    });
    await workerA.call({ cmd: 'ExtendLock', id: jobId, token: tokenA, duration: 200 });

    const badHb = await expectRejection(
      () => workerA!.call({ cmd: 'JobHeartbeat', id: jobId, token: 'wrong-lock-token' }),
      'JobHeartbeat wrong token'
    );
    ensure(badHb instanceof client.CommandError, `JobHeartbeat wrong token: ${String(badHb)}`);
    await workerA.call({ cmd: 'JobHeartbeat', id: jobId, token: tokenA });

    let tokenB = '';
    await eventually(
      async () => {
        const res = await workerB!.call<{ job?: { id: string } | null; token?: string | null }>({
          cmd: 'PULL',
          queue: queueName,
          owner: 'worker-b',
          timeout: 200,
          lockTtl: 5_000,
        });
        if (res.job?.id === jobId && typeof res.token === 'string' && res.token.length > 0) {
          tokenB = res.token;
          return true;
        }
        return false;
      },
      (ok) => ok === true,
      'Stall sweep did not reclaim expired lease for Worker B',
      10_000
    );
    ensure(tokenB !== tokenA, 'Reclaimed lease reused stale token');

    const staleAck = await expectRejection(
      () => workerA!.call({ cmd: 'ACK', id: jobId, token: tokenA, result: { by: 'stale' } }),
      'stale ACK with tokenA'
    );
    ensure(
      staleAck instanceof client.CommandError,
      `Stale ACK expected CommandError, got ${String(staleAck)}`
    );
    const stateBefore = await workerB.call<{ state?: string }>({ cmd: 'GetState', id: jobId });
    ensure(stateBefore.state === 'active', `Job state mutated by stale ACK: ${stateBefore.state}`);

    await workerB.call({ cmd: 'ACK', id: jobId, token: tokenB, result: { by: 'live' } });
    const stateAfter = await workerB.call<{ state?: string }>({ cmd: 'GetState', id: jobId });
    ensure(stateAfter.state === 'completed', `Live ACK did not complete job: ${stateAfter.state}`);
  } finally {
    workerA?.close();
    workerB?.close();
    await broker.stop();
  }
}

export async function verifyBoundaryGuards(
  client: SdkClientModule,
  brokers: BrokerProcessManager,
  tracker: CoverageTracker
): Promise<void> {
  const broker = await brokers.startBroker();
  const queueName = `bounds-${resilienceTag('q')}`;
  let conn: InstanceType<SdkClientModule['Connection']> | null = null;
  let tinyWriteConn: InstanceType<SdkClientModule['Connection']> | null = null;
  let bpConn: InstanceType<SdkClientModule['Connection']> | null = null;
  let queue: InstanceType<SdkClientModule['Queue']> | null = null;

  try {
    conn = new client.Connection({ host: broker.host, port: broker.port });
    tinyWriteConn = new client.Connection({
      host: broker.host,
      port: broker.port,
      maxWriteQueueBytes: 128,
    });
    let bpEvents = 0;
    bpConn = new client.Connection({
      host: broker.host,
      port: broker.port,
      maxInFlight: 2,
      onTelemetry: (ev) => {
        if (ev.type === 'backpressure') bpEvents += 1;
      },
    });
    queue = new client.Queue<Record<string, unknown>>(queueName, {
      connection: { host: broker.host, port: broker.port, poolSize: 1 },
    });

    await conn.connect();

    const connBigIntErr = await expectRejection(
      () => conn!.call({ cmd: 'PUSH', queue: queueName, data: { n: 42n } }),
      'Connection.call BigInt'
    );
    tracker.callKey('SerializationError', () => {
      ensure(
        connBigIntErr instanceof client.SerializationError,
        `Connection BigInt expected SerializationError, got ${String(connBigIntErr)}`
      );
    });
    ensure(conn.inFlightCount === 0, 'BigInt rejection leaked pending entry');

    const queueBigIntErr = await expectRejection(
      () => queue!.add('bigint-job', { n: 42n }),
      'Queue.add BigInt'
    );
    ensure(queueBigIntErr instanceof Error, 'Queue.add BigInt must reject cleanly');

    const oversized = new Uint8Array(client.MAX_FRAME_SIZE + 1_024);
    const bigFrameErr = await expectRejection(
      () => conn!.call({ cmd: 'PUSH', queue: queueName, data: { blob: oversized } }),
      'Connection.call >64 MiB frame'
    );
    ensure(
      bigFrameErr instanceof client.SerializationError && conn.inFlightCount === 0,
      `Oversized frame expected SerializationError with 0 pending, got ${String(bigFrameErr)}`
    );
    ensure(await conn.ping(), 'Connection unusable after oversized frame rejection');

    await tinyWriteConn.connect();
    const wqErr = await expectRejection(
      () => tinyWriteConn!.call({ cmd: 'PUSH', queue: queueName, data: { pad: 'x'.repeat(512) } }),
      'maxWriteQueueBytes guard'
    );
    tracker.callKey('ConnectionClosedError', () => {
      ensure(
        wqErr instanceof client.ConnectionClosedError && /maxWriteQueueBytes/i.test(wqErr.message),
        `Expected ConnectionClosedError(maxWriteQueueBytes), got ${String(wqErr)}`
      );
    });
    ensure(tinyWriteConn.inFlightCount === 0, 'maxWriteQueueBytes rejection leaked pending');

    await bpConn.connect();
    const burst = await Promise.all(
      Array.from({ length: 12 }, () => bpConn!.call({ cmd: 'Ping' }))
    );
    ensure(
      burst.every((r) => r.ok === true),
      'Backpressured burst failed'
    );
    ensure(bpEvents > 0 && bpConn.inFlightCount === 0, `Backpressure not engaged (${bpEvents})`);
  } finally {
    conn?.close();
    tinyWriteConn?.close();
    bpConn?.close();
    queue?.close();
    await broker.stop();
  }
}

import { existsSync, readFileSync } from 'node:fs';
import { createRequire } from 'node:module';
import { dirname, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';
import { CoverageTracker, ensure, type CoverageMode } from '../../../test/core-e2e/support/tracker';
import type { SdkClientModule, TcpConn } from './types';

function resolveExpectedSdkVersion(): string | null {
  try {
    const pkg = createRequire(import.meta.url)('bunqueue-client/package.json') as {
      version?: unknown;
    };
    if (typeof pkg.version === 'string') return pkg.version;
  } catch {
    // Fall back to repository sdk/typescript/package.json when running in-repo.
  }
  const here = dirname(fileURLToPath(import.meta.url));
  for (const candidate of [
    resolve(process.cwd(), 'sdk/typescript/package.json'),
    resolve(here, '../../../sdk/typescript/package.json'),
  ]) {
    if (!existsSync(candidate)) continue;
    const pkg = JSON.parse(readFileSync(candidate, 'utf8')) as { version?: unknown };
    if (typeof pkg.version === 'string') return pkg.version;
  }
  return null;
}

function assertRangeError(fn: () => unknown, label: string): void {
  let caught: unknown;
  try {
    fn();
  } catch (err) {
    caught = err;
  }
  ensure(caught instanceof RangeError, `${label} must throw RangeError, got ${String(caught)}`);
}

export async function runExportsAndErrorsContract(
  client: SdkClientModule,
  conn: TcpConn | null,
  mode: CoverageMode
): Promise<CoverageTracker> {
  const tracker = new CoverageTracker(mode, 'exports-and-errors-contract');
  const cause = new Error('root-cause');

  const sdkErrors = [
    ['BunqueueError', client.BunqueueError],
    ['AuthError', client.AuthError],
    ['CommandError', client.CommandError],
    ['CommandTimeoutError', client.CommandTimeoutError],
    ['ConnectionClosedError', client.ConnectionClosedError],
    ['GroupMaxSizeExceededError', client.GroupMaxSizeExceededError],
    ['SerializationError', client.SerializationError],
  ] as const;
  for (const [name, Ctor] of sdkErrors) {
    tracker.callKey(name, () => {
      const err = new Ctor(`${name}-msg`, { cause });
      ensure(err instanceof Ctor && err instanceof client.BunqueueError, `${name} instanceof`);
      ensure(err instanceof Error && err.cause === cause, `${name} Error/cause`);
      ensure(err.name === name && err.message === `${name}-msg`, `${name} metadata`);
    });
  }

  const canonicalErrors = [
    ['UnrecoverableError', client.UnrecoverableError],
    ['DelayedError', client.DelayedError],
    ['RateLimitError', client.RateLimitError],
    ['WaitingError', client.WaitingError],
    ['WaitingChildrenError', client.WaitingChildrenError],
  ] as const;
  for (const [name, Ctor] of canonicalErrors) {
    tracker.callKey(name, () => {
      const err = new Ctor(`${name}-msg`);
      ensure(err instanceof Ctor && err instanceof Error, `${name} instanceof`);
      ensure(err.name === name && err.message === `${name}-msg`, `${name} metadata`);
    });
  }

  const brand = tracker.callKey(
    'UNRECOVERABLE_ERROR_BRAND',
    () => client.UNRECOVERABLE_ERROR_BRAND
  );
  ensure(typeof brand === 'symbol' && brand === Symbol.for('bunqueue.unrecoverable'), 'brand bad');

  tracker.callKey('isUnrecoverableError', () => {
    const nativeUnrec = new client.UnrecoverableError('fatal');
    ensure((nativeUnrec as unknown as Record<symbol, unknown>)[brand] === true, 'brand missing');
    ensure(client.isUnrecoverableError(nativeUnrec) === true, 'native UnrecoverableError');
    ensure(client.isUnrecoverableError({ [brand]: true }) === true, 'branded cross-realm');
    ensure(
      client.isUnrecoverableError({ [Symbol.for('bunqueue.UnrecoverableError')]: true }) === true,
      'legacy branded'
    );
    ensure(
      client.isUnrecoverableError(Object.assign(new Error('x'), { name: 'UnrecoverableError' })) ===
        true,
      'cross-realm Error name'
    );
    ensure(client.isUnrecoverableError(new Error('plain')) === false, 'plain Error');
    ensure(client.isUnrecoverableError(new client.DelayedError('later')) === false, 'DelayedError');
    ensure(client.isUnrecoverableError(null) === false, 'null');
  });

  tracker.call('Backoffs', 'normalize', () => {
    const fromNum = client.Backoffs.normalize(500);
    ensure(fromNum?.type === 'fixed' && fromNum.delay === 500, 'normalize(number)');
    const obj = { type: 'exponential', delay: 250, jitter: 0.25 };
    ensure(client.Backoffs.normalize(obj) === obj, 'normalize(obj)');
    ensure(client.Backoffs.normalize(undefined) === undefined, 'normalize(undefined)');
  });

  tracker.call('Backoffs', 'calculate', () => {
    const err = new Error('retry');
    ensure(client.Backoffs.calculate({ type: 'fixed', delay: 200 }, 3, err) === 200, 'fixed');
    ensure(client.Backoffs.calculate({ type: 'exponential', delay: 100 }, 1, err) === 100, 'exp1');
    ensure(client.Backoffs.calculate({ type: 'exponential', delay: 100 }, 2, err) === 200, 'exp2');
    ensure(client.Backoffs.calculate({ type: 'exponential', delay: 100 }, 3, err) === 400, 'exp3');
    ensure(client.Backoffs.calculate(undefined, 1, err) === undefined, 'undefined backoff');
    ensure(
      client.Backoffs.calculate({ type: 'custom', delay: 10 }, 3, err, undefined, (a) => a * 75) ===
        225,
      'custom backoff'
    );
    const fixedJitter = client.Backoffs.builtinStrategies.fixed(1_000, 0.4);
    const expJitter = client.Backoffs.builtinStrategies.exponential(500, 0.5);
    for (let i = 0; i < 20; i++) {
      const f = fixedJitter(1);
      ensure(f >= 600 && f <= 1_000, `fixed jitter out of range: ${f}`);
      const e = expJitter(2);
      ensure(e >= 500 && e <= 1_000, `exponential jitter out of range: ${e}`);
    }
    assertRangeError(() => client.Backoffs.builtinStrategies.fixed(100, -0.1), 'jitter < 0');
    assertRangeError(() => client.Backoffs.builtinStrategies.fixed(100, 1.1), 'jitter > 1');
    assertRangeError(() => client.Backoffs.builtinStrategies.exponential(100, Number.NaN), 'NaN');
  });

  tracker.callKey('MetricsTime', () => {
    const mt = client.MetricsTime;
    ensure(mt.ONE_MINUTE === 1 && mt.FIVE_MINUTES === 5 && mt.FIFTEEN_MINUTES === 15, 'MT short');
    ensure(mt.THIRTY_MINUTES === 30 && mt.ONE_HOUR === 60 && mt.ONE_WEEK === 10_080, 'MT mid');
    ensure(mt.TWO_WEEKS === 20_160 && mt.ONE_MONTH === 80_640, 'MT long');
  });
  tracker.callKey('GroupStatus', () => {
    const gs = client.GroupStatus;
    ensure(
      gs.Waiting === 'waiting' &&
        gs.Limited === 'limited' &&
        gs.Maxed === 'maxed' &&
        gs.Paused === 'paused',
      `GroupStatus mismatch: ${JSON.stringify(gs)}`
    );
  });
  tracker.callKey('SpanKind', () => {
    const sk = client.SpanKind;
    ensure(
      sk.INTERNAL === 0 &&
        sk.SERVER === 1 &&
        sk.CLIENT === 2 &&
        sk.PRODUCER === 3 &&
        sk.CONSUMER === 4,
      `SpanKind mismatch: ${JSON.stringify(sk)}`
    );
  });
  tracker.callKey('QueuePro', () => ensure(client.QueuePro === client.Queue, 'QueuePro'));
  tracker.callKey('WorkerPro', () => ensure(client.WorkerPro === client.Worker, 'WorkerPro'));
  tracker.callKey('QueueEventsPro', () =>
    ensure(client.QueueEventsPro === client.QueueEvents, 'QueueEventsPro')
  );
  tracker.callKey('MAX_FRAME_SIZE', () =>
    ensure(client.MAX_FRAME_SIZE === 64 * 1024 * 1024, 'MAX_FRAME_SIZE')
  );
  tracker.callKey('PROTOCOL_VERSION', () =>
    ensure(Number.isInteger(client.PROTOCOL_VERSION) && client.PROTOCOL_VERSION >= 1, 'PROTO_VER')
  );
  tracker.callKey('__version__', () => {
    ensure(/^\d+\.\d+\.\d+/.test(client.__version__), `Invalid __version__: ${client.__version__}`);
    const expected = resolveExpectedSdkVersion();
    if (expected) {
      ensure(client.__version__ === expected, `__version__ ${client.__version__} !== ${expected}`);
    }
  });
  tracker.callKey('defineConfig', () => {
    const cfg = { server: { tcpPort: 6789 }, auth: { tokens: ['tok'] } };
    ensure(client.defineConfig(cfg) === cfg, 'defineConfig identity');
  });
  tracker.callKey('noopLogger', () => {
    client.noopLogger.debug('d', { k: 1 });
    client.noopLogger.info('i');
    client.noopLogger.warn('w');
    client.noopLogger.error('e');
  });
  tracker.callKey('consoleLogger', () => {
    const logger = client.consoleLogger('error');
    logger.debug('filtered', { bigint: 1n });
    logger.info('filtered');
    logger.warn('filtered');
    ensure(typeof logger.error === 'function', 'consoleLogger.error missing');
  });

  const sharedPool = tracker.callKey('getSharedPool', () =>
    client.getSharedPool(
      conn ? { ...conn, poolSize: 1 } : { host: '127.0.0.1', port: 6789, poolSize: 1 }
    )
  );
  try {
    ensure(sharedPool instanceof client.TcpConnectionPool, 'getSharedPool type');
    if (conn) {
      await sharedPool.connect();
      ensure((await sharedPool.send({ cmd: 'Ping' })).ok === true, 'sharedPool Ping failed');
    }
    tracker.callKey('closeSharedTcpClient', () => client.closeSharedTcpClient());
    tracker.callKey('closeAllSharedPools', () => client.closeAllSharedPools());
    ensure(sharedPool.isClosed() === true, 'closeAllSharedPools did not close pool');
  } finally {
    client.closeSharedTcpClient();
    client.closeAllSharedPools();
  }

  const rateErr = tracker.call('Worker', 'RateLimitError', () => client.Worker.RateLimitError());
  ensure(rateErr instanceof client.RateLimitError, 'Worker.RateLimitError type');

  const queueName = `cert-static-${Date.now().toString(36)}-${Math.random().toString(36).slice(2, 7)}`;
  const queue = new client.Queue<{ v: number }>(
    queueName,
    conn ? { connection: { ...conn, poolSize: 1 } } : { embedded: true }
  );
  try {
    const created = await tracker.invoke('Job', 'create', () =>
      client.Job.create(queue, 'static-one', { v: 1 }, { group: { id: 'static-grp' } })
    );
    ensure(created.data.v === 1 && created.id.length > 0, 'Job.create failed');
    const bulk = await tracker.invoke('Job', 'createBulk', () =>
      client.Job.createBulk(queue, [
        { name: 'b1', data: { v: 2 } },
        { name: 'b2', data: { v: 3 } },
      ])
    );
    ensure(bulk.length === 2, 'Job.createBulk failed');
    const loaded = await tracker.invoke('Job', 'fromId', () =>
      client.Job.fromId(queue, created.id)
    );
    ensure(loaded?.id === created.id && loaded.data.v === 1, 'Job.fromId mismatch');
    ensure((await client.Job.fromId(queue, 'missing-static-id')) === undefined, 'Job.fromId miss');
    const revived = tracker.call('Job', 'fromJSON', () =>
      client.Job.fromJSON<{ v: number }>(queue, created.asJSON(), created.id)
    );
    ensure(revived.id === created.id && revived.data.v === 1, 'Job.fromJSON mismatch');
    const cloned = tracker.call('Job', 'fromJob', () => client.Job.fromJob(queue, created));
    ensure(
      cloned !== created &&
        cloned.id === created.id &&
        cloned.name === created.name &&
        cloned.data.v === 1 &&
        cloned.gid === 'static-grp' &&
        cloned.queueName === queue.name,
      'Job.fromJob mismatch'
    );
    await tracker.invoke('Job', 'addJobLog', () =>
      client.Job.addJobLog(queue, created.id, 'static-log-line')
    );
    const jobLogs = await queue.getJobLogs(created.id);
    ensure(
      jobLogs.logs.some((l) => l.includes('static-log-line')),
      'Job.addJobLog missing'
    );
  } finally {
    await queue.obliterateAsync().catch(() => {});
    queue.close();
  }

  tracker.callKey('shutdownManager', () => client.shutdownManager());
  return tracker;
}

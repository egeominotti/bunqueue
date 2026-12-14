/** Workerd certification route: top-level exports, errors, Backoffs, constants, embedded rejection. */

import {
  __version__,
  AuthError,
  Backoffs,
  BunqueueError,
  closeAllSharedPools,
  closeSharedTcpClient,
  CommandError,
  CommandTimeoutError,
  ConcurrencyPool,
  ConnectionClosedError,
  consoleLogger,
  defineConfig,
  DelayedError,
  getSharedPool,
  GroupMaxSizeExceededError,
  GroupStatus,
  isUnrecoverableError,
  MAX_FRAME_SIZE,
  MetricsTime,
  noopLogger,
  PROTOCOL_VERSION,
  Queue,
  QueueEvents,
  QueueEventsPro,
  QueuePro,
  RateLimitError,
  SerializationError,
  shutdownManager,
  SpanKind,
  TcpConnectionPool,
  UNRECOVERABLE_ERROR_BRAND,
  UnrecoverableError,
  WaitingChildrenError,
  WaitingError,
  Worker,
  WorkerPro,
} from 'bunqueue-client';
import { ensure, ensureEqual, tcpConn, uniq } from './cert-helpers.ts';
import { CertTracker } from './cert-tracker.ts';
import type { Env } from './routes-basic.ts';

function assertRangeError(fn: () => unknown, label: string): void {
  let caught: unknown;
  try {
    fn();
  } catch (err) {
    caught = err;
  }
  ensure(caught instanceof RangeError, `${label} must throw RangeError, got ${String(caught)}`);
}

export async function certExports(env: Env): Promise<Record<string, unknown>> {
  const tracker = new CertTracker('routes-cert-exports');
  const cause = new Error('root-cause');

  // SDK errors: check exact .name non-fatally so Bug #1 (BunqueueError2) surfaces cleanly
  // while still certifying all remaining top-level exports in the same pass.
  const sdkErrors = [
    ['BunqueueError', BunqueueError],
    ['AuthError', AuthError],
    ['CommandError', CommandError],
    ['CommandTimeoutError', CommandTimeoutError],
    ['ConnectionClosedError', ConnectionClosedError],
    ['GroupMaxSizeExceededError', GroupMaxSizeExceededError],
    ['SerializationError', SerializationError],
  ] as const;
  for (const [name, Ctor] of sdkErrors) {
    tracker.callKey(name, () => {
      const err = new Ctor(`${name}-msg`, { cause });
      ensure(err instanceof Ctor && err instanceof BunqueueError, `${name} instanceof`);
      ensure(err instanceof Error && err.cause === cause, `${name} Error/cause`);
      ensure(err.message === `${name}-msg`, `${name} message mismatch`);
      tracker.check(
        err.name === name,
        `${name} metadata: expected name "${name}", received "${err.name}"`
      );
    });
  }

  const canonicalErrors = [
    ['UnrecoverableError', UnrecoverableError],
    ['DelayedError', DelayedError],
    ['RateLimitError', RateLimitError],
    ['WaitingError', WaitingError],
    ['WaitingChildrenError', WaitingChildrenError],
  ] as const;
  for (const [name, Ctor] of canonicalErrors) {
    tracker.callKey(name, () => {
      const err = new Ctor(`${name}-msg`);
      ensure(err instanceof Ctor && err instanceof Error, `${name} instanceof`);
      ensure(err.name === name && err.message === `${name}-msg`, `${name} metadata`);
    });
  }

  const brand = tracker.recordValue('UNRECOVERABLE_ERROR_BRAND', UNRECOVERABLE_ERROR_BRAND);
  ensure(typeof brand === 'symbol' && brand === Symbol.for('bunqueue.unrecoverable'), 'brand bad');

  tracker.callKey('isUnrecoverableError', () => {
    const nativeUnrec = new UnrecoverableError('fatal');
    ensure((nativeUnrec as unknown as Record<symbol, unknown>)[brand] === true, 'brand missing');
    ensure(isUnrecoverableError(nativeUnrec) === true, 'native UnrecoverableError');
    ensure(isUnrecoverableError({ [brand]: true }) === true, 'branded cross-realm');
    ensure(
      isUnrecoverableError({ [Symbol.for('bunqueue.UnrecoverableError')]: true }) === true,
      'legacy branded'
    );
    ensure(
      isUnrecoverableError(Object.assign(new Error('x'), { name: 'UnrecoverableError' })) === true,
      'cross-realm Error name'
    );
    ensure(isUnrecoverableError(new Error('plain')) === false, 'plain Error');
    ensure(isUnrecoverableError(new DelayedError('later')) === false, 'DelayedError');
    ensure(isUnrecoverableError(null) === false, 'null');
  });

  tracker.call('Backoffs', 'normalize', () => {
    const fromNum = Backoffs.normalize(500);
    ensure(fromNum?.type === 'fixed' && fromNum.delay === 500, 'normalize(number)');
    const obj = { type: 'exponential', delay: 250, jitter: 0.25 };
    ensure(Backoffs.normalize(obj) === obj, 'normalize(obj)');
    ensure(Backoffs.normalize(undefined) === undefined, 'normalize(undefined)');
  });

  tracker.call('Backoffs', 'calculate', () => {
    const err = new Error('retry');
    ensure(Backoffs.calculate({ type: 'fixed', delay: 200 }, 3, err) === 200, 'fixed');
    ensure(Backoffs.calculate({ type: 'exponential', delay: 100 }, 1, err) === 100, 'exp1');
    ensure(Backoffs.calculate({ type: 'exponential', delay: 100 }, 2, err) === 200, 'exp2');
    ensure(Backoffs.calculate({ type: 'exponential', delay: 100 }, 3, err) === 400, 'exp3');
    ensure(Backoffs.calculate(undefined, 1, err) === undefined, 'undefined backoff');
    ensure(
      Backoffs.calculate({ type: 'custom', delay: 10 }, 3, err, undefined, (a) => a * 75) === 225,
      'custom backoff'
    );
    const fixedJitter = Backoffs.builtinStrategies.fixed(1_000, 0.4);
    const expJitter = Backoffs.builtinStrategies.exponential(500, 0.5);
    for (let i = 0; i < 16; i += 1) {
      const f = fixedJitter(1);
      ensure(f >= 600 && f <= 1_000, `fixed jitter out of range: ${f}`);
      const e = expJitter(2);
      ensure(e >= 500 && e <= 1_000, `exponential jitter out of range: ${e}`);
    }
    assertRangeError(() => Backoffs.builtinStrategies.fixed(100, -0.1), 'jitter < 0');
    assertRangeError(() => Backoffs.builtinStrategies.fixed(100, 1.1), 'jitter > 1');
    assertRangeError(() => Backoffs.builtinStrategies.exponential(100, Number.NaN), 'NaN');
  });

  tracker.callKey('MetricsTime', () => {
    ensure(MetricsTime.ONE_MINUTE === 1 && MetricsTime.FIVE_MINUTES === 5, 'MetricsTime short');
    ensure(MetricsTime.ONE_HOUR === 60 && MetricsTime.ONE_WEEK === 10_080, 'MetricsTime mid');
    ensure(
      MetricsTime.TWO_WEEKS === 20_160 && MetricsTime.ONE_MONTH === 80_640,
      'MetricsTime long'
    );
  });
  tracker.callKey('GroupStatus', () => {
    ensure(
      GroupStatus.Waiting === 'waiting' &&
        GroupStatus.Limited === 'limited' &&
        GroupStatus.Maxed === 'maxed' &&
        GroupStatus.Paused === 'paused',
      `GroupStatus mismatch: ${JSON.stringify(GroupStatus)}`
    );
  });
  tracker.callKey('SpanKind', () => {
    ensure(
      SpanKind.INTERNAL === 0 &&
        SpanKind.SERVER === 1 &&
        SpanKind.CLIENT === 2 &&
        SpanKind.PRODUCER === 3 &&
        SpanKind.CONSUMER === 4,
      `SpanKind mismatch: ${JSON.stringify(SpanKind)}`
    );
  });

  // ConcurrencyPool slot acquisition, FIFO queuing, AbortSignal, and idempotent release
  const pool = new ConcurrencyPool({ max: 2 });
  const poolState = () => ({ max: pool.max, active: pool.active, waiting: pool.waiting });
  const rel1 = tracker.call('ConcurrencyPool', 'tryAcquire', () => pool.tryAcquire());
  ensure(typeof rel1 === 'function', 'ConcurrencyPool.tryAcquire #1 returned null');
  ensureEqual(poolState(), { max: 2, active: 1, waiting: 0 }, 'ConcurrencyPool #1 state');
  const rel2 = pool.tryAcquire();
  ensure(typeof rel2 === 'function', 'ConcurrencyPool.tryAcquire #2 returned null');
  ensureEqual(poolState(), { max: 2, active: 2, waiting: 0 }, 'ConcurrencyPool #2 state');
  ensure(pool.tryAcquire() === null, 'ConcurrencyPool.tryAcquire must return null when full');
  const poolWaiter = tracker.invoke('ConcurrencyPool', 'acquire', () => pool.acquire());
  ensureEqual(poolState(), { max: 2, active: 2, waiting: 1 }, 'ConcurrencyPool waiter count');
  const ac = new AbortController();
  const abortedAcquire = pool.acquire(ac.signal);
  ac.abort(new Error('wk-pool-abort'));
  let abortErr = '';
  try {
    await abortedAcquire;
  } catch (err) {
    abortErr = err instanceof Error ? err.message : String(err);
  }
  ensure(abortErr === 'wk-pool-abort', `ConcurrencyPool abort mismatch: ${abortErr}`);
  rel1();
  rel1();
  const rel3 = await poolWaiter;
  ensureEqual(poolState(), { max: 2, active: 2, waiting: 0 }, 'ConcurrencyPool waiter handoff');
  rel2();
  rel3();
  ensureEqual(poolState(), { max: 2, active: 0, waiting: 0 }, 'ConcurrencyPool idle state');
  tracker.callKey('QueuePro', () => ensure(QueuePro === Queue, 'QueuePro'));
  tracker.callKey('WorkerPro', () => ensure(WorkerPro === Worker, 'WorkerPro'));
  tracker.callKey('QueueEventsPro', () => ensure(QueueEventsPro === QueueEvents, 'QueueEventsPro'));
  tracker.callKey('MAX_FRAME_SIZE', () =>
    ensure(MAX_FRAME_SIZE === 64 * 1024 * 1024, 'MAX_FRAME_SIZE')
  );
  tracker.callKey('PROTOCOL_VERSION', () =>
    ensure(Number.isInteger(PROTOCOL_VERSION) && PROTOCOL_VERSION >= 1, 'PROTOCOL_VERSION')
  );
  tracker.callKey('__version__', () =>
    ensure(/^\d+\.\d+\.\d+/.test(__version__), `Invalid __version__: ${__version__}`)
  );
  tracker.callKey('defineConfig', () => {
    const cfg = { server: { tcpPort: 6789 }, auth: { tokens: ['tok'] } };
    ensure(defineConfig(cfg) === cfg, 'defineConfig identity');
  });
  tracker.callKey('noopLogger', () => {
    noopLogger.debug('d', { k: 1 });
    noopLogger.info('i');
    noopLogger.warn('w');
    noopLogger.error('e');
  });
  tracker.callKey('consoleLogger', () => {
    const logger = consoleLogger('error');
    logger.debug('filtered', { bigint: 1n });
    logger.info('filtered');
    logger.warn('filtered');
    ensure(typeof logger.error === 'function', 'consoleLogger.error missing');
  });

  const sharedPool = tracker.callKey('getSharedPool', () => getSharedPool(tcpConn(env)));
  try {
    ensure(sharedPool instanceof TcpConnectionPool, 'getSharedPool type');
    await sharedPool.connect();
    ensure((await sharedPool.send({ cmd: 'Ping' })).ok === true, 'sharedPool Ping failed');
    tracker.callKey('closeSharedTcpClient', () => closeSharedTcpClient());
    tracker.callKey('closeAllSharedPools', () => closeAllSharedPools());
    ensure(sharedPool.isClosed() === true, 'closeAllSharedPools did not close pool');
  } finally {
    closeSharedTcpClient();
    closeAllSharedPools();
  }

  tracker.callKey('shutdownManager', () => shutdownManager());

  // Non-Bun embedded: true rejection proof inside real workerd
  let embeddedQueue: Queue | null = null;
  let embeddedErr = '';
  try {
    embeddedQueue = new Queue(uniq('emb-reject'), { embedded: true });
    await embeddedQueue.add('reject-me', { ok: false });
  } catch (err) {
    embeddedErr = err instanceof Error ? err.message : String(err);
  } finally {
    embeddedQueue?.close();
  }
  ensure(
    /Embedded mode requires Bun/i.test(embeddedErr),
    `embedded: true must reject in workerd, got: ${embeddedErr}`
  );

  return { records: tracker.toJSON(), errors: tracker.errors };
}

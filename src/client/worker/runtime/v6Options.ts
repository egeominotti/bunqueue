import { assertPositiveSafeInteger } from '../../../domain/types/group';
import { EventType } from '../../../domain/types/queue';
import { assertDuration, describeValue } from '../../../shared/durations';
import { resolvePrefixKey } from '../../jobPrefix';
import { coerceNumericString, isFiniteNumber } from '../../tcp/numeric';
import type { ConnectionOptions, Job, WorkerOptions } from '../../types';
import type { MetricsOptions } from '../../types/worker';
import { getSharedManager } from '../../manager';
import { TcpEventSubscription } from '../../queue-events/tcpSubscription';
import type { TcpConnection } from '../types';

export interface ResolvedWorkerV6Options {
  readonly dataPath?: string;
  readonly prefix?: string;
  readonly maxStartedAttempts?: number;
  readonly maximumRateLimitDelay?: number;
  readonly stalledInterval?: number;
  readonly runRetryDelay?: number;
  readonly metrics?: MetricsOptions;
  readonly useWorkerThreads?: boolean;
  readonly workerForkOptions?: Record<string, unknown>;
  readonly workerThreadsOptions?: Record<string, unknown>;
}

function assertPlainRecordOption(
  value: unknown,
  name: string
): Record<string, unknown> | undefined {
  if (value === undefined) return undefined;
  if (typeof value !== 'object' || value === null || Array.isArray(value)) {
    throw new TypeError(`Worker: ${name} must be a plain object`);
  }
  return { ...(value as Record<string, unknown>) };
}

function resolveMetricsOption(raw: unknown): MetricsOptions | undefined {
  if (raw === undefined) return undefined;
  if (typeof raw !== 'object' || raw === null || Array.isArray(raw)) {
    throw new TypeError('Worker: metrics must be an object with positive maxDataPoints');
  }
  const maxDataPoints = coerceNumericString((raw as { maxDataPoints?: unknown }).maxDataPoints);
  if (!isFiniteNumber(maxDataPoints) || maxDataPoints <= 0) {
    const msg = `Worker: metrics.maxDataPoints must be a positive finite number (got ${describeValue(maxDataPoints)})`;
    throw typeof maxDataPoints === 'number' ? new RangeError(msg) : new TypeError(msg);
  }
  return { maxDataPoints };
}

export function resolveWorkerV6Options(options: WorkerOptions): ResolvedWorkerV6Options {
  if (options.maxStartedAttempts !== undefined) {
    assertPositiveSafeInteger(options.maxStartedAttempts, 'Worker: maxStartedAttempts');
  }
  const maximumRateLimitDelay =
    options.maximumRateLimitDelay !== undefined
      ? assertDuration(
          coerceNumericString(options.maximumRateLimitDelay),
          'Worker: maximumRateLimitDelay',
          { min: 1 }
        )
      : undefined;
  const stalledInterval =
    options.stalledInterval !== undefined
      ? assertDuration(coerceNumericString(options.stalledInterval), 'Worker: stalledInterval', {
          min: 1,
        })
      : undefined;
  const runRetryDelay =
    options.runRetryDelay !== undefined
      ? assertDuration(coerceNumericString(options.runRetryDelay), 'Worker: runRetryDelay', {
          min: 1,
        })
      : undefined;
  const metrics = resolveMetricsOption(options.metrics);
  if (options.useWorkerThreads !== undefined && typeof options.useWorkerThreads !== 'boolean') {
    throw new TypeError('Worker: useWorkerThreads must be a boolean');
  }
  const workerForkOptions = assertPlainRecordOption(options.workerForkOptions, 'workerForkOptions');
  const workerThreadsOptions = assertPlainRecordOption(
    options.workerThreadsOptions,
    'workerThreadsOptions'
  );
  const rawPrefix = resolvePrefixKey(options);
  return {
    ...(options.dataPath !== undefined ? { dataPath: options.dataPath } : {}),
    ...(rawPrefix.length > 0 ? { prefix: rawPrefix } : {}),
    ...(options.maxStartedAttempts !== undefined
      ? { maxStartedAttempts: options.maxStartedAttempts }
      : {}),
    ...(maximumRateLimitDelay !== undefined ? { maximumRateLimitDelay } : {}),
    ...(stalledInterval !== undefined ? { stalledInterval } : {}),
    ...(runRetryDelay !== undefined ? { runRetryDelay } : {}),
    ...(metrics !== undefined ? { metrics } : {}),
    ...(options.useWorkerThreads !== undefined
      ? { useWorkerThreads: options.useWorkerThreads }
      : {}),
    ...(workerForkOptions !== undefined ? { workerForkOptions } : {}),
    ...(workerThreadsOptions !== undefined ? { workerThreadsOptions } : {}),
  };
}

export async function executeWorkerRateLimitGroup<T, N extends string>(params: {
  embedded: boolean;
  tcp: TcpConnection | null;
  queueKey: string;
  job: Job<T, unknown, N>;
  duration: number;
}): Promise<void> {
  const { embedded, tcp, queueKey, job, duration } = params;
  const groupId = job.opts.group?.id;
  if (groupId === undefined) throw new Error('Cannot rate limit a job without a group');
  if (!Number.isSafeInteger(duration) || duration <= 0) {
    throw new Error('duration must be a positive safe integer');
  }
  if (embedded) {
    await getSharedManager().rateLimitGroup(queueKey, String(groupId), duration);
  } else {
    if (!tcp) throw new Error('TCP connection is unavailable for group rate limiting');
    const response = await tcp.send({
      cmd: 'RateLimitGroup',
      queue: queueKey,
      groupId: String(groupId),
      duration,
    });
    if (!response.ok) throw new Error(String(response.error ?? 'Group rate limiting failed'));
  }
  await job.moveToWait(job.token);
}

export function computeRateLimitPollDelay(waitTime: number, maxDelay?: number): number {
  return maxDelay !== undefined
    ? Math.min(Math.max(waitTime, 1), maxDelay)
    : Math.max(waitTime, 10);
}

export function computePullErrorDelay(
  consecutiveErrors: number,
  runRetryDelay: number | undefined,
  baseBackoffMs: number,
  maxBackoffMs: number
): number {
  if (runRetryDelay !== undefined) return runRetryDelay;
  return Math.min(baseBackoffMs * Math.pow(2, consecutiveErrors - 1), maxBackoffMs);
}

export function subscribeWorkerStalledEvents(params: {
  embedded: boolean;
  queueKey: string;
  connection?: ConnectionOptions;
  onStalled: (jobId: string) => void;
  onError: (error: Error) => void;
  clearSubscription: (sub: TcpEventSubscription) => void;
}): { unsubscribe: () => void; subscription: TcpEventSubscription | null } {
  const handleEvent = (event: { queue: string; eventType: EventType; jobId: string }) => {
    if (event.queue === params.queueKey && event.eventType === EventType.Stalled) {
      params.onStalled(event.jobId);
    }
  };
  if (params.embedded) {
    return { unsubscribe: getSharedManager().subscribe(handleEvent), subscription: null };
  }
  const subscription = new TcpEventSubscription({
    connection: params.connection,
    queue: params.queueKey,
    eventTypes: [EventType.Stalled],
    onEvent: handleEvent,
    onError: params.onError,
  });
  return {
    subscription,
    unsubscribe: () => {
      subscription.close();
      params.clearSubscription(subscription);
    },
  };
}

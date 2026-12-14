/**
 * Low-level fault-isolated primitives for interacting with user-provided `Telemetry` hooks.
 *
 * Every hook call is error-isolated so a throwing user `Telemetry` implementation can
 * never fail job enqueueing/processing or mask a processor's own thrown error.
 */

import type {
  Attributes,
  AttributeValue,
  Counter,
  Exception,
  Histogram,
  Meter,
  Span,
  SpanOptions,
  Telemetry,
} from './telemetry';

export interface ContextHolder<C = unknown> {
  readonly value: C | undefined;
  readonly ok: boolean;
}

interface CachedMeterInstruments {
  completedCounter?: Counter;
  failedCounter?: Counter;
  durationHistogram?: Histogram;
}

const CONTROL_FLOW_ERROR_NAMES = new Set([
  'DelayedError',
  'RateLimitError',
  'WaitingError',
  'WaitingChildrenError',
]);

const meterCache = new WeakMap<Meter, CachedMeterInstruments>();

export function isControlFlowException(error: unknown): boolean {
  return (
    typeof error === 'object' &&
    error !== null &&
    typeof (error as { name?: unknown }).name === 'string' &&
    CONTROL_FLOW_ERROR_NAMES.has((error as { name: string }).name)
  );
}

function toException(error: unknown): Exception {
  if (error instanceof Error || typeof error === 'string') return error;
  if (typeof error === 'object' && error !== null) {
    const obj = error as Record<string, unknown>;
    if (
      typeof obj.message === 'string' ||
      typeof obj.name === 'string' ||
      typeof obj.code === 'string' ||
      typeof obj.code === 'number'
    ) {
      return obj as Exception;
    }
  }
  return String(error);
}

export function safeActive<C>(telemetry: Telemetry<C>): ContextHolder<C> {
  try {
    return { value: telemetry.contextManager.active(), ok: true };
  } catch {
    return { value: undefined, ok: false };
  }
}

export function safeStartSpan<C>(
  telemetry: Telemetry<C>,
  name: string,
  options: SpanOptions,
  parent: ContextHolder<C>
): Span<C> | null {
  try {
    return parent.ok
      ? telemetry.tracer.startSpan(name, options, parent.value)
      : telemetry.tracer.startSpan(name, options);
  } catch {
    return null;
  }
}

export function safeSetSpanOnContext<C>(
  span: Span<C> | null,
  base: ContextHolder<C>
): ContextHolder<C> {
  if (!span || !base.ok) return base;
  try {
    return { value: span.setSpanOnContext(base.value as C), ok: true };
  } catch {
    return base;
  }
}

export function safeGetMetadata<C>(
  telemetry: Telemetry<C>,
  ctx: ContextHolder<C>
): string | undefined {
  if (!ctx.ok) return undefined;
  try {
    const cm = telemetry.contextManager;
    const fn =
      typeof cm.getMetadataFromContext === 'function'
        ? cm.getMetadataFromContext
        : typeof cm.getMetadata === 'function'
          ? cm.getMetadata
          : undefined;
    if (!fn) return undefined;
    const raw = fn.call(cm, ctx.value as C);
    return typeof raw === 'string' && raw.length > 0 ? raw : undefined;
  } catch {
    return undefined;
  }
}

export function safeFromMetadata<C>(
  telemetry: Telemetry<C>,
  base: ContextHolder<C>,
  metadata: string | undefined
): ContextHolder<C> {
  if (!base.ok || !metadata) return base;
  try {
    return { value: telemetry.contextManager.fromMetadata(base.value as C, metadata), ok: true };
  } catch {
    return base;
  }
}

export function safeSetAttribute<C>(
  span: Span<C> | null,
  key: string,
  value: AttributeValue
): void {
  if (!span) return;
  try {
    span.setAttribute(key, value);
  } catch {
    // Faulty span hook must never disrupt caller execution.
  }
}

export function safeRecordException<C>(span: Span<C> | null, error: unknown): void {
  if (!span) return;
  try {
    span.recordException(toException(error));
  } catch {
    // Faulty span hook must never mask the real error.
  }
}

export function safeEndSpan<C>(span: Span<C> | null): void {
  if (!span) return;
  try {
    span.end();
  } catch {
    // Faulty span hook must never break settlement.
  }
}

function getMeterInstruments(telemetry: Telemetry): CachedMeterInstruments | null {
  let meter: Meter | undefined;
  try {
    meter = telemetry.meter;
  } catch {
    return null;
  }
  if (!meter || typeof meter !== 'object') return null;
  let cached = meterCache.get(meter);
  if (!cached) {
    cached = {};
    try {
      cached.completedCounter = meter.createCounter('bunqueue.jobs.completed', {
        description: 'Total number of completed jobs',
        unit: '1',
      });
    } catch {}
    try {
      cached.failedCounter = meter.createCounter('bunqueue.jobs.failed', {
        description: 'Total number of failed jobs',
        unit: '1',
      });
    } catch {}
    try {
      cached.durationHistogram = meter.createHistogram('bunqueue.job.duration', {
        description: 'Job execution duration in milliseconds',
        unit: 'ms',
      });
    } catch {}
    meterCache.set(meter, cached);
  }
  return cached;
}

export function safeRecordMetrics(
  telemetry: Telemetry,
  queueName: string,
  jobName: string,
  status: 'completed' | 'failed',
  durationMs: number
): void {
  const instruments = getMeterInstruments(telemetry);
  if (!instruments) return;
  const attrs: Attributes = { 'bunqueue.queue.name': queueName, 'bunqueue.job.name': jobName };
  try {
    if (status === 'completed') instruments.completedCounter?.add(1, attrs);
    else instruments.failedCounter?.add(1, attrs);
  } catch {}
  try {
    instruments.durationHistogram?.record(Math.max(0, durationMs), {
      ...attrs,
      'bunqueue.job.status': status,
    });
  } catch {}
}

function silenceForeignPromise(value: unknown, owned: unknown): void {
  if (
    value !== owned &&
    value !== null &&
    (typeof value === 'object' || typeof value === 'function')
  ) {
    try {
      const then = (value as PromiseLike<unknown>).then;
      if (typeof then === 'function') {
        then.call(value, undefined, () => undefined);
      }
    } catch {
      // Faulty thenable must not disrupt execution.
    }
  }
}

/** Run `fn` inside `contextManager.with`, isolating hook throws without masking `fn` errors. */
export function runInContext<C, R>(
  telemetry: Telemetry<C>,
  ctx: ContextHolder<C>,
  fn: () => Promise<R> | R
): Promise<R> {
  if (!ctx.ok) {
    try {
      return Promise.resolve(fn());
    } catch (err) {
      return Promise.reject(err);
    }
  }
  let invoked = false;
  let fnResult: Promise<R> | R | undefined;
  let fnThrew = false;
  let fnError: unknown;
  let withResult: unknown;
  try {
    withResult = telemetry.contextManager.with(ctx.value as C, () => {
      if (invoked) {
        if (fnThrew) throw fnError;
        return fnResult as R;
      }
      invoked = true;
      try {
        fnResult = fn();
        return fnResult;
      } catch (err) {
        fnThrew = true;
        fnError = err;
        throw err;
      }
    });
  } catch {
    if (fnThrew) return Promise.reject(fnError);
  }
  if (fnThrew) {
    silenceForeignPromise(withResult, fnResult);
    return Promise.reject(fnError);
  }
  if (!invoked) {
    silenceForeignPromise(withResult, undefined);
    invoked = true;
    try {
      fnResult = fn();
      return Promise.resolve(fnResult);
    } catch (err) {
      fnThrew = true;
      fnError = err;
      return Promise.reject(err);
    }
  }
  silenceForeignPromise(withResult, fnResult);
  return Promise.resolve(fnResult as R | PromiseLike<R>);
}

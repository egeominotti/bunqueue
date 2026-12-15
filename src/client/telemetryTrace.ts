/**
 * Fault-isolated tracing and context primitives for pluggable `Telemetry` hooks.
 */

import type {
  AttributeValue,
  ContextManager,
  Exception,
  Span,
  SpanKind,
  SpanOptions,
  Telemetry,
  Tracer,
} from './telemetry';
import { TelemetryAttributes } from './telemetryConstants';

export interface ContextHolder<C = unknown> {
  readonly value: C | undefined;
  readonly ok: boolean;
}

const CONTROL_FLOW_ERROR_NAMES = new Set([
  'DelayedError',
  'RateLimitError',
  'WaitingError',
  'WaitingChildrenError',
]);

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

function invokeInContext<C, R>(cm: ContextManager<C>, ctx: C, fn: () => R): R {
  let invoked = false;
  let fnResult: R | undefined;
  let fnThrew = false;
  let fnError: unknown;
  let withResult: unknown;
  try {
    withResult = cm.with(ctx, () => {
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
    if (fnThrew) throw fnError;
  }
  if (fnThrew) {
    silenceForeignPromise(withResult, fnResult);
    throw fnError;
  }
  if (!invoked) {
    silenceForeignPromise(withResult, undefined);
    return fn();
  }
  silenceForeignPromise(withResult, fnResult);
  return fnResult as R;
}

/** Run `fn` inside `contextManager.with`, isolating hook throws without masking `fn` errors. */
export function runInContext<C, R>(
  telemetry: Telemetry<C>,
  ctx: ContextHolder<C>,
  fn: () => Promise<R> | R
): Promise<R> {
  let cm: ContextManager<C> | undefined;
  if (ctx.ok) {
    try {
      cm = telemetry.contextManager;
    } catch {
      cm = undefined;
    }
  }
  try {
    return Promise.resolve(cm ? invokeInContext(cm, ctx.value as C, fn) : fn());
  } catch (err) {
    return Promise.reject(err);
  }
}

/** Execute `callback` detached from any active trace context when `contextManager.root()` exists. */
export function withDetachedContext<T>(
  telemetry: { readonly contextManager: ContextManager } | undefined,
  callback: () => T
): T {
  let cm: ContextManager | undefined;
  let hasRoot = false;
  let rootCtx: unknown;
  try {
    cm = telemetry?.contextManager;
    if (cm && typeof cm.root === 'function') {
      rootCtx = cm.root();
      hasRoot = true;
    }
  } catch {
    return callback();
  }
  if (!cm || !hasRoot) return callback();
  return invokeInContext(cm, rootCtx, callback);
}

/** Run an operation inside a fault-isolated span and propagate trace metadata cleanly. */
export async function trace<T>(
  telemetry: { readonly contextManager: ContextManager; readonly tracer: Tracer } | undefined,
  spanKind: SpanKind,
  queueName: string,
  operation: string,
  destination: string,
  callback: (span?: Span, dstPropagationMetadata?: string) => T | Promise<T>,
  srcPropagationMetadata?: string
): Promise<T> {
  if (!telemetry) {
    return await callback();
  }
  const parent = safeFromMetadata(telemetry, safeActive(telemetry), srcPropagationMetadata);
  const span = safeStartSpan(
    telemetry,
    `${operation} ${destination}`,
    {
      kind: spanKind,
      attributes: {
        [TelemetryAttributes.QueueName]: queueName,
        [TelemetryAttributes.QueueOperation]: operation,
      },
    },
    parent
  );
  try {
    const spanCtx = safeSetSpanOnContext(span, parent);
    const dstPropagationMetadata = safeGetMetadata(telemetry, spanCtx);
    return await runInContext(telemetry, spanCtx, () =>
      callback(span ?? undefined, dstPropagationMetadata)
    );
  } catch (err) {
    if (!isControlFlowException(err)) {
      safeRecordException(span, err);
    }
    throw err;
  } finally {
    safeEndSpan(span);
  }
}

/**
 * Pluggable OpenTelemetry-compatible Telemetry Interfaces (Zero Runtime Dependencies).
 *
 * Structural duck-typed interfaces compatible with OpenTelemetry (`@opentelemetry/api`)
 * and `bullmq-otel` adapters without adding any runtime dependency to bunqueue.
 */

export const SpanKind = {
  INTERNAL: 0,
  SERVER: 1,
  CLIENT: 2,
  PRODUCER: 3,
  CONSUMER: 4,
} as const;

export type SpanKind = (typeof SpanKind)[keyof typeof SpanKind];

export type AttributeValue =
  | string
  | number
  | boolean
  | Array<string | null | undefined>
  | Array<number | null | undefined>
  | Array<boolean | null | undefined>;

export type Attributes = Record<string, AttributeValue | undefined>;

export type TimeInput = number | [number, number] | Date;

export type Exception =
  Error | { code?: string | number; message?: string; name?: string; stack?: string } | string;

export interface SpanOptions {
  kind?: SpanKind;
  attributes?: Attributes;
  startTime?: TimeInput;
  root?: boolean;
}

export interface Span<Context = unknown> {
  setSpanOnContext(context: Context): Context;
  setAttribute(key: string, value: AttributeValue): void;
  setAttributes(attributes: Attributes): void;
  addEvent(name: string, attributes?: Attributes): void;
  recordException(exception: Exception, time?: TimeInput): void;
  end(): void;
}

export interface Tracer<Context = unknown> {
  startSpan(name: string, options?: SpanOptions, context?: Context): Span<Context>;
}

export interface ContextManager<Context = unknown> {
  with<T>(context: Context, fn: () => T): T;
  active(): Context;
  /** Return the root (empty/detached) context when supported by the adapter. */
  root?(): Context;
  /** Serialize context into trace propagation metadata (bunqueue/OTel naming). */
  getMetadataFromContext?(context: Context): string;
  /** BullMQ-compatible alias for `getMetadataFromContext`. */
  getMetadata?(context: Context): string;
  fromMetadata(activeContext: Context, metadata: string): Context;
}

export interface Counter {
  add(value: number, attributes?: Attributes): void;
}

export interface Histogram {
  record(value: number, attributes?: Attributes): void;
}

export interface Gauge {
  record(value: number, attributes?: Attributes): void;
}

export interface Meter {
  createCounter(name: string, options?: { description?: string; unit?: string }): Counter;
  createHistogram(name: string, options?: { description?: string; unit?: string }): Histogram;
  createGauge?(name: string, options?: { description?: string; unit?: string }): Gauge;
}

export interface Telemetry<Context = unknown> {
  readonly tracer: Tracer<Context>;
  readonly contextManager: ContextManager<Context>;
  readonly meter?: Meter;
}

export interface TelemetryJobOptions {
  /** Serialized parent trace context metadata propagated across persistence & workers. */
  metadata?: string;
  /** When true, skip injecting active trace context metadata when enqueueing the job. */
  omitContext?: boolean;
}

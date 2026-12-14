/**
 * Producer OpenTelemetry helpers for Queue and FlowProducer, plus consumer helper re-exports.
 */

import type { JobOptions } from './types/options';
import { SpanKind, type Attributes, type Telemetry, type TelemetryJobOptions } from './telemetry';
import {
  runInContext,
  safeActive,
  safeEndSpan,
  safeGetMetadata,
  safeRecordException,
  safeSetAttribute,
  safeSetSpanOnContext,
  safeStartSpan,
} from './telemetryCore';

export {
  startSandboxedSpan,
  traceConsumerProcess,
  type ActiveConsumerSpan,
  type ConsumerJobMeta,
  type ConsumerOutcome,
  type ConsumerTraceOptions,
} from './telemetryConsumer';

interface FlowNodeLike {
  readonly queueName?: string;
  readonly name?: string;
  readonly opts?: JobOptions;
  readonly children?: unknown[];
}

function injectJobOptsMetadata(
  opts: JobOptions | undefined,
  metadata: string | undefined,
  defaultTelemetry?: TelemetryJobOptions
): JobOptions | undefined {
  if (!metadata) return opts;
  const omit = opts?.telemetry?.omitContext ?? defaultTelemetry?.omitContext === true;
  const existing = opts?.telemetry?.metadata ?? defaultTelemetry?.metadata;
  if (omit || existing !== undefined) return opts;
  return { ...opts, telemetry: { ...opts?.telemetry, metadata } };
}

/** Wrap `Queue.add` in a PRODUCER span and inject trace metadata into cloned job options. */
export function traceProducerAdd<J extends { readonly id: string }>(
  telemetry: Telemetry | undefined,
  queueName: string,
  jobName: string,
  opts: JobOptions | undefined,
  defaultTelemetry: TelemetryJobOptions | undefined,
  run: (effectiveOpts: JobOptions | undefined) => Promise<J>
): Promise<J> {
  if (!telemetry) return run(opts);
  const parent = safeActive(telemetry);
  const span = safeStartSpan(
    telemetry,
    `add ${queueName}.${jobName}`,
    {
      kind: SpanKind.PRODUCER,
      attributes: { 'bunqueue.queue.name': queueName, 'bunqueue.job.name': jobName },
    },
    parent
  );
  return (async () => {
    try {
      const spanCtx = safeSetSpanOnContext(span, parent);
      const effectiveOpts = injectJobOptsMetadata(
        opts,
        safeGetMetadata(telemetry, spanCtx),
        defaultTelemetry
      );
      const job = await runInContext(telemetry, spanCtx, () => run(effectiveOpts));
      if (job && typeof job.id === 'string') safeSetAttribute(span, 'bunqueue.job.id', job.id);
      return job;
    } catch (err) {
      safeRecordException(span, err);
      throw err;
    } finally {
      safeEndSpan(span);
    }
  })();
}

/** Wrap `Queue.addBulk` in a PRODUCER span and inject trace metadata into each job's cloned opts. */
export function traceProducerAddBulk<
  E extends { name: string; data: unknown; opts?: JobOptions },
  R extends readonly unknown[],
>(
  telemetry: Telemetry | undefined,
  queueName: string,
  jobs: E[],
  defaultTelemetry: TelemetryJobOptions | undefined,
  run: (tracedJobs: E[]) => Promise<R>
): Promise<R> {
  if (!telemetry) return run(jobs);
  const parent = safeActive(telemetry);
  const span = safeStartSpan(
    telemetry,
    `addBulk ${queueName}`,
    {
      kind: SpanKind.PRODUCER,
      attributes: {
        'bunqueue.queue.name': queueName,
        'bunqueue.batch.size': Array.isArray(jobs) ? jobs.length : 0,
      },
    },
    parent
  );
  return (async () => {
    try {
      const spanCtx = safeSetSpanOnContext(span, parent);
      const metadata = safeGetMetadata(telemetry, spanCtx);
      const tracedJobs =
        metadata && Array.isArray(jobs)
          ? jobs.map((job) => {
              if (!job || typeof job !== 'object') return job;
              const nextOpts = injectJobOptsMetadata(job.opts, metadata, defaultTelemetry);
              return nextOpts === job.opts ? job : { ...job, opts: nextOpts };
            })
          : jobs;
      const added = await runInContext(telemetry, spanCtx, () => run(tracedJobs));
      safeSetAttribute(span, 'bunqueue.jobs.count', added.length);
      return added;
    } catch (err) {
      safeRecordException(span, err);
      throw err;
    } finally {
      safeEndSpan(span);
    }
  })();
}

function cloneFlowWithMetadata<F>(
  node: F,
  metadata: string,
  defaultTelemetry: TelemetryJobOptions | undefined,
  queuesOptions: Record<string, Omit<Partial<JobOptions>, 'jobId'>> | undefined,
  clones: WeakMap<object, unknown>
): F {
  if (!node || typeof node !== 'object' || Array.isArray(node)) return node;
  const key = node as object;
  if (clones.has(key)) return clones.get(key) as F;
  const clone: Record<string, unknown> = { ...(node as Record<string, unknown>) };
  clones.set(key, clone);
  const flowNode = node as unknown as FlowNodeLike;
  const qOpts =
    typeof flowNode.queueName === 'string' &&
    queuesOptions &&
    Object.hasOwn(queuesOptions, flowNode.queueName)
      ? queuesOptions[flowNode.queueName]
      : undefined;
  const nextOpts = injectJobOptsMetadata(
    flowNode.opts,
    metadata,
    qOpts?.telemetry ?? defaultTelemetry
  );
  if (nextOpts !== undefined) clone.opts = nextOpts;
  if (Array.isArray(flowNode.children)) {
    clone.children = flowNode.children.map((child) =>
      cloneFlowWithMetadata(child, metadata, defaultTelemetry, queuesOptions, clones)
    );
  }
  return clone as F;
}

/** Wrap `FlowProducer.add` / `addBulk` in a PRODUCER span and inject metadata across all nodes. */
export function traceFlowAdd<F, R>(
  telemetry: Telemetry | undefined,
  operationName: string,
  flows: F[],
  defaultTelemetry: TelemetryJobOptions | undefined,
  queuesOptions: Record<string, Omit<Partial<JobOptions>, 'jobId'>> | undefined,
  run: (tracedFlows: F[]) => Promise<R>
): Promise<R> {
  if (!telemetry) return run(flows);
  const parent = safeActive(telemetry);
  let attrs: Attributes = { 'bunqueue.flow.roots': Array.isArray(flows) ? flows.length : 0 };
  try {
    const first =
      Array.isArray(flows) && flows.length === 1 && flows[0] && typeof flows[0] === 'object'
        ? (flows[0] as unknown as FlowNodeLike)
        : undefined;
    attrs = {
      ...attrs,
      ...(typeof first?.queueName === 'string' ? { 'bunqueue.queue.name': first.queueName } : {}),
      ...(typeof first?.name === 'string' ? { 'bunqueue.job.name': first.name } : {}),
    };
  } catch {}
  const span = safeStartSpan(
    telemetry,
    operationName,
    { kind: SpanKind.PRODUCER, attributes: attrs },
    parent
  );
  return (async () => {
    try {
      const spanCtx = safeSetSpanOnContext(span, parent);
      const metadata = safeGetMetadata(telemetry, spanCtx);
      const clones = new WeakMap<object, unknown>();
      const tracedFlows =
        metadata && Array.isArray(flows)
          ? flows.map((f) =>
              cloneFlowWithMetadata(f, metadata, defaultTelemetry, queuesOptions, clones)
            )
          : flows;
      return await runInContext(telemetry, spanCtx, () => run(tracedFlows));
    } catch (err) {
      safeRecordException(span, err);
      throw err;
    } finally {
      safeEndSpan(span);
    }
  })();
}

/**
 * Low-level fault-isolated primitives for interacting with user-provided `Telemetry` hooks.
 *
 * Every hook call is error-isolated so a throwing user `Telemetry` implementation can
 * never fail job enqueueing/processing or mask a processor's own thrown error.
 */

import type { Attributes, Counter, Gauge, Histogram, Meter, Telemetry } from './telemetry';
import { MetricNames, TelemetryAttributes } from './telemetryConstants';

export {
  isControlFlowException,
  runInContext,
  safeActive,
  safeEndSpan,
  safeFromMetadata,
  safeGetMetadata,
  safeRecordException,
  safeSetAttribute,
  safeSetSpanOnContext,
  safeStartSpan,
  trace,
  withDetachedContext,
  type ContextHolder,
} from './telemetryTrace';

interface CachedMeterInstruments {
  completedCounter?: Counter;
  failedCounter?: Counter;
  durationHistogram?: Histogram;
  queueJobsGauge?: Gauge;
}

const meterCache = new WeakMap<Meter, CachedMeterInstruments>();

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
      cached.completedCounter = meter.createCounter(MetricNames.JobsCompleted, {
        description: 'Total number of completed jobs',
        unit: '1',
      });
    } catch {}
    try {
      cached.failedCounter = meter.createCounter(MetricNames.JobsFailed, {
        description: 'Total number of failed jobs',
        unit: '1',
      });
    } catch {}
    try {
      cached.durationHistogram = meter.createHistogram(MetricNames.JobDuration, {
        description: 'Job execution duration in milliseconds',
        unit: 'ms',
      });
    } catch {}
    try {
      cached.queueJobsGauge = meter.createGauge?.(MetricNames.QueueJobsCount, {
        description: 'Current number of jobs in queue by state',
        unit: '1',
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
  const attrs: Attributes = {
    [TelemetryAttributes.QueueName]: queueName,
    [TelemetryAttributes.JobName]: jobName,
  };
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

/** Record per-state queue job counts onto the optional meter gauge with full fault isolation. */
export function safeRecordQueueJobCounts(
  telemetry: Telemetry | undefined,
  queueName: string,
  counts: Record<string, number>
): void {
  if (!telemetry || !counts || typeof counts !== 'object') return;
  const instruments = getMeterInstruments(telemetry);
  const gauge = instruments?.queueJobsGauge;
  if (!gauge) return;
  let entries: Array<[string, number]>;
  try {
    entries = Object.entries(counts);
  } catch {
    return;
  }
  for (const [state, count] of entries) {
    if (typeof count !== 'number' || !Number.isFinite(count)) continue;
    try {
      gauge.record(count, {
        [TelemetryAttributes.QueueName]: queueName,
        [TelemetryAttributes.QueueJobsState]: state,
      });
    } catch {}
  }
}

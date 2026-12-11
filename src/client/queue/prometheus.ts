import type { JobCounts } from './operations/counts';
import type { QueueMetrics, QueueMetricType } from '../../domain/types/metrics';

const PROMETHEUS_LABEL_KEY_RE = /^[a-zA-Z_][a-zA-Z0-9_]*$/;

function escapePrometheusLabelValue(value: string): string {
  return String(value).replace(/\\/g, '\\\\').replace(/"/g, '\\"').replace(/\n/g, '\\n');
}

function assertPrometheusLabelKey(key: string): string {
  if (!PROMETHEUS_LABEL_KEY_RE.test(key)) {
    throw new Error(`Invalid Prometheus label name: ${key}`);
  }
  return key;
}

export interface PrometheusExportSource {
  readonly name: string;
  getJobCountsAsync(): Promise<JobCounts>;
  getMetrics(type: QueueMetricType, start?: number, end?: number): Promise<QueueMetrics>;
}

/**
 * Export per-queue metrics in BullMQ v5 Prometheus text exposition format.
 */
export async function exportQueuePrometheusMetrics(
  source: PrometheusExportSource,
  globalVariables?: Record<string, string>
): Promise<string> {
  const [counts, completedMetrics, failedMetrics] = await Promise.all([
    source.getJobCountsAsync(),
    source.getMetrics('completed'),
    source.getMetrics('failed'),
  ]);
  const escapedQueueName = escapePrometheusLabelValue(source.name);
  const extraLabels = !globalVariables
    ? ''
    : Object.keys(globalVariables).reduce(
        (acc, key) =>
          `${acc}, ${assertPrometheusLabelKey(key)}="${escapePrometheusLabelValue(globalVariables[key])}"`,
        ''
      );

  const lines: string[] = [
    '# HELP bullmq_job_count Number of jobs in the queue by state',
    '# TYPE bullmq_job_count gauge',
  ];
  for (const [state, count] of Object.entries(counts)) {
    lines.push(
      `bullmq_job_count{queue="${escapedQueueName}", state="${escapePrometheusLabelValue(state)}"${extraLabels}} ${count}`
    );
  }
  lines.push(
    '# HELP bullmq_job_completed_total Total number of completed jobs',
    '# TYPE bullmq_job_completed_total counter',
    `bullmq_job_completed_total{queue="${escapedQueueName}"${extraLabels}} ${completedMetrics.meta.count}`,
    '# HELP bullmq_job_failed_total Total number of failed jobs',
    '# TYPE bullmq_job_failed_total counter',
    `bullmq_job_failed_total{queue="${escapedQueueName}"${extraLabels}} ${failedMetrics.meta.count}`
  );
  return lines.join('\n');
}

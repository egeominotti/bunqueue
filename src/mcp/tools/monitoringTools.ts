/**
 * MCP Tools - Monitoring, Stats, Workers, Logs
 */

import { z } from 'zod';
import type { McpServer } from '@modelcontextprotocol/sdk/server/mcp.js';
import type { McpBackend } from '../adapter';
import { queueField } from './schemas';
import { withErrorHandler } from './withErrorHandler';

const EMPTY_SCHEMA = {};
const QUEUE_ONLY_SCHEMA = { queue: queueField() };
const GET_JOB_LOGS_SCHEMA = { jobId: z.string().describe('Job ID') };
const ADD_JOB_LOG_SCHEMA = {
  jobId: z.string().describe('Job ID'),
  message: z.string().describe('Log message'),
  level: z.enum(['info', 'warn', 'error']).optional().describe('Log level (default: info)'),
};
const CLEAR_JOB_LOGS_SCHEMA = {
  jobId: z.string().describe('Job ID'),
  keepLogs: z
    .number()
    .min(0)
    .optional()
    .describe('Number of recent log entries to keep (default: 0 = clear all)'),
};

export function registerMonitoringTools(server: McpServer, backend: McpBackend) {
  server.tool(
    'bunqueue_get_stats',
    'Get server-wide statistics summed over all queues: current job counts (waiting, delayed, active, completed, dlq), failed-job total, lifetime push/pull/completion totals and uptime. Embedded mode also reports prioritized, waiting-children and cron counts; TCP mode also reports push/pull rates, average latency and processing time, and process memory in MB. Collection sizes are in bunqueue_get_memory_stats.',
    EMPTY_SCHEMA,
    withErrorHandler('bunqueue_get_stats', async () => {
      const stats = await backend.getStats();
      return { content: [{ type: 'text' as const, text: JSON.stringify(stats, null, 2) }] };
    })
  );

  server.tool(
    'bunqueue_get_queue_stats',
    'Get job counts per state for one queue (same data as bunqueue_get_job_counts): waiting, prioritized, delayed, active, completed, failed (DLQ), paused and waiting-children.',
    QUEUE_ONLY_SCHEMA,
    withErrorHandler('bunqueue_get_queue_stats', async ({ queue }) => {
      const counts = await backend.getJobCounts(queue);
      return {
        content: [{ type: 'text' as const, text: JSON.stringify({ queue, ...counts }, null, 2) }],
      };
    })
  );

  server.tool(
    'bunqueue_list_workers',
    'List all registered workers with their status, queues, and processing stats.',
    EMPTY_SCHEMA,
    withErrorHandler('bunqueue_list_workers', async () => {
      const workers = await backend.listWorkers();
      return {
        content: [
          {
            type: 'text' as const,
            text: JSON.stringify({ count: workers.length, workers }, null, 2),
          },
        ],
      };
    })
  );

  server.tool(
    'bunqueue_get_job_logs',
    'Get log entries for a specific job.',
    GET_JOB_LOGS_SCHEMA,
    withErrorHandler('bunqueue_get_job_logs', async ({ jobId }) => {
      const logs = await backend.getJobLogs(jobId);
      return {
        content: [
          {
            type: 'text' as const,
            text: JSON.stringify({ jobId, count: logs.length, logs }, null, 2),
          },
        ],
      };
    })
  );

  server.tool(
    'bunqueue_add_job_log',
    'Add a log entry to a job.',
    ADD_JOB_LOG_SCHEMA,
    withErrorHandler('bunqueue_add_job_log', async ({ jobId, message, level }) => {
      const success = await backend.addJobLog(jobId, message, level);
      return { content: [{ type: 'text' as const, text: JSON.stringify({ success, jobId }) }] };
    })
  );

  server.tool(
    'bunqueue_get_storage_status',
    'Get storage health status. Reports if disk is full or has errors.',
    EMPTY_SCHEMA,
    withErrorHandler('bunqueue_get_storage_status', async () => {
      const status = await backend.getStorageStatus();
      return { content: [{ type: 'text' as const, text: JSON.stringify(status, null, 2) }] };
    })
  );

  server.tool(
    'bunqueue_get_per_queue_stats',
    'Get current job counts for every known queue: waiting, prioritized, delayed, active and dlq per queue. No throughput or latency data.',
    EMPTY_SCHEMA,
    withErrorHandler('bunqueue_get_per_queue_stats', async () => {
      const stats = await backend.getPerQueueStats();
      return { content: [{ type: 'text' as const, text: JSON.stringify(stats, null, 2) }] };
    })
  );

  server.tool(
    'bunqueue_get_memory_stats',
    'Get memory usage statistics (jobIndex, completedJobs, cache sizes, etc.).',
    EMPTY_SCHEMA,
    withErrorHandler('bunqueue_get_memory_stats', async () => {
      const stats = await backend.getMemoryStats();
      return { content: [{ type: 'text' as const, text: JSON.stringify(stats, null, 2) }] };
    })
  );

  server.tool(
    'bunqueue_get_prometheus_metrics',
    'Get metrics in Prometheus exposition format for monitoring.',
    EMPTY_SCHEMA,
    withErrorHandler('bunqueue_get_prometheus_metrics', async () => {
      const metrics = await backend.getPrometheusMetrics();
      return { content: [{ type: 'text' as const, text: metrics }] };
    })
  );

  server.tool(
    'bunqueue_clear_job_logs',
    'Clear log entries for a specific job, optionally keeping the last N entries.',
    CLEAR_JOB_LOGS_SCHEMA,
    withErrorHandler('bunqueue_clear_job_logs', async ({ jobId, keepLogs }) => {
      await backend.clearJobLogs(jobId, keepLogs);
      return {
        content: [{ type: 'text' as const, text: JSON.stringify({ success: true, jobId }) }],
      };
    })
  );

  server.tool(
    'bunqueue_compact_memory',
    'Force memory compaction to free unused memory.',
    EMPTY_SCHEMA,
    withErrorHandler('bunqueue_compact_memory', async () => {
      await backend.compactMemory();
      return {
        content: [
          {
            type: 'text' as const,
            text: JSON.stringify({ success: true, message: 'Memory compaction triggered' }),
          },
        ],
      };
    })
  );
}

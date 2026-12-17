import { assertDelayArgument } from '../../../domain/job/options';
import { validateKeepLogs } from '../../../domain/job/mutations';
import { jobId } from '../../../domain/types/job';
import {
  validateJobData,
  validateJobOptions,
  validateQueueName,
} from '../../server/protocol/validation';
import type { CloudCommand, CloudCommandHandler } from '../types/command';
import { filterCloudPayload } from '../redact';
import { mapCloudCommandJob } from './jobMapper';

function pageInteger(value: number | undefined, fallback: number): number {
  if (value === undefined || !Number.isFinite(value)) return fallback;
  return Math.min(Number.MAX_SAFE_INTEGER, Math.max(0, Math.floor(value)));
}

/**
 * The checks TCP PUSH applies to the same fields, in the same order and with the same
 * messages, so a remote command cannot create a job the TCP server would reject.
 */
function assertPushable(command: CloudCommand): void {
  const error =
    validateQueueName(command.queue ?? '') ??
    validateJobData(command.data) ??
    validateJobOptions({ priority: command.priority, delay: command.delay });
  if (error) throw new Error(error);
}

export const JOB_COMMANDS: Partial<Record<string, CloudCommandHandler>> = {
  'job:cancel': async (adapter, command) => {
    const ok = await adapter.cancel(jobId(command.jobId ?? ''));
    return { cancelled: ok };
  },
  'job:promote': async (adapter, command) => {
    const ok = await adapter.promote(jobId(command.jobId ?? ''));
    return { promoted: ok };
  },
  'job:push': async (adapter, command) => {
    assertPushable(command);
    const job = await adapter.push(command.queue ?? '', {
      name: command.name ?? 'default',
      data: command.data ?? {},
      priority: command.priority,
      delay: command.delay,
    });
    return { jobId: String(job.id), queue: command.queue };
  },
  'job:priority': async (adapter, command) => {
    // TCP ChangePriority's rule (QueueManager.changePriority): any finite priority, and a
    // missing one is 0, as on 2.9.10 and in BullMQ.
    const ok = await adapter.changePriority(jobId(command.jobId ?? ''), command.priority ?? 0);
    return { changed: ok };
  },
  'job:discard': async (adapter, command) => {
    const ok = await adapter.discard(jobId(command.jobId ?? ''));
    return { discarded: ok };
  },
  'job:delay': async (adapter, command) => {
    // TCP ChangeDelay's rule and messages: required (a missing delay used to make the job
    // ready at once) and finite; the engine applies a negative delay as 0.
    assertDelayArgument(command.delay);
    await adapter.changeDelay(jobId(command.jobId ?? ''), command.delay as number);
    return { delayed: true };
  },
  'job:updateData': async (adapter, command) => {
    const ok = await adapter.updateData(jobId(command.jobId ?? ''), command.data);
    return { updated: ok };
  },
  'job:clearLogs': async (adapter, command) => {
    // TCP ClearLogs' rule (both engines apply keepLogsArgument): NaN used to keep every
    // log; a negative value or 0 clears them all, a fraction keeps its whole part.
    const error = validateKeepLogs(command.keepLogs);
    if (error) throw new Error(error);
    await adapter.clearLogs(jobId(command.jobId ?? ''), command.keepLogs);
    return { cleared: true };
  },
  'job:retry': async (adapter, command) => {
    if (command.queue) {
      const count = await adapter.retryDlq(
        command.queue,
        command.jobId ? jobId(command.jobId) : undefined
      );
      return { retried: count };
    }
    return { retried: 0 };
  },
  'job:logs': async (adapter, command) => ({
    logs: await adapter.getLogs(jobId(command.jobId ?? '')),
  }),
  'job:result': async (adapter, command, context) => ({
    result:
      context?.includeJobData === false
        ? null
        : filterCloudPayload(await adapter.getResult(jobId(command.jobId ?? '')), context),
  }),
  'job:list': async (adapter, command, context) => {
    const limit = pageInteger(command.limit, 50);
    const offset = pageInteger(command.offset, 0);
    const end = Math.min(Number.MAX_SAFE_INTEGER, offset + limit);
    const states = command.state
      ? command.state.split(',')
      : ['waiting', 'active', 'delayed', 'completed', 'failed'];
    const jobs = await adapter.listJobs(command.queue ?? '', {
      state: states,
      start: offset,
      end,
    });
    const source = await adapter.readSnapshotSource();
    const counts = source.queues.find(({ name }) => name === (command.queue ?? ''))?.counts;
    return {
      jobs: jobs.map((job) => mapCloudCommandJob(job, context)),
      total: (counts?.waiting ?? 0) + (counts?.prioritized ?? 0) + (counts?.delayed ?? 0),
      offset,
      limit,
    };
  },
  'job:get': async (adapter, command, context) => {
    const id = jobId(command.jobId ?? '');
    const job = await adapter.getJob(id);
    if (!job) return { job: null };
    const rawResult = context?.includeJobData === false ? null : await adapter.getResult(id);
    return {
      job: {
        ...mapCloudCommandJob(job, context),
        logs: await adapter.getLogs(id),
        result: filterCloudPayload(rawResult, context),
      },
    };
  },
  'job:listAll': async (adapter, command, context) => {
    const limit = pageInteger(command.limit, 50);
    const offset = pageInteger(command.offset, 0);
    const states = command.state
      ? command.state.split(',')
      : ['waiting', 'active', 'delayed', 'completed', 'failed'];
    const allJobs: ReturnType<typeof mapCloudCommandJob>[] = [];
    const source = await adapter.readSnapshotSource();
    for (const { job, state } of source.jobs) {
      if (states.includes(state)) allJobs.push(mapCloudCommandJob(job, context));
    }
    allJobs.sort((a, b) => b.timestamp - a.timestamp);
    return {
      jobs: allJobs.slice(offset, offset + limit),
      total: allJobs.length,
      offset,
      limit,
    };
  },
  'dlq:retry': async (adapter, command) => ({
    retried: await adapter.retryDlq(
      command.queue ?? '',
      command.jobId ? jobId(command.jobId) : undefined
    ),
  }),
  'dlq:purge': async (adapter, command) => ({
    purged: await adapter.purgeDlq(command.queue ?? ''),
  }),
};

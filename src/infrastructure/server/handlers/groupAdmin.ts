import { lastFailedReason } from '../../../domain/job/terminal';
import type { Command } from '../../../domain/types/command';
import {
  validateGroupStatus,
  validatePositiveSafeInteger,
  validatePrioritiesList,
} from '../../../domain/types/group';
import { materializeJob, type Job } from '../../../domain/types/job';
import type { Response } from '../../../domain/types/response';
import * as resp from '../../../domain/types/response';
import { validateGroupId, validateQueueName } from '../protocol';
import type { HandlerContext } from '../types';

export type GroupAdminCommand = Extract<
  Command,
  {
    cmd:
      | 'GetGroups'
      | 'GetGroupsByStatus'
      | 'GetGroupsCount'
      | 'GetGroupsCountByStatus'
      | 'GetGroupStatus'
      | 'GetGroupJobs'
      | 'GetCountsPerPriorityForGroup'
      | 'DeleteGroup'
      | 'DeleteGroups'
      | 'GetGroupMeta'
      | 'RemoveGroupMeta'
      | 'RemoveOrphanedJobs'
      | 'RepairMaxedGroup'
      | 'RepairStalledKey';
  }
>;

function validateOptionalBound(value: unknown, name: string): string | null {
  if (value === undefined) return null;
  if (typeof value !== 'number' || !Number.isFinite(value))
    return `${name} must be a finite number`;
  return null;
}

function validateOptionalNonNeg(value: unknown, name: string): string | null {
  if (value === undefined) return null;
  if (typeof value !== 'number' || !Number.isFinite(value) || value < 0) {
    return `${name} must be a non-negative finite number`;
  }
  return null;
}

function jobWireView(ctx: HandlerContext, job: Job, now: number) {
  const state = job.runAt > now ? 'delayed' : job.priority > 0 ? 'prioritized' : 'waiting';
  const result = ctx.queueManager.getResult(job.id);
  return {
    ...materializeJob(job),
    state,
    returnvalue: result !== undefined ? result : job.checkpointResult,
    failedReason: lastFailedReason(job),
  };
}

export async function handleGroupAdminCommand(
  command: GroupAdminCommand,
  context: HandlerContext,
  requestId?: string
): Promise<Response> {
  const queueError = validateQueueName(command.queue);
  if (queueError) return resp.error(queueError, requestId);
  const manager = context.queueManager;

  switch (command.cmd) {
    case 'GetGroups': {
      const boundErr =
        validateOptionalBound(command.start, 'start') ?? validateOptionalBound(command.end, 'end');
      if (boundErr) return resp.error(boundErr, requestId);
      const groups = await manager.getGroups(command.queue, command.start, command.end);
      return resp.data({ groups }, requestId);
    }
    case 'GetGroupsByStatus': {
      const err =
        validateGroupStatus(command.status) ??
        validateOptionalBound(command.start, 'start') ??
        validateOptionalBound(command.end, 'end');
      if (err) return resp.error(err, requestId);
      const groups = await manager.getGroupsByStatus(
        command.queue,
        command.status,
        command.start,
        command.end
      );
      return resp.data({ groups }, requestId);
    }
    case 'GetGroupsCount':
      return resp.data({ count: await manager.getGroupsCount(command.queue) }, requestId);
    case 'GetGroupsCountByStatus':
      return resp.data({ counts: await manager.getGroupsCountByStatus(command.queue) }, requestId);
    case 'GetGroupStatus': {
      const idErr = validateGroupId(command.groupId, true);
      if (idErr) return resp.error(idErr, requestId);
      return resp.data(
        { status: await manager.getGroupStatus(command.queue, command.groupId) },
        requestId
      );
    }
    case 'GetGroupJobs': {
      const err =
        validateGroupId(command.groupId, true) ??
        validateOptionalBound(command.start, 'start') ??
        validateOptionalBound(command.end, 'end');
      if (err) return resp.error(err, requestId);
      const jobs = await manager.getGroupJobs(
        command.queue,
        command.groupId,
        command.start,
        command.end
      );
      const now = Date.now();
      return resp.jobs(
        jobs.map((job) => jobWireView(context, job, now)),
        requestId
      );
    }
    case 'GetCountsPerPriorityForGroup': {
      const err =
        validateGroupId(command.groupId, true) ?? validatePrioritiesList(command.priorities);
      if (err) return resp.error(err, requestId);
      const counts = await manager.getCountsPerPriorityForGroup(
        command.queue,
        command.groupId,
        command.priorities
      );
      return resp.data({ counts }, requestId);
    }
    case 'DeleteGroup': {
      const idErr = validateGroupId(command.groupId, true);
      if (idErr) return resp.error(idErr, requestId);
      await manager.deleteGroup(command.queue, command.groupId);
      return resp.ok(undefined, requestId);
    }
    case 'DeleteGroups':
      await manager.deleteGroups(command.queue);
      return resp.ok(undefined, requestId);
    case 'GetGroupMeta': {
      const idErr = validateGroupId(command.groupId, true);
      if (idErr) return resp.error(idErr, requestId);
      return resp.data(
        { meta: await manager.getGroupMeta(command.queue, command.groupId) },
        requestId
      );
    }
    case 'RemoveGroupMeta': {
      const idErr = validateGroupId(command.groupId, true);
      if (idErr) return resp.error(idErr, requestId);
      return resp.data(
        { removed: await manager.removeGroupMeta(command.queue, command.groupId) },
        requestId
      );
    }
    case 'RemoveOrphanedJobs': {
      const err =
        validateOptionalNonNeg(command.count, 'count') ??
        validateOptionalNonNeg(command.limit, 'limit');
      if (err) return resp.error(err, requestId);
      const removed = await manager.removeOrphanedJobs(command.queue, command.count, command.limit);
      return resp.data({ removed }, requestId);
    }
    case 'RepairMaxedGroup': {
      const err =
        validateGroupId(command.groupId, true) ??
        (command.concurrency !== undefined
          ? validatePositiveSafeInteger(command.concurrency, 'concurrency')
          : null);
      if (err) return resp.error(err, requestId);
      await manager.repairMaxedGroup(command.queue, command.groupId, command.concurrency);
      return resp.ok(undefined, requestId);
    }
    case 'RepairStalledKey':
      await manager.repairStalledKey(command.queue);
      return resp.ok(undefined, requestId);
  }
}

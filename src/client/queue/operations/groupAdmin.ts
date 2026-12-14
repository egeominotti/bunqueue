import {
  assertGroupStatus,
  assertPositiveSafeInteger,
  validatePrioritiesList,
  type GroupMetaOptions,
  type GroupsCountByStatus,
  type GroupStatus,
  type GroupStatusCountEntry,
  type GroupStatusEntry,
} from '../../../domain/types/group';
import { normalizeGroupId } from '../../groupId';
import { resolvePublicJobPayload } from '../../jobHelpers';
import { getSharedManager } from '../../manager';
import type { TcpConnectionPool } from '../../tcpPool';
import type { Job } from '../../types';
import { metadataFromJob, type TerminalJobView } from '../jobMetadata';
import { createSimpleJob } from '../jobProxy';
import type { QueryContext } from './query';

interface GroupAdminContext {
  name: string;
  embedded: boolean;
  tcp: TcpConnectionPool | null;
  dataPath: string | undefined;
}

function manager(ctx: GroupAdminContext) {
  return getSharedManager(ctx.dataPath);
}

async function send(ctx: GroupAdminContext, command: Record<string, unknown>) {
  if (!ctx.tcp) throw new Error('TCP connection is unavailable for group operation');
  const response = await ctx.tcp.send({ ...command, queue: ctx.name });
  if (!response.ok) throw new Error(String(response.error ?? 'Group operation failed'));
  const data =
    typeof response.data === 'object' && response.data !== null
      ? (response.data as Record<string, unknown>)
      : {};
  return { ...response, ...data };
}

export async function getGroups(
  ctx: GroupAdminContext,
  start = 0,
  end = -1
): Promise<GroupStatusEntry[]> {
  if (ctx.embedded) return await manager(ctx).getGroups(ctx.name, start, end);
  const response = await send(ctx, { cmd: 'GetGroups', start, end });
  return (response.groups as GroupStatusEntry[] | undefined) ?? [];
}

export async function getGroupsByStatus(
  ctx: GroupAdminContext,
  status: GroupStatus,
  start = 0,
  end = -1
): Promise<GroupStatusCountEntry[]> {
  assertGroupStatus(status);
  if (ctx.embedded) return await manager(ctx).getGroupsByStatus(ctx.name, status, start, end);
  const response = await send(ctx, { cmd: 'GetGroupsByStatus', status, start, end });
  return (response.groups as GroupStatusCountEntry[] | undefined) ?? [];
}

export async function getGroupsCount(ctx: GroupAdminContext): Promise<number> {
  if (ctx.embedded) return await manager(ctx).getGroupsCount(ctx.name);
  const response = await send(ctx, { cmd: 'GetGroupsCount' });
  return Number(response.count ?? 0);
}

export async function getGroupsCountByStatus(ctx: GroupAdminContext): Promise<GroupsCountByStatus> {
  if (ctx.embedded) return await manager(ctx).getGroupsCountByStatus(ctx.name);
  const response = await send(ctx, { cmd: 'GetGroupsCountByStatus' });
  const counts = response.counts as Partial<GroupsCountByStatus> | undefined;
  return {
    limited: Number(counts?.limited ?? 0),
    maxed: Number(counts?.maxed ?? 0),
    paused: Number(counts?.paused ?? 0),
    waiting: Number(counts?.waiting ?? 0),
  };
}

export async function getGroupStatus(
  ctx: GroupAdminContext,
  groupId: string | number
): Promise<GroupStatus | null> {
  const id = normalizeGroupId(groupId);
  if (ctx.embedded) return await manager(ctx).getGroupStatus(ctx.name, id);
  const response = await send(ctx, { cmd: 'GetGroupStatus', groupId: id });
  return (response.status as GroupStatus | null | undefined) ?? null;
}

export async function getGroupJobs<T, R = unknown, N extends string = string>(
  ctx: QueryContext & { dataPath?: string },
  groupId: string | number,
  start = 0,
  end = -1
): Promise<Job<T, R, N>[]> {
  const id = normalizeGroupId(groupId);
  if (ctx.embedded) {
    const mgr = getSharedManager(ctx.dataPath);
    const jobs = await mgr.getGroupJobs(ctx.name, id, start, end);
    return jobs.map((j) => {
      const { name, data } = resolvePublicJobPayload(j);
      return createSimpleJob<T, R, N>(String(j.id), name as N, data as T, j.createdAt, {
        queueName: ctx.name,
        embedded: ctx.embedded,
        tcp: ctx.tcp,
        getJobState: ctx.getJobState,
        removeAsync: ctx.removeAsync,
        retryJob: ctx.retryJob,
        getChildrenValues: ctx.getChildrenValues,
        meta: metadataFromJob(j, mgr.getResult(j.id)),
      });
    });
  }
  if (!ctx.tcp) throw new Error('TCP connection is unavailable for group operation');
  const response = await ctx.tcp.send({
    cmd: 'GetGroupJobs',
    queue: ctx.name,
    groupId: id,
    start,
    end,
  });
  if (!response.ok) throw new Error(String(response.error ?? 'GetGroupJobs failed'));
  const rows = (response.jobs as Array<TerminalJobView & { data: T }> | undefined) ?? [];
  const now = Date.now();
  return rows.map((j) => {
    const { name, data } = resolvePublicJobPayload(j);
    const view = Array.isArray(j.timeline) ? j : { ...j, timeline: [] };
    return createSimpleJob<T, R, N>(String(j.id), name as N, data as T, j.createdAt ?? now, {
      queueName: ctx.name,
      embedded: ctx.embedded,
      tcp: ctx.tcp,
      getJobState: ctx.getJobState,
      removeAsync: ctx.removeAsync,
      retryJob: ctx.retryJob,
      getChildrenValues: ctx.getChildrenValues,
      meta: metadataFromJob(view),
    });
  });
}

export async function getCountsPerPriorityForGroup(
  ctx: GroupAdminContext,
  groupId: string | number,
  priorities?: number[]
): Promise<Record<string, number>> {
  const id = normalizeGroupId(groupId);
  const priorityError = validatePrioritiesList(priorities);
  if (priorityError) throw new Error(priorityError);
  if (ctx.embedded)
    return await manager(ctx).getCountsPerPriorityForGroup(ctx.name, id, priorities);
  const response = await send(ctx, {
    cmd: 'GetCountsPerPriorityForGroup',
    groupId: id,
    ...(priorities !== undefined && { priorities }),
  });
  return (response.counts as Record<string, number> | undefined) ?? {};
}

export async function deleteGroup(ctx: GroupAdminContext, groupId: string | number): Promise<void> {
  const id = normalizeGroupId(groupId);
  if (ctx.embedded) {
    await manager(ctx).deleteGroup(ctx.name, id);
    return;
  }
  await send(ctx, { cmd: 'DeleteGroup', groupId: id });
}

export async function deleteGroups(ctx: GroupAdminContext): Promise<void> {
  if (ctx.embedded) {
    await manager(ctx).deleteGroups(ctx.name);
    return;
  }
  await send(ctx, { cmd: 'DeleteGroups' });
}

export async function getGroupMeta(
  ctx: GroupAdminContext,
  groupId: string | number
): Promise<GroupMetaOptions> {
  const id = normalizeGroupId(groupId);
  if (ctx.embedded) return await manager(ctx).getGroupMeta(ctx.name, id);
  const response = await send(ctx, { cmd: 'GetGroupMeta', groupId: id });
  return (response.meta as GroupMetaOptions | undefined) ?? {};
}

export async function removeGroupMeta(
  ctx: GroupAdminContext,
  groupId: string | number
): Promise<number> {
  const id = normalizeGroupId(groupId);
  if (ctx.embedded) return await manager(ctx).removeGroupMeta(ctx.name, id);
  const response = await send(ctx, { cmd: 'RemoveGroupMeta', groupId: id });
  return Number(response.removed ?? 0);
}

export async function removeOrphanedJobs(
  ctx: GroupAdminContext,
  count?: number,
  limit?: number
): Promise<number> {
  if (ctx.embedded) return await manager(ctx).removeOrphanedJobs(ctx.name, count, limit);
  const response = await send(ctx, {
    cmd: 'RemoveOrphanedJobs',
    ...(count !== undefined && { count }),
    ...(limit !== undefined && { limit }),
  });
  return Number(response.removed ?? 0);
}

export async function repairMaxedGroup(
  ctx: GroupAdminContext,
  groupId: string | number,
  concurrency?: number
): Promise<void> {
  const id = normalizeGroupId(groupId);
  if (concurrency !== undefined) assertPositiveSafeInteger(concurrency, 'concurrency');
  if (ctx.embedded) {
    await manager(ctx).repairMaxedGroup(ctx.name, id, concurrency);
    return;
  }
  await send(ctx, {
    cmd: 'RepairMaxedGroup',
    groupId: id,
    ...(concurrency !== undefined && { concurrency }),
  });
}

export async function repairStalledKey(ctx: GroupAdminContext): Promise<void> {
  if (ctx.embedded) {
    await manager(ctx).repairStalledKey(ctx.name);
    return;
  }
  await send(ctx, { cmd: 'RepairStalledKey' });
}

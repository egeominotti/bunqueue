import type { GroupStatus } from '../group';
import type { BaseCommand } from './base';

interface GroupAdminCommand extends BaseCommand {
  readonly queue: string;
  readonly groupId: string;
}

export interface GetGroupsCommand extends BaseCommand {
  readonly cmd: 'GetGroups';
  readonly queue: string;
  readonly start?: number;
  readonly end?: number;
}

export interface GetGroupsByStatusCommand extends BaseCommand {
  readonly cmd: 'GetGroupsByStatus';
  readonly queue: string;
  readonly status: GroupStatus;
  readonly start?: number;
  readonly end?: number;
}

export interface GetGroupsCountCommand extends BaseCommand {
  readonly cmd: 'GetGroupsCount';
  readonly queue: string;
}

export interface GetGroupsCountByStatusCommand extends BaseCommand {
  readonly cmd: 'GetGroupsCountByStatus';
  readonly queue: string;
}

export interface GetGroupStatusCommand extends GroupAdminCommand {
  readonly cmd: 'GetGroupStatus';
}

export interface GetGroupJobsCommand extends GroupAdminCommand {
  readonly cmd: 'GetGroupJobs';
  readonly start?: number;
  readonly end?: number;
}

export interface GetCountsPerPriorityForGroupCommand extends GroupAdminCommand {
  readonly cmd: 'GetCountsPerPriorityForGroup';
  readonly priorities?: readonly number[];
}

export interface DeleteGroupCommand extends GroupAdminCommand {
  readonly cmd: 'DeleteGroup';
}

export interface DeleteGroupsCommand extends BaseCommand {
  readonly cmd: 'DeleteGroups';
  readonly queue: string;
}

export interface GetGroupMetaCommand extends GroupAdminCommand {
  readonly cmd: 'GetGroupMeta';
}

export interface RemoveGroupMetaCommand extends GroupAdminCommand {
  readonly cmd: 'RemoveGroupMeta';
}

export interface RemoveOrphanedJobsCommand extends BaseCommand {
  readonly cmd: 'RemoveOrphanedJobs';
  readonly queue: string;
  readonly count?: number;
  readonly limit?: number;
}

export interface RepairMaxedGroupCommand extends GroupAdminCommand {
  readonly cmd: 'RepairMaxedGroup';
  readonly concurrency?: number;
}

export interface RepairStalledKeyCommand extends BaseCommand {
  readonly cmd: 'RepairStalledKey';
  readonly queue: string;
}

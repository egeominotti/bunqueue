import type {
  GroupMetaOptions,
  GroupsCountByStatus,
  GroupStatus,
  GroupStatusCountEntry,
  GroupStatusEntry,
} from '../../domain/types/group';
import type { Job } from '../../domain/types/job';
import { PostgresQueueManagerGroupQueries } from './groupQueries';

/** Database-authoritative group discovery, metadata, deletion, and maintenance on PostgreSQL. */
export class PostgresQueueManagerGroups extends PostgresQueueManagerGroupQueries {
  override async getGroups(queue: string, start = 0, end = -1): Promise<GroupStatusEntry[]> {
    return await this.runPostgresOperation(async () => {
      await this.postgresReady;
      return await this.postgresStore.getGroups(queue, start, end);
    });
  }

  override async getGroupsByStatus(
    queue: string,
    status: GroupStatus,
    start = 0,
    end = -1
  ): Promise<GroupStatusCountEntry[]> {
    return await this.runPostgresOperation(async () => {
      await this.postgresReady;
      return await this.postgresStore.getGroupsByStatus(queue, status, start, end);
    });
  }

  override async getGroupsCount(queue: string): Promise<number> {
    return await this.runPostgresOperation(async () => {
      await this.postgresReady;
      return await this.postgresStore.getGroupsCount(queue);
    });
  }

  override async getGroupsCountByStatus(queue: string): Promise<GroupsCountByStatus> {
    return await this.runPostgresOperation(async () => {
      await this.postgresReady;
      return await this.postgresStore.getGroupsCountByStatus(queue);
    });
  }

  override async getGroupStatus(queue: string, groupId: string): Promise<GroupStatus | null> {
    return await this.runPostgresOperation(async () => {
      await this.postgresReady;
      return await this.postgresStore.getGroupStatus(queue, groupId);
    });
  }

  override async getGroupJobs(queue: string, groupId: string, start = 0, end = -1): Promise<Job[]> {
    return await this.runPostgresOperation(async () => {
      await this.postgresReady;
      return await this.postgresStore.getGroupJobs(queue, groupId, start, end);
    });
  }

  override async getCountsPerPriorityForGroup(
    queue: string,
    groupId: string,
    priorities?: readonly number[]
  ): Promise<Record<string, number>> {
    return await this.runPostgresOperation(async () => {
      await this.postgresReady;
      return await this.postgresStore.getCountsPerPriorityForGroup(queue, groupId, priorities);
    });
  }

  override async getGroupMeta(queue: string, groupId: string): Promise<GroupMetaOptions> {
    return await this.runPostgresOperation(async () => {
      await this.postgresReady;
      return await this.postgresStore.getGroupMeta(queue, groupId);
    });
  }

  override async removeGroupMeta(queue: string, groupId: string): Promise<number> {
    return await this.runPostgresOperation(async () => {
      await this.postgresReady;
      this.postgresStore.cancelQueueWake(`pg-group:${queue}\0${groupId}`);
      const removed = await this.postgresStore.removeGroupMeta(queue, groupId);
      if (removed > 0) this.postgresStore.wakeQueue(queue);
      return removed;
    });
  }

  override async deleteGroup(queue: string, groupId: string): Promise<void> {
    await this.runPostgresOperation(async () => {
      await this.postgresReady;
      const { deleted, clearedGroupIds } = await this.postgresStore.deleteGroup(queue, groupId);
      for (const gid of clearedGroupIds) {
        this.postgresStore.cancelQueueWake(`pg-group:${queue}\0${gid}`);
      }
      if (deleted > 0) await this.refreshQueueAfterCommit(queue);
    });
  }

  override async deleteGroups(queue: string): Promise<void> {
    await this.runPostgresOperation(async () => {
      await this.postgresReady;
      const { deleted, clearedGroupIds } = await this.postgresStore.deleteGroups(queue);
      for (const gid of clearedGroupIds) {
        this.postgresStore.cancelQueueWake(`pg-group:${queue}\0${gid}`);
      }
      if (deleted > 0) await this.refreshQueueAfterCommit(queue);
    });
  }

  override async removeOrphanedJobs(
    queue: string,
    count?: number,
    limit?: number
  ): Promise<number> {
    return await this.runPostgresOperation(async () => {
      await this.postgresReady;
      return await this.postgresStore.removeOrphanedJobs(queue, count, limit);
    });
  }

  override async repairMaxedGroup(
    queue: string,
    groupId: string,
    concurrency?: number
  ): Promise<void> {
    await this.runPostgresOperation(async () => {
      await this.postgresReady;
      if (concurrency !== undefined) {
        this.postgresStore.cancelQueueWake(`pg-group:${queue}\0${groupId}`);
      }
      await this.postgresStore.repairMaxedGroup(queue, groupId, concurrency);
      this.postgresStore.wakeQueue(queue);
    });
  }

  override async pauseGroup(queue: string, groupId: string): Promise<boolean> {
    return await this.runPostgresOperation(async () => {
      await this.postgresReady;
      return await this.postgresStore.setGroupPaused(queue, groupId, true);
    });
  }

  override async resumeGroup(queue: string, groupId: string): Promise<boolean> {
    return await this.runPostgresOperation(async () => {
      await this.postgresReady;
      const changed = await this.postgresStore.setGroupPaused(queue, groupId, false);
      if (changed) this.postgresStore.wakeQueue(queue);
      return changed;
    });
  }

  override async rateLimitGroup(queue: string, groupId: string, duration: number): Promise<void> {
    return await this.runPostgresOperation(async () => {
      await this.postgresReady;
      await this.postgresStore.rateLimitGroup(queue, groupId, duration);
    });
  }

  override async repairStalledKey(queue: string): Promise<void> {
    await this.runPostgresOperation(async () => {
      await this.postgresReady;
      const recovered = await this.postgresStore.repairStalledKey(queue);
      if (recovered > 0) {
        this.postgresStore.wakeQueue(queue);
        await this.refreshQueueAfterCommit(queue);
      }
    });
  }
}

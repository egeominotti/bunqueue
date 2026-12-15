import {
  decodeCronJobOptionsBlob,
  encodeCronJobOptionsBlob,
  type CronJob,
} from '../../../domain/types/cron';
import type { DlqConfig } from '../../../domain/types/dlq';
import type { StallConfig } from '../../../domain/types/stall';
import { decodeStoredNamedPayload, pack, unpack } from '../sqliteSerializer';
import type { DbCron, DbQueueState } from '../statements';
import { SqliteQueries } from './queries';

export interface PersistedQueueState {
  name: string;
  paused: boolean;
  rateLimit: number | null;
  concurrencyLimit: number | null;
  concurrencyExpiresAt: number | null;
  rateLimitDuration: number | null;
  rateLimitExpiresAt: number | null;
  stallConfig: StallConfig | null;
  dlqConfig: DlqConfig | null;
}

export interface PersistedGroupState {
  queue: string;
  groupId: string;
  rateLimit: number | null;
  rateDuration: number | null;
  concurrencyLimit: number | null;
  concurrencyExpiresAt: number | null;
  paused: boolean;
}

/** Cron schedules and durable queue control-state. */
export abstract class SqliteControl extends SqliteQueries {
  saveCron(cron: CronJob): void {
    this.safeWrite(() => {
      const encodedJobOpts = encodeCronJobOptionsBlob(cron);
      this.statements
        .get('insertCron')!
        .run(
          cron.name,
          cron.queue,
          cron.jobName,
          pack(cron.data),
          cron.schedule,
          cron.repeatEvery,
          cron.priority,
          cron.nextRun,
          cron.executions,
          cron.maxLimit,
          cron.timezone,
          cron.uniqueKey,
          cron.dedup ? pack(cron.dedup) : null,
          cron.skipMissedOnRestart ? 1 : 0,
          cron.skipIfNoWorker ? 1 : 0,
          cron.preventOverlap ? 1 : 0,
          encodedJobOpts ? pack(encodedJobOpts) : null
        );
    });
  }

  loadCronJobs(): CronJob[] {
    const rows = this.db.query<DbCron, []>('SELECT * FROM cron_jobs').all();
    return rows.map((row) => {
      const payload = decodeStoredNamedPayload(row.job_name, row.data, `loadCronJobs:${row.name}`);
      const decodedOpts = row.job_options
        ? decodeCronJobOptionsBlob(unpack(row.job_options, null, `loadCronJobOptions:${row.name}`))
        : { jobOptions: null };
      return {
        name: row.name,
        queue: row.queue,
        jobName: payload.name,
        data: payload.data,
        schedule: row.schedule,
        repeatEvery: row.repeat_every,
        priority: row.priority,
        timezone: row.timezone,
        nextRun: row.next_run,
        executions: row.executions,
        maxLimit: row.max_limit,
        uniqueKey: row.unique_key ?? null,
        dedup: row.dedup
          ? (unpack(row.dedup, null, `loadCronDedup:${row.name}`) as CronJob['dedup'])
          : null,
        skipMissedOnRestart: row.skip_missed_on_restart === 1,
        skipIfNoWorker: row.skip_if_no_worker === 1,
        preventOverlap: row.prevent_overlap === 1,
        jobOptions: decodedOpts.jobOptions,
        ...(decodedOpts.startDate !== undefined && { startDate: decodedOpts.startDate }),
        ...(decodedOpts.endDate !== undefined && { endDate: decodedOpts.endDate }),
        ...(decodedOpts.schedulerKey !== undefined && { schedulerKey: decodedOpts.schedulerKey }),
      };
    });
  }

  deleteCron(name: string): void {
    this.safeWrite(() => {
      this.db.query('DELETE FROM cron_jobs WHERE name = ?').run(name);
    });
  }

  updateCron(name: string, executions: number, nextRun: number): void {
    this.safeWrite(() => {
      this.statements.get('updateCron')!.run(executions, nextRun, name);
    });
  }

  saveQueueState(
    name: string,
    state: {
      paused: boolean;
      rateLimit: number | null;
      concurrencyLimit: number | null;
      concurrencyExpiresAt?: number | null;
      rateLimitDuration?: number | null;
      rateLimitExpiresAt?: number | null;
      stallConfig?: StallConfig | null;
      dlqConfig?: DlqConfig | null;
    }
  ): void {
    this.safeWrite(() => {
      this.statements
        .get('upsertQueueState')!
        .run(
          name,
          state.paused ? 1 : 0,
          state.rateLimit,
          state.concurrencyLimit,
          state.concurrencyExpiresAt ?? null,
          state.rateLimitDuration ?? null,
          state.rateLimitExpiresAt ?? null,
          state.stallConfig === null || state.stallConfig === undefined
            ? null
            : state.stallConfig.enabled
              ? 1
              : 0,
          state.stallConfig?.stallInterval ?? null,
          state.stallConfig?.maxStalls ?? null,
          state.stallConfig?.gracePeriod ?? null,
          state.dlqConfig ? pack(state.dlqConfig) : null
        );
    });
  }

  loadQueueState(): PersistedQueueState[] {
    const rows = this.statements.get('loadQueueState')!.all() as DbQueueState[];
    return rows.map((row) => ({
      name: row.name,
      paused: row.paused === 1,
      rateLimit: row.rate_limit,
      concurrencyLimit: row.concurrency_limit,
      concurrencyExpiresAt: row.concurrency_expires_at ?? null,
      rateLimitDuration: row.rate_limit_duration ?? null,
      rateLimitExpiresAt: row.rate_limit_expires_at ?? null,
      stallConfig:
        row.stall_enabled === null ||
        row.stall_interval === null ||
        row.max_stalls === null ||
        row.stall_grace_period === null
          ? null
          : {
              enabled: row.stall_enabled === 1,
              stallInterval: row.stall_interval,
              maxStalls: row.max_stalls,
              gracePeriod: row.stall_grace_period,
            },
      dlqConfig: unpack<DlqConfig | null>(row.dlq_config, null, `loadQueueDlqConfig:${row.name}`),
    }));
  }

  saveGroupRateLimit(queue: string, groupId: string, max: number, duration: number): void {
    this.safeWrite(() => {
      this.db
        .query(
          `INSERT INTO group_state (queue, group_id, rate_limit, rate_duration)
           VALUES (?, ?, ?, ?)
           ON CONFLICT(queue, group_id) DO UPDATE SET
             rate_limit = excluded.rate_limit,
             rate_duration = excluded.rate_duration`
        )
        .run(queue, groupId, max, duration);
    });
  }

  removeGroupRateLimit(queue: string, groupId: string): void {
    this.safeWrite(() => {
      const transaction = this.db.transaction(() => {
        this.db
          .query(
            `UPDATE group_state SET rate_limit = NULL, rate_duration = NULL
             WHERE queue = ? AND group_id = ?`
          )
          .run(queue, groupId);
        this.deleteEmptyGroupState(queue, groupId);
      });
      transaction();
    });
  }

  saveGroupConcurrency(
    queue: string,
    groupId: string,
    concurrency: number,
    expiresAt: number | null = null
  ): void {
    this.safeWrite(() => {
      this.db
        .query(
          `INSERT INTO group_state (queue, group_id, concurrency_limit, concurrency_expires_at)
           VALUES (?, ?, ?, ?)
           ON CONFLICT(queue, group_id) DO UPDATE SET
             concurrency_limit = excluded.concurrency_limit,
             concurrency_expires_at = excluded.concurrency_expires_at`
        )
        .run(queue, groupId, concurrency, expiresAt);
    });
  }

  removeGroupConcurrency(queue: string, groupId: string): void {
    this.safeWrite(() => {
      const transaction = this.db.transaction(() => {
        this.db
          .query(
            `UPDATE group_state SET concurrency_limit = NULL, concurrency_expires_at = NULL
             WHERE queue = ? AND group_id = ?`
          )
          .run(queue, groupId);
        this.deleteEmptyGroupState(queue, groupId);
      });
      transaction();
    });
  }

  saveGroupPaused(queue: string, groupId: string, paused: boolean): void {
    this.safeWrite(() => {
      this.db
        .query(
          `INSERT INTO group_state (queue, group_id, paused)
           VALUES (?, ?, ?)
           ON CONFLICT(queue, group_id) DO UPDATE SET paused = excluded.paused`
        )
        .run(queue, groupId, paused ? 1 : 0);
      if (!paused) this.deleteEmptyGroupState(queue, groupId);
    });
  }

  loadGroupState(): PersistedGroupState[] {
    return this.db
      .query<
        {
          queue: string;
          group_id: string;
          rate_limit: number | null;
          rate_duration: number | null;
          concurrency_limit: number | null;
          concurrency_expires_at: number | null;
          paused: number;
        },
        []
      >('SELECT * FROM group_state')
      .all()
      .map((row) => ({
        queue: row.queue,
        groupId: row.group_id,
        rateLimit: row.rate_limit,
        rateDuration: row.rate_duration,
        concurrencyLimit: row.concurrency_limit,
        concurrencyExpiresAt: row.concurrency_expires_at ?? null,
        paused: row.paused === 1,
      }));
  }

  deleteGroupState(queue: string): void {
    this.safeWrite(() => {
      this.db.query('DELETE FROM group_state WHERE queue = ?').run(queue);
    });
  }

  deleteQueueState(name: string): void {
    this.safeWrite(() => {
      this.statements.get('deleteQueueState')!.run(name);
    });
  }

  private deleteEmptyGroupState(queue: string, groupId: string): void {
    this.db
      .query(
        `DELETE FROM group_state
         WHERE queue = ? AND group_id = ?
           AND rate_limit IS NULL AND concurrency_limit IS NULL AND paused = 0`
      )
      .run(queue, groupId);
  }
}

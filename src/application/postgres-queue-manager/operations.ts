import {
  normalizeProgress,
  priorityChange,
  validateUpdatedJobData,
} from '../../domain/job/mutations';
import type { DlqFilter } from '../../domain/types/dlq';
import type { ObliterateOptions } from '../../domain/types/group';
import type { JobId } from '../../domain/types/job';
import type { RetryCompletedOptions } from '../completedRetry';
import type { MoveToDelayedEngineOpts, RetryJobEngineOpts } from '../operations/jobFieldsUpdate';
import type {
  MoveToWaitingChildrenOpts,
  MoveToWaitingChildrenOutcome,
} from '../operations/jobStateTransitions';
import * as retryBatch from '../../infrastructure/persistence/postgres/retryTerminalBatch';
import { PostgresQueueManagerCloud } from './cloud';
import {
  runClientReleaseSession,
  type ClientReleaseDeps,
  type ClientReleaseSession,
} from './clientRelease';
import { runDirectPostgresMutation, type DirectMutationContext } from './directMutations';

export class PostgresQueueManagerOperations extends PostgresQueueManagerCloud {
  protected readonly clientReleaseSessions = new Map<string, ClientReleaseSession>();

  private directMutationContext(): DirectMutationContext {
    return {
      snapshot: this.postgresSnapshot,
      activeTokens: this.activeTokens,
      directEvents: this.directEvents,
      projectionRefreshes: this.projectionRefreshes,
      invalidateQueueRefreshes: (queue, id) => this.invalidateQueueRefreshes(queue, id),
      detachClient: (id) => this.detachClient(id),
      forgetToken: (id) => this.forgetToken(id),
      refreshJob: (id, queue, ownWrite) => this.refreshJob(id, queue, ownWrite),
    };
  }

  private withReady<T>(fn: () => Promise<T>, priority?: 'critical'): Promise<T> {
    return this.runPostgresOperation(async () => {
      await this.postgresReady;
      return await fn();
    }, priority);
  }

  private runDirect(
    id: JobId,
    execute: Parameters<typeof runDirectPostgresMutation>[2],
    priority?: 'critical'
  ): Promise<boolean> {
    return this.withReady(
      () => runDirectPostgresMutation(this.directMutationContext(), id, execute),
      priority
    );
  }

  private runDelayMutation(
    id: JobId,
    token: string | undefined,
    buildOpts: () => Parameters<
      PostgresQueueManagerCloud['postgresStore']['changeDelayWithResult']
    >[3],
    priority?: 'critical'
  ): Promise<boolean> {
    return this.withReady(() => {
      const opts = buildOpts();
      const usedToken = this.tokenFor(id, token) ?? undefined;
      return runDirectPostgresMutation(
        this.directMutationContext(),
        id,
        () => this.postgresStore.changeDelayWithResult(id, 0, usedToken, opts),
        { forgetToken: usedToken }
      );
    }, priority);
  }

  override async shutdownPostgres(): Promise<void> {
    try {
      await super.shutdownPostgres();
    } finally {
      this.clientReleaseSessions.clear();
      this.locklessClaims.clear();
    }
  }

  override cancel(id: JobId): Promise<boolean> {
    return this.withReady(() =>
      retryBatch.runPostgresCancel(this.directMutationContext(), this.postgresStore, id)
    );
  }

  override async updateProgress(id: JobId, progress: number, message?: string): Promise<boolean> {
    const u = normalizeProgress(progress, message);
    return await this.runDirect(
      id,
      () => this.postgresStore.updateProgressWithResult(id, u.progress, u.message),
      'critical'
    );
  }

  override async checkpointResult(id: JobId, result: unknown, token?: string): Promise<boolean> {
    const tok = token ?? (this.locklessClaims.has(id) ? this.activeTokens.get(id) : undefined);
    return await this.runDirect(
      id,
      () => this.postgresStore.checkpointResultWithResult(id, result, tok),
      'critical'
    );
  }

  override async updateJobData(id: JobId, data: unknown): Promise<boolean> {
    const dataError = validateUpdatedJobData(data);
    if (dataError) throw new Error(dataError);
    return await this.runDirect(id, () => this.postgresStore.updateDataWithResult(id, data));
  }

  override async changePriority(id: JobId, priority: number, lifo?: boolean): Promise<boolean> {
    const c = priorityChange(priority, lifo);
    return await this.runDirect(id, () =>
      this.postgresStore.changePriorityWithResult(id, c.priority, c.lifo)
    );
  }

  override promote(id: JobId): Promise<boolean> {
    return this.runDirect(id, () => this.postgresStore.promoteWithResult(id));
  }

  private runQueueRefreshCount(queue: string, run: () => Promise<number>): Promise<number> {
    return this.withReady(async () => {
      const count = await run();
      if (count > 0) await this.refreshQueueAfterCommit(queue);
      return count;
    });
  }

  override promoteJobs(queue: string, count?: number): Promise<number> {
    return this.runQueueRefreshCount(
      queue,
      async () => (await this.postgresStore.promoteMany(queue, count)).length
    );
  }

  override moveToDelayed(
    id: JobId,
    delay: number,
    token?: string,
    opts?: MoveToDelayedEngineOpts
  ): Promise<boolean> {
    const build = () => retryBatch.buildPostgresDelayOptions(delay, opts);
    return this.runDelayMutation(id, token, build, 'critical');
  }

  override changeDelay(
    id: JobId,
    rawDelay: number,
    token?: string,
    opts?: MoveToDelayedEngineOpts
  ): Promise<boolean> {
    const build = () => retryBatch.buildPostgresDelayOptions(rawDelay, opts);
    return this.runDelayMutation(id, token, build);
  }

  override retryDlqDurable(
    queue: string,
    id?: JobId,
    count?: number,
    filter?: DlqFilter,
    opts?: RetryJobEngineOpts
  ): Promise<number> {
    if (!opts) return super.retryDlqDurable(queue, id, count, filter);
    return this.runQueueRefreshCount(queue, () =>
      retryBatch.retryPostgresDlqWithOpts(this.postgresStore, queue, id, count, filter, opts)
    );
  }

  override retryCompletedDurable(
    queue: string,
    id?: JobId,
    options: RetryCompletedOptions = {}
  ): Promise<number> {
    if (!retryBatch.hasV6RetryOptions(options))
      return super.retryCompletedDurable(queue, id, options);
    return this.runQueueRefreshCount(queue, () =>
      retryBatch.retryPostgresCompletedWithOpts(this.postgresStore, queue, id, options)
    );
  }

  override obliterate(queue: string, opts?: ObliterateOptions): void {
    super.obliterate(queue, opts);
    this.eventsManager.clearQueueHistory(queue);
  }

  override async obliterateDurable(queue: string, opts?: ObliterateOptions): Promise<void> {
    await super.obliterateDurable(queue, opts);
    this.eventsManager.clearQueueHistory(queue);
  }

  override moveActiveToWait(id: JobId, token?: string): Promise<boolean> {
    const opts = { preserveEarlierRunAt: true, onlyActive: true, relativeDelayMs: 0 };
    return this.runDelayMutation(id, token, () => opts, 'critical');
  }

  override changeWaitingDelay(id: JobId, delay: number): Promise<boolean> {
    return this.runPostgresOperation(() => this.changeDelay(id, delay));
  }

  override moveToWaitingChildrenOutcome(
    id: JobId,
    token?: string,
    opts?: MoveToWaitingChildrenOpts
  ): Promise<MoveToWaitingChildrenOutcome> {
    return this.withReady(() => {
      const tok = this.tokenFor(id, token) ?? undefined;
      return retryBatch.runPostgresWaitingChildrenOutcome(
        this.directMutationContext(),
        this.postgresStore,
        id,
        tok,
        opts
      );
    }, 'critical');
  }

  override async moveToWaitingChildren(
    id: JobId,
    token?: string,
    opts?: MoveToWaitingChildrenOpts
  ): Promise<boolean> {
    return (await this.moveToWaitingChildrenOutcome(id, token, opts)) === 'moved';
  }

  override discard(id: JobId, token?: string): Promise<boolean> {
    return this.withReady(() => {
      const ctx = this.directMutationContext();
      const tok = this.tokenFor(id, token) ?? undefined;
      return retryBatch.runPostgresDiscard(ctx, this.postgresStore, id, tok);
    }, 'critical');
  }

  override getDeduplicationJobId(queue: string, key: string): string | null {
    return this.postgresSnapshot.getByUniqueKey(queue, key)?.id ?? null;
  }

  override removeDeduplicationKey(queue: string, key: string): Promise<number> {
    return this.runPostgresOperation(() => {
      const ctx = this.directMutationContext();
      return retryBatch.runPostgresRemoveDeduplicationKey(ctx, this.postgresStore, queue, key);
    });
  }

  override removeJobDeduplicationKey(id: string): Promise<boolean> {
    return this.runDirect(id as JobId, () =>
      this.postgresStore.clearUniqueKeyWithResult(id as JobId)
    );
  }

  private clientReleaseDeps(): ClientReleaseDeps {
    return {
      clientJobs: this.clientJobs,
      activeTokens: this.activeTokens,
      lockTimeoutMs: this.postgresStore?.config?.lockTimeoutMs,
      tokenFor: (id) => this.tokenFor(id),
      forgetToken: (id) => this.forgetToken(id),
      unregisterClientJob: (clientId, id) => this.unregisterClientJob(clientId, id),
      releaseClientLease: (id, token) => this.postgresStore.releaseClientLease(id, token),
      refreshJob: (id, queueHint, notify) => this.refreshJob(id, queueHint, notify),
    };
  }

  override releaseClientJobs(clientId: string): Promise<number> {
    return this.runPostgresOperation(
      () => runClientReleaseSession(this.clientReleaseSessions, clientId, this.clientReleaseDeps()),
      'critical'
    );
  }

  override forceReleaseClientJobs(clientId: string): number {
    const deps = this.clientReleaseDeps();
    const admitted = this.operations.tryRunSync(() =>
      retryBatch.enqueueClientRelease(this.clientReleaseSessions, clientId, deps, (op) =>
        this.enqueueWrite(op)
      )
    );
    return admitted.accepted
      ? admitted.value
      : (this.clientReleaseSessions.get(clientId)?.leases.size ?? 0);
  }
}

import { delayArgument } from '../../domain/job/options';
import {
  normalizeProgress,
  priorityChange,
  validateUpdatedJobData,
} from '../../domain/job/mutations';
import type { JobId } from '../../domain/types/job';
import type {
  MoveToWaitingChildrenOpts,
  MoveToWaitingChildrenOutcome,
} from '../operations/jobStateTransitions';
import { movePostgresJobToWaitingChildrenOutcome } from '../../infrastructure/persistence/postgres/mutations';
import { PostgresQueueManagerCloud } from './cloud';
import {
  clearIdleClientReleaseSession,
  getOrCreateClientReleaseSession,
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

  override async shutdownPostgres(): Promise<void> {
    try {
      await super.shutdownPostgres();
    } finally {
      this.clientReleaseSessions.clear();
      this.locklessClaims.clear();
    }
  }

  override async cancel(id: JobId): Promise<boolean> {
    return await this.runPostgresOperation(async () => {
      await this.postgresReady;
      const queue = await this.postgresStore.cancelReturningQueue(id);
      if (queue === null) return false;
      this.invalidateQueueRefreshes(queue, id); // the committed row's queue, even if not local
      this.projectionRefreshes.supersede(id);
      this.forgetToken(id);
      this.postgresSnapshot.remove(id);
      return true;
    });
  }

  override async updateProgress(id: JobId, progress: number, message?: string): Promise<boolean> {
    // The base engine's setter rules (domain/job/mutations.ts): these overrides skip super.
    const update = normalizeProgress(progress, message);
    return await this.runPostgresOperation(async () => {
      await this.postgresReady;
      return await runDirectPostgresMutation(this.directMutationContext(), id, () =>
        this.postgresStore.updateProgressWithResult(id, update.progress, update.message)
      );
    }, 'critical');
  }

  override async checkpointResult(id: JobId, result: unknown, token?: string): Promise<boolean> {
    return await this.runPostgresOperation(async () => {
      await this.postgresReady;
      const effectiveToken =
        token !== undefined
          ? token
          : this.locklessClaims.has(id)
            ? (this.activeTokens.get(id) ?? undefined)
            : undefined;
      return await runDirectPostgresMutation(this.directMutationContext(), id, () =>
        this.postgresStore.checkpointResultWithResult(id, result, effectiveToken)
      );
    }, 'critical');
  }

  override async updateJobData(id: JobId, data: unknown): Promise<boolean> {
    // Serializable, with no size limit: 2.9.10 accepted any update size.
    const dataError = validateUpdatedJobData(data);
    if (dataError) throw new Error(dataError);
    return await this.runPostgresOperation(async () => {
      await this.postgresReady;
      return await runDirectPostgresMutation(this.directMutationContext(), id, () =>
        this.postgresStore.updateDataWithResult(id, data)
      );
    });
  }

  override async changePriority(id: JobId, priority: number, lifo?: boolean): Promise<boolean> {
    // The base engine's change (no super call): missing priority 0, a boolean lifo.
    const change = priorityChange(priority, lifo);
    return await this.runPostgresOperation(async () => {
      await this.postgresReady;
      return await runDirectPostgresMutation(this.directMutationContext(), id, () =>
        this.postgresStore.changePriorityWithResult(id, change.priority, change.lifo)
      );
    });
  }

  override async promote(id: JobId): Promise<boolean> {
    return await this.runPostgresOperation(async () => {
      await this.postgresReady;
      return await runDirectPostgresMutation(this.directMutationContext(), id, () =>
        this.postgresStore.promoteWithResult(id)
      );
    });
  }

  override async promoteJobs(queue: string, count?: number): Promise<number> {
    return await this.runPostgresOperation(async () => {
      await this.postgresReady;
      const promoted = await this.postgresStore.promoteMany(queue, count);
      if (promoted.length > 0) await this.refreshQueueAfterCommit(queue);
      return promoted.length;
    });
  }

  override async moveToDelayed(id: JobId, delay: number, token?: string): Promise<boolean> {
    return await this.runPostgresOperation(() => this.changeDelay(id, delay, token), 'critical');
  }

  override async changeDelay(id: JobId, rawDelay: number, token?: string): Promise<boolean> {
    // The base engine's argument rule (moveToDelayed delegates here): no super call. A
    // negative delay is clamped to now, as this engine did on 2.9.10 (`now + max(0, delay)`;
    // the SQLite engine kept the past run time, and each keeps its own result).
    const delay = Math.max(0, delayArgument(rawDelay));
    return await this.runPostgresOperation(async () => {
      await this.postgresReady;
      const usedToken = this.tokenFor(id, token) ?? undefined;
      return await runDirectPostgresMutation(
        this.directMutationContext(),
        id,
        () =>
          this.postgresStore.changeDelayWithResult(id, 0, usedToken, { relativeDelayMs: delay }),
        { forgetToken: usedToken }
      );
    });
  }

  override async moveActiveToWait(id: JobId, token?: string): Promise<boolean> {
    return await this.runPostgresOperation(async () => {
      await this.postgresReady;
      const usedToken = this.tokenFor(id, token) ?? undefined;
      return await runDirectPostgresMutation(
        this.directMutationContext(),
        id,
        () =>
          this.postgresStore.changeDelayWithResult(id, 0, usedToken, {
            preserveEarlierRunAt: true,
            onlyActive: true,
            relativeDelayMs: 0,
          }),
        { forgetToken: usedToken }
      );
    }, 'critical');
  }

  override async changeWaitingDelay(id: JobId, delay: number): Promise<boolean> {
    return await this.runPostgresOperation(() => this.changeDelay(id, delay));
  }

  override async moveToWaitingChildrenOutcome(
    id: JobId,
    token?: string,
    opts?: MoveToWaitingChildrenOpts
  ): Promise<MoveToWaitingChildrenOutcome> {
    return await this.runPostgresOperation(async () => {
      await this.postgresReady;
      const usedToken = this.tokenFor(id, token) ?? undefined;
      const outcome: MoveToWaitingChildrenOutcome = this.postgresStore.context
        ? await movePostgresJobToWaitingChildrenOutcome(
            this.postgresStore.context,
            id,
            usedToken,
            opts
          )
        : (await this.postgresStore.moveToWaitingChildren(id, usedToken))
          ? 'moved'
          : 'not-active';
      if (outcome === 'moved') {
        if (usedToken !== undefined && this.activeTokens.get(id) === usedToken) {
          this.forgetToken(id);
        }
        await this.refreshJob(id);
      }
      return outcome;
    }, 'critical');
  }

  override async moveToWaitingChildren(
    id: JobId,
    token?: string,
    opts?: MoveToWaitingChildrenOpts
  ): Promise<boolean> {
    return (await this.moveToWaitingChildrenOutcome(id, token, opts)) === 'moved';
  }

  override async discard(id: JobId, token?: string): Promise<boolean> {
    return await this.runPostgresOperation(async () => {
      await this.postgresReady;
      const usedToken = this.tokenFor(id, token) ?? undefined;
      const removed = await this.postgresStore.discard(id, usedToken);
      if (removed) {
        if (usedToken !== undefined && this.activeTokens.get(id) === usedToken) {
          this.forgetToken(id);
        } else if (!this.activeTokens.has(id)) {
          this.detachClient(id);
        }
        await this.refreshJob(id);
      }
      return removed;
    }, 'critical');
  }

  override getDeduplicationJobId(queue: string, key: string): string | null {
    return this.postgresSnapshot.getByUniqueKey(queue, key)?.id ?? null;
  }

  override async removeDeduplicationKey(queue: string, key: string): Promise<number> {
    return await this.runPostgresOperation(async () => {
      const job = this.postgresSnapshot.getByUniqueKey(queue, key);
      if (!job) return 0;
      const removed = await runDirectPostgresMutation(this.directMutationContext(), job.id, () =>
        this.postgresStore.clearUniqueKeyWithResult(job.id)
      );
      return removed ? 1 : 0;
    });
  }

  override async removeJobDeduplicationKey(id: string): Promise<boolean> {
    return await this.runPostgresOperation(async () => {
      await this.postgresReady;
      return await runDirectPostgresMutation(this.directMutationContext(), id as JobId, () =>
        this.postgresStore.clearUniqueKeyWithResult(id as JobId)
      );
    });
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

  override async releaseClientJobs(clientId: string): Promise<number> {
    return await this.runPostgresOperation(
      () => runClientReleaseSession(this.clientReleaseSessions, clientId, this.clientReleaseDeps()),
      'critical'
    );
  }

  override forceReleaseClientJobs(clientId: string): number {
    const deps = this.clientReleaseDeps();
    const admitted = this.operations.tryRunSync(() => {
      const session = getOrCreateClientReleaseSession(this.clientReleaseSessions, clientId, deps);
      const tracked = session?.leases.size ?? 0;
      if (tracked > 0 && session) {
        try {
          this.enqueueWrite(() =>
            runClientReleaseSession(this.clientReleaseSessions, clientId, deps)
              .then(() => undefined)
              .finally(() =>
                clearIdleClientReleaseSession(this.clientReleaseSessions, clientId, session)
              )
          );
        } catch (error) {
          clearIdleClientReleaseSession(this.clientReleaseSessions, clientId, session);
          throw error;
        }
      }
      return tracked;
    });
    return admitted.accepted
      ? admitted.value
      : (this.clientReleaseSessions.get(clientId)?.leases.size ?? 0);
  }
}

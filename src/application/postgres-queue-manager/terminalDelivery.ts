import { FailureReason } from '../../domain/types/dlq';
import type { JobId, KeepJobsPolicy } from '../../domain/types/job';
import type { AckBatchOutcome, AckOutcome, CompletionOptions } from '../types/ack';
import { applyPostgresBatchCompletion } from './batchSnapshot';
import { PostgresQueueManagerQueries } from './queries';

/** Terminal delivery transitions drained before the PostgreSQL pool closes. */
export class PostgresQueueManagerTerminalDelivery extends PostgresQueueManagerQueries {
  override async ack(
    id: JobId,
    result?: unknown,
    token?: string,
    options: CompletionOptions = {}
  ): Promise<AckOutcome> {
    return await this.runPostgresOperation(
      () => this.ackPostgres(id, result, token, options),
      'critical'
    );
  }

  override async ackBatch(ids: JobId[], tokens?: string[]): Promise<AckBatchOutcome> {
    return await this.runPostgresOperation(
      () => this.completeBatch(ids.map((id, index) => ({ id, token: tokens?.[index] }))),
      'critical'
    );
  }

  override async ackBatchWithResults(
    items: Array<{ id: JobId; result: unknown; token?: string } & CompletionOptions>
  ): Promise<AckBatchOutcome> {
    return await this.runPostgresOperation(() => this.completeBatch(items), 'critical');
  }

  override async fail(
    id: JobId,
    error?: string,
    token?: string,
    unrecoverable = false,
    stack?: string[],
    removeOnFail?: KeepJobsPolicy,
    retryDelay?: number
  ): Promise<AckOutcome> {
    return await this.runPostgresOperation(
      () => this.failPostgres(id, error, token, { unrecoverable, stack, removeOnFail, retryDelay }),
      'critical'
    );
  }

  override async failWithReason(
    id: JobId,
    error: string | undefined,
    reason: FailureReason
  ): Promise<AckOutcome> {
    return await this.runPostgresOperation(
      () =>
        this.failPostgres(id, error, undefined, {
          unrecoverable: reason === FailureReason.Timeout,
          failureReason: reason,
        }),
      'critical'
    );
  }

  private requireToken(id: JobId, supplied?: string): string {
    const token = this.tokenFor(id, supplied);
    if (!token) throw new Error(`Lock token required for job ${String(id)}`);
    return token;
  }

  private async ackPostgres(
    id: JobId,
    result: unknown,
    token: string | undefined,
    options: CompletionOptions
  ): Promise<AckOutcome> {
    await this.postgresReady;
    const usedToken = this.requireToken(id, token);
    const direct = Boolean(this.directEvents && this.projectionRefreshes);
    const knownQueue = this.postgresSnapshot.get(id)?.job.queue ?? '';
    const startEpoch = direct && knownQueue ? this.directEvents.epoch(knownQueue) : -1;
    const ticket = direct ? this.projectionRefreshes.beginDirect(id, knownQueue) : undefined;
    const directOp = direct ? this.directEvents.beginDirectOp(id) : undefined;
    let transition: Awaited<ReturnType<typeof this.postgresStore.complete>>;
    try {
      transition = await this.postgresStore.complete(
        id,
        usedToken,
        result,
        options.removeOnComplete
      );
    } catch (error) {
      if (directOp) this.directEvents.endDirectOp(id, directOp);
      if (ticket) this.projectionRefreshes.cancelDirect(ticket);
      await this.refreshJob(id, knownQueue || undefined, false);
      throw error;
    }
    const delivered = directOp ? this.directEvents.endDirectOp(id, directOp) : undefined;
    if (this.activeTokens.get(id) === usedToken) this.forgetToken(id);
    else if (transition.applied && !this.activeTokens.has(id)) this.detachClient(id);
    const queue = transition.job?.queue ?? (knownQueue || undefined);
    const epochMatched =
      direct &&
      queue !== undefined &&
      knownQueue === queue &&
      this.directEvents.epoch(queue) === startEpoch;
    if (
      transition.applied &&
      ticket &&
      delivered &&
      epochMatched &&
      this.projectionRefreshes.consumeDirect(ticket, queue)
    ) {
      this.invalidateQueueRefreshes(queue, id);
      applyPostgresBatchCompletion(
        this.postgresSnapshot,
        { id, result },
        { ...transition, removed: transition.removed ?? false }
      );
      if (
        !this.directEvents.settleDirectWrite(
          id,
          queue,
          transition.eventId,
          startEpoch,
          delivered,
          true
        )
      ) {
        await this.refreshJob(id, queue, true);
      }
    } else {
      if (ticket) this.projectionRefreshes.cancelDirect(ticket);
      await this.refreshJob(id, queue, transition.applied);
    }
    if (transition.repeatSuccessorId) {
      await this.refreshJob(transition.repeatSuccessorId, queue);
    }
    if (transition.applied) return;
    if (transition.alreadyFinalized) return { applied: false, reason: 'already-finalized' };
    throw new Error(`Invalid or expired lock token for job ${String(id)}`);
  }

  private async completeBatch(
    items: Array<{ id: JobId; result?: unknown; token?: string } & CompletionOptions>
  ): Promise<AckBatchOutcome> {
    if (items.length === 0) return;
    if (new Set(items.map((item) => String(item.id))).size === items.length) {
      await this.postgresReady;
      const inputs = items.map((item) => ({
        id: item.id,
        token: this.requireToken(item.id, item.token),
        result: item.result,
        removeOnComplete: item.removeOnComplete,
      }));
      const epochs = new Map<JobId, { queue: string; epoch: number }>();
      const directOps = new Map<JobId, ReturnType<typeof this.directEvents.beginDirectOp>>();
      const tickets = new Map(
        items.map((item) => {
          const knownQueue = this.postgresSnapshot.get(item.id)?.job.queue ?? '';
          if (knownQueue) {
            epochs.set(item.id, { queue: knownQueue, epoch: this.directEvents.epoch(knownQueue) });
          }
          directOps.set(item.id, this.directEvents.beginDirectOp(item.id));
          return [item.id, this.projectionRefreshes.beginDirect(item.id, knownQueue)];
        })
      );
      let transitions: Awaited<ReturnType<typeof this.postgresStore.completeMany>>;
      try {
        transitions = await this.postgresStore.completeMany(inputs);
      } catch (error) {
        for (const [id, op] of directOps) this.directEvents.endDirectOp(id, op);
        for (const ticket of tickets.values()) this.projectionRefreshes.cancelDirect(ticket);
        await this.refreshJobs(
          items.map(({ id }) => id),
          undefined,
          false
        );
        throw error;
      }
      const repeatSuccessorsByQueue = new Map<string, JobId[]>();
      const refreshIds = new Map<JobId, (typeof transitions)[number]>();
      const ignoredIndices: number[] = [];
      for (let index = 0; index < transitions.length; index++) {
        const transition = transitions[index];
        const item = items[index];
        if (this.activeTokens.get(item.id) === inputs[index].token) this.forgetToken(item.id);
        else if (transition.applied && !this.activeTokens.has(item.id)) this.detachClient(item.id);
        const delivered = this.directEvents.endDirectOp(item.id, directOps.get(item.id)!);
        const ticket = tickets.get(item.id);
        const queue = transition.job?.queue ?? this.postgresSnapshot.get(item.id)?.job.queue;
        const captured = epochs.get(item.id);
        const epochMatched =
          queue !== undefined &&
          captured !== undefined &&
          captured.queue === queue &&
          this.directEvents.epoch(queue) === captured.epoch;
        if (
          transition.applied &&
          ticket &&
          epochMatched &&
          this.projectionRefreshes.consumeDirect(ticket, queue)
        ) {
          this.invalidateQueueRefreshes(queue, item.id);
          applyPostgresBatchCompletion(this.postgresSnapshot, item, transition);
          if (
            !this.directEvents.settleDirectWrite(
              item.id,
              queue,
              transition.eventId,
              captured.epoch,
              delivered,
              true
            )
          ) {
            refreshIds.set(item.id, transition);
          }
        } else {
          if (ticket) this.projectionRefreshes.cancelDirect(ticket);
          refreshIds.set(item.id, transition);
        }
        if (transition.repeatSuccessorId) {
          const successorQueue = queue ?? '';
          const ids = repeatSuccessorsByQueue.get(successorQueue);
          if (ids) ids.push(transition.repeatSuccessorId);
          else repeatSuccessorsByQueue.set(successorQueue, [transition.repeatSuccessorId]);
        }
        if (!transition.applied) {
          ignoredIndices.push(index);
        }
      }
      await Promise.all([
        ...[...refreshIds].map(([id, { job, applied }]) =>
          this.refreshJob(id, job?.queue, applied)
        ),
        ...[...repeatSuccessorsByQueue].map(([q, ids]) => this.refreshJobs(ids, q || undefined)),
      ]);
      return ignoredIndices.length === 0
        ? undefined
        : { ignoredIndices, ignoredIds: ignoredIndices.map((index) => items[index].id) };
    }

    const ignoredIndices: number[] = [];
    for (let index = 0; index < items.length; index++) {
      const outcome = await this.ackPostgres(
        items[index].id,
        items[index].result,
        items[index].token,
        items[index]
      );
      if (outcome) ignoredIndices.push(index);
    }
    return ignoredIndices.length === 0
      ? undefined
      : { ignoredIndices, ignoredIds: ignoredIndices.map((index) => items[index].id) };
  }

  private async failPostgres(
    id: JobId,
    error: string | undefined,
    token: string | undefined,
    options: {
      unrecoverable?: boolean;
      stack?: string[];
      removeOnFail?: KeepJobsPolicy;
      retryDelay?: number;
      failureReason?: FailureReason;
    }
  ): Promise<AckOutcome> {
    await this.postgresReady;
    const usedToken = this.requireToken(id, token);
    const transition = await this.postgresStore.fail({
      id,
      token: usedToken,
      error,
      ...options,
    });
    if (this.activeTokens.get(id) === usedToken) this.forgetToken(id);
    else if (transition.applied && !this.activeTokens.has(id)) this.detachClient(id);
    await this.refreshJob(id, transition.job?.queue, transition.applied);
    if (transition.applied) return;
    if (transition.alreadyFinalized) return { applied: false, reason: 'already-finalized' };
    throw new Error(`Invalid or expired lock token for job ${String(id)}`);
  }
}

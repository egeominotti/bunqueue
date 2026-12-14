import type { CronScheduler } from '../../infrastructure/scheduler/cronScheduler';
import type { PostgresQueueStore } from '../../infrastructure/persistence/postgres';
import { isPostgresStartupAbortedError } from '../../infrastructure/persistence/postgres/startupRetry';
import { throwDeferredWriteErrors, type PostgresDeferredWriteQueue } from './deferredWrites';
import type { PostgresDirectEvents } from './directEvents';
import {
  applyPostgresEventMetrics,
  hydratePostgresLifetimeMetrics,
  type PostgresMetricCounters,
  type PostgresPerQueueMetrics,
} from './lifetimeMetrics';
import type { PostgresOperationGate } from './operationGate';
import { syncPostgresGlobalConcurrencyWake } from './limitViews';
import type { PostgresProjectionRefreshes } from './projectionRefreshes';
import type { PostgresQueueRefreshes } from './queueRefreshes';
import type { PostgresQueueSnapshot } from './snapshot';
import type { PostgresStartupEventBuffer } from './startupEventBuffer';

export interface PostgresStartupContext {
  readonly postgresStore: PostgresQueueStore;
  readonly postgresSnapshot: PostgresQueueSnapshot;
  readonly cronScheduler: CronScheduler;
  readonly metrics: PostgresMetricCounters;
  readonly perQueueMetrics: PostgresPerQueueMetrics;
  readonly projectionRefreshes: PostgresProjectionRefreshes;
  readonly getEventBuffer: () => PostgresStartupEventBuffer | null;
  readonly onFinalized: (baselineCommitSeq: number) => void;
}

export async function initializePostgresManagerState(ctx: PostgresStartupContext): Promise<void> {
  await ctx.postgresStore.initialize();
  const step = <T>(name: string, op: () => Promise<T>) =>
    ctx.postgresStore.runStartupStep(name, op, false);
  for (let attempt = 0; attempt < 2; attempt++) {
    const buffer = ctx.getEventBuffer();
    if (!buffer) return;
    const { rows, results, crons, states, completedCountsByQueue } = await step(
      'snapshot-load',
      () => {
        buffer.reset();
        return ctx.postgresStore.loadManagerSnapshot();
      }
    );
    const events = buffer.take();
    if (!events && attempt === 0) continue;
    ctx.postgresSnapshot.hydrate(rows, completedCountsByQueue, results);
    ctx.cronScheduler.load([...crons]);
    for (const state of states) {
      ctx.postgresSnapshot.setQueueState(state);
      syncPostgresGlobalConcurrencyWake(ctx.postgresStore, state.queue, null, state);
    }
    for (const event of events ?? []) {
      ctx.postgresSnapshot.apply(event);
      applyPostgresEventMetrics(ctx.metrics, ctx.perQueueMetrics, event, false);
    }
    await step('lifetime-metrics', () =>
      ctx.postgresStore.finalizeLifetimeMetrics((lifetimeMetrics) => {
        hydratePostgresLifetimeMetrics(ctx.metrics, ctx.perQueueMetrics, lifetimeMetrics);
        ctx.onFinalized(lifetimeMetrics.baselineCommitSeq);
        ctx.projectionRefreshes.start();
      })
    );
    return;
  }
}

export interface PostgresShutdownContext {
  readonly postgresStore: PostgresQueueStore;
  readonly queueRefreshes: PostgresQueueRefreshes;
  readonly projectionRefreshes: PostgresProjectionRefreshes;
  readonly directEvents: PostgresDirectEvents;
  readonly operations: PostgresOperationGate;
  readonly writes: PostgresDeferredWriteQueue;
  readonly postgresReady: Promise<void>;
  readonly stopBaseRuntime: () => void;
  readonly unsubscribeEvent: () => void;
  readonly unsubscribeInvalidation: () => void;
}

export async function shutdownPostgresManagerState(ctx: PostgresShutdownContext): Promise<void> {
  ctx.postgresStore.abortStartup();
  ctx.queueRefreshes.stop();
  ctx.projectionRefreshes.close();
  ctx.directEvents.clear();
  await ctx.operations.closeAndDrain();
  ctx.stopBaseRuntime();
  ctx.unsubscribeEvent();
  ctx.unsubscribeInvalidation();
  const errors = await ctx.writes.closeAndDrain();
  let readyError: unknown;
  await ctx.postgresReady.catch((error) => {
    if (isPostgresStartupAbortedError(error)) return;
    readyError = error;
    errors.push(error);
  });
  await Promise.allSettled([ctx.queueRefreshes.settled(), ctx.projectionRefreshes.drain()]);
  try {
    await ctx.postgresStore.close();
  } catch (error) {
    if (error !== readyError) errors.push(error);
  }
  throwDeferredWriteErrors(errors, 'PostgreSQL shutdown failed');
}

import type { JobId } from '../../domain/types/job';
import { PostgresQueueStore } from '../../infrastructure/persistence/postgres';
import type { PostgresDeliveredStoreEvent } from '../../infrastructure/persistence/postgres';
import { QueueManager } from '../queueManager';
import { stopBackgroundTasks } from '../backgroundTasks';
import { detachClientJob } from '../clientOwnership';
import type { PostgresQueueManagerConfig } from './config';
import { PostgresDeferredWriteQueue } from './deferredWrites';
import { canApplyPostgresEventDirectly, PostgresDirectEvents } from './directEvents';
import {
  applyPostgresEventMetrics,
  buildPostgresBroadcastEvent,
  postgresEventType,
} from './lifetimeMetrics';
import { initializePostgresManagerState, shutdownPostgresManagerState } from './startup';
import { PostgresQueueSnapshot } from './snapshot';
import { PostgresStartupEventBuffer } from './startupEventBuffer';
import { PostgresOperationGate, type PostgresOperationPriority } from './operationGate';
import {
  applyPostgresJobProjection,
  applyPostgresPrunedEvent,
  replacePostgresQueueSnapshot,
} from './batchSnapshot';
import { PostgresProjectionRefreshes, type PostgresJobProjection } from './projectionRefreshes';
import { PostgresQueueRefreshes } from './queueRefreshes';
import { PostgresQueueLoads } from './queueLoads';
import { postgresRetryDelayMs } from '../../infrastructure/persistence/postgres/maintenanceSchedule';

export abstract class PostgresQueueManagerState extends QueueManager {
  protected readonly postgresStore: PostgresQueueStore;
  protected readonly postgresSnapshot: PostgresQueueSnapshot;
  protected readonly activeTokens = new Map<JobId, string>();
  protected readonly postgresReady: Promise<void>;
  private readonly queueRefreshes: PostgresQueueRefreshes;
  /** What changes while full-queue refreshes load; see `invalidateQueueRefreshes`. */
  private readonly queueLoads = new PostgresQueueLoads();
  private snapshotEventBuffer: PostgresStartupEventBuffer | null = new PostgresStartupEventBuffer();
  private terminalMetricBaselineCommitSeq = 0;
  private readonly unsubscribeEvent: () => void;
  private readonly unsubscribeInvalidation: () => void;
  private readonly writes = new PostgresDeferredWriteQueue();
  protected readonly operations: PostgresOperationGate;
  protected readonly projectionRefreshes: PostgresProjectionRefreshes;
  protected readonly directEvents = new PostgresDirectEvents();
  private shutdownPromise: Promise<void> | null = null;
  private shutdownComplete = false;
  private baseStopped = false;

  constructor(config: PostgresQueueManagerConfig) {
    const { postgres, ...baseConfig } = config;
    super(baseConfig);
    if (this.backgroundTaskHandles) stopBackgroundTasks(this.backgroundTaskHandles);
    this.postgresStore = new PostgresQueueStore({
      ...postgres,
      maxQueueEvents: this.config.maxQueueEvents,
      maxMetricDataPoints: this.config.maxMetricDataPoints,
      maxCompletedJobs: this.config.maxCompletedJobs,
      maxJobResults: this.config.maxJobResults,
    });
    this.postgresSnapshot = new PostgresQueueSnapshot(
      this.config.maxCompletedJobs,
      this.config.maxJobResults,
      this.postgresStore.config.maxCompletedPayloadBytes
    );
    this.operations = new PostgresOperationGate(
      this.postgresStore.config.maxConcurrentOperations,
      this.postgresStore.config.maxQueuedOperations
    );
    this.projectionRefreshes = new PostgresProjectionRefreshes(
      (requests) =>
        this.queueLoads.loadProjections(() => this.postgresStore.loadJobProjections(requests)),
      (id, projection, _ownWrite, queue) => this.applyProjection(id, projection, queue),
      (queue, id, error) => this.postgresStore.reportProjectionRefresh(queue, id, error),
      postgresRetryDelayMs(this.postgresStore.config)
    );
    this.unsubscribeEvent = this.postgresStore.onEvent((event) => this.onStoreEvent(event));
    this.unsubscribeInvalidation = this.postgresStore.onInvalidation((queue) => {
      this.directEvents.onInvalidation(queue);
      this.scheduleQueueRefresh(queue);
    });
    this.queueRefreshes = new PostgresQueueRefreshes(
      () => this.postgresReady,
      (queue) => this.refreshQueue(queue),
      (queue, error) => this.postgresStore.reportQueueRefresh(queue, error),
      postgresRetryDelayMs(this.postgresStore.config)
    );
    this.postgresReady = this.initializePostgres();
  }
  async waitUntilReady(): Promise<void> {
    await this.postgresReady;
  }
  async flushPostgresWrites(): Promise<void> {
    await this.postgresReady;
    await this.writes.flush();
  }
  async shutdownPostgres(): Promise<void> {
    if (this.shutdownComplete) return;
    if (!this.shutdownPromise) {
      const attempt = this.performPostgresShutdown()
        .then(() => {
          this.shutdownComplete = true;
        })
        .finally(() => {
          if (this.shutdownPromise === attempt && !this.shutdownComplete) {
            this.shutdownPromise = null;
          }
        });
      this.shutdownPromise = attempt;
    }
    await this.shutdownPromise;
  }
  override shutdown(): void {
    void this.shutdownPostgres().catch(() => undefined);
  }
  private async performPostgresShutdown(): Promise<void> {
    await shutdownPostgresManagerState({
      postgresStore: this.postgresStore,
      queueRefreshes: this.queueRefreshes,
      projectionRefreshes: this.projectionRefreshes,
      directEvents: this.directEvents,
      operations: this.operations,
      writes: this.writes,
      postgresReady: this.postgresReady,
      stopBaseRuntime: () => this.stopBaseRuntime(),
      unsubscribeEvent: this.unsubscribeEvent,
      unsubscribeInvalidation: this.unsubscribeInvalidation,
    });
  }
  protected tokenFor(id: JobId, token?: string): string | null {
    return token ?? this.activeTokens.get(id) ?? this.postgresSnapshot.get(id)?.token ?? null;
  }
  protected forgetToken(id: JobId): void {
    this.activeTokens?.delete(id);
    this.detachClient(id);
  }
  protected detachClient(id: JobId): void {
    if (!this.clientJobs || !this.clientJobOwners) return;
    detachClientJob(id, { clientJobs: this.clientJobs, clientJobOwners: this.clientJobOwners });
  }
  protected runPostgresOperation<T>(
    operation: () => Promise<T>,
    priority?: PostgresOperationPriority,
    signal?: AbortSignal
  ): Promise<T> {
    return this.operations.run(operation, priority, signal);
  }

  /**
   * Install one queue's read model, except the jobs that changed after its snapshot (issue
   * #161): they keep their newer local state, which their own projections or reloads
   * install. A read model older than one installed meanwhile is dropped, and reloaded when
   * its load began after that one's (`PostgresQueueLoads.claim`).
   */
  protected async refreshQueue(queue: string): Promise<void> {
    const fence = this.queueLoads.begin(queue);
    try {
      const { rows, state, exists, results, horizon, completedCount } =
        await this.postgresStore.loadQueueReadModel(queue);
      const claim = this.queueLoads.claim(fence, horizon);
      if (claim === 'reload') this.scheduleQueueRefresh(queue);
      if (claim !== 'install') return;
      const keep = (id: JobId) => fence.changedAfter(id, horizon);
      this.projectionRefreshes.supersedeQueue(queue, keep);
      this.directEvents.onQueueRefreshed(queue, keep);
      if (exists) {
        replacePostgresQueueSnapshot(
          this.postgresSnapshot,
          this.activeTokens,
          queue,
          rows,
          state,
          results,
          keep,
          (id) => this.detachClient(id),
          completedCount
        );
      } else {
        for (const id of this.postgresSnapshot.removeQueue(queue, keep)) this.forgetToken(id);
      }
    } finally {
      this.queueLoads.end(fence);
    }
  }
  protected async refreshQueueAfterCommit(queue: string): Promise<void> {
    try {
      await this.refreshQueue(queue);
      this.postgresStore.reportQueueRefresh(queue, null);
    } catch (error) {
      this.postgresStore.reportQueueRefresh(queue, error);
      this.scheduleQueueRefresh(queue);
    }
  }
  protected enqueueWrite(operation: () => Promise<void>): void {
    this.writes.enqueue(operation);
  }
  private async initializePostgres(): Promise<void> {
    await initializePostgresManagerState({
      postgresStore: this.postgresStore,
      postgresSnapshot: this.postgresSnapshot,
      cronScheduler: this.cronScheduler,
      metrics: this.metrics,
      perQueueMetrics: this.perQueueMetrics,
      projectionRefreshes: this.projectionRefreshes,
      getEventBuffer: () => this.snapshotEventBuffer,
      onFinalized: (baselineCommitSeq) => {
        this.terminalMetricBaselineCommitSeq = baselineCommitSeq;
        this.snapshotEventBuffer = null;
      },
    });
  }
  private scheduleQueueRefresh(queue: string): void {
    this.queueRefreshes.schedule(queue);
  }
  /** Record an own commit to job `id` so in-flight queue refreshes preserve its newer local state. */
  protected invalidateQueueRefreshes(queue: string | undefined, id: JobId): void {
    this.queueLoads.jobChanged(queue, id);
  }
  private applyProjection(id: JobId, projection: PostgresJobProjection, queue: string): void {
    const queues = [queue, this.postgresSnapshot.get(id)?.job.queue, projection.row?.job.queue];
    this.queueLoads.projectionInstalled([...queues, projection.completion?.queue], id, projection);
    applyPostgresJobProjection(this.postgresSnapshot, this.activeTokens, id, projection, (j) =>
      this.detachClient(j)
    );
  }

  private onStoreEvent(event: PostgresDeliveredStoreEvent): void {
    const startupBuffer = this.snapshotEventBuffer;
    if (event.type === 'completions-pruned' || event.type === 'dlq-pruned') {
      applyPostgresPrunedEvent(
        event,
        this.postgresSnapshot,
        this.queueLoads,
        this.projectionRefreshes,
        startupBuffer,
        (q) => this.scheduleQueueRefresh(q)
      );
      return;
    }
    this.queueLoads.jobChanged(event.queue, event.jobId, event.commitSeq);
    const direct = this.directEvents;
    const current = this.postgresSnapshot.get(event.jobId);
    const missingActiveLease =
      event.state === 'active' &&
      event.type !== 'pulled' &&
      (current?.state !== 'active' || current.token === null);
    const action = canApplyPostgresEventDirectly(
      event,
      direct.onEventDelivered(event),
      direct.hasInFlightDirect(event.jobId),
      this.projectionRefreshes.has(event.jobId),
      this.activeTokens.has(event.jobId) || missingActiveLease,
      this.queueLoads.isLoading(event.queue)
    );
    startupBuffer?.capture(event);
    if (startupBuffer) this.postgresSnapshot.apply(event);
    if (startupBuffer?.overflowed) this.scheduleQueueRefresh(event.queue);
    else if (!startupBuffer && action === 'apply') this.postgresSnapshot.apply(event);
    else if (!startupBuffer && action === 'refresh') {
      this.projectionRefreshes.request(event.jobId, event.queue);
    }
    const mapped = postgresEventType(event.type);
    if (!mapped) return;
    if (!startupBuffer) {
      applyPostgresEventMetrics(
        this.metrics,
        this.perQueueMetrics,
        event,
        event.commitSeq > this.terminalMetricBaselineCommitSeq
      );
    }
    this.eventsManager.broadcast(buildPostgresBroadcastEvent(event, mapped));
  }

  /** Answer WaitJob completion result from the authoritative completion record (issue #162). */
  override async capturedCompletionResult(jobId: JobId): Promise<unknown> {
    return (await this.getCompletionAsync(jobId)).result;
  }
  protected applyPostgresClaim(
    claim: Parameters<PostgresQueueSnapshot['claim']>[0],
    startEpoch?: number,
    delivered: readonly number[] = []
  ): void {
    const { id, queue } = claim.job;
    this.projectionRefreshes.supersede(id);
    this.invalidateQueueRefreshes(queue, id);
    this.activeTokens.set(id, claim.token);
    this.postgresSnapshot.claim(claim);
    if (startEpoch === undefined) return;
    if (
      !this.directEvents.settleDirectWrite(id, queue, claim.eventId, startEpoch, delivered, true)
    ) {
      this.projectionRefreshes.request(id, queue);
    }
  }
  private stopBaseRuntime(): void {
    if (this.baseStopped) return;
    this.baseStopped = true;
    super.shutdown();
  }
}

import type { DlqEntry, DlqFilter, DlqStats } from '../../domain/types/dlq';
import type { Job, JobId } from '../../domain/types/job';
import type { PostgresCounts } from '../../infrastructure/persistence/postgres';
import { assertPostgresOperationNotAborted } from '../../infrastructure/persistence/postgres/transactionRetry';
import { PostgresQueueManagerGroupQueries } from './groupQueries';
import { buildPostgresDlqStats, formatPostgresJobCounts } from './snapshotViews';
import { waitForPostgresJobCompletion } from './waitCompletion';

export class PostgresQueueManagerQueries extends PostgresQueueManagerGroupQueries {
  override getJobIndex() {
    return this.postgresSnapshot.locations();
  }

  override getCompletedJobs() {
    return this.postgresSnapshot.completedIds();
  }

  override getDepCompletions() {
    return this.postgresSnapshot.completionIds();
  }

  override async getJob(jobId: JobId): Promise<Job | null> {
    return await this.runPostgresOperation(async () => {
      await this.postgresReady;
      const row = await this.fetchPostgresJob(jobId);
      return row?.job ?? null;
    });
  }

  override async getJobState(jobId: JobId): Promise<string> {
    return await this.runPostgresOperation(async () => {
      await this.postgresReady;
      const row = await this.fetchPostgresJob(jobId);
      return row?.state ?? 'unknown';
    });
  }

  override getResult(jobId: JobId): unknown {
    return this.postgresSnapshot.getResult(jobId);
  }

  override async getCompletionAsync(jobId: JobId): Promise<{ found: boolean; result: unknown }> {
    return await this.runPostgresOperation(async () => {
      await this.postgresReady;
      return await this.postgresStore.getResult(jobId);
    });
  }

  override async getResultAsync(jobId: JobId): Promise<unknown> {
    return (await this.getCompletionAsync(jobId)).result;
  }

  override waitForJobCompletion(jobId: JobId, timeoutMs: number, signal?: AbortSignal) {
    const register = (id: JobId, ms: number, waitSignal: AbortSignal) =>
      super.waitForJobCompletion(id, ms, waitSignal);
    return waitForPostgresJobCompletion(this, register, jobId, timeoutMs, signal);
  }

  override waitForJobResult(jobId: JobId, timeoutMs: number, signal?: AbortSignal) {
    return this.waitForJobCompletion(jobId, timeoutMs, signal).then(async (completed) => ({
      completed,
      result: completed ? await this.getResultAsync(jobId) : undefined,
    }));
  }

  override async getChildrenValues(parentJobId: JobId): Promise<Record<string, unknown>> {
    return await this.runPostgresOperation(async () => {
      await this.postgresReady;
      return await this.postgresStore.getChildrenValues(parentJobId);
    });
  }

  override getJobByCustomId(customId: string): Job | null {
    return this.postgresSnapshot.getByCustomId(customId);
  }

  override getProgress(jobId: JobId): { progress: number; message: string | null } | null {
    const row = this.postgresSnapshot.get(jobId);
    if (row?.state !== 'active') return null;
    return { progress: row.job.progress, message: row.job.progressMessage };
  }

  override getJobs(
    queue: string,
    options: { state?: string | string[]; start?: number; end?: number; asc?: boolean } = {}
  ): Job[] {
    return this.postgresSnapshot.list(queue, options);
  }

  override count(queue: string): number {
    const counts = this.postgresSnapshot.counts(queue);
    return counts.waiting + counts.prioritized + counts.delayed;
  }

  override listQueues(): string[] {
    return this.postgresSnapshot.queueNames();
  }

  override getCountsPerPriority(queue: string): Record<number, number> {
    return this.postgresSnapshot.priorities(queue);
  }

  override getDlq(queue: string, count?: number): Job[] {
    return this.postgresSnapshot
      .dlq(queue, count === undefined ? undefined : { limit: count })
      .map((entry) => entry.job);
  }

  override getDlqEntries(queue: string, filter?: DlqFilter): DlqEntry[] {
    return this.postgresSnapshot.dlq(queue, filter);
  }

  override getDlqCount(queue: string): number {
    return this.postgresSnapshot.counts(queue).failed;
  }

  override getDlqStats(queue: string): DlqStats {
    return buildPostgresDlqStats(this.postgresSnapshot.dlq(queue), queue);
  }

  override isPaused(queue: string): boolean {
    return this.postgresSnapshot.queueState(queue)?.paused ?? false;
  }

  async isPausedDurable(queue: string): Promise<boolean> {
    return await this.runPostgresOperation(async () => {
      await this.postgresReady;
      return (await this.postgresStore.getQueueState(queue)).paused;
    });
  }

  override getQueueLimits(queue: string): {
    rateLimit: number | null;
    concurrencyLimit: number | null;
  } {
    const state = this.postgresSnapshot.queueState(queue);
    const hasRateLimit = state?.rateLimit !== null && state?.rateLimit !== undefined;
    const rateExpired =
      hasRateLimit && state.rateExpiresAt !== null && state.rateExpiresAt <= Date.now();
    return {
      rateLimit: hasRateLimit && !rateExpired ? state.rateLimit : null,
      concurrencyLimit: state?.concurrencyLimit ?? null,
    };
  }

  override getQueueLimitStatus(queue: string, _maxJobs?: number) {
    const state = this.postgresSnapshot.queueState(queue);
    const active = this.postgresSnapshot.counts(queue).active;
    const concurrencyLimit = state?.concurrencyLimit ?? null;
    const duration = state?.rateDurationMs ?? 1000;
    const now = Date.now();
    const hasRateLimit = state?.rateLimit !== null && state?.rateLimit !== undefined;
    const rateExpired = hasRateLimit && state.rateExpiresAt !== null && state.rateExpiresAt <= now;
    const activeRateLimit =
      hasRateLimit && !rateExpired ? { max: state.rateLimit!, duration } : null;
    const rateLimitTtl =
      activeRateLimit && state?.rateWindowStartedAt
        ? Math.min(duration, Math.max(0, state.rateWindowStartedAt + duration - now))
        : 0;
    return {
      rateLimit: activeRateLimit,
      rateLimitTtl,
      concurrencyLimit,
      maxed: concurrencyLimit !== null && active >= concurrencyLimit,
    };
  }

  override getQueueJobCounts(queueName: string) {
    return formatPostgresJobCounts(
      this.postgresSnapshot.counts(queueName),
      this.perQueueMetrics.get(queueName)
    );
  }

  async getQueueJobCountsDurable(queueName: string) {
    const counts = await this.runPostgresOperation(async () => {
      await this.postgresReady;
      return await this.postgresStore.getCounts(queueName);
    });
    this.postgresSnapshot.reconcileCompletedCount(queueName, counts.completed);
    return formatPostgresJobCounts(counts, this.perQueueMetrics.get(queueName));
  }

  override getQueueJobCountsBatch(queueNames: Iterable<string>) {
    return new Map([...queueNames].map((queue) => [queue, this.getQueueJobCounts(queue)]));
  }

  override getAllQueueJobCounts() {
    return new Map(
      [...this.postgresSnapshot.countsByQueue()].map(([queue, counts]) => [
        queue,
        formatPostgresJobCounts(counts, this.perQueueMetrics.get(queue)),
      ])
    );
  }

  override getPerQueueStats() {
    return new Map(
      [...this.postgresSnapshot.countsByQueue()].map(([queue, counts]) => [
        queue,
        {
          waiting: counts.waiting,
          prioritized: counts.prioritized,
          delayed: counts.delayed,
          active: counts.active,
          dlq: counts.failed,
        },
      ])
    );
  }

  override getStats() {
    return this.buildStats(this.postgresSnapshot.counts());
  }

  async getStatsDurable(signal?: AbortSignal) {
    const load = async () => {
      await this.postgresReady;
      assertPostgresOperationNotAborted(signal);
      return await this.postgresStore.getCounts();
    };
    return this.buildStats(await this.runPostgresOperation(load, 'normal', signal));
  }

  private buildStats(counts: PostgresCounts) {
    const cron = this.cronScheduler.getStats();
    return {
      waiting: counts.waiting,
      prioritized: counts.prioritized,
      delayed: counts.delayed,
      active: counts.active,
      dlq: counts.failed,
      completed: counts.completed,
      'waiting-children': counts.waitingChildren,
      totalPushed: this.metrics.totalPushed.value,
      totalPulled: this.metrics.totalPulled.value,
      totalCompleted: this.metrics.totalCompleted.value,
      totalFailed: this.metrics.totalFailed.value,
      uptime: Date.now() - this.startTime,
      cronJobs: cron.total,
      cronPending: cron.pending,
    };
  }

  override getQueuesSummary() {
    return [...this.postgresSnapshot.countsByQueue()].map(([name, counts]) => {
      return {
        name,
        paused: this.isPaused(name),
        counts: {
          waiting: counts.waiting,
          prioritized: counts.prioritized,
          active: counts.active,
          completed: counts.completed,
          failed: counts.failed,
          delayed: counts.delayed,
        },
      };
    });
  }

  override readonly storageBackend: 'sqlite' | 'postgres' = 'postgres';

  override getStorageStatus(): { diskFull: boolean; error: string | null; since: number | null } {
    const health = this.postgresStore.health();
    return { diskFull: false, error: health.error, since: health.since };
  }

  override getMemoryStats() {
    return { ...super.getMemoryStats(), jobIndex: this.postgresSnapshot.size() };
  }

  override flushPersistence(): number {
    return 0;
  }

  override flushPendingWrites(): number {
    return 0;
  }

  /** Mark this broker as gracefully draining so heartbeats stop taking over remote leases. */
  beginDrain(): void {
    this.postgresStore.beginDrain();
  }

  /** Authoritative count of active leases owned by this broker session (for shutdown drain). */
  async countOwnedActiveLeases(): Promise<number> {
    await this.postgresReady;
    return await this.postgresStore.countOwnedActiveLeases();
  }

  /** Authoritative PostgreSQL cluster broker list and per-broker lease/worker counts. */
  async getClusterStatusDurable() {
    return await this.runPostgresOperation(async () => {
      await this.postgresReady;
      return await this.postgresStore.listClusterBrokers();
    });
  }
}

import { addLogKeepLogsArgument, keepLogsArgument } from '../../domain/job/mutations';
import type { CronJob, CronJobInput } from '../../domain/types/cron';
import type { JobId } from '../../domain/types/job';
import { publishPostgresCustomEvent } from '../../infrastructure/persistence/postgres/control';
import type { QueueMetrics, QueueMetricType } from '../../domain/types/metrics';
import type { CreateWorkerOptions, Worker } from '../../domain/types/worker';
import type {
  JobStreamReceipt,
  JobStreamResult,
  JobStreamSubscriber,
} from '../../domain/types/jobStream';
import { PostgresJobStreamHub } from '../../infrastructure/persistence/postgres/jobStreamHub';
import { PostgresRelayHub } from '../../infrastructure/persistence/postgres/relayHub';
import { LRUMap } from '../../shared/lruMap';
import type { BufferedJobEvent } from '../eventsManager';
import { PostgresQueueManagerControl } from './control';

/** Durable PostgreSQL-backed broker services shared across every broker instance. */
export class PostgresQueueManagerServices extends PostgresQueueManagerControl {
  private readonly workerRegistrationSeq = new Map<string, number>();
  private readonly seenWorkerClients = new LRUMap<string, true>(8192, () => {
    this.evictedWorkerClients = true;
  });
  private evictedWorkerClients = false;
  private nextWorkerRegSeq = 0;
  private workerRemovalHooked = false;
  private pgJobStreamHub: PostgresJobStreamHub | null = null;
  protected pgRelayHub: PostgresRelayHub | null = null;
  private pgStreamEventsUnsub: (() => void) | null = null;
  private pgStreamInvalidationUnsub: (() => void) | null = null;

  private ensurePgJobStreamHub(): PostgresJobStreamHub {
    if (!this.pgJobStreamHub) {
      const hub = new PostgresJobStreamHub(this.postgresStore.context);
      this.pgJobStreamHub = hub;
      this.pgStreamEventsUnsub = this.eventsManager.subscribe((e) => hub.onLifecycleEvent(e));
      this.pgStreamInvalidationUnsub = this.postgresStore.onInvalidation(() =>
        hub.onQueueInvalidated()
      );
    }
    return this.pgJobStreamHub;
  }

  protected ensurePgRelayHub(): PostgresRelayHub {
    return (this.pgRelayHub ??= new PostgresRelayHub(this.postgresStore.context));
  }

  override async shutdownPostgres(): Promise<void> {
    this.pgStreamEventsUnsub?.();
    this.pgStreamEventsUnsub = null;
    this.pgStreamInvalidationUnsub?.();
    this.pgStreamInvalidationUnsub = null;
    if (this.pgJobStreamHub) {
      await this.pgJobStreamHub.close().catch(() => undefined);
      this.pgJobStreamHub = null;
    }
    if (this.pgRelayHub) {
      await this.pgRelayHub.close().catch(() => undefined);
      this.pgRelayHub = null;
    }
    await super.shutdownPostgres();
  }

  private ensureWorkerRemovalHook(): void {
    if (this.workerRemovalHooked) return;
    this.workerRemovalHooked = true;
    this.workerManager?.onRemove?.((id) => this.workerRegistrationSeq.delete(id));
  }

  override registerWorker(
    name: string,
    queues: string[],
    concurrency?: number,
    options?: CreateWorkerOptions
  ): Worker {
    return this.operations.runSync(() => {
      this.ensureWorkerRemovalHook();
      const worker = super.registerWorker(name, queues, concurrency, options);
      if (worker.clientId) this.seenWorkerClients?.set(worker.clientId, true);
      this.workerRegistrationSeq.set(worker.id, ++this.nextWorkerRegSeq);
      this.enqueueWrite(() => this.postgresStore.saveWorker(worker).then(() => undefined));
      return worker;
    });
  }

  async registerWorkerDurable(
    name: string,
    queues: string[],
    concurrency?: number,
    options?: CreateWorkerOptions
  ): Promise<Worker> {
    return await this.runPostgresOperation(async () => {
      await this.postgresReady;
      this.ensureWorkerRemovalHook();
      const worker = super.registerWorker(name, queues, concurrency, options);
      if (worker.clientId) this.seenWorkerClients?.set(worker.clientId, true);
      const seq = ++this.nextWorkerRegSeq;
      this.workerRegistrationSeq.set(worker.id, seq);
      try {
        const saved = await this.postgresStore.saveWorker(worker);
        if (saved === false && this.workerRegistrationSeq.get(worker.id) === seq) {
          this.workerRegistrationSeq.delete(worker.id);
          super.unregisterWorker(worker.id);
        }
        return worker;
      } catch (error) {
        if (this.workerRegistrationSeq.get(worker.id) === seq) {
          this.workerRegistrationSeq.delete(worker.id);
          super.unregisterWorker(worker.id);
        }
        throw error;
      }
    });
  }

  override unregisterWorker(id: string): boolean {
    this.workerRegistrationSeq.delete(id);
    const admitted = this.operations.tryRunSync(() => {
      const removed = super.unregisterWorker(id);
      this.enqueueWrite(() => this.postgresStore.removeWorker(id).then(() => undefined));
      return removed;
    });
    return admitted.accepted ? admitted.value : super.unregisterWorker(id);
  }

  async unregisterWorkerDurable(id: string, clientId?: string): Promise<boolean> {
    return await this.runPostgresOperation(async () => {
      await this.postgresReady;
      const removed = await this.postgresStore.removeWorker(id, clientId);
      if (removed || clientId === undefined || this.workerManager.get(id)?.clientId === clientId) {
        this.workerRegistrationSeq.delete(id);
        super.unregisterWorker(id);
      }
      return removed;
    }, 'critical');
  }

  override unregisterWorkersByClientId(clientId: string): number {
    this.ensureWorkerRemovalHook();
    const hadWorker =
      !this.seenWorkerClients ||
      this.seenWorkerClients.delete(clientId) ||
      this.evictedWorkerClients;
    const admitted = this.operations.tryRunSync(() => {
      const removed = super.unregisterWorkersByClientId(clientId);
      if (hadWorker || removed > 0) {
        this.enqueueWrite(() => this.postgresStore.removeClientWorkers(clientId).then(() => {}));
      }
      return removed;
    });
    return admitted.accepted ? admitted.value : super.unregisterWorkersByClientId(clientId);
  }

  heartbeatWorkerDurable(
    id: string,
    stats?: { activeJobs?: number; processed?: number; failed?: number },
    clientId?: string
  ): Promise<boolean> {
    return this.runReadyOp(async () => {
      const updated = await this.postgresStore.heartbeatWorker(id, stats, clientId);
      if (updated) this.workerManager.heartbeat(id, stats);
      return updated;
    }, 'critical');
  }

  protected runReadyOp<T>(operation: () => Promise<T>, priority?: 'critical'): Promise<T> {
    return this.runPostgresOperation(async () => {
      await this.postgresReady;
      return await operation();
    }, priority);
  }

  listWorkersDurable = (): Promise<Worker[]> =>
    this.runReadyOp(() => this.postgresStore.listWorkers());
  findMissingDependenciesDurable = (ids: readonly JobId[]): Promise<JobId[]> =>
    this.runReadyOp(() => this.postgresStore.findMissingDependencies(ids));

  override addCron(input: CronJobInput): CronJob {
    return this.operations.runSync(() => {
      const cron = this.cronScheduler.add(input);
      this.enqueueWrite(async () => {
        const stored = await this.postgresStore.addCron(input);
        cron.executions = stored.executions;
        cron.nextRun = stored.nextRun;
      });
      return cron;
    });
  }

  addCronDurable(input: CronJobInput): Promise<CronJob> {
    return this.runReadyOp(async () => {
      const stored = await this.postgresStore.addCron(input);
      const local = this.cronScheduler.add(input);
      local.executions = stored.executions;
      local.nextRun = stored.nextRun;
      return stored;
    });
  }

  override removeCron(name: string): boolean {
    return this.operations.runSync(() => {
      const removed = this.cronScheduler.remove(name);
      this.enqueueWrite(() => this.postgresStore.removeCron(name).then(() => undefined));
      return removed;
    });
  }

  removeCronDurable(name: string): Promise<boolean> {
    return this.runReadyOp(async () => {
      const removed = await this.postgresStore.removeCron(name);
      if (removed) this.cronScheduler.remove(name);
      return removed;
    });
  }

  getCronDurable = (name: string): Promise<CronJob | undefined> =>
    this.runReadyOp(() => this.postgresStore.getCron(name));
  listCronsDurable = (): Promise<CronJob[]> =>
    this.runReadyOp(() => this.postgresStore.listCrons());

  addLogDurable(
    id: JobId,
    message: string,
    level: 'info' | 'warn' | 'error' = 'info',
    keepLogs?: number
  ): Promise<boolean> {
    const keep = addLogKeepLogsArgument(keepLogs);
    return this.runReadyOp(() => this.postgresStore.addLog(id, message, level, keep), 'critical');
  }

  getLogsDurable = (id: JobId) => this.runReadyOp(() => this.postgresStore.getLogs(id));

  clearLogsDurable(id: JobId, keepLogs?: number): Promise<void> {
    const keep = keepLogsArgument(keepLogs);
    return this.runReadyOp(() => this.postgresStore.clearLogs(id, keep));
  }

  getQueueMetricsDurable(
    queue: string,
    type: QueueMetricType,
    start = 0,
    end = -1
  ): Promise<QueueMetrics> {
    return this.runReadyOp(() => this.postgresStore.getQueueMetrics(queue, type, start, end));
  }

  trimQueueEventsDurable = (queue: string, maxLength: number): Promise<number> =>
    this.runReadyOp(() => this.postgresStore.trimQueueEvents(queue, maxLength));

  publishCustomEventDurable(
    queue: string,
    payload: { eventName: string; [key: string]: unknown }
  ): Promise<void> {
    return this.runReadyOp(
      () => publishPostgresCustomEvent(this.postgresStore.context, queue, payload),
      'critical'
    );
  }

  override getEventsSinceAsync(
    queue: string,
    lastEventId: string,
    limit?: number
  ): Promise<BufferedJobEvent[]> {
    return this.runReadyOp(() => this.postgresStore.getEventsSince(queue, lastEventId, limit));
  }

  override async streamJobChunkAsync(
    id: JobId,
    data: unknown,
    event?: string,
    token?: string
  ): Promise<JobStreamReceipt> {
    const receipt = await this.runReadyOp(
      () => this.postgresStore.appendJobStream(id, data, event, token),
      'critical'
    );
    this.pgJobStreamHub?.notifyLocal(String(id));
    return receipt;
  }

  override getJobStreamAsync(
    id: JobId,
    afterSeq?: number,
    limit?: number
  ): Promise<JobStreamResult> {
    return this.runReadyOp(() => this.postgresStore.getJobStream(id, afterSeq, limit));
  }

  override subscribeJobStreamAsync(
    id: JobId,
    afterSeq: number | undefined,
    subscriber: JobStreamSubscriber
  ): Promise<{ readonly snapshot: JobStreamResult; readonly unsubscribe: () => void }> {
    return this.runReadyOp(() =>
      this.ensurePgJobStreamHub().subscribe(String(id), afterSeq, subscriber)
    );
  }
}

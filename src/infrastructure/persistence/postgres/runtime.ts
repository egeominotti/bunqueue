import { recoverExpiredPostgresLeases } from './recovery';
import { PostgresFlowFailureMaintenance } from './flowFailureMaintenance';
import { countPostgresBrokerActiveLeases, releasePostgresBrokerLeases } from './leaseRelease';
import { PostgresEventStream } from './events';
import { prunePostgresEventCommits } from './eventJournal';
import { processPostgresCrons } from './crons';
import { removePostgresBrokerWorkers } from './workers';
import { initializePostgresSchema } from './schemaInitialization';
import type { PostgresContext } from './context';
import type {
  PostgresDeliveredStoreEvent,
  PostgresStorageConfig,
  PostgresStorageHealth,
} from './types';
import { PostgresPostCommitMaintenance } from './postCommitMaintenance';
import { PostgresMaintenanceFlights } from './maintenanceFlights';
import { resolvePostgresRuntimeConfig } from './runtimeConfig';
import { PostgresEventCommitGc } from './eventCommitGc';
import { connectPostgresWithPoolerFallback, createPostgresConnection } from './connection';
import { PostgresStorageHealthTracker } from './storageHealth';
import { PostgresMaintenanceSchedule, postgresRetryDelayMs } from './maintenanceSchedule';
import {
  runPostgresPeriodicSweeps,
  runPostgresStartupMaintenance,
  warmPostgresCronTable,
} from './runtimeMaintenance';
import {
  PostgresBrokerSessionFencedError,
  registerPostgresBroker,
  unregisterPostgresBroker,
} from './brokerSessions';
import { PostgresBrokerHeartbeatController } from './brokerHeartbeat';
import {
  isPostgresStartupAbortedError,
  resolvePostgresStartupRetryBudgetMs,
  runPostgresStartupWithRetry,
} from './startupRetry';

export class PostgresQueueStoreRuntime {
  readonly context: PostgresContext;
  readonly events: PostgresEventStream;
  private readonly maintenanceSchedule = new PostgresMaintenanceSchedule();
  private readonly startupAbort = new AbortController();
  private startupStartedAt: number | null = null;
  private readyPromise: Promise<void> | null = null;
  private draining = false;
  private closing = false;
  private closed = false;
  private closeAttempt: Promise<void> | null = null;
  private leasesReleased = false;
  private workersRemoved = false;
  private brokerUnregistered = false;
  private eventsClosed = false;
  private eventStatusUnsubscribed = false;
  private sqlClosed = false;
  private brokerRegistrationStarted = false;
  private readonly brokerHeartbeat: PostgresBrokerHeartbeatController;
  private readonly healthTracker: PostgresStorageHealthTracker;
  private readonly unsubscribeEventStatus: () => void;
  private readonly postCommitMaintenance: PostgresPostCommitMaintenance;
  private readonly maintenanceFlights: PostgresMaintenanceFlights;
  private readonly eventCommitGc: PostgresEventCommitGc;
  private readonly flowFailures: PostgresFlowFailureMaintenance;

  constructor(config: PostgresStorageConfig) {
    const resolved = resolvePostgresRuntimeConfig(config);
    const sql = createPostgresConnection(resolved);
    this.healthTracker = new PostgresStorageHealthTracker(resolved);
    const report = (subsystem: string, error: unknown) => this.reportMaintenance(subsystem, error);
    this.postCommitMaintenance = new PostgresPostCommitMaintenance(
      report,
      postgresRetryDelayMs(resolved)
    );
    this.maintenanceFlights = new PostgresMaintenanceFlights(report);
    this.context = {
      sql,
      config: resolved,
      isDraining: () => this.draining,
      postCommitMaintenance: (subsystem, operation) =>
        this.postCommitMaintenance.run(subsystem, operation),
    };
    this.eventCommitGc = new PostgresEventCommitGc(
      (batchSize, maxBatches) => prunePostgresEventCommits(this.context, batchSize, maxBatches),
      report
    );
    this.flowFailures = new PostgresFlowFailureMaintenance(
      this.context,
      (operation, subsystem) => this.runMaintenance(operation, subsystem),
      (operation, subsystem) => this.postCommitMaintenance.run(subsystem, operation)
    );
    this.events = new PostgresEventStream(
      this.context,
      (active) => {
        if (active) this.healthTracker.beginFlight('event-stream', 'PostgreSQL event stream');
        else this.healthTracker.endFlight('event-stream');
      },
      () => this.healthTracker.touchFlight('event-stream')
    );
    this.unsubscribeEventStatus = this.events.subscribeDrainStatus((error) => {
      if (error === null) this.healthTracker.clear('event-stream');
      else this.healthTracker.record('event-stream', error);
    });
    this.brokerHeartbeat = new PostgresBrokerHeartbeatController({
      context: this.context,
      healthTracker: this.healthTracker,
      isClosing: () => this.closing,
      isDraining: () => this.draining,
      onPermanentlyFenced: () => this.stopMaintenance(),
      scheduleRetry: () => void this.runMaintenance(() => this.brokerHeartbeat.run(), 'heartbeat'),
    });
  }

  get config() {
    return this.context.config;
  }

  initialize(): Promise<void> {
    this.readyPromise ??= this.initializeOnce();
    return this.readyPromise;
  }

  close(): Promise<void> {
    if (this.closed) return Promise.resolve();
    if (this.closeAttempt) return this.closeAttempt;
    this.closing = true;
    this.startupAbort.abort();
    this.stopMaintenance();
    this.closeAttempt = this.closeOnce().finally(() => {
      this.closeAttempt = null;
    });
    return this.closeAttempt;
  }
  abortStartup(): void {
    this.startupAbort.abort();
  }
  runStartupStep<T>(step: string, op: () => Promise<T>, abortFirstAttempt = true): Promise<T> {
    return runPostgresStartupWithRetry(this.context, step, op, {
      startedAt: this.startupStartedAt ?? undefined,
      maxElapsedMs: resolvePostgresStartupRetryBudgetMs(this.config),
      signal: this.startupAbort.signal,
      abortFirstAttempt,
    });
  }
  beginDrain(): void {
    this.draining = true;
  }
  countOwnedActiveLeases(): Promise<number> {
    return countPostgresBrokerActiveLeases(this.context);
  }

  private stopMaintenance(): void {
    this.brokerHeartbeat.stop();
    this.postCommitMaintenance.close();
    this.maintenanceFlights.close();
    this.eventCommitGc.close();
    this.maintenanceSchedule.stop();
    this.flowFailures.stop();
  }

  private async closeOnce(): Promise<void> {
    const errors: unknown[] = [];
    const closeStep = async (done: boolean, op: () => Promise<unknown>): Promise<boolean> => {
      if (done) return true;
      try {
        await op();
        return true;
      } catch (error) {
        errors.push(error);
        return false;
      }
    };
    let initialized = false;
    if (this.readyPromise !== null) {
      try {
        await this.readyPromise;
        initialized = true;
      } catch (error) {
        if (!(this.startupAbort.signal.aborted && isPostgresStartupAbortedError(error))) {
          errors.push(error);
        }
      }
    }
    if (initialized || this.brokerRegistrationStarted) {
      await this.maintenanceFlights.drain();
      await this.eventCommitGc.drain();
      await this.postCommitMaintenance.drain();
      this.leasesReleased = await closeStep(this.leasesReleased, () =>
        releasePostgresBrokerLeases(this.context)
      );
      this.workersRemoved = await closeStep(this.workersRemoved, () =>
        removePostgresBrokerWorkers(this.context)
      );
      this.brokerUnregistered = await closeStep(this.brokerUnregistered, () =>
        unregisterPostgresBroker(this.context, this.brokerHeartbeat.pendingReclaimSessionIds())
      );
    }
    this.eventsClosed = await closeStep(this.eventsClosed, () => this.events.close());
    if (this.eventsClosed && !this.eventStatusUnsubscribed) {
      this.unsubscribeEventStatus();
      this.eventStatusUnsubscribed = true;
    }
    const databaseClosed =
      !this.brokerRegistrationStarted ||
      (this.leasesReleased && this.workersRemoved && this.brokerUnregistered);
    if (databaseClosed) {
      this.sqlClosed = await closeStep(this.sqlClosed, () =>
        this.context.sql.close({ timeout: 5 })
      );
    }
    if (this.eventsClosed && this.sqlClosed && (!initialized || databaseClosed)) {
      this.closed = true;
    }
    if (errors.length === 1) throw errors[0];
    if (errors.length > 1) throw new AggregateError(errors, 'PostgreSQL shutdown failed');
  }

  health(): PostgresStorageHealth {
    return this.healthTracker.snapshot();
  }

  reportQueueRefresh(queue: string, error: unknown): void {
    const key = `queue-refresh:${queue}`;
    if (error === null) this.healthTracker.clear(key);
    else this.healthTracker.record(key, error, `Queue refresh ${queue}: `);
  }
  reportProjectionRefresh(queue: string, id: string, error: unknown): void {
    const key = `projection-refresh:${id}`;
    if (error === null) this.healthTracker.clear(key);
    else this.healthTracker.record(key, error, `Projection refresh ${queue}/${id}: `);
  }
  private reportMaintenance(subsystem: string, error: unknown): void {
    const key = `maintenance:${subsystem}`;
    const hbStopped =
      subsystem === 'heartbeat' &&
      (this.brokerHeartbeat.isFenced() || this.brokerHeartbeat.isStopped());
    if (error === null) {
      if (!this.closing && !hbStopped) this.healthTracker.clear(key);
      return;
    }
    if (!this.closing || error instanceof PostgresBrokerSessionFencedError) {
      this.healthTracker.record(key, error);
    }
  }

  onEvent(listener: (event: PostgresDeliveredStoreEvent) => void): () => void {
    return this.events.subscribe(listener);
  }
  onInvalidation(listener: (queue: string) => void): () => void {
    return this.events.subscribeInvalidation(listener);
  }
  waitForWork(queue: string, timeoutMs: number, signal?: AbortSignal): Promise<void> {
    return this.events.wait(queue, timeoutMs, signal);
  }

  private async initializeOnce(): Promise<void> {
    this.startupStartedAt = performance.now();
    const step = <T>(name: string, op: () => Promise<T>) => this.runStartupStep(name, op);
    try {
      await step('connect', () => connectPostgresWithPoolerFallback(this.context));
      await step('schema-init', () => initializePostgresSchema(this.context));
      await step('cron-warmup', () => warmPostgresCronTable(this.context));
      await step('broker-register', () => registerPostgresBroker(this.context));
      this.brokerRegistrationStarted = true;
      await runPostgresStartupMaintenance(this.context, this.flowFailures, {
        signal: this.startupAbort.signal,
        runStartupStep: step,
      });
      await step('events-start', () => this.events.start());
      if (!this.closing && !this.startupAbort.signal.aborted) this.startMaintenance();
      this.healthTracker.clear('lifecycle');
    } catch (error) {
      if (!(this.startupAbort.signal.aborted && isPostgresStartupAbortedError(error))) {
        this.healthTracker.record('lifecycle', error);
      }
      throw error;
    }
  }

  private startMaintenance(): void {
    this.eventCommitGc.start();
    this.maintenanceSchedule.start(this.config, {
      heartbeat: () => void this.runMaintenance(() => this.brokerHeartbeat.run(), 'heartbeat'),
      recovery: () => {
        void this.postCommitMaintenance.run('recovery', () =>
          recoverExpiredPostgresLeases(this.context)
        );
        void this.flowFailures.recover(false);
      },
      sweeps: () => this.runPeriodicSweeps(),
      cron: () => void this.runMaintenance(() => processPostgresCrons(this.context), 'cron'),
    });
    this.flowFailures.start();
  }
  private runPeriodicSweeps(): void {
    runPostgresPeriodicSweeps(this.context, this.postCommitMaintenance);
  }
  private runMaintenance(op: () => Promise<unknown>, sub = 'maintenance'): Promise<void> {
    return this.maintenanceFlights.run(sub, op);
  }
}

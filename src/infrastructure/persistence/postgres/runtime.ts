import { recoverExpiredPostgresLeases } from './recovery';
import { PostgresFlowFailureMaintenance } from './flowFailureMaintenance';
import { countPostgresBrokerActiveLeases, releasePostgresBrokerLeases } from './leaseRelease';
import { PostgresEventStream } from './events';
import { prunePostgresEventCommits } from './eventJournal';
import { processPostgresCrons } from './crons';
import { removePostgresBrokerWorkers } from './workers';
import { initializePostgresSchema } from './schemaInitialization';
import { safeTimeout, type SafeTimer } from '../../../shared/timers';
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
  heartbeatPostgresBroker,
  PostgresBrokerSessionFencedError,
  registerPostgresBroker,
  unregisterPostgresBroker,
} from './brokerSessions';

export class PostgresQueueStoreRuntime {
  readonly context: PostgresContext;
  readonly events: PostgresEventStream;
  private readonly maintenanceSchedule = new PostgresMaintenanceSchedule();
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
  private heartbeatRetryTimer: SafeTimer | null = null;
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
    this.postCommitMaintenance = new PostgresPostCommitMaintenance(
      (subsystem, error) => this.reportMaintenance(subsystem, error),
      postgresRetryDelayMs(resolved)
    );
    this.maintenanceFlights = new PostgresMaintenanceFlights((subsystem, error) =>
      this.reportMaintenance(subsystem, error)
    );
    this.context = {
      sql,
      config: resolved,
      isDraining: () => this.draining,
      postCommitMaintenance: (subsystem, operation) =>
        this.postCommitMaintenance.run(subsystem, operation),
    };
    this.eventCommitGc = new PostgresEventCommitGc(
      (batchSize, maxBatches) => prunePostgresEventCommits(this.context, batchSize, maxBatches),
      (subsystem, error) => this.reportMaintenance(subsystem, error)
    );
    this.flowFailures = new PostgresFlowFailureMaintenance(
      this.context,
      (operation, subsystem) => this.runMaintenance(operation, subsystem),
      (operation, subsystem) => this.postCommitMaintenance.run(subsystem, operation)
    );
    this.events = new PostgresEventStream(this.context, (active) => {
      if (active) this.healthTracker.beginFlight('event-stream', 'PostgreSQL event stream');
      else this.healthTracker.endFlight('event-stream');
    });
    this.unsubscribeEventStatus = this.events.subscribeDrainStatus((error) => {
      if (error === null) this.healthTracker.clear('event-stream');
      else this.healthTracker.record('event-stream', error);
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
    this.stopMaintenance();
    this.closeAttempt = this.closeOnce().finally(() => {
      this.closeAttempt = null;
    });
    return this.closeAttempt;
  }

  beginDrain(): void {
    this.draining = true;
  }

  countOwnedActiveLeases(): Promise<number> {
    return countPostgresBrokerActiveLeases(this.context);
  }

  private stopMaintenance(): void {
    this.heartbeatRetryTimer?.clear();
    this.heartbeatRetryTimer = null;
    this.postCommitMaintenance.close();
    this.maintenanceFlights.close();
    this.eventCommitGc.close();
    this.maintenanceSchedule.stop();
    this.flowFailures.stop();
  }

  private async closeOnce(): Promise<void> {
    const errors: unknown[] = [];
    let initialized = true;
    try {
      await this.initialize();
    } catch (error) {
      initialized = false;
      errors.push(error);
    }
    if (initialized || this.brokerRegistrationStarted) {
      await this.maintenanceFlights.drain();
      await this.eventCommitGc.drain();
      await this.postCommitMaintenance.drain();
      this.leasesReleased = await this.tryCloseStep(
        this.leasesReleased,
        () => releasePostgresBrokerLeases(this.context),
        errors
      );
      this.workersRemoved = await this.tryCloseStep(
        this.workersRemoved,
        () => removePostgresBrokerWorkers(this.context),
        errors
      );
      this.brokerUnregistered = await this.tryCloseStep(
        this.brokerUnregistered,
        () => unregisterPostgresBroker(this.context),
        errors
      );
    }
    this.eventsClosed = await this.tryCloseStep(
      this.eventsClosed,
      () => this.events.close(),
      errors
    );
    if (this.eventsClosed && !this.eventStatusUnsubscribed) {
      this.unsubscribeEventStatus();
      this.eventStatusUnsubscribed = true;
    }
    const databaseClosed =
      !this.brokerRegistrationStarted ||
      (this.leasesReleased && this.workersRemoved && this.brokerUnregistered);
    if (databaseClosed) {
      this.sqlClosed = await this.tryCloseStep(
        this.sqlClosed,
        () => this.context.sql.close({ timeout: 5 }),
        errors
      );
    }
    if (this.eventsClosed && this.sqlClosed && (!initialized || databaseClosed)) {
      this.closed = true;
    }
    if (errors.length === 1) throw errors[0];
    if (errors.length > 1) throw new AggregateError(errors, 'PostgreSQL shutdown failed');
  }

  private async tryCloseStep(
    completed: boolean,
    operation: () => Promise<unknown>,
    errors: unknown[]
  ): Promise<boolean> {
    if (completed) return true;
    try {
      await operation();
      return true;
    } catch (error) {
      errors.push(error);
      return false;
    }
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
    if (error === null) this.healthTracker.clear(key);
    else this.healthTracker.record(key, error);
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
    try {
      await connectPostgresWithPoolerFallback(this.context);
      await initializePostgresSchema(this.context);
      await warmPostgresCronTable(this.context);
      await registerPostgresBroker(this.context);
      this.brokerRegistrationStarted = true;
      await runPostgresStartupMaintenance(this.context, this.flowFailures);
      await this.events.start();
      if (!this.closing) this.startMaintenance();
      this.healthTracker.clear('lifecycle');
    } catch (error) {
      this.healthTracker.record('lifecycle', error);
      throw error;
    }
  }

  private startMaintenance(): void {
    this.eventCommitGc.start();
    this.maintenanceSchedule.start(this.config, {
      heartbeat: () => void this.runMaintenance(() => this.heartbeatBroker(), 'heartbeat'),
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

  private async runMaintenance(
    operation: () => Promise<unknown>,
    subsystem = 'maintenance'
  ): Promise<void> {
    await this.maintenanceFlights.run(subsystem, operation);
  }

  private async heartbeatBroker(): Promise<void> {
    this.healthTracker.beginFlight('maintenance:heartbeat', 'PostgreSQL broker heartbeat');
    try {
      await heartbeatPostgresBroker(this.context);
      this.heartbeatRetryTimer?.clear();
      this.heartbeatRetryTimer = null;
    } catch (error) {
      if (error instanceof PostgresBrokerSessionFencedError) this.stopMaintenance();
      else if (!this.closing && !this.heartbeatRetryTimer) {
        this.heartbeatRetryTimer = safeTimeout(() => {
          this.heartbeatRetryTimer = null;
          if (!this.closing) void this.runMaintenance(() => this.heartbeatBroker(), 'heartbeat');
        }, postgresRetryDelayMs(this.config));
      }
      throw error;
    }
  }
}

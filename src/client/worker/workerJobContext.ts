import type { Job as InternalJob } from '../../domain/types/job';
import type { CreatePublicJobOptions } from '../jobConversionTypes';
import type { FlowJobData, Job } from '../types';
import {
  createChangeDelayHandler,
  createChangePriorityHandler,
  createClearLogsHandler,
  createDiscardHandler,
  createExtendLockHandler,
  createGetChildrenValuesHandler,
  createGetDependenciesCountHandler,
  createGetDependenciesHandler,
  createGetFailedChildrenValuesHandler,
  createGetIgnoredChildrenFailuresHandler,
  createGetStateHandler,
  createLogHandler,
  createMoveToCompletedHandler,
  createMoveToDelayedHandler,
  createMoveToFailedHandler,
  createMoveToWaitHandler,
  createMoveToWaitingChildrenHandler,
  createProgressHandler,
  createPromoteHandler,
  createRemoveChildDependencyHandler,
  createRemoveDeduplicationKeyHandler,
  createRemoveHandler,
  createRemoveUnprocessedChildrenHandler,
  createRetryHandler,
  createStreamHandler,
  createUpdateDataHandler,
  createWaitUntilFinishedHandler,
} from './processorHandlers';
import type { ManualMove, ProcessorConfig, TcpConnection } from './types';

function buildStatelessHandlers(embedded: boolean, tcp: TcpConnection | null) {
  return {
    getState: createGetStateHandler(embedded, tcp),
    getChildrenValues: createGetChildrenValuesHandler(embedded, tcp),
    getFailedChildrenValues: createGetFailedChildrenValuesHandler(embedded, tcp),
    getIgnoredChildrenFailures: createGetIgnoredChildrenFailuresHandler(embedded, tcp),
    removeChildDependency: createRemoveChildDependencyHandler(embedded, tcp),
    removeUnprocessedChildren: createRemoveUnprocessedChildrenHandler(embedded, tcp),
    remove: createRemoveHandler(embedded, tcp),
    updateData: createUpdateDataHandler(embedded, tcp),
    promote: createPromoteHandler(embedded, tcp),
    changePriority: createChangePriorityHandler(embedded, tcp),
    extendLock: createExtendLockHandler(embedded, tcp),
    clearLogs: createClearLogsHandler(embedded, tcp),
    waitUntilFinished: createWaitUntilFinishedHandler(embedded, tcp),
    removeDeduplicationKey: createRemoveDeduplicationKeyHandler(embedded, tcp),
  };
}

export type StatelessHandlers = ReturnType<typeof buildStatelessHandlers>;
let embeddedStatelessHandlers: StatelessHandlers | null = null;
let nullTcpStatelessHandlers: StatelessHandlers | null = null;
const tcpStatelessHandlersCache = new WeakMap<TcpConnection, StatelessHandlers>();

export function getStatelessHandlers(
  embedded: boolean,
  tcp: TcpConnection | null
): StatelessHandlers {
  if (embedded) return (embeddedStatelessHandlers ??= buildStatelessHandlers(true, null));
  if (!tcp) return (nullTcpStatelessHandlers ??= buildStatelessHandlers(false, null));
  let cached = tcpStatelessHandlersCache.get(tcp);
  if (!cached) {
    cached = buildStatelessHandlers(false, tcp);
    tcpStatelessHandlersCache.set(tcp, cached);
  }
  return cached;
}

/**
 * Lazy CreatePublicJobOptions backed by prototype getters so the 12 per-job
 * handler closures are only allocated when a processor actually invokes them.
 */
export class WorkerJobContext<T, R> implements CreatePublicJobOptions {
  readonly job: InternalJob;
  readonly name: string;
  readonly prefix?: string;
  readonly token?: string;
  readonly jobHolder: { current: Job<T & FlowJobData> | null } = { current: null };
  private readonly stateless: StatelessHandlers;
  private readonly config: ProcessorConfig<T, R>;
  private readonly manualMove: ManualMove;
  private _updateProgress?: CreatePublicJobOptions['updateProgress'];
  private _log?: CreatePublicJobOptions['log'];
  private _stream?: CreatePublicJobOptions['stream'];
  private _moveToFailed?: CreatePublicJobOptions['moveToFailed'];
  private _moveToCompleted?: CreatePublicJobOptions['moveToCompleted'];
  private _retry?: CreatePublicJobOptions['retry'];
  private _changeDelay?: CreatePublicJobOptions['changeDelay'];
  private _moveToWait?: CreatePublicJobOptions['moveToWait'];
  private _moveToDelayed?: CreatePublicJobOptions['moveToDelayed'];
  private _moveToWaitingChildren?: CreatePublicJobOptions['moveToWaitingChildren'];
  private _discard?: CreatePublicJobOptions['discard'];
  private _getDependencies?: CreatePublicJobOptions['getDependencies'];
  private _getDependenciesCount?: CreatePublicJobOptions['getDependenciesCount'];

  constructor(
    internalJob: InternalJob,
    stateless: StatelessHandlers,
    config: ProcessorConfig<T, R>,
    manualMove: ManualMove
  ) {
    this.job = internalJob;
    this.name = internalJob.name;
    this.prefix = config.prefix;
    this.token = config.token ?? undefined;
    this.stateless = stateless;
    this.config = config;
    this.manualMove = manualMove;
  }

  private markTransitionApplied(): void {
    this.config.onAckUnavailable?.();
    this.manualMove.result = { type: 'transitioned' };
  }

  get updateProgress() {
    return (this._updateProgress ??= createProgressHandler(
      this.config.embedded,
      this.config.tcp,
      this.config.emitter,
      this.jobHolder
    ));
  }
  get log() {
    return (this._log ??= createLogHandler(
      this.config.embedded,
      this.config.tcp,
      this.config.emitter,
      this.jobHolder
    ));
  }
  get stream() {
    return (this._stream ??= createStreamHandler(
      this.config.embedded,
      this.config.tcp,
      this.config.token ?? undefined
    ));
  }
  get getState() {
    return this.stateless.getState;
  }
  get getChildrenValues() {
    return this.stateless.getChildrenValues;
  }
  get getFailedChildrenValues() {
    return this.stateless.getFailedChildrenValues;
  }
  get getIgnoredChildrenFailures() {
    return this.stateless.getIgnoredChildrenFailures;
  }
  get removeChildDependency() {
    return this.stateless.removeChildDependency;
  }
  get removeUnprocessedChildren() {
    return this.stateless.removeUnprocessedChildren;
  }
  get remove() {
    return this.stateless.remove;
  }
  get updateData() {
    return this.stateless.updateData;
  }
  get promote() {
    return this.stateless.promote;
  }
  get changePriority() {
    return this.stateless.changePriority;
  }
  get extendLock() {
    return this.stateless.extendLock;
  }
  get clearLogs() {
    return this.stateless.clearLogs;
  }
  get waitUntilFinished() {
    return this.stateless.waitUntilFinished;
  }
  get removeDeduplicationKey() {
    return this.stateless.removeDeduplicationKey;
  }
  get moveToFailed() {
    return (this._moveToFailed ??= createMoveToFailedHandler({
      embedded: this.config.embedded,
      tcp: this.config.tcp,
      internalJob: this.job,
      token: this.config.token,
      removeOnFail: this.config.removeOnFail,
      backoffStrategy: this.config.backoffStrategy,
      emitter: this.config.emitter,
      jobHolder: this.jobHolder as { current: Job<FlowJobData> | null },
      onCalled: (error: Error) => {
        this.config.onAckUnavailable?.();
        this.manualMove.result = { type: 'failed', error };
      },
      onIgnored: () => {
        this.config.onAckUnavailable?.();
        this.manualMove.result = { type: 'ignored' };
      },
    }));
  }
  get moveToCompleted() {
    return (this._moveToCompleted ??= createMoveToCompletedHandler({
      embedded: this.config.embedded,
      ackBatcher: this.config.ackBatcher,
      internalJob: this.job,
      token: this.config.token,
      removeOnComplete: this.config.removeOnComplete,
      onAckQueued: this.config.onAckQueued,
      onCalled: (value: unknown) => {
        this.manualMove.result = { type: 'completed', value };
      },
      onIgnored: () => {
        this.config.onAckUnavailable?.();
        this.manualMove.result = { type: 'ignored' };
      },
    }));
  }
  get retry() {
    return (this._retry ??= createRetryHandler(this.config.embedded, this.config.tcp, {
      internalJob: this.job,
      token: this.token,
      onTransitionApplied: () => this.markTransitionApplied(),
    }));
  }
  get changeDelay() {
    return (this._changeDelay ??= createChangeDelayHandler(
      this.config.embedded,
      this.config.tcp,
      this.token,
      () => this.markTransitionApplied()
    ));
  }
  get moveToWait() {
    return (this._moveToWait ??= createMoveToWaitHandler(
      this.config.embedded,
      this.config.tcp,
      () => this.markTransitionApplied()
    ));
  }
  get moveToDelayed() {
    return (this._moveToDelayed ??= createMoveToDelayedHandler(
      this.config.embedded,
      this.config.tcp,
      () => this.markTransitionApplied()
    ));
  }
  get moveToWaitingChildren() {
    return (this._moveToWaitingChildren ??= createMoveToWaitingChildrenHandler(
      this.config.embedded,
      this.config.tcp,
      () => this.markTransitionApplied()
    ));
  }
  get discard() {
    return (this._discard ??= createDiscardHandler(this.config.embedded, this.config.tcp, {
      token: this.token,
      onPending: (pending) => {
        if (this.manualMove.result !== null) return;
        this.config.onAckUnavailable?.();
        this.manualMove.result = { type: 'pending-transition', context: 'discard', pending };
      },
    }));
  }
  get getDependencies() {
    return (this._getDependencies ??= createGetDependenciesHandler(
      this.config.embedded,
      this.config.tcp,
      this.job
    ));
  }
  get getDependenciesCount() {
    return (this._getDependenciesCount ??= createGetDependenciesCountHandler(
      this.config.embedded,
      this.config.tcp,
      this.job
    ));
  }
}

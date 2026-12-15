import { Job } from '../../job';
import { bindJobRawPrefix } from '../../jobClone';
import type { ChangePriorityOpts, GetDependenciesOpts, JobJsonRaw } from '../../types';
import type { MoveToDelayedOpts, RetryJobOpts } from '../../types/job';
import { removeJobDeduplicationKey } from '../../jobDeduplication';
import { waitJobUntilFinished } from '../../jobWait';
import { getSharedManager } from '../../manager';
import { jobId } from '../../../domain/types/job';
// Argument checks and reply outcomes shared with every job object (commandArgs.ts).
import * as args from '../commandArgs';
import type { JobReflectionMeta, SimpleJobContext } from '../types/job';
import { runInBackground, sendInBackground } from '../backgroundCommand';
import { executeRetryJob } from '../jobMove';
import { computeSimpleDependencies, computeSimpleDependenciesCount } from './dependencies';
import { buildJobJsonRaw, reflectFields } from './reflection';
import {
  simpleChildrenValues,
  simpleMoveToCompleted,
  simpleMoveToDelayed,
  simpleMoveToFailed,
  simpleMoveToWait,
  simpleMoveToWaitingChildren,
} from './simpleMoves';
import { assertFlowTcpOk } from '../../flowJobTypes';
import { sendJobStreamChunk } from '../operations/jobStream';

/** Prototype-backed SimpleJob (avoids allocating ~30 closures + setPrototypeOf per bulk/query job). */
class SimpleJob<T, R = unknown, N extends string = string> extends Job<T, R, N> {
  readonly #ctx: SimpleJobContext;

  constructor(
    id: string,
    name: N,
    data: T,
    timestamp: number,
    ctx: SimpleJobContext,
    meta?: JobReflectionMeta
  ) {
    super();
    this.id = id;
    this.name = name;
    this.data = data;
    this.queueName = ctx.queueName;
    this.timestamp = timestamp;
    this.token = undefined;
    this.#ctx = ctx;
    const resolvedPrefix = meta?.prefix ?? ctx.prefix;
    if (resolvedPrefix !== undefined) {
      this.prefix = resolvedPrefix;
      bindJobRawPrefix(this, resolvedPrefix);
    }
    if (meta === undefined) {
      this.attemptsMade = 0;
      this.attemptsStarted = 0;
      this.progress = 0;
      this.delay = 0;
      this.stacktrace = null;
      this.stalledCounter = 0;
      this.priority = 0;
      this.opts = {};
      return;
    }
    const reflected = reflectFields(id, ctx.queueName, meta);
    const attemptsMade = meta.attemptsMade ?? 0;
    this.attemptsMade = attemptsMade;
    this.attemptsStarted = meta.attemptsStarted ?? attemptsMade;
    this.progress = meta.progress ?? 0;
    this.delay = reflected.delay;
    this.processedOn = meta.processedOn;
    this.finishedOn = meta.finishedOn;
    this.stacktrace = reflected.stacktrace;
    this.returnvalue = reflected.returnvalue as R | undefined;
    this.failedReason = reflected.failedReason;
    this.stalledCounter = meta.stalledCounter ?? 0;
    this.priority = reflected.priority;
    this.parent = reflected.parent;
    this.parentKey = reflected.parentKey;
    this.opts = reflected.opts;
    this.processedBy = meta.processedBy;
    this.deduplicationId = reflected.deduplicationId;
    this.repeatJobKey = reflected.repeatJobKey;
    this.gid = reflected.gid;
    this.deferredFailure = reflected.deferredFailure;
  }

  override async updateProgress(progress: number | object, message?: string): Promise<void> {
    const update = args.progressUpdate(progress as number, message);
    if (this.#ctx.embedded) {
      await getSharedManager().updateProgress(jobId(this.id), update.progress, update.message);
      return;
    }
    if (this.#ctx.tcp) {
      args.assertProgressUpdated(
        await this.#ctx.tcp.send({ cmd: 'Progress', id: this.id, ...update })
      );
    }
  }
  override async log(message: string): Promise<void> {
    if (this.#ctx.embedded) {
      getSharedManager().addLog(jobId(this.id), message);
      return;
    }
    if (this.#ctx.tcp) {
      args.assertLogAdded(await this.#ctx.tcp.send({ cmd: 'AddLog', id: this.id, message }));
    }
  }
  override stream(chunkData: unknown, opts?: { readonly event?: string }) {
    return sendJobStreamChunk(
      { embedded: this.#ctx.embedded ?? false, tcp: this.#ctx.tcp ?? null },
      this.id,
      chunkData,
      opts
    );
  }
  override getState() {
    return this.#ctx.getJobState(this.id);
  }
  override remove(_opts?: { removeChildren?: boolean }) {
    return this.#ctx.removeAsync(this.id);
  }
  override retry(state?: 'completed' | 'failed', opts?: RetryJobOpts) {
    if (state === undefined && opts === undefined) return this.#ctx.retryJob(this.id);
    if (!this.#ctx.embedded && !this.#ctx.tcp) return this.#ctx.retryJob(this.id, state, opts);
    return executeRetryJob(
      { name: this.queueName, embedded: this.#ctx.embedded === true, tcp: this.#ctx.tcp ?? null },
      this.id,
      state,
      opts
    );
  }
  override getChildrenValues<ChildR = unknown>() {
    return this.#ctx.getChildrenValues(this.id) as Promise<Record<string, ChildR>>;
  }
  override async updateData(newData: T): Promise<void> {
    if (this.#ctx.embedded) {
      args.requireDataUpdated(await getSharedManager().updateJobData(jobId(this.id), newData));
    } else if (this.#ctx.tcp) {
      assertFlowTcpOk(
        await this.#ctx.tcp.send({ cmd: 'Update', id: this.id, data: newData }),
        'Update'
      );
    }
    this.data = newData;
  }
  override async promote(): Promise<void> {
    if (this.#ctx.embedded) {
      await getSharedManager().promote(jobId(this.id));
      return;
    }
    if (this.#ctx.tcp)
      args.assertPromoted(await this.#ctx.tcp.send({ cmd: 'Promote', id: this.id }));
  }
  override async changeDelay(delay: number): Promise<void> {
    args.assertJobDelay(delay);
    if (this.#ctx.embedded) {
      await getSharedManager().changeDelay(jobId(this.id), delay);
      return;
    }
    if (this.#ctx.tcp) {
      args.assertDelayChanged(await this.#ctx.tcp.send({ cmd: 'ChangeDelay', id: this.id, delay }));
    }
  }
  override async changePriority(opts: ChangePriorityOpts): Promise<void> {
    const priority = opts.priority ?? 0;
    if (this.#ctx.embedded) {
      await getSharedManager().changePriority(jobId(this.id), priority, opts.lifo);
      return;
    }
    if (this.#ctx.tcp) {
      args.assertPriorityChanged(
        await this.#ctx.tcp.send({ cmd: 'ChangePriority', id: this.id, priority, lifo: opts.lifo })
      );
    }
  }
  override async extendLock(token: string, duration: number): Promise<number> {
    args.assertLockExtension(duration);
    if (this.#ctx.embedded) {
      return (await getSharedManager().extendLock(jobId(this.id), token, duration)) ? duration : 0;
    }
    if (!this.#ctx.tcp) return 0;
    const res = await this.#ctx.tcp.send({ cmd: 'ExtendLock', id: this.id, token, duration });
    return args.lockExtensionResult(res, duration);
  }
  override async clearLogs(keepLogs?: number): Promise<void> {
    if (this.#ctx.embedded) {
      getSharedManager().clearLogs(jobId(this.id), keepLogs);
      return;
    }
    if (this.#ctx.tcp) {
      args.assertLogsCleared(await this.#ctx.tcp.send({ cmd: 'ClearLogs', id: this.id, keepLogs }));
    }
  }
  override getDependencies(opts?: GetDependenciesOpts) {
    return computeSimpleDependencies(
      this.id,
      this.queueName,
      this.#ctx.embedded,
      this.#ctx.tcp,
      opts
    );
  }
  override getDependenciesCount(opts?: GetDependenciesOpts) {
    return computeSimpleDependenciesCount(
      this.id,
      this.queueName,
      this.#ctx.embedded,
      this.#ctx.tcp,
      opts
    );
  }
  override asJSON(): JobJsonRaw {
    return buildJobJsonRaw(this);
  }
  override moveToCompleted(returnValue: unknown, token?: string): Promise<null> {
    return simpleMoveToCompleted(this.#ctx, this.id, returnValue, token);
  }
  override moveToFailed(error: Error, token?: string): Promise<void> {
    return simpleMoveToFailed(this.#ctx, this.id, error, token);
  }
  override moveToWait(token?: string): Promise<boolean> {
    return simpleMoveToWait(this.#ctx, this.id, token);
  }
  override moveToDelayed(
    targetTimestamp: number,
    token?: string,
    opts?: MoveToDelayedOpts
  ): Promise<void> {
    return simpleMoveToDelayed(this.#ctx, this.id, targetTimestamp, token, opts);
  }
  override moveToWaitingChildren(
    token?: string,
    opts?: { child?: { id: string; queue: string } }
  ): Promise<boolean> {
    return simpleMoveToWaitingChildren(this.#ctx, this.id, token, opts);
  }
  override waitUntilFinished(
    queueEvents: Parameters<Job<T, R, N>['waitUntilFinished']>[0],
    ttl?: number
  ): Promise<R> {
    return waitJobUntilFinished(this.#ctx, this.id, queueEvents, ttl) as Promise<R>;
  }
  override discard(): void {
    const reporting = { name: this.queueName };
    if (this.#ctx.embedded)
      runInBackground(reporting, 'Discard', getSharedManager().discard(jobId(this.id)));
    else
      sendInBackground(
        { ...reporting, tcp: this.#ctx.tcp ?? null },
        { cmd: 'Discard', id: this.id }
      );
  }
  override getFailedChildrenValues(): Promise<Record<string, string>> {
    return simpleChildrenValues(this.#ctx, this.id, 'failed');
  }
  override getIgnoredChildrenFailures(): Promise<Record<string, string>> {
    return simpleChildrenValues(this.#ctx, this.id, 'ignored');
  }
  override async removeChildDependency(): Promise<boolean> {
    if (this.#ctx.embedded) return await getSharedManager().removeChildDependency(jobId(this.id));
    if (!this.#ctx.tcp) return false;
    const res = await this.#ctx.tcp.send({ cmd: 'RemoveChildDependency', id: this.id });
    assertFlowTcpOk(res, 'RemoveChildDependency');
    return (res.removed as boolean | undefined) ?? false;
  }
  override removeDeduplicationKey() {
    return removeJobDeduplicationKey(this.id, this.#ctx.embedded ?? false, this.#ctx.tcp);
  }
  override async removeUnprocessedChildren(): Promise<void> {
    if (this.#ctx.embedded)
      return void (await getSharedManager().removeUnprocessedChildren(jobId(this.id)));
    if (!this.#ctx.tcp) return;
    const res = await this.#ctx.tcp.send({ cmd: 'RemoveUnprocessedChildren', id: this.id });
    assertFlowTcpOk(res, 'RemoveUnprocessedChildren');
  }
}

export function createSimpleJob<T, R = unknown, N extends string = string>(
  id: string,
  name: N,
  data: T,
  timestamp: number,
  ctx: SimpleJobContext,
  meta?: JobReflectionMeta
): Job<T, R, N> {
  return new SimpleJob<T, R, N>(id, name, data, timestamp, ctx, meta ?? ctx.meta);
}

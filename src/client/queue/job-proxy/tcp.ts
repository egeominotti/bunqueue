import { Job } from '../../job';
import { bindJobRawPrefix } from '../../jobClone';
import type { ChangePriorityOpts, GetDependenciesOpts, JobJson, JobJsonRaw } from '../../types';
import type { MoveToDelayedOpts, RetryJobOpts } from '../../types/job';
import { removeJobDeduplicationKey } from '../../jobDeduplication';
import { waitJobUntilFinished } from '../../jobWait';
import { buildFailCommand } from '../failWire';
import { buildMoveToDelayedWireOpts } from '../jobMetadata';
import { executeRetryJob } from '../jobMove';
import {
  assertJobDelay,
  assertDelayChanged,
  assertLockExtension,
  assertLogAdded,
  assertLogsCleared,
  assertPriorityChanged,
  assertProgressUpdated,
  assertPromoted,
  delayUntil,
  lockExtensionResult,
  moveToWaitResult,
  moveToWaitingChildrenResult,
  progressUpdate,
} from '../commandArgs';
import type { JobProxyContext, JobReflectionMeta } from '../types/job';
import { sendInBackground } from '../backgroundCommand';
import { computeDependencies, computeDependenciesCount } from './dependencies';
import { buildJobJson, buildJobJsonRaw, reflectFields } from './reflection';
import { assertFlowTcpOk } from '../../flowJobTypes';
import { sendJobStreamChunk } from '../operations/jobStream';

/** Prototype-backed TCP Job proxy (avoids allocating ~34 closures per job). */
class TcpJobProxy<T, R = unknown, N extends string = string> extends Job<T, R, N> {
  readonly #ctx: JobProxyContext;

  constructor(
    id: string,
    name: N,
    data: T,
    ctx: JobProxyContext,
    meta?: JobReflectionMeta,
    now?: number
  ) {
    super();
    this.id = id;
    this.name = name;
    this.data = data;
    this.queueName = ctx.queueName;
    this.#ctx = ctx;
    const resolvedPrefix = meta?.prefix ?? ctx.prefix;
    if (resolvedPrefix !== undefined) {
      this.prefix = resolvedPrefix;
      bindJobRawPrefix(this, resolvedPrefix);
    }
    if (meta === undefined) {
      this.attemptsMade = 0;
      this.attemptsStarted = 0;
      this.timestamp = now ?? Date.now();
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
    this.timestamp = meta.timestamp ?? now ?? Date.now();
    this.progress = meta.progress ?? 0;
    this.delay = reflected.delay;
    this.processedOn = meta.processedOn;
    this.finishedOn = meta.finishedOn;
    this.processedBy = meta.processedBy;
    this.stacktrace = reflected.stacktrace;
    this.returnvalue = reflected.returnvalue as R | undefined;
    this.failedReason = reflected.failedReason;
    this.stalledCounter = meta.stalledCounter ?? 0;
    this.priority = reflected.priority;
    this.parent = reflected.parent;
    this.parentKey = reflected.parentKey;
    this.opts = reflected.opts;
    this.deduplicationId = reflected.deduplicationId;
    this.repeatJobKey = reflected.repeatJobKey;
    this.gid = reflected.gid;
    this.deferredFailure = reflected.deferredFailure;
  }

  override async updateProgress(progress: number | object, message?: string): Promise<void> {
    const update = progressUpdate(progress as number, message);
    assertProgressUpdated(await this.#ctx.tcp.send({ cmd: 'Progress', id: this.id, ...update }));
  }
  async log(message: string): Promise<void> {
    assertLogAdded(await this.#ctx.tcp.send({ cmd: 'AddLog', id: this.id, message }));
  }
  stream(data: unknown, opts?: { readonly event?: string }) {
    const ctx = { embedded: false, tcp: this.#ctx.tcp };
    return sendJobStreamChunk(ctx, this.id, data, opts, this.token);
  }
  getState() {
    return this.#ctx.getJobState(this.id);
  }
  remove(_opts?: { removeChildren?: boolean }) {
    return this.#ctx.removeAsync(this.id);
  }
  retry(state?: 'completed' | 'failed', opts?: RetryJobOpts) {
    if (state === undefined && opts === undefined) return this.#ctx.retryJob(this.id);
    return executeRetryJob(
      { name: this.queueName, embedded: false, tcp: this.#ctx.tcp },
      this.id,
      state,
      opts
    );
  }
  override getChildrenValues<ChildR = unknown>() {
    return this.#ctx.getChildrenValues(this.id) as Promise<Record<string, ChildR>>;
  }
  async isWaiting() {
    return (await this.#ctx.getJobState(this.id)) === 'waiting';
  }
  async isActive() {
    return (await this.#ctx.getJobState(this.id)) === 'active';
  }
  async isDelayed() {
    return (await this.#ctx.getJobState(this.id)) === 'delayed';
  }
  async isCompleted() {
    return (await this.#ctx.getJobState(this.id)) === 'completed';
  }
  async isFailed() {
    return (await this.#ctx.getJobState(this.id)) === 'failed';
  }
  async isWaitingChildren() {
    return (await this.#ctx.getJobState(this.id)) === 'waiting-children';
  }

  async updateData(newData: T): Promise<void> {
    assertFlowTcpOk(
      await this.#ctx.tcp.send({ cmd: 'Update', id: this.id, data: newData }),
      'Update'
    );
    this.data = newData;
  }

  async promote(): Promise<void> {
    assertPromoted(await this.#ctx.tcp.send({ cmd: 'Promote', id: this.id }));
  }

  async changeDelay(delay: number): Promise<void> {
    assertJobDelay(delay);
    assertDelayChanged(await this.#ctx.tcp.send({ cmd: 'ChangeDelay', id: this.id, delay }));
  }

  async changePriority(opts: ChangePriorityOpts): Promise<void> {
    const priority = opts.priority ?? 0;
    assertPriorityChanged(
      await this.#ctx.tcp.send({
        cmd: 'ChangePriority',
        id: this.id,
        priority,
        lifo: opts.lifo,
      })
    );
  }

  async extendLock(token: string, duration: number): Promise<number> {
    assertLockExtension(duration);
    const response = await this.#ctx.tcp.send({ cmd: 'ExtendLock', id: this.id, token, duration });
    return lockExtensionResult(response, duration);
  }

  async clearLogs(keepLogs?: number): Promise<void> {
    assertLogsCleared(await this.#ctx.tcp.send({ cmd: 'ClearLogs', id: this.id, keepLogs }));
  }

  getDependencies(opts?: GetDependenciesOpts) {
    return computeDependencies(this.id, this.queueName, this.#ctx.tcp, opts);
  }

  getDependenciesCount(opts?: GetDependenciesOpts) {
    return computeDependenciesCount(this.id, this.queueName, this.#ctx.tcp, opts);
  }

  override toJSON(): JobJson<T, R, N> {
    return buildJobJson(this) as JobJson<T, R, N>;
  }
  override asJSON(): JobJsonRaw {
    return buildJobJsonRaw(this);
  }
  override async moveToCompleted(returnValue: unknown, token?: string): Promise<null> {
    assertFlowTcpOk(
      await this.#ctx.tcp.send({
        cmd: 'ACK',
        id: this.id,
        result: returnValue,
        ...(token === undefined ? {} : { token }),
      }),
      'ACK'
    );
    return null;
  }
  override async moveToFailed(error: Error, token?: string): Promise<void> {
    assertFlowTcpOk(await this.#ctx.tcp.send(buildFailCommand(this.id, error, token)), 'FAIL');
  }
  override async moveToWait(token?: string): Promise<boolean> {
    const response = await this.#ctx.tcp.send({
      cmd: 'MoveToWait',
      id: this.id,
      ...(token === undefined ? {} : { token }),
    });
    return moveToWaitResult(response);
  }
  override async moveToDelayed(
    targetTimestamp: number,
    token?: string,
    opts?: MoveToDelayedOpts
  ): Promise<void> {
    const delay = delayUntil(targetTimestamp);
    const wireOpts = buildMoveToDelayedWireOpts(opts);
    assertFlowTcpOk(
      await this.#ctx.tcp.send({
        cmd: 'MoveToDelayed',
        id: this.id,
        delay,
        ...(token === undefined ? {} : { token }),
        ...wireOpts,
      }),
      'MoveToDelayed'
    );
  }
  override async moveToWaitingChildren(
    token?: string,
    opts?: { child?: { id: string; queue: string } }
  ): Promise<boolean> {
    const response = await this.#ctx.tcp.send({
      cmd: 'MoveToWaitingChildren',
      id: this.id,
      ...(token === undefined ? {} : { token }),
      ...(opts?.child ? { child: opts.child } : {}),
    });
    return moveToWaitingChildrenResult(response);
  }
  override waitUntilFinished(
    queueEvents: Parameters<Job<T, R, N>['waitUntilFinished']>[0],
    ttl?: number
  ): Promise<R> {
    return waitJobUntilFinished({ tcp: this.#ctx.tcp }, this.id, queueEvents, ttl) as Promise<R>;
  }
  override discard(): void {
    sendInBackground({ name: this.queueName, tcp: this.#ctx.tcp }, { cmd: 'Discard', id: this.id });
  }
  override async getFailedChildrenValues(): Promise<Record<string, string>> {
    const response = await this.#ctx.tcp.send({ cmd: 'GetFailedChildrenValues', id: this.id });
    assertFlowTcpOk(response, 'GetFailedChildrenValues');
    return (response.values as Record<string, string> | undefined) ?? {};
  }
  override async getIgnoredChildrenFailures(): Promise<Record<string, string>> {
    const response = await this.#ctx.tcp.send({ cmd: 'GetIgnoredChildrenFailures', id: this.id });
    assertFlowTcpOk(response, 'GetIgnoredChildrenFailures');
    return (response.values as Record<string, string> | undefined) ?? {};
  }
  override async removeChildDependency(): Promise<boolean> {
    const response = await this.#ctx.tcp.send({ cmd: 'RemoveChildDependency', id: this.id });
    assertFlowTcpOk(response, 'RemoveChildDependency');
    return (response.removed as boolean | undefined) ?? false;
  }
  override removeDeduplicationKey() {
    return removeJobDeduplicationKey(this.id, false, this.#ctx.tcp);
  }
  override async removeUnprocessedChildren(): Promise<void> {
    const response = await this.#ctx.tcp.send({ cmd: 'RemoveUnprocessedChildren', id: this.id });
    assertFlowTcpOk(response, 'RemoveUnprocessedChildren');
  }
}

/** Create a full Job proxy whose methods use the TCP transport. */
export function createJobProxy<T, R = unknown, N extends string = string>(
  id: string,
  name: N,
  data: T,
  ctx: JobProxyContext,
  meta?: JobReflectionMeta,
  now?: number
): Job<T, R, N> {
  return new TcpJobProxy(id, name, data, ctx, meta, now);
}

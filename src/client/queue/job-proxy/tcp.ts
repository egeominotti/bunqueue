import type { ChangePriorityOpts, Job, JobJson, JobJsonRaw, JobOptions } from '../../types';
import { removeJobDeduplicationKey } from '../../jobDeduplication';
import { waitJobUntilFinished } from '../../jobWait';
import { buildFailCommand } from '../failWire';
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
  progressUpdate,
} from '../commandArgs';
import type { JobProxyContext, JobReflectionMeta } from '../types/job';
import { sendInBackground } from '../backgroundCommand';
import { computeDependencies } from './dependencies';
import { buildJobJson, buildJobJsonRaw, reflectFields } from './reflection';
import { assertFlowTcpOk } from '../../flowJobTypes';
import { sendJobStreamChunk } from '../operations/jobStream';

/** Prototype-backed TCP Job proxy (avoids allocating ~34 closures per job). */
class TcpJobProxy<T> implements Job<T> {
  readonly id: string;
  readonly name: string;
  readonly data: T;
  readonly queueName: string;
  readonly attemptsMade: number;
  readonly timestamp: number;
  progress: number;
  readonly delay: number;
  readonly processedOn?: number;
  readonly finishedOn?: number;
  readonly stacktrace: string[] | null;
  returnvalue?: unknown;
  readonly failedReason?: string;
  readonly stalledCounter: number;
  readonly priority: number;
  readonly parent?: { id: string; queueQualifiedName: string };
  readonly parentKey?: string;
  readonly opts: JobOptions;
  readonly token?: string = undefined;
  readonly processedBy?: string;
  readonly deduplicationId?: string;
  readonly repeatJobKey?: string;
  readonly attemptsStarted: number;
  readonly #ctx: JobProxyContext;

  constructor(
    id: string,
    name: string,
    data: T,
    ctx: JobProxyContext,
    meta?: JobReflectionMeta,
    now?: number
  ) {
    this.id = id;
    this.name = name;
    this.data = data;
    this.queueName = ctx.queueName;
    this.#ctx = ctx;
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
    this.returnvalue = reflected.returnvalue;
    this.failedReason = reflected.failedReason;
    this.stalledCounter = meta.stalledCounter ?? 0;
    this.priority = reflected.priority;
    this.parent = reflected.parent;
    this.parentKey = reflected.parentKey;
    this.opts = reflected.opts;
    this.deduplicationId = reflected.deduplicationId;
    this.repeatJobKey = reflected.repeatJobKey;
  }

  async updateProgress(progress: number, message?: string): Promise<void> {
    const update = progressUpdate(progress, message);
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
  remove() {
    return this.#ctx.removeAsync(this.id);
  }
  retry() {
    return this.#ctx.retryJob(this.id);
  }
  getChildrenValues<R = unknown>() {
    return this.#ctx.getChildrenValues(this.id) as Promise<Record<string, R>>;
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
  }

  async promote(): Promise<void> {
    assertPromoted(await this.#ctx.tcp.send({ cmd: 'Promote', id: this.id }));
  }

  async changeDelay(delay: number): Promise<void> {
    assertJobDelay(delay);
    assertDelayChanged(await this.#ctx.tcp.send({ cmd: 'ChangeDelay', id: this.id, delay }));
  }

  async changePriority(opts: ChangePriorityOpts): Promise<void> {
    assertPriorityChanged(
      await this.#ctx.tcp.send({
        cmd: 'ChangePriority',
        id: this.id,
        priority: opts.priority,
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

  getDependencies() {
    return computeDependencies(this.id, this.queueName, this.#ctx.tcp);
  }

  async getDependenciesCount() {
    const dependencies = await computeDependencies(this.id, this.queueName, this.#ctx.tcp);
    return {
      processed: Object.keys(dependencies.processed).length,
      unprocessed: dependencies.unprocessed.length,
    };
  }

  toJSON(): JobJson<T> {
    return buildJobJson(this);
  }

  asJSON(): JobJsonRaw {
    return buildJobJsonRaw(this);
  }

  async moveToCompleted(returnValue: unknown, token?: string): Promise<null> {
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

  async moveToFailed(error: Error, token?: string): Promise<void> {
    assertFlowTcpOk(await this.#ctx.tcp.send(buildFailCommand(this.id, error, token)), 'FAIL');
  }

  async moveToWait(token?: string): Promise<boolean> {
    const response = await this.#ctx.tcp.send({
      cmd: 'MoveToWait',
      id: this.id,
      ...(token === undefined ? {} : { token }),
    });
    if (response.ok === false && /token/i.test(String(response.error))) {
      assertFlowTcpOk(response, 'MoveToWait');
    }
    return response.ok === true;
  }

  async moveToDelayed(targetTimestamp: number, token?: string): Promise<void> {
    const delay = delayUntil(targetTimestamp);
    assertFlowTcpOk(
      await this.#ctx.tcp.send({
        cmd: 'MoveToDelayed',
        id: this.id,
        delay,
        ...(token === undefined ? {} : { token }),
      }),
      'MoveToDelayed'
    );
  }

  async moveToWaitingChildren(token?: string): Promise<boolean> {
    const response = await this.#ctx.tcp.send({
      cmd: 'MoveToWaitingChildren',
      id: this.id,
      ...(token === undefined ? {} : { token }),
    });
    if (response.ok === false && /token/i.test(String(response.error))) {
      assertFlowTcpOk(response, 'MoveToWaitingChildren');
    }
    return response.ok === true;
  }

  waitUntilFinished(queueEvents: Parameters<Job<T>['waitUntilFinished']>[0], ttl?: number) {
    return waitJobUntilFinished({ tcp: this.#ctx.tcp }, this.id, queueEvents, ttl);
  }

  discard(): void {
    sendInBackground({ name: this.queueName, tcp: this.#ctx.tcp }, { cmd: 'Discard', id: this.id });
  }

  async getFailedChildrenValues(): Promise<Record<string, string>> {
    const response = await this.#ctx.tcp.send({ cmd: 'GetFailedChildrenValues', id: this.id });
    assertFlowTcpOk(response, 'GetFailedChildrenValues');
    return (response.values as Record<string, string> | undefined) ?? {};
  }

  async getIgnoredChildrenFailures(): Promise<Record<string, string>> {
    const response = await this.#ctx.tcp.send({ cmd: 'GetIgnoredChildrenFailures', id: this.id });
    assertFlowTcpOk(response, 'GetIgnoredChildrenFailures');
    return (response.values as Record<string, string> | undefined) ?? {};
  }

  async removeChildDependency(): Promise<boolean> {
    const response = await this.#ctx.tcp.send({ cmd: 'RemoveChildDependency', id: this.id });
    assertFlowTcpOk(response, 'RemoveChildDependency');
    return (response.removed as boolean | undefined) ?? false;
  }

  removeDeduplicationKey() {
    return removeJobDeduplicationKey(this.id, false, this.#ctx.tcp);
  }

  async removeUnprocessedChildren(): Promise<void> {
    const response = await this.#ctx.tcp.send({ cmd: 'RemoveUnprocessedChildren', id: this.id });
    assertFlowTcpOk(response, 'RemoveUnprocessedChildren');
  }
}

/** Create a full Job proxy whose methods use the TCP transport. */
export function createJobProxy<T>(
  id: string,
  name: string,
  data: T,
  ctx: JobProxyContext,
  meta?: JobReflectionMeta,
  now?: number
): Job<T> {
  return new TcpJobProxy(id, name, data, ctx, meta, now);
}

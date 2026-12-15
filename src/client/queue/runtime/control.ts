import type { PoolHealth } from '../../tcpPool';
import type { ChangePriorityOpts, RetryJobOpts } from '../../types';
import * as controlOps from '../operations/control';
import * as managementOps from '../operations/management';
import { safeEmitQueueEvent } from '../types/events';
import { QueueQueries } from './queries';

/** Queue lifecycle controls and individual job management operations. */
export class QueueControl<T = unknown, R = unknown, N extends string = string> extends QueueQueries<
  T,
  R,
  N
> {
  pause() {
    controlOps.pause(this.ctx);
    safeEmitQueueEvent(this, 'paused');
  }

  async pauseAsync() {
    await controlOps.pauseAsync(this.ctx);
    safeEmitQueueEvent(this, 'paused');
  }

  resume() {
    controlOps.resume(this.ctx);
    safeEmitQueueEvent(this, 'resumed');
  }

  async resumeAsync() {
    await controlOps.resumeAsync(this.ctx);
    safeEmitQueueEvent(this, 'resumed');
  }

  drain() {
    controlOps.drain(this.ctx);
  }

  drainAsync() {
    return controlOps.drainAsync(this.ctx);
  }

  obliterate(opts?: { count?: number; force?: boolean }) {
    controlOps.obliterate(this.ctx, opts);
  }

  obliterateAsync(opts?: { count?: number; force?: boolean }) {
    return controlOps.obliterateAsync(this.ctx, opts);
  }

  getVersion(): Promise<string> {
    return controlOps.getVersion(this.ctx);
  }

  getMeta(): Promise<controlOps.QueueMeta> {
    return controlOps.getMeta(this.ctx, this.opts.streams?.events?.maxLen);
  }

  isPaused() {
    return controlOps.isPaused(this.ctx);
  }

  isPausedAsync() {
    return controlOps.isPausedAsync(this.ctx);
  }

  waitUntilReady() {
    return controlOps.waitUntilReady(this.ctx);
  }

  /** Return aggregated TCP connection pool health, or null in embedded mode. */
  getHealth(): PoolHealth | null {
    return this.tcpPool ? this.tcpPool.getHealth() : null;
  }

  remove(id: string) {
    managementOps.remove(this.ctx, id);
    safeEmitQueueEvent(this, 'removed', id);
  }

  async removeAsync(id: string) {
    await managementOps.removeAsync(this.ctx, id);
    safeEmitQueueEvent(this, 'removed', id);
  }

  retryJob(id: string, state?: 'completed' | 'failed', opts?: RetryJobOpts) {
    return managementOps.retryJob(this.ctx, id, state, opts);
  }

  retryJobs(opts?: { state?: 'failed' | 'completed'; count?: number; timestamp?: number }) {
    return managementOps.retryJobs(this.ctx, opts);
  }

  clean(grace: number, limit: number, type?: string) {
    const ids = managementOps.clean(
      this.ctx,
      grace,
      limit,
      type as 'completed' | 'wait' | 'active' | 'paused' | 'delayed' | 'failed'
    );
    safeEmitQueueEvent(this, 'cleaned', ids, type === 'waiting' ? 'wait' : (type ?? 'completed'));
    return ids;
  }

  async cleanAsync(grace: number, limit: number, type?: string) {
    const ids = await managementOps.cleanAsync(
      this.ctx,
      grace,
      limit,
      type as 'completed' | 'wait' | 'active' | 'paused' | 'delayed' | 'failed'
    );
    safeEmitQueueEvent(this, 'cleaned', ids, type === 'waiting' ? 'wait' : (type ?? 'completed'));
    return ids;
  }

  promoteJobs(opts?: { count?: number }) {
    return managementOps.promoteJobs(this.ctx, opts);
  }

  promoteJob(id: string) {
    return managementOps.promoteJob(this.ctx, id);
  }

  async updateJobProgress(id: string, progress: number | object) {
    await managementOps.updateJobProgress(this.ctx, id, progress);
    safeEmitQueueEvent(this, 'progress', id, progress);
  }

  getJobLogs(id: string, start?: number, end?: number, asc?: boolean) {
    return managementOps.getJobLogs(this.ctx, id, start, end, asc);
  }

  addJobLog(id: string, logRow: string, keepLogs?: number) {
    return managementOps.addJobLog(this.ctx, id, logRow, keepLogs);
  }

  clearJobLogs(id: string, keepLogs?: number) {
    return managementOps.clearJobLogs(this.ctx, id, keepLogs);
  }

  updateJobData(id: string, data: unknown) {
    return managementOps.updateJobData(this.ctx, id, data);
  }

  changeJobDelay(id: string, delay: number) {
    return managementOps.changeJobDelay(this.ctx, id, delay);
  }

  changeJobPriority(id: string, opts: ChangePriorityOpts) {
    return managementOps.changeJobPriority(this.ctx, id, opts);
  }

  extendJobLock(id: string, token: string, duration: number) {
    return managementOps.extendJobLock(this.ctx, id, token, duration);
  }
}

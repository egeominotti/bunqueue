import { sendHeartbeat } from '../workerHeartbeat';
import { WorkerLifecycle } from './lifecycle';
import type { WorkerDelivery } from './state';

export abstract class WorkerBuffer<
  T = unknown,
  R = unknown,
  N extends string = string,
> extends WorkerLifecycle<T, R, N> {
  protected bufferPulledJobs(deliveries: WorkerDelivery[]): void {
    if (
      this.opts.useLocks &&
      deliveries.length > 0 &&
      this.tcpPool &&
      this.tcpPool.getPoolSize() > 1
    ) {
      void sendHeartbeat(
        this.getHeartbeatDeps(),
        deliveries.map((delivery) => String(delivery.job.id))
      );
    }
    this.pendingJobs =
      this.pendingJobsHead >= this.pendingJobs.length
        ? deliveries
        : this.pendingJobs.slice(this.pendingJobsHead).concat(deliveries);
    this.pendingJobsHead = 0;
  }

  private advancePendingJobsHead(): void {
    (this.pendingJobs as Array<WorkerDelivery | undefined>)[this.pendingJobsHead] = undefined;
    this.pendingJobsHead++;
    if (this.pendingJobsHead >= this.pendingJobs.length) {
      this.pendingJobs = [];
      this.pendingJobsHead = 0;
    } else if (this.pendingJobsHead > 500 && this.pendingJobsHead >= this.pendingJobs.length / 2) {
      this.pendingJobs = this.pendingJobs.slice(this.pendingJobsHead);
      this.pendingJobsHead = 0;
    }
  }

  protected getBufferedJob(): WorkerDelivery | null {
    if (this.pendingJobsHead >= this.pendingJobs.length) return null;
    const item = this.pendingJobs[this.pendingJobsHead];
    this.advancePendingJobsHead();
    return item;
  }

  protected requeueItem(item: WorkerDelivery): void {
    if (this.pendingJobsHead > 0) {
      this.pendingJobs[--this.pendingJobsHead] = item;
    } else {
      this.pendingJobs.unshift(item);
    }
  }

  protected getNextEligibleJob(): WorkerDelivery | null {
    if (this.pendingJobsHead >= this.pendingJobs.length) return null;
    if (!this.groupLimiter) return this.getBufferedJob();

    const start = this.pendingJobsHead;
    const end = this.pendingJobs.length;
    for (let index = start; index < end; index++) {
      const item = this.pendingJobs[index];
      if (this.groupLimiter.canProcess(item.job)) {
        this.pendingJobs[index] = this.pendingJobs[this.pendingJobsHead];
        this.advancePendingJobsHead();
        return item;
      }
    }
    return null;
  }
}

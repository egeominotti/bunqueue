import {
  assertValidCronWindow,
  createCronJob,
  cronJobInput,
  isAtLimit,
  type CronJob,
  type CronJobInput,
} from '../../../domain/types/cron';
import { cronLog } from '../../../shared/logger';
import { expandCronShortcut, getNextCronRun } from '../cronParser';
import type { CronHeapEntry, PushJobCallback } from '../types/cronScheduler';
import { CronRuntime } from './runtime';
import { assertValidCronInput } from './validation';
import { computeBoundedInitialNextRun, computeBoundedNextRun, isPastEndDate } from './window';

const PERSIST_RETRY_BACKOFF_MS = 1_000;

/** Due-job execution and scheduler statistics. */
export class CronExecution extends CronRuntime {
  override add(input: CronJobInput): CronJob {
    assertValidCronInput(input);
    assertValidCronWindow(input);
    const now = Date.now();
    const existing = this.cronJobs.get(input.name);
    const nextRun = computeBoundedInitialNextRun(input, now, Boolean(existing));
    const cron = createCronJob(input, nextRun);
    if (existing) cron.executions = existing.cron.executions;
    this.lastFiredAt.delete(cron.name);

    const generation = this.generation++;
    this.cronJobs.set(cron.name, { cron, generation });
    if (cron.nextRun > 0) this.cronHeap.push({ cron, generation });
    this.maybeCompactHeap();
    if (this.started) this.scheduleNext();
    return cron;
  }

  override load(crons: CronJob[]): void {
    const now = Date.now();
    for (const cron of crons) {
      if (isPastEndDate(cron, now)) {
        if (cron.nextRun !== 0) {
          cron.nextRun = 0;
          this.persistCron?.(cron.name, cron.executions, 0);
        }
      } else if (cron.nextRun > 0 && cron.startDate != null && cron.nextRun < cron.startDate) {
        const prevSlot = cron.startDate - (cron.repeatEvery ?? 0);
        cron.nextRun = computeBoundedNextRun(cron, cron.startDate - 1, prevSlot);
        this.persistCron?.(cron.name, cron.executions, cron.nextRun);
      }
    }
    super.load(crons);
    let clamped = false;
    for (const { cron } of this.cronJobs.values()) {
      if (cron.nextRun > 0 && isPastEndDate(cron, now)) {
        cron.nextRun = 0;
        this.persistCron?.(cron.name, cron.executions, 0);
        clamped = true;
      }
    }
    if (clamped) {
      this.rebuildHeap();
      if (this.started) this.scheduleNext();
    }
  }
  protected async tick(): Promise<void> {
    if (!this.pushJob) return;
    if (this.ticking) {
      this.pendingTick = true;
      return;
    }

    this.ticking = true;
    try {
      do {
        this.pendingTick = false;
        await this.runTickPass();
      } while (this.pendingTick);
    } finally {
      this.ticking = false;
      this.maybeCompactHeap();
    }
  }

  private async runTickPass(): Promise<void> {
    const now = Date.now();
    const toReinsert: CronHeapEntry[] = [];
    const toRemove: Array<{ name: string; generation: number }> = [];
    let hadPersistFailure = false;
    let hadPersistSuccess = false;

    while (!this.cronHeap.isEmpty) {
      const entry = this.cronHeap.peek();
      if (!entry || entry.cron.nextRun > now) break;
      this.cronHeap.pop();

      const current = this.cronJobs.get(entry.cron.name);
      if (current?.generation !== entry.generation) continue;

      const cron = entry.cron;
      if (isAtLimit(cron)) {
        toRemove.push({ name: cron.name, generation: entry.generation });
        continue;
      }
      // A non-finite nextRun compares as due; reschedule it instead of firing it.
      if (!Number.isFinite(cron.nextRun)) {
        if (this.repairNextRun(cron, now)) toReinsert.push(entry);
        continue;
      }
      if (cron.nextRun <= 0) continue;
      if (isPastEndDate(cron, now)) {
        cron.nextRun = 0;
        this.persistBestEffort(cron);
        continue;
      }
      if (cron.startDate != null && now < cron.startDate) {
        cron.nextRun = computeBoundedNextRun(cron, now, cron.startDate - (cron.repeatEvery ?? 0));
        this.persistBestEffort(cron);
        if (cron.nextRun > 0) toReinsert.push(entry);
        continue;
      }

      try {
        const newExecutions = cron.executions + 1;
        const newNextRun = computeBoundedNextRun(cron, Date.now(), cron.nextRun);
        const hasFutureRun = Number.isFinite(newNextRun) && newNextRun > 0;

        const skipReason = this.getSkipReason(cron, now);
        if (skipReason) {
          if (this.persistCron) {
            try {
              this.persistCron(cron.name, cron.executions, newNextRun);
            } catch (error) {
              cronLog.error('Failed to persist cron nextRun on skip', {
                name: cron.name,
                error: String(error),
              });
            }
          }
          cron.nextRun = newNextRun;
          this.dashboardEmit?.('cron:skipped', {
            name: cron.name,
            queue: cron.queue,
            reason: skipReason,
          });
          if (hasFutureRun) toReinsert.push(entry);
          continue;
        }

        if (this.persistCron) {
          try {
            this.persistCron(cron.name, newExecutions, newNextRun);
            hadPersistSuccess = true;
          } catch (error) {
            hadPersistFailure = true;
            cronLog.error('Failed to persist cron state, skipping job push', {
              name: cron.name,
              error: String(error),
            });
            this.dashboardEmit?.('cron:missed', {
              name: cron.name,
              queue: cron.queue,
              error: String(error),
            });
            toReinsert.push(entry);
            continue;
          }
        }

        cron.executions = newExecutions;
        cron.nextRun = newNextRun;
        await this.fireCronJob(cron, entry.generation, now);
        if (isAtLimit(cron)) toRemove.push({ name: cron.name, generation: entry.generation });
        else if (hasFutureRun) toReinsert.push(entry);
      } catch (error) {
        cronLog.error('Failed to push cron job (state already persisted)', {
          name: cron.name,
          error: String(error),
        });
        try {
          this.dashboardEmit?.('cron:missed', {
            name: cron.name,
            queue: cron.queue,
            error: String(error),
          });
        } catch {}
        if (isAtLimit(cron)) toRemove.push({ name: cron.name, generation: entry.generation });
        else if (Number.isFinite(cron.nextRun) && cron.nextRun > 0) toReinsert.push(entry);
      }
    }

    if (hadPersistFailure) {
      this.persistBackoffUntil = Date.now() + PERSIST_RETRY_BACKOFF_MS;
    } else if (hadPersistSuccess) {
      this.persistBackoffUntil = 0;
    }
    for (const entry of toReinsert) {
      if (this.cronJobs.get(entry.cron.name)?.generation === entry.generation) {
        this.cronHeap.push(entry);
      }
    }
    for (const target of toRemove) {
      if (this.cronJobs.get(target.name)?.generation === target.generation) {
        this.cronJobs.delete(target.name);
        this.lastFiredAt.delete(target.name);
      }
    }
    this.scheduleNext();
  }

  private persistBestEffort(cron: CronJob): void {
    try {
      this.persistCron?.(cron.name, cron.executions, cron.nextRun);
    } catch {}
  }

  private getSkipReason(cron: CronJob, now: number): 'no-worker' | 'overlap' | null {
    if (cron.skipIfNoWorker && this.hasWorkers && !this.hasWorkers(cron.queue)) {
      return 'no-worker';
    }
    const lastFire = this.lastFiredAt.get(cron.name);
    if (lastFire !== undefined && now >= lastFire) {
      let interval = cron.repeatEvery ?? 60000;
      if (cron.repeatEvery === null && cron.schedule) {
        const nextAfterLast = getNextCronRun(
          expandCronShortcut(cron.schedule),
          lastFire,
          cron.timezone ?? undefined
        );
        if (nextAfterLast > lastFire) interval = nextAfterLast - lastFire;
      }
      if (now - lastFire < interval * 0.8) return 'overlap';
    }
    return null;
  }

  private async fireCronJob(cron: CronJob, generation: number, now: number): Promise<void> {
    await (this.pushJob as PushJobCallback)(cron.queue, cronJobInput(cron));
    if (this.cronJobs.get(cron.name)?.generation === generation) {
      this.lastFiredAt.set(cron.name, now);
    }
    this.dashboardEmit?.('cron:fired', { name: cron.name, queue: cron.queue });
  }

  getStats(): { total: number; pending: number; nextRun: number | null } {
    let nextRun: number | null = null;
    const entry = this.cronHeap.peek();
    if (entry) {
      const current = this.cronJobs.get(entry.cron.name);
      if (current?.generation === entry.generation && !isAtLimit(entry.cron)) {
        nextRun = entry.cron.nextRun;
      }
    }

    let pending = 0;
    for (const { cron } of this.cronJobs.values()) {
      if (!isAtLimit(cron)) pending++;
    }
    return { total: this.cronJobs.size, pending, nextRun };
  }
}

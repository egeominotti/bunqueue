import { delayArgument } from '../../domain/job/options';
import {
  normalizeProgress,
  priorityChange,
  validateUpdatedJobData,
} from '../../domain/job/mutations';
import type { JobId } from '../../domain/types/job';
import { PostgresQueueManagerCloud } from './cloud';

const CLIENT_RELEASE_SESSION_MIN_TTL_MS = 120_000;
const MAX_CLIENT_RELEASE_SESSIONS = 10_000;

interface ClientReleaseSession {
  readonly leases: Map<JobId, string>;
  readonly createdAt: number;
  released: number;
  inFlight: Promise<number> | null;
}

export class PostgresQueueManagerOperations extends PostgresQueueManagerCloud {
  private readonly clientReleaseSessions = new Map<string, ClientReleaseSession>();

  override async shutdownPostgres(): Promise<void> {
    try {
      await super.shutdownPostgres();
    } finally {
      this.clientReleaseSessions.clear();
    }
  }

  override async cancel(id: JobId): Promise<boolean> {
    return await this.runPostgresOperation(async () => {
      await this.postgresReady;
      const queue = await this.postgresStore.cancelReturningQueue(id);
      if (queue === null) return false;
      this.invalidateQueueRefreshes(queue, id); // the committed row's queue, even if not local
      this.projectionRefreshes.supersede(id);
      this.forgetToken(id);
      this.postgresSnapshot.remove(id);
      return true;
    });
  }

  override async updateProgress(id: JobId, progress: number, message?: string): Promise<boolean> {
    // The base engine's setter rules (domain/job/mutations.ts): these overrides skip super.
    const update = normalizeProgress(progress, message);
    return await this.runPostgresOperation(async () => {
      await this.postgresReady;
      const updated = await this.postgresStore.updateProgress(id, update.progress, update.message);
      if (updated) await this.refreshJob(id);
      return updated;
    }, 'critical');
  }

  override async updateJobData(id: JobId, data: unknown): Promise<boolean> {
    // Serializable, with no size limit: 2.9.10 accepted any update size.
    const dataError = validateUpdatedJobData(data);
    if (dataError) throw new Error(dataError);
    return await this.runPostgresOperation(async () => {
      await this.postgresReady;
      const updated = await this.postgresStore.updateData(id, data);
      if (updated) await this.refreshJob(id);
      return updated;
    });
  }

  override async changePriority(id: JobId, priority: number, lifo?: boolean): Promise<boolean> {
    // The base engine's change (no super call): missing priority 0, a boolean lifo.
    const change = priorityChange(priority, lifo);
    return await this.runPostgresOperation(async () => {
      await this.postgresReady;
      const updated = await this.postgresStore.changePriority(id, change.priority, change.lifo);
      if (updated) await this.refreshJob(id);
      return updated;
    });
  }

  override async promote(id: JobId): Promise<boolean> {
    return await this.runPostgresOperation(async () => {
      await this.postgresReady;
      const promoted = await this.postgresStore.promote(id);
      if (promoted) await this.refreshJob(id);
      return promoted;
    });
  }

  override async promoteJobs(queue: string, count?: number): Promise<number> {
    return await this.runPostgresOperation(async () => {
      await this.postgresReady;
      const promoted = await this.postgresStore.promoteMany(queue, count);
      if (promoted.length > 0) await this.refreshQueueAfterCommit(queue);
      return promoted.length;
    });
  }

  override async moveToDelayed(id: JobId, delay: number, token?: string): Promise<boolean> {
    return await this.runPostgresOperation(() => this.changeDelay(id, delay, token), 'critical');
  }

  override async changeDelay(id: JobId, rawDelay: number, token?: string): Promise<boolean> {
    // The base engine's argument rule (moveToDelayed delegates here): no super call. A
    // negative delay is clamped to now, as this engine did on 2.9.10 (`now + max(0, delay)`;
    // the SQLite engine kept the past run time, and each keeps its own result).
    const delay = Math.max(0, delayArgument(rawDelay));
    return await this.runPostgresOperation(async () => {
      await this.postgresReady;
      const now = await this.postgresStore.now();
      const usedToken = this.tokenFor(id, token) ?? undefined;
      const changed = await this.postgresStore.changeDelay(id, now + delay, usedToken);
      if (changed) {
        if (usedToken !== undefined && this.activeTokens.get(id) === usedToken) {
          this.forgetToken(id);
        }
        await this.refreshJob(id);
      }
      return changed;
    });
  }

  override async moveActiveToWait(id: JobId, token?: string): Promise<boolean> {
    return await this.runPostgresOperation(async () => {
      await this.postgresReady;
      const now = await this.postgresStore.now();
      const usedToken = this.tokenFor(id, token) ?? undefined;
      const moved = await this.postgresStore.changeDelay(id, now, usedToken, {
        preserveEarlierRunAt: true,
        onlyActive: true,
      });
      if (moved) {
        if (usedToken !== undefined && this.activeTokens.get(id) === usedToken) {
          this.forgetToken(id);
        }
        await this.refreshJob(id);
      }
      return moved;
    }, 'critical');
  }

  override async changeWaitingDelay(id: JobId, delay: number): Promise<boolean> {
    return await this.runPostgresOperation(() => this.changeDelay(id, delay));
  }

  override async moveToWaitingChildren(id: JobId, token?: string): Promise<boolean> {
    return await this.runPostgresOperation(async () => {
      await this.postgresReady;
      const usedToken = this.tokenFor(id, token) ?? undefined;
      const moved = await this.postgresStore.moveToWaitingChildren(id, usedToken);
      if (moved) {
        if (usedToken !== undefined && this.activeTokens.get(id) === usedToken) {
          this.forgetToken(id);
        }
        await this.refreshJob(id);
      }
      return moved;
    }, 'critical');
  }

  override async discard(id: JobId, token?: string): Promise<boolean> {
    return await this.runPostgresOperation(async () => {
      await this.postgresReady;
      const usedToken = this.tokenFor(id, token) ?? undefined;
      const removed = await this.postgresStore.discard(id, usedToken);
      if (removed) {
        if (usedToken !== undefined && this.activeTokens.get(id) === usedToken) {
          this.forgetToken(id);
        } else if (!this.activeTokens.has(id)) {
          this.detachClient(id);
        }
        await this.refreshJob(id);
      }
      return removed;
    }, 'critical');
  }

  override getDeduplicationJobId(queue: string, key: string): string | null {
    return this.postgresSnapshot.getByUniqueKey(queue, key)?.id ?? null;
  }

  override async removeDeduplicationKey(queue: string, key: string): Promise<number> {
    return await this.runPostgresOperation(async () => {
      const job = this.postgresSnapshot.getByUniqueKey(queue, key);
      if (!job) return 0;
      const removed = await this.postgresStore.clearUniqueKey(job.id);
      if (removed) await this.refreshJob(job.id);
      return removed ? 1 : 0;
    });
  }

  override async removeJobDeduplicationKey(id: string): Promise<boolean> {
    return await this.runPostgresOperation(async () => {
      await this.postgresReady;
      const removed = await this.postgresStore.clearUniqueKey(id as JobId);
      if (removed) await this.refreshJob(id as JobId);
      return removed;
    });
  }

  override async releaseClientJobs(clientId: string): Promise<number> {
    return await this.runPostgresOperation(() => this.runClientRelease(clientId), 'critical');
  }

  override forceReleaseClientJobs(clientId: string): number {
    const admitted = this.operations.tryRunSync(() => {
      const session = this.getClientReleaseSession(clientId);
      const tracked = session?.leases.size ?? 0;
      if (tracked > 0 && session) {
        try {
          this.enqueueWrite(() =>
            this.runClientRelease(clientId)
              .then(() => undefined)
              .finally(() => this.clearIdleReleaseSession(clientId, session))
          );
        } catch (error) {
          this.clearIdleReleaseSession(clientId, session);
          throw error;
        }
      }
      return tracked;
    });
    if (admitted.accepted) return admitted.value;
    return this.clientReleaseSessions.get(clientId)?.leases.size ?? 0;
  }

  private clearIdleReleaseSession(clientId: string, session: ClientReleaseSession): void {
    if (this.clientReleaseSessions.get(clientId) === session && session.inFlight === null) {
      this.clientReleaseSessions.delete(clientId);
    }
  }

  private clientReleaseSessionTtlMs(): number {
    const lockTimeoutMs = this.postgresStore?.config?.lockTimeoutMs;
    if (typeof lockTimeoutMs === 'number' && Number.isFinite(lockTimeoutMs) && lockTimeoutMs > 0) {
      return Math.max(lockTimeoutMs * 2, CLIENT_RELEASE_SESSION_MIN_TTL_MS);
    }
    return CLIENT_RELEASE_SESSION_MIN_TTL_MS;
  }

  private pruneClientReleaseSessions(now: number): void {
    if (this.clientReleaseSessions.size === 0) return;
    const cutoff = now - this.clientReleaseSessionTtlMs();
    for (const [id, session] of this.clientReleaseSessions) {
      if (session.createdAt > cutoff) break;
      if (session.inFlight === null) this.clientReleaseSessions.delete(id);
    }
    if (this.clientReleaseSessions.size < MAX_CLIENT_RELEASE_SESSIONS) return;
    for (const [id, session] of this.clientReleaseSessions) {
      if (this.clientReleaseSessions.size < MAX_CLIENT_RELEASE_SESSIONS) break;
      if (session.inFlight === null) this.clientReleaseSessions.delete(id);
    }
  }

  private getClientReleaseSession(clientId: string): ClientReleaseSession | null {
    const now = Date.now();
    this.pruneClientReleaseSessions(now);
    const current = this.clientReleaseSessions.get(clientId);
    if (current) return current;
    const leases = new Map<JobId, string>();
    for (const id of this.clientJobs.get(clientId) ?? []) {
      const token = this.tokenFor(id);
      if (token) leases.set(id, token);
      else this.unregisterClientJob(clientId, id);
    }
    if (this.clientJobs.get(clientId)?.size === 0) this.clientJobs.delete(clientId);
    if (leases.size === 0) return null;
    const session: ClientReleaseSession = { leases, createdAt: now, released: 0, inFlight: null };
    this.clientReleaseSessions.set(clientId, session);
    return session;
  }

  private async runClientRelease(clientId: string): Promise<number> {
    const session = this.getClientReleaseSession(clientId);
    if (!session) return 0;
    if (session.inFlight) return await session.inFlight;
    const attempt = this.releaseClientSession(clientId, session).finally(() => {
      if (session.inFlight === attempt) session.inFlight = null;
    });
    session.inFlight = attempt;
    return await attempt;
  }

  private async releaseClientSession(
    clientId: string,
    session: ClientReleaseSession
  ): Promise<number> {
    for (const [id, token] of [...session.leases]) {
      const released = await this.postgresStore.releaseClientLease(id, token);
      session.leases.delete(id);
      this.unregisterClientJob(clientId, id);
      if (this.activeTokens.get(id) === token) this.activeTokens.delete(id);
      if (released) session.released++;
      await this.refreshJob(id, undefined, released);
    }
    if (session.leases.size === 0) this.clientReleaseSessions.delete(clientId);
    return session.released;
  }
}

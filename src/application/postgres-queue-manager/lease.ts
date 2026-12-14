import { assertLockDuration } from '../../domain/job/options';
import {
  DEFAULT_LOCK_TTL,
  jobId,
  lockToken,
  type JobId,
  type JobLock,
  type LockToken,
} from '../../domain/types/job';
import type { PostgresStoredJob } from '../../infrastructure/persistence/postgres';
import { PostgresQueueManagerDelivery } from './delivery';
import { applyPostgresJobProjection } from './projectionRefreshes';
import type { PostgresDirectProjectionTicket } from './projectionRefreshes';

interface LeaseRenewalRequest {
  readonly id: JobId;
  readonly token: string;
  readonly durationMs?: number;
}

function leaseKey(id: JobId, token: string): string {
  return `${String(id)}\0${token}`;
}

export class PostgresQueueManagerLease extends PostgresQueueManagerDelivery {
  override async extendLock(
    id: JobId | string,
    token: string | null,
    duration: number
  ): Promise<boolean> {
    // The base engine's argument rule: this override does not call super.
    assertLockDuration(duration, 'duration');
    return await this.runPostgresOperation(async () => {
      await this.postgresReady;
      const target = jobId(String(id));
      const leaseToken = token ?? this.tokenFor(target);
      if (!leaseToken) return false;
      return (
        (await this.renewLeaseBatch([{ id: target, token: leaseToken, durationMs: duration }])) ===
        1
      );
    }, 'critical');
  }

  async heartbeatDurable(id: JobId, token?: string, duration?: number): Promise<boolean> {
    if (duration !== undefined && duration !== 0) {
      return await this.extendLock(id, token ?? null, duration);
    }
    return await this.runPostgresOperation(async () => {
      await this.postgresReady;
      const target = jobId(String(id));
      const leaseToken = this.tokenFor(target, token);
      if (!leaseToken) return false;
      return (await this.renewLeaseBatch([{ id: target, token: leaseToken }])) === 1;
    }, 'critical');
  }

  async heartbeatBatchDurable(ids: JobId[], tokens?: string[]): Promise<number> {
    const { count } = await this.heartbeatBatchDetailedDurable(ids, tokens);
    return count;
  }

  async heartbeatBatchDetailedDurable(
    ids: JobId[],
    tokens?: string[]
  ): Promise<{ count: number; stale: string[] }> {
    return await this.runPostgresOperation(async () => {
      await this.postgresReady;
      const resolvedTokens: Array<string | null> = [];
      const requests: LeaseRenewalRequest[] = [];
      for (let index = 0; index < ids.length; index++) {
        const id = ids[index];
        const token = this.tokenFor(id, tokens?.[index]);
        resolvedTokens.push(token);
        if (token) requests.push({ id, token });
      }
      const { count, renewed } = await this.renewLeaseBatchDetailed(requests);
      const stale: string[] = [];
      for (let index = 0; index < ids.length; index++) {
        const id = ids[index];
        const token = resolvedTokens[index];
        if (!token || !renewed.has(leaseKey(id, token))) stale.push(String(id));
      }
      return { count, stale };
    }, 'critical');
  }

  private resolveVerifiedLocalToken(id: JobId, token?: string): string | null {
    const row = this.postgresSnapshot.get(id);
    if (row?.state !== 'active') return null;
    const expected = this.tokenFor(id);
    if (token !== undefined) {
      if (!token || (expected !== null && expected !== token)) return null;
      return token;
    }
    return expected;
  }

  override jobHeartbeat(id: JobId, token?: string): boolean {
    return this.operations.runSync(() => {
      const leaseToken = this.resolveVerifiedLocalToken(id, token);
      if (!leaseToken) return false;
      this.enqueueWrite(() =>
        this.renewLeaseBatch([{ id, token: leaseToken }]).then(() => undefined)
      );
      return true;
    });
  }

  override jobHeartbeatBatch(ids: JobId[], tokens?: string[]): number {
    return this.operations.runSync(() => {
      const requests = ids.flatMap((id, index) => {
        const token = this.resolveVerifiedLocalToken(id, tokens?.[index]);
        return token ? [{ id, token }] : [];
      });
      if (requests.length > 0) {
        this.enqueueWrite(() => this.renewLeaseBatch(requests).then(() => undefined));
      }
      return requests.length;
    });
  }

  override jobHeartbeatBatchWithStale(
    ids: JobId[],
    tokens?: string[]
  ): { count: number; stale: string[] } {
    return this.operations.runSync(() => {
      const requests: LeaseRenewalRequest[] = [];
      const stale: string[] = [];
      for (let index = 0; index < ids.length; index++) {
        const id = ids[index];
        const token = this.resolveVerifiedLocalToken(id, tokens?.[index]);
        if (token) {
          requests.push({ id, token });
        } else {
          stale.push(String(id));
        }
      }
      if (requests.length > 0) {
        this.enqueueWrite(() => this.renewLeaseBatch(requests).then(() => undefined));
      }
      return { count: requests.length, stale };
    });
  }

  override verifyLock(id: JobId, token: string): boolean {
    const row = this.postgresSnapshot.get(id);
    return row?.state === 'active' && this.tokenFor(id) === token;
  }

  override renewJobLock(id: JobId, token: string, ttl = DEFAULT_LOCK_TTL): boolean {
    assertLockDuration(ttl, 'duration');
    return this.operations.runSync(() => {
      if (!this.verifyLock(id, token)) return false;
      this.enqueueWrite(() =>
        this.renewLeaseBatch([{ id, token, durationMs: ttl }]).then(() => undefined)
      );
      return true;
    });
  }

  private async renewLeaseBatch(requests: readonly LeaseRenewalRequest[]): Promise<number> {
    return (await this.renewLeaseBatchDetailed(requests)).count;
  }

  private async renewLeaseBatchDetailed(
    requests: readonly LeaseRenewalRequest[]
  ): Promise<{ count: number; renewed: Set<string> }> {
    if (requests.length === 0) return { count: 0, renewed: new Set() };
    const tickets = new Map<JobId, PostgresDirectProjectionTicket>();
    for (const { id } of requests) {
      if (tickets.has(id)) continue;
      tickets.set(
        id,
        this.projectionRefreshes.beginDirect(id, this.postgresSnapshot.get(id)?.job.queue ?? '')
      );
    }
    let rows: Awaited<ReturnType<typeof this.postgresStore.renewMany>>;
    try {
      rows = await this.postgresStore.renewMany(requests);
    } catch (error) {
      for (const ticket of tickets.values()) this.projectionRefreshes.cancelDirect(ticket);
      await this.refreshJobs([...tickets.keys()], undefined, false);
      throw error;
    }
    const renewed = new Set(rows.map(({ row, token }) => leaseKey(row.job.id, token)));
    const repairIds = new Set<JobId>();
    const deferredRepairs = new Map<JobId, string>();
    for (const { row } of rows) {
      const ticket = tickets.get(row.job.id);
      if (ticket && this.applyLeaseRenewal(row, ticket)) continue;
      if (ticket) this.projectionRefreshes.cancelDirect(ticket);
      deferredRepairs.set(row.job.id, row.job.queue);
    }
    for (const request of requests) {
      if (renewed.has(leaseKey(request.id, request.token))) continue;
      const ticket = tickets.get(request.id);
      if (ticket) this.projectionRefreshes.cancelDirect(ticket);
      deferredRepairs.delete(request.id);
      repairIds.add(request.id);
      if (this.activeTokens.get(request.id) === request.token) this.forgetToken(request.id);
    }
    for (const [id, queue] of deferredRepairs) {
      this.projectionRefreshes.request(id, queue);
    }
    if (repairIds.size > 0) await this.refreshJobs([...repairIds], undefined, false);
    const count = requests.reduce(
      (total, request) => total + (renewed.has(leaseKey(request.id, request.token)) ? 1 : 0),
      0
    );
    return { count, renewed };
  }

  private applyLeaseRenewal(
    row: PostgresStoredJob,
    ticket: PostgresDirectProjectionTicket
  ): boolean {
    const current = this.postgresSnapshot.get(row.job.id);
    if (current?.state !== 'active' || current.token !== row.token) return false;
    if (!this.projectionRefreshes.consumeDirect(ticket, row.job.queue)) return false;
    applyPostgresJobProjection(
      this.postgresSnapshot,
      this.activeTokens,
      row.job.id,
      { row, completion: null },
      (j) => this.detachClient(j),
      (j) => this.forgetToken(j)
    );
    return true;
  }

  override getLockInfo(id: JobId): JobLock | null {
    const row = this.postgresSnapshot.get(id);
    const token = this.tokenFor(id);
    if (row?.state !== 'active' || !token || row.leaseUntil === null) return null;
    return {
      jobId: id,
      token: lockToken(token),
      owner: row.leaseOwner ?? this.postgresStore.config.brokerId,
      createdAt: row.job.startedAt ?? Date.now(),
      expiresAt: row.leaseUntil,
      lastRenewalAt: row.job.lastHeartbeat,
      renewalCount: row.leaseRenewals,
      ttl: Math.max(1, row.leaseUntil - row.job.lastHeartbeat),
    };
  }

  override createLock(id: JobId, _owner: string, _ttl = DEFAULT_LOCK_TTL): LockToken | null {
    const token = this.tokenFor(id);
    return token ? lockToken(token) : null;
  }
}

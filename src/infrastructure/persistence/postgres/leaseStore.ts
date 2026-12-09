import type { JobId } from '../../../domain/types/job';
import { assertGroupPullOptions, type GroupPullOptions } from '../../../domain/types/group';
import { assertPullFilterOptions, type PullFilterOptions } from '../../../domain/types/pullFilter';
import { PostgresAdmissionStore } from './admissionStore';
import { listPostgresClusterBrokers, type PostgresClusterStatus } from './brokerSessions';
import { claimPostgresJobs } from './claims';
import {
  renewPostgresLease,
  renewPostgresLeases,
  type PostgresLeaseRenewalInput,
  type PostgresLeaseRenewalResult,
} from './leaseRenewal';
import type { ClaimedPostgresJob } from './types';

/** Lease claim, renewal, and cluster-session queries exposed by the PostgreSQL store facade. */
export class PostgresLeaseStore extends PostgresAdmissionStore {
  async claim(
    queue: string,
    count: number,
    owner = this.config.brokerId,
    leaseDurationMs = this.config.leaseDurationMs,
    groupOptions?: GroupPullOptions,
    pullFilter?: PullFilterOptions,
    processedBy?: string
  ): Promise<ClaimedPostgresJob[]> {
    assertGroupPullOptions(groupOptions);
    assertPullFilterOptions(pullFilter);
    await this.initialize();
    return await claimPostgresJobs(this.context, {
      queue,
      count,
      owner,
      leaseDurationMs,
      groupOptions,
      pullFilter,
      processedBy,
    });
  }

  async listClusterBrokers(): Promise<PostgresClusterStatus> {
    await this.initialize();
    return await listPostgresClusterBrokers(this.context);
  }
  async renew(id: JobId, token: string, durationMs: number): Promise<number | null> {
    await this.initialize();
    return await renewPostgresLease(this.context, id, token, durationMs);
  }

  async renewMany(
    inputs: readonly PostgresLeaseRenewalInput[]
  ): Promise<PostgresLeaseRenewalResult[]> {
    await this.initialize();
    return await renewPostgresLeases(this.context, inputs);
  }
}

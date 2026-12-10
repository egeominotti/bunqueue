import type { TransactionSQL } from 'bun';
import { generateLockToken, MAX_TIMELINE_ENTRIES, type Job } from '../../../domain/types/job';
import type { GroupPullOptions } from '../../../domain/types/group';
import { recordPostgresJobEvents } from './batchEvents';
import { selectPostgresClaimCandidates } from './claimSelection';
import { decodePostgresJob, encodePostgresValue } from './codec';
import type { PostgresContext } from './context';
import type { ClaimedPostgresJob, PostgresJobRow } from './types';
import { commitPostgresGroupClaims } from './groupClaims';
import {
  postgresClaimLeaseUntil,
  postgresRequestedLeaseMs,
  postgresStoredLeaseMs,
} from './leaseDeadline';

function prepareClaims(
  rows: readonly PostgresJobRow[],
  input: {
    owner: string;
    processedBy?: string;
    leaseMs: number;
    now: number;
    brokerId: string;
  }
): ClaimedPostgresJob[] {
  const { owner, processedBy, leaseMs, now, brokerId } = input;
  const leaseDurationMs = postgresStoredLeaseMs(leaseMs);
  return rows.map((row) => {
    const job: Job = decodePostgresJob(row).job;
    const token = String(generateLockToken());
    // Any stored timeout/stallTimeout or requested TTL yields a valid BIGINT deadline.
    const leaseUntil = postgresClaimLeaseUntil(now, leaseMs, job);
    job.startedAt = now;
    job.lastHeartbeat = now;
    if (processedBy !== undefined) job.processedBy = processedBy;
    else if (job.processedBy !== undefined) delete job.processedBy;
    if (job.timeline.length < MAX_TIMELINE_ENTRIES) {
      job.timeline.push({ state: 'active', timestamp: now, worker: processedBy ?? owner });
    }
    return { job, token, owner, brokerId, leaseUntil, leaseDurationMs };
  });
}

async function persistClaims(
  tx: TransactionSQL,
  ctx: PostgresContext,
  claimed: readonly ClaimedPostgresJob[],
  now: number
): Promise<number[]> {
  const ids = tx.array(
    claimed.map(({ job }) => String(job.id)),
    'TEXT'
  );
  await tx`
    UPDATE bunqueue_jobs AS job
    SET state = 'active',
        payload = batch.payload,
        started_at = ${now},
        lease_owner = ${claimed[0].owner},
        lease_broker_id = ${ctx.config.brokerId},
        lease_broker_session_id = ${ctx.config.brokerSessionId},
        lease_token = batch.token,
        lease_until = batch.lease_until,
        lease_duration_ms = batch.lease_duration_ms,
        lease_renewals = 0,
        version = job.version + 1
    FROM unnest(
      ${ids},
      ${tx.array(
        claimed.map(({ job }) => encodePostgresValue(job)),
        'BYTEA'
      )},
      ${tx.array(
        claimed.map(({ token }) => token),
        'TEXT'
      )},
      ${tx.array(
        claimed.map(({ leaseUntil }) => leaseUntil),
        'BIGINT'
      )},
      ${tx.array(
        claimed.map(({ leaseDurationMs }) => leaseDurationMs),
        'BIGINT'
      )}
    ) AS batch(id, payload, token, lease_until, lease_duration_ms)
    WHERE job.namespace = ${ctx.config.namespace}
      AND job.id = batch.id
      AND job.id = ANY(${ids})
  `;
  return await recordPostgresJobEvents(
    tx,
    ctx,
    claimed.map(({ job, token, owner, brokerId, leaseUntil, leaseDurationMs }) => ({
      job,
      type: 'pulled',
      state: 'active',
      token,
      leaseOwner: owner,
      leaseBrokerId: brokerId,
      leaseUntil,
      leaseDurationMs: leaseDurationMs ?? null,
    })),
    now
  );
}

export interface QueueRateBudget {
  readonly limit: number;
  readonly remaining: number;
  readonly allowOversize: boolean;
}

function filterRowsByQueueRateBudget(
  rows: readonly PostgresJobRow[],
  budget?: QueueRateBudget
): { rows: PostgresJobRow[]; totalWeight: number } {
  if (!budget) {
    let totalWeight = 0;
    for (const row of rows) totalWeight += Math.max(1, Number(row.weight ?? 1));
    return { rows: [...rows], totalWeight };
  }
  const accepted: PostgresJobRow[] = [];
  let remaining = budget.remaining;
  let totalWeight = 0;
  for (const row of rows) {
    const weight = Math.max(1, Number(row.weight ?? 1));
    if (weight <= remaining) {
      accepted.push(row);
      remaining -= weight;
      totalWeight += weight;
    } else if (
      budget.limit > 0 &&
      budget.allowOversize &&
      accepted.length === 0 &&
      weight > budget.limit
    ) {
      accepted.push(row);
      totalWeight += weight;
      break;
    } else {
      break;
    }
  }
  return { rows: accepted, totalWeight };
}

/** Claim one queue batch after its queue-state row has been locked. */
export async function claimPostgresCandidates(
  tx: TransactionSQL,
  ctx: PostgresContext,
  input: {
    queue: string;
    capacity: number;
    owner: string;
    processedBy?: string;
    requestedLeaseMs: number;
    now: number;
    eligibleBefore?: number;
    groupOptions?: GroupPullOptions;
    groupSequence: number;
    includeGroups?: boolean;
    tags?: readonly string[];
    queueRateBudget?: QueueRateBudget;
  }
): Promise<{ claimed: ClaimedPostgresJob[]; claimedWeight: number }> {
  const {
    queue,
    capacity,
    owner,
    processedBy,
    requestedLeaseMs,
    now,
    eligibleBefore = now,
    groupOptions,
    groupSequence,
    includeGroups,
    tags,
    queueRateBudget,
  } = input;
  const rawRows = await selectPostgresClaimCandidates(tx, ctx, {
    queue,
    now,
    eligibleBefore,
    capacity,
    options: groupOptions,
    includeGroups,
    tags,
  });
  const { rows, totalWeight } = filterRowsByQueueRateBudget(rawRows, queueRateBudget);
  const claimed = prepareClaims(rows, {
    owner,
    processedBy,
    leaseMs: postgresRequestedLeaseMs(requestedLeaseMs, ctx.config.leaseDurationMs),
    now,
    brokerId: ctx.config.brokerId,
  });
  if (claimed.length > 0) {
    await commitPostgresGroupClaims(tx, ctx, {
      queue,
      rows,
      options: groupOptions,
      sequence: groupSequence,
    });
    const eventIds = await persistClaims(tx, ctx, claimed, now);
    return {
      claimed: claimed.map((item, index) => ({ ...item, eventId: eventIds[index] })),
      claimedWeight: totalWeight,
    };
  }
  return { claimed, claimedWeight: totalWeight };
}

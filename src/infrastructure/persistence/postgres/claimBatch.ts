import type { TransactionSQL } from 'bun';
import { generateLockToken, MAX_TIMELINE_ENTRIES, type Job } from '../../../domain/types/job';
import type { GroupPullOptions } from '../../../domain/types/group';
import {
  buildPostgresBatchEventPayload,
  finalizePostgresJobEventsAfterInsert,
} from './batchEvents';
import { selectPostgresClaimCandidates } from './claimSelection';
import { decodePostgresJob, encodePostgresJobStateMeta } from './codec';
import type { PostgresContext } from './context';
import type { ClaimedPostgresJob, PostgresJobRow } from './types';
import {
  preparePostgresGroupClaimTurns,
  type PreparedPostgresGroupClaimTurns,
} from './groupClaims';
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
    job.attemptsStarted = (job.attemptsStarted ?? 0) + 1;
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
  input: {
    queue: string;
    claimed: readonly ClaimedPostgresJob[];
    now: number;
    groupTurns: PreparedPostgresGroupClaimTurns | null;
    rateWeightDelta: number;
  }
): Promise<number[]> {
  const { queue, claimed, now, groupTurns, rateWeightDelta } = input;
  const ns = ctx.config.namespace;
  const ids = tx.array(
    claimed.map(({ job }) => String(job.id)),
    'TEXT'
  );
  const stateMetas = tx.array(
    claimed.map(({ job }) => encodePostgresJobStateMeta(job)),
    'BYTEA'
  );
  const eventPayloads = tx.array(
    claimed.map(({ job, token, owner, brokerId, leaseUntil, leaseDurationMs }) =>
      buildPostgresBatchEventPayload({
        job,
        type: 'pulled',
        state: 'active',
        token,
        leaseOwner: owner,
        leaseBrokerId: brokerId,
        leaseUntil,
        leaseDurationMs: leaseDurationMs ?? null,
      })
    ),
    'BYTEA'
  );
  const groupIds = tx.array(groupTurns ? groupTurns.entries.map(([g]) => g) : [], 'TEXT');
  const groupLastServed = tx.array(
    groupTurns ? groupTurns.entries.map(([, v]) => v.last) : [],
    'BIGINT'
  );
  const groupWeights = tx.array(
    groupTurns ? groupTurns.entries.map(([, v]) => v.weight) : [],
    'BIGINT'
  );
  const groupHasRateLimit = groupTurns?.hasRateLimit ?? false;
  const groupWorkerConcurrency = groupTurns?.workerConcurrency ?? null;
  const updateQueueState = groupTurns !== null || rateWeightDelta > 0;
  const nextGroupSequence = groupTurns?.nextSequence ?? null;

  const inserted = await tx<Array<{ id: number | string | bigint }>>`
    WITH updated_jobs AS (
      UPDATE bunqueue_jobs AS job
      SET state = 'active',
          started_at = ${now},
          last_heartbeat = ${now},
          state_meta = batch.state_meta,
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
        ${stateMetas},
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
      ) AS batch(id, state_meta, token, lease_until, lease_duration_ms)
      WHERE job.namespace = ${ns}
        AND job.id = batch.id
        AND job.id = ANY(${ids})
    ), updated_groups AS (
      UPDATE bunqueue_group_state AS groups
      SET last_served = batch.last_served,
          rate_count = groups.rate_count + CASE WHEN ${groupHasRateLimit}
            THEN batch.claimed_weight ELSE 0 END,
          last_worker_concurrency = COALESCE(
            CAST(${groupWorkerConcurrency} AS BIGINT),
            groups.last_worker_concurrency
          )
      FROM unnest(${groupIds}, ${groupLastServed}, ${groupWeights})
        AS batch(group_id, last_served, claimed_weight)
      WHERE groups.namespace = ${ns}
        AND groups.queue = ${queue}
        AND groups.group_id = batch.group_id
    ), updated_queue_state AS (
      UPDATE bunqueue_queue_state
      SET group_sequence = COALESCE(CAST(${nextGroupSequence} AS BIGINT), group_sequence),
          rate_count = rate_count + ${rateWeightDelta}::bigint
      WHERE ${updateQueueState}
        AND namespace = ${ns}
        AND queue = ${queue}
    ), inserted_events AS (
      INSERT INTO bunqueue_events
        (namespace, queue, event_type, job_id, occurred_at, payload)
      SELECT ${ns}, ${queue}, 'pulled', batch.job_id, ${now}, batch.payload
      FROM unnest(${ids}, ${eventPayloads})
        WITH ORDINALITY AS batch(job_id, payload, position)
      ORDER BY batch.position
      RETURNING id
    )
    SELECT id FROM inserted_events ORDER BY id
  `;
  const eventIds = inserted.map((row) => Number(row.id));
  return await finalizePostgresJobEventsAfterInsert(tx, ctx, [queue], eventIds);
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
    hasLifo?: boolean;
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
    hasLifo,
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
    hasLifo,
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
    const groupTurns = preparePostgresGroupClaimTurns(rows, groupOptions, groupSequence);
    const rateWeightDelta = queueRateBudget !== undefined && totalWeight > 0 ? totalWeight : 0;
    const eventIds = await persistClaims(tx, ctx, {
      queue,
      claimed,
      now,
      groupTurns,
      rateWeightDelta,
    });
    return {
      claimed: claimed.map((item, index) => ({ ...item, eventId: eventIds[index] })),
      claimedWeight: totalWeight,
    };
  }
  return { claimed, claimedWeight: totalWeight };
}

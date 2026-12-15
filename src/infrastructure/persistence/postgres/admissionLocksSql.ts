import type { TransactionSQL } from 'bun';
import type { Job, JobId } from '../../../domain/types/job';
import { postgresAdvisoryLockName } from './advisoryLocks';
import { postgresAdmissionLockKeys } from './batchAdmissionSql';
import type { PostgresContext } from './context';

function sortedUnique(values: readonly string[]): string[] {
  return [...new Set(values)].sort();
}

export interface CoalescedAdmissionLocksInput {
  readonly queues?: readonly string[];
  readonly groupCapacities?: ReadonlyArray<{ readonly queue: string; readonly groupId: string }>;
  readonly dependencyIds?: readonly JobId[];
  readonly flowParentIds?: readonly JobId[];
  readonly admissionJobs?: readonly Job[];
  readonly sampleClock?: boolean;
}

export interface CoalescedAdmissionLocksResult {
  readonly now: number | null;
}

/**
 * Acquire any combination of admission advisory locks in strict canonical hierarchy order:
 * `queue-lifecycle` (shared) -> `group-capacity` -> `dependency-completion` ->
 * `flow` -> `admission`, optionally sampling post-lock `clock_timestamp()` in one RTT.
 * Intentionally performs zero table reads so subsequent queries execute under a fresh
 * READ COMMITTED snapshot after all advisory locks are held.
 */
export async function acquireCoalescedAdmissionLocks(
  tx: TransactionSQL,
  ctx: PostgresContext,
  input: CoalescedAdmissionLocksInput
): Promise<CoalescedAdmissionLocksResult> {
  const ns = ctx.config.namespace;
  const queueLockNames = sortedUnique(input.queues ?? []).map((queue) =>
    postgresAdvisoryLockName('queue-lifecycle', ns, queue)
  );
  const groupLockNames = sortedUnique(
    (input.groupCapacities ?? []).map(({ queue, groupId }) =>
      postgresAdvisoryLockName('group-capacity', ns, queue, groupId)
    )
  );
  const depLockNames = sortedUnique((input.dependencyIds ?? []).map(String)).map((id) =>
    postgresAdvisoryLockName('dependency-completion', ns, id)
  );
  const flowLockNames = sortedUnique((input.flowParentIds ?? []).map(String)).map((id) =>
    postgresAdvisoryLockName('flow', ns, id)
  );
  const admissionLockNames = input.admissionJobs?.length
    ? postgresAdmissionLockKeys(input.admissionJobs).map((key) =>
        postgresAdvisoryLockName('admission', ns, key)
      )
    : [];
  const sampleClock = Boolean(input.sampleClock);

  if (
    queueLockNames.length === 0 &&
    groupLockNames.length === 0 &&
    depLockNames.length === 0 &&
    flowLockNames.length === 0 &&
    admissionLockNames.length === 0 &&
    !sampleClock
  ) {
    return { now: null };
  }

  const [row] = await tx<
    Array<{ lock_count: number | string | bigint; now: number | string | bigint | null }>
  >`
    WITH ordered_queues AS MATERIALIZED (
      SELECT DISTINCT hashtextextended(lock_name, 0) AS lock_key
      FROM unnest(${tx.array(queueLockNames, 'TEXT')}) AS q(lock_name)
      ORDER BY lock_key
    ), locked_queues AS MATERIALIZED (
      SELECT pg_advisory_xact_lock_shared(lock_key) AS acquired
      FROM ordered_queues ORDER BY lock_key
    ), after_queues AS MATERIALIZED (
      SELECT COUNT(*) AS n FROM locked_queues
    ), ordered_groups AS MATERIALIZED (
      SELECT DISTINCT hashtextextended(g.lock_name, 0) AS lock_key
      FROM after_queues
      CROSS JOIN LATERAL (
        SELECT lock_name
        FROM unnest(${tx.array(groupLockNames, 'TEXT')}) AS g(lock_name)
        WHERE after_queues.n >= 0
      ) AS g
      ORDER BY lock_key
    ), locked_groups AS MATERIALIZED (
      SELECT pg_advisory_xact_lock(lock_key) AS acquired
      FROM ordered_groups ORDER BY lock_key
    ), after_groups AS MATERIALIZED (
      SELECT COUNT(*) AS n FROM locked_groups
    ), ordered_deps AS MATERIALIZED (
      SELECT DISTINCT hashtextextended(d.lock_name, 0) AS lock_key
      FROM after_groups
      CROSS JOIN LATERAL (
        SELECT lock_name
        FROM unnest(${tx.array(depLockNames, 'TEXT')}) AS d(lock_name)
        WHERE after_groups.n >= 0
      ) AS d
      ORDER BY lock_key
    ), locked_deps AS MATERIALIZED (
      SELECT pg_advisory_xact_lock(lock_key) AS acquired
      FROM ordered_deps ORDER BY lock_key
    ), after_deps AS MATERIALIZED (
      SELECT COUNT(*) AS n FROM locked_deps
    ), ordered_flows AS MATERIALIZED (
      SELECT DISTINCT hashtextextended(f.lock_name, 0) AS lock_key
      FROM after_deps
      CROSS JOIN LATERAL (
        SELECT lock_name
        FROM unnest(${tx.array(flowLockNames, 'TEXT')}) AS f(lock_name)
        WHERE after_deps.n >= 0
      ) AS f
      ORDER BY lock_key
    ), locked_flows AS MATERIALIZED (
      SELECT pg_advisory_xact_lock(lock_key) AS acquired
      FROM ordered_flows ORDER BY lock_key
    ), after_flows AS MATERIALIZED (
      SELECT COUNT(*) AS n FROM locked_flows
    ), ordered_keys AS MATERIALIZED (
      SELECT DISTINCT hashtextextended(a.lock_name, 0) AS lock_key
      FROM after_flows
      CROSS JOIN LATERAL (
        SELECT lock_name
        FROM unnest(${tx.array(admissionLockNames, 'TEXT')}) AS a(lock_name)
        WHERE after_flows.n >= 0
      ) AS a
      ORDER BY lock_key
    ), locked_keys AS MATERIALIZED (
      SELECT pg_advisory_xact_lock(lock_key) AS acquired
      FROM ordered_keys ORDER BY lock_key
    ), after_keys AS MATERIALIZED (
      SELECT COUNT(*) AS n FROM locked_keys
    )
    SELECT
      (
        (SELECT n FROM after_queues) +
        (SELECT n FROM after_groups) +
        (SELECT n FROM after_deps) +
        (SELECT n FROM after_flows) +
        after_keys.n
      ) AS lock_count,
      CASE WHEN ${sampleClock}
        THEN floor(extract(epoch from clock_timestamp()) * 1000)::bigint
        ELSE NULL
      END AS now
    FROM after_keys
  `;
  return {
    now: row?.now === null || row?.now === undefined ? null : Number(row.now),
  };
}

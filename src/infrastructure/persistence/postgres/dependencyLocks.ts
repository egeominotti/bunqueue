import type { TransactionSQL } from 'bun';
import type { JobId } from '../../../domain/types/job';
import { postgresAdvisoryLockName } from './advisoryLocks';
import type { PostgresContext } from './context';

function uniqueIds(ids: readonly JobId[]): string[] {
  return [...new Set(ids.map(String))].sort();
}

/** Serialize completion evidence readers and writers for the supplied generations. */
export async function lockPostgresDependencyCompletions(
  tx: TransactionSQL,
  ctx: PostgresContext,
  dependencyIds: readonly JobId[]
): Promise<void> {
  const lockNames = uniqueIds(dependencyIds).map((id) =>
    postgresAdvisoryLockName('dependency-completion', ctx.config.namespace, id)
  );
  if (lockNames.length === 0) return;
  await tx`
    WITH ordered_ids AS MATERIALIZED (
      SELECT DISTINCT hashtextextended(lock_name, 0) AS lock_key
      FROM unnest(${tx.array(lockNames, 'TEXT')}) AS dependency(lock_name)
      ORDER BY lock_key
    ), locked_ids AS MATERIALIZED (
      SELECT lock_key, pg_advisory_xact_lock(lock_key) AS acquired
      FROM ordered_ids
      ORDER BY lock_key
    )
    SELECT COUNT(*) FROM locked_ids
  `;
}

/** Safely probe a late-discovered identity without inverting row/advisory lock order. */
export async function tryLockPostgresDependencyCompletions(
  tx: TransactionSQL,
  ctx: PostgresContext,
  dependencyIds: readonly JobId[]
): Promise<boolean> {
  const lockNames = uniqueIds(dependencyIds).map((id) =>
    postgresAdvisoryLockName('dependency-completion', ctx.config.namespace, id)
  );
  if (lockNames.length === 0) return true;
  const [row] = await tx<{ acquired: boolean }[]>`
    WITH ordered_ids AS MATERIALIZED (
      SELECT DISTINCT hashtextextended(lock_name, 0) AS lock_key
      FROM unnest(${tx.array(lockNames, 'TEXT')}) AS dependency(lock_name)
      ORDER BY lock_key
    ), locked_ids AS MATERIALIZED (
      SELECT lock_key, pg_try_advisory_xact_lock(lock_key) AS acquired
      FROM ordered_ids
      ORDER BY lock_key
    )
    SELECT COALESCE(BOOL_AND(acquired), TRUE) AS acquired FROM locked_ids
  `;
  return row.acquired;
}

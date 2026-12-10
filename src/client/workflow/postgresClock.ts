/**
 * Authoritative PostgreSQL cluster wall-clock helper for distributed workflow leases,
 * wait deadlines, and orphan recovery.
 *
 * Uses PostgreSQL `clock_timestamp()` on the real clock so Kubernetes pods with
 * skewed host OS clocks agree on a single time source, while honoring `setClock()`
 * simulated clocks during deterministic simulation tests.
 */

import type { SQL, TransactionSQL } from 'bun';
import { clock, isRealClock } from './clock';
import { pgRequiredInt } from './postgresCodec';

export async function workflowPgNow(sql: SQL | TransactionSQL): Promise<number> {
  if (!isRealClock()) return clock().now();
  const [row] = await sql<Array<{ now_ms: number | string | bigint }>>`
    SELECT FLOOR(EXTRACT(EPOCH FROM clock_timestamp()) * 1000)::BIGINT AS now_ms
  `;
  return pgRequiredInt(row!.now_ms);
}

/**
 * Resolve `__now_ms` projected in a `SELECT ..., FLOOR(EXTRACT(EPOCH FROM clock_timestamp()) * 1000)::BIGINT AS __now_ms`
 * query under the real clock, or read `clock().now()` under a deterministic simulated clock.
 */
export function resolvePgRowNow(row: { __now_ms?: number | string | bigint }): number {
  return isRealClock() ? pgRequiredInt(row.__now_ms) : clock().now();
}

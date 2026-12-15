import type { TransactionSQL } from 'bun';
import { postgresAdvisoryLockName } from './advisoryLocks';
import { databaseNow, type PostgresContext } from './context';
import { hasCurrentPostgresGroupSchema } from './groupSchemaFingerprint';
import { hasCurrentPostgresRelaySchema } from './relaySchemaFingerprint';
import { backfillPostgresJobTags } from './jobTags';
import {
  POSTGRES_MIN_COMPATIBLE_SCHEMA_VERSION,
  POSTGRES_SCHEMA,
  POSTGRES_SCHEMA_VERSION,
} from './schema';
import {
  backfillMinCompatibleVersionColumn,
  evaluatePostgresSchemaCompatibility,
  hasCanonicalEventFunctions,
} from './schemaCompatibility';
import { hasCurrentPostgresCatalogObjects } from './schemaFingerprint';
import {
  POSTGRES_STARTUP_TRANSACTION_ATTEMPTS,
  runPostgresTransactionWithRetry,
} from './transactionRetry';

async function hasCurrentSchema(tx: TransactionSQL): Promise<boolean> {
  const compat = await evaluatePostgresSchemaCompatibility(
    tx,
    'bunqueue_schema_migrations',
    POSTGRES_SCHEMA_VERSION,
    'PostgreSQL'
  );
  if (compat.state === 'migrate') return false;

  const valid =
    (await hasCurrentPostgresCatalogObjects(tx)) &&
    (await hasCurrentPostgresGroupSchema(tx)) &&
    (await hasCurrentPostgresRelaySchema(tx)) &&
    (await hasCanonicalEventFunctions(tx));
  if (!valid && compat.state === 'compatible-newer') {
    throw new Error(
      `PostgreSQL schema version ${compat.latest} is incompatible with supported version ${POSTGRES_SCHEMA_VERSION}`
    );
  }
  if (valid && compat.state === 'backfill-min-col') {
    await backfillMinCompatibleVersionColumn(
      tx,
      'bunqueue_schema_migrations',
      POSTGRES_SCHEMA_VERSION,
      POSTGRES_MIN_COMPATIBLE_SCHEMA_VERSION
    );
  }
  return valid;
}

const SCHEMA_INIT_LOCK_TIMEOUT_FLOOR_MS = 5_000;

export function schemaInitLockTimeoutMs(ctx: PostgresContext): number | null {
  const { lockTimeoutMs, statementTimeoutMs } = ctx.config;
  if (!Number.isFinite(lockTimeoutMs) || lockTimeoutMs <= 0) return null;
  const statementCapMs =
    Number.isFinite(statementTimeoutMs) && statementTimeoutMs >= 1
      ? Math.floor(statementTimeoutMs)
      : SCHEMA_INIT_LOCK_TIMEOUT_FLOOR_MS;
  const floorMs = Math.min(statementCapMs, SCHEMA_INIT_LOCK_TIMEOUT_FLOOR_MS);
  return floorMs > lockTimeoutMs ? floorMs : null;
}

/** Initialize or migrate the shared schema without locking live tables when current. */
export async function initializePostgresSchema(ctx: PostgresContext): Promise<void> {
  const lockName = postgresAdvisoryLockName('schema');
  const lockTimeoutMs = schemaInitLockTimeoutMs(ctx);
  await runPostgresTransactionWithRetry(
    ctx,
    async (tx) => {
      if (lockTimeoutMs !== null) {
        await tx`SELECT set_config('lock_timeout', ${`${lockTimeoutMs}ms`}, true)`;
      }
      await tx`SELECT pg_advisory_xact_lock(hashtextextended(${lockName}, 0))`;
      if (await hasCurrentSchema(tx)) return;

      await tx.unsafe(POSTGRES_SCHEMA).simple();
      await backfillPostgresJobTags(tx);
      const appliedAt = await databaseNow(tx);
      await tx`
        INSERT INTO bunqueue_schema_migrations (version, applied_at, min_compatible_version)
        VALUES (
          ${POSTGRES_SCHEMA_VERSION},
          ${appliedAt},
          ${POSTGRES_MIN_COMPATIBLE_SCHEMA_VERSION}
        )
        ON CONFLICT (version) DO UPDATE
          SET min_compatible_version = CASE
            WHEN bunqueue_schema_migrations.min_compatible_version IS NULL
              OR bunqueue_schema_migrations.min_compatible_version < 1
            THEN EXCLUDED.min_compatible_version
            ELSE bunqueue_schema_migrations.min_compatible_version
          END
      `;
    },
    {
      maxAttempts: POSTGRES_STARTUP_TRANSACTION_ATTEMPTS,
      maxElapsedMs: ctx.config.statementTimeoutMs,
    }
  );
}

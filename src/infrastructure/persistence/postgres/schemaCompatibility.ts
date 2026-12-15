/**
 * Fail-closed expand-and-contract PostgreSQL schema compatibility evaluator.
 *
 * Shared by the Queue (`bunqueue_schema_migrations`) and Workflow Engine
 * (`bunqueue_workflow_schema_migrations`) bootstrap paths so additive future
 * schema versions that explicitly record `min_compatible_version <= vN` allow
 * zero-downtime `RollingUpdate` mixed-version fleets without permitting older
 * brokers to run DDL over newer schemas, while breaking bumps (or `NULL`
 * `min_compatible_version`) fail closed with the legacy version error.
 */

import type { TransactionSQL } from 'bun';
import {
  POSTGRES_TRACK_COMPLETION_DELETIONS_BODY,
  POSTGRES_TRACK_COMPLETION_INSERTIONS_BODY,
} from './completionRetentionSchema';
import {
  POSTGRES_ASSIGN_EVENT_COMMIT_BODY,
  POSTGRES_REGISTER_EVENT_ROWS_BODY,
  POSTGRES_REGISTER_WATERMARK_ROWS_BODY,
} from './eventJournalSchema';
import {
  POSTGRES_TRACK_EVENT_DELETIONS_BODY,
  POSTGRES_TRACK_EVENT_INSERTIONS_BODY,
} from './eventRetentionSchema';
import { POSTGRES_ADD_JOB_LOG_BODY, POSTGRES_CLEAR_JOB_LOGS_BODY } from './jobLogSchema';
import { POSTGRES_APPLY_METRIC_PENDING_BODY } from './metricSchema';

interface FunctionState {
  name: string;
  body: string | null;
  canonical: boolean;
}

interface ExpectedPostgresFunction {
  readonly signature: string;
  readonly returnType: string;
  readonly body: string;
}

const EXPECTED_FUNCTIONS: readonly ExpectedPostgresFunction[] = [
  {
    signature: 'bunqueue_register_event_rows()',
    returnType: 'trigger',
    body: POSTGRES_REGISTER_EVENT_ROWS_BODY,
  },
  {
    signature: 'bunqueue_register_watermark_rows()',
    returnType: 'trigger',
    body: POSTGRES_REGISTER_WATERMARK_ROWS_BODY,
  },
  {
    signature: 'bunqueue_assign_event_commit()',
    returnType: 'trigger',
    body: POSTGRES_ASSIGN_EVENT_COMMIT_BODY,
  },
  {
    signature: 'bunqueue_track_event_insertions()',
    returnType: 'trigger',
    body: POSTGRES_TRACK_EVENT_INSERTIONS_BODY,
  },
  {
    signature: 'bunqueue_track_event_deletions()',
    returnType: 'trigger',
    body: POSTGRES_TRACK_EVENT_DELETIONS_BODY,
  },
  {
    signature: 'bunqueue_apply_metric_pending()',
    returnType: 'trigger',
    body: POSTGRES_APPLY_METRIC_PENDING_BODY,
  },
  {
    signature: 'bunqueue_track_completion_insertions()',
    returnType: 'trigger',
    body: POSTGRES_TRACK_COMPLETION_INSERTIONS_BODY,
  },
  {
    signature: 'bunqueue_track_completion_deletions()',
    returnType: 'trigger',
    body: POSTGRES_TRACK_COMPLETION_DELETIONS_BODY,
  },
  {
    signature: 'bunqueue_add_job_log(text,text,text,text,bigint)',
    returnType: 'boolean',
    body: POSTGRES_ADD_JOB_LOG_BODY,
  },
  {
    signature: 'bunqueue_clear_job_logs(text,text,bigint)',
    returnType: 'void',
    body: POSTGRES_CLEAR_JOB_LOGS_BODY,
  },
];

const EXPECTED_FUNCTION_BODIES = new Map(
  EXPECTED_FUNCTIONS.map((entry) => [entry.signature, entry.body])
);

function normalizeFunctionBody(value: string): string {
  return value.replaceAll(/\s+/g, ' ').trim();
}

/** Verify canonical PL/pgSQL functions (triggers and 1-RTT job-log helpers). */
export async function hasCanonicalEventFunctions(tx: TransactionSQL): Promise<boolean> {
  const functions = await tx<FunctionState[]>`
    SELECT expected.signature AS name, functions.prosrc AS body,
           functions.prorettype = to_regtype(expected.return_type)
             AND language.lanname = 'plpgsql'
             AND functions.prokind = 'f'
             AND functions.provolatile = 'v'
             AND functions.proparallel = 'u'
             AND NOT functions.prosecdef
             AND NOT functions.proisstrict
             AND functions.proconfig IS NULL
             AND NOT functions.proleakproof AS canonical
    FROM unnest(
      ${tx.array(
        EXPECTED_FUNCTIONS.map((entry) => entry.signature),
        'TEXT'
      )},
      ${tx.array(
        EXPECTED_FUNCTIONS.map((entry) => entry.returnType),
        'TEXT'
      )}
    ) AS expected(signature, return_type)
    LEFT JOIN pg_proc AS functions
      ON functions.oid = to_regprocedure(expected.signature)
    LEFT JOIN pg_language AS language ON language.oid = functions.prolang
  `;
  return (
    functions.length === EXPECTED_FUNCTION_BODIES.size &&
    functions.every(({ name, body, canonical }) => {
      const expected = EXPECTED_FUNCTION_BODIES.get(name);
      return canonical && body !== null && expected !== undefined
        ? normalizeFunctionBody(body) === normalizeFunctionBody(expected)
        : false;
    })
  );
}

export type SchemaCompatibilityState =
  'migrate' | 'current' | 'backfill-min-col' | 'compatible-newer';

export interface SchemaCompatibilityResult {
  readonly state: SchemaCompatibilityState;
  readonly latest: number;
}

const ALLOWED_MIGRATION_TABLES = new Set<string>([
  'bunqueue_schema_migrations',
  'bunqueue_workflow_schema_migrations',
]);

function assertAllowedMigrationTable(
  tableName: 'bunqueue_schema_migrations' | 'bunqueue_workflow_schema_migrations'
): void {
  if (!ALLOWED_MIGRATION_TABLES.has(tableName)) {
    throw new Error(`Unsupported schema migrations table: ${String(tableName)}`);
  }
}

export async function backfillMinCompatibleVersionColumn(
  tx: TransactionSQL,
  tableName: 'bunqueue_schema_migrations' | 'bunqueue_workflow_schema_migrations',
  version: number,
  minCompatibleVersion: number
): Promise<void> {
  assertAllowedMigrationTable(tableName);
  await tx.unsafe(
    `ALTER TABLE ${tableName} ADD COLUMN IF NOT EXISTS min_compatible_version INTEGER`
  );
  await tx.unsafe(
    `UPDATE ${tableName}
     SET min_compatible_version = $2
     WHERE version = $1
       AND (min_compatible_version IS NULL OR min_compatible_version < 1)`,
    [version, minCompatibleVersion]
  );
}

export async function evaluatePostgresSchemaCompatibility(
  tx: TransactionSQL,
  tableName: 'bunqueue_schema_migrations' | 'bunqueue_workflow_schema_migrations',
  supportedVersion: number,
  label: string
): Promise<SchemaCompatibilityResult> {
  assertAllowedMigrationTable(tableName);
  const [table] = await tx<{ exists: boolean }[]>`
    SELECT to_regclass(${tableName}) IS NOT NULL AS exists
  `;
  if (!table?.exists) return { state: 'migrate', latest: 0 };

  const [col] = await tx<{ exists: boolean }[]>`
    SELECT EXISTS (
      SELECT 1 FROM pg_attribute
      WHERE attrelid = to_regclass(${tableName})
        AND attname = 'min_compatible_version'
        AND NOT attisdropped
    ) AS exists
  `;
  const hasMinCol = Boolean(col?.exists);

  const query = hasMinCol
    ? `SELECT
         EXISTS (SELECT 1 FROM ${tableName} WHERE version = $1) AS current,
         MAX(version) AS latest,
         BOOL_AND(
           min_compatible_version IS NOT NULL
           AND min_compatible_version >= 1
           AND min_compatible_version <= $1
         ) FILTER (WHERE version > $1) AS newer_all_compatible
       FROM ${tableName}`
    : `SELECT
         EXISTS (SELECT 1 FROM ${tableName} WHERE version = $1) AS current,
         MAX(version) AS latest,
         FALSE AS newer_all_compatible
       FROM ${tableName}`;

  const [row] = (await tx.unsafe(query, [supportedVersion])) as Array<{
    current: boolean;
    latest: number | string | null;
    newer_all_compatible: boolean | null;
  }>;

  const latest = Number(row?.latest ?? 0);
  if (latest > supportedVersion) {
    if (hasMinCol && row?.newer_all_compatible === true) {
      return { state: 'compatible-newer', latest };
    }
    throw new Error(
      `${label} schema version ${latest} is newer than supported version ${supportedVersion}`
    );
  }

  if (!row?.current) return { state: 'migrate', latest };
  if (!hasMinCol) return { state: 'backfill-min-col', latest };
  return { state: 'current', latest };
}

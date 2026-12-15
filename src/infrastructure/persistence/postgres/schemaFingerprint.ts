import type { TransactionSQL } from 'bun';

/** Verify all guarded PostgreSQL columns, indexes, sequences, and triggers against catalog state. */
export async function hasCurrentPostgresCatalogObjects(tx: TransactionSQL): Promise<boolean> {
  const [objects] = await tx<{ valid: boolean }[]>`
    WITH expected_columns(table_name, column_name, type_name, not_null, default_kind) AS (
      VALUES
        ('bunqueue_events', 'transaction_id', 'bigint', TRUE, 'transaction'),
        ('bunqueue_event_commits', 'namespace', 'text', TRUE, 'none'),
        ('bunqueue_event_commits', 'transaction_id', 'bigint', TRUE, 'none'),
        ('bunqueue_event_commits', 'commit_seq', 'bigint', FALSE, 'none'),
        ('bunqueue_event_prune_watermarks', 'transaction_id', 'bigint', TRUE, 'transaction'),
        ('bunqueue_event_prune_watermarks', 'commit_seq', 'bigint', FALSE, 'none'),
        ('bunqueue_event_prune_watermarks', 'pruned_commit_seq', 'bigint', TRUE, 'zero'),
        ('bunqueue_event_prune_watermarks', 'self_pruned_commit_seq', 'bigint', TRUE, 'zero'),
        ('bunqueue_event_prune_watermarks', 'prunes_current_transaction', 'boolean', TRUE, 'false'),
        ('bunqueue_brokers', 'session_id', 'text', FALSE, 'none'),
        ('bunqueue_jobs', 'lease_broker_session_id', 'text', FALSE, 'none'),
        ('bunqueue_jobs', 'lease_duration_ms', 'bigint', FALSE, 'none'),
        ('bunqueue_jobs', 'weight', 'bigint', TRUE, 'one'),
        ('bunqueue_jobs', 'tags', 'text[]', TRUE, 'empty_text_array'),
        ('bunqueue_jobs', 'last_heartbeat', 'bigint', FALSE, 'none'),
        ('bunqueue_jobs', 'state_meta', 'bytea', FALSE, 'none'),
        ('bunqueue_workers', 'broker_session_id', 'text', FALSE, 'none'),
        ('bunqueue_queue_state', 'rate_limit', 'bigint', FALSE, 'none'),
        ('bunqueue_queue_state', 'rate_count', 'bigint', TRUE, 'zero'),
        ('bunqueue_queue_state', 'concurrency_expires_at', 'bigint', FALSE, 'none'),
        ('bunqueue_queue_state', 'group_sequence', 'bigint', TRUE, 'zero'),
        ('bunqueue_event_retention_state', 'namespace', 'text', TRUE, 'none'),
        ('bunqueue_event_retention_state', 'queue', 'text', TRUE, 'none'),
        ('bunqueue_event_retention_state', 'retained_count', 'bigint', TRUE, 'zero'),
        ('bunqueue_event_retention_state', 'last_event_id', 'bigint', TRUE, 'zero'),
        ('bunqueue_event_retention_deltas', 'namespace', 'text', TRUE, 'none'),
        ('bunqueue_event_retention_deltas', 'queue', 'text', TRUE, 'none'),
        ('bunqueue_event_retention_deltas', 'transaction_id', 'bigint', TRUE, 'none'),
        ('bunqueue_event_retention_deltas', 'delta_count', 'bigint', TRUE, 'none'),
        ('bunqueue_event_retention_deltas', 'last_event_id', 'bigint', TRUE, 'none'),
        ('bunqueue_metric_pending', 'namespace', 'text', TRUE, 'none'),
        ('bunqueue_metric_pending', 'transaction_id', 'bigint', TRUE, 'transaction'),
        ('bunqueue_metric_pending', 'queue', 'text', TRUE, 'none'),
        ('bunqueue_metric_pending', 'metric_type', 'text', TRUE, 'none'),
        ('bunqueue_metric_pending', 'minute', 'bigint', TRUE, 'none'),
        ('bunqueue_metric_pending', 'occurred_at', 'bigint', TRUE, 'none'),
        ('bunqueue_metric_pending', 'delta_count', 'integer', TRUE, 'none'),
        ('bunqueue_metric_pending', 'with_buckets', 'boolean', TRUE, 'none'),
        ('bunqueue_metric_pending', 'prune_before', 'bigint', FALSE, 'none'),
        ('bunqueue_job_streams', 'namespace', 'text', TRUE, 'none'),
        ('bunqueue_job_streams', 'job_id', 'text', TRUE, 'none'),
        ('bunqueue_job_streams', 'seq', 'bigint', TRUE, 'none'),
        ('bunqueue_job_streams', 'event', 'text', TRUE, 'none'),
        ('bunqueue_job_streams', 'payload', 'bytea', TRUE, 'none'),
        ('bunqueue_job_streams', 'created_at', 'bigint', TRUE, 'none'),
        ('bunqueue_completion_retention_state', 'namespace', 'text', TRUE, 'none'),
        ('bunqueue_completion_retention_state', 'total_count', 'bigint', TRUE, 'zero'),
        ('bunqueue_completion_retention_deltas', 'namespace', 'text', TRUE, 'none'),
        ('bunqueue_completion_retention_deltas', 'transaction_id', 'bigint', TRUE, 'none'),
        ('bunqueue_completion_retention_deltas', 'delta_count', 'bigint', TRUE, 'none')
    ), expected_indexes(
      index_name, table_name, columns, descending, predicate, is_unique, is_primary
    ) AS (
      VALUES
        ('bunqueue_events_transaction_idx', 'bunqueue_events',
         ARRAY['namespace', 'transaction_id', 'id'], ARRAY[FALSE, FALSE, FALSE], '', FALSE, FALSE),
        ('bunqueue_event_commits_replay_idx', 'bunqueue_event_commits',
         ARRAY['namespace', 'commit_seq', 'transaction_id'], ARRAY[FALSE, FALSE, FALSE],
         'commit_seqisnotnull', FALSE, FALSE),
        ('bunqueue_event_prune_watermarks_commit_idx', 'bunqueue_event_prune_watermarks',
         ARRAY['namespace', 'queue', 'commit_seq'], ARRAY[FALSE, FALSE, TRUE],
         'commit_seqisnotnull', FALSE, FALSE),
        ('bunqueue_event_prune_watermarks_transaction_idx',
         'bunqueue_event_prune_watermarks', ARRAY['namespace', 'transaction_id'],
         ARRAY[FALSE, FALSE], '', FALSE, FALSE),
        ('bunqueue_jobs_broker_session_lease_idx', 'bunqueue_jobs',
         ARRAY['namespace', 'lease_broker_id', 'lease_broker_session_id', 'id'],
         ARRAY[FALSE, FALSE, FALSE, FALSE], 'state=''active''::text', FALSE, FALSE),
        ('bunqueue_workers_broker_session_idx', 'bunqueue_workers',
         ARRAY['namespace', 'broker_id', 'broker_session_id', 'client_id'],
         ARRAY[FALSE, FALSE, FALSE, FALSE], '', FALSE, FALSE),
        ('bunqueue_event_retention_state_pkey', 'bunqueue_event_retention_state',
         ARRAY['namespace', 'queue'], ARRAY[FALSE, FALSE], '', TRUE, TRUE),
        ('bunqueue_event_retention_deltas_pkey', 'bunqueue_event_retention_deltas',
         ARRAY['namespace', 'queue', 'transaction_id'],
         ARRAY[FALSE, FALSE, FALSE], '', TRUE, TRUE),
        ('bunqueue_metric_pending_pkey', 'bunqueue_metric_pending',
         ARRAY['namespace', 'transaction_id', 'queue', 'metric_type', 'minute'],
         ARRAY[FALSE, FALSE, FALSE, FALSE, FALSE], '', TRUE, TRUE),
        ('bunqueue_jobs_live_unique_key_idx', 'bunqueue_jobs',
         ARRAY['namespace', 'queue', 'unique_key'], ARRAY[FALSE, FALSE, FALSE],
         'unique_keyisnotnullandstate=anyarray[''waiting''::text,''prioritized''::text,' ||
         '''delayed''::text,''waiting-children''::text,''active''::text]', TRUE, FALSE),
        ('bunqueue_jobs_completed_recent_idx', 'bunqueue_jobs',
         ARRAY['namespace', 'completed_at', 'id'], ARRAY[FALSE, TRUE, TRUE],
         'state=''completed''::text', FALSE, FALSE),
        ('bunqueue_jobs_non_completed_idx', 'bunqueue_jobs',
         ARRAY['namespace', 'created_at', 'id'], ARRAY[FALSE, FALSE, FALSE],
         'state<>''completed''::text', FALSE, FALSE),
        ('bunqueue_jobs_fifo_ready_idx', 'bunqueue_jobs',
         ARRAY['namespace', 'queue', 'priority', 'run_at', 'id'],
         ARRAY[FALSE, FALSE, TRUE, FALSE, FALSE],
         'group_idisnullandnotlifoandstate=anyarray[''waiting''::text,''prioritized''::text,' ||
         '''delayed''::text]', FALSE, FALSE),
        ('bunqueue_job_streams_pkey', 'bunqueue_job_streams',
         ARRAY['namespace', 'job_id', 'seq'], ARRAY[FALSE, FALSE, FALSE], '', TRUE, TRUE),
        ('bunqueue_completion_retention_state_pkey', 'bunqueue_completion_retention_state',
         ARRAY['namespace'], ARRAY[FALSE], '', TRUE, TRUE),
        ('bunqueue_completion_retention_deltas_pkey', 'bunqueue_completion_retention_deltas',
         ARRAY['namespace', 'transaction_id'], ARRAY[FALSE, FALSE], '', TRUE, TRUE)
    ), expected_triggers(
      trigger_name, table_name, function_name, trigger_type, new_table, old_table,
      is_constraint, is_deferrable
    ) AS (
      VALUES
        ('bunqueue_events_register_commit', 'bunqueue_events',
         'bunqueue_register_event_rows', 4, 'new_event_rows', NULL, FALSE, FALSE),
        ('bunqueue_events_track_retention_insert', 'bunqueue_events',
         'bunqueue_track_event_insertions', 4, 'new_event_rows', NULL, FALSE, FALSE),
        ('bunqueue_events_track_retention_delete', 'bunqueue_events',
         'bunqueue_track_event_deletions', 8, NULL, 'old_event_rows', FALSE, FALSE),
        ('bunqueue_watermarks_insert_register_commit', 'bunqueue_event_prune_watermarks',
         'bunqueue_register_watermark_rows', 4, 'new_watermark_rows', NULL, FALSE, FALSE),
        ('bunqueue_watermarks_update_register_commit', 'bunqueue_event_prune_watermarks',
         'bunqueue_register_watermark_rows', 16, 'new_watermark_rows', NULL, FALSE, FALSE),
        ('bunqueue_assign_event_commit', 'bunqueue_event_commits',
         'bunqueue_assign_event_commit', 5, NULL, NULL, TRUE, TRUE),
        ('bunqueue_apply_metric_pending', 'bunqueue_metric_pending',
         'bunqueue_apply_metric_pending', 5, NULL, NULL, TRUE, TRUE),
        ('bunqueue_completions_track_retention_insert', 'bunqueue_completions',
         'bunqueue_track_completion_insertions', 4, 'new_completion_rows', NULL, FALSE, FALSE),
        ('bunqueue_completions_track_retention_delete', 'bunqueue_completions',
         'bunqueue_track_completion_deletions', 8, NULL, 'old_completion_rows', FALSE, FALSE)
    )
    SELECT
      EXISTS (
        SELECT 1 FROM pg_sequence
        WHERE seqrelid = to_regclass('bunqueue_event_commit_seq')
          AND seqtypid = to_regtype('bigint')
          AND seqincrement = 1 AND seqmin = 1
          AND seqmax = 9223372036854775807
          AND NOT seqcycle
          AND seqcache = 1
      )
      AND to_regclass('bunqueue_event_commits') IS NOT NULL
      AND (
        SELECT COALESCE(bool_and(COALESCE(
          attribute.atttypid = to_regtype(expected.type_name)
          AND attribute.attnotnull = expected.not_null
          AND CASE expected.default_kind
            WHEN 'transaction' THEN regexp_replace(
              lower(COALESCE(pg_get_expr(defaults.adbin, defaults.adrelid), '')),
              '[()[:space:]]', '', 'g'
            ) = 'pg_current_xact_id::text::bigint'
            WHEN 'zero' THEN regexp_replace(
              lower(COALESCE(pg_get_expr(defaults.adbin, defaults.adrelid), '')),
              '[()[:space:]]', '', 'g'
            ) IN ('0', '0::bigint')
            WHEN 'one' THEN regexp_replace(
              lower(COALESCE(pg_get_expr(defaults.adbin, defaults.adrelid), '')),
              '[()[:space:]]', '', 'g'
            ) IN ('1', '1::bigint')
            WHEN 'false' THEN regexp_replace(
              lower(COALESCE(pg_get_expr(defaults.adbin, defaults.adrelid), '')),
              '[()[:space:]]', '', 'g'
            ) IN ('false', 'false::boolean')
            WHEN 'empty_text_array' THEN regexp_replace(
              lower(COALESCE(pg_get_expr(defaults.adbin, defaults.adrelid), '')),
              '[()[:space:]]', '', 'g'
            ) IN ('''{}''::text[]', 'array[]::text[]')
            ELSE defaults.oid IS NULL
          END,
          FALSE
        )), FALSE)
        FROM expected_columns AS expected
        LEFT JOIN pg_attribute AS attribute
          ON attribute.attrelid = to_regclass(expected.table_name)
         AND attribute.attname = expected.column_name AND NOT attribute.attisdropped
        LEFT JOIN pg_attrdef AS defaults
          ON defaults.adrelid = attribute.attrelid AND defaults.adnum = attribute.attnum
      )
      AND (
        SELECT COALESCE(bool_and(COALESCE(
          indexes.indrelid = to_regclass(expected.table_name)
          AND indexes.indisvalid AND indexes.indisready
          AND indexes.indisunique = expected.is_unique
          AND indexes.indisprimary = expected.is_primary
          AND indexes.indimmediate
          AND NOT indexes.indisexclusion
          AND indexes.indnkeyatts = cardinality(expected.columns)
          AND indexes.indnatts = indexes.indnkeyatts
          AND indexes.indexprs IS NULL
          AND access_method.amname = 'btree'
          AND ARRAY(
            SELECT attribute.attname::text
            FROM unnest(indexes.indkey::smallint[]) WITH ORDINALITY AS key(attnum, position)
            JOIN pg_attribute AS attribute
              ON attribute.attrelid = indexes.indrelid AND attribute.attnum = key.attnum
            ORDER BY key.position
          ) = expected.columns
          AND ARRAY(
            SELECT (option & 1) = 1
            FROM unnest(indexes.indoption::smallint[]) WITH ORDINALITY AS ordering(option, position)
            ORDER BY ordering.position
          ) = expected.descending
          AND regexp_replace(
            lower(COALESCE(pg_get_expr(indexes.indpred, indexes.indrelid), '')),
            '[()[:space:]]', '', 'g'
          ) = expected.predicate,
          FALSE
        )), FALSE)
        FROM expected_indexes AS expected
        LEFT JOIN pg_class AS index_class ON index_class.oid = to_regclass(expected.index_name)
        LEFT JOIN pg_index AS indexes ON indexes.indexrelid = index_class.oid
        LEFT JOIN pg_am AS access_method ON access_method.oid = index_class.relam
      )
      AND EXISTS (
        SELECT 1
        FROM pg_class AS index_class
        JOIN pg_index AS indexes ON indexes.indexrelid = index_class.oid
        JOIN pg_am AS access_method ON access_method.oid = index_class.relam
        WHERE index_class.oid = to_regclass('bunqueue_jobs_tags_gin_idx')
          AND indexes.indrelid = to_regclass('bunqueue_jobs')
          AND indexes.indisvalid AND indexes.indisready
          AND NOT indexes.indisunique AND NOT indexes.indisprimary
          AND indexes.indnkeyatts = 1 AND indexes.indnatts = 1
          AND indexes.indexprs IS NULL
          AND access_method.amname = 'gin'
          AND ARRAY(
            SELECT attribute.attname::text
            FROM unnest(indexes.indkey::smallint[]) WITH ORDINALITY AS key(attnum, position)
            JOIN pg_attribute AS attribute
              ON attribute.attrelid = indexes.indrelid AND attribute.attnum = key.attnum
            ORDER BY key.position
          ) = ARRAY['tags']
          AND regexp_replace(
            lower(COALESCE(pg_get_expr(indexes.indpred, indexes.indrelid), '')),
            '[()[:space:]]', '', 'g'
          ) = 'state=anyarray[''waiting''::text,''prioritized''::text,''delayed''::text]'
      )
      AND (
        SELECT COALESCE(bool_and(EXISTS (
          SELECT 1 FROM pg_trigger AS trigger
          WHERE trigger.tgrelid = to_regclass(expected.table_name)
            AND trigger.tgname = expected.trigger_name
            AND trigger.tgfoid = to_regprocedure(expected.function_name || '()')
            AND NOT trigger.tgisinternal AND trigger.tgenabled = 'O'
            AND trigger.tgtype = expected.trigger_type
            AND trigger.tgnewtable IS NOT DISTINCT FROM expected.new_table
            AND trigger.tgoldtable IS NOT DISTINCT FROM expected.old_table
            AND trigger.tgqual IS NULL AND trigger.tgnargs = 0
            AND (trigger.tgconstraint <> 0) = expected.is_constraint
            AND trigger.tgdeferrable = expected.is_deferrable
            AND trigger.tginitdeferred = expected.is_deferrable
        )), FALSE)
        FROM expected_triggers AS expected
      ) AS valid
  `;
  return objects.valid;
}

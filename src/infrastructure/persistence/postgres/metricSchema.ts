export const POSTGRES_APPLY_METRIC_PENDING_BODY = `BEGIN
  IF NOT EXISTS (
    SELECT 1
    FROM bunqueue_metric_pending
    WHERE namespace = NEW.namespace
      AND transaction_id = NEW.transaction_id
  ) THEN
    RETURN NULL;
  END IF;

  WITH prune_targets AS MATERIALIZED (
    SELECT
      queue,
      metric_type,
      NOT BOOL_OR(with_buckets) AS prune_all,
      MAX(prune_before) AS prune_before
    FROM bunqueue_metric_pending
    WHERE namespace = NEW.namespace
      AND transaction_id = NEW.transaction_id
    GROUP BY queue, metric_type
    HAVING NOT BOOL_OR(with_buckets) OR MAX(prune_before) IS NOT NULL
  ),
  expired AS MATERIALIZED (
    SELECT bucket.ctid
    FROM bunqueue_metric_buckets AS bucket
    JOIN prune_targets AS target
      ON bucket.namespace = NEW.namespace
     AND bucket.queue = target.queue
     AND bucket.metric_type = target.metric_type
    WHERE target.prune_all OR bucket.minute < target.prune_before
    ORDER BY bucket.queue, bucket.metric_type, bucket.minute
    FOR UPDATE OF bucket SKIP LOCKED
  )
  DELETE FROM bunqueue_metric_buckets AS bucket
  USING expired
  WHERE bucket.ctid = expired.ctid;

  WITH drained AS MATERIALIZED (
    DELETE FROM bunqueue_metric_pending
    WHERE namespace = NEW.namespace
      AND transaction_id = NEW.transaction_id
    RETURNING queue, metric_type, minute, occurred_at, delta_count, with_buckets
  ),
  bucket_rows AS (
    SELECT
      queue,
      metric_type,
      minute,
      SUM(delta_count)::INTEGER AS delta_count
    FROM drained
    WHERE with_buckets
    GROUP BY queue, metric_type, minute
    ORDER BY queue, metric_type, minute
  ),
  upserted_buckets AS (
    INSERT INTO bunqueue_metric_buckets
      (namespace, queue, metric_type, minute, count)
    SELECT NEW.namespace, queue, metric_type, minute, delta_count
    FROM bucket_rows
    ORDER BY queue, metric_type, minute
    ON CONFLICT (namespace, queue, metric_type, minute) DO UPDATE SET
      count = bunqueue_metric_buckets.count + excluded.count
    RETURNING queue, metric_type, minute, count
  ),
  totals_max AS (
    SELECT
      queue,
      metric_type,
      SUM(delta_count)::BIGINT AS total_delta,
      MAX(occurred_at)::BIGINT AS max_ts,
      MAX(minute)::BIGINT AS max_minute
    FROM drained
    GROUP BY queue, metric_type
  ),
  totals_input AS (
    SELECT
      m.queue,
      m.metric_type,
      m.total_delta,
      m.max_ts,
      m.max_minute,
      SUM(
        CASE
          WHEN d.minute = m.max_minute THEN d.delta_count
          ELSE 0
        END
      )::INTEGER AS newest_minute_delta
    FROM totals_max AS m
    JOIN drained AS d
      ON d.queue = m.queue
     AND d.metric_type = m.metric_type
    GROUP BY m.queue, m.metric_type, m.total_delta, m.max_ts, m.max_minute
    ORDER BY m.queue, m.metric_type
  )
  INSERT INTO bunqueue_metric_totals
    (namespace, queue, metric_type, total_count, prev_ts, prev_count)
  SELECT
    NEW.namespace,
    t.queue,
    t.metric_type,
    t.total_delta,
    t.max_ts,
    COALESCE(b.count, t.newest_minute_delta)
  FROM totals_input AS t
  LEFT JOIN upserted_buckets AS b
    ON b.queue = t.queue
   AND b.metric_type = t.metric_type
   AND b.minute = t.max_minute
  ORDER BY t.queue, t.metric_type
  ON CONFLICT (namespace, queue, metric_type) DO UPDATE SET
    total_count = bunqueue_metric_totals.total_count + excluded.total_count,
    prev_ts = GREATEST(bunqueue_metric_totals.prev_ts, excluded.prev_ts),
    prev_count = CASE
      WHEN FLOOR(excluded.prev_ts::numeric / 60000)::bigint
         > FLOOR(bunqueue_metric_totals.prev_ts::numeric / 60000)::bigint
        THEN excluded.prev_count
      WHEN FLOOR(excluded.prev_ts::numeric / 60000)::bigint
         = FLOOR(bunqueue_metric_totals.prev_ts::numeric / 60000)::bigint THEN
        CASE
          WHEN EXISTS (
            SELECT 1
            FROM upserted_buckets AS b
            WHERE b.queue = excluded.queue
              AND b.metric_type = excluded.metric_type
              AND b.minute = FLOOR(excluded.prev_ts::numeric / 60000)::bigint
          ) THEN excluded.prev_count
          ELSE bunqueue_metric_totals.prev_count + excluded.prev_count
        END
      ELSE bunqueue_metric_totals.prev_count
    END;

  RETURN NULL;
END;`;

/**
 * Commit-deferred per-transaction metric staging schema for partition lock isolation.
 * Zero rows survive a normal COMMIT; drift repair truncates any rows stranded by a
 * manually dropped or disabled trigger before re-establishing NOT NULL and the PK.
 */
export const POSTGRES_METRIC_PENDING_SCHEMA = `
CREATE TABLE IF NOT EXISTS bunqueue_metric_pending (
  namespace TEXT NOT NULL,
  transaction_id BIGINT NOT NULL DEFAULT (pg_current_xact_id()::text::bigint),
  queue TEXT NOT NULL,
  metric_type TEXT NOT NULL CHECK (metric_type IN ('completed', 'failed')),
  minute BIGINT NOT NULL,
  occurred_at BIGINT NOT NULL,
  delta_count INTEGER NOT NULL CHECK (delta_count > 0),
  with_buckets BOOLEAN NOT NULL,
  prune_before BIGINT,
  PRIMARY KEY (namespace, transaction_id, queue, metric_type, minute)
);

DROP TRIGGER IF EXISTS bunqueue_apply_metric_pending ON bunqueue_metric_pending;
TRUNCATE bunqueue_metric_pending;

ALTER TABLE bunqueue_metric_pending
  ADD COLUMN IF NOT EXISTS namespace TEXT,
  ADD COLUMN IF NOT EXISTS transaction_id BIGINT,
  ADD COLUMN IF NOT EXISTS queue TEXT,
  ADD COLUMN IF NOT EXISTS metric_type TEXT,
  ADD COLUMN IF NOT EXISTS minute BIGINT,
  ADD COLUMN IF NOT EXISTS occurred_at BIGINT,
  ADD COLUMN IF NOT EXISTS delta_count INTEGER,
  ADD COLUMN IF NOT EXISTS with_buckets BOOLEAN,
  ADD COLUMN IF NOT EXISTS prune_before BIGINT;

ALTER TABLE bunqueue_metric_pending
  ALTER COLUMN namespace DROP DEFAULT,
  ALTER COLUMN transaction_id DROP DEFAULT,
  ALTER COLUMN queue DROP DEFAULT,
  ALTER COLUMN metric_type DROP DEFAULT,
  ALTER COLUMN minute DROP DEFAULT,
  ALTER COLUMN occurred_at DROP DEFAULT,
  ALTER COLUMN delta_count DROP DEFAULT,
  ALTER COLUMN with_buckets DROP DEFAULT,
  ALTER COLUMN prune_before DROP DEFAULT;

ALTER TABLE bunqueue_metric_pending
  ALTER COLUMN namespace TYPE TEXT USING namespace::text,
  ALTER COLUMN transaction_id TYPE BIGINT USING transaction_id::bigint,
  ALTER COLUMN queue TYPE TEXT USING queue::text,
  ALTER COLUMN metric_type TYPE TEXT USING metric_type::text,
  ALTER COLUMN minute TYPE BIGINT USING minute::bigint,
  ALTER COLUMN occurred_at TYPE BIGINT USING occurred_at::bigint,
  ALTER COLUMN delta_count TYPE INTEGER USING delta_count::integer,
  ALTER COLUMN with_buckets TYPE BOOLEAN USING with_buckets::boolean,
  ALTER COLUMN prune_before TYPE BIGINT USING prune_before::bigint;

ALTER TABLE bunqueue_metric_pending
  ALTER COLUMN transaction_id SET DEFAULT (pg_current_xact_id()::text::bigint);

ALTER TABLE bunqueue_metric_pending
  ALTER COLUMN namespace SET NOT NULL,
  ALTER COLUMN transaction_id SET NOT NULL,
  ALTER COLUMN queue SET NOT NULL,
  ALTER COLUMN metric_type SET NOT NULL,
  ALTER COLUMN minute SET NOT NULL,
  ALTER COLUMN occurred_at SET NOT NULL,
  ALTER COLUMN delta_count SET NOT NULL,
  ALTER COLUMN with_buckets SET NOT NULL,
  ALTER COLUMN prune_before DROP NOT NULL;

DO $metric_pending_primary_key$
DECLARE
  columns_sql TEXT;
  constraint_name TEXT;
  current_primary BOOLEAN;
  relation_kind "char";
  key_columns CONSTANT TEXT[] := ARRAY[
    'namespace', 'transaction_id', 'queue', 'metric_type', 'minute'
  ]::TEXT[];
BEGIN
  SELECT EXISTS (
    SELECT 1
    FROM pg_constraint AS constraint_state
    JOIN pg_index AS index_state ON index_state.indexrelid = constraint_state.conindid
    JOIN pg_class AS index_class ON index_class.oid = index_state.indexrelid
    JOIN pg_am AS access_method ON access_method.oid = index_class.relam
    WHERE constraint_state.conrelid = to_regclass('bunqueue_metric_pending')
      AND constraint_state.conname = 'bunqueue_metric_pending_pkey'
      AND constraint_state.contype = 'p'
      AND constraint_state.convalidated
      AND NOT constraint_state.condeferrable
      AND NOT constraint_state.condeferred
      AND index_class.oid = to_regclass('bunqueue_metric_pending_pkey')
      AND index_state.indisprimary AND index_state.indisunique
      AND index_state.indisvalid AND index_state.indisready
      AND index_state.indimmediate
      AND index_state.indnkeyatts = cardinality(key_columns)
      AND index_state.indnatts = index_state.indnkeyatts
      AND index_state.indexprs IS NULL AND index_state.indpred IS NULL
      AND access_method.amname = 'btree'
      AND ARRAY(
        SELECT attribute.attname::text
        FROM unnest(constraint_state.conkey)
          WITH ORDINALITY AS key(attnum, position)
        JOIN pg_attribute AS attribute
          ON attribute.attrelid = constraint_state.conrelid
         AND attribute.attnum = key.attnum
        ORDER BY key.position
      ) = key_columns
  ) INTO current_primary;

  IF NOT current_primary THEN
    FOR constraint_name IN
      SELECT conname FROM pg_constraint
      WHERE conrelid = to_regclass('bunqueue_metric_pending')
        AND (contype = 'p' OR conname = 'bunqueue_metric_pending_pkey')
    LOOP
      EXECUTE format(
        'ALTER TABLE bunqueue_metric_pending DROP CONSTRAINT %I',
        constraint_name
      );
    END LOOP;

    IF to_regclass('bunqueue_metric_pending_pkey') IS NOT NULL THEN
      SELECT relkind INTO relation_kind
      FROM pg_class WHERE oid = to_regclass('bunqueue_metric_pending_pkey');
      IF relation_kind NOT IN ('i', 'I') THEN
        RAISE EXCEPTION USING
          ERRCODE = '55000',
          MESSAGE = 'Cannot repair primary key bunqueue_metric_pending_pkey: the name belongs to a non-index relation',
          HINT = 'Rename or remove the conflicting relation, then restart bunqueue.';
      END IF;
      EXECUTE 'DROP INDEX bunqueue_metric_pending_pkey';
    END IF;

    SELECT string_agg(format('%I', column_name), ', ' ORDER BY position)
    INTO columns_sql
    FROM unnest(key_columns) WITH ORDINALITY AS key(column_name, position);
    EXECUTE format(
      'ALTER TABLE bunqueue_metric_pending ADD CONSTRAINT bunqueue_metric_pending_pkey PRIMARY KEY (%s)',
      columns_sql
    );
  END IF;
END;
$metric_pending_primary_key$;

CREATE OR REPLACE FUNCTION bunqueue_apply_metric_pending()
RETURNS TRIGGER LANGUAGE plpgsql AS $function$
${POSTGRES_APPLY_METRIC_PENDING_BODY}
$function$;

CREATE CONSTRAINT TRIGGER bunqueue_apply_metric_pending
AFTER INSERT ON bunqueue_metric_pending
DEFERRABLE INITIALLY DEFERRED
FOR EACH ROW EXECUTE FUNCTION bunqueue_apply_metric_pending();
`;

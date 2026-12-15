/**
 * PostgreSQL schema and linearizable 1-RTT PL/pgSQL helpers for `bunqueue_job_logs`.
 *
 * Inside PL/pgSQL under READ COMMITTED, each SQL statement after `FOR UPDATE` acquires a
 * fresh snapshot, giving both single-RTT autocommit execution (0 BEGIN/COMMIT round trips)
 * and strict serialization of concurrent `addLog`, `clearLogs`, and `remove` calls.
 */

export const POSTGRES_ADD_JOB_LOG_BODY = `
DECLARE
  v_now BIGINT;
BEGIN
  PERFORM 1
  FROM bunqueue_jobs
  WHERE namespace = p_namespace
    AND id = p_job_id
  FOR UPDATE;
  IF NOT FOUND THEN
    RETURN FALSE;
  END IF;

  IF p_max_logs IS NOT NULL AND p_max_logs <= 0 THEN
    DELETE FROM bunqueue_job_logs
    WHERE namespace = p_namespace
      AND job_id = p_job_id;
    RETURN TRUE;
  END IF;

  v_now := floor(extract(epoch from clock_timestamp()) * 1000)::bigint;
  INSERT INTO bunqueue_job_logs (namespace, job_id, timestamp, level, message)
  VALUES (p_namespace, p_job_id, v_now, p_level, p_message);

  IF p_max_logs IS NOT NULL THEN
    DELETE FROM bunqueue_job_logs
    WHERE namespace = p_namespace
      AND job_id = p_job_id
      AND id NOT IN (
        SELECT id
        FROM bunqueue_job_logs
        WHERE namespace = p_namespace
          AND job_id = p_job_id
        ORDER BY id DESC
        LIMIT p_max_logs
      );
  END IF;

  RETURN TRUE;
END;
`;

export const POSTGRES_CLEAR_JOB_LOGS_BODY = `
BEGIN
  PERFORM 1
  FROM bunqueue_jobs
  WHERE namespace = p_namespace
    AND id = p_job_id
  FOR UPDATE;

  IF p_keep_logs IS NULL OR p_keep_logs <= 0 THEN
    DELETE FROM bunqueue_job_logs
    WHERE namespace = p_namespace
      AND job_id = p_job_id;
  ELSE
    DELETE FROM bunqueue_job_logs
    WHERE namespace = p_namespace
      AND job_id = p_job_id
      AND id NOT IN (
        SELECT id
        FROM bunqueue_job_logs
        WHERE namespace = p_namespace
          AND job_id = p_job_id
        ORDER BY id DESC
        LIMIT p_keep_logs
      );
  END IF;
END;
`;

export const POSTGRES_JOB_LOG_SCHEMA = `
CREATE TABLE IF NOT EXISTS bunqueue_job_logs (
  id BIGSERIAL PRIMARY KEY,
  namespace TEXT NOT NULL,
  job_id TEXT NOT NULL,
  timestamp BIGINT NOT NULL,
  level TEXT NOT NULL CHECK (level IN ('info', 'warn', 'error')),
  message TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS bunqueue_job_logs_job_idx
  ON bunqueue_job_logs(namespace, job_id, id);

CREATE OR REPLACE FUNCTION bunqueue_add_job_log(
  p_namespace TEXT,
  p_job_id TEXT,
  p_level TEXT,
  p_message TEXT,
  p_max_logs BIGINT
)
RETURNS BOOLEAN
LANGUAGE plpgsql
AS $bunqueue_add_job_log$${POSTGRES_ADD_JOB_LOG_BODY}$bunqueue_add_job_log$;

CREATE OR REPLACE FUNCTION bunqueue_clear_job_logs(
  p_namespace TEXT,
  p_job_id TEXT,
  p_keep_logs BIGINT
)
RETURNS VOID
LANGUAGE plpgsql
AS $bunqueue_clear_job_logs$${POSTGRES_CLEAR_JOB_LOGS_BODY}$bunqueue_clear_job_logs$;
`;

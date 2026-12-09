/** PostgreSQL schema fragment and LISTEN/NOTIFY channel for incremental job streaming. */

export const POSTGRES_JOB_STREAM_CHANNEL = 'bunqueue_job_streams';

export const POSTGRES_JOB_STREAM_SCHEMA = `
CREATE TABLE IF NOT EXISTS bunqueue_job_streams (
  namespace TEXT NOT NULL,
  job_id TEXT NOT NULL,
  seq BIGINT NOT NULL,
  event TEXT NOT NULL,
  payload BYTEA NOT NULL,
  created_at BIGINT NOT NULL,
  PRIMARY KEY (namespace, job_id, seq)
);
CREATE INDEX IF NOT EXISTS bunqueue_job_streams_created_idx
  ON bunqueue_job_streams(namespace, created_at);
`;

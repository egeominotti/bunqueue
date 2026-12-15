/** PostgreSQL schema v31 fragment and LISTEN/NOTIFY channel for HA native Relay. */

export const POSTGRES_RELAY_CHANNEL = 'bunqueue_relay_events';

export const POSTGRES_RELAY_SCHEMA = `
CREATE SEQUENCE IF NOT EXISTS bunqueue_relay_mid_seq AS BIGINT CACHE 1;
ALTER SEQUENCE bunqueue_relay_mid_seq
  AS BIGINT INCREMENT BY 1 NO MINVALUE NO MAXVALUE NO CYCLE CACHE 1;

CREATE TABLE IF NOT EXISTS bunqueue_relay_nodes (
  namespace TEXT NOT NULL,
  relay_namespace TEXT NOT NULL,
  node_id TEXT NOT NULL,
  info TEXT NOT NULL DEFAULT '{}',
  registered_at BIGINT NOT NULL,
  lease_until BIGINT NOT NULL,
  last_heartbeat BIGINT,
  inbox_max_length INTEGER NOT NULL,
  dropped BIGINT NOT NULL DEFAULT 0,
  next_seq BIGINT NOT NULL DEFAULT 1,
  PRIMARY KEY (namespace, relay_namespace, node_id)
);
CREATE INDEX IF NOT EXISTS bunqueue_relay_nodes_lease_idx
  ON bunqueue_relay_nodes(namespace, relay_namespace, lease_until);
CREATE INDEX IF NOT EXISTS bunqueue_relay_nodes_registered_idx
  ON bunqueue_relay_nodes(namespace, relay_namespace, registered_at, node_id);

CREATE TABLE IF NOT EXISTS bunqueue_relay_subscriptions (
  namespace TEXT NOT NULL,
  relay_namespace TEXT NOT NULL,
  node_id TEXT NOT NULL,
  endpoint_id TEXT NOT NULL,
  pattern TEXT NOT NULL,
  PRIMARY KEY (namespace, relay_namespace, node_id, endpoint_id, pattern)
);
CREATE INDEX IF NOT EXISTS bunqueue_relay_subscriptions_pattern_idx
  ON bunqueue_relay_subscriptions(namespace, relay_namespace, pattern, node_id, endpoint_id);

CREATE TABLE IF NOT EXISTS bunqueue_relay_retained (
  namespace TEXT NOT NULL,
  relay_namespace TEXT NOT NULL,
  topic TEXT NOT NULL,
  mid TEXT NOT NULL,
  ts BIGINT NOT NULL,
  expires_at BIGINT NOT NULL,
  data TEXT NOT NULL,
  PRIMARY KEY (namespace, relay_namespace, topic)
);
CREATE INDEX IF NOT EXISTS bunqueue_relay_retained_expires_idx
  ON bunqueue_relay_retained(namespace, relay_namespace, expires_at, topic);

CREATE TABLE IF NOT EXISTS bunqueue_relay_inbox (
  namespace TEXT NOT NULL,
  relay_namespace TEXT NOT NULL,
  node_id TEXT NOT NULL,
  seq BIGINT NOT NULL,
  mid TEXT NOT NULL,
  topic TEXT NOT NULL,
  data TEXT NOT NULL,
  ts BIGINT NOT NULL,
  endpoint_ids TEXT[] NOT NULL,
  PRIMARY KEY (namespace, relay_namespace, node_id, seq)
);
`;

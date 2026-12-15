import type { TransactionSQL } from 'bun';

/** Verify all PostgreSQL v31 Relay tables, sequence, columns, and primary/secondary indexes. */
export async function hasCurrentPostgresRelaySchema(tx: TransactionSQL): Promise<boolean> {
  const [schema] = await tx<{ valid: boolean }[]>`
    WITH expected_tables(table_name) AS (
      VALUES
        ('bunqueue_relay_nodes'),
        ('bunqueue_relay_subscriptions'),
        ('bunqueue_relay_retained'),
        ('bunqueue_relay_inbox')
    ), expected_columns(table_name, column_name, type_name, not_null) AS (
      VALUES
        ('bunqueue_relay_nodes', 'namespace', 'text', TRUE),
        ('bunqueue_relay_nodes', 'relay_namespace', 'text', TRUE),
        ('bunqueue_relay_nodes', 'node_id', 'text', TRUE),
        ('bunqueue_relay_nodes', 'info', 'text', TRUE),
        ('bunqueue_relay_nodes', 'registered_at', 'bigint', TRUE),
        ('bunqueue_relay_nodes', 'lease_until', 'bigint', TRUE),
        ('bunqueue_relay_nodes', 'last_heartbeat', 'bigint', FALSE),
        ('bunqueue_relay_nodes', 'inbox_max_length', 'integer', TRUE),
        ('bunqueue_relay_nodes', 'dropped', 'bigint', TRUE),
        ('bunqueue_relay_nodes', 'next_seq', 'bigint', TRUE),
        ('bunqueue_relay_subscriptions', 'namespace', 'text', TRUE),
        ('bunqueue_relay_subscriptions', 'relay_namespace', 'text', TRUE),
        ('bunqueue_relay_subscriptions', 'node_id', 'text', TRUE),
        ('bunqueue_relay_subscriptions', 'endpoint_id', 'text', TRUE),
        ('bunqueue_relay_subscriptions', 'pattern', 'text', TRUE),
        ('bunqueue_relay_retained', 'namespace', 'text', TRUE),
        ('bunqueue_relay_retained', 'relay_namespace', 'text', TRUE),
        ('bunqueue_relay_retained', 'topic', 'text', TRUE),
        ('bunqueue_relay_retained', 'mid', 'text', TRUE),
        ('bunqueue_relay_retained', 'ts', 'bigint', TRUE),
        ('bunqueue_relay_retained', 'expires_at', 'bigint', TRUE),
        ('bunqueue_relay_retained', 'data', 'text', TRUE),
        ('bunqueue_relay_inbox', 'namespace', 'text', TRUE),
        ('bunqueue_relay_inbox', 'relay_namespace', 'text', TRUE),
        ('bunqueue_relay_inbox', 'node_id', 'text', TRUE),
        ('bunqueue_relay_inbox', 'seq', 'bigint', TRUE),
        ('bunqueue_relay_inbox', 'mid', 'text', TRUE),
        ('bunqueue_relay_inbox', 'topic', 'text', TRUE),
        ('bunqueue_relay_inbox', 'data', 'text', TRUE),
        ('bunqueue_relay_inbox', 'ts', 'bigint', TRUE),
        ('bunqueue_relay_inbox', 'endpoint_ids', 'text[]', TRUE)
    ), expected_indexes(index_name, table_name, is_primary) AS (
      VALUES
        ('bunqueue_relay_nodes_pkey', 'bunqueue_relay_nodes', TRUE),
        ('bunqueue_relay_nodes_lease_idx', 'bunqueue_relay_nodes', FALSE),
        ('bunqueue_relay_nodes_registered_idx', 'bunqueue_relay_nodes', FALSE),
        ('bunqueue_relay_subscriptions_pkey', 'bunqueue_relay_subscriptions', TRUE),
        ('bunqueue_relay_subscriptions_pattern_idx', 'bunqueue_relay_subscriptions', FALSE),
        ('bunqueue_relay_retained_pkey', 'bunqueue_relay_retained', TRUE),
        ('bunqueue_relay_retained_expires_idx', 'bunqueue_relay_retained', FALSE),
        ('bunqueue_relay_inbox_pkey', 'bunqueue_relay_inbox', TRUE)
    )
    SELECT
      EXISTS (
        SELECT 1 FROM pg_sequence
        WHERE seqrelid = to_regclass('bunqueue_relay_mid_seq')
          AND seqtypid = to_regtype('bigint')
          AND seqincrement = 1 AND seqmin = 1
          AND seqmax = 9223372036854775807
          AND NOT seqcycle AND seqcache = 1
      )
      AND (
        SELECT COALESCE(bool_and(
          EXISTS (
            SELECT 1 FROM pg_class AS rel
            WHERE rel.oid = to_regclass(t.table_name)
              AND rel.relkind = 'r'
          )
        ), FALSE)
        FROM expected_tables AS t
      )
      AND (
        SELECT COALESCE(bool_and(COALESCE(
          attr.atttypid = to_regtype(c.type_name)
          AND attr.attnotnull = c.not_null,
          FALSE
        )), FALSE)
        FROM expected_columns AS c
        LEFT JOIN pg_attribute AS attr
          ON attr.attrelid = to_regclass(c.table_name)
         AND attr.attname = c.column_name
         AND NOT attr.attisdropped
      )
      AND (
        SELECT COALESCE(bool_and(COALESCE(
          idx.indrelid = to_regclass(ei.table_name)
          AND idx.indisvalid AND idx.indisready
          AND idx.indisprimary = ei.is_primary,
          FALSE
        )), FALSE)
        FROM expected_indexes AS ei
        LEFT JOIN pg_class AS ic ON ic.oid = to_regclass(ei.index_name)
        LEFT JOIN pg_index AS idx ON idx.indexrelid = ic.oid
      ) AS valid
  `;
  return schema.valid;
}

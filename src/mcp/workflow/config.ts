/**
 * Opt-in configuration of the MCP workflow tools.
 *
 * Supports either local SQLite OR shared multi-pod PostgreSQL (mutually exclusive):
 * - BUNQUEUE_MCP_WORKFLOW_DB: the workflow Engine's SQLite `dataPath` file.
 * - BUNQUEUE_MCP_WORKFLOW_POSTGRES_URL: PostgreSQL connection URL matching
 *   `EngineOptions.postgres.url` (optional `BUNQUEUE_MCP_WORKFLOW_POSTGRES_NAMESPACE`,
 *   default `'default'`).
 * - BUNQUEUE_MCP_WORKFLOW_QUEUE: the Engine's step queue (`EngineOptions.queueName`),
 *   default `__wf:steps`.
 *
 * The Engine keeps its workflow definitions (step code) in the application process.
 * This server reads the execution store and, to deliver a signal, enqueues the resume
 * job; it never runs steps, compensations or recovery.
 */

import { existsSync, statSync } from 'node:fs';
import { resolve } from 'node:path';
import { EmbeddedBackend, type McpBackend } from '../adapter';
import { PostgresWorkflowDb } from './postgresWorkflowDb';
import { WorkflowDb, type WorkflowInspectionStore } from './workflowDb';

export const DEFAULT_WORKFLOW_QUEUE = '__wf:steps';

export interface WorkflowToolsContext {
  db: WorkflowInspectionStore;
  /** The Engine's step queue, where a resumed run's next job is enqueued. */
  queue: string;
  /** Why bunqueue_signal_workflow is not offered, or null when it is. */
  signalUnavailable: string | null;
}

/** Validate the workflow settings; null when neither SQLite nor PostgreSQL workflow env var is set. */
export function workflowToolsFromEnv(
  env: NodeJS.ProcessEnv,
  backend: McpBackend
): WorkflowToolsContext | null {
  const rawSqlite = env.BUNQUEUE_MCP_WORKFLOW_DB?.trim();
  const rawPgUrl = env.BUNQUEUE_MCP_WORKFLOW_POSTGRES_URL?.trim();
  const rawPgNamespace = env.BUNQUEUE_MCP_WORKFLOW_POSTGRES_NAMESPACE?.trim();
  const queue = env.BUNQUEUE_MCP_WORKFLOW_QUEUE?.trim();

  if (rawSqlite && rawPgUrl) {
    throw new Error(
      'BUNQUEUE_MCP_WORKFLOW_DB and BUNQUEUE_MCP_WORKFLOW_POSTGRES_URL are mutually exclusive; configure only one workflow storage backend'
    );
  }

  if (!rawSqlite && !rawPgUrl) {
    if (queue || rawPgNamespace) {
      process.stderr.write(
        'bunqueue MCP: BUNQUEUE_MCP_WORKFLOW_QUEUE / BUNQUEUE_MCP_WORKFLOW_POSTGRES_NAMESPACE ignored because neither BUNQUEUE_MCP_WORKFLOW_DB nor BUNQUEUE_MCP_WORKFLOW_POSTGRES_URL is set\n'
      );
    }
    return null;
  }

  if (rawPgUrl) {
    const db = new PostgresWorkflowDb(rawPgUrl, rawPgNamespace || undefined);
    const signalUnavailable =
      backend instanceof EmbeddedBackend
        ? 'the MCP server runs embedded, so a resume job would land in its own in-process queue, which no Engine consumes; run it with BUNQUEUE_MODE=tcp against the bunqueue server the application Engine connects to'
        : null;
    return { db, queue: queue || DEFAULT_WORKFLOW_QUEUE, signalUnavailable };
  }

  const path = resolve(rawSqlite!);
  if (!existsSync(path) || !statSync(path).isFile()) {
    throw new Error(
      `BUNQUEUE_MCP_WORKFLOW_DB "${path}" does not exist or is not a file; set it to the existing dataPath file of the workflow Engine (the MCP server never creates a workflow database)`
    );
  }
  const db = new WorkflowDb(path);
  db.assertWorkflowStore();

  let signalUnavailable: string | null = null;
  if (backend instanceof EmbeddedBackend) {
    signalUnavailable =
      'the MCP server runs embedded, so a resume job would land in its own in-process queue, which no Engine consumes; run it with BUNQUEUE_MODE=tcp against the bunqueue server the application Engine connects to';
  } else if (db.holdsQueueTables()) {
    signalUnavailable =
      "the workflow database also holds bunqueue's jobs table, so the Engine runs embedded and its step queue lives inside the application process; call engine.signal() in the application, or connect the Engine to a bunqueue server over TCP with a dataPath of its own";
  }
  return { db, queue: queue || DEFAULT_WORKFLOW_QUEUE, signalUnavailable };
}

/**
 * MCP Tools - Worker Management
 * Register, unregister, heartbeat workers
 */

import { z } from 'zod';
import type { McpServer } from '@modelcontextprotocol/sdk/server/mcp.js';
import type { McpBackend } from '../adapter';
import { queueField } from './schemas';
import { withErrorHandler } from './withErrorHandler';

const REGISTER_WORKER_SCHEMA = {
  name: z.string().describe('Worker name/identifier'),
  queues: z.array(queueField()).min(1).describe('Queues this worker will process'),
};

const UNREGISTER_WORKER_SCHEMA = {
  workerId: z.string().describe('Worker ID to unregister'),
};

const WORKER_HEARTBEAT_SCHEMA = {
  workerId: z.string().describe('Worker ID'),
};

export function registerWorkerMgmtTools(server: McpServer, backend: McpBackend) {
  server.tool(
    'bunqueue_register_worker',
    'Register a new worker to process jobs from specified queues.',
    REGISTER_WORKER_SCHEMA,
    withErrorHandler('bunqueue_register_worker', async ({ name, queues }) => {
      const worker = await backend.registerWorker(name, queues);
      return {
        content: [
          { type: 'text' as const, text: JSON.stringify({ success: true, worker }, null, 2) },
        ],
      };
    })
  );

  server.tool(
    'bunqueue_unregister_worker',
    'Unregister a worker, removing it from the active workers list.',
    UNREGISTER_WORKER_SCHEMA,
    withErrorHandler('bunqueue_unregister_worker', async ({ workerId }) => {
      const success = await backend.unregisterWorker(workerId);
      return { content: [{ type: 'text' as const, text: JSON.stringify({ success, workerId }) }] };
    })
  );

  server.tool(
    'bunqueue_worker_heartbeat',
    'Send a heartbeat to keep a registered worker alive.',
    WORKER_HEARTBEAT_SCHEMA,
    withErrorHandler('bunqueue_worker_heartbeat', async ({ workerId }) => {
      const success = await backend.workerHeartbeat(workerId);
      return { content: [{ type: 'text' as const, text: JSON.stringify({ success, workerId }) }] };
    })
  );
}

/**
 * MCP Tools - HTTP Handler Management
 * Register, unregister, list HTTP handlers that auto-process jobs.
 */

import { z } from 'zod';
import type { McpServer } from '@modelcontextprotocol/sdk/server/mcp.js';
import type { HttpHandler, HttpHandlerRegistry } from '../httpHandler';
import { scrubUrlCredentials } from '../../shared/webhookValidation';
import { queueField } from './schemas';
import { withErrorHandler } from './withErrorHandler';

const REGISTER_HANDLER_SCHEMA = {
  queue: queueField('Queue name to attach the handler to'),
  url: z
    .string()
    .url()
    .refine(
      (value) => {
        try {
          const protocol = new URL(value).protocol;
          return protocol === 'http:' || protocol === 'https:';
        } catch {
          return false;
        }
      },
      { message: 'URL must use http or https protocol' }
    )
    .describe('HTTP/HTTPS endpoint URL to call when a job is processed'),
  method: z.enum(['GET', 'POST', 'PUT', 'DELETE']).describe('HTTP method (GET, POST, PUT, DELETE)'),
  headers: z
    .record(z.string().max(256), z.string().max(4096))
    .refine((record) => Object.keys(record).length <= 32, {
      message: 'At most 32 custom headers are allowed',
    })
    .optional()
    .describe('Custom HTTP headers'),
  body: z
    .unknown()
    .optional()
    .describe('Request body template for POST/PUT (defaults to job data)'),
  timeoutMs: z
    .number()
    .min(1000)
    .max(120000)
    .optional()
    .describe('Request timeout in ms (default: 30000)'),
};

function sanitizeHandlerForOutput(handler: HttpHandler) {
  return {
    url: scrubUrlCredentials(handler.url),
    method: handler.method,
    ...(handler.headers
      ? {
          headers: Object.fromEntries(
            Object.keys(handler.headers).map((name) => [name, '[REDACTED]'])
          ),
        }
      : {}),
    ...(handler.timeoutMs !== undefined ? { timeoutMs: handler.timeoutMs } : {}),
  };
}

const UNREGISTER_HANDLER_SCHEMA = {
  queue: queueField('Queue name to remove the handler from'),
};

const EMPTY_SCHEMA = {};

export function registerHandlerTools(server: McpServer, registry: HttpHandlerRegistry) {
  server.tool(
    'bunqueue_register_handler',
    'Register an HTTP handler on a queue. Spawns a worker that auto-processes jobs by making HTTP requests. Combine with bunqueue_add_cron for recurring tasks.',
    REGISTER_HANDLER_SCHEMA,
    withErrorHandler(
      'bunqueue_register_handler',
      async ({ queue, url, method, headers, body, timeoutMs }) => {
        registry.register(queue, { url, method, headers, body, timeoutMs });
        const safeUrl = scrubUrlCredentials(url);
        return {
          content: [
            {
              type: 'text' as const,
              text: JSON.stringify(
                {
                  success: true,
                  queue,
                  handler: { url: safeUrl, method, timeoutMs: timeoutMs ?? 30000 },
                  message: `Worker started. Jobs in "${queue}" will be processed via ${method} ${safeUrl}`,
                },
                null,
                2
              ),
            },
          ],
        };
      }
    )
  );

  server.tool(
    'bunqueue_unregister_handler',
    'Remove an HTTP handler from a queue and stop its worker.',
    UNREGISTER_HANDLER_SCHEMA,
    withErrorHandler('bunqueue_unregister_handler', async ({ queue }) => {
      const removed = registry.unregister(queue);
      return {
        content: [
          {
            type: 'text' as const,
            text: JSON.stringify({ success: removed, queue }),
          },
        ],
      };
    })
  );

  server.tool(
    'bunqueue_list_handlers',
    'List all active HTTP handlers and their workers.',
    EMPTY_SCHEMA,
    withErrorHandler('bunqueue_list_handlers', async () => {
      const handlers = registry.list().map((entry) => ({
        queue: entry.queue,
        handler: sanitizeHandlerForOutput(entry.handler),
        active: entry.active,
      }));
      return {
        content: [
          {
            type: 'text' as const,
            text: JSON.stringify({ count: handlers.length, handlers }, null, 2),
          },
        ],
      };
    })
  );
}

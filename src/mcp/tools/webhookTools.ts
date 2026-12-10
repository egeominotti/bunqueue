/**
 * MCP Tools - Webhook Management
 */

import { z } from 'zod';
import type { McpServer } from '@modelcontextprotocol/sdk/server/mcp.js';
import type { McpBackend } from '../adapter';
import { queueField } from './schemas';
import { withErrorHandler } from './withErrorHandler';
import { WEBHOOK_EVENTS } from '../../domain/types/webhook';

const ADD_WEBHOOK_SCHEMA = {
  url: z.string().url().describe('Webhook URL to receive POST requests'),
  events: z.array(z.enum(WEBHOOK_EVENTS)).describe('Events to subscribe to'),
  queue: queueField('Limit to a specific queue (omit for all queues)').optional(),
};

const REMOVE_WEBHOOK_SCHEMA = {
  id: z.string().describe('Webhook ID to remove'),
};

const EMPTY_SCHEMA = {};

const SET_WEBHOOK_ENABLED_SCHEMA = {
  id: z.string().describe('Webhook ID'),
  enabled: z.boolean().describe('Whether the webhook should be enabled'),
};

export function registerWebhookTools(server: McpServer, backend: McpBackend) {
  server.tool(
    'bunqueue_add_webhook',
    'Add a webhook to receive notifications for job events.',
    ADD_WEBHOOK_SCHEMA,
    withErrorHandler('bunqueue_add_webhook', async ({ url, events, queue }) => {
      const webhook = await backend.addWebhook(url, events, queue);
      return {
        content: [
          { type: 'text' as const, text: JSON.stringify({ success: true, ...webhook }, null, 2) },
        ],
      };
    })
  );

  server.tool(
    'bunqueue_remove_webhook',
    'Remove a webhook by ID.',
    REMOVE_WEBHOOK_SCHEMA,
    withErrorHandler('bunqueue_remove_webhook', async ({ id }) => {
      const success = await backend.removeWebhook(id);
      return { content: [{ type: 'text' as const, text: JSON.stringify({ success, id }) }] };
    })
  );

  server.tool(
    'bunqueue_list_webhooks',
    'List all registered webhooks.',
    EMPTY_SCHEMA,
    withErrorHandler('bunqueue_list_webhooks', async () => {
      const webhooks = await backend.listWebhooks();
      return {
        content: [
          {
            type: 'text' as const,
            text: JSON.stringify({ count: webhooks.length, webhooks }, null, 2),
          },
        ],
      };
    })
  );

  server.tool(
    'bunqueue_set_webhook_enabled',
    'Enable or disable a webhook without removing it.',
    SET_WEBHOOK_ENABLED_SCHEMA,
    withErrorHandler('bunqueue_set_webhook_enabled', async ({ id, enabled }) => {
      const success = await backend.setWebhookEnabled(id, enabled);
      return {
        content: [{ type: 'text' as const, text: JSON.stringify({ success, id, enabled }) }],
      };
    })
  );
}

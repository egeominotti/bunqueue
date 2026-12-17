import { WEBHOOK_EVENTS } from '../../../domain/types/webhook';
import { validateQueueName } from '../../server/protocol/validation';
import { scrubUrlCredentials } from '../../../shared/webhookValidation';
import type { CloudCommandHandler } from '../types/command';

export const INTEGRATION_COMMANDS: Partial<Record<string, CloudCommandHandler>> = {
  'cron:upsert': async (adapter, command) => {
    await adapter.removeCron(command.name ?? '');
    const cron = await adapter.addCron({
      name: command.name ?? '',
      jobName: 'default',
      queue: command.queue ?? '',
      data: command.data ?? {},
      schedule: command.schedule,
    });
    return { name: cron.name, nextRun: cron.nextRun };
  },
  'cron:delete': async (adapter, command) => ({
    deleted: await adapter.removeCron(command.name ?? ''),
  }),
  'webhook:add': (adapter, command) => {
    if (!Array.isArray(command.events)) {
      throw new Error('events must be an array');
    }
    const invalidEvents = command.events.filter(
      (event) => typeof event !== 'string' || !(WEBHOOK_EVENTS as readonly string[]).includes(event)
    );
    if (invalidEvents.length > 0) {
      throw new Error(`Invalid webhook event(s): ${invalidEvents.join(', ')}`);
    }
    if (command.queue !== undefined && command.queue !== null) {
      const queueError = validateQueueName(command.queue);
      if (queueError) throw new Error(queueError);
    }
    if (
      command.secret !== undefined &&
      command.secret !== null &&
      (typeof command.secret !== 'string' || command.secret.length > 1024)
    ) {
      throw new Error('Webhook secret must be a string of at most 1024 characters');
    }
    const webhook = adapter.manager.webhookManager.add(
      command.url ?? '',
      command.events,
      command.queue ?? undefined,
      command.secret ?? undefined
    );
    return { id: webhook.id, url: scrubUrlCredentials(webhook.url), events: webhook.events };
  },
  'webhook:remove': (adapter, command) => ({
    removed: adapter.manager.webhookManager.remove(command.webhookId ?? ''),
  }),
  'webhook:set-enabled': (adapter, command) => ({
    updated: adapter.manager.webhookManager.setEnabled(
      command.webhookId ?? '',
      command.enabled ?? true
    ),
  }),
  's3:backup': async (_queueManager, _command, context) => {
    if (!context?.triggerBackup) throw new Error('S3 backup not configured');
    return await context.triggerBackup();
  },
};

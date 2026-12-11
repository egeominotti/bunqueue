/** TCP/HTTP handlers for StreamChunk and GetJobStream commands. */

import type {
  GetJobStreamCommand,
  PublishEventCommand,
  StreamChunkCommand,
} from '../../../../domain/types/command';
import { jobId } from '../../../../domain/types/job';
import type { Response } from '../../../../domain/types/response';
import * as response from '../../../../domain/types/response';
import { sanitizeServerError } from '../../errors';
import { validateQueueName } from '../../protocol';
import type { HandlerContext } from '../../types';

export async function handleStreamChunk(
  command: StreamChunkCommand,
  context: HandlerContext,
  requestId?: string
): Promise<Response> {
  if (typeof command.id !== 'string' || command.id.length === 0 || command.id.length > 256) {
    return response.error('Job ID must be a non-empty string', requestId);
  }
  try {
    const receipt = await context.queueManager.streamJobChunkAsync(
      jobId(command.id),
      command.data,
      command.event,
      command.token
    );
    return response.data(receipt, requestId);
  } catch (err) {
    return response.error(sanitizeServerError(err), requestId);
  }
}

export async function handleGetJobStream(
  command: GetJobStreamCommand,
  context: HandlerContext,
  requestId?: string
): Promise<Response> {
  if (typeof command.id !== 'string' || command.id.length === 0 || command.id.length > 256) {
    return response.error('Job ID must be a non-empty string', requestId);
  }
  try {
    const result = await context.queueManager.getJobStreamAsync(
      jobId(command.id),
      command.afterSeq,
      command.limit
    );
    return response.data(result, requestId);
  } catch (err) {
    return response.error(sanitizeServerError(err), requestId);
  }
}

export async function handlePublishEvent(
  command: PublishEventCommand,
  context: HandlerContext,
  requestId?: string
): Promise<Response> {
  const queueError = validateQueueName(command.queue);
  if (queueError) return response.error(queueError, requestId);
  if (
    typeof command.eventName !== 'string' ||
    command.eventName.length === 0 ||
    command.eventName.length > 128
  ) {
    return response.error(
      'eventName must be a non-empty string of at most 128 characters',
      requestId
    );
  }
  if (!command.payload || typeof command.payload !== 'object' || Array.isArray(command.payload)) {
    return response.error('payload must be an object', requestId);
  }
  if (
    command.maxEvents !== undefined &&
    (typeof command.maxEvents !== 'number' ||
      !Number.isFinite(command.maxEvents) ||
      command.maxEvents < 0)
  ) {
    return response.error('maxEvents must be a non-negative finite number', requestId);
  }
  const eventPayload: { eventName: string; [key: string]: unknown } = {
    ...command.payload,
    eventName: command.eventName,
  };
  try {
    const manager = context.queueManager as typeof context.queueManager & {
      publishCustomEventDurable?: (
        queue: string,
        payload: { eventName: string; [key: string]: unknown }
      ) => Promise<void>;
    };
    if (manager.publishCustomEventDurable) {
      await manager.publishCustomEventDurable(command.queue, eventPayload);
    } else {
      manager.publishCustomEvent(command.queue, eventPayload);
    }
    return response.data({ published: true }, requestId);
  } catch (err) {
    return response.error(sanitizeServerError(err), requestId);
  }
}

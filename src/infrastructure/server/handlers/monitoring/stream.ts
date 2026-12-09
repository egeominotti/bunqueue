/** TCP/HTTP handlers for StreamChunk and GetJobStream commands. */

import type { GetJobStreamCommand, StreamChunkCommand } from '../../../../domain/types/command';
import { jobId } from '../../../../domain/types/job';
import type { Response } from '../../../../domain/types/response';
import * as response from '../../../../domain/types/response';
import { sanitizeServerError } from '../../errors';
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

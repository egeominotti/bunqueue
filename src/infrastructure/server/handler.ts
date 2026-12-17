/**
 * Command Handler Router
 * Routes commands to appropriate handlers
 */

import type { Command } from '../../domain/types/command';
import type { Response } from '../../domain/types/response';
import * as resp from '../../domain/types/response';
import { isBlankToken } from '../../config/auth';
import { constantTimeEqual } from '../../shared/hash';
import type { HandlerContext } from './types';
import { sanitizeServerError } from './errors';
import { validateQueueName } from './protocol/validation';

const QUEUE_SCOPED_COMMANDS = new Set<string>([
  'PUSH',
  'PUSHB',
  'PULL',
  'PULLB',
  'Pause',
  'Resume',
  'IsPaused',
  'Drain',
  'Obliterate',
  'Clean',
  'Count',
  'GetJobCounts',
  'GetCountsPerPriority',
  'GetJobs',
  'PromoteJobs',
  'GetQueueLimits',
  'GetDeduplicationJobId',
  'RemoveDeduplicationKey',
  'Dlq',
  'GetDlqStats',
  'RetryDlq',
  'PurgeDlq',
  'RemoveDlqJob',
  'RetryCompleted',
  'RateLimit',
  'RateLimitClear',
  'SetConcurrency',
  'ClearConcurrency',
  'SetStallConfig',
  'GetStallConfig',
  'SetDlqConfig',
  'GetDlqConfig',
  'Cron',
  'TrimEvents',
  'PublishEvent',
  'DashboardQueue',
  'GetGroupsJobsCount',
  'GetGroupJobsCount',
  'GetGroupActiveCount',
  'SetGroupRateLimit',
  'GetGroupRateLimit',
  'RemoveGroupRateLimit',
  'GetGroupRateLimitTtl',
  'SetGroupConcurrency',
  'GetGroupConcurrency',
  'RemoveGroupConcurrency',
  'PauseGroup',
  'ResumeGroup',
  'IsGroupPaused',
  'RateLimitGroup',
  'GetGroups',
  'GetGroupsByStatus',
  'GetGroupsCount',
  'GetGroupsCountByStatus',
  'GetGroupStatus',
  'GetGroupJobs',
  'GetCountsPerPriorityForGroup',
  'DeleteGroup',
  'DeleteGroups',
  'GetGroupMeta',
  'RemoveGroupMeta',
  'RemoveOrphanedJobs',
  'RepairMaxedGroup',
  'RepairStalledKey',
]);
import {
  routeCoreCommand,
  routeQueryCommand,
  routeManagementCommand,
  routeQueueControlCommand,
  routeDlqCommand,
  routeRateLimitCommand,
  routeGroupAdminCommand,
  routeConfigCommand,
  routeCronCommand,
  routeMonitoringCommand,
  routeDashboardCommand,
  routeRelayCommand,
} from './handlerRoutes';

// Re-export types
export type { HandlerContext } from './types';

/**
 * Handle authentication command (TCP and WebSocket). Both sides are compared trimmed,
 * as AUTH_TOKENS and `auth.tokens` are configured: a client reading the same secret
 * file (`"s3cret\n"`) still matches. A blank or non-string presented token, and a blank
 * configured one, never match: an empty token in the set must not authenticate
 * `{ cmd: 'Auth', token: '' }` (config validation already refuses it).
 */
function handleAuth(
  cmd: Extract<Command, { cmd: 'Auth' }>,
  ctx: HandlerContext,
  reqId?: string
): Response {
  const raw: unknown = cmd.token;
  const presented = typeof raw === 'string' ? raw.trim() : '';
  let matched = false;
  if (presented !== '') {
    for (const token of ctx.authTokens) {
      if (!isBlankToken(token) && constantTimeEqual(presented, token.trim())) {
        matched = true;
      }
    }
  }
  if (matched) {
    ctx.authenticated = true;
    return resp.ok(undefined, reqId);
  }
  ctx.queueManager.emitDashboardEvent('auth:failed', { clientId: ctx.clientId });
  return resp.error('Invalid token', reqId);
}

/**
 * Main command handler - routes to specific handlers
 */
export async function handleCommand(cmd: Command, ctx: HandlerContext): Promise<Response> {
  const reqId = typeof cmd.reqId === 'string' && cmd.reqId.length <= 256 ? cmd.reqId : undefined;

  try {
    // Auth command is always allowed
    if (cmd.cmd === 'Auth') {
      return handleAuth(cmd, ctx, reqId);
    }

    // Check authentication if tokens are configured
    if (ctx.authTokens.size > 0 && !ctx.authenticated) {
      return resp.error('Not authenticated', reqId);
    }

    // Enforce queue-name validation centrally across every queue-scoped command.
    if (QUEUE_SCOPED_COMMANDS.has(cmd.cmd)) {
      const queueError = validateQueueName((cmd as { queue?: unknown }).queue as string);
      if (queueError) return resp.error(queueError, reqId);
    } else if (
      'queue' in cmd &&
      cmd.queue !== undefined &&
      (cmd.queue !== null || cmd.cmd !== 'AddWebhook') &&
      typeof cmd.queue !== 'string'
    ) {
      return resp.error('Queue name must be a string', reqId);
    }

    // Route through command groups
    let result: Response | null;

    result = await routeCoreCommand(cmd, ctx, reqId);
    if (result) return result;

    result = await routeQueryCommand(cmd, ctx, reqId);
    if (result) return result;

    result = await routeManagementCommand(cmd, ctx, reqId);
    if (result) return result;

    result = await routeQueueControlCommand(cmd, ctx, reqId);
    if (result) return result;

    result = await routeDlqCommand(cmd, ctx, reqId);
    if (result) return result;

    result = await routeRateLimitCommand(cmd, ctx, reqId);
    if (result) return result;

    result = await routeGroupAdminCommand(cmd, ctx, reqId);
    if (result) return result;

    result = await routeConfigCommand(cmd, ctx, reqId);
    if (result) return result;

    result = await routeCronCommand(cmd, ctx, reqId);
    if (result) return result;

    result = await routeMonitoringCommand(cmd, ctx, reqId);
    if (result) return result;

    result = await routeDashboardCommand(cmd, ctx, reqId);
    if (result) return result;

    result = await routeRelayCommand(cmd, ctx, reqId);
    if (result) return result;

    return resp.error(`Unknown command: ${cmd.cmd}`, reqId);
  } catch (err) {
    return resp.error(sanitizeServerError(err), reqId);
  }
}

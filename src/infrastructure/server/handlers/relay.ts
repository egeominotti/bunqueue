/** TCP/HTTP command handlers for BullMQ v6 native Relay operations. */

import {
  validateInboxMaxLength,
  validateNonNegativeInt,
  validatePositiveInt,
  validateRetainMs,
  validateSafeInt,
} from '../../../domain/relay/topicMatcher';
import type * as RelayCmd from '../../../domain/types/commands/relay';
import {
  DEFAULT_RELAY_MAX_MESSAGE_SIZE,
  type RelayNodeInfo,
  type RelaySubscriptionFilter,
} from '../../../domain/types/relay';
import type { Response } from '../../../domain/types/response';
import * as resp from '../../../domain/types/response';
import { getRelayNodeConnections, relayErrorResponse } from '../tcp/relaySubscriptions';
import type { HandlerContext } from '../types';

function sanitizeNodeInfo(raw: unknown): RelayNodeInfo {
  if (!raw || typeof raw !== 'object' || Array.isArray(raw)) return {};
  const obj = raw as Record<string, unknown>;
  return {
    ...(typeof obj.name === 'string' && { name: obj.name }),
    ...(typeof obj.host === 'string' && { host: obj.host }),
    ...(typeof obj.pid === 'number' && Number.isSafeInteger(obj.pid) && { pid: obj.pid }),
    ...(typeof obj.version === 'string' && { version: obj.version }),
  };
}

function sanitizeFilter(raw: unknown): RelaySubscriptionFilter | undefined {
  if (raw === undefined || raw === null) return undefined;
  if (typeof raw !== 'object' || Array.isArray(raw)) {
    throw new TypeError('filter must be an object with nodeId or pattern');
  }
  const obj = raw as Record<string, unknown>;
  if (typeof obj.nodeId === 'string') return { nodeId: obj.nodeId };
  if (typeof obj.pattern === 'string') return { pattern: obj.pattern };
  throw new TypeError('filter must specify string nodeId or pattern');
}

function validateSlice(start?: number, end?: number): void {
  if (start !== undefined) validateSafeInt(start, 'start');
  if (end !== undefined) validateSafeInt(end, 'end');
}

async function runRelay<T>(reqId: string | undefined, fn: () => Promise<T> | T): Promise<Response> {
  try {
    return resp.data(await fn(), reqId);
  } catch (err) {
    return relayErrorResponse(err, reqId);
  }
}

export function handleRelayRegisterNode(
  cmd: RelayCmd.RelayRegisterNodeCommand,
  ctx: HandlerContext,
  reqId?: string
): Promise<Response> {
  return runRelay(reqId, () => {
    validatePositiveInt(cmd.leaseDurationMs, 'leaseDurationMs');
    validateInboxMaxLength(cmd.inboxMaxLength);
    return ctx.queueManager.relayRegisterNode(
      cmd.namespace,
      cmd.nodeId,
      sanitizeNodeInfo(cmd.info),
      cmd.leaseDurationMs,
      cmd.inboxMaxLength
    );
  });
}

export function handleRelayHeartbeat(
  cmd: RelayCmd.RelayHeartbeatCommand,
  ctx: HandlerContext,
  reqId?: string
): Promise<Response> {
  return runRelay(reqId, () => {
    validatePositiveInt(cmd.leaseDurationMs, 'leaseDurationMs');
    return ctx.queueManager.relayHeartbeatNode(cmd.namespace, cmd.nodeId, cmd.leaseDurationMs);
  });
}

export function handleRelayUnregisterNode(
  cmd: RelayCmd.RelayUnregisterNodeCommand,
  ctx: HandlerContext,
  reqId?: string
): Promise<Response> {
  return runRelay(reqId, async () => ({
    removed: await ctx.queueManager.relayUnregisterNode(cmd.namespace, cmd.nodeId),
  }));
}

export function handleRelaySweepNodes(
  cmd: RelayCmd.RelaySweepNodesCommand,
  ctx: HandlerContext,
  reqId?: string
): Promise<Response> {
  return runRelay(reqId, async () => ({
    swept: await ctx.queueManager.relaySweepExpiredNodes(cmd.namespace),
  }));
}

export function handleRelayAddSubscription(
  cmd: RelayCmd.RelayAddSubscriptionCommand,
  ctx: HandlerContext,
  reqId?: string
): Promise<Response> {
  return runRelay(reqId, async () => ({
    retained: await ctx.queueManager.relaySubscribe(
      cmd.namespace,
      cmd.nodeId,
      cmd.endpointId,
      cmd.pattern
    ),
  }));
}

export function handleRelayRemoveSubscription(
  cmd: RelayCmd.RelayRemoveSubscriptionCommand,
  ctx: HandlerContext,
  reqId?: string
): Promise<Response> {
  return runRelay(reqId, async () => ({
    removed: await ctx.queueManager.relayUnsubscribe(
      cmd.namespace,
      cmd.nodeId,
      cmd.endpointId,
      cmd.pattern
    ),
  }));
}

export function handleRelayPublish(
  cmd: RelayCmd.RelayPublishCommand,
  ctx: HandlerContext,
  reqId?: string
): Promise<Response> {
  return runRelay(reqId, () => {
    const retainMs = validateRetainMs(cmd.retainMs ?? 0);
    const requestedMaxSize = validatePositiveInt(
      cmd.maxSize ?? DEFAULT_RELAY_MAX_MESSAGE_SIZE,
      'maxSize'
    );
    const maxSize = Math.min(requestedMaxSize, DEFAULT_RELAY_MAX_MESSAGE_SIZE);
    return ctx.queueManager.relayPublish(cmd.namespace, cmd.topic, cmd.data, {
      ts: Date.now(),
      retainMs,
      maxSize,
    });
  });
}

export function handleRelayReadInbox(
  cmd: RelayCmd.RelayReadInboxCommand,
  ctx: HandlerContext,
  reqId?: string
): Promise<Response> {
  return runRelay(reqId, async () => {
    if (cmd.afterSeq !== undefined) validateNonNegativeInt(cmd.afterSeq, 'afterSeq');
    if (cmd.limit !== undefined) validatePositiveInt(cmd.limit, 'limit');
    return {
      entries: await ctx.queueManager.relayReadInbox(
        cmd.namespace,
        cmd.nodeId,
        cmd.afterSeq,
        cmd.limit
      ),
    };
  });
}

export function handleRelayAck(
  cmd: RelayCmd.RelayAckCommand,
  ctx: HandlerContext,
  reqId?: string
): Promise<Response> {
  return runRelay(reqId, async () => {
    validateNonNegativeInt(cmd.upToSeq, 'upToSeq');
    return { acked: await ctx.queueManager.relayAckInbox(cmd.namespace, cmd.nodeId, cmd.upToSeq) };
  });
}

export function handleRelayDeleteRetained(
  cmd: RelayCmd.RelayDeleteRetainedCommand,
  ctx: HandlerContext,
  reqId?: string
): Promise<Response> {
  return runRelay(reqId, async () => ({
    deleted: await ctx.queueManager.relayDeleteRetained(cmd.namespace, cmd.topic),
  }));
}

export function handleRelayGetCounts(
  cmd: RelayCmd.RelayGetCountsCommand,
  ctx: HandlerContext,
  reqId?: string
): Promise<Response> {
  return runRelay(reqId, () => ctx.queueManager.relayGetCounts(cmd.namespace));
}

export function handleRelayGetNodes(
  cmd: RelayCmd.RelayGetNodesCommand,
  ctx: HandlerContext,
  reqId?: string
): Promise<Response> {
  return runRelay(reqId, async () => {
    validateSlice(cmd.start, cmd.end);
    return { nodes: await ctx.queueManager.relayGetNodes(cmd.namespace, cmd.start, cmd.end) };
  });
}

export function handleRelayGetSubscriptions(
  cmd: RelayCmd.RelayGetSubscriptionsCommand,
  ctx: HandlerContext,
  reqId?: string
): Promise<Response> {
  return runRelay(reqId, async () => {
    validateSlice(cmd.start, cmd.end);
    return {
      subscriptions: await ctx.queueManager.relayGetSubscriptions(
        cmd.namespace,
        sanitizeFilter(cmd.filter),
        cmd.start,
        cmd.end
      ),
    };
  });
}

export function handleRelayGetPatterns(
  cmd: RelayCmd.RelayGetPatternsCommand,
  ctx: HandlerContext,
  reqId?: string
): Promise<Response> {
  return runRelay(reqId, async () => {
    validateSlice(cmd.start, cmd.end);
    return { patterns: await ctx.queueManager.relayGetPatterns(cmd.namespace, cmd.start, cmd.end) };
  });
}

export function handleRelayGetRetained(
  cmd: RelayCmd.RelayGetRetainedCommand,
  ctx: HandlerContext,
  reqId?: string
): Promise<Response> {
  return runRelay(reqId, async () => {
    validateSlice(cmd.start, cmd.end);
    return { retained: await ctx.queueManager.relayGetRetained(cmd.namespace, cmd.start, cmd.end) };
  });
}

export function handleRelayGetNamespaces(
  _cmd: RelayCmd.RelayGetNamespacesCommand,
  ctx: HandlerContext,
  reqId?: string
): Promise<Response> {
  return runRelay(reqId, async () => ({ namespaces: await ctx.queueManager.relayGetNamespaces() }));
}

export function handleRelayGetNodeConnections(
  cmd: RelayCmd.RelayGetNodeConnectionsCommand,
  ctx: HandlerContext,
  reqId?: string
): Promise<Response> {
  return runRelay(reqId, () => ({
    connections: getRelayNodeConnections(ctx.queueManager, cmd.namespace, cmd.nodeId),
  }));
}

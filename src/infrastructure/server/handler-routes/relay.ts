import type { Command } from '../../../domain/types/command';
import type { Response } from '../../../domain/types/response';
import * as relay from '../handlers/relay';
import type { HandlerContext } from '../types';

export function routeRelayCommand(
  command: Command,
  context: HandlerContext,
  requestId?: string
): Response | Promise<Response> | null {
  switch (command.cmd) {
    case 'RelayRegisterNode':
      return relay.handleRelayRegisterNode(command, context, requestId);
    case 'RelayHeartbeat':
      return relay.handleRelayHeartbeat(command, context, requestId);
    case 'RelayUnregisterNode':
      return relay.handleRelayUnregisterNode(command, context, requestId);
    case 'RelaySweepNodes':
      return relay.handleRelaySweepNodes(command, context, requestId);
    case 'RelayAddSubscription':
      return relay.handleRelayAddSubscription(command, context, requestId);
    case 'RelayRemoveSubscription':
      return relay.handleRelayRemoveSubscription(command, context, requestId);
    case 'RelayPublish':
      return relay.handleRelayPublish(command, context, requestId);
    case 'RelayReadInbox':
      return relay.handleRelayReadInbox(command, context, requestId);
    case 'RelayAck':
      return relay.handleRelayAck(command, context, requestId);
    case 'RelayDeleteRetained':
      return relay.handleRelayDeleteRetained(command, context, requestId);
    case 'RelayGetCounts':
      return relay.handleRelayGetCounts(command, context, requestId);
    case 'RelayGetNodes':
      return relay.handleRelayGetNodes(command, context, requestId);
    case 'RelayGetSubscriptions':
      return relay.handleRelayGetSubscriptions(command, context, requestId);
    case 'RelayGetPatterns':
      return relay.handleRelayGetPatterns(command, context, requestId);
    case 'RelayGetRetained':
      return relay.handleRelayGetRetained(command, context, requestId);
    case 'RelayGetNamespaces':
      return relay.handleRelayGetNamespaces(command, context, requestId);
    case 'RelayGetNodeConnections':
      return relay.handleRelayGetNodeConnections(command, context, requestId);
    default:
      return null;
  }
}

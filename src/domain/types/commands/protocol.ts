import type { BaseCommand } from './base';
import type { ProtocolCapability } from '../protocol';

export interface AuthCommand extends BaseCommand {
  readonly cmd: 'Auth';
  readonly token: string;
}
export interface HelloCommand extends BaseCommand {
  readonly cmd: 'Hello';
  readonly protocolVersion: number;
  readonly capabilities?: ProtocolCapability[];
}

/** Subscribe this TCP connection to one queue's lifecycle event stream. */
export interface SubscribeEventsCommand extends BaseCommand {
  readonly cmd: 'SubscribeEvents';
  readonly queue: string;
  /** Only these event types (1..32 names of 1..64 characters); absent or null receives every type. */
  readonly eventTypes?: readonly string[] | null;
  /** Optional cursor (`"0-0"`, `"$"`, or `"<ts>-<seq>"`) to replay missed queue events first. */
  readonly lastEventId?: string;
}

/** Remove the lifecycle event subscription owned by this TCP connection. */
export interface UnsubscribeEventsCommand extends BaseCommand {
  readonly cmd: 'UnsubscribeEvents';
}

/** Subscribe this TCP connection to incremental chunks of one job. */
export interface SubscribeJobStreamCommand extends BaseCommand {
  readonly cmd: 'SubscribeJobStream';
  readonly id: string;
  readonly afterSeq?: number;
}

/** Remove one or all job stream subscriptions owned by this TCP connection. */
export interface UnsubscribeJobStreamCommand extends BaseCommand {
  readonly cmd: 'UnsubscribeJobStream';
  readonly id?: string;
}

/** Subscribe this TCP connection to live inbox deliveries for a Relay node. */
export interface RelaySubscribeCommand extends BaseCommand {
  readonly cmd: 'RelaySubscribe';
  readonly namespace: string;
  readonly nodeId: string;
  readonly afterSeq?: number;
  readonly lagThreshold?: number;
}

/** Detach one or all live Relay inbox subscriptions owned by this TCP connection. */
export interface RelayUnsubscribeCommand extends BaseCommand {
  readonly cmd: 'RelayUnsubscribe';
  readonly namespace?: string;
  readonly nodeId?: string;
}

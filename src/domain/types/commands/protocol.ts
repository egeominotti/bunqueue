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

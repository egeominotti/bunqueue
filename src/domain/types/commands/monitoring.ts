import type { BaseCommand } from './base';

export interface AddLogCommand extends BaseCommand {
  readonly cmd: 'AddLog';
  readonly id: string;
  readonly message: string;
  readonly level?: 'info' | 'warn' | 'error';
  readonly keepLogs?: number;
}
export interface GetLogsCommand extends BaseCommand {
  readonly cmd: 'GetLogs';
  readonly id: string;
  readonly start?: number;
  readonly end?: number;
  readonly asc?: boolean;
}
export interface StreamChunkCommand extends BaseCommand {
  readonly cmd: 'StreamChunk';
  readonly id: string;
  readonly data: unknown;
  readonly event?: string;
  readonly token?: string;
}
export interface GetJobStreamCommand extends BaseCommand {
  readonly cmd: 'GetJobStream';
  readonly id: string;
  readonly afterSeq?: number;
  readonly limit?: number;
}
export interface AddWebhookCommand extends BaseCommand {
  readonly cmd: 'AddWebhook';
  readonly url: string;
  readonly events: string[];
  readonly queue?: string;
  readonly secret?: string;
}
export interface RemoveWebhookCommand extends BaseCommand {
  readonly cmd: 'RemoveWebhook';
  readonly webhookId: string;
}
export interface ListWebhooksCommand extends BaseCommand {
  readonly cmd: 'ListWebhooks';
}
export interface StatsCommand extends BaseCommand {
  readonly cmd: 'Stats';
}
export interface MetricsCommand extends BaseCommand {
  readonly cmd: 'Metrics';
  /** Omitted fields retain the legacy broker-wide metrics response. */
  readonly queue?: string;
  readonly type?: 'completed' | 'failed';
  readonly start?: number;
  readonly end?: number;
}
export interface TrimEventsCommand extends BaseCommand {
  readonly cmd: 'TrimEvents';
  readonly queue: string;
  readonly maxLength: number;
}
export interface PublishEventCommand extends BaseCommand {
  readonly cmd: 'PublishEvent';
  readonly queue: string;
  readonly eventName: string;
  readonly payload: Record<string, unknown>;
  readonly maxEvents?: number;
}
export interface PrometheusCommand extends BaseCommand {
  readonly cmd: 'Prometheus';
}
export interface StorageStatusCommand extends BaseCommand {
  readonly cmd: 'StorageStatus';
}

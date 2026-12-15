import type { Telemetry } from '../telemetry';
import type { ClientTlsOptions } from '../tcp/types';
import type { RepeatStrategy } from '../queue/schedulerTypes';
import type { JobOptions } from './options';

export type { ClientTlsOptions } from '../tcp/types';

export interface ConnectionOptions {
  host?: string;
  port?: number;
  socketPath?: string;
  tls?: boolean | ClientTlsOptions;
  token?: string;
  poolSize?: number;
  connectTimeout?: number;
  autoReconnect?: boolean;
  maxReconnectAttempts?: number;
  reconnectDelay?: number;
  maxReconnectDelay?: number;
  pingInterval?: number;
  maxPingFailures?: number;
  commandTimeout?: number;
  maxCommandTimeouts?: number;
  pipelining?: boolean;
  maxInFlight?: number;
}

export interface AutoBatchOptions {
  enabled?: boolean;
  maxSize?: number;
  maxDelayMs?: number;
}

export interface QueueStreamOptions {
  events?: {
    maxLen?: number;
  };
}

export interface QueueSettings {
  repeatStrategy?: RepeatStrategy;
}

export interface QueueOptions {
  defaultJobOptions?: JobOptions;
  connection?: ConnectionOptions;
  embedded?: boolean;
  /** Must match the process-wide embedded manager when one is already active. */
  dataPath?: string;
  autoBatch?: AutoBatchOptions;
  /** BullMQ-compatible queue prefix (alias of `prefixKey`). */
  prefix?: string;
  prefixKey?: string;
  /** Optional pluggable OpenTelemetry-compatible telemetry adapter. */
  telemetry?: Telemetry;
  /** Optional stream retention limits (BullMQ v6 compatibility). */
  streams?: QueueStreamOptions;
  /** Skip updating queue metadata on construction (BullMQ v6 compatibility). */
  skipMetasUpdate?: boolean;
  /** Advanced queue settings such as a custom `repeatStrategy` (BullMQ v6). */
  settings?: QueueSettings;
}

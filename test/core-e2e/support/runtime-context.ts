import type {
  AsyncFifoQueue,
  Bunqueue,
  ConcurrencyPool,
  FlowProducer,
  Forwarder,
  GroupStatus,
  Job,
  JobScheduler,
  LockManager,
  Queue,
  QueueEvents,
  QueueEventsProducer,
  QueueGroup,
  Relay,
  RelayError,
  RelayErrorCode,
  SandboxedWorker,
  SpanKind,
  TcpConnectionPool,
  Worker,
  closeAllSharedPools,
  isJobScheduler,
  shutdownManager,
} from '../../../src/client';
import type { QueueManager } from '../../../src/application/queueManager';
import type { SharedManagerTimers } from '../../../src/client/manager';
import type { Engine } from '../../../src/client/workflow';

export interface ClientModule {
  AsyncFifoQueue: typeof AsyncFifoQueue;
  Queue: typeof Queue;
  Worker: typeof Worker;
  ConcurrencyPool: typeof ConcurrencyPool;
  GroupStatus: typeof GroupStatus;
  Job: typeof Job;
  JobScheduler: typeof JobScheduler;
  LockManager: typeof LockManager;
  FlowProducer: typeof FlowProducer;
  Bunqueue: typeof Bunqueue;
  QueueEvents: typeof QueueEvents;
  QueueEventsProducer: typeof QueueEventsProducer;
  QueueGroup: typeof QueueGroup;
  Relay: typeof Relay;
  RelayError: typeof RelayError;
  RelayErrorCode: typeof RelayErrorCode;
  SandboxedWorker: typeof SandboxedWorker;
  SpanKind: typeof SpanKind;
  Forwarder: typeof Forwarder;
  TcpConnectionPool: typeof TcpConnectionPool;
  closeAllSharedPools: typeof closeAllSharedPools;
  isJobScheduler: typeof isJobScheduler;
  shutdownManager: typeof shutdownManager;
}

export interface SecondaryBrokerHandle {
  connection: { host: string; port: number; poolSize: number };
  stop(): Promise<void>;
}

export interface ExternalBrokerHandle {
  connection: { host: string; port: number; poolSize: number };
  dataDir: string;
  restart(): Promise<void>;
  startSecondary(): Promise<SecondaryBrokerHandle>;
  close(): Promise<void>;
}

export interface ExternalBrokerProvider {
  start(prefix: string, timers?: SharedManagerTimers): Promise<ExternalBrokerHandle>;
}

export interface CoreE2eRuntimeContext {
  client?: ClientModule;
  externalBroker?: ExternalBrokerProvider;
  sandboxProcessorPath?: string;
}

export interface InProcessTcpBrokerHandle {
  readonly connection: { host: string; port: number; poolSize: number };
  readonly manager: QueueManager;
  restart(timers?: SharedManagerTimers): Promise<void>;
  close(): Promise<void>;
}

export interface InProcessEngineOptions {
  queueName: string;
  embedded: boolean;
  dataPath: string;
  connection?: { host: string; port: number; poolSize: number };
  concurrency: number;
}

export interface InProcessCoreE2eDefaults {
  client: ClientModule;
  initEmbeddedManager(dataPath: string, timers?: SharedManagerTimers): QueueManager;
  getEmbeddedManager(dataPath: string): QueueManager;
  startTcpBroker(dataPath: string, timers?: SharedManagerTimers): InProcessTcpBrokerHandle;
  startSecondaryBroker(dataDir: string, sequence: number): Promise<SecondaryBrokerHandle>;
  createEngine(options: InProcessEngineOptions): Engine;
}

let activeContext: CoreE2eRuntimeContext | null = null;
let inProcessDefaults: InProcessCoreE2eDefaults | null = null;

export function setCoreE2eRuntimeContext(ctx: CoreE2eRuntimeContext | null): void {
  activeContext = ctx ? { ...ctx } : null;
}

export function getCoreE2eRuntimeContext(): CoreE2eRuntimeContext | null {
  return activeContext;
}

export function registerInProcessDefaults(defaults: InProcessCoreE2eDefaults): void {
  inProcessDefaults = defaults;
}

export function getInProcessDefaults(): InProcessCoreE2eDefaults | null {
  return inProcessDefaults;
}

export async function loadInProcessDefaults(): Promise<InProcessCoreE2eDefaults> {
  if (inProcessDefaults) return inProcessDefaults;
  // Non-literal specifier keeps Node/ESM bundlers from tracing Bun-only server modules.
  const specifier = ['./in-process', 'broker'].join('-');
  const mod = (await import(specifier)) as { registerInProcessCoreE2eDefaults(): void };
  mod.registerInProcessCoreE2eDefaults();
  if (!inProcessDefaults) throw new Error('In-process core E2E defaults failed to register');
  return inProcessDefaults;
}

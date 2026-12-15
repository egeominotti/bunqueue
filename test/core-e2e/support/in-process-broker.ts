import { join } from 'node:path';
import {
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
import { QueueManager } from '../../../src/application/queueManager';
import { getSharedManager, type SharedManagerTimers } from '../../../src/client/manager';
import { Engine } from '../../../src/client/workflow';
import { createTcpServer, type TcpServer } from '../../../src/infrastructure/server/tcp';
import {
  registerInProcessDefaults,
  type ClientModule,
  type InProcessEngineOptions,
  type InProcessTcpBrokerHandle,
  type SecondaryBrokerHandle,
} from './runtime-context';
import { sleep } from './tracker';

const IN_PROCESS_CLIENT: ClientModule = {
  AsyncFifoQueue,
  Queue,
  Worker,
  ConcurrencyPool,
  GroupStatus,
  Job,
  JobScheduler,
  LockManager,
  FlowProducer,
  Bunqueue,
  QueueEvents,
  QueueEventsProducer,
  QueueGroup,
  Relay,
  RelayError,
  RelayErrorCode,
  SandboxedWorker,
  SpanKind,
  Forwarder,
  TcpConnectionPool,
  closeAllSharedPools,
  isJobScheduler,
  shutdownManager,
};

function startInProcessTcpBroker(
  dataPath: string,
  timers?: SharedManagerTimers
): InProcessTcpBrokerHandle {
  let manager = new QueueManager({ dataPath, ...timers });
  let server: TcpServer | null = createTcpServer(manager, { hostname: '127.0.0.1', port: 0 });
  let port = server.server.port;

  return {
    get connection() {
      return { host: '127.0.0.1', port, poolSize: 1 };
    },
    get manager() {
      return manager;
    },
    async restart(restartTimers?: SharedManagerTimers): Promise<void> {
      const previousPort = port;
      server?.stop();
      server = null;
      manager.shutdown();
      await sleep(20);
      manager = new QueueManager({ dataPath, ...restartTimers });
      server = createTcpServer(manager, { hostname: '127.0.0.1', port: previousPort });
      port = server.server.port;
    },
    async close(): Promise<void> {
      server?.stop();
      server = null;
      manager.shutdown();
    },
  };
}

async function startInProcessSecondaryBroker(
  dataDir: string,
  sequence: number
): Promise<SecondaryBrokerHandle> {
  const remoteManager = new QueueManager({ dataPath: join(dataDir, `remote-${sequence}.db`) });
  const remoteServer = createTcpServer(remoteManager, { hostname: '127.0.0.1', port: 0 });
  let stopped = false;

  return {
    connection: { host: '127.0.0.1', port: remoteServer.server.port, poolSize: 1 },
    async stop(): Promise<void> {
      if (stopped) return;
      stopped = true;
      remoteServer.stop();
      remoteManager.shutdown();
    },
  };
}

export function registerInProcessCoreE2eDefaults(): void {
  registerInProcessDefaults({
    client: IN_PROCESS_CLIENT,
    initEmbeddedManager: (dataPath, timers) => getSharedManager(dataPath, timers),
    getEmbeddedManager: (dataPath) => getSharedManager(dataPath),
    startTcpBroker: startInProcessTcpBroker,
    startSecondaryBroker: startInProcessSecondaryBroker,
    createEngine: (options: InProcessEngineOptions) => new Engine(options),
  });
}

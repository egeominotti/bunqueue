import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { fileURLToPath } from 'node:url';
import type {
  FlowProducer,
  Job,
  Queue,
  QueueOptions,
  Worker,
  WorkerOptions,
} from '../../../src/client';
import type { QueueManager } from '../../../src/application/queueManager';
import type { SharedManagerTimers } from '../../../src/client/manager';
import type { Engine } from '../../../src/client/workflow';
import {
  getCoreE2eRuntimeContext,
  getInProcessDefaults,
  loadInProcessDefaults,
  type ClientModule,
  type ExternalBrokerHandle,
  type ExternalBrokerProvider,
  type InProcessCoreE2eDefaults,
  type InProcessTcpBrokerHandle,
  type SecondaryBrokerHandle,
} from './runtime-context';

export type CoreE2eMode = 'embedded' | 'tcp';
type Cleanup = () => void | Promise<void>;
type TcpEndpoint = { host: string; port: number; poolSize: number };

interface HarnessState {
  prefix: string;
  timers: SharedManagerTimers | undefined;
  ownsDataDir: boolean;
  tcpConnection: TcpEndpoint | null;
  externalBroker: ExternalBrokerHandle | null;
  externalBrokerProvider: ExternalBrokerProvider | null;
  inProcessTcp: InProcessTcpBrokerHandle | null;
  inProcessDefaults: InProcessCoreE2eDefaults | null;
  sandboxProcessorPath: string | undefined;
}

export class CoreE2eHarness {
  readonly client: ClientModule;
  readonly dataDir: string;
  readonly dataPath: string;
  readonly mode: CoreE2eMode;
  private readonly cleanups: Cleanup[] = [];
  private readonly state: HarnessState;
  private sequence = 0;
  private secondarySequence = 0;

  private constructor(
    mode: CoreE2eMode,
    client: ClientModule,
    dataDir: string,
    state: HarnessState
  ) {
    this.mode = mode;
    this.client = client;
    this.dataDir = dataDir;
    this.dataPath = join(dataDir, 'queue.db');
    this.state = state;
  }

  /**
   * `timers` shortens the broker's stall sweep or DLQ maintenance period, in both modes
   * (embedded: the shared manager is created with them; TCP: the server's QueueManager).
   */
  static async start(
    mode: CoreE2eMode,
    prefix: string,
    timers?: SharedManagerTimers
  ): Promise<CoreE2eHarness> {
    const ctx = getCoreE2eRuntimeContext();
    const needsDefaults =
      !ctx?.client ||
      (mode === 'tcp' && !ctx?.externalBroker) ||
      (mode === 'embedded' && !ctx?.client && Boolean(timers));
    const defaults = needsDefaults ? await loadInProcessDefaults() : null;
    const client = ctx?.client ?? defaults!.client;
    client.shutdownManager();
    client.closeAllSharedPools();

    const useExternal = mode === 'tcp' && Boolean(ctx?.externalBroker);
    const external = useExternal ? await ctx!.externalBroker!.start(prefix, timers) : null;
    const dataDir = external
      ? external.dataDir
      : mkdtempSync(join(tmpdir(), `bunqueue-core-e2e-${prefix}-${mode}-`));
    const dataPath = join(dataDir, 'queue.db');
    const inProcessTcp =
      mode === 'tcp' && !external ? defaults!.startTcpBroker(dataPath, timers) : null;
    if (mode === 'embedded' && timers && !ctx?.client) {
      defaults!.initEmbeddedManager(dataPath, timers);
    }
    const tcpConnection = external
      ? { ...external.connection }
      : inProcessTcp
        ? { ...inProcessTcp.connection }
        : null;

    return new CoreE2eHarness(mode, client, dataDir, {
      prefix,
      timers,
      ownsDataDir: !external,
      tcpConnection,
      externalBroker: external,
      externalBrokerProvider: ctx?.externalBroker ?? null,
      inProcessTcp,
      inProcessDefaults: defaults,
      sandboxProcessorPath: ctx?.sandboxProcessorPath,
    });
  }

  unique(label: string): string {
    this.sequence++;
    return `core-e2e-${label}-${this.mode}-${this.sequence}-${crypto.randomUUID()}`;
  }

  queueOptions(extra: QueueOptions = {}): QueueOptions {
    if (this.mode === 'embedded') {
      return { ...extra, embedded: true, dataPath: this.dataPath };
    }
    return {
      ...extra,
      embedded: false,
      connection: { ...this.connection(), ...extra.connection },
      autoBatch: extra.autoBatch ?? { enabled: false },
    };
  }

  workerOptions(extra: WorkerOptions = {}): WorkerOptions {
    if (this.mode === 'embedded') {
      return { ...extra, embedded: true, dataPath: this.dataPath };
    }
    return {
      ...extra,
      embedded: false,
      connection: { ...this.connection(), ...extra.connection },
    };
  }

  queue<T = unknown, R = unknown, N extends string = string>(
    label: string,
    options: QueueOptions = {}
  ): Queue<T, R, N> {
    const queue = new this.client.Queue<T, R, N>(this.unique(label), this.queueOptions(options));
    this.cleanups.push(() => queue.disconnect());
    return queue;
  }

  worker<T = unknown, R = unknown, N extends string = string>(
    queueName: string,
    processor: (job: Job<T, unknown, N>) => R | Promise<R>,
    options: WorkerOptions = {}
  ): Worker<T, R, N> {
    const worker = new this.client.Worker<T, R, N>(
      queueName,
      processor,
      this.workerOptions(options)
    );
    this.cleanups.push(async () => {
      let timer: ReturnType<typeof setTimeout> | undefined;
      try {
        await Promise.race([
          worker.close(false),
          new Promise<void>((resolve) => {
            timer = setTimeout(() => {
              void worker.close(true).then(resolve, resolve);
            }, 50);
          }),
        ]);
      } finally {
        if (timer !== undefined) clearTimeout(timer);
      }
    });
    return worker;
  }

  flow(): FlowProducer {
    const flow = new this.client.FlowProducer(
      this.mode === 'embedded'
        ? { embedded: true, dataPath: this.dataPath }
        : { embedded: false, connection: this.connection() }
    );
    this.cleanups.push(() => flow.close());
    return flow;
  }

  engine(queueLabel: string): Engine {
    const defaults = this.state.inProcessDefaults ?? getInProcessDefaults();
    if (!defaults) {
      throw new Error('Workflow Engine is only available with in-process Bun defaults');
    }
    const engine = defaults.createEngine({
      queueName: this.unique(queueLabel),
      embedded: this.mode === 'embedded',
      dataPath: join(this.dataDir, `${queueLabel}.db`),
      connection: this.mode === 'tcp' ? this.connection() : undefined,
      concurrency: 2,
    });
    this.cleanups.push(() => engine.close(true));
    return engine;
  }

  connection(): TcpEndpoint {
    if (this.mode !== 'tcp' || this.state.tcpConnection === null) {
      throw new Error('TCP connection requested from an embedded harness');
    }
    return { ...this.state.tcpConnection };
  }

  sandboxProcessorPath(): string {
    return (
      this.state.sandboxProcessorPath ??
      fileURLToPath(new URL('../fixtures/sandbox-processor.mjs', import.meta.url))
    );
  }

  async startSecondaryBroker(): Promise<SecondaryBrokerHandle> {
    let raw: SecondaryBrokerHandle;
    if (this.state.externalBroker) {
      raw = await this.state.externalBroker.startSecondary();
    } else if (this.state.externalBrokerProvider) {
      const secondary = await this.state.externalBrokerProvider.start(
        `${this.state.prefix}-secondary`
      );
      raw = { connection: { ...secondary.connection }, stop: () => secondary.close() };
    } else {
      const defaults = this.state.inProcessDefaults ?? (await loadInProcessDefaults());
      raw = await defaults.startSecondaryBroker(this.dataDir, ++this.secondarySequence);
    }
    let stopped = false;
    const handle: SecondaryBrokerHandle = {
      connection: { ...raw.connection },
      stop: async () => {
        if (stopped) return;
        stopped = true;
        await raw.stop();
      },
    };
    this.cleanups.push(() => handle.stop());
    return handle;
  }

  brokerManager(): QueueManager {
    if (this.state.inProcessTcp) return this.state.inProcessTcp.manager;
    const defaults = this.state.inProcessDefaults ?? getInProcessDefaults();
    if (!defaults) {
      throw new Error('brokerManager() is only available with in-process Bun defaults');
    }
    return defaults.getEmbeddedManager(this.dataPath);
  }

  /** Restart the broker over the same SQLite file and TCP endpoint. */
  async restartBroker(): Promise<void> {
    this.client.closeAllSharedPools();
    this.client.shutdownManager();
    if (this.state.externalBroker) {
      await this.state.externalBroker.restart();
      this.state.tcpConnection = { ...this.state.externalBroker.connection };
    } else if (this.state.inProcessTcp) {
      await this.state.inProcessTcp.restart(this.state.timers);
      this.state.tcpConnection = { ...this.state.inProcessTcp.connection };
    } else if (this.mode === 'embedded' && this.state.timers) {
      const defaults = this.state.inProcessDefaults ?? getInProcessDefaults();
      if (defaults) defaults.initEmbeddedManager(this.dataPath, this.state.timers);
    }
  }

  addCleanup(cleanup: Cleanup): void {
    this.cleanups.push(cleanup);
  }

  async close(): Promise<void> {
    const errors: unknown[] = [];
    for (const cleanup of this.cleanups.reverse()) {
      try {
        await cleanup();
      } catch (error) {
        errors.push(error);
      }
    }
    this.client.closeAllSharedPools();
    try {
      if (this.state.externalBroker) await this.state.externalBroker.close();
      if (this.state.inProcessTcp) await this.state.inProcessTcp.close();
    } catch (error) {
      errors.push(error);
    }
    this.client.closeAllSharedPools();
    this.client.shutdownManager();
    if (this.state.ownsDataDir) rmSync(this.dataDir, { recursive: true, force: true });
    if (errors.length > 0) throw new AggregateError(errors, 'core E2E cleanup failed');
  }
}

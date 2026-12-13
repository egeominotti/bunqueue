import { spawn, type ChildProcess } from 'node:child_process';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { dirname, join, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';
import {
  allocateFreePort,
  baseProcessEnv,
  buildBrokerEnv,
  readFirstStdoutLine,
  stopChildProcess,
  stripBrackets,
  trackChildExit,
  waitForTcpBrokerReady,
  type BrokerStartOpts,
  type RunningBroker,
} from './broker-proc-helpers';
import {
  type EphemeralCerts,
  generateEphemeralCerts,
  type MtlsProxyHandle,
  startMtlsProxyServer,
} from './tls-certs';

export type { BrokerStartOpts, EphemeralCerts, MtlsProxyHandle, RunningBroker };

export class BrokerProcessManager {
  readonly repoRoot: string;
  private readonly bunBin: string;
  private readonly activeBrokers = new Set<RunningBroker>();
  private readonly activeProxies = new Set<MtlsProxyHandle>();
  private readonly tempDirs = new Set<string>();
  private readonly certsList = new Set<EphemeralCerts>();

  constructor(repoRoot?: string) {
    const defaultRoot = resolve(dirname(fileURLToPath(import.meta.url)), '../..');
    this.repoRoot = resolve(repoRoot ?? process.env.BUNQUEUE_REPO_ROOT ?? defaultRoot);
    this.bunBin = process.env.BUN_BIN ?? 'bun';
  }

  private removeTempDir(dir: string): void {
    this.tempDirs.delete(dir);
    rmSync(dir, { recursive: true, force: true });
  }

  private spawnTracked(
    args: string[],
    env: Record<string, string>,
    stdio: ['ignore' | 'pipe', 'pipe', 'pipe'],
    cleanupDir?: string
  ): { child: ChildProcess; exitTracker: ReturnType<typeof trackChildExit> } {
    try {
      const child = spawn(this.bunBin, args, { cwd: this.repoRoot, env, stdio });
      return { child, exitTracker: trackChildExit(child) };
    } catch (error) {
      if (cleanupDir) this.removeTempDir(cleanupDir);
      throw error;
    }
  }

  async startBroker(opts: BrokerStartOpts = {}): Promise<RunningBroker> {
    const bareHost = stripBrackets(opts.host ?? '127.0.0.1');
    const port = opts.port ?? (await allocateFreePort(bareHost));
    const ownsDir = !opts.dataPath;
    const dataDir = opts.dataPath
      ? dirname(resolve(opts.dataPath))
      : mkdtempSync(join(tmpdir(), 'bq-cert-broker-'));
    if (ownsDir) this.tempDirs.add(dataDir);
    const dataPath = opts.dataPath ? resolve(opts.dataPath) : join(dataDir, 'broker.db');
    const usesTls = Boolean(opts.tlsCertFile && opts.tlsKeyFile);

    const env = buildBrokerEnv({
      host: bareHost,
      port,
      dataPath,
      pgUrl: opts.postgresUrl ?? opts.databaseUrl,
      postgresNamespace: opts.postgresNamespace,
      authTokens: opts.authTokens,
      tlsCertFile: opts.tlsCertFile,
      tlsKeyFile: opts.tlsKeyFile,
      extraEnv: opts.env,
    });

    const { child, exitTracker } = this.spawnTracked(
      ['src/main.ts'],
      env,
      ['ignore', 'pipe', 'pipe'],
      ownsDir ? dataDir : undefined
    );
    let logBuffer = '';
    const appendLog = (chunk: Buffer | string) => {
      logBuffer += chunk.toString();
    };
    child.stdout?.on('data', appendLog);
    child.stderr?.on('data', appendLog);

    let stopped = false;
    const handle: RunningBroker = {
      host: bareHost,
      port,
      dataPath,
      dataDir,
      usesTls,
      logs: () => logBuffer,
      stop: async (stopOpts) => {
        if (stopped) return;
        stopped = true;
        this.activeBrokers.delete(handle);
        try {
          await stopChildProcess(child, exitTracker, stopOpts?.signal ?? 'SIGTERM');
        } finally {
          if (ownsDir && !stopOpts?.keepDataDir) this.removeTempDir(dataDir);
        }
      },
    };
    this.activeBrokers.add(handle);

    try {
      await waitForTcpBrokerReady(
        bareHost,
        port,
        exitTracker,
        this.bunBin,
        () => logBuffer,
        opts.startupTimeoutMs ?? 30_000
      );
      return handle;
    } catch (error) {
      await handle.stop();
      throw error;
    }
  }

  async startMtlsProxy(targetPort: number, certs: EphemeralCerts): Promise<MtlsProxyHandle> {
    const proxy = await startMtlsProxyServer(targetPort, certs);
    this.activeProxies.add(proxy);
    return {
      port: proxy.port,
      close: async () => {
        this.activeProxies.delete(proxy);
        await proxy.close();
      },
    };
  }

  async startStallSweepBroker(stallCheckMs = 100): Promise<RunningBroker> {
    const dataDir = mkdtempSync(join(tmpdir(), 'bq-cert-stall-'));
    this.tempDirs.add(dataDir);
    const dataPath = join(dataDir, 'stall.db');
    const fixture = join(this.repoRoot, 'test', 'fixtures', 'stall-sweep-broker.ts');
    const { child, exitTracker } = this.spawnTracked(
      ['run', fixture, dataPath, String(stallCheckMs)],
      { ...baseProcessEnv(), BUNQUEUE_EMBEDDED: '', LOG_LEVEL: 'error' },
      ['pipe', 'pipe', 'pipe'],
      dataDir
    );
    let logBuffer = '';
    child.stderr?.on('data', (chunk: Buffer | string) => {
      logBuffer += chunk.toString();
    });

    let stopped = false;
    const stopProc = async (stopOpts?: { keepDataDir?: boolean; signal?: NodeJS.Signals }) => {
      if (stopped) return;
      stopped = true;
      try {
        try {
          child.stdin?.end();
        } catch {
          // Ignore closed stdin.
        }
        await stopChildProcess(child, exitTracker, stopOpts?.signal ?? 'SIGTERM');
      } finally {
        if (!stopOpts?.keepDataDir) this.removeTempDir(dataDir);
      }
    };

    try {
      const line = await readFirstStdoutLine(child, exitTracker, () => logBuffer, 15_000);
      const parsed = JSON.parse(line) as { port?: unknown };
      if (typeof parsed.port !== 'number' || parsed.port <= 0) {
        throw new Error(`Invalid stall-sweep broker port payload: ${line}`);
      }
      const handle: RunningBroker = {
        host: '127.0.0.1',
        port: parsed.port,
        dataPath,
        dataDir,
        usesTls: false,
        logs: () => logBuffer,
        stop: async (stopOpts) => {
          this.activeBrokers.delete(handle);
          await stopProc(stopOpts);
        },
      };
      this.activeBrokers.add(handle);
      return handle;
    } catch (error) {
      await stopProc();
      throw error;
    }
  }

  async generateCerts(): Promise<EphemeralCerts> {
    const certs = generateEphemeralCerts();
    this.certsList.add(certs);
    return certs;
  }

  async closeAll(): Promise<void> {
    const errors: unknown[] = [];
    const safely = async (fn: () => void | Promise<void>) => {
      try {
        await fn();
      } catch (err) {
        errors.push(err);
      }
    };
    for (const proxy of [...this.activeProxies]) await safely(() => proxy.close());
    for (const broker of [...this.activeBrokers]) await safely(() => broker.stop());
    for (const certs of [...this.certsList]) {
      await safely(() => {
        this.certsList.delete(certs);
        certs.cleanup();
      });
    }
    for (const dir of [...this.tempDirs]) {
      await safely(() => this.removeTempDir(dir));
    }
    if (errors.length > 0) {
      throw new AggregateError(
        errors,
        `BrokerProcessManager.closeAll() encountered ${errors.length} cleanup error(s)`
      );
    }
  }
}

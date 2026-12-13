import type { ChildProcess } from 'node:child_process';
import { once } from 'node:events';
import { connect, createServer, type AddressInfo } from 'node:net';

export const sleep = (ms: number): Promise<void> => new Promise((r) => setTimeout(r, ms));

export const stripBrackets = (host: string): string =>
  host.startsWith('[') && host.endsWith(']') ? host.slice(1, -1) : host;

export interface BrokerStartOpts {
  host?: string;
  port?: number;
  dataPath?: string;
  databaseUrl?: string;
  postgresUrl?: string;
  postgresNamespace?: string;
  authTokens?: string[];
  tlsCertFile?: string;
  tlsKeyFile?: string;
  env?: Record<string, string>;
  startupTimeoutMs?: number;
}

export interface RunningBroker {
  readonly host: string;
  readonly port: number;
  readonly dataPath: string;
  readonly dataDir: string;
  readonly usesTls: boolean;
  logs(): string;
  stop(opts?: { keepDataDir?: boolean; signal?: NodeJS.Signals }): Promise<void>;
}

export interface BrokerEnvInput {
  host: string;
  port: number;
  dataPath: string;
  pgUrl?: string;
  postgresNamespace?: string;
  authTokens?: string[];
  tlsCertFile?: string;
  tlsKeyFile?: string;
  extraEnv?: Record<string, string>;
}

export function baseProcessEnv(): Record<string, string> {
  const env: Record<string, string> = {};
  for (const key of ['PATH', 'HOME', 'TMPDIR', 'TEMP', 'TMP', 'USER', 'LANG', 'LC_ALL']) {
    const val = process.env[key];
    if (val !== undefined) env[key] = val;
  }
  return env;
}

export function buildBrokerEnv(input: BrokerEnvInput): Record<string, string> {
  const usesTls = Boolean(input.tlsCertFile && input.tlsKeyFile);
  return {
    ...baseProcessEnv(),
    HOST: input.host,
    TCP_PORT: String(input.port),
    HTTP_PORT: '0',
    BUNQUEUE_EMBEDDED: '0',
    LOG_LEVEL: 'error',
    ...(input.pgUrl
      ? {
          BUNQUEUE_STORAGE_DRIVER: 'postgres',
          BUNQUEUE_POSTGRES_URL: input.pgUrl,
          ...(input.postgresNamespace
            ? { BUNQUEUE_POSTGRES_NAMESPACE: input.postgresNamespace }
            : {}),
        }
      : {
          BUNQUEUE_STORAGE_DRIVER: 'sqlite',
          BUNQUEUE_DATA_PATH: input.dataPath,
          BUNQUEUE_POSTGRES_URL: '',
        }),
    ...(input.authTokens?.length ? { AUTH_TOKENS: input.authTokens.join(',') } : {}),
    ...(usesTls ? { TLS_CERT_FILE: input.tlsCertFile!, TLS_KEY_FILE: input.tlsKeyFile! } : {}),
    ...input.extraEnv,
  };
}

export async function allocateFreePort(host: string): Promise<number> {
  const probe = createServer();
  probe.listen(0, host);
  await once(probe, 'listening');
  const address = probe.address() as AddressInfo | null;
  await new Promise<void>((res, rej) => probe.close((err) => (err ? rej(err) : res())));
  if (!address || typeof address.port !== 'number') {
    throw new Error(`Unable to allocate free port on ${host}`);
  }
  return address.port;
}

export function isTcpListening(host: string, port: number): Promise<boolean> {
  return new Promise((resolveReady) => {
    const socket = connect({ host, port });
    const done = (ok: boolean) => {
      socket.removeAllListeners();
      socket.destroy();
      resolveReady(ok);
    };
    socket.once('connect', () => done(true));
    socket.once('error', () => done(false));
    socket.setTimeout(250, () => done(false));
  });
}

export interface ChildExitTracker {
  readonly exited: Promise<void>;
  hasEnded(): boolean;
  spawnError(): Error | null;
}

/** Track child exit and spawn errors without ever creating an unhandled rejection. */
export function trackChildExit(child: ChildProcess): ChildExitTracker {
  let ended = false;
  let spawnErr: Error | null = null;
  let settle!: () => void;
  const exited = new Promise<void>((resolve) => {
    settle = resolve;
  });
  const finish = (err?: Error) => {
    if (err && !spawnErr) spawnErr = err;
    if (ended) return;
    ended = true;
    child.off('exit', onExit);
    child.off('error', onError);
    settle();
  };
  const onExit = () => finish();
  const onError = (err: Error) => finish(err);
  child.once('exit', onExit);
  child.once('error', onError);
  return {
    exited,
    hasEnded: () => ended || child.exitCode !== null || child.signalCode !== null,
    spawnError: () => spawnErr,
  };
}

export async function stopChildProcess(
  child: ChildProcess,
  tracker: ChildExitTracker,
  signal: NodeJS.Signals = 'SIGTERM'
): Promise<void> {
  if (tracker.hasEnded()) {
    await tracker.exited;
    return;
  }
  try {
    child.kill(signal);
  } catch {
    await tracker.exited;
    return;
  }
  const killTimer = setTimeout(() => {
    if (!tracker.hasEnded()) {
      try {
        child.kill('SIGKILL');
      } catch {
        // Already exited.
      }
    }
  }, 5_000);
  killTimer.unref?.();
  try {
    await tracker.exited;
  } finally {
    clearTimeout(killTimer);
  }
}

export async function waitForTcpBrokerReady(
  host: string,
  port: number,
  tracker: ChildExitTracker,
  bunBin: string,
  getLogs: () => string,
  timeoutMs: number
): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (true) {
    const err = tracker.spawnError();
    if (err) throw new Error(`Broker spawn failed (${bunBin}): ${err.message}`, { cause: err });
    if (await isTcpListening(host, port)) return;
    const postErr = tracker.spawnError();
    if (postErr) {
      throw new Error(`Broker spawn failed (${bunBin}): ${postErr.message}`, { cause: postErr });
    }
    if (tracker.hasEnded() || Date.now() >= deadline) {
      throw new Error(`Broker startup failed on ${host}:${port}: ${getLogs()}`);
    }
    await sleep(25);
  }
}

export function readFirstStdoutLine(
  child: ChildProcess,
  tracker: ChildExitTracker,
  getLogs: () => string,
  timeoutMs: number
): Promise<string> {
  const existingErr = tracker.spawnError();
  if (existingErr) return Promise.reject(existingErr);
  if (tracker.hasEnded()) {
    return Promise.reject(
      new Error(
        `Broker exited (${child.exitCode ?? child.signalCode}) before reporting port: ${getLogs()}`
      )
    );
  }
  return new Promise((resolveLine, rejectLine) => {
    let buffer = '';
    let settled = false;
    const finish = (err: Error | null, line?: string) => {
      if (settled) return;
      settled = true;
      clearTimeout(timer);
      child.stdout?.off('data', onData);
      child.off('exit', onExit);
      child.off('error', onError);
      if (err) rejectLine(err);
      else resolveLine(line ?? '');
    };
    const onData = (chunk: Buffer | string) => {
      buffer += chunk.toString();
      const idx = buffer.indexOf('\n');
      if (idx >= 0) finish(null, buffer.slice(0, idx));
    };
    const onExit = (code: number | null, sig: NodeJS.Signals | null) =>
      finish(new Error(`Broker exited (${code ?? sig}) before reporting port: ${getLogs()}`));
    const onError = (err: Error) => finish(err);
    const timer = setTimeout(
      () => finish(new Error(`Broker did not report port within ${timeoutMs}ms: ${getLogs()}`)),
      timeoutMs
    );
    timer.unref?.();
    child.stdout?.on('data', onData);
    child.once('exit', onExit);
    child.once('error', onError);
  });
}

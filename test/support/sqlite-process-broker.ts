/**
 * Resilient SQLite broker subprocess helper for crash-recovery, durability, and
 * upgrade-restart integration tests.
 *
 * Avoids Linux's default ephemeral range (`32768..60999`) so parallel `--parallel=4`
 * workers do not collide with kernel-allocated `port: 0` listeners, binds loopback
 * with `HOST=127.0.0.1` and `HTTP_PORT=0`, verifies readiness with a real bunqueue
 * `Hello` handshake while watching `proc.exitCode`, and retries on bind collisions.
 */

import { decodeMessagePack as unpack, encodeMessagePack as pack } from '../../src/shared/msgpack';
import { FrameParser } from '../../src/infrastructure/server/protocol';
import { isBindCollision } from './bind-collision';

export type BrokerSubprocess = ReturnType<typeof Bun.spawn>;

export interface SqliteBrokerHandle {
  proc: BrokerSubprocess;
  port: number;
  db: string;
}

const MIN_PORT = 10_000;
const PORT_SPAN = 22_000; // 10_000..31_999 — strictly below Linux 32768..60999 ephemeral range
const MAX_BIND_ATTEMPTS = 5;

export function pickNonEphemeralPort(): number {
  for (let i = 0; i < 64; i++) {
    const port = MIN_PORT + Math.floor(Math.random() * PORT_SPAN);
    try {
      const listener = Bun.listen({ hostname: '127.0.0.1', port, socket: { data() {} } });
      listener.stop(true);
      return port;
    } catch {
      // Port in use; try another.
    }
  }
  throw new Error('no free non-ephemeral port found');
}

async function probeBunqueueHello(port: number, timeoutMs = 1_500): Promise<boolean> {
  return await new Promise<boolean>((resolve) => {
    let settled = false;
    let sockRef: { end(): void } | null = null;
    const parser = new FrameParser();
    const done = (ok: boolean) => {
      if (settled) return;
      settled = true;
      clearTimeout(timer);
      try {
        sockRef?.end();
      } catch {
        // Ignore close errors.
      }
      resolve(ok);
    };
    const timer = setTimeout(() => done(false), timeoutMs);
    const frame = FrameParser.frame(pack({ cmd: 'Hello', protocolVersion: 2, reqId: 'probe' }));
    Bun.connect({
      hostname: '127.0.0.1',
      port,
      socket: {
        open(socket) {
          sockRef = socket;
          socket.write(frame);
        },
        data(_socket, chunk) {
          try {
            for (const msg of parser.addData(chunk)) {
              const reply = unpack(msg) as Record<string, unknown>;
              done(reply.ok === true && reply.server === 'bunqueue');
              return;
            }
          } catch {
            done(false);
          }
        },
        error() {
          done(false);
        },
        close() {
          done(false);
        },
      },
    }).catch(() => done(false));
  });
}

export interface SpawnSqliteBrokerOptions {
  db: string;
  preferredPort?: number;
  timeoutMs?: number;
  extraEnv?: Record<string, string>;
  onTrack?: (handle: SqliteBrokerHandle) => void;
}

async function waitForBroker(
  proc: BrokerSubprocess,
  port: number,
  timeoutMs: number
): Promise<'ready' | 'exited' | 'timeout'> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    if (proc.exitCode !== null) return 'exited';
    const remaining = Math.max(100, Math.min(1_500, deadline - Date.now()));
    if (await probeBunqueueHello(port, remaining)) {
      if (proc.exitCode !== null) return 'exited';
      return 'ready';
    }
    await Bun.sleep(25);
  }
  return proc.exitCode !== null ? 'exited' : 'timeout';
}

const STRIPPED_BROKER_ENV_KEYS = new Set([
  'AUTH_TOKENS',
  'BUNQUEUE_AUTH_TOKENS',
  'BUNQUEUE_POSTGRES_URL',
  'DATABASE_URL',
  'TLS_CERT_FILE',
  'TLS_KEY_FILE',
]);

function buildBrokerEnv(
  db: string,
  port: number,
  extraEnv?: Record<string, string>
): Record<string, string> {
  const base: Record<string, string> = {};
  for (const [key, value] of Object.entries(process.env)) {
    if (value !== undefined && !STRIPPED_BROKER_ENV_KEYS.has(key)) base[key] = value;
  }
  return {
    ...base,
    BUNQUEUE_EMBEDDED: '',
    HOST: '127.0.0.1',
    TCP_PORT: String(port),
    HTTP_PORT: '0',
    BUNQUEUE_DATA_PATH: db,
    LOG_LEVEL: 'error',
    ...extraEnv,
  };
}

/** Spawn a real bunqueue server and wait until it answers `Hello`, retrying bind collisions. */
export async function spawnSqliteBroker(
  options: SpawnSqliteBrokerOptions
): Promise<SqliteBrokerHandle> {
  const timeoutMs = options.timeoutMs ?? 60_000;
  let lastError = 'broker failed to start';
  for (let attempt = 1; attempt <= MAX_BIND_ATTEMPTS; attempt++) {
    const port =
      attempt === 1 && options.preferredPort !== undefined
        ? options.preferredPort
        : pickNonEphemeralPort();
    const proc = Bun.spawn([process.execPath, 'run', 'src/main.ts'], {
      cwd: process.cwd(),
      env: buildBrokerEnv(options.db, port, options.extraEnv),
      stdout: 'ignore',
      stderr: 'pipe',
    });
    const stderrPromise = new Response(proc.stderr).text().catch(() => '');
    const handle: SqliteBrokerHandle = { proc, port, db: options.db };
    options.onTrack?.(handle);

    const status = await waitForBroker(proc, port, timeoutMs);
    if (status === 'ready') return handle;

    if (status === 'timeout') {
      try {
        proc.kill(9);
      } catch {
        // Already exited.
      }
      await proc.exited;
      const stderr = (await stderrPromise).trim();
      throw new Error(
        `server not ready on :${port} within ${timeoutMs}ms${stderr ? `\nSTDERR:\n${stderr}` : ''}`
      );
    }

    await proc.exited;
    const stderr = (await stderrPromise).trim();
    lastError = `server on :${port} exited with code ${proc.exitCode}${stderr ? `: ${stderr}` : ''}`;
    if (!isBindCollision(stderr) || attempt === MAX_BIND_ATTEMPTS) {
      throw new Error(lastError);
    }
    await Bun.sleep(50);
  }
  throw new Error(lastError);
}

/**
 * Spawn where startup MAY legitimately fail (e.g., corrupted main DB). Retries only
 * confirmed bind collisions so real DB startup refusals still return `{ started: false }`.
 */
export async function spawnSqliteBrokerTolerant(
  options: SpawnSqliteBrokerOptions
): Promise<{ server: SqliteBrokerHandle; started: boolean }> {
  const timeoutMs = options.timeoutMs ?? 45_000;
  for (let attempt = 1; attempt <= MAX_BIND_ATTEMPTS; attempt++) {
    const port =
      attempt === 1 && options.preferredPort !== undefined
        ? options.preferredPort
        : pickNonEphemeralPort();
    const proc = Bun.spawn([process.execPath, 'run', 'src/main.ts'], {
      cwd: process.cwd(),
      env: buildBrokerEnv(options.db, port, options.extraEnv),
      stdout: 'ignore',
      stderr: 'pipe',
    });
    const stderrPromise = new Response(proc.stderr).text().catch(() => '');
    const handle: SqliteBrokerHandle = { proc, port, db: options.db };
    options.onTrack?.(handle);

    const status = await waitForBroker(proc, port, timeoutMs);
    if (status === 'ready') return { server: handle, started: true };
    if (status === 'timeout') {
      try {
        proc.kill(9);
      } catch {
        // Already exited.
      }
      await proc.exited;
      throw new Error(
        `server on :${port} neither started nor exited within ${timeoutMs}ms (wedged)`
      );
    }

    await proc.exited;
    const stderr = (await stderrPromise).trim();
    if (isBindCollision(stderr) && attempt < MAX_BIND_ATTEMPTS) {
      await Bun.sleep(50);
      continue;
    }
    return { server: handle, started: false };
  }
  throw new Error('server failed to start after repeated bind collisions');
}

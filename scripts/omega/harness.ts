/**
 * Shared harness utilities for the Bunqueue Omega Certification Suite.
 * Spawns real broker subprocesses on dynamic loopback ports, drains stderr
 * into a bounded ring buffer to avoid pipe deadlocks, tracks every broker for
 * guaranteed teardown, and enforces strict assertions.
 */
import type { Subprocess } from 'bun';

export interface OmegaContext {
  readonly workDir: string;
  readonly outDir: string;
  readonly pgUrl: string;
  readonly requirePostgres: boolean;
  readonly failures: string[];
  readonly results: Record<string, unknown>;
}

const spawnedBrokers = new Set<Subprocess>();
const MAX_STDERR_BYTES = 8_192;

export function assert(cond: unknown, msg: string, failures?: string[]): asserts cond {
  if (!cond) {
    failures?.push(msg);
    throw new Error(`OMEGA ASSERTION FAILED: ${msg}`);
  }
}

export async function waitFor(
  pred: () => boolean | Promise<boolean>,
  timeoutMs: number,
  label: string,
  failures?: string[]
): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    if (await pred()) return;
    await Bun.sleep(20);
  }
  assert(false, `Timeout waiting for: ${label}`, failures);
}

/** Reserve an ephemeral free TCP port on 127.0.0.1. */
export function reservePort(): number {
  const listener = Bun.listen({
    hostname: '127.0.0.1',
    port: 0,
    socket: { data() {} },
  });
  const port = listener.port;
  listener.stop(true);
  return port;
}

/** Reserve two distinct ephemeral loopback ports (TCP + HTTP). */
export function reservePortPair(): { tcpPort: number; httpPort: number } {
  const tcpPort = reservePort();
  let httpPort = reservePort();
  while (httpPort === tcpPort) httpPort = reservePort();
  return { tcpPort, httpPort };
}

function drainStreamTail(stream: ReadableStream<Uint8Array> | null): () => string {
  let tail = '';
  if (stream) {
    const reader = stream.getReader();
    const dec = new TextDecoder();
    void (async () => {
      try {
        while (true) {
          const { done, value } = await reader.read();
          if (done) break;
          tail += dec.decode(value, { stream: true });
          if (tail.length > MAX_STDERR_BYTES) {
            tail = tail.slice(tail.length - MAX_STDERR_BYTES);
          }
        }
      } catch {
        // Stream closed on process exit.
      }
    })();
  }
  return () => tail.trim();
}

/** Spawn a real `bun src/main.ts` broker and wait until `/health` responds 200 OK. */
export async function spawnBroker(
  env: Record<string, string>,
  httpPort: number,
  failures?: string[]
): Promise<Subprocess> {
  const proc = Bun.spawn([process.execPath, 'src/main.ts'], {
    cwd: process.cwd(),
    env: { ...process.env, ...env },
    stdout: 'ignore',
    stderr: 'pipe',
  });
  spawnedBrokers.add(proc);
  const getStderr = drainStreamTail(proc.stderr);

  const deadline = Date.now() + 15_000;
  while (Date.now() < deadline) {
    if (proc.exitCode !== null) {
      assert(
        false,
        `Broker exited prematurely (code=${proc.exitCode}) before /health on :${httpPort}: ${getStderr()}`,
        failures
      );
    }
    try {
      const res = await fetch(`http://127.0.0.1:${httpPort}/health`);
      if (res.ok) return proc;
    } catch {
      // Broker still starting.
    }
    await Bun.sleep(25);
  }
  assert(
    false,
    `Timeout waiting for broker health on :${httpPort}; stderr: ${getStderr()}`,
    failures
  );
}

/** Kill every tracked broker subprocess on exit so no orphan processes survive. */
export function killTrackedBrokers(): void {
  for (const proc of spawnedBrokers) {
    try {
      proc.kill('SIGKILL');
    } catch {
      // Already exited.
    }
  }
  spawnedBrokers.clear();
}

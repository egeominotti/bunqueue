/**
 * Worker Wrapper Script Generator
 * Creates the wrapper script that loads processor in worker process
 */

import { chmod, mkdir, mkdtemp, unlink, realpath } from 'node:fs/promises';
import { closeSync, fsyncSync, lstatSync, openSync, unlinkSync, writeSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { isAbsolute, join, normalize } from 'node:path';
import { fileURLToPath, pathToFileURL } from 'node:url';
import type { SandboxedIsolationMode } from './types';
import { buildWrapperCode } from './wrapperTemplate';

const ACTIVE_WRAPPERS = new Set<string>();
let wrapperExitHookRegistered = false;

const PROCESS_IPC_BRIDGE = `
// Child Process IPC Bridge (Bun / Node / Deno)
globalThis.self = globalThis;
globalThis.postMessage = (message) => {
  if (process.connected && typeof process.send === 'function') process.send(message);
};
const __reportFatal = (err) => {
  const message = err instanceof Error ? err.message : String(err);
  if (process.connected && typeof process.send === 'function') {
    try { process.send({ type: '__fatal_error__', message }, undefined, undefined, () => process.exit(1)); return; } catch {}
  }
  process.exit(1);
};
process.on('uncaughtException', __reportFatal);
process.on('unhandledRejection', __reportFatal);
process.on('message', (data) => {
  if (data && typeof data === 'object' && data.type === '__mem_check__') {
    const rss = typeof process.memoryUsage === 'function' ? process.memoryUsage().rss : 0;
    if (process.connected && typeof process.send === 'function') {
      try { process.send({ type: '__mem_report__', rss }, undefined, undefined, () => undefined); } catch {}
    }
    return;
  }
  Promise.resolve()
    .then(() => globalThis.onmessage?.({ data }))
    .catch((error) => {
      queueMicrotask(() => { throw error; });
    });
});
`;

function ensureWrapperExitCleanup(): void {
  if (wrapperExitHookRegistered) return;
  wrapperExitHookRegistered = true;
  process.once('exit', () => {
    for (const filePath of ACTIVE_WRAPPERS) {
      try {
        unlinkSync(filePath);
      } catch {
        // File may already be unlinked.
      }
    }
    ACTIVE_WRAPPERS.clear();
  });
}

function normalizeProcessorSpecifier(processorPath: string | URL): string {
  if (processorPath instanceof URL) {
    if (processorPath.protocol !== 'file:') {
      throw new TypeError(`Processor URL must use file: protocol (got ${processorPath.protocol})`);
    }
    return fileURLToPath(processorPath);
  }
  return processorPath.startsWith('file://') ? fileURLToPath(processorPath) : processorPath;
}

/**
 * Serialize a filesystem path into a safe JS string literal for dynamic import().
 * Handles quotes, backslashes, newlines, and U+2028/U+2029 line separators.
 */
function serializeImportSpecifier(str: string): string {
  return JSON.stringify(str)
    .replace(/\u2028/g, '\\u2028')
    .replace(/\u2029/g, '\\u2029');
}

/** Read process UID safely (falls back to `null` on Windows or Deno without `--allow-sys`). */
export function resolveProcessUid(getuid?: () => number): number | null {
  try {
    if (getuid !== undefined) return getuid();
    return typeof process.getuid === 'function' ? process.getuid() : null;
  } catch {
    return null;
  }
}

/** Ensure an owner-only, non-symlink wrapper directory (multi-user safe). */
async function ensureSafeWrapperDir(): Promise<string> {
  const baseTmp = Bun.env.TMPDIR || tmpdir();
  const uid = resolveProcessUid();
  const candidates = [join(baseTmp, 'bunqueue-workers')];
  if (uid !== null) candidates.push(join(baseTmp, `bunqueue-workers-${uid}`));

  for (const dir of candidates) {
    try {
      await mkdir(dir, { recursive: true, mode: 0o700 });
      const st = lstatSync(dir);
      if (st.isSymbolicLink() || !st.isDirectory()) continue;
      if (uid !== null && st.uid !== uid) continue;
      await chmod(dir, 0o700).catch(() => undefined);
      return dir;
    } catch {
      // Try next candidate or private mkdtemp fallback.
    }
  }
  const fallback = await mkdtemp(join(baseTmp, 'bunqueue-workers-'));
  await chmod(fallback, 0o700).catch(() => undefined);
  return fallback;
}

/** Create hardened wrapper script file (`0o700` dir, `O_EXCL` `0o600` file, CSPRNG name). */
export async function createWrapperScript(
  queueName: string,
  processorPath: string | URL,
  isolation: SandboxedIsolationMode = 'thread'
): Promise<string> {
  const rawPath = normalizeProcessorSpecifier(processorPath);
  const normalized = normalize(isAbsolute(rawPath) ? rawPath : join(process.cwd(), rawPath));

  // Poll briefly so files freshly written via Bun.write are visible on macOS.
  let processorVisible = false;
  for (let i = 0; i < 20; i++) {
    if (await Bun.file(normalized).exists()) {
      processorVisible = true;
      break;
    }
    await Bun.sleep(5);
  }
  if (!processorVisible) {
    throw new Error(`Processor file not visible after polling: ${normalized}`);
  }

  let fullPath: string;
  try {
    fullPath = await realpath(normalized);
  } catch {
    fullPath = normalized;
  }

  const serializedPath = serializeImportSpecifier(pathToFileURL(fullPath).href);
  const coreCode = buildWrapperCode(serializedPath);
  const wrapperCode = isolation === 'process' ? PROCESS_IPC_BRIDGE + coreCode : coreCode;

  const tempDir = await ensureSafeWrapperDir();

  const safeQueueName = queueName.replace(/[^a-zA-Z0-9._-]+/g, '_').slice(0, 64) || 'queue';
  const ext = isolation === 'process' ? 'mjs' : 'ts';
  const wrapperPath = join(
    tempDir,
    `worker-${safeQueueName}-${Date.now()}-${crypto.randomUUID()}.${ext}`
  );

  const fd = openSync(wrapperPath, 'wx', 0o600);
  try {
    writeSync(fd, wrapperCode);
    fsyncSync(fd);
  } finally {
    closeSync(fd);
  }
  ensureWrapperExitCleanup();
  ACTIVE_WRAPPERS.add(wrapperPath);

  // Confirm wrapper visibility on disk before spawning Worker threads (prevents macOS ModuleNotFound).
  for (let i = 0; i < 10; i++) {
    if (await Bun.file(wrapperPath).exists()) break;
    await Bun.sleep(5);
  }

  return wrapperPath;
}

/** Clean up wrapper script file and deregister from process-exit cleanup set. */
export async function cleanupWrapperScript(wrapperPath: string | null): Promise<void> {
  if (!wrapperPath) return;
  ACTIVE_WRAPPERS.delete(wrapperPath);
  try {
    await unlink(wrapperPath);
  } catch {
    // Ignore cleanup errors
  }
}

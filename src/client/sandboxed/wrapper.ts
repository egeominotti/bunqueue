/**
 * Worker Wrapper Script Generator
 * Creates the wrapper script that loads processor in worker process
 */

import { mkdir, unlink, realpath } from 'node:fs/promises';
import { closeSync, fsyncSync, openSync, writeSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { isAbsolute, join, normalize } from 'node:path';
import { pathToFileURL } from 'node:url';

/**
 * Serialize a filesystem path into a safe JS string literal for dynamic import().
 * Handles quotes, backslashes, newlines, and U+2028/U+2029 line separators.
 */
function serializeImportSpecifier(str: string): string {
  return JSON.stringify(str)
    .replace(/\u2028/g, '\\u2028')
    .replace(/\u2029/g, '\\u2029');
}

/**
 * Create wrapper script file that loads the processor
 */
export async function createWrapperScript(
  queueName: string,
  processorPath: string
): Promise<string> {
  // Normalize the path so double slashes from callers like
  // `${TMPDIR}/file` (TMPDIR often ends with `/`) don't trip the Worker's
  // import resolver. Then resolve symlinks (e.g. macOS `/var` → `/private/var`)
  // so the import target matches what Bun's module loader will see.
  const normalized = normalize(
    isAbsolute(processorPath) ? processorPath : join(process.cwd(), processorPath)
  );

  // Verify the processor file is visible on disk before generating a wrapper
  // that will import it from a Worker thread. On macOS, files written by
  // Bun.write (no fsync) can briefly be invisible to fresh Worker processes,
  // surfacing as ModuleNotFound when the wrapper's top-level await import()
  // runs. Poll briefly with a fast cap to catch the race without slowing
  // the happy path.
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

  // Resolve symlinks AFTER the existence check so a non-existent file fails
  // with a clear error rather than realpath's ENOENT.
  let fullPath: string;
  try {
    fullPath = await realpath(normalized);
  } catch {
    // realpath can fail in restricted sandboxes; fall back to normalized.
    fullPath = normalized;
  }

  const serializedPath = serializeImportSpecifier(pathToFileURL(fullPath).href);

  // The message handler is installed before the processor loads: a message that reaches
  // a thread with none is lost. A job that arrives while the processor loads waits for
  // it (the pool posts none before 'ready'). A processor that fails to load rejects the
  // top-level await, so the thread dies with that error: the pool counts it a crash.
  const wrapperCode = `
// Sandboxed Worker Wrapper
const loaded = import(${serializedPath}).then((module) => {
  const fn = typeof module.default === 'function' ? module.default : module.default?.default ?? module.default;
  if (typeof fn !== 'function') {
    throw new TypeError('SandboxedWorker processor module must export a default function');
  }
  return fn;
});

self.onmessage = async (event) => {
  const { type, job } = event.data;
  if (type !== 'job') return;

  let failed = false;
  let result;
  let completed = false;
  try {
    const processor = await loaded;
    const reportProgress = (value) => {
      if (!failed) self.postMessage({ type: 'progress', jobId: job.id, progress: value });
    };
    result = await processor({
      id: job.id,
      name: job.name,
      data: job.data,
      queue: job.queue,
      queueName: job.queue,
      attempts: job.attempts,
      attemptsMade: job.attempts,
      parentId: job.parentId,
      processedBy: job.processedBy,
      progress: reportProgress,
      updateProgress: reportProgress,
      log: (message) => {
        if (!failed) self.postMessage({ type: 'log', jobId: job.id, message });
      },
      stream: (data, opts) => {
        if (!failed) self.postMessage({ type: 'stream', jobId: job.id, data, event: opts?.event });
      },
      fail: (error) => {
        if (failed) return;
        failed = true;
        const msg = typeof error === 'string' ? error : error instanceof Error ? error.message : String(error);
        const errorName = error instanceof Error && typeof error.name === 'string' ? error.name : undefined;
        const stack = error instanceof Error && typeof error.stack === 'string' ? error.stack : undefined;
        const unrec = errorName === 'UnrecoverableError' || (typeof error === 'object' && error !== null && error[Symbol.for('bunqueue.unrecoverable')] === true);
        self.postMessage({
          type: 'fail',
          jobId: job.id,
          error: msg,
          errorName,
          stack,
          unrecoverable: unrec ? true : undefined,
        });
      },
    });
    completed = !failed;
  } catch (err) {
    if (!failed) {
      const errorName = err instanceof Error && typeof err.name === 'string' ? err.name : undefined;
      const stack = err instanceof Error && typeof err.stack === 'string' ? err.stack : undefined;
      const unrec = errorName === 'UnrecoverableError' || (typeof err === 'object' && err !== null && err[Symbol.for('bunqueue.unrecoverable')] === true);
      self.postMessage({
        type: 'error',
        jobId: job.id,
        error: err instanceof Error ? err.message : String(err),
        errorName,
        stack,
        unrecoverable: unrec ? true : undefined,
      });
    }
  }
  if (completed) {
    try {
      self.postMessage({ type: 'result', jobId: job.id, result });
    } catch (cloneErr) {
      const errorName = cloneErr instanceof Error && typeof cloneErr.name === 'string' ? cloneErr.name : 'DataCloneError';
      const stack = cloneErr instanceof Error && typeof cloneErr.stack === 'string' ? cloneErr.stack : undefined;
      self.postMessage({
        type: 'error',
        jobId: job.id,
        error: 'Job result is not cloneable: ' + (cloneErr instanceof Error ? cloneErr.message : String(cloneErr)),
        errorName,
        stack,
        unrecoverable: true,
      });
    }
  }
};

await loaded;
// Signal ready to parent: the pool gives this thread jobs from now on.
self.postMessage({ type: 'ready' });
`;

  // path.join normalizes double slashes ($TMPDIR often ends in '/').
  const tempDir = join(Bun.env.TMPDIR ?? tmpdir(), 'bunqueue-workers');
  await mkdir(tempDir, { recursive: true });

  const safeQueueName = queueName.replace(/[^a-zA-Z0-9._-]+/g, '_').slice(0, 64) || 'queue';
  const wrapperPath = join(
    tempDir,
    `worker-${safeQueueName}-${Date.now()}-${Math.random().toString(36).slice(2, 10)}.ts`
  );

  // Write with explicit fsync so Bun's Worker spawn sees the file on macOS,
  // where fs/promises.writeFile (no fdatasync) has produced ModuleNotFound.
  const fd = openSync(wrapperPath, 'w');
  try {
    writeSync(fd, wrapperCode);
    fsyncSync(fd);
  } finally {
    closeSync(fd);
  }

  // Belt-and-braces: some macOS environments still need a moment for the
  // dirent to be visible to a fresh Worker process. Poll, then throw if
  // still missing — swallowing here just moves the failure into Worker spawn.
  let visible = false;
  for (let i = 0; i < 10; i++) {
    if (await Bun.file(wrapperPath).exists()) {
      visible = true;
      break;
    }
    await Bun.sleep(5);
  }
  if (!visible) {
    throw new Error(`Wrapper script not visible after fsync: ${wrapperPath}`);
  }

  return wrapperPath;
}

/**
 * Cleanup wrapper script file
 */
export async function cleanupWrapperScript(wrapperPath: string | null): Promise<void> {
  if (!wrapperPath) return;

  try {
    const file = Bun.file(wrapperPath);
    if (await file.exists()) {
      await unlink(wrapperPath);
    }
  } catch {
    // Ignore cleanup errors
  }
}

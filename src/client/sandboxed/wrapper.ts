/**
 * Worker Wrapper Script Generator
 * Creates the wrapper script that loads processor in worker process
 */

import { mkdir, unlink, realpath } from 'node:fs/promises';
import { closeSync, fsyncSync, openSync, writeSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { isAbsolute, join, normalize } from 'node:path';
import { pathToFileURL } from 'node:url';
import { buildWrapperCode } from './wrapperTemplate';

/**
 * Serialize a filesystem path into a safe JS string literal for dynamic import().
 * Handles quotes, backslashes, newlines, and U+2028/U+2029 line separators.
 */
function serializeImportSpecifier(str: string): string {
  return JSON.stringify(str)
    .replace(/\u2028/g, '\\u2028')
    .replace(/\u2029/g, '\\u2029');
}

/** Create wrapper script file that loads the processor. */
export async function createWrapperScript(
  queueName: string,
  processorPath: string
): Promise<string> {
  const normalized = normalize(
    isAbsolute(processorPath) ? processorPath : join(process.cwd(), processorPath)
  );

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
  const wrapperCode = buildWrapperCode(serializedPath);

  const tempDir = join(Bun.env.TMPDIR ?? tmpdir(), 'bunqueue-workers');
  await mkdir(tempDir, { recursive: true });

  const safeQueueName = queueName.replace(/[^a-zA-Z0-9._-]+/g, '_').slice(0, 64) || 'queue';
  const wrapperPath = join(
    tempDir,
    `worker-${safeQueueName}-${Date.now()}-${Math.random().toString(36).slice(2, 10)}.ts`
  );

  const fd = openSync(wrapperPath, 'w');
  try {
    writeSync(fd, wrapperCode);
    fsyncSync(fd);
  } finally {
    closeSync(fd);
  }

  // Confirm wrapper visibility on disk before spawning Worker threads (prevents macOS ModuleNotFound).
  for (let i = 0; i < 10; i++) {
    if (await Bun.file(wrapperPath).exists()) break;
    await Bun.sleep(5);
  }

  return wrapperPath;
}

/** Clean up wrapper script file. */
export async function cleanupWrapperScript(wrapperPath: string | null): Promise<void> {
  if (!wrapperPath) return;
  try {
    await unlink(wrapperPath);
  } catch {
    // Ignore cleanup errors
  }
}

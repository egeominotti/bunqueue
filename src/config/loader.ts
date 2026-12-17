/**
 * bunqueue Config File Loader
 * Auto-discovers and loads bunqueue.config.{ts,js,mjs}
 */

import { existsSync, lstatSync } from 'node:fs';
import { resolve, join } from 'node:path';
import { ConfigError } from './numbers';
import type { BunqueueConfig } from './types';

const CONFIG_FILENAMES = ['bunqueue.config.ts', 'bunqueue.config.js', 'bunqueue.config.mjs'];

/** Guard auto-discovered CWD JS/TS configs against world-writable or foreign-owned files on POSIX. */
function assertSafeAutoDiscoveredConfig(filePath: string): void {
  if (process.platform === 'win32' || typeof process.getuid !== 'function') return;
  const st = lstatSync(filePath);
  if (st.isSymbolicLink() || !st.isFile()) {
    throw new ConfigError([
      `Refusing auto-discovered config "${filePath}": must be a regular file (pass --config explicitly to override)`,
    ]);
  }
  const uid = process.getuid();
  if (st.uid !== uid && st.uid !== 0) {
    throw new ConfigError([
      `Refusing auto-discovered config "${filePath}": owned by uid ${st.uid} (expected ${uid} or root; pass --config explicitly to override)`,
    ]);
  }
  if ((st.mode & 0o002) !== 0) {
    throw new ConfigError([
      `Refusing auto-discovered config "${filePath}": world-writable permissions (pass --config explicitly or chmod o-w)`,
    ]);
  }
}

/** Load config file from explicit path or auto-discover in CWD */
export async function loadConfigFile(explicitPath?: string): Promise<BunqueueConfig | null> {
  if (explicitPath) {
    const abs = resolve(explicitPath);
    if (!existsSync(abs)) {
      throw new ConfigError([`Config file not found: ${abs}`]);
    }
    return importConfig(abs);
  }

  const cwd = process.cwd();
  for (const name of CONFIG_FILENAMES) {
    const candidate = join(cwd, name);
    if (existsSync(candidate)) {
      assertSafeAutoDiscoveredConfig(candidate);
      return importConfig(candidate);
    }
  }

  return null;
}

async function importConfig(filePath: string): Promise<BunqueueConfig> {
  const mod = (await import(filePath)) as { default?: BunqueueConfig };
  return mod.default ?? (mod as unknown as BunqueueConfig);
}

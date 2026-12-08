import {
  chmodSync,
  copyFileSync,
  lstatSync,
  mkdirSync,
  readdirSync,
  readFileSync,
  renameSync,
  rmSync,
  unlinkSync,
  writeFileSync,
} from 'node:fs';
import { dirname, join, relative, sep } from 'node:path';
import { pruneEmptyDirs } from './pruneDts';

const MANAGED_EXTS = ['.js', '.mjs', '.cjs', '.d.ts', '.d.mts', '.d.cts', '.map'];
export const LOCK_TIMEOUT_MS = 60_000;
export const LOCK_STALE_MS = 15_000;

function toPosix(relPath: string): string {
  return relPath.split(sep).join('/');
}

function isManagedOutput(fileName: string): boolean {
  return fileName.includes('.__tmp__.') || MANAGED_EXTS.some((ext) => fileName.endsWith(ext));
}

export function walkFiles(rootDir: string, currentDir: string, out: string[]): void {
  for (const entry of readdirSync(currentDir, { withFileTypes: true })) {
    const abs = join(currentDir, entry.name);
    if (entry.isDirectory()) {
      walkFiles(rootDir, abs, out);
    } else if (entry.isFile()) {
      out.push(toPosix(relative(rootDir, abs)));
    }
  }
}

export async function acquireLock(
  lockDir: string,
  timeoutMs = LOCK_TIMEOUT_MS,
  staleMs = LOCK_STALE_MS
): Promise<() => void> {
  const deadline = Date.now() + timeoutMs;
  const nonce = `${process.pid}:${Date.now()}:${Math.random().toString(36).slice(2, 10)}`;

  while (true) {
    try {
      mkdirSync(lockDir);
      let ownedIno: number;
      const ownerPath = join(lockDir, 'owner');
      try {
        writeFileSync(ownerPath, nonce, 'utf8');
        ownedIno = lstatSync(lockDir).ino;
      } catch (initError) {
        rmSync(lockDir, { recursive: true, force: true });
        throw initError;
      }
      return () => {
        try {
          if (lstatSync(lockDir).ino !== ownedIno) return;
          if (readFileSync(ownerPath, 'utf8') !== nonce) return;
        } catch {
          return;
        }
        const releasing = `${lockDir}.__rel__.${process.pid}.${Math.random().toString(36).slice(2, 8)}`;
        try {
          renameSync(lockDir, releasing);
          rmSync(releasing, { recursive: true, force: true });
        } catch {
          // Lock was concurrently evicted; never touch a new owner's lockDir.
        }
      };
    } catch (error) {
      const code = (error as NodeJS.ErrnoException).code;
      if (code !== 'EEXIST') throw error;

      let evicted = false;
      try {
        const st = lstatSync(lockDir);
        if (st.isDirectory() && Date.now() - st.mtimeMs > staleMs) {
          const evictedDir = `${lockDir}.__evict__.${process.pid}.${Math.random().toString(36).slice(2, 8)}`;
          try {
            renameSync(lockDir, evictedDir);
            rmSync(evictedDir, { recursive: true, force: true });
            evicted = true;
          } catch {
            // Another waiter won the atomic eviction rename.
          }
        }
      } catch {
        // Lock disappeared or could not be lstat'd; fall through to deadline + sleep.
      }

      if (evicted) continue;
      if (Date.now() >= deadline) {
        throw new Error(`Timed out waiting for build lock: ${lockDir}`);
      }
      await Bun.sleep(15);
    }
  }
}

function replaceFileAtomically(srcAbs: string, destAbs: string, executable: boolean): void {
  mkdirSync(dirname(destAbs), { recursive: true });
  if (executable) chmodSync(srcAbs, 0o755);
  try {
    renameSync(srcAbs, destAbs);
    return;
  } catch (error) {
    if ((error as NodeJS.ErrnoException).code !== 'EXDEV') throw error;
  }
  const tmpAbs = `${destAbs}.__tmp__.${process.pid}.${Math.random().toString(36).slice(2, 8)}`;
  try {
    copyFileSync(srcAbs, tmpAbs);
    if (executable) chmodSync(tmpAbs, 0o755);
    renameSync(tmpAbs, destAbs);
  } catch (error) {
    rmSync(tmpAbs, { force: true });
    throw error;
  }
}

function syncOrderRank(rel: string): number {
  if (rel === 'require-bun.js') return 0;
  if (rel.startsWith('chunk-')) return 1;
  return 2;
}

export function syncStageIntoOutDir(
  stageDir: string,
  outDir: string,
  stagedFiles: readonly string[],
  executableFiles: ReadonlySet<string>
): void {
  mkdirSync(outDir, { recursive: true });
  const stagedSet = new Set(stagedFiles);
  const ordered = [...stagedFiles].sort((a, b) => syncOrderRank(a) - syncOrderRank(b));

  for (const rel of ordered) {
    replaceFileAtomically(join(stageDir, rel), join(outDir, rel), executableFiles.has(rel));
  }

  const existingFiles: string[] = [];
  walkFiles(outDir, outDir, existingFiles);
  for (const rel of existingFiles) {
    if (!stagedSet.has(rel) && isManagedOutput(rel)) {
      unlinkSync(join(outDir, rel));
    }
  }
  pruneEmptyDirs(outDir);
}

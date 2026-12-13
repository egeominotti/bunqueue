import { spawn, type Subprocess } from 'bun';

const DEFAULT_CONCURRENCY = 4;
const MAX_CONCURRENCY = 16;
const STRIPPED_DB_ENV_KEYS = ['BUNQUEUE_DATA_PATH', 'BQ_DATA_PATH', 'DATA_PATH', 'SQLITE_PATH'];

const SAFE_ENV_KEYS = [
  'PATH',
  'HOME',
  'TMPDIR',
  'TMP',
  'TEMP',
  'CI',
  'TERM',
  'TZ',
  'LANG',
  'LC_ALL',
];

export function safeBaseEnv(): Record<string, string> {
  const result: Record<string, string> = {};
  for (const key of SAFE_ENV_KEYS) {
    const value = Bun.env[key];
    if (value !== undefined) result[key] = value;
  }
  return result;
}

export function safeEmbeddedEnv(
  source: Record<string, string | undefined> = process.env
): Record<string, string> {
  const env: Record<string, string> = {};
  for (const [key, value] of Object.entries(source)) {
    if (value === undefined || STRIPPED_DB_ENV_KEYS.includes(key)) continue;
    env[key] = value;
  }
  env.BUNQUEUE_EMBEDDED = '1';
  return env;
}

export function parsePositiveInt(
  raw: string | undefined,
  fallback: number,
  min = 1,
  max = Number.MAX_SAFE_INTEGER
): number {
  if (!raw?.trim()) return fallback;
  const parsed = Number.parseInt(raw, 10);
  if (!Number.isFinite(parsed) || parsed < min) return fallback;
  return Math.min(parsed, max);
}

export function parseConcurrency(
  raw: string | undefined,
  fallback = DEFAULT_CONCURRENCY,
  max = MAX_CONCURRENCY
): number {
  return parsePositiveInt(raw, fallback, 1, max);
}

export async function stopProcess(proc: Subprocess | null): Promise<void> {
  if (!proc) return;
  try {
    proc.kill();
  } catch {
    return;
  }
  let timer: ReturnType<typeof setTimeout> | undefined;
  const exited = await Promise.race([
    proc.exited.then(() => true),
    new Promise<boolean>((resolve) => {
      timer = setTimeout(() => resolve(false), 5_000);
    }),
  ]).finally(() => {
    if (timer !== undefined) clearTimeout(timer);
  });
  if (!exited) {
    try {
      proc.kill(9);
      await proc.exited;
    } catch {
      // Exited between timeout and SIGKILL.
    }
  }
}

export interface SignalShutdown {
  readonly isStopping: () => boolean;
  readonly signalExitCode: () => number | null;
  readonly install: () => () => void;
  readonly finish: (code: number) => Promise<never>;
}

export function createSignalShutdown(cleanup: () => Promise<void>): SignalShutdown {
  let cleanupPromise: Promise<void> | null = null;
  let interruptedCode: number | null = null;

  const runCleanup = (): Promise<void> => {
    cleanupPromise ??= cleanup();
    return cleanupPromise;
  };

  const handleSignal = (code: number): void => {
    if (interruptedCode !== null) process.exit(code);
    interruptedCode = code;
    void runCleanup().finally(() => process.exit(code));
  };

  return {
    isStopping: () => cleanupPromise !== null || interruptedCode !== null,
    signalExitCode: () => interruptedCode,
    install() {
      const onInt = () => handleSignal(130);
      const onTerm = () => handleSignal(143);
      process.on('SIGINT', onInt);
      process.on('SIGTERM', onTerm);
      return () => {
        process.off('SIGINT', onInt);
        process.off('SIGTERM', onTerm);
      };
    },
    async finish(code: number): Promise<never> {
      await runCleanup();
      process.exit(interruptedCode ?? code);
    },
  };
}

export async function runWorkerPool<T, R>(
  items: readonly T[],
  concurrency: number,
  shouldStop: () => boolean,
  worker: (item: T) => Promise<R>
): Promise<R[]> {
  if (items.length === 0) return [];
  const results: Array<R | undefined> = new Array(items.length);
  let nextIndex = 0;
  const safeConcurrency = Math.max(1, Number.isFinite(concurrency) ? Math.floor(concurrency) : 1);
  const count = Math.min(safeConcurrency, items.length);
  await Promise.all(
    Array.from({ length: count }, async () => {
      while (!shouldStop()) {
        const index = nextIndex++;
        if (index >= items.length) return;
        results[index] = await worker(items[index]!);
      }
    })
  );
  return results.filter((entry): entry is R => entry !== undefined);
}

export function orderFilesByPriority(
  files: readonly string[],
  priorityFirst: readonly string[]
): string[] {
  const rank = new Map(priorityFirst.map((file, index) => [file, index]));
  return [...files].sort((left, right) => {
    const l = rank.get(left) ?? Number.MAX_SAFE_INTEGER;
    const r = rank.get(right) ?? Number.MAX_SAFE_INTEGER;
    return l !== r ? l - r : left.localeCompare(right);
  });
}

export interface TimedProcessResult {
  readonly stdout: string;
  readonly stderr: string;
  readonly exitCode: number;
  readonly timedOut: boolean;
}

export async function runTimedProcess(
  cmd: string[],
  options: {
    cwd: string;
    env: Record<string, string>;
    timeoutMs: number;
    active: Set<Subprocess>;
  }
): Promise<TimedProcessResult> {
  const proc = spawn(cmd, {
    cwd: options.cwd,
    stdout: 'pipe',
    stderr: 'pipe',
    env: options.env,
  });
  options.active.add(proc);
  let timedOut = false;
  const timeout = setTimeout(() => {
    timedOut = true;
    try {
      proc.kill(9);
    } catch {
      // The test finished at the timeout boundary.
    }
  }, options.timeoutMs);
  try {
    const [stdout, stderr, exitCode] = await Promise.all([
      new Response(proc.stdout).text(),
      new Response(proc.stderr).text(),
      proc.exited,
    ]);
    return { stdout, stderr, exitCode, timedOut };
  } finally {
    clearTimeout(timeout);
    options.active.delete(proc);
  }
}

/**
 * Isolated thread spawn boundary rewritten by `scripts/client-portable/transform.ts`
 * so both `SandboxedWorker` and `Worker(name, string | URL)` stay portable across
 * Bun, Node, Deno, and Cloudflare Workers.
 */
export function spawnSandboxThread(
  wrapperPath: string,
  opts: { smol: boolean; maxMemory: number }
): Worker {
  return new Worker(wrapperPath, opts as WorkerOptions);
}

import type { EventEmitter } from 'node:events';

/**
 * Emit a Worker 'error' event safely without crashing the process when no
 * 'error' listener is attached or when a listener itself throws.
 */
export function safeEmitWorkerError(emitter: EventEmitter, error: Error, label = 'Worker'): void {
  if (emitter.listenerCount('error') === 0) {
    try {
      console.error(`[${label}] Error:`, error.message);
    } catch {
      // A broken console must never crash background operations.
    }
    return;
  }
  try {
    emitter.emit('error', error);
  } catch (listenerError) {
    try {
      console.error(`[${label}] Error listener threw:`, listenerError);
    } catch {
      // Ignore secondary logging failure.
    }
  }
}

/**
 * Emit a non-error Worker lifecycle event while isolating throwing user
 * listeners so they never abort job settlement or deadlock batch execution.
 */
export function safeEmitWorkerEvent(
  emitter: EventEmitter,
  event: string,
  context: string,
  jobId: string,
  ...args: unknown[]
): void {
  try {
    emitter.emit(event, ...args);
  } catch (listenerError) {
    const base = listenerError instanceof Error ? listenerError : new Error(String(listenerError));
    const contextual = Object.assign(new Error(base.message, { cause: base }), {
      name: base.name,
      context,
      jobId,
    });
    if (base.stack) contextual.stack = base.stack;
    safeEmitWorkerError(emitter, contextual);
  }
}

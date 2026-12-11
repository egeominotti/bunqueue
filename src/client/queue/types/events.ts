import type { EventEmitter } from 'node:events';
import type { Job } from '../../types';

/** BullMQ v5 compatible event signatures emitted by `Queue`. */
export interface QueueEventMap<T = unknown, R = unknown, N extends string = string> {
  waiting: (job: Job<T, R, N>) => void;
  paused: () => void;
  resumed: () => void;
  cleaned: (jobs: string[], type: string) => void;
  removed: (jobId: string) => void;
  progress: (jobId: string, progress: number | object) => void;
  error: (error: Error) => void;
}

/**
 * Emit a non-error Queue event without letting a throwing listener reject or
 * interrupt committed queue mutations (mirrors `safeEmitWorkerEvent`).
 */
export function safeEmitQueueEvent(emitter: EventEmitter, event: string, ...args: unknown[]): void {
  if (emitter.listenerCount(event) === 0) return;
  try {
    emitter.emit(event, ...args);
  } catch (listenerError) {
    const err = listenerError instanceof Error ? listenerError : new Error(String(listenerError));
    const contextual = Object.assign(new Error(err.message, { cause: err }), {
      name: err.name,
      stack: err.stack,
      context: `${event}-listener`,
    });
    if (emitter.listenerCount('error') > 0) {
      try {
        emitter.emit('error', contextual);
        return;
      } catch {
        // Fall through to console.error so an error-listener throw never aborts mutations.
      }
    }
    try {
      console.error(`[bunqueue] Queue "${event}" listener threw: ${err.message}`);
    } catch {
      // Never throw out of event reporting.
    }
  }
}

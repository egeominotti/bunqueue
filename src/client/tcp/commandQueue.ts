import { AuthError } from '../errors';
import { ClientClosedError, isClientClosedError } from './errors';
import type { PendingCommand } from './types';

export type RejectionErrorSource = Error | (() => Error);

const SYSTEM_ERROR_FIELDS = ['code', 'errno', 'syscall', 'path'] as const;

function trySetErrorField(target: Error, key: string, value: unknown): void {
  try {
    (target as unknown as Record<string, unknown>)[key] = value;
  } catch {
    // Frozen or getter-only custom Error subclasses stay intact without aborting rejection loops.
  }
}

/**
 * Create a distinct native `Error` instance from `source` so sibling callers
 * (e.g. concurrent `Worker` catch handlers attaching `.context`) never alias
 * or clobber one another's error objects.
 */
export function cloneRejectionError(source: Error): Error {
  const message = typeof source.message === 'string' ? source.message : '';
  let clone: Error;
  if (isClientClosedError(source)) {
    clone = new ClientClosedError(message);
  } else if (source instanceof AuthError) {
    clone = new AuthError(message);
  } else if (source instanceof AggregateError) {
    let innerErrors: unknown[] = [];
    try {
      innerErrors = Array.isArray(source.errors) ? [...source.errors] : [];
    } catch {
      innerErrors = [];
    }
    clone = new AggregateError(innerErrors, message);
  } else {
    const Ctor = source.constructor as (new (msg?: string) => Error) | undefined;
    if (typeof Ctor === 'function' && Ctor !== Error && Ctor.prototype instanceof Error) {
      try {
        clone = new Ctor(message);
      } catch {
        clone = new Error(message);
      }
    } else {
      clone = new Error(message);
    }
  }
  if (source.name && clone.name !== source.name) trySetErrorField(clone, 'name', source.name);
  if (source.stack !== undefined) trySetErrorField(clone, 'stack', source.stack);
  if ('cause' in source && source.cause !== undefined) {
    trySetErrorField(clone, 'cause', source.cause);
  }
  const sourceFields = source as unknown as Record<string, unknown>;
  for (const field of SYSTEM_ERROR_FIELDS) {
    if (field in source && sourceFields[field] !== undefined) {
      trySetErrorField(clone, field, sourceFields[field]);
    }
  }
  return clone;
}

function toErrorFactory(source: RejectionErrorSource): () => Error {
  if (typeof source === 'function') {
    return () => {
      try {
        const produced = source();
        return produced instanceof Error ? produced : new Error(String(produced));
      } catch (factoryError) {
        return factoryError instanceof Error ? factoryError : new Error(String(factoryError));
      }
    };
  }
  const fallbackMessage = typeof source.message === 'string' ? source.message : 'Command rejected';
  return () => {
    try {
      return cloneRejectionError(source);
    } catch {
      return new Error(fallbackMessage);
    }
  };
}

/** Pending-command queue with reqId-based in-flight tracking. */
export class CommandQueue {
  private readonly pendingCommands: Map<number, PendingCommand> = new Map();
  private pendingQueue: number[] = [];
  private queueHead = 0;
  private currentCommand: PendingCommand | null = null;
  private commandIdCounter = 0;
  private readonly inFlightByReqId: Map<string, PendingCommand> = new Map();

  getCurrentCommand(): PendingCommand | null {
    return this.currentCommand;
  }

  setCurrentCommand(command: PendingCommand | null): void {
    this.currentCommand = command;
  }

  hasPending(): boolean {
    return this.pendingCommands.size > 0;
  }

  getInFlightCount(): number {
    return this.inFlightByReqId.size;
  }

  canSendMore(maxInFlight: number): boolean {
    return this.inFlightByReqId.size < maxInFlight;
  }

  addInFlight(command: PendingCommand): void {
    this.inFlightByReqId.set(command.reqId, command);
  }

  getByReqId(reqId: string): PendingCommand | undefined {
    return this.inFlightByReqId.get(reqId);
  }

  removeByReqId(reqId: string): PendingCommand | undefined {
    const command = this.inFlightByReqId.get(reqId);
    if (command) this.inFlightByReqId.delete(reqId);
    return command;
  }

  enqueue(command: PendingCommand): void {
    this.pendingCommands.set(command.id, command);
    this.pendingQueue.push(command.id);
  }

  nextId(): number {
    return ++this.commandIdCounter;
  }

  dequeue(): PendingCommand | null {
    while (this.queueHead < this.pendingQueue.length) {
      const nextId = this.pendingQueue[this.queueHead++];
      if (this.queueHead >= 64 && this.queueHead * 2 >= this.pendingQueue.length) {
        this.pendingQueue = this.pendingQueue.slice(this.queueHead);
        this.queueHead = 0;
      }
      const next = this.pendingCommands.get(nextId);
      if (next) {
        this.pendingCommands.delete(nextId);
        return next;
      }
    }
    if (this.pendingQueue.length > 0) {
      this.pendingQueue = [];
      this.queueHead = 0;
    }
    return null;
  }

  remove(id: number): boolean {
    if (!this.pendingCommands.has(id)) return false;
    this.pendingCommands.delete(id);
    if (this.pendingCommands.size === 0) {
      this.pendingQueue = [];
      this.queueHead = 0;
    } else if (
      this.pendingQueue.length - this.queueHead >
      Math.max(64, this.pendingCommands.size * 4)
    ) {
      const compacted: number[] = [];
      for (let i = this.queueHead; i < this.pendingQueue.length; i++) {
        const queuedId = this.pendingQueue[i];
        if (this.pendingCommands.has(queuedId)) compacted.push(queuedId);
      }
      this.pendingQueue = compacted;
      this.queueHead = 0;
    }
    return true;
  }

  rejectInFlight(error: RejectionErrorSource): void {
    const nextError = toErrorFactory(error);
    const inFlight = [...this.inFlightByReqId.values()];
    this.inFlightByReqId.clear();
    for (const command of inFlight) {
      command.timeout.clear();
      command.promise?.catch(() => {});
      command.reject(nextError());
    }

    if (this.currentCommand) {
      const current = this.currentCommand;
      this.currentCommand = null;
      current.timeout.clear();
      current.promise?.catch(() => {});
      current.reject(nextError());
    }
  }

  rejectAll(error: RejectionErrorSource): void {
    const nextError = toErrorFactory(error);
    const pending = [...this.pendingCommands.values()];
    this.pendingCommands.clear();
    this.pendingQueue = [];
    this.queueHead = 0;
    for (const command of pending) {
      command.timeout.clear();
      command.promise?.catch(() => {});
      command.reject(nextError());
    }
    this.rejectInFlight(nextError);
  }

  clearCurrent(error?: Error): void {
    if (this.currentCommand) {
      this.currentCommand.timeout.clear();
      if (error) this.currentCommand.reject(error);
      this.currentCommand = null;
    }
  }
}

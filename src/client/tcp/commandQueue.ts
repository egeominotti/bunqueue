import type { PendingCommand } from './types';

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

  rejectInFlight(error: Error): void {
    const inFlight = [...this.inFlightByReqId.values()];
    this.inFlightByReqId.clear();
    for (const command of inFlight) {
      command.timeout.clear();
      command.promise?.catch(() => {});
      command.reject(error);
    }

    if (this.currentCommand) {
      const current = this.currentCommand;
      this.currentCommand = null;
      current.timeout.clear();
      current.reject(error);
    }
  }

  rejectAll(error: Error): void {
    const pending = [...this.pendingCommands.values()];
    this.pendingCommands.clear();
    this.pendingQueue = [];
    this.queueHead = 0;
    for (const command of pending) {
      command.timeout.clear();
      command.promise?.catch(() => {});
      command.reject(error);
    }
    this.rejectInFlight(error);
  }

  clearCurrent(error?: Error): void {
    if (this.currentCommand) {
      this.currentCommand.timeout.clear();
      if (error) this.currentCommand.reject(error);
      this.currentCommand = null;
    }
  }
}

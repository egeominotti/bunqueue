import { AsyncLocalStorage } from 'node:async_hooks';
import { POSTGRES_OPERATION_ABORTED_ERROR } from '../../infrastructure/persistence/postgres/transactionRetry';

interface PostgresOperationScope {
  active: boolean;
}

interface QueuedAdmission {
  readonly resolve: () => void;
}

export type PostgresOperationPriority = 'normal' | 'critical';

export type PostgresSyncAdmission<T> =
  { readonly accepted: true; readonly value: T } | { readonly accepted: false };

/** Stop new PostgreSQL operations and drain work admitted before shutdown. */
export class PostgresOperationGate {
  private readonly scopes = new AsyncLocalStorage<PostgresOperationScope>();
  private accepting = true;
  private active = 0;
  private running = 0;
  private readonly queued: QueuedAdmission[] = [];
  private readonly criticalQueued: QueuedAdmission[] = [];
  private drainPromise: Promise<void> | null = null;
  private resolveDrain: (() => void) | null = null;

  constructor(
    private readonly maxConcurrent = Number.POSITIVE_INFINITY,
    private readonly maxQueued = Number.POSITIVE_INFINITY
  ) {}

  async run<T>(
    operation: () => Promise<T>,
    priority: PostgresOperationPriority = 'normal',
    signal?: AbortSignal
  ): Promise<T> {
    const parent = this.scopes.getStore();
    const nested = parent?.active === true;
    await this.admit(nested, priority, signal);
    const scope = { active: true };
    try {
      if (signal?.aborted) {
        throw new Error(POSTGRES_OPERATION_ABORTED_ERROR);
      }
      return await this.scopes.run(scope, operation);
    } finally {
      this.finish(scope, nested);
    }
  }

  runSync<T>(operation: () => T): T {
    const scope = this.enterSync();
    try {
      return this.scopes.run(scope, operation);
    } finally {
      this.finish(scope, true);
    }
  }

  tryRunSync<T>(operation: () => T): PostgresSyncAdmission<T> {
    if (!this.accepting && !this.scopes.getStore()?.active) return { accepted: false };
    return { accepted: true, value: this.runSync(operation) };
  }

  closeAndDrain(): Promise<void> {
    if (this.scopes.getStore()?.active) {
      throw new Error('Cannot shut down PostgreSQL from an active queue operation');
    }
    this.accepting = false;
    if (this.active === 0) return Promise.resolve();
    this.drainPromise ??= new Promise<void>((resolve) => {
      this.resolveDrain = resolve;
    });
    return this.drainPromise;
  }

  private async admit(
    nested: boolean,
    priority: PostgresOperationPriority,
    signal?: AbortSignal
  ): Promise<void> {
    if (!this.accepting && !this.scopes.getStore()?.active) {
      throw new Error('PostgreSQL queue manager is shutting down');
    }
    if (signal?.aborted) {
      throw new Error(POSTGRES_OPERATION_ABORTED_ERROR);
    }
    if (nested) {
      this.active++;
      return;
    }
    if (this.running < this.maxConcurrent) {
      this.running++;
      this.active++;
      return;
    }
    const queue = priority === 'critical' ? this.criticalQueued : this.queued;
    if (queue.length >= this.maxQueued) {
      throw new Error('PostgreSQL operation queue is saturated');
    }
    this.active++;
    await new Promise<void>((resolve, reject) => {
      let settled = false;
      const onAbort = () => {
        if (settled) return;
        settled = true;
        const idx = queue.indexOf(entry);
        if (idx === -1) return;
        queue.splice(idx, 1);
        this.active--;
        this.maybeResolveDrain();
        reject(new Error(POSTGRES_OPERATION_ABORTED_ERROR));
      };
      const entry: QueuedAdmission = {
        resolve: () => {
          if (settled) return;
          settled = true;
          signal?.removeEventListener('abort', onAbort);
          resolve();
        },
      };
      queue.push(entry);
      signal?.addEventListener('abort', onAbort, { once: true });
    });
  }

  private enterSync(): PostgresOperationScope {
    if (!this.accepting && !this.scopes.getStore()?.active) {
      throw new Error('PostgreSQL queue manager is shutting down');
    }
    this.active++;
    return { active: true };
  }

  private finish(scope: PostgresOperationScope, nested: boolean): void {
    scope.active = false;
    this.active--;
    if (!nested) {
      const next = this.criticalQueued.shift() ?? this.queued.shift();
      if (next) next.resolve();
      else this.running--;
    }
    this.maybeResolveDrain();
  }

  private maybeResolveDrain(): void {
    if (this.active !== 0) return;
    this.resolveDrain?.();
    this.resolveDrain = null;
  }
}

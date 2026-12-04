import type { JobId } from '../../domain/types/job';
import { assertDuration } from '../../shared/durations';
import { safeTimeout, type SafeTimer } from '../../shared/timers';
import type { PostgresJobProjection } from '../../infrastructure/persistence/postgres/readModels';

export { applyPostgresJobProjection } from './batchSnapshot';
export type { PostgresJobProjection } from '../../infrastructure/persistence/postgres/readModels';

interface PendingProjection {
  readonly queue: string;
  readonly generation: symbol;
}

export interface PostgresDirectProjectionTicket {
  readonly id: JobId;
  readonly queue: string;
  readonly generation: symbol;
  readonly supersedeSeq: number;
}

type ProjectionLoader = (
  requests: readonly { id: JobId; queue: string }[]
) => Promise<ReadonlyMap<JobId, PostgresJobProjection>>;
/**
 * `ownWrite`: a direct refresh after this broker committed a change to the job, whose
 * caller already invalidated the requested `queue`.
 */
type ProjectionApplier = (
  id: JobId,
  projection: PostgresJobProjection,
  ownWrite: boolean,
  queue: string
) => void;
type ProjectionReporter = (queue: string, id: JobId, error: unknown) => void;

/** Coalesced, generation-fenced repair of the local PostgreSQL read model. */
export class PostgresProjectionRefreshes {
  private static readonly MAX_ACTIVE_BATCHES = 2;
  private static readonly MAX_REQUESTS_PER_BATCH = 1_000;
  private readonly generations = new Map<JobId, symbol>();
  private readonly generationQueues = new Map<JobId, string>();
  private readonly pending = new Map<JobId, PendingProjection>();
  private readonly active = new Set<Promise<boolean>>();
  private supersedeSeq = 0;
  private unknownQueueCount = 0;
  private readonly queueSupersededAt = new Map<string, number>();
  private timer: SafeTimer | null = null;
  /** The armed timer is a failed batch's retry, which a fresh request may advance. */
  private retryArmed = false;
  private accepting = true;
  private started = false;

  constructor(
    private readonly load: ProjectionLoader,
    private readonly apply: ProjectionApplier,
    private readonly report: ProjectionReporter,
    private readonly retryDelayMs: number
  ) {
    assertDuration(retryDelayMs, 'PostgresProjectionRefreshes: retryDelayMs');
  }

  request(id: JobId, queue: string): void {
    if (!this.accepting) return;
    const generation = this.beginGeneration(id, queue);
    this.pending.set(id, { queue, generation });
    this.schedule(0);
  }

  beginDirect(id: JobId, queue: string): PostgresDirectProjectionTicket {
    const generation = this.beginGeneration(id, queue);
    this.pending.delete(id);
    return { id, queue, generation, supersedeSeq: this.supersedeSeq };
  }

  /**
   * Settle a still-current direct mutation whose committed row the caller applies now.
   * That row supersedes any failed refresh whose retry `beginDirect` dropped, so the
   * stale refresh error is cleared here instead of waiting for an unrelated later event.
   */
  consumeDirect(ticket: PostgresDirectProjectionTicket, resolvedQueue?: string): boolean {
    if (this.generations.get(ticket.id) !== ticket.generation) return false;
    const queue = ticket.queue || resolvedQueue || '';
    if (this.wasQueueSuperseded(ticket.queue, queue, ticket.supersedeSeq)) {
      this.endGeneration(ticket.id, ticket.generation);
      return false;
    }
    this.endGeneration(ticket.id, ticket.generation);
    this.report(queue, ticket.id, null);
    return true;
  }

  cancelDirect(ticket: PostgresDirectProjectionTicket): void {
    this.endGeneration(ticket.id, ticket.generation);
  }

  /** Drop older work after a claim or queue refresh installed authoritative state for `id`. */
  supersede(id: JobId): void {
    const queue = this.deleteGenerationQueue(id);
    this.pending.delete(id);
    this.generations.delete(id);
    this.report(queue, id, null);
  }

  /** `supersede` every job of `queue`, except those `keep` selects. */
  supersedeQueue(queue: string, keep: (id: JobId) => boolean = () => false): void {
    if (this.unknownQueueCount > 0) {
      this.queueSupersededAt.set(queue, ++this.supersedeSeq);
    }
    for (const [id, generationQueue] of this.generationQueues) {
      if (generationQueue === queue && !keep(id)) this.supersede(id);
    }
  }

  async refreshNow(id: JobId, queue: string, ownWrite = false): Promise<PostgresJobProjection> {
    const projections = await this.refreshManyNow([{ id, queue }], ownWrite);
    return projections.get(id) ?? { row: null, completion: null };
  }

  async refreshManyNow(
    requests: readonly { id: JobId; queue: string }[],
    ownWrite = false
  ): Promise<ReadonlyMap<JobId, PostgresJobProjection>> {
    let remaining = [...requests];
    const loaded = new Map<JobId, PostgresJobProjection>();
    for (let attempt = 0; attempt < 2 && remaining.length > 0; attempt++) {
      const generations = new Map<JobId, symbol>();
      for (const { id, queue } of remaining) {
        const generation = this.beginGeneration(id, queue);
        this.pending.delete(id);
        generations.set(id, generation);
      }
      const startedSeq = this.supersedeSeq;
      try {
        const projections = await this.load(remaining);
        const invalidated: typeof remaining = [];
        for (const request of remaining) {
          const projection = projections.get(request.id) ?? { row: null, completion: null };
          loaded.set(request.id, projection);
          const resolvedQueue =
            request.queue || projection.row?.job.queue || projection.completion?.queue || '';
          const current = this.generations.get(request.id) === generations.get(request.id);
          if (!current || this.wasQueueSuperseded(request.queue, resolvedQueue, startedSeq)) {
            if (current) this.endGeneration(request.id, generations.get(request.id));
            invalidated.push({ id: request.id, queue: resolvedQueue });
            continue;
          }
          this.apply(request.id, projection, ownWrite, resolvedQueue);
          this.report(resolvedQueue, request.id, null);
          this.endGeneration(request.id, generations.get(request.id));
        }
        remaining = invalidated;
      } catch (error) {
        for (const { id, queue } of remaining) {
          const generation = generations.get(id);
          if (this.generations.get(id) === generation) {
            this.report(queue, id, error);
            this.endGeneration(id, generation);
          }
        }
        throw error;
      }
    }
    for (const { id, queue } of remaining) this.request(id, queue);
    return loaded;
  }

  start(): void {
    if (!this.accepting || this.started) return;
    this.started = true;
    this.schedule(0);
  }

  close(): void {
    this.accepting = false;
    this.pending.clear();
    this.generations.clear();
    this.generationQueues.clear();
    this.unknownQueueCount = 0;
    this.queueSupersededAt.clear();
    this.timer?.clear();
    this.timer = null;
    this.retryArmed = false;
  }

  async drain(): Promise<void> {
    await Promise.all([...this.active]);
  }

  private schedule(delayMs: number): void {
    if (
      !this.accepting ||
      !this.started ||
      this.active.size >= PostgresProjectionRefreshes.MAX_ACTIVE_BATCHES ||
      this.pending.size === 0
    ) {
      return;
    }
    if (this.timer) {
      // A fresh request never waits behind a failed batch's retry: it runs now, and
      // the failed requests ride along in the same batch (one query, no extra load).
      if (delayMs > 0 || !this.retryArmed) return;
      this.timer.clear();
    }
    this.retryArmed = delayMs > 0;
    this.timer = safeTimeout(() => {
      this.timer = null;
      this.retryArmed = false;
      const execution = this.runBatch();
      this.active.add(execution);
      void execution.then((retry) => {
        this.active.delete(execution);
        this.schedule(retry ? this.retryDelayMs : 0);
      });
    }, delayMs);
  }

  private async runBatch(): Promise<boolean> {
    const batch = [...this.pending.entries()].slice(
      0,
      PostgresProjectionRefreshes.MAX_REQUESTS_PER_BATCH
    );
    for (const [id] of batch) this.pending.delete(id);
    if (batch.length === 0) return false;
    const startedSeq = this.supersedeSeq;
    try {
      const projections = await this.load(batch.map(([id, { queue }]) => ({ id, queue })));
      for (const [id, request] of batch) {
        if (this.generations.get(id) !== request.generation) continue;
        const projection = projections.get(id) ?? { row: null, completion: null };
        const resolvedQueue =
          request.queue || projection.row?.job.queue || projection.completion?.queue || '';
        if (this.wasQueueSuperseded(request.queue, resolvedQueue, startedSeq)) {
          this.report(resolvedQueue, id, null);
          this.endGeneration(id, request.generation);
          continue;
        }
        this.apply(id, projection, false, resolvedQueue);
        this.report(resolvedQueue, id, null);
        this.endGeneration(id, request.generation);
      }
      return false;
    } catch (error) {
      for (const [id, request] of batch) {
        if (this.generations.get(id) === request.generation && this.accepting) {
          this.pending.set(id, request);
          this.report(request.queue, id, error);
        } else {
          this.endGeneration(id, request.generation);
        }
      }
      return true;
    }
  }

  has(id: JobId): boolean {
    return this.generations.has(id);
  }

  private wasQueueSuperseded(
    requestedQueue: string,
    resolvedQueue: string,
    startedSeq: number
  ): boolean {
    if (requestedQueue !== '') return false;
    if (resolvedQueue !== '') return (this.queueSupersededAt.get(resolvedQueue) ?? 0) > startedSeq;
    return this.supersedeSeq > startedSeq;
  }

  private beginGeneration(id: JobId, queue: string): symbol {
    const generation = Symbol();
    this.generations.set(id, generation);
    const prev = this.generationQueues.get(id);
    if (prev === '' && queue !== '') this.decrementUnknownQueueCount();
    else if (prev !== '' && queue === '') this.unknownQueueCount++;
    this.generationQueues.set(id, queue);
    return generation;
  }

  private endGeneration(id: JobId, generation: symbol | undefined): void {
    if (generation && this.generations.get(id) === generation && !this.pending.has(id)) {
      this.generations.delete(id);
      this.deleteGenerationQueue(id);
    }
  }

  private deleteGenerationQueue(id: JobId): string {
    const prev = this.generationQueues.get(id);
    if (prev === undefined) return '';
    this.generationQueues.delete(id);
    if (prev === '') this.decrementUnknownQueueCount();
    return prev;
  }

  private decrementUnknownQueueCount(): void {
    this.unknownQueueCount--;
    if (this.unknownQueueCount === 0) this.queueSupersededAt.clear();
  }
}

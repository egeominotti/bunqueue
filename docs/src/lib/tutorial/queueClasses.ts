import { TutorialBroker, UnrecoverableError } from './runtime';
import type * as T from './types';

type Job<D = unknown> = T.TutorialJobHandle<D>;
type Opts = T.TutorialJobOptions;
type WOpts = T.TutorialWorkerOptions;
type FlowIn = {
  name: string;
  queueName: string;
  data?: unknown;
  opts?: Opts;
  children?: FlowIn[];
};

export function createQueueClasses(b: TutorialBroker) {
  class Worker<D = unknown, R = unknown> {
    private readonly rec;
    constructor(q: string, fn: (job: Job<D>) => R | Promise<R>, opts?: WOpts) {
      this.rec = b.registerWorker(q, fn as never, opts);
    }
    on(ev: 'completed' | 'failed' | 'progress', cb: (...a: unknown[]) => void): this {
      this.rec.subs.push([ev, cb]);
      return this;
    }
    close = async () => {
      this.rec.closed = true;
    };
  }

  class QueueEvents {
    private readonly mine: Array<{ q: string; ev: string; fn: (p: unknown) => void }> = [];
    constructor(readonly queueName: string) {}
    on(
      ev: 'completed' | 'failed' | 'progress' | 'delayed' | 'stream',
      fn: (p: unknown) => void
    ): this {
      const s = { q: this.queueName, ev, fn };
      b.qSubs.add(s);
      this.mine.push(s);
      return this;
    }
    close = async () => {
      for (const s of this.mine.splice(0)) b.qSubs.delete(s);
    };
  }

  class FlowProducer {
    async add(input: FlowIn): Promise<{ job: Job; children?: unknown[] }> {
      const build = (n: FlowIn, parentId?: string): { job: Job; children?: unknown[] } => {
        const kids = n.children ?? [];
        const job = b.addJob(n.queueName, n.name, n.data ?? {}, n.opts, {
          parentId,
          pending: kids.length,
        });
        return kids.length ? { job, children: kids.map((c) => build(c, job.id)) } : { job };
      };
      return build(input);
    }
    close = async () => {};
  }

  return { Worker, QueueEvents, FlowProducer, UnrecoverableError };
}

export function snapshotJobViews(b: TutorialBroker): T.TutorialJobView[] {
  return [...b.jobs.values()].map((j) => ({
    id: j.id,
    queue: j.queueName,
    name: j.name,
    state: j.state,
    priority: j.priority,
    attemptsMade: j.attemptsMade,
    maxAttempts: Math.max(1, j.opts.attempts ?? 1),
    progress: j.progress,
    groupId: j.groupId,
    tags: [...j.tags],
    weight: j.weight,
    delay: j.opts.delay || undefined,
    processedBy: j.processedBy,
    result: j.returnvalue,
    failedReason: j.failedReason,
    logs: [...j.logs],
  }));
}

export function snapshotStreams(b: TutorialBroker): Record<string, string[]> {
  const out: Record<string, string[]> = {};
  for (const j of b.jobs.values()) {
    if (j.chunks.length) {
      out[j.id] = j.chunks.map((c) =>
        typeof c.data === 'string' ? c.data : JSON.stringify(c.data)
      );
    }
  }
  return out;
}

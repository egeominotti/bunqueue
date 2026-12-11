import type * as T from './types';

type Job<D = unknown> = T.TutorialJobHandle<D>;
type Opts = T.TutorialJobOptions;
type WOpts = T.TutorialWorkerOptions;

export class UnrecoverableError extends Error {
  constructor(message = 'Unrecoverable error') {
    super(message);
    this.name = 'UnrecoverableError';
  }
}

export interface JobRec extends Job {
  state: T.TutorialJobState;
  parentId?: string;
  pending: number;
  childResults: Record<string, unknown>;
  seq: number;
  runAt: number;
  chunks: T.TutorialStreamChunk[];
  wake: Set<() => void>;
}

export interface QueueState {
  paused: boolean;
  rate?: [max: number, dur: number, tokens: number, at: number];
  dedup: Map<string, [jobId: string, exp: number]>;
  scheds: Map<string, ReturnType<typeof setInterval>>;
  dlq: Array<{ job: Job; enteredAt: number; reason: string; error: string }>;
  groups: Map<string, number>;
}

type WRec = {
  name: string;
  queue: string;
  fn: (j: Job) => unknown;
  opts: WOpts;
  active: number;
  closed: boolean;
  subs: Array<[string, (...a: unknown[]) => void]>;
};

export class TutorialBroker {
  readonly jobs = new Map<string, JobRec>();
  readonly queues = new Map<string, QueueState>();
  readonly workers = new Set<WRec>();
  readonly qSubs = new Set<{ q: string; ev: string; fn: (p: unknown) => void }>();
  readonly events: string[] = [];
  private seq = 0;
  private wSeq = 0;

  constructor(
    readonly clock: T.TutorialClock,
    readonly onChange: () => void
  ) {}

  ensureQ(n: string): QueueState {
    return (
      this.queues.get(n) ??
      this.queues
        .set(n, { paused: false, dedup: new Map(), scheds: new Map(), dlq: [], groups: new Map() })
        .get(n)!
    );
  }

  emit(q: string, ev: string, payload: unknown, wArgs?: unknown[]): void {
    this.events.push(`${q}:${ev}`);
    for (const s of this.qSubs) if (s.q === q && s.ev === ev) s.fn(payload);
    if (wArgs)
      for (const w of this.workers)
        if (w.queue === q) for (const [e, fn] of w.subs) if (e === ev) fn(...wArgs);
    this.onChange();
  }

  wakeAll(j: JobRec): void {
    for (const w of j.wake) w();
    j.wake.clear();
  }

  delayJob(j: JobRec, ms: number): void {
    j.state = 'delayed';
    j.runAt = this.clock.now() + ms;
    this.emit(j.queueName, 'delayed', { jobId: j.id, delay: ms });
    this.clock.setT(() => {
      if (j.state !== 'delayed') return;
      j.state = 'waiting';
      this.emit(j.queueName, 'waiting', { jobId: j.id });
      this.dispatch(j.queueName);
    }, ms);
  }

  addJob(
    q: string,
    name: string,
    data: unknown,
    opts: Opts = {},
    flow?: { parentId?: string; pending?: number }
  ): JobRec {
    const store = this.ensureQ(q);
    const now = this.clock.now();
    const dk = opts.deduplication?.id;
    const hit = dk ? store.dedup.get(dk) : undefined;
    if (hit && hit[1] > now && this.jobs.has(hit[0])) {
      this.emit(q, 'duplicated', { jobId: hit[0] });
      return this.jobs.get(hit[0])!;
    }
    const id = opts.jobId ?? String(++this.seq);
    const delay = Math.max(0, opts.delay ?? 0);
    const grp = opts.group?.id ?? opts.groupId;
    const job: JobRec = {
      id,
      name,
      queueName: q,
      data,
      opts,
      state: delay > 0 ? 'delayed' : 'waiting',
      parentId: flow?.parentId,
      pending: flow?.pending ?? 0,
      childResults: {},
      priority: opts.priority ?? 0,
      seq: ++this.seq,
      runAt: now + delay,
      attemptsMade: 0,
      progress: 0,
      groupId: grp !== undefined ? String(grp) : undefined,
      tags: opts.tags ? [...opts.tags] : [],
      weight: opts.weight && opts.weight > 0 ? Math.floor(opts.weight) : 1,
      logs: [],
      chunks: [],
      wake: new Set(),
      updateProgress: async (n) => {
        job.progress = Math.max(0, Math.min(100, Math.round(n)));
        this.emit(q, 'progress', { jobId: id, data: job.progress }, [job, job.progress]);
      },
      log: async (m) => {
        job.logs.push(String(m));
        this.onChange();
      },
      stream: async (d, o) => {
        const c = {
          seq: job.chunks.length + 1,
          event: o?.event ?? 'chunk',
          data: d,
          timestamp: this.clock.now(),
        };
        job.chunks.push(c);
        this.wakeAll(job);
        this.emit(q, 'stream', { jobId: id, ...c });
        return c;
      },
      getChildrenValues: async <R = unknown>() => ({ ...job.childResults }) as Record<string, R>,
      waitUntilFinished: async () => {
        while (job.state !== 'completed' && job.state !== 'dlq' && !this.clock.disposed()) {
          await new Promise<void>((r) => job.wake.add(r));
        }
        if (job.state === 'dlq') throw new Error(job.failedReason ?? 'Job failed');
        return job.returnvalue;
      },
    };
    this.jobs.set(id, job);
    if (dk) store.dedup.set(dk, [id, now + (opts.deduplication?.ttl ?? 60_000)]);
    if (delay > 0) this.delayJob(job, delay);
    else {
      this.emit(q, 'waiting', { jobId: id });
      this.dispatch(q);
    }
    return job;
  }

  registerWorker(q: string, fn: (j: Job) => unknown, opts: WOpts = {}): WRec {
    this.ensureQ(q);
    const rec: WRec = {
      name: opts.name ?? `w-${++this.wSeq}`,
      queue: q,
      fn,
      opts,
      active: 0,
      closed: false,
      subs: [],
    };
    this.workers.add(rec);
    this.dispatch(q);
    return rec;
  }

  dispatch(q: string): void {
    const store = this.queues.get(q);
    if (this.clock.disposed() || !store || store.paused) return;
    const now = this.clock.now();
    for (const w of this.workers) {
      if (w.closed || w.queue !== q) continue;
      const tags = w.opts.tags ?? [];
      let batchOpened = false;
      while (w.active < (w.opts.concurrency ?? 1)) {
        const ready = [...this.jobs.values()]
          .filter(
            (j) =>
              j.queueName === q &&
              j.state === 'waiting' &&
              !j.pending &&
              j.runAt <= now &&
              j.tags.every((t) => tags.includes(t))
          )
          .sort((a, b) => b.priority - a.priority || a.seq - b.seq);
        if (!batchOpened && ready.length < (w.opts.minWaiting ?? 0)) break;
        batchOpened = true;
        const seen = new Set<string>();
        let cur: JobRec | undefined;
        let soonest = Infinity;
        for (const j of ready) {
          const g = j.groupId;
          const cap = w.opts.group?.concurrency ?? 1;
          if (g && (seen.has(g) || (seen.add(g), (store.groups.get(g) ?? 0) >= cap))) continue;
          const rem = (w.opts.minWaitMs ?? 0) - (now - j.runAt);
          if (rem > 0) soonest = Math.min(soonest, rem);
          else {
            cur = j;
            break;
          }
        }
        if (!cur) {
          if (soonest < Infinity) this.clock.setT(() => this.dispatch(q), Math.max(5, soonest));
          break;
        }
        if (store.rate) {
          const r = store.rate;
          const rate = r[0] / r[1];
          r[2] = Math.min(r[0], r[2] + Math.max(0, now - r[3]) * rate);
          r[3] = now;
          const need = Math.min(cur.weight, r[0]);
          if (r[2] + 1e-6 < need) {
            this.clock.setT(() => this.dispatch(q), Math.max(5, Math.ceil((need - r[2]) / rate)));
            break;
          }
          r[2] = Math.max(0, r[2] - need);
        }
        const job = cur;
        job.state = 'active';
        job.processedBy = w.name;
        w.active++;
        if (job.groupId) store.groups.set(job.groupId, (store.groups.get(job.groupId) ?? 0) + 1);
        this.emit(q, 'active', { jobId: job.id });
        Promise.resolve()
          .then(() => w.fn(job))
          .then(
            (res) => this.settle(w, store, job, true, res),
            (err: unknown) => this.settle(w, store, job, false, err)
          );
      }
    }
  }

  private settle(w: WRec, store: QueueState, j: JobRec, ok: boolean, val: unknown): void {
    if (this.clock.disposed()) return;
    w.active = Math.max(0, w.active - 1);
    if (j.groupId) {
      const n = (store.groups.get(j.groupId) ?? 1) - 1;
      n > 0 ? store.groups.set(j.groupId, n) : store.groups.delete(j.groupId);
    }
    if (ok) {
      j.state = 'completed';
      j.returnvalue = val;
      this.wakeAll(j);
      const p = j.parentId ? this.jobs.get(j.parentId) : undefined;
      if (p) {
        p.childResults[`${j.queueName}:${j.id}`] = val;
        if (--p.pending <= 0) this.dispatch(p.queueName);
      }
      this.emit(j.queueName, 'completed', { jobId: j.id, returnvalue: val }, [j, val]);
    } else {
      const err = val instanceof Error ? val : new Error(String(val));
      j.attemptsMade++;
      j.failedReason = err.message;
      this.emit(j.queueName, 'failed', { jobId: j.id, failedReason: err.message }, [j, err]);
      const fatal = err instanceof UnrecoverableError;
      if (fatal || j.attemptsMade >= Math.max(1, j.opts.attempts ?? 1)) {
        j.state = 'dlq';
        this.wakeAll(j);
        const reason = fatal ? 'explicit_fail' : 'max_attempts_exceeded';
        store.dlq.push({ job: j, enteredAt: this.clock.now(), reason, error: err.message });
        this.onChange();
      } else {
        const bo = j.opts.backoff;
        const base = typeof bo === 'number' ? bo : (bo?.delay ?? 20);
        const exp = typeof bo === 'object' && bo?.type === 'exponential';
        const ms = exp ? base * 2 ** (j.attemptsMade - 1) : base;
        ms > 0 ? this.delayJob(j, ms) : (j.state = 'waiting');
      }
    }
    this.dispatch(j.queueName);
  }

  dispose(): void {
    for (const w of this.workers) w.closed = true;
    for (const j of this.jobs.values()) this.wakeAll(j);
  }
}

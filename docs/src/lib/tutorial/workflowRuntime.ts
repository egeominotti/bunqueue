import { TutorialBroker, UnrecoverableError } from './runtime';
import type * as T from './types';

type Job<D = unknown> = T.TutorialJobHandle<D>;
type Opts = T.TutorialJobOptions;
type Wf = T.TutorialWorkflowView;
type Ctx = {
  input: unknown;
  steps: Record<string, unknown>;
  signals: Record<string, unknown>;
  executionId: string;
};
type Node =
  | { type: 'step'; name: string; fn: (c: Ctx) => unknown; compensate?: (c: Ctx) => unknown }
  | { type: 'waitFor'; event: string };
type Exec = {
  view: Wf;
  nodes: Node[];
  input: unknown;
  idx: number;
  waiters: Array<(v: Wf) => void>;
};
const isDone = (s?: string) => !s || s === 'completed' || s === 'dlq';

export function createWorkflowRuntime(b: TutorialBroker) {
  const { jobs, clock } = b;
  const execs = new Map<string, Exec>();
  let wfSeq = 0;

  class Queue<D = unknown> {
    private readonly q;
    constructor(readonly name: string) {
      this.q = b.ensureQ(name);
    }
    async add(name: string, data: D, opts?: Opts): Promise<Job<D>> {
      if (opts?.repeat)
        await this.upsertJobScheduler(opts.jobId ?? `repeat:${name}`, opts.repeat, {
          name,
          data,
          opts: { ...opts, repeat: undefined },
        });
      return b.addJob(this.name, name, data, opts) as Job<D>;
    }
    addBulk = (items: Array<{ name: string; data: D; opts?: Opts }>) =>
      Promise.all(items.map((x) => this.add(x.name, x.data, x.opts)));
    getJob = async (id: string) =>
      jobs.get(id)?.queueName === this.name ? (jobs.get(id) as Job<D>) : null;
    getJobState = async (id: string) =>
      jobs.get(id)?.queueName === this.name ? jobs.get(id)!.state : 'unknown';
    getJobCounts = async () => {
      const c = { waiting: 0, delayed: 0, active: 0, completed: 0, failed: 0, dlq: 0 };
      for (const j of jobs.values()) if (j.queueName === this.name) c[j.state]++;
      c.failed = c.dlq;
      return c;
    };
    getDlq = () => [...this.q.dlq];
    retryDlq = () => {
      const list = this.q.dlq.splice(0);
      for (const { job } of list) {
        const j = jobs.get(job.id);
        if (!j) continue;
        j.state = 'waiting';
        j.attemptsMade = 0;
        j.failedReason = undefined;
        j.runAt = clock.now();
      }
      if (list.length) {
        b.emit(this.name, 'dlq-retried', { count: list.length });
        b.dispatch(this.name);
      }
      return list.length;
    };
    purgeDlq = () => {
      const n = this.q.dlq.splice(0).length;
      b.emit(this.name, 'dlq-purged', { count: n });
      return n;
    };
    pause = () => {
      this.q.paused = true;
      b.emit(this.name, 'paused', {});
    };
    resume = () => {
      this.q.paused = false;
      b.emit(this.name, 'resumed', {});
      b.dispatch(this.name);
    };
    drain = () => {
      for (const [id, j] of jobs)
        if (j.queueName === this.name && (j.state === 'waiting' || j.state === 'delayed'))
          jobs.delete(id);
      b.emit(this.name, 'drained', {});
    };
    setGlobalRateLimit = (max: number, dur = 1000) => {
      this.q.rate = [Math.max(1, max), Math.max(10, dur), max, clock.now()];
      b.dispatch(this.name);
    };
    upsertJobScheduler = async (
      id: string,
      opts: { every?: number; pattern?: string; limit?: number; immediately?: boolean },
      tpl?: { name?: string; data?: unknown; opts?: Opts }
    ) => {
      clock.clear(this.q.scheds.get(id));
      const ms = Math.max(15, opts.every ?? 35);
      const limit = opts.limit ?? 10;
      let count = 0;
      const fire = () => {
        if (clock.disposed() || count >= limit) return clock.clear(this.q.scheds.get(id));
        b.addJob(this.name, tpl?.name ?? id, tpl?.data ?? {}, tpl?.opts ?? {});
        if (++count >= limit) clock.clear(this.q.scheds.get(id));
      };
      if (opts.immediately) fire();
      if (count < limit) this.q.scheds.set(id, clock.setI(fire, ms));
      return { id, name: tpl?.name ?? id, next: clock.now() + ms, ...opts, limit };
    };
    getJobStream = async (id: string) => {
      const j = jobs.get(id);
      const { state = 'unknown', returnvalue: result, failedReason: error } = j ?? {};
      return { chunks: j ? [...j.chunks] : [], closed: isDone(j?.state), state, result, error };
    };
    async *streamJob(id: string): AsyncGenerator<T.TutorialStreamEvent> {
      const j = jobs.get(id);
      for (let i = 0; j && !clock.disposed();) {
        while (i < j.chunks.length) yield { type: 'chunk', ...j.chunks[i++]! };
        if (isDone(j.state)) {
          const { id: jobId, state, returnvalue: result, failedReason: error } = j;
          yield { type: 'done', jobId, state, result, error };
          return;
        }
        await new Promise<void>((r) => j.wake.add(r));
      }
    }
    getDeduplicationJobId = async (k: string) => {
      const e = this.q.dedup.get(k);
      return e && e[1] > clock.now() ? e[0] : null;
    };
    removeDeduplicationKey = async (k: string) => this.q.dedup.delete(k);
    close = async () => {};
  }

  class Bunqueue<D = unknown, R = unknown> {
    readonly queue: Queue<D>;
    private readonly rec;
    constructor(
      name: string,
      opts: {
        processor?: (j: Job<D>) => R | Promise<R>;
        routes?: Record<string, (j: Job<D>) => R | Promise<R>>;
        concurrency?: number;
      } = {}
    ) {
      this.queue = new Queue<D>(name);
      this.rec = b.registerWorker(
        name,
        async (job) => {
          const j = job as Job<D>;
          if (!opts.routes) return opts.processor ? await opts.processor(j) : j.data;
          const h = opts.routes[job.name];
          if (!h) throw new UnrecoverableError(`No route registered for "${job.name}"`);
          return await h(j);
        },
        { concurrency: opts.concurrency ?? 1 }
      );
    }
    add = (name: string, data: D, opts?: Opts) => this.queue.add(name, data, opts);
    close = async () => ((this.rec.closed = true), await this.queue.close());
  }

  class Workflow {
    readonly nodes: Node[] = [];
    constructor(readonly name: string) {}
    step(name: string, fn: (c: Ctx) => unknown, opts?: { compensate?: (c: Ctx) => unknown }): this {
      return (this.nodes.push({ type: 'step', name, fn, compensate: opts?.compensate }), this);
    }
    waitFor(event: string): this {
      return (this.nodes.push({ type: 'waitFor', event }), this);
    }
  }

  class Engine {
    private readonly defs = new Map<string, Workflow>();
    register = (wf: Workflow): this => (this.defs.set(wf.name, wf), this);
    async start(name: string, input?: unknown) {
      const wf = this.defs.get(name);
      if (!wf) throw new Error(`Workflow "${name}" is not registered`);
      const id = `wf-${++wfSeq}`;
      const steps = wf.nodes.map((n) => ({
        name: n.type === 'step' ? n.name : `waitFor:${n.event}`,
        status: 'pending' as const,
      }));
      const exec: Exec = {
        view: { id, workflowName: name, state: 'running', steps, signals: {} },
        nodes: [...wf.nodes],
        input,
        idx: 0,
        waiters: [],
      };
      execs.set(id, exec);
      void this.runFrom(exec);
      await Promise.resolve();
      return { id, workflowName: name };
    }
    async signal(execId: string, event: string, payload?: unknown) {
      const e = execs.get(execId);
      if (!e) throw new Error(`Execution "${execId}" not found`);
      e.view.signals[event] = payload;
      if (e.view.state === 'waiting' && e.view.waitingFor === event) {
        if (e.view.steps[e.idx]) e.view.steps[e.idx]!.status = 'completed';
        e.view.waitingFor = undefined;
        e.view.state = 'running';
        e.idx++;
        await this.runFrom(e);
      }
    }
    getExecution = (id: string) => execs.get(id)?.view ?? null;
    waitForCompletion = (id: string): Promise<Wf> => {
      const e = execs.get(id);
      if (!e) return Promise.reject(new Error(`Execution "${id}" not found`));
      return ['completed', 'failed', 'cancelled'].includes(e.view.state)
        ? Promise.resolve(e.view)
        : new Promise((r) => e.waiters.push(r));
    };
    close = async () => {};

    private async runFrom(e: Exec) {
      const done = (state: Wf['state']) => {
        e.view.state = state;
        b.onChange();
        for (const w of e.waiters.splice(0)) w(e.view);
      };
      const ctx = (): Ctx => ({
        input: e.input,
        steps: Object.fromEntries(
          e.view.steps.filter((s) => s.status === 'completed').map((s) => [s.name, s.result])
        ),
        signals: { ...e.view.signals },
        executionId: e.view.id,
      });
      while (e.idx < e.nodes.length && !clock.disposed()) {
        const node = e.nodes[e.idx]!;
        const sv = e.view.steps[e.idx]!;
        if (node.type === 'waitFor') {
          if (node.event in e.view.signals) {
            sv.status = 'completed';
            e.idx++;
            continue;
          }
          e.view.state = 'waiting';
          e.view.waitingFor = node.event;
          sv.status = 'waiting';
          return b.onChange();
        }
        sv.status = 'running';
        b.onChange();
        try {
          sv.result = await node.fn(ctx());
          sv.status = 'completed';
          e.idx++;
        } catch (err) {
          sv.status = 'failed';
          sv.error = e.view.failureReason = err instanceof Error ? err.message : String(err);
          e.view.state = 'compensating';
          b.onChange();
          let rolled = false;
          let compErr = false;
          for (let j = e.idx - 1; j >= 0; j--) {
            const prev = e.nodes[j]!;
            if (
              prev.type === 'step' &&
              prev.compensate &&
              e.view.steps[j]!.status === 'completed'
            ) {
              try {
                await prev.compensate(ctx());
                e.view.steps[j]!.status = 'compensated';
                rolled = true;
              } catch (ce) {
                e.view.steps[j]!.status = 'failed';
                e.view.steps[j]!.error = ce instanceof Error ? ce.message : String(ce);
                compErr = true;
              }
            }
          }
          e.view.rollbackStatus = compErr ? 'failed' : rolled ? 'completed' : 'not-applicable';
          return done('failed');
        }
      }
      if (!clock.disposed()) done('completed');
    }
  }

  const getWorkflowViews = (): Wf[] =>
    [...execs.values()].map(({ view: v }) => ({
      ...v,
      steps: v.steps.map((s) => ({ ...s })),
      signals: { ...v.signals },
    }));

  return { Queue, Bunqueue, Workflow, Engine, getWorkflowViews };
}

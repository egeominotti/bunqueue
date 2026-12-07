import type { JobId } from '../types/job';
import type { HeapEntry } from '../types/priorityQueue';

export type PriorityQueueComparator = (left: HeapEntry, right: HeapEntry) => number;

const D = 4;
const scratchA: HeapEntry = {
  jobId: '' as JobId,
  priority: 0,
  runAt: 0,
  lifo: false,
  generation: 0n,
};
const scratchB: HeapEntry = {
  jobId: '' as JobId,
  priority: 0,
  runAt: 0,
  lifo: false,
  generation: 0n,
};

/** Parallel-array 4-ary heap storage with zero per-entry HeapEntry or BigInt allocations. */
export class PriorityHeapStorage {
  readonly jobId: JobId[] = [];
  readonly priority: number[] = [];
  readonly runAt: number[] = [];
  readonly lifo: number[] = [];
  readonly gen: number[] = [];
  order: (bigint | undefined)[] | null;

  constructor(
    private readonly customCompare: PriorityQueueComparator | null,
    hasOrder: boolean
  ) {
    this.order = hasOrder ? [] : null;
  }

  get length(): number {
    return this.jobId.length;
  }

  pushEntry(
    id: JobId,
    priority: number,
    runAt: number,
    lifo: boolean,
    gen: number,
    orderVal?: bigint
  ): void {
    this.jobId.push(id);
    this.priority.push(priority);
    this.runAt.push(runAt);
    this.lifo.push(lifo ? 1 : 0);
    this.gen.push(gen);
    if (this.order) this.order.push(orderVal);
    this.bubbleUp(this.jobId.length - 1);
  }

  removeTop(): void {
    const last = this.jobId.length - 1;
    if (last <= 0) {
      this.jobId.pop();
      this.priority.pop();
      this.runAt.pop();
      this.lifo.pop();
      this.gen.pop();
      this.order?.pop();
      return;
    }
    this.jobId[0] = this.jobId.pop()!;
    this.priority[0] = this.priority.pop()!;
    this.runAt[0] = this.runAt.pop()!;
    this.lifo[0] = this.lifo.pop()!;
    this.gen[0] = this.gen.pop()!;
    if (this.order) this.order[0] = this.order.pop();
    this.bubbleDown(0);
  }

  clear(): void {
    this.jobId.length = 0;
    this.priority.length = 0;
    this.runAt.length = 0;
    this.lifo.length = 0;
    this.gen.length = 0;
    if (this.order) this.order.length = 0;
  }

  compactLive(isLive: (id: JobId, gen: number) => boolean, resetGen: boolean): void {
    const len = this.jobId.length;
    if (len === 0) return;
    let w = 0;
    for (let r = 0; r < len; r++) {
      const id = this.jobId[r];
      const g = this.gen[r];
      if (isLive(id, g)) {
        this.jobId[w] = id;
        this.priority[w] = this.priority[r];
        this.runAt[w] = this.runAt[r];
        this.lifo[w] = this.lifo[r];
        this.gen[w] = resetGen ? 0 : g;
        if (this.order) this.order[w] = this.order[r];
        w++;
      }
    }
    this.jobId.length = w;
    this.priority.length = w;
    this.runAt.length = w;
    this.lifo.length = w;
    this.gen.length = w;
    if (this.order) this.order.length = w;
    for (let i = Math.floor((w - 2) / D); i >= 0; i--) this.bubbleDown(i);
  }

  private compareAt(i: number, j: number): number {
    if (this.customCompare) {
      scratchA.jobId = this.jobId[i];
      scratchA.priority = this.priority[i];
      scratchA.runAt = this.runAt[i];
      scratchA.lifo = this.lifo[i] === 1;
      scratchA.generation = BigInt(this.gen[i]);
      scratchA.groupFifoOrder = this.order?.[i];
      scratchB.jobId = this.jobId[j];
      scratchB.priority = this.priority[j];
      scratchB.runAt = this.runAt[j];
      scratchB.lifo = this.lifo[j] === 1;
      scratchB.generation = BigInt(this.gen[j]);
      scratchB.groupFifoOrder = this.order?.[j];
      return this.customCompare(scratchA, scratchB);
    }
    const pa = this.priority[i];
    const pb = this.priority[j];
    if (pa !== pb) return pb - pa;
    const la = this.lifo[i];
    const lb = this.lifo[j];
    if (la !== lb) return la !== 0 ? -1 : 1;
    const idA = this.jobId[i];
    const idB = this.jobId[j];
    if (la !== 0) return idB > idA ? 1 : idB < idA ? -1 : 0;
    const ra = this.runAt[i];
    const rb = this.runAt[j];
    if (ra !== rb) return ra - rb;
    return idA < idB ? -1 : idA > idB ? 1 : 0;
  }

  private bubbleUp(idx: number): void {
    while (idx > 0) {
      const parentIdx = Math.floor((idx - 1) / D);
      if (this.compareAt(idx, parentIdx) >= 0) break;
      this.swap(idx, parentIdx);
      idx = parentIdx;
    }
  }

  private bubbleDown(idx: number): void {
    const length = this.jobId.length;
    while (true) {
      const firstChild = D * idx + 1;
      if (firstChild >= length) break;
      let smallest = idx;
      const lastChild = Math.min(firstChild + D, length);
      for (let c = firstChild; c < lastChild; c++) {
        if (this.compareAt(c, smallest) < 0) smallest = c;
      }
      if (smallest === idx) break;
      this.swap(idx, smallest);
      idx = smallest;
    }
  }

  private swap(i: number, j: number): void {
    const id = this.jobId[i];
    this.jobId[i] = this.jobId[j];
    this.jobId[j] = id;
    const pr = this.priority[i];
    this.priority[i] = this.priority[j];
    this.priority[j] = pr;
    const ra = this.runAt[i];
    this.runAt[i] = this.runAt[j];
    this.runAt[j] = ra;
    const lf = this.lifo[i];
    this.lifo[i] = this.lifo[j];
    this.lifo[j] = lf;
    const gn = this.gen[i];
    this.gen[i] = this.gen[j];
    this.gen[j] = gn;
    if (this.order) {
      const or = this.order[i];
      this.order[i] = this.order[j];
      this.order[j] = or;
    }
  }
}

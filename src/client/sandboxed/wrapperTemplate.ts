/**
 * Wrapper Script Template for SandboxedWorker
 *
 * Emits the self-contained worker thread script with:
 * - Bidirectional IPC RPC (full BullMQ Job API + stream receipts)
 * - Cooperative AbortSignal passed as 2nd processor arg (`{ signal }`)
 * - ObservableLike processor return value resolution with abort auto-unsubscribe
 * - Typed control-flow error & stack serialization (UnrecoverableError, DelayedError,
 *   RateLimitError, WaitingError, WaitingChildrenError)
 * - Isolated result postMessage (non-cloneable results fail unrecoverably)
 */

export function buildWrapperCode(serializedPath: string): string {
  return `
// Sandboxed Worker Wrapper
const loaded = import(${serializedPath}).then((module) => {
  const fn = typeof module.default === 'function' ? module.default : module.default?.default ?? module.default;
  if (typeof fn !== 'function') {
    throw new TypeError('SandboxedWorker processor module must export a default function');
  }
  return fn;
});

const UNREC_SYM = Symbol.for('bunqueue.unrecoverable');
const pendingRpc = new Map();
const activeAborts = new Map();
let nextCallId = 1;

function classifyControlFlow(name) {
  if (name === 'DelayedError') return 'delayed';
  if (name === 'RateLimitError') return 'rateLimit';
  if (name === 'WaitingError') return 'waiting';
  if (name === 'WaitingChildrenError') return 'waitingChildren';
  return undefined;
}

function serializeErrorMeta(err) {
  const errorName = err instanceof Error && typeof err.name === 'string'
    ? err.name
    : (typeof err === 'object' && err !== null && typeof err.name === 'string' ? err.name : undefined);
  const stack = err instanceof Error && typeof err.stack === 'string'
    ? err.stack
    : (typeof err === 'object' && err !== null && typeof err.stack === 'string' ? err.stack : undefined);
  const unrecoverable = errorName === 'UnrecoverableError' ||
    (typeof err === 'object' && err !== null && err[UNREC_SYM] === true);
  const controlFlow = classifyControlFlow(errorName);
  const msg = typeof err === 'string' ? err : err instanceof Error ? err.message : String(err);
  return {
    error: msg,
    errorName,
    stack,
    ...(unrecoverable ? { unrecoverable: true } : {}),
    ...(controlFlow ? { controlFlow } : {}),
  };
}

function abortError(signal) {
  if (signal.reason instanceof Error) return signal.reason;
  const msg = typeof signal.reason === 'string' ? signal.reason : 'Job processing aborted';
  return new DOMException(msg, 'AbortError');
}

async function resolveValue(value, signal) {
  if (signal.aborted) {
    if (value && typeof value.catch === 'function') value.catch(() => undefined);
    throw abortError(signal);
  }
  if (typeof value !== 'object' || value === null || typeof value.subscribe !== 'function') {
    return await value;
  }
  return await new Promise((resolve, reject) => {
    let settled = false;
    let hasValue = false;
    let lastValue;
    let cleanup;
    let cleaned = false;
    const runCleanup = () => {
      if (cleaned || !cleanup) return;
      cleaned = true;
      try { cleanup(); } catch {}
    };
    const finish = (cb) => {
      if (settled) return;
      settled = true;
      signal.removeEventListener('abort', onAbort);
      cb();
      runCleanup();
    };
    const onAbort = () => finish(() => reject(abortError(signal)));
    signal.addEventListener('abort', onAbort, { once: true });
    try {
      const sub = value.subscribe({
        next(v) { hasValue = true; lastValue = v; },
        error(e) { finish(() => reject(e)); },
        complete() {
          finish(() => hasValue ? resolve(lastValue) : reject(new Error('Processor Observable completed without a value')));
        },
      });
      cleanup = typeof sub === 'function' ? sub : (sub && typeof sub.unsubscribe === 'function' ? () => sub.unsubscribe() : undefined);
      if (settled) runCleanup();
      else if (signal.aborted) onAbort();
    } catch (err) {
      finish(() => reject(err));
    }
  });
}

function createSandboxJob(job, deliveryId, isFailed, markFailed) {
  const rpc = (method, args = [], softReject = false) => {
    if (isFailed()) return Promise.reject(new Error('Job already failed'));
    const callId = nextCallId++;
    let observed = false;
    const promise = new Promise((resolve, reject) => {
      pendingRpc.set(callId, {
        jobId: job.id,
        deliveryId,
        resolve,
        reject: (err) => {
          if (softReject && !observed) resolve(undefined);
          else reject(err);
        },
      });
      self.postMessage({ type: 'rpc', jobId: job.id, callId, method, args });
    });
    if (softReject) {
      const origThen = promise.then.bind(promise);
      promise.then = (onFulfilled, onRejected) => {
        observed = true;
        return origThen(onFulfilled, onRejected);
      };
    }
    return promise;
  };
  const sandboxJob = {
    id: job.id,
    name: job.name,
    data: job.data,
    queue: job.queue,
    queueName: job.queueName ?? job.queue,
    attempts: job.attempts,
    attemptsMade: job.attemptsMade ?? job.attempts,
    attemptsStarted: job.attemptsStarted ?? job.attempts,
    opts: job.opts ?? {},
    token: job.token,
    timestamp: job.timestamp ?? Date.now(),
    delay: job.delay ?? 0,
    priority: job.priority ?? 0,
    parent: job.parent,
    parentKey: job.parentKey,
    parentId: job.parentId,
    processedBy: job.processedBy,
    stalledCounter: job.stalledCounter ?? 0,
    processedOn: job.processedOn,
    deduplicationId: job.deduplicationId,
    repeatJobKey: job.repeatJobKey,
    stacktrace: job.stacktrace ?? null,
    returnvalue: job.returnvalue,
    failedReason: job.failedReason,
    progress(value) {
      if (!isFailed()) self.postMessage({ type: 'progress', jobId: job.id, progress: value });
    },
    updateProgress(value) { return rpc('updateProgress', [value], true); },
    log(message) {
      if (!isFailed()) self.postMessage({ type: 'log', jobId: job.id, message });
      return Promise.resolve();
    },
    stream(data, opts) { return rpc('stream', [data, opts], true); },
    async updateData(data) {
      await rpc('updateData', [data]);
      sandboxJob.data = data;
    },
    extendLock(token, duration) { return rpc('extendLock', [token, duration]); },
    getState() { return rpc('getState', []); },
    isWaiting() { return rpc('isWaiting', []); },
    isActive() { return rpc('isActive', []); },
    isDelayed() { return rpc('isDelayed', []); },
    isCompleted() { return rpc('isCompleted', []); },
    isFailed() { return rpc('isFailed', []); },
    isWaitingChildren() { return rpc('isWaitingChildren', []); },
    getChildrenValues() { return rpc('getChildrenValues', []); },
    getFailedChildrenValues() { return rpc('getFailedChildrenValues', []); },
    getIgnoredChildrenFailures() { return rpc('getIgnoredChildrenFailures', []); },
    getDependencies(opts) { return rpc('getDependencies', [opts]); },
    getDependenciesCount(opts) { return rpc('getDependenciesCount', [opts]); },
    moveToDelayed(timestamp, token) { return rpc('moveToDelayed', [timestamp, token]); },
    moveToWait(token) { return rpc('moveToWait', [token]); },
    moveToWaitingChildren(token, opts) { return rpc('moveToWaitingChildren', [token, opts]); },
    moveToCompleted(returnValue, token) { return rpc('moveToCompleted', [returnValue, token]); },
    moveToFailed(err, token) {
      const meta = serializeErrorMeta(err);
      return rpc('moveToFailed', [meta, token]);
    },
    discard() {
      if (!isFailed()) void rpc('discard', []).catch(() => undefined);
    },
    changeDelay(delay) { return rpc('changeDelay', [delay]); },
    changePriority(opts) { return rpc('changePriority', [opts]); },
    promote() { return rpc('promote', []); },
    remove(opts) { return rpc('remove', [opts]); },
    retry(state, opts) { return rpc('retry', [state, opts]); },
    clearLogs(keepLogs) { return rpc('clearLogs', [keepLogs]); },
    removeChildDependency() { return rpc('removeChildDependency', []); },
    removeDeduplicationKey() { return rpc('removeDeduplicationKey', []); },
    removeUnprocessedChildren() { return rpc('removeUnprocessedChildren', []); },
    toJSON() { return rpc('toJSON', []); },
    asJSON() { return rpc('asJSON', []); },
    fail(error) {
      if (isFailed()) return;
      markFailed();
      self.postMessage({ type: 'fail', jobId: job.id, ...serializeErrorMeta(error) });
    },
  };
  return sandboxJob;
}

self.onmessage = async (event) => {
  const msg = event.data;
  if (!msg || typeof msg !== 'object') return;
  if (msg.type === 'rpc-result') {
    const entry = pendingRpc.get(msg.callId);
    if (!entry) return;
    pendingRpc.delete(msg.callId);
    if (msg.ok) entry.resolve(msg.value);
    else {
      const err = new Error(msg.error ?? 'RPC failed');
      if (typeof msg.errorName === 'string') err.name = msg.errorName;
      entry.reject(err);
    }
    return;
  }
  if (msg.type === 'abort') {
    const active = activeAborts.get(msg.jobId);
    if (active && (msg.deliveryId === undefined || active.deliveryId === msg.deliveryId)) {
      if (!active.ac.signal.aborted) active.ac.abort(msg.reason ?? 'Job cancelled');
    }
    return;
  }
  if (msg.type !== 'job') return;

  const job = msg.job;
  const ac = new AbortController();
  if (msg.abortedReason !== undefined) ac.abort(msg.abortedReason);
  activeAborts.set(job.id, { ac, deliveryId: msg.deliveryId });
  let failed = false;
  let result;
  let completed = false;
  try {
    const processor = await loaded;
    const sandboxJob = createSandboxJob(job, msg.deliveryId, () => failed, () => { failed = true; });
    const raw = processor(sandboxJob, { signal: ac.signal });
    result = await resolveValue(raw, ac.signal);
    completed = !failed;
  } catch (err) {
    if (!failed) {
      self.postMessage({ type: 'error', jobId: job.id, ...serializeErrorMeta(err) });
    }
  } finally {
    if (activeAborts.get(job.id)?.deliveryId === msg.deliveryId) {
      activeAborts.delete(job.id);
    }
    // Drop orphaned/unawaited RPC entries for this delivery without rejecting them so
    // fire-and-forget job.stream()/job.updateProgress()/job.discard() calls never crash the thread.
    for (const [cid, entry] of pendingRpc) {
      if (entry.jobId === job.id && entry.deliveryId === msg.deliveryId) pendingRpc.delete(cid);
    }
  }
  if (completed) {
    try {
      self.postMessage({ type: 'result', jobId: job.id, result });
    } catch (cloneErr) {
      const meta = serializeErrorMeta(cloneErr);
      self.postMessage({
        type: 'error',
        jobId: job.id,
        error: 'Job result is not cloneable: ' + meta.error,
        errorName: meta.errorName ?? 'DataCloneError',
        stack: meta.stack,
        unrecoverable: true,
      });
    }
  }
};

await loaded;
self.postMessage({ type: 'ready' });
`;
}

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

import { WRAPPER_RESOLVE_CODE } from './wrapperResolveTemplate';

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
${WRAPPER_RESOLVE_CODE}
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
  const resolvedPrefix = typeof job.prefix === 'string' && job.prefix.length > 0 ? job.prefix : 'bull';
  const resolvedQueueName = typeof job.queueName === 'string' ? job.queueName : typeof job.queue === 'string' ? job.queue : '';
  const resolvedQualified = job.queueQualifiedName ?? (resolvedQueueName.startsWith(resolvedPrefix + ':') ? resolvedQueueName : resolvedPrefix + ':' + resolvedQueueName);
  let currentProgress = job.progress ?? 0;
  const sandboxJob = {
    id: job.id,
    name: job.name,
    data: job.data,
    queue: job.queue,
    queueName: resolvedQueueName,
    prefix: resolvedPrefix,
    queueQualifiedName: resolvedQualified,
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
    finishedOn: job.finishedOn,
    deduplicationId: job.deduplicationId,
    debounceId: job.debounceId,
    repeatJobKey: job.repeatJobKey,
    gid: job.gid,
    deferredFailure: job.deferredFailure,
    stacktrace: job.stacktrace ?? null,
    returnvalue: job.returnvalue,
    returnValue: job.returnValue !== undefined ? job.returnValue : job.returnvalue,
    failedReason: job.failedReason,
    progress(value) {
      if (!isFailed()) {
        currentProgress = value;
        self.postMessage({ type: 'progress', jobId: job.id, progress: value });
      }
    },
    updateProgress(value) {
      if (!isFailed()) currentProgress = value;
      return rpc('updateProgress', [value], true);
    },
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
    moveToDelayed(timestamp, token, opts) { return rpc('moveToDelayed', [timestamp, token, opts]); },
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
    asJSONSandbox() { return rpc('asJSONSandbox', []); },
    toFlowEntry(parentKeyOpts) {
      const jobData = {
        id: sandboxJob.id,
        name: sandboxJob.name,
        data: JSON.stringify(sandboxJob.data),
        opts: JSON.stringify(sandboxJob.opts),
        progress: typeof currentProgress === 'object' && currentProgress !== null ? JSON.stringify(currentProgress) : String(currentProgress ?? 0),
        delay: String(sandboxJob.delay),
        timestamp: String(sandboxJob.timestamp),
        attemptsMade: String(sandboxJob.attemptsMade),
        stacktrace: sandboxJob.stacktrace ? JSON.stringify(sandboxJob.stacktrace) : null,
        returnvalue: sandboxJob.returnvalue === undefined ? undefined : JSON.stringify(sandboxJob.returnvalue),
        failedReason: sandboxJob.failedReason,
        processedOn: sandboxJob.processedOn === undefined ? undefined : String(sandboxJob.processedOn),
        parentKey: sandboxJob.parentKey,
        ...(sandboxJob.gid !== undefined ? { gid: sandboxJob.gid } : {}),
        ...(sandboxJob.deferredFailure !== undefined ? { deferredFailure: sandboxJob.deferredFailure } : {}),
      };
      return {
        jobData,
        jobId: sandboxJob.id,
        prefix: sandboxJob.prefix,
        queueName: sandboxJob.queueName,
        ...(parentKeyOpts !== undefined ? { parentKeyOpts } : {}),
      };
    },
    fail(error) {
      if (isFailed()) return;
      markFailed();
      self.postMessage({ type: 'fail', jobId: job.id, ...serializeErrorMeta(error) });
    },
  };
  return { sandboxJob, checkpoint: (v) => rpc('checkpointResult', [v], true) };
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
    const { sandboxJob, checkpoint } = createSandboxJob(
      job,
      msg.deliveryId,
      () => failed,
      () => { failed = true; }
    );
    const raw = processor(sandboxJob, { signal: ac.signal });
    result = await resolveValue(
      raw,
      ac.signal,
      (v) => { sandboxJob.returnvalue = v; sandboxJob.returnValue = v; },
      checkpoint
    );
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

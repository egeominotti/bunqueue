/**
 * Observable/Promise resolution snippet injected into the SandboxedWorker thread wrapper.
 * Serializes `onCheckpoint(v)` emissions strictly in FIFO order and drains the chain
 * before settling (`complete`, `error`, or `abort`) so ACK/FAIL never races a checkpoint.
 */

export const WRAPPER_RESOLVE_CODE = `
function drainCheckpoint(chain, timeoutMs) {
  let timer;
  return Promise.race([
    chain,
    new Promise((res) => {
      timer = setTimeout(res, timeoutMs);
    }),
  ]).finally(() => {
    if (timer !== undefined) clearTimeout(timer);
  });
}

async function resolveValue(value, signal, onEmit, onCheckpoint) {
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
    let checkpointChain = Promise.resolve();
    const runCleanup = () => {
      if (cleaned || !cleanup) return;
      cleaned = true;
      try { cleanup(); } catch {}
    };
    const settleAfterDrain = (cb) => {
      if (settled) return;
      settled = true;
      signal.removeEventListener('abort', onAbort);
      runCleanup();
      void drainCheckpoint(checkpointChain, 5000).then(cb, cb);
    };
    const onAbort = () => settleAfterDrain(() => reject(abortError(signal)));
    signal.addEventListener('abort', onAbort, { once: true });
    try {
      const sub = value.subscribe({
        next(v) {
          if (settled) return;
          hasValue = true;
          lastValue = v;
          if (onEmit) { try { onEmit(v); } catch {} }
          if (onCheckpoint) {
            checkpointChain = checkpointChain
              .then(() => onCheckpoint(v))
              .then(() => undefined, () => undefined);
          }
        },
        error(e) { settleAfterDrain(() => reject(e)); },
        complete() {
          settleAfterDrain(() =>
            hasValue ? resolve(lastValue) : reject(new Error('Processor Observable completed without a value'))
          );
        },
      });
      cleanup = typeof sub === 'function' ? sub : (sub && typeof sub.unsubscribe === 'function' ? () => sub.unsubscribe() : undefined);
      if (settled) runCleanup();
      else if (signal.aborted) onAbort();
    } catch (err) {
      settleAfterDrain(() => reject(err));
    }
  });
}
`;

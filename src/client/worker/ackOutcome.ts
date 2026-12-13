import { jobId } from '../../domain/types/job';
import { hasActiveKeepJobs, type KeepJobsPolicy } from '../../domain/types/jobs/retention';
import { ConnectionClosedError } from '../errors';
import { getSharedManager } from '../manager';
import { isClientClosedError } from '../tcp/errors';
import type { PendingAck, TcpConnection } from './types';

interface AckEntry {
  readonly id: string;
}

const EMPTY_IGNORED: ReadonlySet<number> = new Set();

function record(value: unknown): Record<string, unknown> | null {
  return typeof value === 'object' && value !== null && !Array.isArray(value)
    ? (value as Record<string, unknown>)
    : null;
}

function validatedIndices(value: unknown, size: number): number[] {
  if (!Array.isArray(value)) throw new Error('Invalid ACKB ignoredIndices response');
  const seen = new Set<number>();
  for (const index of value) {
    if (!Number.isInteger(index) || index < 0 || index >= size || seen.has(index)) {
      throw new Error('Invalid ACKB ignoredIndices response');
    }
    seen.add(index);
  }
  return [...seen];
}

function validatedIds(value: unknown): string[] {
  if (!Array.isArray(value) || value.some((id) => typeof id !== 'string')) {
    throw new Error('Invalid ACKB ignoredIds response');
  }
  return value as string[];
}

/** Parse structured ACKB evidence, retaining duplicate job-ID positions. */
export function ignoredAckIndices(data: unknown, batch: readonly AckEntry[]): ReadonlySet<number> {
  if (data === undefined) return EMPTY_IGNORED;
  const payload = record(data);
  if (!payload) throw new Error('Invalid ACKB response data');
  const hasIndices = Object.hasOwn(payload, 'ignoredIndices');
  const hasIds = Object.hasOwn(payload, 'ignoredIds');
  if (hasIds && !hasIndices) throw new Error('Invalid ACKB ignoredIndices response');
  if (!hasIndices && !hasIds) return EMPTY_IGNORED;

  const ids = hasIds ? validatedIds(payload.ignoredIds) : null;
  const indices = validatedIndices(payload.ignoredIndices, batch.length);
  if (ids) {
    if (ids.length !== indices.length) throw new Error('Mismatched ACKB ignored evidence');
    for (let offset = 0; offset < indices.length; offset++) {
      if (batch[indices[offset]]?.id !== ids[offset]) {
        throw new Error('Mismatched ACKB ignored evidence');
      }
    }
  }
  return new Set(indices);
}

/** Parse a single ACK response; normal historical responses carry no data. */
export function outcomeWasApplied(data: unknown): boolean {
  if (data === undefined) return true;
  const payload = record(data);
  if (payload?.applied === false && payload.reason === 'already-finalized') return false;
  throw new Error('Invalid ACK response data');
}

/** Resolve abandoned ACKs to `false` and return only deliveries still eligible to ACK. */
export function partitionActiveAcks(batch: PendingAck[]): PendingAck[] {
  const active: PendingAck[] = [];
  for (const ack of batch) {
    if (ack.shouldAbandon?.()) ack.resolve(false);
    else active.push(ack);
  }
  return active;
}

function errorMessage(error: unknown): string {
  return typeof error === 'string' ? error : error instanceof Error ? error.message : String(error);
}

/** Connection-wide permanent rejections affect every item in the batch identically. */
export function isConnectionPermanentAckError(error: unknown): boolean {
  if (isClientClosedError(error)) return true;
  const message = errorMessage(error);
  return (
    message.includes('AckBatcher stopped') ||
    message.includes('TCP connection unavailable for ACK') ||
    message.includes('Not authenticated') ||
    message.includes('Authentication required') ||
    message.includes('Authentication failed')
  );
}

/** Item-scoped ownership/terminal rejections should isolate the bad job instead of poisoning siblings. */
export function isItemPermanentAckError(message: string): boolean {
  return (
    message.includes('Job not found') ||
    message.includes('Lock token required') ||
    message.includes('Invalid lock token') ||
    message.includes('Invalid or expired lock token') ||
    message.includes('Job is not active')
  );
}

/** Ownership/terminal rejections will not succeed on retry and must fail fast. */
export function isPermanentAckError(error: unknown): boolean {
  return isConnectionPermanentAckError(error) || isItemPermanentAckError(errorMessage(error));
}

/** Execute one batch ACK request over embedded or TCP transport and return ignored indices. */
export async function executeAckBatchRequest(
  batch: readonly PendingAck[],
  embedded: boolean,
  tcp: TcpConnection | null
): Promise<ReadonlySet<number>> {
  if (embedded) {
    const items = batch.map((a) => ({
      id: jobId(a.id),
      result: a.result,
      token: a.token,
      removeOnComplete: a.removeOnComplete,
    }));
    const outcome = await getSharedManager().ackBatchWithResults(items);
    return ignoredAckIndices(outcome, batch);
  }
  if (!tcp) throw new ConnectionClosedError('TCP connection unavailable for ACK');
  const len = batch.length;
  const ids = new Array<string>(len);
  const tokens = new Array<string>(len);
  let hasToken = false;
  let hasResult = false;
  let hasRemoveOnComplete = false;
  for (let i = 0; i < len; i++) {
    const a = batch[i];
    ids[i] = a.id;
    const token = a.token ?? '';
    tokens[i] = token;
    if (token !== '') hasToken = true;
    if (a.result !== undefined) hasResult = true;
    if (hasActiveKeepJobs(a.removeOnComplete)) hasRemoveOnComplete = true;
  }
  const cmd: Record<string, unknown> = hasToken
    ? { cmd: 'ACKB', ids, tokens }
    : { cmd: 'ACKB', ids };
  if (hasResult || hasRemoveOnComplete) {
    const results = new Array<unknown>(len);
    for (let i = 0; i < len; i++) results[i] = batch[i].result;
    cmd.results = results;
  }
  if (hasRemoveOnComplete) {
    const removeOnCompletes = new Array<KeepJobsPolicy | null>(len);
    for (let i = 0; i < len; i++) {
      removeOnCompletes[i] = hasActiveKeepJobs(batch[i].removeOnComplete)
        ? batch[i].removeOnComplete!
        : null;
    }
    cmd.removeOnCompletes = removeOnCompletes;
  }
  const response = await tcp.send(cmd);
  if (!response.ok) {
    throw new Error((response.error as string | undefined) ?? 'Batch ACK failed');
  }
  return ignoredAckIndices(response.data, batch);
}

/** Send one ACK with bounded retries; returns a batch-abort error if transport/auth fails fatally. */
export async function sendSingleAckWithRetry(
  ack: PendingAck,
  deps: {
    embedded: boolean;
    getTcp: () => TcpConnection | null;
    maxRetries: number;
    baseDelay: number;
    maxRetryDelayMs: number;
    isStopped: () => boolean;
    sleepRetry: (ms: number) => Promise<void>;
  }
): Promise<Error | null> {
  let lastError: Error | null = null;
  for (let attempt = 0; attempt <= deps.maxRetries; attempt++) {
    if (ack.shouldAbandon?.()) {
      ack.resolve(false);
      return null;
    }
    if (deps.isStopped()) {
      const stopErr = new Error('AckBatcher stopped');
      ack.reject(stopErr);
      return stopErr;
    }
    try {
      let applied = true;
      const tcp = deps.getTcp();
      if (deps.embedded) {
        const outcome = await getSharedManager().ack(jobId(ack.id), ack.result, ack.token, {
          removeOnComplete: ack.removeOnComplete,
        });
        applied = outcome === undefined;
      } else {
        if (!tcp) throw new ConnectionClosedError('TCP connection unavailable for ACK');
        const response = await tcp.send({
          cmd: 'ACK',
          id: ack.id,
          result: ack.result,
          ...(ack.token !== undefined ? { token: ack.token } : {}),
          ...(hasActiveKeepJobs(ack.removeOnComplete)
            ? { removeOnComplete: ack.removeOnComplete }
            : {}),
        });
        if (response?.ok !== true) {
          throw new Error(typeof response?.error === 'string' ? response.error : 'ACK failed');
        }
        applied = outcomeWasApplied(response.data);
      }
      ack.resolve(applied);
      return null;
    } catch (err) {
      lastError = err instanceof Error ? err : new Error(String(err));
      if (isPermanentAckError(lastError)) break;
      if (attempt < deps.maxRetries) {
        const delay = Math.min(deps.baseDelay * Math.pow(2, attempt), deps.maxRetryDelayMs);
        await deps.sleepRetry(delay);
      }
    }
  }
  if (ack.shouldAbandon?.()) {
    ack.resolve(false);
    return null;
  }
  const finalErr = deps.isStopped()
    ? new Error('AckBatcher stopped')
    : (lastError ?? new Error('Unknown error'));
  ack.reject(finalErr);
  // Item-scoped permanent errors stay isolated to this job; stop/auth/exhausted outages abort the rest.
  return isItemPermanentAckError(finalErr.message) ? null : finalErr;
}

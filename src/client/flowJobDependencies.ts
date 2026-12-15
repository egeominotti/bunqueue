import { jobId } from '../domain/types/job';
import { lastFailedReason } from '../domain/job/terminal';
import type {
  DependenciesOpts,
  GetDependenciesOpts,
  JobDependencies,
  JobDependenciesCount,
} from './types/job';
import { getSharedManager } from './manager';
import { mapJobState } from './queue/operations/query';
import type { TcpConnectionPool } from './tcpPool';
import { assertFlowTcpOk } from './flowJobTypes';

export interface FlowDependencies {
  processed: Record<string, unknown>;
  unprocessed: string[];
  failed?: Record<string, string>;
  ignored?: Record<string, string>;
}

function isNotFoundError(response: Record<string, unknown> | null | undefined): boolean {
  return typeof response?.error === 'string' && /not found/i.test(response.error);
}

async function fetchChildIds(
  id: string,
  embedded: boolean,
  tcp: TcpConnectionPool | null
): Promise<{ childIds: string[]; missing: boolean }> {
  if (embedded) {
    const job = await getSharedManager().getJob(jobId(id));
    if (!job) return { childIds: [], missing: true };
    return { childIds: job.childrenIds.map(String), missing: false };
  }
  if (!tcp) return { childIds: [], missing: true };
  const response = await tcp.send({ cmd: 'GetJob', id });
  if (response.ok !== true && response.error === 'Job not found') {
    return { childIds: [], missing: true };
  }
  assertFlowTcpOk(response, 'GetJob');
  const parent = response.job as { childrenIds?: string[] } | undefined;
  return { childIds: (parent?.childrenIds ?? []).map(String), missing: !parent };
}

async function fetchFailureMaps(
  id: string,
  embedded: boolean,
  tcp: TcpConnectionPool | null
): Promise<{ failed: Record<string, string>; ignored: Record<string, string> }> {
  if (embedded) {
    const manager = getSharedManager();
    const [failed, ignored] = await Promise.all([
      manager.getFailedChildrenValues(jobId(id)),
      manager.getIgnoredChildrenFailures(jobId(id)),
    ]);
    return { failed: { ...failed }, ignored: { ...ignored } };
  }
  if (!tcp) return { failed: {}, ignored: {} };
  const [failedRes, ignoredRes] = await Promise.all([
    tcp.send({ cmd: 'GetFailedChildrenValues', id }),
    tcp.send({ cmd: 'GetIgnoredChildrenFailures', id }),
  ]);
  const failed: Record<string, string> =
    failedRes.ok === true
      ? { ...((failedRes.values as Record<string, string> | undefined) ?? {}) }
      : isNotFoundError(failedRes)
        ? {}
        : (assertFlowTcpOk(failedRes, 'GetFailedChildrenValues'), {});
  const ignored: Record<string, string> =
    ignoredRes.ok === true
      ? { ...((ignoredRes.values as Record<string, string> | undefined) ?? {}) }
      : isNotFoundError(ignoredRes)
        ? {}
        : (assertFlowTcpOk(ignoredRes, 'GetIgnoredChildrenFailures'), {});
  return { failed, ignored };
}

async function embeddedDependency(
  fallbackQueue: string,
  childId: string
): Promise<{ key: string; state: string; result: unknown; failedReason?: string }> {
  const manager = getSharedManager();
  const child = await manager.getJob(jobId(childId));
  if (!child) throw new Error(`Flow child job ${childId} not found`);
  const state = await manager.getJobState(jobId(childId));
  return {
    key: `${child.queue || fallbackQueue}:${childId}`,
    state,
    result: state === 'completed' ? manager.getResult(jobId(childId)) : undefined,
    failedReason: state === 'failed' ? lastFailedReason(child) : undefined,
  };
}

async function tcpDependency(
  fallbackQueue: string,
  childId: string,
  tcp: TcpConnectionPool
): Promise<{ key: string; state: string; result: unknown; failedReason?: string }> {
  const stateResponse = await tcp.send({ cmd: 'GetState', id: childId });
  let state = 'unknown';
  if (stateResponse?.ok !== true) {
    if (!isNotFoundError(stateResponse)) assertFlowTcpOk(stateResponse, 'GetState');
  } else {
    state = mapJobState((stateResponse as { state?: string }).state);
  }
  const response = await tcp.send({ cmd: 'GetJob', id: childId });
  assertFlowTcpOk(response, 'GetJob');
  const child = response.job as
    { queue?: string; state?: string; failedReason?: string } | undefined;
  if (!child) throw new Error(`Flow child job ${childId} not found`);
  if (state === 'unknown' && child.state) state = mapJobState(child.state);
  let result: unknown;
  if (state === 'completed') {
    const resultResponse = await tcp.send({ cmd: 'GetResult', id: childId });
    if (resultResponse?.ok !== true) {
      if (!isNotFoundError(resultResponse)) assertFlowTcpOk(resultResponse, 'GetResult');
    } else {
      result = resultResponse.result;
    }
  }
  return {
    key: `${child.queue ?? fallbackQueue}:${childId}`,
    state,
    result,
    failedReason: child.failedReason,
  };
}

function normalizePageBounds(
  total: number,
  opts?: DependenciesOpts
): { start: number; end: number; nextCursor: number } {
  const rawCursor = opts?.cursor;
  const start =
    typeof rawCursor === 'number' && Number.isFinite(rawCursor)
      ? Math.max(0, Math.floor(rawCursor))
      : 0;
  const rawCount = opts?.count;
  const count =
    rawCount === undefined
      ? total
      : typeof rawCount === 'number' && Number.isFinite(rawCount)
        ? Math.max(0, Math.floor(rawCount))
        : rawCount === Infinity
          ? total
          : 0;
  if (count === 0) return { start, end: start, nextCursor: 0 };
  const end = Math.min(total, start + count);
  return { start, end, nextCursor: end < total ? end : 0 };
}

function paginateEntries<V>(
  entries: Array<[string, V]>,
  opts?: DependenciesOpts
): { slice: Record<string, V>; nextCursor: number } {
  const { start, end, nextCursor } = normalizePageBounds(entries.length, opts);
  return {
    slice: Object.fromEntries(entries.slice(start, end)),
    nextCursor,
  };
}

/** Paginate dependency collections while preserving backwards-compatible shape when unrequested. */
export function paginateFlowDependencies(
  deps: FlowDependencies,
  opts?: GetDependenciesOpts,
  alwaysIncludeCoreCursors = false
): JobDependencies {
  const processedEntries = Object.entries(deps.processed).sort(([a], [b]) => a.localeCompare(b));
  const unprocessedAll = [...deps.unprocessed].sort();
  const failedEntries = Object.entries(deps.failed ?? {}).sort(([a], [b]) => a.localeCompare(b));
  const ignoredEntries = Object.entries(deps.ignored ?? {}).sort(([a], [b]) => a.localeCompare(b));

  const proc = paginateEntries(processedEntries, opts?.processed);
  const unproc = normalizePageBounds(unprocessedAll.length, opts?.unprocessed);

  const result: JobDependencies = {
    processed: proc.slice,
    unprocessed: unprocessedAll.slice(unproc.start, unproc.end),
  };
  if (alwaysIncludeCoreCursors || opts?.processed !== undefined) {
    result.nextProcessedCursor = proc.nextCursor;
  }
  if (alwaysIncludeCoreCursors || opts?.unprocessed !== undefined) {
    result.nextUnprocessedCursor = unproc.nextCursor;
  }
  if (opts?.failed !== undefined || failedEntries.length > 0) {
    const failedPage = paginateEntries(failedEntries, opts?.failed);
    result.failed = failedPage.slice;
    if (opts?.failed !== undefined) result.nextFailedCursor = failedPage.nextCursor;
  }
  if (opts?.ignored !== undefined || ignoredEntries.length > 0) {
    const ignoredPage = paginateEntries(ignoredEntries, opts?.ignored);
    result.ignored = ignoredPage.slice;
    if (opts?.ignored !== undefined) result.nextIgnoredCursor = ignoredPage.nextCursor;
  }
  return result;
}

/** Count dependency buckets, including `failed`/`ignored` when requested or non-empty. */
export function countFlowDependencies(
  deps: FlowDependencies,
  opts?: GetDependenciesOpts
): JobDependenciesCount {
  const failedCount = Object.keys(deps.failed ?? {}).length;
  const ignoredCount = Object.keys(deps.ignored ?? {}).length;
  return {
    processed: Object.keys(deps.processed).length,
    unprocessed: deps.unprocessed.length,
    ...(opts?.failed !== undefined || failedCount > 0 ? { failed: failedCount } : {}),
    ...(opts?.ignored !== undefined || ignoredCount > 0 ? { ignored: ignoredCount } : {}),
  };
}

/** Resolve dependency keys using the actual queue of every child. */
export async function getFlowDependencies(
  id: string,
  queueName: string,
  embedded: boolean,
  tcp: TcpConnectionPool | null
): Promise<FlowDependencies> {
  const { childIds, missing } = await fetchChildIds(id, embedded, tcp);
  if (missing) return { processed: {}, unprocessed: [] };

  const { failed, ignored } = await fetchFailureMaps(id, embedded, tcp);
  const processed: Record<string, unknown> = {};
  const unprocessed: string[] = [];

  for (const childId of childIds) {
    const dependency = embedded
      ? await embeddedDependency(queueName, childId)
      : tcp
        ? await tcpDependency(queueName, childId, tcp)
        : { key: `${queueName}:${childId}`, state: 'unknown', result: undefined };
    if (dependency.state === 'completed' || dependency.state === 'failed') {
      processed[dependency.key] = dependency.result ?? null;
      if (
        dependency.state === 'failed' &&
        !Object.hasOwn(ignored, dependency.key) &&
        !Object.hasOwn(failed, dependency.key)
      ) {
        failed[dependency.key] = dependency.failedReason ?? 'Job failed';
      }
    } else {
      unprocessed.push(dependency.key);
    }
  }
  return {
    processed,
    unprocessed,
    ...(Object.keys(failed).length > 0 ? { failed } : {}),
    ...(Object.keys(ignored).length > 0 ? { ignored } : {}),
  };
}

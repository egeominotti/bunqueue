import { assertTcpOk } from '../../flowJobTypes';
import { getSharedManager } from '../../manager';
import type { TcpConnectionPool } from '../../tcpPool';
import { jobId } from '../../../domain/types/job';
import { mapJobState } from '../operations/query';

function isNotFound(response: Record<string, unknown> | null | undefined): boolean {
  return typeof response?.error === 'string' && /not found/i.test(response.error);
}

async function fetchTcpChildIds(id: string, tcp: TcpConnectionPool): Promise<string[]> {
  const jobRes = await tcp.send({ cmd: 'GetJob', id });
  if (jobRes?.ok !== true) {
    if (isNotFound(jobRes)) return [];
    assertTcpOk(jobRes, 'GetJob');
  }
  const parent = (jobRes as { job?: { childrenIds?: string[] } }).job;
  return (parent?.childrenIds ?? []).map(String);
}

async function fetchTcpChildOutcome(
  childId: string,
  tcp: TcpConnectionPool
): Promise<{ state: string; result: unknown }> {
  const stateRes = await tcp.send({ cmd: 'GetState', id: childId });
  let state = 'unknown';
  if (stateRes?.ok !== true) {
    if (!isNotFound(stateRes)) assertTcpOk(stateRes, 'GetState');
  } else {
    state = mapJobState((stateRes as { state?: string }).state);
  }
  if (state !== 'completed') return { state, result: undefined };
  const resultRes = await tcp.send({ cmd: 'GetResult', id: childId });
  if (resultRes?.ok !== true) {
    if (isNotFound(resultRes)) return { state, result: undefined };
    assertTcpOk(resultRes, 'GetResult');
  }
  return { state, result: (resultRes as { result?: unknown }).result };
}

export async function computeDependencies(
  id: string,
  queueName: string,
  tcp: TcpConnectionPool
): Promise<{ processed: Record<string, unknown>; unprocessed: string[] }> {
  const childIds = await fetchTcpChildIds(id, tcp);
  const processed: Record<string, unknown> = {};
  const unprocessed: string[] = [];
  for (const childId of childIds) {
    const { state, result } = await fetchTcpChildOutcome(childId, tcp);
    const key = `${queueName}:${childId}`;
    if (state === 'completed' || state === 'failed') {
      processed[key] = state === 'completed' ? (result ?? null) : null;
    } else {
      unprocessed.push(key);
    }
  }
  return { processed, unprocessed };
}

export async function computeSimpleDependencies(
  id: string,
  queueName: string,
  embedded: boolean | undefined,
  tcp: TcpConnectionPool | null | undefined
): Promise<{ processed: Record<string, unknown>; unprocessed: string[] }> {
  const processed: Record<string, unknown> = {};
  const unprocessed: string[] = [];

  let childIds: string[] = [];
  if (embedded) {
    const job = await getSharedManager().getJob(jobId(id));
    childIds = (job?.childrenIds ?? []).map(String);
  } else if (tcp) {
    childIds = await fetchTcpChildIds(id, tcp);
  }

  for (const childId of childIds) {
    let state = 'unknown';
    let result: unknown;
    if (embedded) {
      const manager = getSharedManager();
      state = mapJobState(await manager.getJobState(jobId(childId)));
      if (state === 'completed') result = manager.getResult(jobId(childId));
    } else if (tcp) {
      ({ state, result } = await fetchTcpChildOutcome(childId, tcp));
    }
    const key = `${queueName}:${childId}`;
    if (state === 'completed' || state === 'failed') {
      processed[key] = result ?? null;
    } else {
      unprocessed.push(key);
    }
  }
  return { processed, unprocessed };
}

import {
  countFlowDependencies,
  getFlowDependencies,
  paginateFlowDependencies,
} from '../../flowJobDependencies';
import type { TcpConnectionPool } from '../../tcpPool';
import type { GetDependenciesOpts, JobDependencies, JobDependenciesCount } from '../../types';

export async function computeDependencies(
  id: string,
  queueName: string,
  tcp: TcpConnectionPool,
  opts?: GetDependenciesOpts
): Promise<JobDependencies> {
  const deps = await getFlowDependencies(id, queueName, false, tcp);
  return paginateFlowDependencies(deps, opts);
}

export async function computeDependenciesCount(
  id: string,
  queueName: string,
  tcp: TcpConnectionPool,
  opts?: GetDependenciesOpts
): Promise<JobDependenciesCount> {
  const deps = await getFlowDependencies(id, queueName, false, tcp);
  return countFlowDependencies(deps, opts);
}

export async function computeSimpleDependencies(
  id: string,
  queueName: string,
  embedded: boolean | undefined,
  tcp: TcpConnectionPool | null | undefined,
  opts?: GetDependenciesOpts
): Promise<JobDependencies> {
  const deps = await getFlowDependencies(id, queueName, embedded === true, tcp ?? null);
  return paginateFlowDependencies(deps, opts);
}

export async function computeSimpleDependenciesCount(
  id: string,
  queueName: string,
  embedded: boolean | undefined,
  tcp: TcpConnectionPool | null | undefined,
  opts?: GetDependenciesOpts
): Promise<JobDependenciesCount> {
  const deps = await getFlowDependencies(id, queueName, embedded === true, tcp ?? null);
  return countFlowDependencies(deps, opts);
}

import type { DiscoveredEntry } from './discover-surface';

export type CertCell =
  'bun-embedded' | 'bun-tcp' | 'node-tcp' | 'deno-tcp' | 'postgres-tcp' | 'workers-tcp';

export const ALL_CERT_CELLS: readonly CertCell[] = [
  'bun-embedded',
  'bun-tcp',
  'node-tcp',
  'deno-tcp',
  'postgres-tcp',
  'workers-tcp',
];

export const TCP_ONLY_SURFACES: ReadonlySet<string> = new Set([
  'TcpConnectionPool',
  'BrokerAdmin',
  'Connection',
  'ConnectionPool',
]);

export const EMBEDDED_SYNC_BOUNDARIES: ReadonlySet<string> = new Set([
  'Bunqueue.count',
  'Bunqueue.getDlq',
  'Bunqueue.getDlqConfig',
  'Bunqueue.getDlqStats',
  'Queue.clean',
  'Queue.count',
  'Queue.getActive',
  'Queue.getCompleted',
  'Queue.getCountsPerPriority',
  'Queue.getDelayed',
  'Queue.getDlq',
  'Queue.getDlqConfig',
  'Queue.getDlqStats',
  'Queue.getFailed',
  'Queue.getJobs',
  'Queue.getStallConfig',
  'Queue.getWaiting',
  'Queue.isPaused',
  'QueueGroup.drainAll',
  'QueueGroup.listQueues',
  'QueueGroup.obliterateAll',
  'QueueGroup.pauseAll',
  'QueueGroup.resumeAll',
]);

export const WORKERS_UNSUPPORTED_SURFACES: ReadonlySet<string> = new Set([
  'SandboxedWorker',
  'Worker',
  'Forwarder',
  'QueueEvents',
]);

export const WORKERS_UNSUPPORTED_KEYS: ReadonlySet<string> = new Set([
  'Queue.forward',
  'Queue.streamJob',
  'Queue.waitJobUntilFinished',
  'QueueGroup.getWorker',
  'Job.waitUntilFinished',
  'Bunqueue.streamJob',
  'Bunqueue.use',
  'Bunqueue.trigger',
  'Bunqueue.cancel',
  'Bunqueue.getSignal',
  'Bunqueue.isCancelled',
]);

export function isCellApplicable(entry: DiscoveredEntry, cell: CertCell): boolean {
  if (cell === 'bun-embedded') {
    return !TCP_ONLY_SURFACES.has(entry.surface);
  }
  if (EMBEDDED_SYNC_BOUNDARIES.has(entry.key)) {
    return false;
  }
  if (cell === 'workers-tcp') {
    return (
      !WORKERS_UNSUPPORTED_SURFACES.has(entry.surface) && !WORKERS_UNSUPPORTED_KEYS.has(entry.key)
    );
  }
  return true;
}

export function expectedKeysForCell(entries: readonly DiscoveredEntry[], cell: CertCell): string[] {
  return entries
    .filter((entry) => isCellApplicable(entry, cell))
    .map((entry) => entry.key)
    .sort();
}

export function verifyCellCoverage(
  entries: readonly DiscoveredEntry[],
  cell: CertCell,
  coveredKeys: ReadonlySet<string>
): { missing: string[]; unexpected: string[]; ok: boolean } {
  const expected = expectedKeysForCell(entries, cell);
  const expectedSet = new Set(expected);
  const missing = expected.filter((key) => !coveredKeys.has(key));
  const unexpected = [...coveredKeys].filter((key) => !expectedSet.has(key)).sort();
  return {
    missing,
    unexpected,
    ok: expected.length > 0 && missing.length === 0 && unexpected.length === 0,
  };
}

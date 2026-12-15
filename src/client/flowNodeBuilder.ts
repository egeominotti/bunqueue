import type { Job as DomainJob } from '../domain/types/job';
import type { JobNode } from './flowTypes';
import {
  createFlowJobObject,
  extractFlowJobPayload,
  type FlowJobCallbacks,
} from './flowJobFactory';
import type { PlannedFlowNode } from './flowPlan';

/** Build a public JobNode tree from committed (or root-deduplicated) broker snapshots. */
export function buildPlannedFlowNode<T, R = unknown, N extends string = string>(
  node: PlannedFlowNode<T>,
  snapshots: ReadonlyMap<string, DomainJob>,
  allSnapshots: readonly DomainJob[],
  buildCallbacks: (queueName: string) => FlowJobCallbacks,
  prefix?: string
): JobNode<T, R, N> {
  const snapshot = snapshots.get(String(node.id));
  if (!snapshot) {
    if (node.dedupKey !== undefined) {
      const existing = allSnapshots.find(
        (item) =>
          item.queue === node.queueName &&
          (item.uniqueKey === node.dedupKey || item.debounceId === node.dedupKey)
      );
      if (existing) {
        const payload = extractFlowJobPayload(existing);
        return {
          job: createFlowJobObject<T, R, N>(
            String(existing.id),
            payload.name as N,
            payload.data as T,
            existing.queue,
            { callbacks: buildCallbacks(existing.queue), snapshot: existing, prefix }
          ),
        };
      }
    }
    throw new Error(`Committed flow snapshot missing for ${String(node.id)}`);
  }
  const children = node.children?.map((child) =>
    buildPlannedFlowNode<T, R, N>(child, snapshots, allSnapshots, buildCallbacks, prefix)
  );
  return {
    job: createFlowJobObject<T, R, N>(
      String(node.id),
      node.name as N,
      node.data as T,
      node.queueName,
      { callbacks: buildCallbacks(node.queueName), snapshot, prefix }
    ),
    children: children && children.length > 0 ? children : undefined,
  };
}

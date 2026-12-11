import type { JobInput } from '../../domain/types/job';
import { unwrapRawMsgpackData } from '../../shared/msgpack/rawData';

function inputData(input: JobInput): Record<string, unknown> | null {
  const data = unwrapRawMsgpackData(input.data);
  return data && typeof data === 'object' && !Array.isArray(data)
    ? (data as Record<string, unknown>)
    : null;
}

/**
 * Queue.add parent options carry the parent queue in reserved metadata. A bare
 * parentId remains the legacy flow forward-reference contract and is linked
 * later when the parent declares the edge.
 */
export function parentLinkQueue(input: JobInput): string | null {
  if (!input.parentId) return null;
  const data = inputData(input);
  if (!data || String(data.__parentId) !== String(input.parentId)) return null;
  return typeof data.__parentQueue === 'string' && data.__parentQueue.length > 0
    ? data.__parentQueue
    : null;
}

export function isParentLinkInput(input: JobInput): boolean {
  return parentLinkQueue(input) !== null;
}

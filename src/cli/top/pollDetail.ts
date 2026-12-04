/** Active secondary detail polling (job, workflow, queue, DLQ) for `bunqueue top`. */

import { clampSelection } from './selectors';
import type { TopCliOptions, TopDataSource, TopState } from './types';

function errMsg(err: unknown): string {
  return err instanceof Error ? err.message : String(err);
}

export function unconfiguredWorkflowSnapshot() {
  return {
    configured: false as const,
    backend: 'none' as const,
    targetLabel: '',
    signalEnabled: false,
    signalUnavailableReason: null,
    summary: {
      total: 0,
      running: 0,
      waiting: 0,
      completed: 0,
      failed: 0,
      cancelled: 0,
      compensating: 0,
      stuck: 0,
    },
    executions: [] as const,
    loadedAt: Date.now(),
  };
}

/** Refresh the active secondary detail view (job, workflow, queue, or DLQ) during a poll tick. */
export async function pollActiveDetail(
  source: TopDataSource,
  cliOpts: TopCliOptions,
  getState: () => TopState,
  setState: (next: TopState) => void,
  isExited: () => boolean
): Promise<void> {
  const cur = getState();
  const {
    inspectJobId: reqJobId,
    inspectQueue: reqQueue,
    inspectWorkflowId: reqWorkflowId,
    focusedNodeId: reqFocus,
  } = cur;
  const reqDlqQueue = cur.view === 'dlq' ? cur.dlqQueue : null;

  try {
    if (reqJobId) {
      const detail = await source.fetchJobDetail(reqJobId);
      if (
        !isExited() &&
        getState().inspectJobId === reqJobId &&
        getState().focusedNodeId === reqFocus
      ) {
        setState({ ...getState(), inspectJobData: detail });
      }
    } else if (reqWorkflowId && source.fetchWorkflowDetail) {
      try {
        const detail = await source.fetchWorkflowDetail(reqWorkflowId);
        if (!isExited() && getState().inspectWorkflowId === reqWorkflowId) {
          setState({ ...getState(), inspectWorkflowData: detail });
        }
        if (!isExited() && source.fetchWorkflows) {
          const wf = await source.fetchWorkflows(cliOpts.dlqLimit);
          if (!isExited()) setState(clampSelection({ ...getState(), workflows: wf }));
        }
      } catch (wfErr) {
        if (!isExited()) setState({ ...getState(), lastError: errMsg(wfErr) });
      }
    } else if (reqQueue) {
      const detail = await source.fetchQueueDetail(reqQueue);
      if (
        !isExited() &&
        getState().inspectQueue === reqQueue &&
        getState().focusedNodeId === reqFocus
      ) {
        setState({ ...getState(), inspectData: detail });
      }
    } else if (reqDlqQueue) {
      const triage = await source.fetchDlqTriage(reqDlqQueue, cliOpts.dlqLimit);
      const s = getState();
      if (
        !isExited() &&
        s.view === 'dlq' &&
        s.dlqQueue === reqDlqQueue &&
        s.focusedNodeId === reqFocus
      ) {
        setState({ ...s, dlqTriage: triage });
      }
    } else if (cur.view === 'workflows') {
      try {
        const workflows = source.fetchWorkflows
          ? await source.fetchWorkflows(cliOpts.dlqLimit)
          : unconfiguredWorkflowSnapshot();
        if (!isExited() && getState().view === 'workflows') {
          setState(clampSelection({ ...getState(), workflows }));
        }
      } catch (wfErr) {
        if (!isExited()) setState({ ...getState(), lastError: errMsg(wfErr) });
      }
    }
  } catch (detailErr) {
    if (detailErr instanceof Error && detailErr.name === 'BrokerCommandError') {
      if (!isExited()) setState({ ...getState(), lastError: errMsg(detailErr) });
    } else {
      throw detailErr;
    }
  }
}

/** Async operator action dispatcher for `bunqueue top`. */

import { prependActivity } from './activity';
import { safeLabel } from './dlqCluster';
import type { TopAction, TopCliOptions, TopDataSource, TopNotice, TopState } from './types';

export function withTopEvent(state: TopState, level: TopNotice['level'], text: string): TopState {
  const now = Date.now();
  const clean = safeLabel(text);
  return {
    ...state,
    notice: { level, text: clean, at: now },
    activity: prependActivity(state.activity, [{ at: now, level, message: clean }]),
  };
}

/** Execute one live broker/demo action and update TUI state + activity log. */
export async function executeTopAction(
  source: TopDataSource,
  action: TopAction,
  cliOpts: TopCliOptions,
  getState: () => TopState,
  setState: (next: TopState) => void,
  pollNow: () => Promise<void>,
  redraw: () => void
): Promise<void> {
  if (action.type === 'toggle-pause') {
    await source.togglePause(action.queue, action.pause);
    setState(
      withTopEvent(
        getState(),
        'ok',
        `${action.pause ? 'Paused' : 'Resumed'} queue "${action.queue}"`
      )
    );
    await pollNow();
  } else if (action.type === 'set-rate-limit') {
    await source.setRateLimit(action.queue, action.limit);
    const label = action.limit === null ? 'Cleared rate limit' : `Set rate limit ${action.limit}/s`;
    setState(withTopEvent(getState(), 'ok', `${label} on "${action.queue}"`));
    await pollNow();
  } else if (action.type === 'set-concurrency') {
    await source.setConcurrency(action.queue, action.limit);
    const label = action.limit === null ? 'Cleared concurrency' : `Set concurrency ${action.limit}`;
    setState(withTopEvent(getState(), 'ok', `${label} on "${action.queue}"`));
    await pollNow();
  } else if (action.type === 'push-job') {
    const id = await source.pushJob(action.queue, action.data);
    setState(
      withTopEvent(getState(), 'ok', `Pushed job ${id || '(created)'} to "${action.queue}"`)
    );
    await pollNow();
  } else if (action.type === 'drain-queue') {
    const count = await source.drainQueue(action.queue);
    setState(
      withTopEvent(getState(), 'warn', `Drained ${count} waiting jobs from "${action.queue}"`)
    );
    await pollNow();
  } else if (action.type === 'inspect-queue') {
    const detail = await source.fetchQueueDetail(action.queue);
    const cur = getState();
    if (cur.inspectQueue !== action.queue) return;
    setState({ ...cur, inspectData: detail });
    redraw();
  } else if (action.type === 'inspect-job') {
    const detail = await source.fetchJobDetail(action.jobId);
    const cur = getState();
    if (cur.inspectJobId !== action.jobId) return;
    setState({ ...cur, inspectJobData: detail });
    redraw();
  } else if (action.type === 'cancel-job') {
    await source.cancelJob(action.jobId);
    const cur = getState();
    const nextBase =
      cur.inspectJobId === action.jobId
        ? { ...cur, inspectJobId: null, inspectJobData: null }
        : cur;
    setState(withTopEvent(nextBase, 'warn', `Cancelled job "${action.jobId}"`));
    await pollNow();
  } else if (action.type === 'promote-job') {
    await source.promoteJob(action.jobId);
    setState(withTopEvent(getState(), 'ok', `Promoted delayed job "${action.jobId}"`));
    await pollNow();
  } else if (action.type === 'discard-job') {
    await source.discardJob(action.jobId);
    const cur = getState();
    const nextBase =
      cur.inspectJobId === action.jobId
        ? { ...cur, inspectJobId: null, inspectJobData: null }
        : cur;
    setState(withTopEvent(nextBase, 'warn', `Discarded job "${action.jobId}" to DLQ`));
    await pollNow();
  } else if (action.type === 'load-dlq') {
    const triage = await source.fetchDlqTriage(action.queue, cliOpts.dlqLimit);
    const cur = getState();
    if (cur.dlqQueue !== action.queue) return;
    setState({ ...cur, dlqTriage: triage });
    redraw();
  } else if (action.type === 'retry-dlq-job') {
    const count = await source.retryDlqJob(action.queue, action.jobId);
    const msg =
      count > 0
        ? `Retried canary job "${action.jobId}" in "${action.queue}"`
        : `Job "${action.jobId}" was no longer in DLQ`;
    setState(withTopEvent(getState(), count > 0 ? 'ok' : 'warn', msg));
    await pollNow();
  } else if (action.type === 'retry-dlq-all') {
    const count = await source.retryDlqAll(action.queue);
    setState(
      withTopEvent(
        getState(),
        'ok',
        `Retried ${count} DLQ job${count === 1 ? '' : 's'} in "${action.queue}"`
      )
    );
    await pollNow();
  } else if (action.type === 'purge-dlq') {
    const count = await source.purgeDlq(action.queue);
    setState(
      withTopEvent(
        getState(),
        'warn',
        `Purged ${count} DLQ job${count === 1 ? '' : 's'} from "${action.queue}"`
      )
    );
    await pollNow();
  } else if (action.type === 'toggle-webhook') {
    await source.toggleWebhook(action.id, action.enabled);
    setState(
      withTopEvent(
        getState(),
        'ok',
        `${action.enabled ? 'Enabled' : 'Disabled'} webhook "${action.id}"`
      )
    );
    await pollNow();
  } else if (action.type === 'remove-webhook') {
    await source.removeWebhook(action.id);
    setState(withTopEvent(getState(), 'warn', `Removed webhook "${action.id}"`));
    await pollNow();
  } else if (action.type === 'delete-cron') {
    await source.deleteCron(action.name);
    setState(withTopEvent(getState(), 'warn', `Deleted cron "${action.name}"`));
    await pollNow();
  } else if (action.type === 'compact-memory') {
    await source.compactMemory();
    setState(withTopEvent(getState(), 'ok', 'Triggered broker memory compaction'));
    await pollNow();
  }
}

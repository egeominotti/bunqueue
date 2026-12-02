/** State, demo polling loop, and keyboard/action wiring hook for the browser `bunqueue top` simulator. */

import { useCallback, useEffect, useRef, useState } from 'react';
import { executeTopAction, withTopEvent } from '../../../../src/cli/top/actions';
import { createDemoDataSource } from '../../../../src/cli/top/demo';
import { clampSelection } from '../../../../src/cli/top/selectors';
import { applySnapshot, createInitialState, reduceKey } from '../../../../src/cli/top/state';
import type {
  KeyEvent,
  TopAction,
  TopCliOptions,
  TopDataSource,
  TopState,
  TopTheme,
} from '../../../../src/cli/top/types';

const DEMO_OPTS: TopCliOptions = {
  intervalMs: 1000,
  once: false,
  demo: true,
  view: 'queues',
  theme: 'cyber',
  dlqLimit: 200,
};

export function useTopSimulator() {
  const sourceRef = useRef<TopDataSource | null>(null);
  const [state, setStateReact] = useState<TopState>(() => createInitialState(DEMO_OPTS));
  const stateRef = useRef<TopState>(state);
  const pollingRef = useRef(false);
  const pendingForceRef = useRef(false);
  const epochRef = useRef(0);
  const mountedRef = useRef(true);

  const commitState = useCallback((next: TopState) => {
    if (!mountedRef.current) return;
    stateRef.current = next;
    setStateReact(next);
  }, []);

  const pollOnce = useCallback(
    async (force: boolean) => {
      const src = sourceRef.current;
      if (!src) return;
      if (pollingRef.current) {
        if (force) pendingForceRef.current = true;
        return;
      }
      if (stateRef.current.frozen && !force) return;
      pollingRef.current = true;
      const myEpoch = epochRef.current;
      const alive = () => mountedRef.current && epochRef.current === myEpoch;
      try {
        const snap = await src.fetchSnapshot();
        if (!alive()) return;
        let cur = applySnapshot(stateRef.current, snap);
        if (cur.notice && Date.now() - cur.notice.at > 4000) cur = { ...cur, notice: null };
        commitState(cur);

        const reqJobId = cur.inspectJobId;
        const reqQueue = cur.inspectQueue;
        const reqDlq = cur.view === 'dlq' ? cur.dlqQueue : null;
        const reqWfId = cur.inspectWorkflowId;
        const reqWf = cur.view === 'workflows';
        if (reqJobId) {
          const detail = await src.fetchJobDetail(reqJobId);
          if (alive() && stateRef.current.inspectJobId === reqJobId) {
            commitState({ ...stateRef.current, inspectJobData: detail });
          }
        } else if (reqWfId && src.fetchWorkflowDetail) {
          const detail = await src.fetchWorkflowDetail(reqWfId);
          if (alive() && stateRef.current.inspectWorkflowId === reqWfId) {
            commitState({ ...stateRef.current, inspectWorkflowData: detail });
          }
          if (alive() && src.fetchWorkflows) {
            const wf = await src.fetchWorkflows(DEMO_OPTS.dlqLimit);
            if (alive()) commitState({ ...stateRef.current, workflows: wf });
          }
        } else if (reqQueue) {
          const detail = await src.fetchQueueDetail(reqQueue);
          if (alive() && stateRef.current.inspectQueue === reqQueue) {
            commitState({ ...stateRef.current, inspectData: detail });
          }
        } else if (reqDlq) {
          const triage = await src.fetchDlqTriage(reqDlq, DEMO_OPTS.dlqLimit);
          if (alive() && stateRef.current.view === 'dlq' && stateRef.current.dlqQueue === reqDlq) {
            commitState({ ...stateRef.current, dlqTriage: triage });
          }
        } else if (reqWf && src.fetchWorkflows) {
          const wf = await src.fetchWorkflows(DEMO_OPTS.dlqLimit);
          if (alive() && stateRef.current.view === 'workflows') {
            commitState({ ...stateRef.current, workflows: wf });
          }
        }
      } catch (err) {
        if (alive()) {
          const msg = err instanceof Error ? err.message : String(err);
          commitState(withTopEvent(stateRef.current, 'error', msg));
        }
      } finally {
        pollingRef.current = false;
        if (pendingForceRef.current && alive()) {
          pendingForceRef.current = false;
          void pollOnce(true);
        }
      }
    },
    [commitState]
  );

  const warmupAndBoot = useCallback(async () => {
    epochRef.current += 1;
    const myEpoch = epochRef.current;
    pendingForceRef.current = false;
    sourceRef.current?.close();
    const src = createDemoDataSource('demo');
    sourceRef.current = src;
    let boot = createInitialState(DEMO_OPTS);
    for (let i = 0; i < 24; i++) {
      const snap = await src.fetchSnapshot();
      if (!mountedRef.current || epochRef.current !== myEpoch) {
        src.close();
        return;
      }
      boot = applySnapshot(boot, snap);
    }
    if (src.fetchWorkflows) {
      const wf = await src.fetchWorkflows(DEMO_OPTS.dlqLimit);
      if (mountedRef.current && epochRef.current === myEpoch) boot = { ...boot, workflows: wf };
    }
    commitState(boot);
  }, [commitState]);

  useEffect(() => {
    mountedRef.current = true;
    void warmupAndBoot();
    return () => {
      mountedRef.current = false;
      epochRef.current += 1;
      sourceRef.current?.close();
      sourceRef.current = null;
    };
  }, [warmupAndBoot]);

  useEffect(() => {
    const id = setInterval(() => void pollOnce(false), state.intervalMs);
    return () => clearInterval(id);
  }, [state.intervalMs, pollOnce]);

  const dispatchAction = useCallback(
    async (action: TopAction) => {
      if (action.type === 'quit') {
        commitState(
          withTopEvent(
            stateRef.current,
            'info',
            'Demo runs live in your browser. Run "bunx bunqueue top --demo" in your terminal too.'
          )
        );
        return;
      }
      if (action.type === 'refresh') {
        await pollOnce(true);
        return;
      }
      if (action.type === 'set-interval') return;
      const src = sourceRef.current;
      if (!src) return;
      try {
        await executeTopAction(
          src,
          action,
          DEMO_OPTS,
          () => stateRef.current,
          commitState,
          () => pollOnce(true),
          () => {
            if (mountedRef.current) setStateReact({ ...stateRef.current });
          }
        );
      } catch (err) {
        const msg = err instanceof Error ? err.message : String(err);
        commitState(withTopEvent(stateRef.current, 'error', msg));
      }
    },
    [commitState, pollOnce]
  );

  const sendKey = useCallback(
    (key: KeyEvent) => {
      const next = reduceKey(stateRef.current, key);
      commitState(next.state);
      if (next.action) void dispatchAction(next.action);
    },
    [commitState, dispatchAction]
  );

  const selectIndex = useCallback(
    (index: number, queueName?: string) => {
      commitState({
        ...stateRef.current,
        selectedIndex: index,
        ...(queueName ? { selectedQueueName: queueName } : {}),
      });
    },
    [commitState]
  );

  const selectJobIndex = useCallback(
    (index: number) => commitState({ ...stateRef.current, inspectJobIndex: index }),
    [commitState]
  );

  const setTheme = useCallback(
    (theme: TopTheme) => {
      commitState({
        ...stateRef.current,
        theme,
        notice: { level: 'info', text: `Theme: ${theme}`, at: Date.now() },
      });
    },
    [commitState]
  );

  const handlePromptChange = useCallback(
    (val: string) => {
      const cur = stateRef.current;
      if (cur.inputPrompt) {
        commitState({ ...cur, inputPrompt: { ...cur.inputPrompt, value: val.slice(0, 512) } });
      } else if (cur.filterActive) {
        commitState(clampSelection({ ...cur, filterText: val.slice(0, 128) }, 0));
      }
    },
    [commitState]
  );

  return {
    state,
    sendKey,
    selectIndex,
    selectJobIndex,
    setTheme,
    handlePromptChange,
    reset: () => void warmupAndBoot(),
  };
}

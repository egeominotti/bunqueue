/** Interactive TTY loop, poll scheduler, and terminal lifecycle for `bunqueue top`. */

import { stdoutColorEnabled } from '../../shared/colorSupport';
import { executeTopAction, withTopEvent } from './actions';
import { renderFrame, toInteractiveFrame } from './render';
import {
  applySnapshot,
  createInitialState,
  parseKeyChunk,
  reduceKey,
  visibleQueues,
} from './state';
import type { TopAction, TopCliOptions, TopDataSource, TopState } from './types';

const NOTICE_TTL_MS = 3500;

export interface TopInteractiveIo {
  readonly color?: boolean;
  readonly getSize: () => { cols: number; rows: number };
  readonly write: (text: string) => void;
  readonly setRawMode?: (raw: boolean) => void;
  readonly resumeInput: () => void;
  readonly pauseInput: () => void;
  readonly onInput: (fn: (chunk: Buffer | string) => void) => void;
  readonly offInput: (fn: (chunk: Buffer | string) => void) => void;
  readonly onInputEnd: (fn: () => void) => void;
  readonly offInputEnd: (fn: () => void) => void;
  readonly onResize: (fn: () => void) => void;
  readonly offResize: (fn: () => void) => void;
  readonly onSignal: (sig: 'SIGINT' | 'SIGTERM' | 'SIGHUP', fn: () => void) => void;
  readonly offSignal: (sig: 'SIGINT' | 'SIGTERM' | 'SIGHUP', fn: () => void) => void;
}

function defaultInteractiveIo(): TopInteractiveIo {
  const stdin = process.stdin;
  const stdout = process.stdout;
  return {
    color: stdoutColorEnabled(),
    getSize: () => ({ cols: stdout.columns || 110, rows: stdout.rows || 30 }),
    write: (text) => void stdout.write(text),
    setRawMode:
      typeof stdin.setRawMode === 'function' ? (raw) => void stdin.setRawMode(raw) : undefined,
    resumeInput: () => void stdin.resume(),
    pauseInput: () => void stdin.pause(),
    onInput: (fn) => void stdin.on('data', fn),
    offInput: (fn) => void stdin.off('data', fn),
    onInputEnd: (fn) => void stdin.on('end', fn),
    offInputEnd: (fn) => void stdin.off('end', fn),
    onResize: (fn) => void stdout.on('resize', fn),
    offResize: (fn) => void stdout.off('resize', fn),
    onSignal: (sig, fn) => void process.on(sig, fn),
    offSignal: (sig, fn) => void process.off(sig, fn),
  };
}

function errMsg(err: unknown): string {
  return err instanceof Error ? err.message : String(err);
}

/** Pre-populate initial state (and warm up demo sparklines when `--demo` is enabled). */
export async function loadInitialTopState(
  source: TopDataSource,
  cliOpts: TopCliOptions
): Promise<TopState> {
  let state = createInitialState(cliOpts);
  const warmup = cliOpts.demo ? 24 : 1;
  for (let i = 0; i < warmup; i++) {
    const snap = await source.fetchSnapshot();
    state = applySnapshot(state, snap);
  }
  return state;
}

/** Run the live interactive alt-screen TUI loop with safe poll concurrency and terminal cleanup. */
export async function runInteractiveTui(
  source: TopDataSource,
  cliOpts: TopCliOptions,
  io: TopInteractiveIo = defaultInteractiveIo()
): Promise<number> {
  const color = io.color ?? stdoutColorEnabled();
  let state: TopState = await loadInitialTopState(source, cliOpts);

  if (state.view === 'dlq') {
    const target = state.dlqQueue ?? visibleQueues(state)[0]?.name ?? null;
    if (target) {
      const triage = await source.fetchDlqTriage(target, cliOpts.dlqLimit);
      state = { ...state, dlqQueue: target, dlqTriage: triage };
    }
  }

  return new Promise<number>((resolve, reject) => {
    let exited = false;
    let pollTimer: ReturnType<typeof setTimeout> | null = null;
    let polling = false;
    let pendingForcePoll = false;
    let enteredAlt = false;
    let rawMode = false;

    const draw = () => {
      if (exited) return;
      if (state.notice && Date.now() - state.notice.at > NOTICE_TTL_MS) {
        state = { ...state, notice: null };
      }
      const { cols, rows } = io.getSize();
      try {
        io.write(toInteractiveFrame(renderFrame(state, cols, rows, color)));
      } catch {
        cleanup(0);
      }
    };

    const cleanup = (code: number, fatalErr?: unknown) => {
      if (exited) return;
      exited = true;
      if (pollTimer) clearTimeout(pollTimer);
      io.offInput(onData);
      io.offInputEnd(onSignal);
      io.offResize(draw);
      io.offSignal('SIGINT', onSignal);
      io.offSignal('SIGTERM', onSignal);
      io.offSignal('SIGHUP', onSignal);
      if (rawMode && io.setRawMode) {
        try {
          io.setRawMode(false);
        } catch {
          // Stream already closed.
        }
      }
      try {
        io.pauseInput();
      } catch {
        // Stream already closed.
      }
      if (enteredAlt) {
        try {
          io.write('\x1b[?25h\x1b[?1049l');
        } catch {
          // stdout already closed (e.g. EPIPE).
        }
      }
      try {
        source.close();
      } catch {
        // Best-effort source shutdown.
      }
      if (fatalErr !== undefined) reject(fatalErr);
      else resolve(code);
    };

    const scheduleNext = () => {
      if (exited) return;
      if (pollTimer) clearTimeout(pollTimer);
      pollTimer = setTimeout(() => void pollOnce(false), state.intervalMs);
    };

    const pollOnce = async (force: boolean) => {
      if (exited) return;
      if (polling) {
        if (force) pendingForcePoll = true;
        return;
      }
      if (state.frozen && !force) {
        scheduleNext();
        return;
      }
      polling = true;
      try {
        const snap = await source.fetchSnapshot();
        if (exited) return;
        state = applySnapshot(state, snap);

        const reqJobId = state.inspectJobId;
        const reqQueue = state.inspectQueue;
        const reqDlqQueue = state.view === 'dlq' ? state.dlqQueue : null;

        try {
          if (reqJobId) {
            const detail = await source.fetchJobDetail(reqJobId);
            if (!exited && state.inspectJobId === reqJobId) {
              state = { ...state, inspectJobData: detail };
            }
          } else if (reqQueue) {
            const detail = await source.fetchQueueDetail(reqQueue);
            if (!exited && state.inspectQueue === reqQueue) {
              state = { ...state, inspectData: detail };
            }
          } else if (reqDlqQueue) {
            const triage = await source.fetchDlqTriage(reqDlqQueue, cliOpts.dlqLimit);
            if (!exited && state.view === 'dlq' && state.dlqQueue === reqDlqQueue) {
              state = { ...state, dlqTriage: triage };
            }
          }
        } catch (detailErr) {
          if (detailErr instanceof Error && detailErr.name === 'BrokerCommandError') {
            if (!exited) state = { ...state, lastError: errMsg(detailErr) };
          } else {
            throw detailErr;
          }
        }
      } catch (err) {
        if (!exited) {
          state = { ...state, reconnecting: true, lastError: errMsg(err) };
        }
      } finally {
        polling = false;
        if (!exited) {
          draw();
          if (pendingForcePoll) {
            pendingForcePoll = false;
            void pollOnce(true);
          } else {
            scheduleNext();
          }
        }
      }
    };

    const dispatch = async (action: TopAction) => {
      if (action.type === 'quit') return cleanup(0);
      if (action.type === 'refresh') return pollOnce(true);
      if (action.type === 'set-interval') return scheduleNext();
      try {
        await executeTopAction(
          source,
          action,
          cliOpts,
          () => state,
          (s) => {
            if (!exited) state = s;
          },
          () => pollOnce(true),
          draw
        );
      } catch (err) {
        if (!exited) {
          state = withTopEvent(state, 'error', errMsg(err));
          draw();
        }
      }
    };

    const onData = (chunk: Buffer | string) => {
      if (exited) return;
      const text = typeof chunk === 'string' ? chunk : chunk.toString('utf8');
      for (const key of parseKeyChunk(text)) {
        if (key.name === 'ctrl-l') {
          draw();
          continue;
        }
        const next = reduceKey(state, key);
        state = next.state;
        draw();
        if (next.action) {
          void dispatch(next.action);
          if (next.action.type === 'quit') return;
        }
      }
    };

    const onSignal = () => cleanup(0);

    try {
      io.onSignal('SIGINT', onSignal);
      io.onSignal('SIGTERM', onSignal);
      io.onSignal('SIGHUP', onSignal);
      io.write('\x1b[?1049h\x1b[?25l');
      enteredAlt = true;
      if (io.setRawMode) {
        io.setRawMode(true);
        rawMode = true;
      }
      io.resumeInput();
      io.onInput(onData);
      io.onInputEnd(onSignal);
      io.onResize(draw);
      draw();
      scheduleNext();
    } catch (err) {
      cleanup(1, err);
    }
  });
}

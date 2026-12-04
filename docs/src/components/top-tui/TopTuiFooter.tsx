/** Context-aware footer: [y/N] confirm modal, inline palette/filter prompt, action pills, notices. */

import type { RefObject } from 'react';
import type { KeyEvent, TopState } from '../../../../src/cli/top/types';

interface FooterProps {
  readonly state: TopState;
  readonly inputId: string;
  readonly inputRef: RefObject<HTMLInputElement | null>;
  readonly onKey: (key: KeyEvent) => void;
  readonly onPromptChange: (value: string) => void;
  readonly onPromptKeyDown: (e: React.KeyboardEvent<HTMLInputElement>) => void;
  readonly onPromptDone: () => void;
}

interface ActionSpec {
  readonly label: string;
  readonly key: KeyEvent;
}

function actionsForState(state: TopState): readonly ActionSpec[] {
  if (state.inspectJobId) {
    return [
      { label: 'Esc Back', key: { name: 'escape' } },
      { label: 'm Promote', key: { name: 'char', char: 'm' } },
      { label: 'x Cancel', key: { name: 'char', char: 'x' } },
      { label: 'X Discard', key: { name: 'char', char: 'X' } },
    ];
  }
  if (state.inspectQueue) {
    return [
      { label: 'Esc Back', key: { name: 'escape' } },
      { label: 'Enter Job+Logs', key: { name: 'enter' } },
      { label: 'p Pause/Resume', key: { name: 'char', char: 'p' } },
      { label: 'l Rate', key: { name: 'char', char: 'l' } },
      { label: 'n Push Job', key: { name: 'char', char: 'n' } },
      { label: 'd DLQ', key: { name: 'char', char: 'd' } },
    ];
  }
  if (state.view === 'dlq') {
    return [
      { label: 'Enter Inspect Sample', key: { name: 'enter' } },
      { label: 'R Canary Retry', key: { name: 'char', char: 'R' } },
      { label: 'A Retry All', key: { name: 'char', char: 'A' } },
      { label: 'P Purge', key: { name: 'char', char: 'P' } },
      { label: 'Esc Queues', key: { name: 'escape' } },
    ];
  }
  if (state.view === 'webhooks') {
    return [
      { label: 'e Enable/Disable', key: { name: 'char', char: 'e' } },
      { label: 'X Remove', key: { name: 'char', char: 'X' } },
    ];
  }
  if (state.view === 'crons') {
    return [{ label: 'X Delete Cron', key: { name: 'char', char: 'X' } }];
  }
  if (state.inspectWorkflowId) {
    return [
      { label: 'Esc Back', key: { name: 'escape' } },
      { label: 's Send Signal', key: { name: 'char', char: 's' } },
    ];
  }
  if (state.view === 'workflows') {
    return [
      { label: 'Enter Inspect Steps', key: { name: 'enter' } },
      { label: 's Send Signal', key: { name: 'char', char: 's' } },
    ];
  }
  if (state.view === 'nodes') {
    return [
      { label: 'Enter Focus Node', key: { name: 'enter' } },
      { label: 'a All Nodes', key: { name: 'char', char: 'a' } },
      { label: '[ Prev', key: { name: 'char', char: '[' } },
      { label: '] Next', key: { name: 'char', char: ']' } },
    ];
  }
  if (state.view === 'activity') {
    return [{ label: 'M Compact Memory', key: { name: 'char', char: 'M' } }];
  }
  return [
    { label: 'Enter Inspect', key: { name: 'enter' } },
    { label: 'p Pause/Resume', key: { name: 'char', char: 'p' } },
    { label: 'd DLQ Triage', key: { name: 'char', char: 'd' } },
    { label: 'l Rate', key: { name: 'char', char: 'l' } },
    { label: 'n Push', key: { name: 'char', char: 'n' } },
    { label: 'D Drain', key: { name: 'char', char: 'D' } },
  ];
}

export function TopTuiFooter({
  state,
  inputId,
  inputRef,
  onKey,
  onPromptChange,
  onPromptKeyDown,
  onPromptDone,
}: FooterProps) {
  const promptActive = Boolean(state.inputPrompt || state.filterActive);
  const promptPrefix = state.inputPrompt
    ? state.inputPrompt.kind === 'command'
      ? ':'
      : `${state.inputPrompt.label}: `
    : 'Filter: /';
  const promptValue = state.inputPrompt ? state.inputPrompt.value : state.filterText;

  return (
    <div className="tt-footer">
      {state.confirm ? (
        <div className="tt-confirm-bar">
          <span className="tt-confirm-badge">CONFIRM</span>
          <span className="tt-yellow tt-bold">{state.confirm.message}</span>
          <div className="tt-confirm-btns">
            <button
              type="button"
              className="tt-action-btn tt-action-danger"
              onClick={() => onKey({ name: 'char', char: 'y' })}
            >
              Yes (y)
            </button>
            <button
              type="button"
              className="tt-action-btn"
              onClick={() => onKey({ name: 'char', char: 'n' })}
            >
              Cancel (n)
            </button>
          </div>
        </div>
      ) : promptActive ? (
        <div className="tt-prompt-bar">
          <label className="tt-accent tt-bold" htmlFor={inputId}>
            {promptPrefix}
          </label>
          <input
            ref={inputRef}
            id={inputId}
            type="text"
            className="tt-prompt-input"
            value={promptValue}
            placeholder={
              state.inputPrompt?.kind === 'command'
                ? 'theme tokyo | nodes | node bq-eu-2 | wf | dlq | pause billing-webhooks | compact'
                : state.inputPrompt?.kind === 'signal-workflow'
                  ? 'payment.approved={"approvedBy":"ops"}'
                  : state.inputPrompt?.kind === 'push-job'
                    ? '{"email":"ops@acme.io"}'
                    : ''
            }
            onChange={(e) => onPromptChange(e.target.value)}
            onKeyDown={onPromptKeyDown}
          />
          <button
            type="button"
            className="tt-action-btn"
            onClick={() => {
              onKey({ name: 'enter' });
              onPromptDone();
            }}
          >
            Enter
          </button>
          <button
            type="button"
            className="tt-action-btn"
            onClick={() => {
              onKey({ name: 'escape' });
              onPromptDone();
            }}
          >
            Esc
          </button>
        </div>
      ) : (
        <div className="tt-footer-normal">
          <div className="tt-action-bar">
            {actionsForState(state).map((act) => (
              <button
                key={act.label}
                type="button"
                className="tt-action-btn"
                onClick={() => onKey(act.key)}
              >
                {act.label}
              </button>
            ))}
            <button
              type="button"
              className="tt-action-btn"
              onClick={() => onKey({ name: 'char', char: '?' })}
            >
              ? Help
            </button>
          </div>
          {state.notice && (
            <div
              role="status"
              aria-live="polite"
              className={`tt-notice ${
                state.notice.level === 'error'
                  ? 'tt-red'
                  : state.notice.level === 'warn'
                    ? 'tt-yellow'
                    : state.notice.level === 'ok'
                      ? 'tt-green'
                      : 'tt-accent'
              }`}
            >
              {state.notice.text}
            </div>
          )}
        </div>
      )}
    </div>
  );
}

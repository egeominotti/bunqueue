/**
 * Live interactive browser simulator for `bunqueue top`.
 * Executes the exact same demo engine, state reducer, DLQ clusterer, command palette,
 * Braille chart renderer, and action dispatcher as `bunqueue top --demo` in the CLI.
 */

import { useEffect, useId, useRef, useState } from 'react';
import { TopTuiEntityPane } from './TopTuiEntityPanes';
import { TopTuiFooter } from './TopTuiFooter';
import { TopTuiHeader } from './TopTuiHeader';
import { TopTuiInspectPane } from './TopTuiInspectPanes';
import { TopTuiNodesPane } from './TopTuiNodesPane';
import { TopTuiQueuesPane, TopTuiSplitPreview } from './TopTuiQueuesPane';
import { TopTuiWorkflowsPane } from './TopTuiWorkflowsPane';
import { mapDomKey, themeCssVars } from './topTuiTheme';
import { useTopSimulator } from './useTopSimulator';
import './top-tui.css';
import './top-tui-panes.css';
import './top-tui-footer.css';

export interface TopTuiSimulatorProps {
  /** Show one-click guided scenario pills above the terminal frame. */
  showPresets?: boolean;
}

type PresetId = 'queues' | 'dlq' | 'workflows' | 'nodes' | 'inspect' | 'incident' | 'palette';

export default function TopTuiSimulator({ showPresets = false }: TopTuiSimulatorProps) {
  const { state, sendKey, selectIndex, selectJobIndex, setTheme, handlePromptChange, reset } =
    useTopSimulator();
  const [focused, setFocused] = useState(false);
  const inputRef = useRef<HTMLInputElement>(null);
  const containerRef = useRef<HTMLDivElement>(null);
  const presetTimerRef = useRef<ReturnType<typeof setTimeout> | null>(null);
  const inputId = useId();

  useEffect(() => {
    if (state.inputPrompt || state.filterActive) inputRef.current?.focus();
  }, [state.inputPrompt, state.filterActive]);

  useEffect(
    () => () => {
      if (presetTimerRef.current) clearTimeout(presetTimerRef.current);
    },
    []
  );

  const runPreset = (preset: PresetId) => {
    if (presetTimerRef.current) {
      clearTimeout(presetTimerRef.current);
      presetTimerRef.current = null;
    }
    sendKey({ name: 'escape' });
    sendKey({ name: 'escape' });
    sendKey({ name: 'escape' });
    if (preset === 'queues') {
      sendKey({ name: 'char', char: '1' });
      containerRef.current?.focus();
      return;
    }
    if (preset === 'dlq') {
      sendKey({ name: 'char', char: '4' });
      containerRef.current?.focus();
      return;
    }
    if (preset === 'workflows') {
      sendKey({ name: 'char', char: '7' });
      containerRef.current?.focus();
      return;
    }
    if (preset === 'nodes') {
      sendKey({ name: 'char', char: '8' });
      containerRef.current?.focus();
      return;
    }
    if (preset === 'inspect') {
      sendKey({ name: 'char', char: '1' });
      sendKey({ name: 'enter' });
      presetTimerRef.current = setTimeout(() => {
        presetTimerRef.current = null;
        sendKey({ name: 'enter' });
      }, 60);
      containerRef.current?.focus();
      return;
    }
    if (preset === 'incident') {
      sendKey({ name: 'char', char: '1' });
      sendKey({ name: 'char', char: 'p' });
      presetTimerRef.current = setTimeout(() => {
        presetTimerRef.current = null;
        sendKey({ name: 'char', char: '4' });
      }, 120);
      containerRef.current?.focus();
      return;
    }
    sendKey({ name: 'char', char: ':' });
    handlePromptChange('theme tokyo');
  };

  const activePreset: PresetId | null =
    state.inputPrompt?.kind === 'command'
      ? 'palette'
      : state.inspectJobId || state.inspectQueue
        ? 'inspect'
        : state.view === 'nodes'
          ? 'nodes'
          : state.view === 'workflows'
            ? 'workflows'
            : state.view === 'dlq'
              ? 'dlq'
              : state.view === 'queues'
                ? 'queues'
                : null;

  const handleContainerKeyDown = (e: React.KeyboardEvent<HTMLDivElement>) => {
    if (document.activeElement === inputRef.current) return;
    if (e.target instanceof HTMLElement && e.target.closest('button, input, a, textarea, select')) {
      return;
    }
    const mapped = mapDomKey(e);
    if (!mapped) return;
    e.preventDefault();
    sendKey(mapped);
  };

  const handlePromptKeyDown = (e: React.KeyboardEvent<HTMLInputElement>) => {
    if (e.key === 'Enter' || e.key === 'Escape') {
      e.preventDefault();
      sendKey({ name: e.key === 'Enter' ? 'enter' : 'escape' });
      containerRef.current?.focus();
    }
  };

  const isOverlayOrDlq =
    state.showHelp ||
    Boolean(state.inspectJobId) ||
    Boolean(state.inspectQueue) ||
    state.view === 'dlq';

  return (
    <div className="tt-stage not-content">
      {showPresets && (
        <div className="tt-presets" role="toolbar" aria-label="Interactive walkthrough scenarios">
          <span className="tt-presets-label">Try live:</span>
          <button
            type="button"
            className={`tt-preset-btn ${activePreset === 'queues' ? 'is-active' : ''}`}
            onClick={() => runPreset('queues')}
          >
            <kbd>1</kbd> Live Queues
          </button>
          <button
            type="button"
            className={`tt-preset-btn ${activePreset === 'dlq' ? 'is-active' : ''}`}
            onClick={() => runPreset('dlq')}
          >
            <kbd>4</kbd> Clustered DLQ Triage
          </button>
          <button
            type="button"
            className={`tt-preset-btn ${activePreset === 'workflows' ? 'is-active' : ''}`}
            onClick={() => runPreset('workflows')}
          >
            <kbd>7</kbd> Workflows &amp; Signals
          </button>
          <button
            type="button"
            className={`tt-preset-btn ${activePreset === 'nodes' ? 'is-active' : ''}`}
            onClick={() => runPreset('nodes')}
          >
            <kbd>8</kbd> Cluster Nodes
          </button>
          <button
            type="button"
            className={`tt-preset-btn ${activePreset === 'inspect' ? 'is-active' : ''}`}
            onClick={() => runPreset('inspect')}
          >
            <kbd>Enter</kbd> Inspect Job &amp; Logs
          </button>
          <button type="button" className="tt-preset-btn" onClick={() => runPreset('incident')}>
            <kbd>p</kbd> Pause Queue &amp; Triage
          </button>
          <button
            type="button"
            className={`tt-preset-btn ${activePreset === 'palette' ? 'is-active' : ''}`}
            onClick={() => runPreset('palette')}
          >
            <kbd>:</kbd> Command Palette
          </button>
        </div>
      )}
      <div
        ref={containerRef}
        className={`tt-window ${focused ? 'tt-focused' : ''}`}
        data-top-theme={state.theme}
        style={themeCssVars(state.theme)}
        tabIndex={0}
        role="region"
        aria-label="Interactive bunqueue top terminal simulator"
        onKeyDown={handleContainerKeyDown}
        onFocus={() => setFocused(true)}
        onBlur={(e) => {
          if (!e.currentTarget.contains(e.relatedTarget as Node | null)) setFocused(false);
        }}
      >
        <TopTuiHeader
          state={state}
          focused={focused}
          onTheme={setTheme}
          onKey={sendKey}
          onReset={reset}
        />
        <div className="tt-screen">
          {isOverlayOrDlq ? (
            <TopTuiInspectPane
              state={state}
              onSelectIndex={selectIndex}
              onSelectJobIndex={selectJobIndex}
              onKey={sendKey}
            />
          ) : state.view === 'nodes' ? (
            <TopTuiNodesPane state={state} onSelectIndex={selectIndex} onKey={sendKey} />
          ) : state.view === 'workflows' ? (
            <TopTuiWorkflowsPane state={state} onSelectIndex={selectIndex} onKey={sendKey} />
          ) : state.view === 'queues' ? (
            <TopTuiQueuesPane state={state} onSelectIndex={selectIndex} onKey={sendKey} />
          ) : (
            <TopTuiEntityPane state={state} onSelectIndex={selectIndex} />
          )}
          <TopTuiSplitPreview state={state} onKey={sendKey} />
          <TopTuiFooter
            state={state}
            inputId={inputId}
            inputRef={inputRef}
            onKey={sendKey}
            onPromptChange={handlePromptChange}
            onPromptKeyDown={handlePromptKeyDown}
            onPromptDone={() => containerRef.current?.focus()}
          />
        </div>
      </div>
    </div>
  );
}

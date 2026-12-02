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
import { TopTuiQueuesPane, TopTuiSplitPreview } from './TopTuiQueuesPane';
import { mapDomKey, themeCssVars } from './topTuiTheme';
import { useTopSimulator } from './useTopSimulator';
import './top-tui.css';
import './top-tui-panes.css';
import './top-tui-footer.css';

export default function TopTuiSimulator() {
  const { state, sendKey, selectIndex, selectJobIndex, setTheme, handlePromptChange, reset } =
    useTopSimulator();
  const [focused, setFocused] = useState(false);
  const inputRef = useRef<HTMLInputElement>(null);
  const containerRef = useRef<HTMLDivElement>(null);
  const inputId = useId();

  useEffect(() => {
    if (state.inputPrompt || state.filterActive) inputRef.current?.focus();
  }, [state.inputPrompt, state.filterActive]);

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
    <div
      ref={containerRef}
      className={`tt-window not-content ${focused ? 'tt-focused' : ''}`}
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
  );
}

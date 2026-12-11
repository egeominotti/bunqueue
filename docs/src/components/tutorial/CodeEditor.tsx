import { Fragment, useMemo, useRef, type KeyboardEvent } from 'react';
import { highlightTypeScript } from '../../lib/tutorial/highlighter';

interface CodeEditorProps {
  code: string;
  isRunning: boolean;
  sandboxMode: boolean;
  onChange: (nextCode: string) => void;
  onRun: () => void;
  onReset: () => void;
}

export default function CodeEditor({
  code,
  isRunning,
  sandboxMode,
  onChange,
  onRun,
  onReset,
}: CodeEditorProps) {
  const textareaRef = useRef<HTMLTextAreaElement>(null);
  const highlightRef = useRef<HTMLPreElement>(null);
  const gutterRef = useRef<HTMLDivElement>(null);

  const lines = useMemo(() => highlightTypeScript(code), [code]);
  const lineCount = Math.max(1, lines.length);

  const syncScroll = () => {
    const ta = textareaRef.current;
    if (!ta) return;
    if (highlightRef.current) {
      highlightRef.current.scrollTop = ta.scrollTop;
      highlightRef.current.scrollLeft = ta.scrollLeft;
    }
    if (gutterRef.current) {
      gutterRef.current.scrollTop = ta.scrollTop;
    }
  };

  const handleKeyDown = (e: KeyboardEvent<HTMLTextAreaElement>) => {
    if ((e.metaKey || e.ctrlKey) && e.key === 'Enter') {
      e.preventDefault();
      onRun();
      return;
    }

    if (e.key !== 'Tab') return;
    e.preventDefault();

    const ta = e.currentTarget;
    const start = ta.selectionStart;
    const end = ta.selectionEnd;

    if (e.shiftKey) {
      const lineStart = code.lastIndexOf('\n', start - 1) + 1;
      const linePrefix = code.slice(lineStart, lineStart + 2);
      const remove = linePrefix === '  ' ? 2 : linePrefix.startsWith(' ') ? 1 : 0;
      if (remove === 0) return;
      const next = code.slice(0, lineStart) + code.slice(lineStart + remove);
      onChange(next);
      requestAnimationFrame(() => {
        ta.selectionStart = Math.max(lineStart, start - remove);
        ta.selectionEnd = Math.max(lineStart, end - remove);
      });
      return;
    }

    const next = `${code.slice(0, start)}  ${code.slice(end)}`;
    onChange(next);
    requestAnimationFrame(() => {
      ta.selectionStart = start + 2;
      ta.selectionEnd = start + 2;
    });
  };

  return (
    <section className="bqt-editor" aria-label="TypeScript code editor">
      <header className="bqt-pane-head">
        <div className="bqt-file-tabs">
          <span className="bqt-file-tab">index.ts</span>
          <span className="bqt-env-badge">
            {sandboxMode ? 'Sandbox · In-Browser' : 'TypeScript · In-Browser'}
          </span>
        </div>
        <div className="bqt-editor-actions">
          <button
            type="button"
            className="bqt-btn bqt-btn-ghost"
            onClick={onReset}
            disabled={isRunning}
          >
            Reset
          </button>
          <button
            type="button"
            className="bqt-btn bqt-btn-primary"
            onClick={onRun}
            disabled={isRunning}
          >
            <span>{isRunning ? 'Running...' : 'Run'}</span>
            {!isRunning && <kbd className="bqt-kbd">⌘/Ctrl+↵</kbd>}
          </button>
        </div>
      </header>

      <div className="bqt-editor-body">
        <div className="bqt-gutter" ref={gutterRef} aria-hidden="true">
          {Array.from({ length: lineCount }, (_, idx) => (
            <span key={idx + 1} className="bqt-gutter-num">
              {idx + 1}
            </span>
          ))}
        </div>
        <div className="bqt-code-stage">
          <pre className="bqt-highlight" ref={highlightRef} aria-hidden="true">
            {lines.map((line, i) => (
              <Fragment key={i}>
                {line.map((tok, j) => (
                  <span
                    key={j}
                    className={tok.kind === 'plain' ? undefined : `bqt-tok-${tok.kind}`}
                  >
                    {tok.text}
                  </span>
                ))}
                {i < lines.length - 1 ? '\n' : null}
              </Fragment>
            ))}
            {code.endsWith('\n') ? ' ' : null}
          </pre>
          <textarea
            ref={textareaRef}
            className="bqt-textarea"
            aria-label="Lesson TypeScript code"
            value={code}
            onChange={(e) => onChange(e.target.value)}
            onScroll={syncScroll}
            onKeyDown={handleKeyDown}
            spellCheck={false}
            autoCapitalize="off"
            autoComplete="off"
            autoCorrect="off"
          />
        </div>
      </div>
    </section>
  );
}

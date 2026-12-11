import { Fragment, useEffect, useMemo, useState, type ReactNode } from 'react';
import { highlightTypeScript } from '../../lib/tutorial/highlighter';
import type { TutorialLesson, TutorialRunResult } from '../../lib/tutorial/types';

interface LessonPaneProps {
  lesson: TutorialLesson;
  totalLessons: number;
  completedCount: number;
  isSolved: boolean;
  sandboxMode: boolean;
  result: TutorialRunResult | null;
  hasPrev: boolean;
  hasNext: boolean;
  onPrev: () => void;
  onNext: () => void;
  onApplySolution: () => void;
  onExitSandbox: () => void;
}

const BTN_SM = 'bqt-btn bqt-btn-ghost bqt-btn-sm';
const APIS =
  'Queue Worker QueueEvents Bunqueue FlowProducer UnrecoverableError Workflow Engine sleep'.split(
    ' '
  );

function renderInline(text: string): ReactNode[] {
  return text.split(/(`[^`]+`|\*\*[^*]+\*\*)/g).map((s, i) => {
    if (s.startsWith('`') && s.endsWith('`')) return <code key={i}>{s.slice(1, -1)}</code>;
    if (s.startsWith('**') && s.endsWith('**')) return <strong key={i}>{s.slice(2, -2)}</strong>;
    return <Fragment key={i}>{s}</Fragment>;
  });
}

function renderExplanation(text: string): ReactNode[] {
  return text
    .trim()
    .split(/\n\n+/)
    .map((block, idx) => {
      const rows = block
        .split('\n')
        .map((l) => l.trim())
        .filter(Boolean);
      if (rows.length > 0 && rows.every((l) => l.startsWith('- '))) {
        return (
          <ul key={idx} className="bqt-prose-list">
            {rows.map((l, i) => (
              <li key={i}>{renderInline(l.slice(2))}</li>
            ))}
          </ul>
        );
      }
      return (
        <p key={idx} className="bqt-prose-p">
          {renderInline(rows.join(' '))}
        </p>
      );
    });
}

export default function LessonPane(p: LessonPaneProps) {
  const { lesson, totalLessons, completedCount, isSolved, sandboxMode, result } = p;
  const [open, setOpen] = useState({ hint: false, answer: false });
  useEffect(() => setOpen({ hint: false, answer: false }), [lesson.id]);
  const solution = useMemo(() => highlightTypeScript(lesson.solutionCode), [lesson.solutionCode]);
  const solved = isSolved || Boolean(result?.passed);
  const toggle = (k: 'hint' | 'answer') => setOpen((o) => ({ ...o, [k]: !o[k] }));

  return (
    <aside className="bqt-lesson" aria-label="Lesson instructions">
      <div className="bqt-lesson-body">
        {completedCount >= totalLessons && totalLessons > 0 && (
          <div className="bqt-celebrate" role="status">
            <strong>
              {completedCount}/{totalLessons} complete!
            </strong>{' '}
            Try the <a href="/guide/quickstart/">Quick Start</a>.
          </div>
        )}

        <div className="bqt-lesson-meta">
          <span className="bqt-chapter-pill">
            {sandboxMode ? 'Free-Play Mode' : lesson.chapter}
          </span>
          <span className="bqt-step-num">
            {sandboxMode ? 'No checks' : `Lesson ${lesson.number} / ${totalLessons}`}
          </span>
        </div>
        <h2 className="bqt-lesson-title">{sandboxMode ? 'In-Browser Sandbox' : lesson.title}</h2>
        <p className="bqt-lesson-summary">
          {sandboxMode
            ? 'Write any bunqueue TypeScript snippet freely. Jobs, token streams, and workflows update live on the right.'
            : renderInline(lesson.summary)}
        </p>

        {sandboxMode ? (
          <div className="bqt-assignment">
            <span className="bqt-assignment-label">Available Globals</span>
            <div className="bqt-api-chips">
              {APIS.map((api) => (
                <code key={api}>{api}</code>
              ))}
            </div>
            <p className="bqt-prose-p">
              Edit <code>index.ts</code> and press <strong>Run</strong> (<code>Cmd/Ctrl+Enter</code>
              ), then explore Queue Lanes, streams, and workflows below.
            </p>
            <button type="button" className="bqt-btn bqt-btn-ghost" onClick={p.onExitSandbox}>
              Return to Lesson {lesson.number}
            </button>
          </div>
        ) : (
          <>
            <div className="bqt-prose">{renderExplanation(lesson.explanation)}</div>
            <div className={`bqt-assignment ${solved ? 'is-solved' : ''}`}>
              <div className="bqt-assignment-head">
                <span className="bqt-assignment-label">Assignment</span>
                <span className={`bqt-status-pill ${solved ? 'is-pass' : ''}`}>
                  {solved ? 'Solved ✓' : 'Not yet'}
                </span>
              </div>
              <p className="bqt-assignment-text">{renderInline(lesson.assignment)}</p>
              {result && (
                <div className={`bqt-check-note ${result.passed ? 'is-pass' : 'is-fail'}`}>
                  {result.checkMessage}
                </div>
              )}
              <div className="bqt-disclosure-row">
                <button
                  type="button"
                  className={BTN_SM}
                  aria-expanded={open.hint}
                  onClick={() => toggle('hint')}
                >
                  {open.hint ? 'Hide Hint' : 'Show Hint'}
                </button>
                <button
                  type="button"
                  className={BTN_SM}
                  aria-expanded={open.answer}
                  onClick={() => toggle('answer')}
                >
                  {open.answer ? 'Hide Answer' : 'Show Answer'}
                </button>
              </div>
              {open.hint && <div className="bqt-hint-box">{renderInline(lesson.hint)}</div>}
              {open.answer && (
                <div className="bqt-answer-box">
                  <div className="bqt-answer-head">
                    <span>Reference solution</span>
                    <button
                      type="button"
                      className="bqt-btn bqt-btn-primary bqt-btn-sm"
                      onClick={p.onApplySolution}
                    >
                      Apply Solution
                    </button>
                  </div>
                  <pre className="bqt-answer-code">
                    {solution.map((line, i) => (
                      <Fragment key={i}>
                        {line.map((t, j) => (
                          <span
                            key={j}
                            className={t.kind === 'plain' ? undefined : `bqt-tok-${t.kind}`}
                          >
                            {t.text}
                          </span>
                        ))}
                        {i < solution.length - 1 ? '\n' : null}
                      </Fragment>
                    ))}
                  </pre>
                </div>
              )}
            </div>
          </>
        )}
      </div>

      <footer className="bqt-lesson-foot">
        <button
          type="button"
          className="bqt-btn bqt-btn-ghost"
          onClick={p.onPrev}
          disabled={!p.hasPrev || sandboxMode}
        >
          ← Previous
        </button>
        <button
          type="button"
          className="bqt-btn bqt-btn-primary"
          onClick={p.onNext}
          disabled={!p.hasNext || sandboxMode}
        >
          Next →
        </button>
      </footer>
    </aside>
  );
}

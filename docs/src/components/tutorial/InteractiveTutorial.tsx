import { useEffect, useMemo, useRef, useState } from 'react';
import { TUTORIAL_CHAPTERS, TUTORIAL_LESSONS } from '../../data/tutorialLessons';
import { runTutorialLesson, runTutorialSandbox } from '../../lib/tutorial/executor';
import type {
  TutorialChapter,
  TutorialLesson,
  TutorialRunResult,
  TutorialSnapshot,
} from '../../lib/tutorial/types';
import CodeEditor from './CodeEditor';
import LessonPane from './LessonPane';
import OutputPane, { type OutputTab } from './OutputPane';
import './tutorial.css';

type RunState = { running: boolean; snapshot: TutorialSnapshot; result: TutorialRunResult | null };

const STORAGE_KEY = 'bq-tutorial-progress-v1';
const EMPTY_SNAP: TutorialSnapshot = { jobs: [], logs: [], streams: {}, workflows: [], events: [] };
const IDLE_RUN: RunState = { running: false, snapshot: EMPTY_SNAP, result: null };
const SANDBOX_TEMPLATE = `import { Queue, Worker, Workflow, Engine } from 'bunqueue/client';
const queue = new Queue('sandbox');
const worker = new Worker('sandbox', async (job) => {
  await job.updateProgress(50);
  if (job.name === 'stream-reply') {
    for (const t of ['bunqueue ', 'runs ', 'live ', 'in ', 'your ', 'browser!']) { await job.stream(t); await sleep(35); }
  }
  await job.updateProgress(100);
  console.log(\`Processed \${job.name} (P\${job.priority})\`);
  return { ok: true, name: job.name };
}, { name: 'sandbox-worker', concurrency: 2 });
const jobs = await Promise.all([
  queue.add('send-email', { to: 'dev@bunqueue.dev' }, { priority: 1 }),
  queue.add('charge-card', { amount: 49 }, { priority: 10 }),
  queue.add('stream-reply', { prompt: 'hi' }, { priority: 5, weight: 250, tags: ['llm'] }),
]);
await Promise.all(jobs.map((j) => j.waitUntilFinished()));
const wf = new Workflow('deploy').step('build', async () => ({ v: '2.9.27' })).step('verify', async (c) => ({ verified: c.steps.build }));
const engine = new Engine().register(wf);
await engine.waitForCompletion((await engine.start('deploy')).id);
await worker.close();`;

function parseHash(lessons: readonly TutorialLesson[]): number {
  const m = typeof window !== 'undefined' ? /^#lesson-(\d+)$/.exec(window.location.hash) : null;
  const idx = m ? lessons.findIndex((l) => l.number === Number.parseInt(m[1] ?? '', 10)) : -1;
  return idx >= 0 ? idx : 0;
}

function readCompleted(): Set<string> {
  try {
    const raw =
      typeof window === 'undefined'
        ? []
        : JSON.parse(window.localStorage.getItem(STORAGE_KEY) ?? '[]');
    return new Set(Array.isArray(raw) ? raw.filter((x): x is string => typeof x === 'string') : []);
  } catch {
    return new Set();
  }
}

export default function InteractiveTutorial() {
  const lessons: readonly TutorialLesson[] = TUTORIAL_LESSONS;
  const chapters: readonly TutorialChapter[] = TUTORIAL_CHAPTERS;
  const byNum = useMemo(() => new Map(lessons.map((l) => [l.number, l])), [lessons]);
  const [activeIdx, setActiveIdx] = useState(0);
  const [sandboxMode, setSandboxMode] = useState(false);
  const [code, setCode] = useState(() => lessons[0]?.starterCode ?? SANDBOX_TEMPLATE);
  const [completedIds, setCompletedIds] = useState<Set<string>>(() => new Set());
  const [run, setRun] = useState<RunState>(IDLE_RUN);
  const [activeTab, setActiveTab] = useState<OutputTab>('console');
  const draftsRef = useRef(new Map<string, string>());
  const sandboxRef = useRef(SANDBOX_TEMPLATE);
  const runSeqRef = useRef(0);
  const lesson = lessons[activeIdx] ?? lessons[0]!;

  useEffect(() => {
    setCompletedIds(readCompleted());
    const init = parseHash(lessons);
    if (init !== 0 && lessons[init]) {
      setActiveIdx(init);
      setCode(lessons[init]!.starterCode);
    }
    const onHash = () => {
      const idx = parseHash(lessons);
      const target = lessons[idx];
      if (!target) return;
      runSeqRef.current++;
      setRun(IDLE_RUN);
      setSandboxMode(false);
      setActiveIdx(idx);
      setCode(draftsRef.current.get(target.id) ?? target.starterCode);
    };
    window.addEventListener('hashchange', onHash);
    return () => window.removeEventListener('hashchange', onHash);
  }, [lessons]);

  const selectLesson = (idx: number) => {
    const clamped = Math.max(0, Math.min(lessons.length - 1, idx));
    const target = lessons[clamped];
    if (!target) return;
    runSeqRef.current++;
    setRun(IDLE_RUN);
    setSandboxMode(false);
    setActiveIdx(clamped);
    setCode(draftsRef.current.get(target.id) ?? target.starterCode);
    if (typeof window !== 'undefined')
      window.history.replaceState(null, '', `#lesson-${target.number}`);
  };

  const handleCodeChange = (next: string) => {
    setCode(next);
    if (sandboxMode) sandboxRef.current = next;
    else draftsRef.current.set(lesson.id, next);
  };

  const handleToggleSandbox = () => {
    runSeqRef.current++;
    setRun(IDLE_RUN);
    setSandboxMode(!sandboxMode);
    setCode(
      !sandboxMode ? sandboxRef.current : (draftsRef.current.get(lesson.id) ?? lesson.starterCode)
    );
  };

  const handleReset = () => {
    runSeqRef.current++;
    setRun(IDLE_RUN);
    const base = sandboxMode ? (sandboxRef.current = SANDBOX_TEMPLATE) : lesson.starterCode;
    if (!sandboxMode) draftsRef.current.delete(lesson.id);
    setCode(base);
  };

  const handleApplySolution = () => {
    draftsRef.current.set(lesson.id, lesson.solutionCode);
    setCode(lesson.solutionCode);
    setRun((prev) => ({ ...prev, result: null }));
  };

  const handleRun = async () => {
    const seq = ++runSeqRef.current;
    setRun({ running: true, snapshot: EMPTY_SNAP, result: null });
    const onSnapshot = (snap: TutorialSnapshot) =>
      runSeqRef.current === seq && setRun((prev) => ({ ...prev, snapshot: snap }));
    const res = sandboxMode
      ? await runTutorialSandbox(code, { onSnapshot })
      : await runTutorialLesson(code, lesson, { onSnapshot });
    if (runSeqRef.current !== seq) return;
    setRun({ running: false, snapshot: res.snapshot, result: res });
    if (!sandboxMode && res.passed && !completedIds.has(lesson.id)) {
      const next = new Set(completedIds).add(lesson.id);
      setCompletedIds(next);
      try {
        window.localStorage.setItem(STORAGE_KEY, JSON.stringify([...next]));
      } catch {
        // Ignore storage restrictions.
      }
    }
  };

  const total = lessons.length;
  const doneCount = lessons.filter((item) => completedIds.has(item.id)).length;
  const pct = total > 0 ? Math.round((doneCount / total) * 100) : 0;

  return (
    <div className="bq-tutorial not-content">
      <header className="bqt-bar">
        <div className="bqt-bar-left">
          <span className="bqt-brand">
            <span className="bqt-brand-dot" aria-hidden="true" />
            Interactive
          </span>
          <label className="bqt-select-wrap">
            <span className="bqt-sr-only">Choose tutorial lesson</span>
            <select
              className="bqt-select"
              value={lesson.number}
              onChange={(e) => {
                const idx = lessons.findIndex((x) => x.number === Number(e.target.value));
                if (idx >= 0) selectLesson(idx);
              }}
            >
              {chapters.map((ch) => (
                <optgroup key={ch.id} label={ch.title}>
                  {ch.lessons.map((num) => {
                    const item = byNum.get(num);
                    return item ? (
                      <option key={item.id} value={item.number}>
                        {completedIds.has(item.id) ? '✓ ' : ''}
                        {item.number}. {item.title}
                      </option>
                    ) : null;
                  })}
                </optgroup>
              ))}
            </select>
          </label>
        </div>

        <div className="bqt-bar-right">
          <div className="bqt-progress" aria-label={`${doneCount} of ${total} completed`}>
            <span>
              {doneCount} / {total} completed
            </span>
            <span className="bqt-progress-track" aria-hidden="true">
              <span className="bqt-progress-fill" style={{ width: `${pct}%` }} />
            </span>
          </div>
          <button
            type="button"
            className={`bqt-btn bqt-btn-toggle ${sandboxMode ? 'is-active' : ''}`}
            aria-pressed={sandboxMode}
            onClick={handleToggleSandbox}
          >
            {sandboxMode ? 'Sandbox: On' : 'Sandbox'}
          </button>
          <a className="bqt-docs-link" href="/table-of-content/">
            All Docs
          </a>
        </div>
      </header>

      <div className="bqt-grid">
        <LessonPane
          lesson={lesson}
          totalLessons={total}
          completedCount={doneCount}
          isSolved={completedIds.has(lesson.id)}
          sandboxMode={sandboxMode}
          result={sandboxMode ? null : run.result}
          hasPrev={activeIdx > 0}
          hasNext={activeIdx < total - 1}
          onPrev={() => selectLesson(activeIdx - 1)}
          onNext={() => selectLesson(activeIdx + 1)}
          onApplySolution={handleApplySolution}
          onExitSandbox={handleToggleSandbox}
        />
        <div className="bqt-right">
          <CodeEditor
            code={code}
            isRunning={run.running}
            sandboxMode={sandboxMode}
            onChange={handleCodeChange}
            onRun={handleRun}
            onReset={handleReset}
          />
          <OutputPane
            activeTab={activeTab}
            onSelectTab={setActiveTab}
            snapshot={run.snapshot}
            result={run.result}
            isRunning={run.running}
            sandboxMode={sandboxMode}
          />
        </div>
      </div>
    </div>
  );
}

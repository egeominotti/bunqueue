import { tsTools, type CodeTok } from './highlighter';
import { createQueueClasses, snapshotJobViews, snapshotStreams } from './queueClasses';
import { TutorialBroker } from './runtime';
import type * as T from './types';
import { createWorkflowRuntime } from './workflowRuntime';

const { tokenizeTs, nextSig, prevSig, matchClose, skipType, matchTypeArgs, instrumentLoops } =
  tsTools;
const NON_PARAMS = new Set(['if', 'while', 'for', 'switch', 'with']);
const AS_STOPS = new Set(',)]};&&||??===!====!=+-*/?:='.match(/===|!==|&&|\|\||\?\?|==|!=|./g)!);
const SHADOWED = [
  'window',
  'document',
  'fetch',
  'localStorage',
  'sessionStorage',
  'XMLHttpRequest',
  'WebSocket',
];

function stripParams(toks: CodeTok[], open: number, close: number): string {
  const out = ['('];
  for (let i = open + 1; i < close;) {
    const t = toks[i]!.text;
    if (t === '?' && ':,=)'.includes(toks[nextSig(toks, i + 1)]?.text ?? '')) i++;
    else if (t === ':') i = skipType(toks, i + 1, new Set([',', '=', ')']));
    else if (t === '=') {
      const end = skipType(toks, i + 1, new Set([',', ')']));
      out.push(...toks.slice(i, end).map((x) => x.text));
      i = end;
    } else out.push(toks[i++]!.text);
  }
  return `${out.join('')})`;
}

export function stripTypeScript(code: string): string {
  const toks = tokenizeTs(code);
  const out: string[] = [];
  const isId = (k: number, ...ns: string[]) =>
    toks[k]?.kind === 'ident' && ns.includes(toks[k]!.text);

  for (let i = 0; i < toks.length;) {
    const t = toks[i]!.text;
    if (isId(i, 'import')) {
      const s = toks.findIndex((x, idx) => idx > i && x.kind === 'str');
      if (s >= 0) {
        const nx = nextSig(toks, s + 1);
        i = toks[nx]?.text === ';' ? nx + 1 : nx;
        continue;
      }
    }
    if (isId(i, 'export') && toks[nextSig(toks, i + 1)]?.kind === 'ident') {
      i = nextSig(toks, i + 1);
      continue;
    }
    if (isId(i, 'interface', 'type')) {
      const b = t === 'interface' ? toks.findIndex((x, idx) => idx > i && x.text === '{') : -1;
      const n1 = nextSig(toks, i + 1);
      const eq =
        t === 'type' &&
        toks[n1]?.kind === 'ident' &&
        '=<'.includes(toks[nextSig(toks, n1 + 1)]?.text ?? '\0')
          ? toks.findIndex((x, idx) => idx > n1 && x.text === '=')
          : -1;
      const end =
        b >= 0
          ? matchClose(toks, b, '{', '}')
          : eq >= 0
            ? skipType(toks, eq + 1, new Set([';']), true)
            : -1;
      if (end >= 0) {
        i = b >= 0 || toks[end]?.text === ';' ? end + 1 : end;
        continue;
      }
    }
    if (isId(i, 'const', 'let', 'var')) {
      const col = nextSig(toks, nextSig(toks, i + 1) + 1);
      if (toks[nextSig(toks, i + 1)]?.kind === 'ident' && toks[col]?.text === ':') {
        out.push(...toks.slice(i, col).map((x) => x.text));
        i = skipType(toks, col + 1, new Set(['=', ';', ',']), true);
        continue;
      }
    }
    if (isId(i, 'as')) {
      const nx = nextSig(toks, i + 1);
      if (toks[prevSig(toks, i - 1)]?.text !== '.' && toks[nx]?.text !== ':') {
        let end = skipType(toks, nx, AS_STOPS, true);
        while (isId(nextSig(toks, end), 'as'))
          end = skipType(toks, nextSig(toks, end) + 1, AS_STOPS, true);
        i = end;
        continue;
      }
    }
    if (t === '<') {
      const gt = matchTypeArgs(toks, i);
      const prev = toks[prevSig(toks, i - 1)];
      if (
        gt >= 0 &&
        toks[nextSig(toks, gt + 1)]?.text === '(' &&
        (!prev || prev.kind === 'ident' || '=(,;'.includes(prev.text))
      ) {
        i = gt + 1;
        continue;
      }
    }
    if (t === '(') {
      const close = matchClose(toks, i, '(', ')');
      const p1 = prevSig(toks, i - 1);
      const after = close >= 0 ? nextSig(toks, close + 1) : -1;
      const ok = close >= 0 && !(p1 >= 0 && NON_PARAMS.has(toks[p1]!.text));
      const isFn = ok && (isId(p1, 'function', 'catch') || isId(prevSig(toks, p1 - 1), 'function'));
      const ret =
        ok && toks[after]?.text === ':' ? skipType(toks, after + 1, new Set(['=>', '{'])) : -1;
      const hasRet = ret >= 0 && (toks[ret]?.text === '=>' || toks[ret]?.text === '{');
      if (ok && (isFn || toks[after]?.text === '=>' || hasRet)) {
        out.push(stripParams(toks, i, close));
        i = hasRet ? ret : close + 1;
        continue;
      }
    }
    out.push(toks[i++]!.text);
  }
  return out.join('');
}

const fmt = (v: unknown) => {
  try {
    return typeof v === 'string' ? v : JSON.stringify(v);
  } catch {
    return String(v);
  }
};

export async function runTutorialSandbox(
  code: string,
  options: T.TutorialRunOptions = {}
): Promise<T.TutorialRunResult> {
  const timeoutMs = Math.max(50, options.timeoutMs ?? 5000);
  const startedAt = Date.now();
  const clean = new Map<unknown, () => void>();
  const logs: T.TutorialLogEntry[] = [];
  let disposed = false;

  const runTimer = (fn: () => void) => {
    try {
      fn();
    } catch (e) {
      logFn('error')(e instanceof Error ? e.message : String(e));
    }
  };
  const setT = (fn: () => void, ms: number) => {
    const id = setTimeout(() => (clean.delete(id), !disposed && runTimer(fn)), ms);
    return (clean.set(id, () => clearTimeout(id)), id);
  };
  const setI = (fn: () => void, ms: number) => {
    const id = setInterval(() => !disposed && runTimer(fn), ms);
    return (clean.set(id, () => clearInterval(id)), id);
  };
  const clear = (id?: unknown) => (clean.get(id)?.(), clean.delete(id));

  let emit = () => {};
  const broker = new TutorialBroker(
    { setT, setI, clear, disposed: () => disposed, now: Date.now },
    () => emit()
  );
  const qrt = createQueueClasses(broker);
  const wrt = createWorkflowRuntime(broker);
  const snap = (): T.TutorialSnapshot => ({
    jobs: snapshotJobViews(broker),
    logs: [...logs],
    streams: snapshotStreams(broker),
    workflows: wrt.getWorkflowViews(),
    events: [...broker.events],
  });
  emit = () => !disposed && options.onSnapshot?.(snap());
  const logFn =
    (level: T.TutorialLogLevel) =>
    (...a: unknown[]) =>
      !disposed &&
      (logs.push({ level, timeMs: Date.now() - startedAt, message: a.map(fmt).join(' ') }), emit());

  let ticks = 0;
  const deadline = startedAt + timeoutMs;
  const { getWorkflowViews: _w, ...wfPub } = wrt;
  const scope: Record<string, unknown> = {
    ...wfPub,
    ...qrt,
    console: { log: logFn('log'), info: logFn('info'), warn: logFn('warn'), error: logFn('error') },
    sleep: (ms: number) => new Promise<void>((r) => setT(r, Math.max(0, ms))),
    setTimeout: setT,
    clearTimeout: clear,
    setInterval: setI,
    clearInterval: clear,
    __bqTick: () => {
      if (disposed || ((++ticks & 1023) === 0 && Date.now() > deadline))
        throw new Error(`Execution timed out after ${timeoutMs}ms`);
    },
  };
  for (const k of SHADOWED) scope[k] = undefined;

  const AsyncFn = (async () => {}).constructor as new (
    ...a: string[]
  ) => (...v: unknown[]) => Promise<unknown>;
  let ok = true;
  let error: string | null = null;
  let timer: ReturnType<typeof setTimeout> | undefined;
  try {
    const fn = new AsyncFn(...Object.keys(scope), instrumentLoops(stripTypeScript(code)));
    const guard = new Promise<never>(
      (_, rej) =>
        (timer = setTimeout(
          () => rej(new Error(`Execution timed out after ${timeoutMs}ms`)),
          timeoutMs
        ))
    );
    await Promise.race([fn(...Object.values(scope)), guard]);
  } catch (err) {
    ((ok = false), (error = err instanceof Error ? err.message : String(err)));
  } finally {
    clearTimeout(timer);
  }
  const snapshot = snap();
  disposed = true;
  broker.dispose();
  clean.forEach((stop) => stop());
  options.onSnapshot?.(snapshot);
  return {
    ok,
    error,
    durationMs: Date.now() - startedAt,
    snapshot,
    passed: ok,
    checkMessage: ok ? 'Executed cleanly' : (error ?? 'Execution failed'),
  };
}

export async function runTutorialLesson(
  code: string,
  lesson: T.TutorialLesson,
  options: T.TutorialRunOptions = {}
): Promise<T.TutorialRunResult> {
  const res = await runTutorialSandbox(code, options);
  if (!res.ok) return { ...res, passed: false, checkMessage: res.error ?? 'Runtime error' };
  const check = lesson.verify(res);
  return { ...res, passed: check.passed, checkMessage: check.message };
}

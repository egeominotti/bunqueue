import { describe, expect, test } from 'bun:test';
import { TUTORIAL_CHAPTERS, TUTORIAL_LESSONS } from '../docs/src/data/tutorialLessons';
import {
  runTutorialLesson,
  runTutorialSandbox,
  stripTypeScript,
} from '../docs/src/lib/tutorial/executor';
import { highlightTypeScript } from '../docs/src/lib/tutorial/highlighter';

describe('Interactive Tutorial (16 lessons + runtime)', () => {
  test('exposes 16 uniquely numbered lessons grouped cleanly across 5 chapters', () => {
    expect(TUTORIAL_LESSONS).toHaveLength(16);
    expect(TUTORIAL_LESSONS.map((l) => l.number)).toEqual(
      Array.from({ length: 16 }, (_, i) => i + 1)
    );
    expect(new Set(TUTORIAL_LESSONS.map((l) => l.id)).size).toBe(16);
    const covered = TUTORIAL_CHAPTERS.flatMap((c) => c.lessons);
    expect(covered).toEqual(Array.from({ length: 16 }, (_, i) => i + 1));
  });

  for (const lesson of TUTORIAL_LESSONS) {
    test(`Lesson ${lesson.number} (${lesson.id}): starter fails assignment (RED), solution passes (GREEN)`, async () => {
      const starter = await runTutorialLesson(lesson.starterCode, lesson, { timeoutMs: 2500 });
      expect(starter.ok).toBe(true);
      expect(starter.passed).toBe(false);

      const snapshots: number[] = [];
      const solved = await runTutorialLesson(lesson.solutionCode, lesson, {
        timeoutMs: 2500,
        onSnapshot: (s) => snapshots.push(s.jobs.length + s.workflows.length + s.logs.length),
      });
      expect(solved.ok).toBe(true);
      expect(solved.error).toBeNull();
      expect(solved.passed).toBe(true);
      expect(snapshots.length).toBeGreaterThan(0);
    });
  }

  test('bounds infinite loops and never-resolving awaits cleanly', async () => {
    const syncLoop = await runTutorialSandbox('while (true) {}', { timeoutMs: 120 });
    expect(syncLoop.ok).toBe(false);
    expect(syncLoop.error).toContain('timed out');

    const asyncHang = await runTutorialSandbox('await new Promise(() => {});', { timeoutMs: 120 });
    expect(asyncHang.ok).toBe(false);
    expect(asyncHang.error).toContain('timed out');

    const bracelessLoop = await runTutorialSandbox('let x = 0; while (true) x++;', {
      timeoutMs: 120,
    });
    expect(bracelessLoop.ok).toBe(false);
    expect(bracelessLoop.error).toContain('timed out');
  });

  test('strips TypeScript syntax without corrupting strings or object colons', () => {
    const src = `
      import { Queue } from 'bunqueue/client';
      interface Payload { url: string; }
      const url: string = 'https://bunqueue.dev:6789/path';
      const obj = { host: '127.0.0.1', port: 6789 } as const;
      const fn = async (job: { data: Payload }): Promise<number> => {
        const res = await Promise.resolve<number>(42);
        return res;
      };
    `;
    const stripped = stripTypeScript(src);
    expect(stripped).not.toContain('import');
    expect(stripped).not.toContain('interface Payload');
    expect(stripped).not.toContain('as const');
    expect(stripped).toContain("'https://bunqueue.dev:6789/path'");
    expect(stripped).toContain("host: '127.0.0.1'");
    expect(stripped).toContain('port: 6789');
  });

  test('highlights TypeScript preserving exact line count and source text', () => {
    const code = "const q = new Queue('emails');\n// comment\nawait q.add('hi', { n: 42 });";
    const lines = highlightTypeScript(code);
    expect(lines).toHaveLength(3);
    expect(lines.map((row) => row.map((t) => t.text).join('')).join('\n')).toBe(code);
  });
});

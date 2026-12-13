/**
 * Contract tests for the three-mode CI change classifier, fail-closed quality-gate,
 * docs-only test selector, and workflow speedup invariants in `.github/workflows/{ci,sdk}.yml`.
 */
import { describe, expect, test } from 'bun:test';
import { chmod, mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';

type Step = {
  id?: string;
  name?: string;
  uses?: string;
  run?: string;
  if?: string;
  env?: Record<string, string>;
  with?: Record<string, unknown>;
};
type Job = {
  if?: string;
  needs?: string | string[];
  outputs?: Record<string, string>;
  steps?: Step[];
  'timeout-minutes'?: number;
  strategy?: {
    matrix?: {
      shard?: number[];
      postgres?: unknown[];
      batch?: string[];
      include?: unknown[];
      runtime?: string[];
    };
  };
};
type Workflow = { jobs: Record<string, Job> };

const root = `${import.meta.dir}/..`;
const ci = Bun.YAML.parse(await Bun.file(`${root}/.github/workflows/ci.yml`).text()) as Workflow;
const sdk = Bun.YAML.parse(await Bun.file(`${root}/.github/workflows/sdk.yml`).text()) as Workflow;
const sdkPkg = (await Bun.file(`${root}/sdk/typescript/package.json`).json()) as {
  scripts: Record<string, string>;
};

const classifyScript = ci.jobs.changes?.steps?.find((step) => step.id === 'diff')?.run ?? '';
const gateScript = ci.jobs['quality-gate']?.steps?.[0]?.run ?? '';
const docsTestScript =
  ci.jobs.docs?.steps?.find((step) => step.name === 'Run the tests that read the docs')?.run ?? '';

const GIT_DIFF_STUB = `#!/bin/sh
case "$1" in
  cat-file) exit "$CAT_FILE_EXIT" ;;
  diff) printf '%s\\n' "$CHANGED_FILES" ;;
  *) exit 97 ;;
esac
`;

async function runClassifier(options: {
  event?: string;
  base?: string;
  changed?: string[];
  catFileExit?: number;
}) {
  const dir = await mkdtemp(join(tmpdir(), 'bunqueue-ci-classify-'));
  try {
    await Bun.write(join(dir, 'git'), GIT_DIFF_STUB);
    await chmod(join(dir, 'git'), 0o755);
    const output = join(dir, 'output');
    await Bun.write(output, '');
    const child = Bun.spawn(['bash', '-c', classifyScript], {
      cwd: root,
      env: {
        PATH: `${dir}:${process.env.PATH}`,
        GITHUB_OUTPUT: output,
        GITHUB_SHA: 'b'.repeat(40),
        EVENT: options.event ?? 'push',
        BASE: options.base ?? 'a'.repeat(40),
        CAT_FILE_EXIT: String(options.catFileExit ?? 0),
        CHANGED_FILES: (options.changed ?? []).join('\n'),
      },
      stdout: 'pipe',
      stderr: 'pipe',
    });
    const [code, stdout, stderr] = await Promise.all([
      child.exited,
      new Response(child.stdout).text(),
      new Response(child.stderr).text(),
    ]);
    const text = await Bun.file(output).text();
    const outputs: Record<string, string> = {};
    for (const line of text.trim().split('\n')) {
      const idx = line.indexOf('=');
      if (idx > 0) outputs[line.slice(0, idx)] = line.slice(idx + 1);
    }
    return { code, stdout, stderr, outputs };
  } finally {
    await rm(dir, { recursive: true, force: true });
  }
}

async function runQualityGate(env: Record<string, string>) {
  const child = Bun.spawn(['bash', '-c', gateScript], {
    cwd: root,
    env: {
      PATH: process.env.PATH,
      CHANGES_RESULT: 'success',
      DOCS_RESULT: 'success',
      LINT_RESULT: 'success',
      TYPECHECK_RESULT: 'success',
      TEST_RESULT: 'success',
      POSTGRES_RESULT: 'success',
      TCP_RESULT: 'success',
      EMBEDDED_RESULT: 'success',
      CORE_E2E_RESULT: 'success',
      WEBSOCKET_RESULT: 'success',
      SDK_RESULT: 'success',
      CODE_CHANGED: 'true',
      DOCS_CODE_CHANGED: 'false',
      ...env,
    },
    stdout: 'pipe',
    stderr: 'pipe',
  });
  return child.exited;
}

describe('CI three-mode change classifier', () => {
  test.each([
    ['docs markdown only', ['docs/src/content/docs/index.mdx', 'README.md'], 'false', 'false'],
    [
      'agent harness state and skill docs',
      ['feature_list.json', 'progress.md', '.agents/skills/bunqueue-running-gates/SKILL.md'],
      'false',
      'false',
    ],
    ['claude agent markdown prompt', ['.claude/agents/skeptic.md', 'AGENTS.md'], 'false', 'false'],
    [
      'mixed docs markdown and TypeScript/Astro config',
      ['docs/README.md', 'docs/src/lib/homeInteractions.ts', 'docs/astro.config.mjs'],
      'false',
      'true',
    ],
    ['docs JSX component', ['docs/src/components/Demo.jsx'], 'false', 'true'],
    ['docs package lockfile', ['docs/package.json', 'docs/bun.lock'], 'false', 'true'],
    [
      'executable skill script under .agents',
      ['.agents/skills/bunqueue-running-gates/scripts/ci-watch.sh'],
      'true',
      'false',
    ],
    ['claude settings.json', ['.claude/settings.json'], 'true', 'false'],
    ['claude python hook', ['.claude/hooks/check.py'], 'true', 'false'],
    [
      'mixed docs TS and product source',
      ['docs/src/lib/homeInteractions.ts', 'src/main.ts'],
      'true',
      'false',
    ],
    ['root package.json or workflow', ['package.json'], 'true', 'false'],
    ['CI workflow itself', ['.github/workflows/ci.yml'], 'true', 'false'],
    ['test file', ['test/ci-change-detection.test.ts'], 'true', 'false'],
    ['SDK file', ['sdk/rust/Cargo.lock'], 'true', 'false'],
  ])('classifies %s', async (_label, changed, expectedCode, expectedDocsCode) => {
    const result = await runClassifier({ changed });
    expect(result.code, result.stderr).toBe(0);
    expect(result.outputs.code).toBe(expectedCode);
    expect(result.outputs.docs_code).toBe(expectedDocsCode);
  });

  test('workflow_dispatch, empty diffs, and missing base commits fail closed to code=true', async () => {
    const dispatch = await runClassifier({ event: 'workflow_dispatch', changed: ['README.md'] });
    expect(dispatch.outputs).toEqual({ code: 'true', docs_code: 'false' });

    const empty = await runClassifier({ changed: [] });
    expect(empty.outputs).toEqual({ code: 'true', docs_code: 'false' });

    const missingBase = await runClassifier({ changed: ['README.md'], catFileExit: 1 });
    expect(missingBase.outputs).toEqual({ code: 'true', docs_code: 'false' });

    const zeroBase = await runClassifier({ base: '0'.repeat(40), changed: ['README.md'] });
    expect(zeroBase.outputs).toEqual({ code: 'true', docs_code: 'false' });
  });
});

describe('quality-gate fail-closed matrix across all three modes', () => {
  const skippedProducts = {
    TEST_RESULT: 'skipped',
    POSTGRES_RESULT: 'skipped',
    TCP_RESULT: 'skipped',
    EMBEDDED_RESULT: 'skipped',
    CORE_E2E_RESULT: 'skipped',
    WEBSOCKET_RESULT: 'skipped',
    SDK_RESULT: 'skipped',
  };

  test('code=true requires every job to succeed', async () => {
    expect(await runQualityGate({})).toBe(0);
    expect(await runQualityGate({ POSTGRES_RESULT: 'skipped' })).not.toBe(0);
    expect(await runQualityGate({ LINT_RESULT: 'skipped' })).not.toBe(0);
    expect(await runQualityGate({ TYPECHECK_RESULT: 'skipped' })).not.toBe(0);
    expect(await runQualityGate({ CHANGES_RESULT: 'failure' })).not.toBe(0);
    expect(await runQualityGate({ CODE_CHANGED: '', ...skippedProducts })).not.toBe(0);
  });

  test('code=false and docs_code=true requires lint, typecheck, and docs', async () => {
    const base = { CODE_CHANGED: 'false', DOCS_CODE_CHANGED: 'true', ...skippedProducts };
    expect(await runQualityGate(base)).toBe(0);
    expect(await runQualityGate({ ...base, LINT_RESULT: 'skipped' })).not.toBe(0);
    expect(await runQualityGate({ ...base, TYPECHECK_RESULT: 'skipped' })).not.toBe(0);
    expect(await runQualityGate({ ...base, TEST_RESULT: 'failure' })).not.toBe(0);
    expect(await runQualityGate({ ...base, TEST_RESULT: 'cancelled' })).not.toBe(0);
  });

  test('code=false and docs_code=false still fails closed on docs, failures, or empty flags', async () => {
    const base = {
      CODE_CHANGED: 'false',
      DOCS_CODE_CHANGED: 'false',
      LINT_RESULT: 'skipped',
      TYPECHECK_RESULT: 'skipped',
      ...skippedProducts,
    };
    expect(await runQualityGate(base)).toBe(0);
    expect(await runQualityGate({ ...base, DOCS_RESULT: 'skipped' })).not.toBe(0);
    expect(await runQualityGate({ ...base, LINT_RESULT: 'failure' })).not.toBe(0);
    expect(await runQualityGate({ ...base, DOCS_CODE_CHANGED: '' })).not.toBe(0);
  });
});

describe('docs-only test selector and CI speedup invariants', () => {
  test('the docs job grep selector matches all docs discovery, config, installer, and harness tests', async () => {
    const match = /grep -lE "((?:[^"\\]|\\.)+)"/.exec(docsTestScript);
    expect(match).not.toBeNull();
    const pattern = match![1]!.replace(/\\"/g, '"');
    const child = Bun.spawn(['bash', '-c', 'grep -lE "$PAT" test/*.test.ts | sort'], {
      cwd: root,
      env: { PATH: process.env.PATH, PAT: pattern },
      stdout: 'pipe',
      stderr: 'pipe',
    });
    const [code, stdout, stderr] = await Promise.all([
      child.exited,
      new Response(child.stdout).text(),
      new Response(child.stderr).text(),
    ]);
    expect(code, stderr).toBe(0);
    const selected = stdout.trim().split('\n');
    for (const required of [
      'test/repro-docs-discovery-links.test.ts',
      'test/vercel-config.test.ts',
      'test/installer-scripts.test.ts',
      'test/agent-harness-state.test.ts',
      'test/agent-skills.test.ts',
    ]) {
      expect(selected, required).toContain(required);
    }
  });

  test('docker-test omits mode=max GHA cache export and release reaps parallel archive subshells', () => {
    const dockerBuild = ci.jobs['docker-test']?.steps?.find(
      (step) => step.uses?.split('@')[0] === 'docker/build-push-action'
    );
    expect(dockerBuild?.with?.['cache-to']).toBeUndefined();
    expect(dockerBuild?.with?.['cache-from']).toBeUndefined();

    const prepare = ci.jobs.release?.steps?.find((step) => step.name === 'Prepare release assets');
    expect(prepare?.run).toContain('zip -q -9');
    expect(prepare?.run).toContain('wait "$pid" || failed=1');
    expect(prepare?.run).toContain('test "$failed" -eq 0');
  });

  test('Wave-1 concurrency stays at exactly 20 jobs and docs still runs when lint is skipped on docs-only changes', () => {
    const matrixSize = (job: Job): number => {
      const m = job.strategy?.matrix;
      if (!m) return 1;
      if (m.include && !m.shard && !m.postgres && !m.runtime) return m.include.length;
      return (
        (m.shard?.length ?? 1) *
        (m.postgres?.length ?? 1) *
        (m.batch?.length ?? 1) *
        (m.runtime?.length ?? 1)
      );
    };
    const asNeeds = (job: Job) =>
      !job.needs ? [] : Array.isArray(job.needs) ? job.needs : [job.needs];
    const ciWave1 = Object.entries(ci.jobs)
      .filter(([name, job]) => {
        const deps = asNeeds(job);
        return name !== 'sdk' && deps.length === 1 && deps[0] === 'changes';
      })
      .reduce((sum, [, job]) => sum + matrixSize(job), 0);
    const sdkWave1 = Object.entries(sdk.jobs)
      .filter(([, job]) => asNeeds(job).length === 0)
      .reduce((sum, [, job]) => sum + matrixSize(job), 0);
    expect(ciWave1 + sdkWave1).toBe(20);
    expect(ci.jobs.docs?.needs).toEqual(['changes', 'lint']);
    expect(ci.jobs.docs?.if).toContain('!cancelled()');
    expect(ci.jobs.docs?.if).toContain("needs.lint.result == 'skipped'");
    expect(ci.jobs.typecheck?.needs).toEqual(['changes', 'lint']);
    expect(ci.jobs['test-tcp']?.needs).toEqual(['changes', 'lint']);
    expect(ci.jobs['test-core-e2e']?.needs).toEqual(['changes', 'lint']);
    expect(ci.jobs['test-embedded']?.needs).toEqual(['changes', 'test-core-e2e']);
    expect(ci.jobs['test-websocket']?.needs).toEqual(['changes', 'test-core-e2e']);
    expect(ci.jobs['test-websocket']?.['timeout-minutes']).toBe(15);
    expect(sdk.jobs['typescript-runtimes']?.needs).toEqual(['typescript-node20']);
  });

  test('SDK build delegation and bounded caches stay in sync with package scripts', () => {
    expect(sdkPkg.scripts.build).toBe(
      'bun ../../scripts/build-portable-client.ts && bun ../../scripts/check-client-parity.ts'
    );
    const hasCache = (job: Job | undefined) =>
      (job?.steps ?? []).some((step) => step.uses?.split('@')[0] === 'actions/cache');
    expect(hasCache(ci.jobs.lint)).toBe(true);
    expect(hasCache(sdk.jobs.python)).toBe(true);
    expect(hasCache(sdk.jobs.rust)).toBe(true);
    const rustPrune = sdk.jobs.rust?.steps?.find(
      (step) => step.name === 'Prune ephemeral Cargo cache artifacts'
    );
    expect(rustPrune?.if).toBe('always()');
    expect(rustPrune?.run).toContain('sdk/rust/target/debug/incremental');
    expect(rustPrune?.run).toContain('sdk/rust/target/package');
  });
});

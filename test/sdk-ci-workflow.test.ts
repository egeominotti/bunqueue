import { expect, test } from 'bun:test';
import { readFileSync } from 'node:fs';
import { join } from 'node:path';

const sdkWorkflowPath = join(import.meta.dir, '../.github/workflows/sdk.yml');
const workflow = readFileSync(sdkWorkflowPath, 'utf8');
const securityWorkflow = readFileSync(
  join(import.meta.dir, '../.github/workflows/sdk-security.yml'),
  'utf8'
);
const typescriptHarnesses = [
  '../sdk/typescript/tests/harness.ts',
  '../sdk/typescript/tests/e2e-edge.ts',
  '../sdk/typescript/tests/workers/run.mjs',
].map((path) => readFileSync(join(import.meta.dir, path), 'utf8'));

test('Go protocol conformance selects the nested driver module', () => {
  expect(workflow).toContain('bun runner.ts --driver "go -C drivers/go run ."');
  expect(workflow).not.toContain('go run ./drivers/go');
});

/**
 * The soak steps are gated on `RUN_SOAK` rather than on `schedule` directly, so a
 * fix to them can be exercised through `workflow_dispatch` instead of waiting for
 * Sunday. Both env values must then derive from the SAME condition: a soak run
 * that kept the push-level budget would measure the broker's anti-abuse throttle
 * instead of the client, which is how it failed the first time.
 */
const parsedWorkflow = Bun.YAML.parse(workflow) as {
  env: Record<string, string>;
  jobs: Record<
    string,
    {
      'timeout-minutes'?: number;
      strategy?: { 'fail-fast'?: boolean; matrix?: { runtime?: string[] } };
      services?: Record<string, { image?: string }>;
      steps: { name?: string; if?: string; run?: string }[];
    }
  >;
};
const soakSteps = Object.entries(parsedWorkflow.jobs).flatMap(([job, { steps }]) =>
  steps.filter((step) => /soak|fuzz/i.test(step.name ?? '')).map((step) => ({ job, step }))
);

test('scheduled SDK soaks raise the protocol request budget', () => {
  const condition = "github.event_name == 'schedule' || inputs.run_soak";
  expect(parsedWorkflow.env.RUN_SOAK).toBe(`\${{ ${condition} }}`);
  expect(parsedWorkflow.env.RATE_LIMIT_MAX_REQUESTS).toBe(
    `\${{ (${condition}) && '1000000' || '10000' }}`
  );
});

test('a reusable caller can enable the same soak profile', () => {
  expect(parsedWorkflow.env.RUN_SOAK).toContain('inputs.run_soak');
  expect(parsedWorkflow.env.RUN_SOAK).not.toContain("github.event_name == 'workflow_dispatch'");
});

test('every soak and fuzz step is gated on the same RUN_SOAK flag', () => {
  expect(soakSteps.length).toBe(5); // four SDK soaks + Go native fuzzing
  for (const { job, step } of soakSteps) {
    expect(step.if, `${job}/${step.name}`).toContain("env.RUN_SOAK == 'true'");
  }
});

/**
 * `go test` panics at 10m, far below the soak profile: that runner must derive
 * an explicit bound from the soak duration, and must refuse to run at all if the
 * variable is unset or non-numeric (under GitHub's default `bash -e` the
 * arithmetic would otherwise silently yield a 300-second bound, tighter than the
 * default it replaces).
 */
test('the Go soak bounds itself from the soak duration', () => {
  const commands = Object.fromEntries(
    soakSteps
      .filter(({ job }) => job === 'go')
      .map(({ job, step }) => [`${job}:${step.name}`, step.run ?? ''])
  );
  const soakCommands = Object.entries(commands).filter(([, run]) =>
    /go test -run '\^TestSDKSoak\$'/.test(run)
  );
  expect(soakCommands.length).toBe(1);
  for (const [label, run] of soakCommands) {
    expect(run, label).toContain('${BUNQUEUE_SDK_SOAK_SECONDS:?');
    expect(run, label).toContain('*[!0-9]*');
    expect(run, label).toMatch(/BUNQUEUE_SDK_SOAK_SECONDS \+ 300/);
  }
});

test('every SDK job bounds its own runtime instead of inheriting 360 minutes', () => {
  for (const [job, { 'timeout-minutes': bound }] of Object.entries(parsedWorkflow.jobs)) {
    expect(bound, job).toBeGreaterThanOrEqual(30);
    expect(bound, job).toBeLessThanOrEqual(60);
  }
});

test('every official SDK runs conformance against SQLite and PostgreSQL 19.0 in parallel', () => {
  for (const name of ['typescript', 'python', 'go', 'rust']) {
    const job = parsedWorkflow.jobs[name];
    expect(job?.services?.postgres?.image, name).toBe('postgres:19.0-alpine');
    const step = job?.steps.find(({ name: stepName }) => stepName === 'Protocol conformance');
    expect(step?.run, name).toContain('env -u BUNQUEUE_CONFORMANCE_POSTGRES_URL');
    expect(step?.run?.match(/bun runner\.ts --driver/g)?.length, name).toBe(2);
    expect(step?.run, name).toContain('wait "$pid_sqlite" || rc=1');
    expect(step?.run, name).toContain('wait "$pid_pg" || rc=1');
  }
});

test('weekly dependency advisories remain scheduled after the workflow split', () => {
  expect(securityWorkflow).toContain("cron: '0 2 * * 0'");
  expect(securityWorkflow).toContain('name: Weekly SDK dependency advisories');
});

test('TypeScript SDK isolates Bun parity/conformance (with PG) from runtime legs (without PG)', () => {
  const tsJob = parsedWorkflow.jobs.typescript;
  const node20Job = parsedWorkflow.jobs['typescript-node20'];
  const runtimesJob = parsedWorkflow.jobs['typescript-runtimes'];
  expect(tsJob?.services?.postgres?.image).toBe('postgres:19.0-alpine');
  expect(node20Job?.services).toBeUndefined();
  expect(runtimesJob?.services).toBeUndefined();
  expect(runtimesJob?.strategy?.['fail-fast']).toBe(false);
  expect(runtimesJob?.strategy?.matrix?.runtime).toEqual(['bun-e2e', 'node', 'deno']);
  expect(node20Job?.steps.some((step) => step.name === 'Canonical package in Node 20')).toBe(true);
  expect(
    tsJob?.steps.some((step) => step.name === 'Canonical API and shared behavior parity')
  ).toBe(true);
  expect(tsJob?.steps.some((step) => step.name === 'Protocol conformance')).toBe(true);
  const runtimeIf = (name: string) => runtimesJob?.steps.find((step) => step.name === name)?.if;
  expect(runtimeIf('Canonical, integration, and e2e (node)')).toBe("matrix.runtime == 'node'");
  expect(runtimeIf('Canonical, integration, and e2e (deno)')).toBe("matrix.runtime == 'deno'");
  expect(runtimeIf('Integration, e2e, and Cloudflare Workers (bun)')).toBe(
    "matrix.runtime == 'bun-e2e'"
  );
});

test('TypeScript SDK harnesses let the OS allocate independent HTTP ports', () => {
  for (const harness of typescriptHarnesses) {
    expect(harness).toContain("HTTP_PORT: '0'");
    expect(harness).not.toContain('HTTP_PORT: String(port + 1)');
  }
});

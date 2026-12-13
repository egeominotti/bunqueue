import { expect, test } from 'bun:test';
import { chmod, mkdtemp, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';

type Step = { name?: string; uses?: string; run?: string; with?: Record<string, unknown> };
type Job = {
  if?: string;
  environment?: string;
  needs?: string[];
  permissions?: Record<string, string>;
  steps?: Step[];
};
const text = await Bun.file(`${import.meta.dir}/../.github/workflows/ci.yml`).text();
const workflow = Bun.YAML.parse(text) as {
  on: { workflow_dispatch: { inputs: Record<string, { default: unknown }> } };
  jobs: Record<string, Job>;
};
const pack = workflow.jobs['npm-pack'];
const npm = workflow.jobs.npm;
const TARBALL = '"/tmp/npm-package/bunqueue-$REQUESTED_VERSION.tgz"';
const action = (step: Step) => step.uses?.split('@')[0];

test('root npm publication requires an explicit version, main, and successful product gates', () => {
  expect(workflow.on.workflow_dispatch.inputs.npm_version.default).toBe('');
  for (const job of [pack, npm]) {
    expect(job.if).toContain("github.event_name == 'workflow_dispatch'");
    expect(job.if).toContain("inputs.npm_version != ''");
    expect(job.if).toContain("github.ref == 'refs/heads/main'");
  }
  expect(pack.if).toContain('!cancelled()');
  expect(pack.if).not.toContain('always()');
  expect(pack.if).toContain("needs.version-gate.result == 'success'");
  expect(pack.if).toContain("needs.build.result == 'success' && needs.docker.result == 'success'");
  expect(pack.if).toContain("needs.version-gate.outputs.should_build == 'false'");
  expect(pack.if).toContain("needs.build.result == 'skipped' && needs.docker.result == 'skipped'");
  expect(npm.if).toContain("needs.npm-pack.result == 'success'");
  const seen = new Set<string>();
  function visit(name: string) {
    for (const dependency of workflow.jobs[name].needs ?? []) {
      if (seen.has(dependency)) continue;
      seen.add(dependency);
      visit(dependency);
    }
  }
  visit('npm');
  for (const gate of ['quality-gate', 'sdk', 'build', 'docker-test', 'docker', 'npm-pack']) {
    expect(seen.has(gate)).toBe(true);
  }
});

test('the pack job verifies, smoke-tests and packs without any credential', () => {
  expect(pack.permissions).toEqual({ contents: 'read' });
  expect(pack.environment).toBeUndefined();
  expect(JSON.stringify(pack)).not.toContain('secrets.');
  const steps = pack.steps ?? [];
  const verify = steps.findIndex((step) => step.name?.startsWith('Verify the explicitly'));
  const build = steps.findIndex(
    (step) => step.name === 'Build and verify the package consumer contract'
  );
  const upload = steps.findIndex((step) => action(step) === 'actions/upload-artifact');
  expect(verify).toBeGreaterThan(-1);
  expect(build).toBeGreaterThan(verify);
  expect(upload).toBeGreaterThan(build);
  expect(steps[verify].run).toContain('response.status !== 404');
  // Provenance records GITHUB_SHA, so the packed commit must be that commit.
  expect(steps[verify].run).toContain('"$SOURCE_SHA" != "$GITHUB_SHA"');
  // Skipping redundant Docker rebuilds requires verifying all 4 published GHCR manifests.
  expect(steps[verify].run).toContain(
    'docker buildx imagetools inspect "$REGISTRY/$IMAGE_NAME:$SOURCE_SHA-$variant"'
  );
  expect(steps[build].run).toContain('bun test test/package-consumer-smoke.test.ts');
  expect(steps[build].run).toContain('bun pm pack --ignore-scripts --destination /tmp/npm-package');
  expect(steps[upload].with?.['if-no-files-found']).toBe('error');
});

test('the publish job holds only the OIDC permission and runs no repository code', () => {
  // The trusted publisher on npmjs.com is bound to ci.yml and environment `npm`.
  expect(npm.environment).toBe('npm');
  expect(npm.permissions).toEqual({ 'id-token': 'write' });
  const job = JSON.stringify(npm);
  for (const forbidden of ['secrets.', 'NPM_TOKEN', 'NODE_AUTH_TOKEN', 'bun ', 'setup-bun']) {
    expect(job).not.toContain(forbidden);
  }
  const steps = npm.steps ?? [];
  expect(steps.some((step) => action(step) === 'actions/checkout')).toBe(false);
});

test('the publish job dry-runs and publishes the downloaded tarball with a pinned npm', () => {
  const steps = npm.steps ?? [];
  const download = steps.findIndex((step) => action(step) === 'actions/download-artifact');
  const cli = steps.findIndex(
    (step) => step.name === 'Install the npm CLI used for trusted publishing'
  );
  const dryRun = steps.findIndex((step) => step.name === 'Publication dry run');
  const publish = steps.findIndex((step) => step.name?.startsWith('Publish the verified tarball'));
  expect(download).toBe(0);
  expect(cli).toBeGreaterThan(download);
  expect(dryRun).toBeGreaterThan(cli);
  expect(publish).toBeGreaterThan(dryRun);
  expect(steps[download].with?.name).toBe(
    (pack.steps ?? []).find((step) => action(step) === 'actions/upload-artifact')?.with?.name
  );

  // Trusted publishing needs npm >= 11.5.1: pinned exactly and checked at runtime.
  const pinned = /npm install -g npm@(\d+)\.(\d+)\.(\d+)\b/.exec(steps[cli].run ?? '');
  expect(pinned).not.toBeNull();
  const [major, minor, patch] = (pinned ?? []).slice(1).map(Number);
  expect(major * 1e6 + minor * 1e3 + patch).toBeGreaterThanOrEqual(11_005_001);
  expect(steps[cli].run).toContain('11005001');

  expect(steps[dryRun].run).toBe(
    `npm publish --dry-run --ignore-scripts --access public ${TARBALL}`
  );
  expect(steps[publish].run).toBe(
    `npm publish --ignore-scripts --access public --provenance ${TARBALL}`
  );
});

test('npm-pack fails closed when SHOULD_BUILD=false and any published multi-arch GHCR manifest is missing, single-arch, or unreachable', async () => {
  const verify = (pack.steps ?? []).find((step) => step.name?.startsWith('Verify the explicitly'));
  expect(verify?.run).toBeDefined();
  const version = (
    (await Bun.file(`${import.meta.dir}/../package.json`).json()) as {
      version: string;
    }
  ).version;
  const dir = await mkdtemp(join(tmpdir(), 'bunqueue-npm-pack-verify-'));
  try {
    const dockerStub = join(dir, 'docker');
    const callsLog = join(dir, 'docker-calls');
    const multiArch = JSON.stringify({
      digest: `sha256:${'a'.repeat(64)}`,
      manifests: [
        { platform: { os: 'linux', architecture: 'amd64' } },
        { platform: { os: 'linux', architecture: 'arm64' } },
      ],
    });
    const singleArch = JSON.stringify({
      digest: `sha256:${'a'.repeat(64)}`,
      manifests: [{ platform: { os: 'linux', architecture: 'amd64' } }],
    });
    await Bun.write(
      dockerStub,
      `#!/bin/sh
printf '%s\\n' "$*" >> "$CALL_LOG"
case "$*" in
  *"-$FAIL_VARIANT"*)
    case "$FAIL_MODE" in
      invalid-digest) printf '{"digest":"invalid"}\\n'; exit 0 ;;
      single-arch) printf '%s\\n' '${singleArch}'; exit 0 ;;
      exit-error) echo "manifest unknown" >&2; exit 1 ;;
    esac ;;
  *) printf '%s\\n' '${multiArch}'; exit 0 ;;
esac
`
    );
    await chmod(dockerStub, 0o755);
    // Stub out the npm registry fetch by replacing the final bun -e fetch call with a mock check
    // while executing the exact shell guard and docker inspect loop verbatim.
    const preFetchScript = verify!.run!.split("bun -e '")[0]!;
    const runVerify = async (failVariant: string, failMode = 'invalid-digest') => {
      await Bun.write(callsLog, '');
      const child = Bun.spawn(['bash', '-c', preFetchScript], {
        cwd: `${import.meta.dir}/..`,
        env: {
          PATH: `${dir}:${process.env.PATH}`,
          CALL_LOG: callsLog,
          FAIL_VARIANT: failVariant,
          FAIL_MODE: failMode,
          REGISTRY: 'ghcr.io',
          IMAGE_NAME: 'egeominotti/bunqueue',
          REQUESTED_VERSION: version,
          SOURCE_SHA: 'b'.repeat(40),
          GITHUB_SHA: 'b'.repeat(40),
          SHOULD_BUILD: 'false',
        },
        stdout: 'pipe',
        stderr: 'pipe',
      });
      const [code, stdout, stderr] = await Promise.all([
        child.exited,
        new Response(child.stdout).text(),
        new Response(child.stderr).text(),
      ]);
      return { code, stdout, stderr, calls: (await Bun.file(callsLog).text()).trim().split('\n') };
    };

    const ok = await runVerify('none');
    expect(ok.code, ok.stderr + ok.stdout).toBe(0);
    expect(ok.calls).toHaveLength(4);
    for (const variant of ['alpine', 'debian', 'slim', 'distroless']) {
      expect(ok.calls.some((line) => line.includes(`${'b'.repeat(40)}-${variant}`))).toBe(true);
    }

    const badDigest = await runVerify('distroless', 'invalid-digest');
    expect(badDigest.code).not.toBe(0);
    expect(badDigest.stdout + badDigest.stderr).toContain(
      'Missing or incomplete multi-arch GHCR manifest'
    );

    const onlyAmd64 = await runVerify('alpine', 'single-arch');
    expect(onlyAmd64.code).not.toBe(0);
    expect(onlyAmd64.stdout + onlyAmd64.stderr).toContain('arches=amd64');

    const unreachable = await runVerify('slim', 'exit-error');
    expect(unreachable.code).not.toBe(0);
  } finally {
    await rm(dir, { recursive: true, force: true });
  }
});

import { describe, expect, test } from 'bun:test';

const root = `${import.meta.dir}/..`;
const sdkNames = [
  'typescript',
  'typescript-node20',
  'typescript-runtimes',
  'python',
  'go',
  'rust',
] as const;
const qualityJobs = [
  'lint',
  'typecheck',
  'test',
  'test-tcp',
  'test-embedded',
  'test-websocket',
  'docs',
  'sdk',
] as const;

type Job = {
  strategy?: {
    'fail-fast'?: boolean;
    matrix?: {
      shard?: number[];
      variant?: string[];
      arch?: string[];
      include?: Array<{ target?: string; artifact?: string; arch?: string; runner?: string }>;
    };
  };
  if?: string;
  needs?: string | string[];
  'runs-on'?: string;
  steps?: Array<{ name?: string; run?: string; uses?: string; with?: Record<string, unknown> }>;
  uses?: string;
};

type Workflow = {
  concurrency?: { group?: string };
  jobs: Record<string, Job>;
  on: Record<string, unknown>;
};

// Actions are pinned by commit SHA, so steps are identified by action name.
function actionName(step: { uses?: string }): string | undefined {
  return step.uses?.split('@')[0];
}

function dependencies(job: Job | undefined): string[] {
  if (!job?.needs) return [];
  return Array.isArray(job.needs) ? job.needs : [job.needs];
}

function jobBlock(workflow: string, name: string): string {
  const marker = `  ${name}:\n`;
  const start = workflow.indexOf(marker);
  if (start === -1) throw new Error(`missing workflow job: ${name}`);
  const remainder = workflow.slice(start + marker.length);
  const next = remainder.search(/^ {2}[\w-]+:/m);
  return workflow.slice(start, next === -1 ? undefined : start + marker.length + next);
}

function ancestors(workflow: Workflow, jobName: string, seen = new Set<string>()): Set<string> {
  for (const dependency of dependencies(workflow.jobs[jobName])) {
    if (seen.has(dependency)) continue;
    seen.add(dependency);
    ancestors(workflow, dependency, seen);
  }
  return seen;
}

function releaseGraphViolations(ci: Workflow, sdk: Workflow): string[] {
  const violations: string[] = [];
  const sdkGateNeeds = dependencies(sdk.jobs['sdk-gate']);
  for (const name of sdkNames) {
    if (!sdk.jobs[name]) violations.push(`missing SDK job ${name}`);
    if (!sdkGateNeeds.includes(name)) violations.push(`sdk-gate does not need ${name}`);
  }

  if (ci.jobs.sdk?.uses !== './.github/workflows/sdk.yml') {
    violations.push('CI does not call the reusable SDK workflow');
  }
  const qualityNeeds = dependencies(ci.jobs['quality-gate']);
  for (const name of qualityJobs) {
    if (!qualityNeeds.includes(name)) violations.push(`quality-gate does not need ${name}`);
  }
  for (const sink of ['version-gate', 'build', 'docker', 'release']) {
    const upstream = ancestors(ci, sink);
    if (!upstream.has('quality-gate')) violations.push(`${sink} can bypass quality-gate`);
    if (!upstream.has('sdk')) violations.push(`${sink} can bypass the SDK workflow`);
  }
  if (!dependencies(ci.jobs.docker).includes('build')) {
    violations.push('Docker publishing can bypass the binary build');
  }
  for (const [job, required] of [
    ['version-gate', ['quality-gate']],
    ['build', ['version-gate']],
    ['docker-test', ['version-gate']],
    ['docker', ['version-gate', 'build', 'docker-test']],
    ['release', ['version-gate', 'build', 'docker']],
  ] as const) {
    const jobNeeds = dependencies(ci.jobs[job]);
    for (const dependency of required) {
      if (!jobNeeds.includes(dependency)) violations.push(`${job} does not need ${dependency}`);
    }
  }
  return violations;
}

const [ciText, sdkText, releaseText, sandboxText, packageText] = await Promise.all([
  Bun.file(`${root}/.github/workflows/ci.yml`).text(),
  Bun.file(`${root}/.github/workflows/sdk.yml`).text(),
  Bun.file(`${root}/.github/workflows/sdk-release.yml`).text(),
  Bun.file(`${root}/scripts/test-sandbox.ts`).text(),
  Bun.file(`${root}/package.json`).text(),
]);
const ci = Bun.YAML.parse(ciText) as Workflow;
const sdk = Bun.YAML.parse(sdkText) as Workflow;
const sdkRelease = Bun.YAML.parse(releaseText) as Workflow;
const packageManifest = JSON.parse(packageText) as { scripts: Record<string, string> };

describe('release graph SDK gate', () => {
  test('the SDK workflow is reusable and has no independent push race', () => {
    expect(sdk.on.workflow_call).toBeDefined();
    expect(sdk.on.schedule).toBeDefined();
    expect(sdk.on.workflow_dispatch).toBeDefined();
    expect(sdk.on.push).toBeUndefined();
    expect(sdk.on.pull_request).toBeUndefined();
  });

  test('all four SDK results converge on an explicit fail-closed gate', () => {
    expect(dependencies(sdk.jobs['sdk-gate'])).toEqual([...sdkNames]);
    expect(sdk.jobs['sdk-gate']?.if).toBe('${{ always() }}');
    const gate = jobBlock(sdkText, 'sdk-gate');
    for (const name of sdkNames) {
      expect(gate, name).toContain(`needs.${name}.result`);
    }
  });

  test('all release-producing jobs are transitively closed by SDK and quality gates', () => {
    expect(releaseGraphViolations(ci, sdk)).toEqual([]);
    expect(dependencies(ci.jobs['version-gate'])).toEqual(['quality-gate']);
    expect(ci.jobs['quality-gate']?.if).toBe('${{ always() }}');
    expect(ciText).toContain('github.com/rhysd/actionlint/cmd/actionlint@v1.7.12');
    const gate = jobBlock(ciText, 'quality-gate');
    for (const name of qualityJobs) {
      expect(gate, name).toContain(`needs.${name}.result`);
    }
  });

  test('workflow command-file paths are quoted for ShellCheck', () => {
    expect(ciText).not.toMatch(/>>\s+\$GITHUB_(?:ENV|OUTPUT|PATH|STEP_SUMMARY)\b/);
  });

  test('local, sandbox, and CI unit gates use four isolated Bun workers', () => {
    expect(packageManifest.scripts.test).toBe('BUNQUEUE_EMBEDDED=1 bun test --parallel=4');
    expect(sandboxText).toContain("{ name: 'unit', command: ['bun', 'test', '--parallel=4'] }");
    expect(ci.jobs.test?.strategy?.['fail-fast']).toBe(false);
    expect(ci.jobs.test?.strategy?.matrix?.shard).toEqual([1, 2, 3, 4]);
    expect(ci.jobs.test?.steps?.find((step) => step.name === 'Run unit tests')?.run).toBe(
      'bun test --parallel=4 --shard=${{ matrix.shard }}/4'
    );
  });

  test('Docker publication exposes both the release version and latest tags', () => {
    const metadata = ci.jobs.docker?.steps?.find(
      (step) => actionName(step) === 'docker/metadata-action'
    );
    const tags = String(metadata?.with?.tags ?? '');

    expect(tags).toContain('type=raw,value=${{ needs.version-gate.outputs.version }}');
    expect(tags).toContain('type=raw,value=latest');
  });

  test('Docker publication authenticates and tags both registries', () => {
    const steps = ci.jobs.docker?.steps ?? [];
    const hubLogin = steps.find((step) => step.with?.registry === 'docker.io');
    expect(actionName(hubLogin ?? {})).toBe('docker/login-action');
    expect(hubLogin?.with?.username).toBe('${{ secrets.DOCKERHUB_USERNAME }}');
    expect(hubLogin?.with?.password).toBe('${{ secrets.DOCKERHUB_TOKEN }}');
    expect(steps.find((step) => step.name === 'Log in to Container Registry')?.with?.password).toBe(
      '${{ secrets.GITHUB_TOKEN }}'
    );
    const metadata = steps.find((step) => actionName(step) === 'docker/metadata-action');
    expect(String(metadata?.with?.images).trim().split('\n')).toEqual([
      '${{ env.REGISTRY }}/${{ env.IMAGE_NAME }}',
      'docker.io/egeominotti/bunqueue',
    ]);
    const publish = steps.find(
      (step) => step.name === 'Publish the tested images and multi-platform tags'
    );
    expect(publish?.run).toContain('for arch in amd64 arm64');
    expect(publish?.run).toContain('docker load');
    expect(publish?.run).toContain('docker buildx imagetools create');
    expect(steps.some((step) => actionName(step) === 'docker/build-push-action')).toBe(false);
    expect(steps.indexOf(hubLogin!)).toBeLessThan(steps.indexOf(publish!));
  });

  test('all four variants require native image tests and only Alpine receives default aliases', () => {
    const variants = ['alpine', 'debian', 'slim', 'distroless'];
    expect(ci.jobs['docker-test'].strategy?.matrix?.variant).toEqual(variants);
    expect(ci.jobs.docker.strategy?.matrix?.variant).toEqual(variants);
    expect(ci.jobs['docker-test'].strategy?.matrix?.arch).toEqual(['amd64', 'arm64']);
    expect(ci.jobs['docker-test'].strategy?.matrix?.include).toEqual([
      { arch: 'amd64', runner: 'ubuntu-latest' },
      { arch: 'arm64', runner: 'ubuntu-24.04-arm' },
    ]);
    expect(ci.jobs.docker.if).toContain("needs.docker-test.result == 'success'");
    const tags = String(
      ci.jobs.docker.steps?.find((step) => actionName(step) === 'docker/metadata-action')?.with
        ?.tags
    );
    expect(tags).toContain("type=raw,value=latest,enable=${{ matrix.variant == 'alpine' }}");
    expect(tags).toContain(
      'type=raw,value=${{ needs.version-gate.outputs.version }}-${{ matrix.variant }}'
    );
    const smoke = ci.jobs['docker-test'].steps?.findIndex((step) =>
      step.name?.startsWith('Validate health')
    );
    const upload = ci.jobs['docker-test'].steps?.findIndex(
      (step) => actionName(step) === 'actions/upload-artifact'
    );
    expect(smoke).toBeGreaterThan(-1);
    expect(upload).toBeGreaterThan(smoke!);
    expect(ci.on.workflow_dispatch).toBeDefined();
    expect(ci.jobs['version-gate'].if).toContain("github.ref == 'refs/heads/main'");
    expect(ci.jobs.release.if).toContain("needs.version-gate.outputs.should_release == 'true'");
  });

  test('all eight executable targets have matching published archives', () => {
    const targets = [
      'linux-x64',
      'linux-arm64',
      'linux-x64-musl',
      'linux-arm64-musl',
      'darwin-x64',
      'darwin-arm64',
      'windows-x64',
      'windows-arm64',
    ];
    const matrix = ci.jobs.build?.strategy?.matrix?.include ?? [];
    expect(matrix.map((entry) => entry.target).sort()).toEqual(
      targets.map((target) => `bun-${target}`).sort()
    );
    const release = ci.jobs.release?.steps?.find(
      (step) => actionName(step) === 'softprops/action-gh-release'
    );
    expect(release?.with?.fail_on_unmatched_files).toBe(true);
    const files = String(release?.with?.files).trim().split('\n');
    expect(files).toHaveLength(11);
    for (const target of targets) {
      const windows = target.startsWith('windows-');
      expect(matrix.find((entry) => entry.target === `bun-${target}`)?.artifact).toBe(
        `bunqueue-${target}${windows ? '.exe' : ''}`
      );
      expect(files).toContain(`release/bunqueue-${target}${windows ? '.zip' : '.tar.gz'}`);
    }
    expect(files).toContain('release/SHA256SUMS');
    expect(files).toContain('release/manifests/homebrew/bunqueue.rb');
    expect(files).toContain('release/manifests/scoop/bunqueue.json');
  });

  test('finite edge mutations are all detected', () => {
    for (const name of sdkNames) {
      const mutant = structuredClone(sdk);
      mutant.jobs['sdk-gate'].needs = dependencies(mutant.jobs['sdk-gate']).filter(
        (dependency) => dependency !== name
      );
      expect(releaseGraphViolations(ci, mutant)).toContain(`sdk-gate does not need ${name}`);
    }

    for (const name of qualityJobs) {
      const mutant = structuredClone(ci);
      mutant.jobs['quality-gate'].needs = dependencies(mutant.jobs['quality-gate']).filter(
        (dependency) => dependency !== name
      );
      expect(releaseGraphViolations(mutant, sdk)).not.toEqual([]);
    }

    for (const [job, dependency] of [
      ['version-gate', 'quality-gate'],
      ['build', 'version-gate'],
      ['docker', 'build'],
      ['docker', 'docker-test'],
      ['release', 'docker'],
    ] as const) {
      const mutant = structuredClone(ci);
      mutant.jobs[job].needs = dependencies(mutant.jobs[job]).filter(
        (candidate) => candidate !== dependency
      );
      expect(releaseGraphViolations(mutant, sdk), `${job} without ${dependency}`).not.toEqual([]);
    }
  });

  test('the npm SDK release is manual, tested by all SDKs, pinned, and built with Bun', () => {
    expect(sdkRelease.on.workflow_dispatch).toBeDefined();
    expect(sdkRelease.on.push).toBeUndefined();
    expect(sdkRelease.jobs.sdk?.uses).toBe('./.github/workflows/sdk.yml');
    expect(dependencies(sdkRelease.jobs.pack)).toEqual(['sdk']);
    expect(dependencies(sdkRelease.jobs.publish)).toEqual(['pack']);
    expect(releaseText).toContain('bun-version: 1.5.0');
    expect(releaseText).toContain('bun install --frozen-lockfile');
    expect(releaseText).not.toContain('|| bun install');
    expect(releaseText).toContain('test "$GITHUB_REF" = refs/heads/main');
    expect(releaseText).toContain('git rev-parse origin/main');
    // Bun packs; npm publishes that tarball through OIDC trusted publishing with
    // provenance, since Bun has no OIDC support (test/repro-sdk-release-auth.test.ts).
    expect(releaseText).toContain(
      'npm publish --ignore-scripts --access public --provenance "/tmp/typescript-package/bunqueue-client-$SDK_VERSION.tgz"'
    );
    expect(releaseText).not.toContain('NPM_TOKEN');
    expect(releaseText).not.toContain('bun publish');
  });
});

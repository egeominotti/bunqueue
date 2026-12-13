import { withQuiescentCheckpoints } from './test-sandbox-checkpoints';

const typescriptCommand = [
  'cd sdk/typescript',
  'bun run build',
  'BUNQUEUE_REQUIRE_SDK_TYPES=1 bun run test:parity',
  'bun run test:shared-contract',
  'bun run test:canonical',
  'node tests/canonical-queue.mjs',
  'node tests/canonical-worker.mjs',
  'node tests/canonical-e2e.mjs',
  'node20 tests/canonical-queue.mjs',
  'node20 tests/canonical-worker.mjs',
  'node20 tests/canonical-e2e.mjs',
  'deno run -A tests/canonical-queue.mjs',
  'deno run -A tests/canonical-worker.mjs',
  'deno run -A tests/canonical-e2e.mjs',
  'bun run check',
  'bun run test:property',
  'mkdir -p /tmp/typescript-package',
  'bun pm pack --ignore-scripts --destination /tmp/typescript-package',
  'bun tests/integration.ts',
  'bun tests/e2e.ts',
  'node --experimental-strip-types tests/integration.ts',
  'node --experimental-strip-types tests/e2e.ts',
  'deno run -A tests/integration.ts',
  '(if [ -n "${BUNQUEUE_CONFORMANCE_POSTGRES_URL:-}" ]; then bun ../../scripts/certify-sdk-client.ts --skip-build --out-dir /tmp/sdk-certify --runtimes bun-embedded,bun-tcp,node-tcp,deno-tcp,postgres-tcp,workers-tcp --postgres-url "$BUNQUEUE_CONFORMANCE_POSTGRES_URL"; else bun ../../scripts/certify-sdk-client.ts --skip-build --out-dir /tmp/sdk-certify --runtimes bun-embedded,bun-tcp,node-tcp,deno-tcp,workers-tcp; fi)',
  'bun ../../scripts/certify-sdk-client.ts --skip-build --out-dir /tmp/sdk-certify-node20 --runtimes node-tcp --node-bin node20',
  'rm -rf /tmp/sdk-certify /tmp/sdk-certify-node20',
  'cd ../conformance',
  'bun check --no-script .',
  "env -u BUNQUEUE_CONFORMANCE_POSTGRES_URL bun runner.ts --driver 'bun drivers/typescript.ts'",
  "bun runner.ts --driver 'bun drivers/typescript.ts'",
].join(' && ');

const suiteDefinitions = [
  {
    name: 'typescript',
    command: ['bash', '-c', typescriptCommand],
  },
  {
    name: 'python',
    command: [
      'bash',
      '-c',
      "cd sdk/python && python -m compileall -q bunqueue tests && python -m pytest tests/test_flow_plan_property.py -q && python -m build --no-isolation --outdir /tmp/python-package && python tests/test_integration.py && python tests/run_e2e.py && cd ../conformance && env -u BUNQUEUE_CONFORMANCE_POSTGRES_URL bun runner.ts --driver 'python drivers/python.py' && bun runner.ts --driver 'python drivers/python.py'",
    ],
  },
  {
    name: 'go',
    command: [
      'bash',
      '-c',
      "cd sdk/go && test -z \"$(gofmt -l .)\" && go vet ./... && go list ./... && go test -v ./... && go test -race -run 'Hardening|Regression|Worker' ./... && cd ../conformance && env -u BUNQUEUE_CONFORMANCE_POSTGRES_URL bun runner.ts --driver './drivers/go-driver' && bun runner.ts --driver './drivers/go-driver'",
    ],
  },
  {
    name: 'rust',
    command: [
      'bash',
      '-c',
      "cd sdk/rust && cargo fmt --check && cargo clippy --locked --offline --all-targets -- -D warnings && cargo test --locked --offline && cargo package --locked --offline --allow-dirty --no-verify && cd ../conformance && env -u BUNQUEUE_CONFORMANCE_POSTGRES_URL bun runner.ts --driver 'cargo run --locked --offline --quiet --manifest-path ../rust/Cargo.toml --example conformance-driver' && bun runner.ts --driver 'cargo run --locked --offline --quiet --manifest-path ../rust/Cargo.toml --example conformance-driver'",
    ],
  },
] as const;

// `command` is what a suite runs and reports. The container runs it inside idle
// cgroup checkpoints so the memory-growth KPI compares equivalent points.
export const sdkSandboxSuites = suiteDefinitions.map((suite) => ({
  ...suite,
  containerCommand: withQuiescentCheckpoints(suite.command),
}));

export type SdkSandboxSuite = (typeof sdkSandboxSuites)[number];

import { describe, expect, test } from 'bun:test';
import {
  existsSync,
  mkdirSync,
  mkdtempSync,
  readFileSync,
  readdirSync,
  rmSync,
  symlinkSync,
  writeFileSync,
} from 'node:fs';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';
import ts from 'typescript';

const root = resolve(import.meta.dir, '..');
const sdk = resolve(root, 'sdk/typescript');

function consumerSource(specifier: string, legacySpecifier?: string): string {
  const legacyBlock = legacySpecifier
    ? `
import { Queue as LegacyQueue, Worker as LegacyWorker, BrokerAdmin as LegacyAdmin } from '${legacySpecifier}';
const legacyQueue = new LegacyQueue<{ value: number }>('legacy-types', { host: 'localhost', port: 6789 });
const legacyWorker = new LegacyWorker<{ value: number }>('legacy-types', async (job) => {
  await job.updateProgress({ step: 1 });
  return job.data.value;
}, { host: 'localhost', port: 6789 });
const legacyAdmin = new LegacyAdmin({ host: 'localhost', port: 6789 });
void legacyQueue; void legacyWorker; void legacyAdmin;
`
    : '';
  return `
import {
  BrokerAdmin,
  Bunqueue,
  Connection,
  ConnectionPool,
  FlowProducer,
  Job,
  Queue,
  QueueEvents,
  QueueGroup,
  SandboxedWorker,
  Worker,
} from '${specifier}';
const options = { connection: { host: 'localhost', port: 6789 } };
const queue = new Queue<{ value: number }, string, 'compute'>('types', options);
queue.on('waiting', (job) => {
  const n: 'compute' = job.name;
  void n;
});
const limit: number = Job.PRIORITY_LIMIT;
const created = Job.create(queue, 'compute', { value: 1 });
const fromId = Job.fromId(queue, '1');
const worker = new Worker<{ value: number }, string, 'compute'>('types', async job => {
  await job.updateProgress(10);
  return String(job.data.value);
}, options);
const manualWorker = new Worker<{ value: number }>('types', null, options);
const urlWorker = new Worker('types', new URL('file:///processor.mjs'), options);
const events = new QueueEvents('types', options);
const flow = new FlowProducer(options);
const sandbox = new SandboxedWorker('types', { ...options, processor: '/processor.mjs' });
const group = new QueueGroup('ns');
const simple = new Bunqueue('simple', { ...options, routes: { run: async () => true } });
const conn = new Connection({ host: 'localhost', port: 6789 });
const pool = new ConnectionPool(2, { host: 'localhost', port: 6789 });
const admin = new BrokerAdmin({ host: 'localhost', port: 6789 });
// @ts-expect-error The generated declarations must preserve payload type checking.
void queue.add('compute', { value: 'wrong' });
// @ts-expect-error The generated declarations must preserve job name union checking.
void queue.add('other', { value: 1 });
// @ts-expect-error Bun globals must not leak into Node consumers.
void Bun.sleep(1);
void queue; void worker; void manualWorker; void urlWorker; void limit; void created; void fromId;
void events; void flow; void sandbox; void group; void simple; void conn; void pool; void admin;
${legacyBlock}
`;
}

function compile(entry: string, options: ts.CompilerOptions) {
  const program = ts.createProgram([entry], {
    strict: true,
    noEmit: true,
    target: ts.ScriptTarget.ES2022,
    module: ts.ModuleKind.NodeNext,
    moduleResolution: ts.ModuleResolutionKind.NodeNext,
    types: ['node'],
    ...options,
  });
  const diagnostics = ts
    .getPreEmitDiagnostics(program)
    .map(
      (diagnostic) =>
        `${diagnostic.code}: ${diagnostic.file?.fileName ?? ''} ${ts.flattenDiagnosticMessageText(diagnostic.messageText, ' ')}`
    );
  // Bun declarations must never enter a Node consumer's program.
  const bunTypes = program
    .getSourceFiles()
    .map((file) => file.fileName)
    .filter((name) => /\/(bun-types|@types\/bun)\//.test(name));
  return { diagnostics, bunTypes };
}

describe('published client declarations', () => {
  test('compile for a strict NodeNext consumer without Bun types', () => {
    mkdirSync(resolve(root, 'artifacts'), { recursive: true });
    const directory = mkdtempSync(resolve(root, 'artifacts/client-consumer-types-'));
    const entry = resolve(directory, 'index.mts');
    try {
      writeFileSync(entry, consumerSource('../../sdk/typescript/dist/index.js'));
      expect(compile(entry, { skipLibCheck: false })).toEqual({ diagnostics: [], bunTypes: [] });
    } finally {
      rmSync(directory, { recursive: true, force: true });
    }
  }, 30000);

  test('the manifest and entry declarations carry no runtime type packages', () => {
    const manifest = JSON.parse(readFileSync(resolve(sdk, 'package.json'), 'utf8')) as {
      dependencies?: Record<string, string>;
      peerDependencies?: Record<string, string>;
      peerDependenciesMeta?: Record<string, { optional?: boolean }>;
    };
    expect(Object.keys(manifest.dependencies ?? {})).toEqual([]);
    // Node types stay the consumer's choice: at most a permissive optional peer.
    for (const name of Object.keys(manifest.peerDependencies ?? {}))
      expect(manifest.peerDependenciesMeta?.[name]?.optional).toBe(true);
    for (const entry of ['index.d.ts', 'legacy.d.ts'])
      expect(readFileSync(resolve(sdk, 'dist', entry), 'utf8')).not.toMatch(
        /bun-types|@types\/bun/
      );
  });

  // The pinned Node type versions are SDK devDependencies, so this runs after
  // `bun install` in sdk/typescript (CI test:parity and the SDK sandbox) and
  // skips only in environments that do not set BUNQUEUE_REQUIRE_SDK_TYPES=1.
  const requireTypes = process.env.BUNQUEUE_REQUIRE_SDK_TYPES === '1';
  for (const major of ['20', '22']) {
    const types = resolve(sdk, `node_modules/@types/node-${major}`);
    test.skipIf(!requireTypes && !existsSync(types))(
      `the packed SDK type-checks with @types/node ${major} and no skipLibCheck`,
      async () => {
        expect(existsSync(types)).toBe(true);
        // Outside the repository, so no ancestor node_modules can satisfy a leak.
        const directory = mkdtempSync(join(tmpdir(), `bunqueue-client-node${major}-`));
        try {
          const pack = Bun.spawnSync(
            [process.execPath, 'pm', 'pack', '--ignore-scripts', '--destination', directory],
            { cwd: sdk, stdout: 'pipe', stderr: 'pipe' }
          );
          expect(pack.exitCode).toBe(0);
          const archive = readdirSync(directory).find((name) => name.endsWith('.tgz'));
          const installed = resolve(directory, 'node_modules/bunqueue-client');
          mkdirSync(installed, { recursive: true });
          const untar = Bun.spawnSync(
            ['tar', '-xzf', resolve(directory, archive!), '-C', installed, '--strip-components=1'],
            { stdout: 'pipe', stderr: 'pipe' }
          );
          expect(untar.exitCode).toBe(0);
          mkdirSync(resolve(directory, 'node_modules/@types'), { recursive: true });
          symlinkSync(types, resolve(directory, 'node_modules/@types/node'), 'dir');
          writeFileSync(resolve(directory, 'package.json'), '{"type":"module"}\n');
          const entry = resolve(directory, 'index.mts');
          writeFileSync(entry, consumerSource('bunqueue-client', 'bunqueue-client/legacy'));
          const typeRoots = [resolve(directory, 'node_modules/@types')];
          // Default target libraries include DOM; Node presets such as
          // @tsconfig/node22 do not, so both must compile.
          for (const options of [
            { skipLibCheck: false },
            { skipLibCheck: false, lib: ['lib.es2022.d.ts'] },
            { skipLibCheck: true },
          ])
            expect(compile(entry, { ...options, typeRoots })).toEqual({
              diagnostics: [],
              bunTypes: [],
            });
        } finally {
          rmSync(directory, { recursive: true, force: true });
        }
      },
      60000
    );
  }
});

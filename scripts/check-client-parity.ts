import { readFileSync } from 'node:fs';
import { resolve } from 'node:path';
import {
  compareApis,
  declarationProgramBatch,
  publicApi,
  toDeclarationPath,
} from './client-parity/declarations';
import { verifyManifest } from './client-parity/manifest';

const root = resolve(import.meta.dir, '..');
const manifest = verifyManifest(root);
console.log(
  `Fresh build: ${manifest.sources} source hashes; ${manifest.artifacts} artifact hashes`
);
const entries: Array<[string, string, string]> = [
  [
    'client',
    'src/client/index.ts',
    process.argv[2] ?? 'sdk/typescript/dist/types/src/client/index.d.ts',
  ],
  [
    'workflow',
    'src/client/workflow/index.ts',
    process.argv[3] ?? 'sdk/typescript/dist/types/src/client/workflow/index.d.ts',
  ],
];
const canonicalProgram = declarationProgramBatch(
  entries.map(([, canonical]) => resolve(root, canonical))
);
const publishedEntry = resolve(root, 'sdk/typescript/dist/index.d.ts');
const portableProgram = declarationProgramBatch([
  ...entries.map(([, , portable]) => resolve(root, portable)),
  publishedEntry,
]);
const canonicalApis = new Map<string, Map<string, string>>();
let failures = 0;
for (const [name, canonical, portable] of entries) {
  const expected = publicApi(canonicalProgram, toDeclarationPath(resolve(root, canonical)));
  canonicalApis.set(name, expected);
  const actual = publicApi(portableProgram, toDeclarationPath(resolve(root, portable)));
  const differences = compareApis(expected, actual);
  failures += differences.length;
  for (const difference of differences) console.error(`${name}: ${difference}`);
  console.log(`${name}: ${expected.size} canonical exports; ${differences.length} differences`);
}
const published = publicApi(portableProgram, publishedEntry);
const canonical = canonicalApis.get('client');
if (!canonical) throw new Error('Missing canonical client API map');
const missing = compareApis(
  canonical,
  new Map([...published].filter(([name]) => canonical.has(name)))
);
for (const difference of missing) console.error(`published package: ${difference}`);
failures += missing.length;

const sdkPkg = JSON.parse(readFileSync(resolve(root, 'sdk/typescript/package.json'), 'utf8')) as {
  version: string;
};
for (const rel of ['sdk/typescript/src/index.ts', 'sdk/typescript/src/legacy.ts']) {
  const source = readFileSync(resolve(root, rel), 'utf8');
  const match = source.match(/export\s+const\s+__version__\s*=\s*['"]([^'"]+)['"]/);
  if (!match || match[1] !== sdkPkg.version) {
    console.error(
      `version parity: ${rel} exports __version__=${match?.[1] ?? '<missing>'}, expected ${sdkPkg.version}`
    );
    failures++;
  }
}

if (failures) process.exit(1);

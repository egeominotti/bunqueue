# Package `dist/` Code-Splitting and `.d.ts` Reachability Pruning Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Reduce the published `bunqueue` npm package from `1,924` clean files (`5.4 MB` unpacked / `10.0 MB` on disk / `1.4 MB` `.tgz`) to `352` files (`2.85 MB` unpacked / `3.6 MB` on disk / `683.6 kB` `.tgz`) with zero breaking changes, zero `src/` edits, and zero new dependencies.

**Architecture:** Replace raw `tsc` JS emission in `build:lib` with a focused Bun build pipeline (`scripts/build-lib.ts` + `scripts/lib/pruneDts.ts` + `scripts/lib/syncDist.ts`) that runs `tsc -p tsconfig.build.json --emitDeclarationOnly` into a temp staging directory, prunes unreachable internal `.d.ts` files outside the public `exports[*].types` graph via `ts.preProcessFile()`, code-splits the 7 Bun entrypoints with `Bun.build({ splitting: true, minify: { whitespace: true, syntax: true, identifiers: false } })`, emits `dist/bun-only.js` and `dist/require-bun.js` standalone for Node (hoisting `require-bun.js` as the first static import of `dist/client/index.js` and `dist/client/workflow/index.js`), and atomically syncs the staged tree into `dist/` under an owner-verified lockfile while preserving `dist/bunqueue`.

**Tech Stack:** Bun 1.4.5 (`Bun.build`, `bun test`, `bun check`, `bun fmt`), TypeScript 5.9 (`tsc --emitDeclarationOnly` only for declaration emission).

**Spec:** [docs/superpowers/specs/2026-12-08-package-dist-bundling-design.md](../specs/2026-12-08-package-dist-bundling-design.md)

## Global Constraints

- Zero changes to any file under `src/` or `sdk/`.
- Zero new entries in `dependencies`, `devDependencies`, or `peerDependencies`; `dependencies` stays `{"msgpackr": "^1.11.8"}`.
- Every public subpath in `package.json` `exports` (`.`, `./client`, `./queue`, `./mcp`, `./workflow`, `./agents`, `./package.json`), `bin` (`bunqueue`, `bunqueue-mcp`), `main`, `types`, and `engines` stays at its exact existing path and contract.
- Every new TypeScript script file stays `<= 300` lines, formatted with `bun fmt`, and clean under `bun run typecheck` (`bun check`).
- `build:lib` preserves full `tsc` type-checking during declaration emit; `typecheck:prepare` passes `--noCheck` so `bun check` remains the sole type-checker in `bun run typecheck`.
- `minify.identifiers` MUST remain `false` so stack traces stay human-readable.
- Do not commit, push, or bump `package.json` version without explicit user authorization and Pre-Commit / Pre-Push Skeptic `PASS` verdicts after mandatory gates (`test:sandbox`, `typecheck`, `format:check`, `./init.sh`).

## Review Focus

1. **Concurrent `build:lib` safety under `bun test --parallel=4`**: `test/package-consumer-smoke.test.ts`, `test/issue-93-bun-only.test.ts`, and `test/repro-publish-build-cron-type.test.ts` can invoke `build:lib` simultaneously; naive `rmSync('dist')` causes transient `ENOENT` on `dist/bun-only.js` or partial tarballs. Pinned by Task 2's concurrent-build test.
2. **Standalone Node.js `#93` stub isolation**: `dist/bun-only.js` must be built separately with `target: 'node'` and `splitting: false` so it has zero relative/chunk imports and throws the actionable Bun-only message under real `node`. Pinned by Task 2 & Task 3 tests.
3. **Optional peer `@modelcontextprotocol/sdk` lazy boundary**: `dist/mcp/index.js` must keep `server` and `doctor` as lazy dynamic chunks with zero static import of `@modelcontextprotocol/sdk` or `zod`, preserving exit code `1` + install hint when the peer is absent. Pinned by Task 2 & Task 3 tests.
4. **Executable CLI/MCP/main shebangs and `import.meta.main` side-effect isolation**: `dist/main.js`, `dist/cli/index.js`, and `dist/mcp/index.js` must keep `#!/usr/bin/env bun`; importing `defineConfig` from `bunqueue` must have zero server/logger side effects while `bun dist/cli/index.js --version` and `bun dist/main.js --version` print the package version cleanly. Pinned by Task 3 tests.
5. **Complete `.d.ts` reachability parsing and `dist/bunqueue` preservation**: `pruneUnreachableDeclarations()` must follow `import`/`export ... from`, side-effect `import '...'`, inline `import('...')`, and `/// <reference path="..." />` across extensionless, `.js`/`.mjs`/`.cjs`, directory `index.d.ts`, and cyclic references, while never deleting a locally compiled `dist/bunqueue` binary. Pinned by Task 1 & Task 2 tests.

---

### Task 1: State tracking & deterministic `.d.ts` reachability pruner (`scripts/lib/pruneDts.ts`)

**Files:**
- Modify: `feature_list.json` (claim `package-dist-bundling-and-dts-pruning` `in-progress` on branch `perf-package-dist-bundling`, plus record unrelated CI run `48078444738` attempt-1 flake `workflow-saga-p3-2-subworkflow-timeout-ci-flake` as `not-started`)
- Create: `scripts/lib/pruneDts.ts`
- Create: `test/build-lib-prune-dts.test.ts`

**Interfaces:**
- Produces in `scripts/lib/pruneDts.ts`:
  - `export interface PruneDtsResult { kept: string[]; removed: string[] }`
  - `export function collectRelativeSpecifiers(content: string): string[]`
  - `export function resolveDeclarationTarget(rootDir: string, fromFileRel: string, specifier: string): string | null`
  - `export function pruneUnreachableDeclarations(rootDir: string, entryRelPaths: readonly string[]): PruneDtsResult`

- [ ] **Step 1: Register the work items in `feature_list.json`**

Insert `package-dist-bundling-and-dts-pruning` (`status: "in-progress"`, `branch: "perf-package-dist-bundling"`) and `workflow-saga-p3-2-subworkflow-timeout-ci-flake` (`status: "not-started"`, referencing `test/repro-tla-workflow-saga.test.ts:156` in CI run `48078444738` attempt 1) at their exact kebab-case id-sorted positions in `feature_list.json`.

- [ ] **Step 2: Write failing unit tests in `test/build-lib-prune-dts.test.ts`**

Create `test/build-lib-prune-dts.test.ts` testing `pruneUnreachableDeclarations` on temporary fixture directories covering:
- Keeps entrypoints + transitive `import ... from`, `export ... from`, `export * from`, side-effect `import './side'`, inline `import('./inline').Foo`, and `/// <reference path="./ref.d.ts" />`.
- Resolves extensionless (`./a`), `.js`->`.d.ts` (`./b.js`), directory index (`./nested` -> `nested/index.d.ts`), parent traversal (`../shared/c`), and cycles (`a.d.ts <-> b.d.ts`) without infinite loops.
- Removes unreachable `.d.ts` files and deletes now-empty subdirectories.
- Leaves non-`.d.ts` files untouched (e.g. `main.js`, `bunqueue` compiled binary placeholder).
- Throws a clear error if any declared entrypoint in `entryRelPaths` does not exist.

- [ ] **Step 3: Run test to verify it fails**

Run: `BUNQUEUE_EMBEDDED=1 bun test test/build-lib-prune-dts.test.ts`
Expected: FAIL (`Cannot find module '../scripts/lib/pruneDts'`).

- [ ] **Step 4: Implement `scripts/lib/pruneDts.ts`**

Implement `collectRelativeSpecifiers`, `resolveDeclarationTarget`, and `pruneUnreachableDeclarations` (`<= 160` lines, pure Node `fs`/`path`, deterministic BFS over `entryRelPaths`, sorted `kept`/`removed` arrays, recursive removal of empty directories inside `rootDir` without deleting `rootDir` itself).

- [ ] **Step 5: Run unit & harness tests to verify PASS**

Run: `BUNQUEUE_EMBEDDED=1 bun test test/build-lib-prune-dts.test.ts test/agent-harness-state.test.ts`
Expected: PASS (`0 fail`).

---

### Task 2: Code-splitting library builder (`scripts/build-lib.ts`), `tsconfig.build.json`, and `package.json` wiring

**Files:**
- Create: `scripts/build-lib.ts`, `scripts/lib/syncDist.ts`
- Create: `test/build-lib-pipeline.test.ts`
- Modify: `tsconfig.build.json` (`"emitDeclarationOnly": true`)
- Modify: `package.json` (`scripts.build:lib`, `scripts.typecheck:prepare`)
- Modify: `examples/postgres-multibroker/client.Dockerfile` (copy `scripts/build-lib.ts` and `scripts/lib` before `RUN bun run build:lib`)

**Interfaces:**
- Consumes: `pruneUnreachableDeclarations` from `./lib/pruneDts`
- Produces in `scripts/build-lib.ts`:
  - `export interface BuildLibOptions { rootDir?: string; noCheck?: boolean; outDir?: string }`
  - `export interface BuildLibSummary { jsFiles: number; dtsFiles: number; removedDtsFiles: number }`
  - `export async function buildLib(options?: BuildLibOptions): Promise<BuildLibSummary>`
  - CLI entrypoint (`if (import.meta.main)`) accepting `--noCheck`

- [ ] **Step 1: Write failing tests in `test/build-lib-pipeline.test.ts`**

Create `test/build-lib-pipeline.test.ts` testing `buildLib()` and the CLI:
- Builds into an isolated temp `outDir` (with a pre-existing `bunqueue` compiled binary sentinel inside `outDir`) and asserts:
  - All 8 required entrypoints exist (`main.js`, `client/index.js`, `application/queueManager.js`, `mcp/index.js`, `client/workflow/index.js`, `agents/index.js`, `cli/index.js`, `bun-only.js`) and all 6 public `.d.ts` entrypoints exist.
  - `main.js`, `cli/index.js`, and `mcp/index.js` start with `#!/usr/bin/env bun`.
  - `bun-only.js` contains zero `import` or `from` statements (standalone Node stub).
  - `mcp/index.js` contains zero static `@modelcontextprotocol/sdk` or `zod` imports.
  - `jsFiles < 80` and `dtsFiles < 400` and zero `benchmark/` files emitted.
  - Pre-existing `bunqueue` sentinel binary in `outDir` is preserved untouched.
- Concurrency test: spawns two concurrent `buildLib({ outDir, noCheck: true })` runs against a shared pre-populated `outDir` while polling `existsSync(join(outDir, 'bun-only.js'))` and asserts `bun-only.js` never disappears and both runs succeed cleanly with identical final manifest.

- [ ] **Step 2: Run test to verify it fails**

Run: `BUNQUEUE_EMBEDDED=1 bun test test/build-lib-pipeline.test.ts`
Expected: FAIL (`Cannot find module '../scripts/build-lib'`).

- [x] **Step 3: Implement `scripts/build-lib.ts` and `scripts/lib/syncDist.ts`**

Implement `buildLib` (`<= 300` lines) and `scripts/lib/syncDist.ts` (`<= 160` lines):
1. Derive the public `.d.ts` entrypoints and external packages from `package.json` (`exports`, `dependencies`, `peerDependencies` plus `zod`), and define the 7 Bun entrypoints + standalone `src/bun-only.ts` and `src/require-bun.ts`.
2. Create a unique staging directory sibling to `outDir` cleaned in `finally`.
3. Run `tsc -p tsconfig.build.json --emitDeclarationOnly --outDir <stage>` (adding `--noCheck` when `options.noCheck === true`) resolved via `createRequire(join(rootDir, 'package.json')).resolve('typescript/bin/tsc')`; throw with stdout/stderr on non-zero exit.
4. Run `pruneUnreachableDeclarations(stage, publicDtsEntries)` to keep only reachable `.d.ts` files.
5. Run `Bun.build()` for the 7 Bun entrypoints with `splitting: true`, `minify: { whitespace: true, syntax: true, identifiers: false }`, and an `externalize-require-bun` plugin keeping `require-bun.js` external.
6. Run standalone `Bun.build()` (`target: 'node'`, `splitting: false`) for `src/bun-only.ts` and `src/require-bun.ts`, and hoist `require-bun.js` to the first static import of `client/index.js` and `client/workflow/index.js`.
7. Verify all 9 JS entrypoints, all public `.d.ts` entrypoints, `#!/usr/bin/env bun` shebangs with `0o755` mode, zero-import `bun-only.js` and `require-bun.js`, and first-import `require-bun.js` ordering.
8. Acquire an owner-verified directory lock `${outDir}.__lock__` (`lstatSync`, `staleMs = 15_000 < timeoutMs = 60_000`, atomic `renameSync` stale eviction via `scripts/lib/syncDist.ts`), sync `stage` into `outDir` atomically chunks-first via direct `renameSync` (with `EXDEV` temp-copy fallback cleaned in `finally`), delete stale managed files not in the staged manifest (never touching `bunqueue` binary), prune empty dirs, and release via the returned owner-verified callback in `finally`.

- [x] **Step 4: Wire `tsconfig.build.json` and `package.json`**

- Update `tsconfig.build.json`: set `"emitDeclarationOnly": true`.
- Update `package.json`:
  - `"build:lib": "bun scripts/build-lib.ts"`
  - `"typecheck:prepare": "bun run build:client && bun scripts/build-lib.ts --noCheck && bun install --cwd docs --frozen-lockfile --ignore-scripts"`
  - Omit `"sideEffects"` so `src/require-bun.ts` and shared chunk prototype initializers are never tree-shaken.

- [ ] **Step 5: Run targeted build & contract tests**

Run: `BUNQUEUE_EMBEDDED=1 bun test test/build-lib-prune-dts.test.ts test/build-lib-pipeline.test.ts test/repro-publish-build-cron-type.test.ts test/issue-93-bun-only.test.ts test/package-files-pack.test.ts`
Expected: PASS (`0 fail`).

---

### Task 3: Strengthen packed-tarball consumer contract tests (`test/package-consumer-smoke.test.ts`)

**Files:**
- Modify: `test/package-consumer-smoke.test.ts`

- [ ] **Step 1: Expand `test/package-consumer-smoke.test.ts` assertions**

Keep all existing assertions intact and add checks on the unpacked real `bun pm pack` tarball verifying:
1. Packed file-count and unpacked-size regression bounds: total packed files `<= 500` (down from `1,924`), `.js` files `<= 80` (down from `960`), `.d.ts` files `<= 400` (down from `960`), unpacked size `<= 3.5 MiB` (down from `5.4 MiB`).
2. Strict consumer TypeScript type-check probe covers all 5 typed module exports (`.`, `./client`, `./queue`, `./workflow`, `./agents`) plus `dist/mcp/index.d.ts` existence so no missing transitive `.d.ts` can ever pass undetected.
3. Executable CLI & main smoke checks: `bun node_modules/bunqueue/dist/cli/index.js --version` and `bun node_modules/bunqueue/dist/main.js --version` both exit `0` and output `manifest.version`, executable mode bits (`0o111`) are set on unpacked bin files, and importing `defineConfig` from `bunqueue` does not boot a server or fail.
4. `dist/bun-only.js` has zero imports (`Bun.Transpiler.scanImports`), and `dist/client/index.js` + `dist/client/workflow/index.js` preserve the `#93` `src/require-bun.ts` runtime guard.

- [ ] **Step 2: Run consumer smoke test and inspect real `bun pm pack --dry-run` measurements**

Run: `BUNQUEUE_EMBEDDED=1 bun test test/package-consumer-smoke.test.ts && npm pack --dry-run 2>&1 | tail -n 15`
Expected: PASS (`0 fail`) and confirm exact before/after file counts, unpacked bytes, and `.tgz` size.

---

### Task 4: Documentation, changelog, full mandatory gates, and Skeptic readiness

**Files:**
- Modify: `docs/features/documentation-tooling.md` (document the `scripts/build-lib.ts` + `scripts/lib/pruneDts.ts` code-splitting and reachable `.d.ts` build pipeline)
- Modify: `docs/src/content/docs/changelog.md` (`[Unreleased]` -> `### Performance` or `### Changed`, with exact measured before/after numbers and `0` added em/en dashes)
- Modify: `feature_list.json` & `progress.md` (record exact measured before/after metrics and all gate evidence)

- [ ] **Step 1: Update internal docs and changelog `[Unreleased]`**

Update `docs/features/documentation-tooling.md` and `docs/src/content/docs/changelog.md` (`[Unreleased]`) with exact measured numbers (packed files, unpacked MB, on-disk MB, `.tgz` KB, zero breaking changes, zero new dependencies).

- [ ] **Step 2: Run formatting, typecheck, docs, and client-parity checks**

Run:
- `bun run fmt && bun run format:check`
- `bun run typecheck`
- `bun run check:client-parity`
- `bun run check:docs-data`
- `bun docs/scripts/generate-release-posts.ts --check`
- `git diff --check`

Expected: ALL PASS with `0` errors.

- [ ] **Step 3: Freeze tree and run mandatory Docker sandbox gate + `./init.sh`**

Record `git write-tree` before launching:
- `bun run test:sandbox` (all three suites `unit`, `tcp`, `embedded` PASS with `anomalies: none`)
- `./init.sh` (GREEN)

Note: `test:model` and `test:sandbox:sdk` are not triggered because zero files under `src/` or `sdk/` are modified.

- [ ] **Step 4: Update `feature_list.json` & `progress.md`, verify `gate-delta.sh` exit `3`, and run Pre-Commit Skeptic**

Stage all changes, confirm `gate-delta.sh --gated <tree>` returns exit `3` (docs/state-only), run focused reader tests, invoke Pre-Commit Skeptic until `PASS`, and report before/after measurements to the user.

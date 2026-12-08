# Package `dist/` Code-Splitting and `.d.ts` Reachability Pruning Design

**Date:** 2026-12-08
**Branch:** `perf-package-dist-bundling`
**Work Item:** `package-dist-bundling-and-dts-pruning`
**Context:** Follow-up to GitHub Discussion #90 (2.8.1 / 2.8.2 footprint reductions). In `2.9.26`, raw `tsc -p tsconfig.build.json` emits `1,924` packed files (`960 .js` + `960 .d.ts` + 4, `5.4 MB` unpacked, `~10 MB` on disk at 4 KB blocks, `1.4 MB` `.tgz`).

## Intent and Why

Shrink the published `bunqueue` npm tarball, on-disk `node_modules` footprint, cold ESM startup module count, and consumer TypeScript declaration graph without introducing any breaking change, runtime logic alteration, or new dependency.

## Goals, Non-Goals, and Anti-Goals

- **Goals:**
  - Cut published `.js` files from `960` (`3.76 MiB`) to `39` code-split chunks (`~2.2 MiB`) via `Bun.build({ splitting: true })`, emitting standalone zero-import `dist/bun-only.js` and `dist/require-bun.js` (hoisted as first static import of `dist/client/index.js` and `dist/client/workflow/index.js`).
  - Cut published `.d.ts` files from `960` (`1.34 MiB`) to only the declarations reachable from the public `exports[*].types` entrypoints (`309` files / `~511 KiB`, pure `tsc` output).
  - Cut total packed files by ~81.7% (`1,924 -> 352`), unpacked size by ~47.2% (`5.4 MB -> 2.85 MB`), on-disk footprint by ~64% (`10.0 MB -> 3.6 MB`), and `.tgz` tarball by ~51.2% (`1.4 MB -> 683.6 kB`).
  - Omit `"sideEffects"` from `package.json` so neither `Bun.build` nor downstream bundlers strip the `#93` `src/require-bun.ts` runtime guard in `./client` / `./workflow` or top-level prototype initializers in shared chunks.
  - Keep `build:lib` concurrency-safe under `bun test --parallel=4` with a stale-evicting lock (`15 s` stale threshold < `60 s` wait timeout, atomic eviction rename) and preserve any locally compiled `dist/bunqueue` binary.
- **Non-Goals:**
  - Splitting `@bunqueue/mcp` or `@bunqueue/cli` into separate npm packages.
  - Replacing, inlining, or modifying `msgpackr` (`dependencies` stays `{"msgpackr": "^1.11.8"}`).
  - Adding third-party `.d.ts` bundling tools (`dts-bundle-generator`, `tsdown`, etc.).
  - Editing any runtime business logic under `src/`.
- **Anti-Goals:**
  - Any breaking change to `exports`, `bin`, `main`, `types`, `engines`, `dependencies`, `peerDependencies`, public TypeScript signatures, CLI/MCP behavior, or Node `#93` guard.
  - Mangling identifiers in stack traces (`minify.identifiers` MUST stay `false`).
  - Breaking `bun check` / `bun fmt` / `typedoc` / `test:sandbox` / `npm-pack` CI contracts.

## Constraints

- Zero changes to `src/` runtime behavior.
- Zero new runtime or dev dependencies.
- Keep `scripts/` modules focused and `<= 300` lines each.
- `build:lib` MUST keep running `tsc` with full type-checking for declaration emit (`test/repro-publish-build-cron-type.test.ts`), while `typecheck:prepare` passes `--noCheck` so `bun check` remains the sole type-checker in `bun run typecheck`.
- Preserve `#!/usr/bin/env bun` shebangs on `dist/main.js`, `dist/cli/index.js`, `dist/mcp/index.js`, and keep `dist/bun-only.js` 100% standalone Node-compatible ESM with zero imports.
- Preserve lazy dynamic imports in `dist/mcp/index.js` so `@modelcontextprotocol/sdk` and `zod` remain strictly out of its static import graph.

## Approaches Considered

1. **Option A (Approved): `Bun.build({ splitting: true })` + `tsc --emitDeclarationOnly` + Deterministic `.d.ts` Reachability Pruning**
   - Uses Bun's built-in bundler + existing `tsc` with zero new dependencies.
   - Emits genuine unmodified `tsc` `.d.ts` files for all types reachable from the 6 public `exports[*].types` entrypoints.
   - Trade-off: keeps `309` `.d.ts` files instead of ~`6` synthetic rolled-up files, in exchange for 100% TypeScript compiler fidelity and zero third-party `.d.ts` bundler risk.
2. **Option B (Rejected): Option A JS bundling + External `.d.ts` Rollup (`dts-bundle-generator` / `tsdown`)**
   - Would shrink `.d.ts` further (`309 -> ~6` files, saving ~`0.9 MB` additional on-disk space), but introduces a new build-time dependency that rewrites declarations and risks subtle consumer TypeScript incompatibilities.

## What Is Left to the Builder

- Extract pure `.d.ts` reachability graph pruning into `scripts/lib/pruneDts.ts` (`<= 200` lines, backed by `ts.preProcessFile()`) with comprehensive unit tests.
- Extract atomic owner-verified lockfile + stage sync into `scripts/lib/syncDist.ts` (`<= 160` lines) with stale-lock eviction (`staleMs < timeoutMs`) and direct POSIX rename.
- Implement `scripts/build-lib.ts` (`<= 300` lines) supporting `--noCheck`, staging, standalone `dist/require-bun.js` hoisted first in `client`/`workflow`, verification (`#93` `require-bun.ts` first-import guard, `0o755` bin modes, standalone `bun-only.js`), and lock-serialized sync into `dist/`.
- Wire `package.json` (`build:lib`, `typecheck:prepare`), `tsconfig.build.json` (`emitDeclarationOnly: true`), and `examples/postgres-multibroker/client.Dockerfile`.
- Expand `test/package-consumer-smoke.test.ts` to verify all 5 typed module exports under `tsc --strict` (plus `dist/mcp/index.d.ts` presence), `#93` `require-bun` preservation, `0o755` bin modes, CLI/main/MCP bins, `dist/bun-only.js` isolation, and packed file/size regression bounds.
- Update `docs/features/documentation-tooling.md` and `docs/src/content/docs/changelog.md` `[Unreleased]`.

# Canonical Client Parity

> **Category:** Client SDK · **Source:** `src/client/index.ts`, `sdk/typescript/src/`, `scripts/build-portable-client.ts`, `scripts/check-client-parity.ts`, `scripts/client-portable/`

## Source of Truth

`src/client/index.ts` defines the canonical client contract. `sdk/typescript/src/index.ts` re-exports it directly (no parallel `Queue`, `Worker`, `FlowProducer`, `QueueEvents`, `QueueGroup`, or `Bunqueue` implementation). `scripts/build-portable-client.ts` compiles the same source for Bun, Node.js (20/22+), Deno, and Cloudflare Workers. The deprecated network client stays available only at `bunqueue-client/legacy`. Canonical sync/Async boundaries remain unchanged (sync embedded-only snapshots never masquerade as TCP queries).

## Portable Runtime Boundaries

Only the explicit boundaries under `sdk/typescript/src/canonical-transport/` are substituted during bundling — they must never absorb queue-policy, lifecycle, or scheduling logic:

| Boundary | Behavior & Invariants |
| --- | --- |
| `client/tcp/transport.ts` | Node-compatible TCP/TLS/mTLS/SNI (`ca`/`caFile`/`cert`/`certFile`/`key`/`keyFile`/`passphrase`/`servername`/`rejectUnauthorized`), Unix `socketPath`, 64 MiB pre-write frame cap, `AttemptState`, backpressure. Matches Bun close semantics: `onClose` fires only if TCP opened during the attempt (including post-TCP TLS failure); refused or pre-open aborted attempts only reject connect so queued commands wait for canonical reconnect. |
| `client/manager.ts` & `application/dlqManager.ts` | On Bun, `canonical-transport/embedded.ts` lazily loads `dist/embedded.js` synchronously on first embedded use via `createRequire(import.meta.url)` (zero top-level `await`, CommonJS re-bundle safe; clear error if engine file missing). Node/Deno/Workers never evaluate `bun:sqlite`. `shutdownManager()`, `peekSharedManager()`, and `onSharedManagerShutdown()` never trigger engine load (early shutdown listeners buffer until load). |
| `canonical-transport/runtime.ts` & `batchExecution.ts` | RFC 9562 monotonic UUIDv7 (12-bit monotonic sequence + rollback guard), hashing, portable helpers; ES2022 `createDeferred()` + `AbortSignal.any()` fallback (no ES2024 `Promise.withResolvers()`) for Node 20 compatibility. `hardwareConcurrency` preserves `navigator.hardwareConcurrency` with `availableParallelism()` fallback so shard counts match under CPU quotas. |
| Closed AST transform | Maps env, timers, files, hashing, UUIDv7, hardware concurrency, and worker threads. Fails the build on any remaining `Bun` identifier (computed access, destructuring, aliases), any `bun`/`bun:*` import/re-export/dynamic import/require/template prefix (including type-only and `Worker` constructor args). Preserves dynamic application processor imports. |
| `canonical-transport/thread-worker.ts` | `SandboxedWorker` bridge lazy-loading `node:worker_threads`, normalizing Windows/POSIX paths (`isAbsolute`, `pathToFileURL`), placing temporary wrappers in `os.tmpdir()`, forwarding `maxMemory` to `resourceLimits.maxOldGenerationSizeMb`. Execution isolation only, not a security boundary. |
| Additive exports | `sdk/typescript/src/index.ts` adds `BrokerAdmin` (29 broker-wide TCP ops; accepts `ConnectionLike`, flat, or `{ connection }` options with `BQ_TOKEN`/`BUNQUEUE_TOKEN` fallback), `Connection`, `ConnectionPool`, `LowLevelConnectionOptions`, `TlsConfig`, `isUnrecoverableError`, `UNRECOVERABLE_ERROR_BRAND`, and telemetry helpers. Bundle uses `minify: { whitespace: true, syntax: true }` and excludes non-consumer artifacts (`canonical-manifest.json`, `frame.js`, `ack-batcher.js`, workflow `.d.ts`) from the npm tarball while keeping `MIGRATION.md`. |

## Fail-Closed Build & Declaration Gates

- **Manifest integrity (`dist/canonical-manifest.json`):** hashes all source inputs, runtime boundaries, build pipeline files, compiler config, dependency locks, and outputs. `scripts/check-client-parity.ts` fails on missing/stale/modified artifacts, path escapes, incomplete inventories, declaration drift, or version mismatch across `package.json`, `index.__version__`, and `legacy.__version__`.
- **Self-contained declarations:** `scripts/client-portable/declarations.ts` resolves explicit ESM imports, rewrites `bun:sqlite` engine references to structural `canonical-transport/bun-sqlite-types.ts`, and uses portable `SafeTimer` / minimal thread types. `dist/index.d.ts` has no `bun-types` or `@types/node` dependency.
- **Declaration & consumer checks:** `scripts/client-portable/declaration-guard.ts` requires `dist/index.d.ts` and `dist/legacy.d.ts` to pass strict NodeNext compilation with Node types only, no DOM lib, `skipLibCheck: false`, and zero Bun declaration files. `test/client-parity-consumer-types.test.ts` (fail-closed under `BUNQUEUE_REQUIRE_SDK_TYPES=1`) verifies the packed tarball against both `@types/node` 20 and 22 with `Bun` undeclared. `test/client-parity-cjs-bundle.test.ts` rejects top-level `await` and tests CommonJS re-bundling in Bun and Node.

## Behavioral Suites & Commands

- `test/typescript-client-parity.test.ts`, `test/client-parity-{declarations,manifest,behavior,model}.test.ts`, `test/tcp-parity-{queue-*,transport,late-broker}.test.ts`
- `scripts/client-parity/preload.ts`: redirects module entrypoints to run unchanged native guide suites against the compiled package (fails fast if `dist/embedded.js` misses any `src/client/manager.ts` runtime export).
- `sdk/typescript/tests/canonical-{queue,worker,sandboxed,e2e}.mjs`: identical scenarios across Bun, Node 20/22, and Deno (plus 20-route Cloudflare Workers conformance).

```sh
bun run build:client
bun run check:client-parity
bun run --cwd sdk/typescript test:parity
bun run --cwd sdk/typescript test:shared-contract
bun run --cwd sdk/typescript test:canonical
bun run test:model
bun run test:sandbox
bun run test:sandbox:sdk
```

## Related Docs

- [Polyglot SDKs](./polyglot-sdks.md) · [Client SDK: Queue](./client-queue-sdk.md) · [Client SDK: Worker](./client-worker-sdk.md) · [Client Transport](./client-transport.md)

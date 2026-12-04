# Canonical client parity

## Source of truth

`src/client/index.ts` defines the public client contract. The default
`sdk/typescript/src/index.ts` re-exports that contract; it does not implement
another Queue, Worker, FlowProducer, QueueEvents, QueueGroup, or Bunqueue.
`scripts/build-portable-client.ts` bundles those same implementations for
Node.js, Bun, Deno, and Workers. The former network SDK remains available at
the explicit `bunqueue-client/legacy` compatibility entry.

Canonical constructor options, defaults, overloads, return values, job
objects, processor errors, events, native batches, and group rules therefore
change together. For TCP operations, the canonical synchronous/Async
distinction is preserved. Replacing the package name does not turn a
synchronous embedded-only method into a network query.

## Runtime boundaries

The portable build substitutes only the following boundaries:

- `client/tcp/transport.ts`: Node-compatible sockets, full TLS/mTLS/SNI
  (`ca`, `caFile`, `cert`, `certFile`, `key`, `keyFile`, `passphrase`,
  `servername`, `rejectUnauthorized`), Unix domain `socketPath`, byte framing
  with a 64 MiB pre-write cap, `AttemptState` lifecycle, and backpressure.
  Reconnection, command ownership, responses, subscriptions, and public health
  state remain canonical. Close semantics match Bun's socket handlers: `onClose`
  fires only for a socket whose TCP connection opened during the attempt
  (including one whose TLS verification then failed). A refused attempt, or one
  abandoned before TCP opened, only rejects the connect, so queued commands wait
  for the canonical reconnect instead of failing with `Connection lost`.
- `client/manager.ts` and `application/dlqManager.ts`: delegates to the actual
  embedded backend when running on Bun. `canonical-transport/embedded.ts`
  loads the separately bundled `dist/embedded.js` synchronously on first
  embedded use through Bun's `require()` (via `createRequire(import.meta.url)`),
  so the published output has no top-level `await` and CommonJS re-bundles
  succeed. Node, Deno, and Workers never evaluate it and keep `bun:sqlite` out
  of startup. `shutdownManager()`, `peekSharedManager()` and
  `onSharedManagerShutdown()` never load the engine; `onSharedManagerShutdown()`
  buffers early listeners registered before `getSharedManager()` runs and
  attaches them once the engine loads.
  A CommonJS re-bundle without the engine file reports a clear error. Embedded
  mode retains its Bun requirement; the network client does not pretend to
  emulate SQLite.
- `canonical-transport/runtime.ts`: supplies RFC 9562 monotonic UUIDv7
  generation (12-bit monotonic sequence with rollback protection), hashing, and
  portable runtime helpers.
- `src/client/worker/batchExecution.ts`: uses an ES2022 `createDeferred()`
  helper and `AbortSignal.any()` fallback instead of ES2024
  `Promise.withResolvers()`, so batch workers execute cleanly on Node.js 20 as
  well as Node.js 22+, Bun, and Deno.
- A closed AST transform maps environment, timer, file, hashing, UUIDv7,
  hardware-concurrency, and worker-thread primitives. Every remaining `Bun`
  identifier fails the build, including computed access, destructuring and
  runtime aliases. Static imports, re-exports, dynamic literal imports and
  CommonJS references to `bun` or `bun:*` also fail, including type-only
  references. Literal module aliases, concatenation and `bun:` template prefixes
  are checked as well. Worker-constructor arguments undergo the same recursive check.
  Comments and ordinary strings are preserved; application processor paths
  remain dynamically importable.
- SandboxedWorker keeps its canonical pool and lifecycle; a worker-thread
  bridge (`canonical-transport/thread-worker.ts`) lazy-loads
  `node:worker_threads`, normalizes Windows/POSIX paths via `isAbsolute` and
  `pathToFileURL`, places temporary wrappers in `os.tmpdir()`, and forwards
  `maxMemory` to `resourceLimits.maxOldGenerationSizeMb`. This remains
  execution isolation rather than a security boundary.
- Additive low-level exports in `sdk/typescript/src/index.ts` include
  `BrokerAdmin` (accepting `ConnectionLike`, flat options, or canonical
  `{ connection }` options with `BQ_TOKEN`/`BUNQUEUE_TOKEN` fallback, fully typed
  response interfaces, and 29 broker-wide TCP operations), `Connection`,
  `ConnectionPool`, `LowLevelConnectionOptions`, `TlsConfig`,
  `isUnrecoverableError`, `UNRECOVERABLE_ERROR_BRAND`, and telemetry helpers.
  The portable bundle enables readable minification (`minify: { whitespace: true,
  syntax: true }`) and excludes non-consumer build artifacts
  (`canonical-manifest.json`, `frame.js`, `ack-batcher.js`, workflow `.d.ts`) from
  the published npm tarball while keeping `MIGRATION.md`.
  `scripts/check-client-parity.ts` also verifies that `package.json` `version`,
  `index.__version__`, and `legacy.__version__` match.

Portable runtime files live under
`sdk/typescript/src/canonical-transport/`. They must not acquire queue-policy,
job-lifecycle, or scheduling responsibilities. New runtime boundaries require
explicit implementation and regression coverage.

Hardware concurrency preserves the runtime's `navigator.hardwareConcurrency`
value, with `availableParallelism()` as the fallback when no navigator exists.
The portable client and actual embedded engine must derive identical shard
counts under CPU quotas; host CPU inventory cannot select embedded shards.

## Fail-closed build gate

The generated `dist/canonical-manifest.json` covers source SHA-256 hashes,
runtime boundary inputs, the build pipeline, and every generated artifact.
`scripts/check-client-parity.ts` rejects missing files, stale inputs, modified
bundles, path escapes, incomplete inventories, and declaration drift.

The declaration checker resolves the complete exported type graph: overloads,
constructors, public/static members, generic defaults, options, event callback
signatures, return values, and referenced local types. It compares canonical
declarations exactly and requires the public package to preserve every
canonical export. Additive transport helpers are permitted without replacing
canonical names. Workflow declarations are checked separately; that check
does not claim a new portable workflow storage engine.

No accepted-snapshot file or missing-feature exclusion list can turn a
failure into success. `sdk/typescript` build and publish preparation execute
the checker. Root Docker validation generates the package from its sanitized
worktree before any parity tests run.

## Behavioral evidence

- `test/typescript-client-parity.test.ts`: public operation and export coverage.
- `test/client-parity-declarations.test.ts` and
  `test/client-parity-manifest.test.ts`: deliberately changed contracts and
  artifacts must be rejected by the gates.
- `test/client-parity-behavior.test.ts` and `test/tcp-parity-queue-*.test.ts`:
  fresh SQLite brokers, real public operations, results, counters, groups,
  dependency metadata, lifecycle events, and no accidental local database.
- `test/client-parity-model.test.ts`: fast-check histories compare native and
  compiled clients against independent state/conservation expectations.
  Preserve the printed seed, path, and minimized history on failure.
- `scripts/client-parity/preload.ts`: runs unchanged native documentation
  contracts against the compiled package. It substitutes module entrypoints,
  not methods or broker outcomes; both SQLite engines and TCP brokers remain
  real. The preload asserts that the redirection actually took effect. Its
  `src/client/manager.ts` substitute is built from the module's own runtime
  exports (`export function`, `export async function`, `export const`, ...),
  each taken from `dist/embedded.js`; a name the built engine lacks fails the
  run with an error naming it, instead of every suite failing to import.
- `sdk/typescript/tests/canonical-{queue,worker,e2e}.mjs` (with `canonical-worker.mjs`
  importing `sdk/typescript/tests/canonical-sandboxed.mjs` and covering Node 20
  batch execution, and `canonical-e2e.mjs` covering Auth rejection, `BrokerAdmin`,
  `QueueEvents`, `autoBatch` `disconnect()`, Simple Mode, and `v2.9.24` lease
  fencing / `ExtendLock` / `JobHeartbeat` token enforcement): identical public
  scenarios run in Bun, Node 20/22, and Deno with disposable brokers and databases.
- Protocol conformance uses the default package entry (`Queue.waitJobUntilFinished`,
  `BrokerAdmin` for `hello`/`getJobByCustomId`, and `queue.disconnect()`). Workers
  exercises 20 routes including canonical Queue/QueueGroup/Flow/Auth/Admin routes.
  Historical SDK tests explicitly import `/legacy` and are additional compatibility
  evidence.
- `test/client-parity-consumer-types.test.ts` fails closed when
  `BUNQUEUE_REQUIRE_SDK_TYPES=1` is set (as in CI and `test:sandbox:sdk`) and
  verifies consumer compilation for `BrokerAdmin`, `Bunqueue`, `QueueGroup`,
  `Connection`, `ConnectionPool`, and `bunqueue-client/legacy` against both
  `@types/node` 20 and `@types/node` 22 with `skipLibCheck: false`.

## Required commands

Published declarations resolve relative ESM imports explicitly, including directory
indexes. Build freshness also records compiler configuration and dependency locks.

The published declaration graph is self-contained. The shared public graph
exposes embedded manager types, whose engine declarations import Bun's SQLite
handle; `scripts/client-portable/declarations.ts` points those `bun:sqlite`
imports at the structural stand-in
`sdk/typescript/src/canonical-transport/bun-sqlite-types.ts`, and the canonical
sandbox process types use portable `SafeTimer` (`src/shared/timers.ts`) and a
minimal thread interface instead of Bun's `Timer` and Web `Worker` globals.
`dist/index.d.ts` carries no `bun-types` reference, and the package has no
`bun-types` or `@types/node` dependency. `scripts/client-portable/declaration-guard.ts`
fails the build unless `dist/index.d.ts` and `dist/legacy.d.ts` type-check as a
strict NodeNext consumer with Node types only, no DOM library, and
`skipLibCheck: false`, and no Bun declaration file enters that program.
`test/client-parity-consumer-types.test.ts` repeats the check against the
packed tarball with the pinned `@types/node` 20 and 22 development aliases
(skipped when `sdk/typescript` dependencies are not installed) and asserts that
`Bun` is undeclared. `test/client-parity-cjs-bundle.test.ts` rejects top-level
`await` in any published file, re-bundles `dist/index.js` as CommonJS, loads it
in Bun and (when present) Node, and checks lazy embedded loading.
`test/tcp-parity-transport.test.ts` and `test/tcp-parity-late-broker.test.ts`
hold the native and portable transports to the same close semantics, and
`sdk/typescript/tests/canonical-queue.mjs` repeats the late-broker scenario in
Bun, Node, and Deno.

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

Native CI installs root dependencies from the frozen lockfile and builds the
ignored portable artifacts before running unit tests. SDK release preparation
also installs root build dependencies before compiling and packing the SDK,
because its builder consumes the canonical source tree and root TypeScript
toolchain.

CI requires canonical scenarios in Bun, Node 20/22, and Deno. The SDK sandbox
also runs those runtimes, shared contracts, conformance, and Workers against
the packaged outputs. These checks establish API coverage, shared behavior
implementation, and runtime evidence; they are not performance benchmarks.

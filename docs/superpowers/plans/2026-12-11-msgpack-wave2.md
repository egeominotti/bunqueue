# MessagePack & TCP Framing Wave 2 Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Eliminate the five remaining broker, client, worker, and SDK hot-path bottlenecks measured in the Wave 1 4,000 Hz profiling suite without altering any business logic or wire-v3 semantics.

**Architecture:** Five self-contained performance units executed in strict TDD: (1) zero-copy `FrameParser.forEachFrame` + `encodeFramedMessagePack` in TCP server/fanout, (2) flat iterative `rawScan.ts`, (3) zero-`DataView` `EncoderState`/`Slab` with 64 KiB initial slab and cached `utf8Write` across broker, workflow codec, and TS SDK, (4) 2-way collision-free `keyCache` + `latin1` (`>= 5`) + inline `fixstr` `readMap` in broker and TS SDK, and (5) zero-iterator `normalizeJobInput`.

**Tech Stack:** TypeScript ESM, Bun 1.4.5 (`bun test`, `bun check`, `bun fmt`), zero runtime dependencies.

**Spec:** `docs/superpowers/specs/2026-12-11-msgpack-wave2-design.md`

## Global Constraints

- Zero business-logic changes; 100% wire-v3 compatibility and identical validation/error messages.
- `src/` files `<= 300` lines; `sdk/typescript/src/` files `<= 250` lines.
- Zero `tsc --noEmit`, ESLint, Prettier, or Biome; validate only with `bun run typecheck` and `bun run format:check`.
- No OrbStack ever; Linux sandboxes run only on fresh disposable Debian 13 Proxmox KVM VMs (`qm destroy --purge` on exit).
- Never commit or push without explicit user authorization.

## Review Focus

1. **Multi-frame pipelined TCP chunks & mid-chunk abort/overflow:** Sending 5 pipelined commands in one socket `data` chunk where command #2 triggers rate-limit or malformed-frame error must still process valid siblings cleanly without corrupting `FrameParser` offsets or double-arming stall timers on an aborted socket.
2. **Owned `Uint8Array` invariance when `FrameParser.forEachFrame` passes `Buffer`:** Decoded `bin` fields inside a TCP `PUSH` or `PULL` frame must remain independent owned copies unaffected by mutating the socket `Buffer` afterwards.
3. **Exact nesting depth boundary (`127` accepted, `128` rejected, empty `[]`/`{}` at depth `128` accepted) in iterative `rawScan.ts`:** Right-leaning deep containers must not under-count depth via premature stack pops.
4. **Consecutive `encodeFramedMessagePack` calls retained in an array (as in `broadcastEvents`):** 1,000 consecutive framed encodes held simultaneously must remain non-overlapping and intact across slab boundaries (`64 KiB` -> `512 KiB` -> reset).
5. **Numeric edge values in `normalizeJobInput`:** `-0`, `0`, `NaN`, `±Infinity`, `' 2.5 '`, `MAX_JOB_DURATION_MS + 1`, `-MAX_JOB_DURATION_MS - 1`, and `MAX_JOB_ATTEMPTS + 1` must produce `Object.is`-identical results to the previous tuple-loop implementation, returning the exact original object reference when nothing changes.

---

### Task 1: Zero-Copy TCP Framing & Fanout Framed Encoding

**Files:**
- Modify: `src/infrastructure/server/protocol/frameParser.ts`
- Modify: `src/infrastructure/server/tcp.ts`
- Modify: `src/infrastructure/server/tcp/connections.ts`
- Modify: `src/infrastructure/server/tcp/jobStreamSubscriptions.ts`
- Test: `test/msgpack-zero-decode.test.ts`

**Interfaces:**
- Consumes: `encodeFramedMessagePack`, `decodeTcpCommand` from `src/shared/msgpack.ts`.
- Produces: `FrameParser.forEachFrame` zero-wrapper direct `Buffer` path; `tcp.ts` synchronous `forEachFrame` dispatch; framed fanout writes.

- [ ] **Step 1: Write failing tests in `test/msgpack-zero-decode.test.ts`**
  - Assert pipelined TCP chunk carrying `[PUSH(valid), invalid opcode, PUSH(bin), PUSHB(3 jobs)]` in one `socket.write` delivers all valid jobs with intact owned binary copies, returns one error for the bad frame, and keeps `FrameParser` clean.
  - Assert 1,000 consecutive `encodeFramedMessagePack` calls retained in an array produce 1,000 non-overlapping valid frames across slab growth/reset.
  - Assert `FrameParser.forEachFrame` with a `Buffer` chunk passes a zero-copy view without mutating or leaking across subsequent `clear()` / `append()`.
- [ ] **Step 2: Run targeted tests**
  - Run: `bun test test/msgpack-zero-decode.test.ts test/repro-client-prod-stability.test.ts test/audit-tcp-protocol.test.ts`
- [ ] **Step 3: Implement Task 1 changes**
  - `frameParser.ts`: avoid `Buffer -> new Uint8Array(chunk.buffer, ...)` in `forEachFrame`; use `Buffer.allocUnsafeSlow` in `append` when `HAS_BUFFER`; keep `addData` returning owned `Uint8Array` slices via `Uint8Array.prototype.slice.call`.
  - `tcp.ts`: switch `data()` handler to `frameParser.forEachFrame`, synchronously decoding/validating each frame and using single-promise fast path before lazy `Promise[]` for pipelined chunks; guard `registry.updateStallTimer(socket)` on `!socket.data.abortController.signal.aborted`; stay `<= 300` lines.
  - `tcp/connections.ts` & `tcp/jobStreamSubscriptions.ts`: switch all 4 `FrameParser.frame(encodeMessagePack(...))` calls to `encodeFramedMessagePack(...)`.
- [ ] **Step 4: Verify Task 1 tests pass**
  - Run: `bun test test/msgpack-zero-decode.test.ts test/repro-client-prod-stability.test.ts test/audit-tcp-protocol.test.ts test/source-architecture.test.ts`

---

### Task 2: Flat Iterative `rawScan.ts`

**Files:**
- Modify: `src/shared/msgpack/rawScan.ts`
- Test: `test/msgpack-zero-decode.test.ts`

**Interfaces:**
- Produces: `export const MAX_FAST_RAW_DATA_BYTES = 1_400_000` and `export function tryScanJsonSafeMsgpack(s: DecoderState, depth: number, maxEnd: number): boolean` with exact parity.

- [ ] **Step 1: Add edge-case tests in `test/msgpack-zero-decode.test.ts`**
  - Depth boundary: 127 nested arrays + scalar accepted as `RawMsgpackData`; 128 nested arrays + empty `[]` accepted; 128 nested arrays + scalar rejected (`nesting depth`); deep mixed map+array alternating nesting with UTF-8/emoji keys and `str8`/`str16`/`str32` keys and values; truncated mid-container and non-string map keys at depth 3.
- [ ] **Step 2: Rewrite `src/shared/msgpack/rawScan.ts` as flat iterative scanner**
  - Static `stackRem = new Int32Array(132)`, `stackIsMap = new Uint8Array(132)`, local `pos` register, inline 4-byte ASCII unrolled loops for `fixstr`/`str8` keys and values, `validateUtf8Span` fallback for non-ASCII, exact depth check `depth + sp - 1 >= MAX_MSGPACK_DEPTH` on non-empty containers, `<= 300` lines.
- [ ] **Step 3: Verify tests pass**
  - Run: `bun test test/msgpack-zero-decode.test.ts test/native-msgpack-codec.test.ts`

---

### Task 3: Zero-`DataView` Encoder + 64 KiB Slab + Cached `utf8Write` (Core, Workflow, TS SDK)

**Files:**
- Modify: `src/shared/msgpack/slab.ts`
- Modify: `src/shared/msgpack/encode.ts`
- Modify: `src/shared/msgpack/utf8.ts`
- Modify: `src/client/workflow/storeCodec.ts`
- Modify: `sdk/typescript/src/msgpack-slab.ts`
- Modify: `sdk/typescript/src/msgpack-encode.ts`
- Modify: `sdk/typescript/src/msgpack-utf8.ts`
- Test: `test/native-msgpack-codec.test.ts`, `sdk/typescript/tests/native-msgpack.test.ts`

**Interfaces:**
- Produces: `EncoderState` without `view: DataView`, `INITIAL_SLAB_BYTES = 64 * 1024`, exported `writeU32Be`, `writeF64Be`, `writeI64Be`, `writeU64Be` in `src/shared/msgpack/slab.ts`; matching zero-`DataView` `Slab` + `INITIAL_SLAB = 64 * 1024` in `sdk/typescript/src/msgpack-slab.ts`.

- [ ] **Step 1: Add 64 KiB slab boundary, `>65535`-key/length, BigInt, Date, and float64 boundary tests**
  - Add exact `64 KiB` slab-growth boundary tests (both `<32` and `32..64` multibyte strings + floats + dates + bigints) to `test/native-msgpack-codec.test.ts` and `sdk/typescript/tests/native-msgpack.test.ts`.
- [ ] **Step 2: Implement zero-`DataView` slab writers and 64 KiB slab**
  - Update `src/shared/msgpack/{slab,encode,utf8}.ts`, `src/client/workflow/storeCodec.ts`, and `sdk/typescript/src/msgpack-{slab,encode,utf8}.ts`.
  - Cache `Buffer.prototype.utf8Write` once at module load; add inline room checks before `ensureRoom`/`ensure`.
  - Keep every `src/` file `<= 300L` and every `sdk/typescript/src/` file `<= 250L`.
- [ ] **Step 3: Verify core, workflow, and TS SDK tests pass**
  - Run: `bun test test/native-msgpack-codec.test.ts test/msgpack-byte-views.test.ts test/workflow-codec.test.ts` and `(cd sdk/typescript && bun run test:property)`

---

### Task 4: 2-Way Collision-Free `keyCache` + `latin1` (`>= 5`) + Inline `fixstr` `readMap` (Core & TS SDK)

**Files:**
- Modify: `src/shared/msgpack/utf8.ts`
- Modify: `src/shared/msgpack/decode.ts`
- Modify: `sdk/typescript/src/msgpack-utf8.ts`
- Modify: `sdk/typescript/src/msgpack-decode.ts`
- Test: `test/native-msgpack-codec.test.ts`, `sdk/typescript/tests/native-msgpack.test.ts`

**Interfaces:**
- Produces: collision-free 2-way `decodeCachedFixstrKey` / `decodeCachedKey`, `latin1` `decodeShortAscii` for `len >= 5`, inline `fixstr` key path in `readMap`.

- [ ] **Step 1: Write failing tests in `test/native-msgpack-codec.test.ts` and `sdk/typescript/tests/native-msgpack.test.ts`**
  - Verify all previously colliding keys (`createdAt`, `budgetUsd`, `idx`, `taxRate`, `queue`, `audit`) + ASCII lengths `0..65` + non-ASCII multibyte strings of lengths `1..65` + lone surrogate keys (strict rejection vs non-strict pass-through without poisoning strict callers!) round-trip cleanly.
- [ ] **Step 2: Implement 2-way `keyCache`, `latin1` (`>= 5`), and inline `fixstr` `readMap`**
  - Update `src/shared/msgpack/{utf8,decode}.ts` and `sdk/typescript/src/msgpack-{utf8,decode}.ts`.
- [ ] **Step 3: Verify tests pass**
  - Run: `bun test test/native-msgpack-codec.test.ts test/msgpack-zero-decode.test.ts test/source-architecture.test.ts` and `(cd sdk/typescript && bun run check && bun run test:property)`

---

### Task 5: Zero-Iterator `normalizeJobInput`

**Files:**
- Modify: `src/domain/job/optionNormalize.ts`
- Test: `test/msgpack-zero-decode.test.ts` (or dedicated `test/option-normalize.test.ts`)

**Interfaces:**
- Produces: identical `normalizeJobInput(input: JobInput): JobInput` signature and exact behavior.

- [ ] **Step 1: Write comprehensive unit test `test/option-normalize.test.ts`**
  - Pin all 12 numeric fields, `backoff` (number, numeric string, object `{ delay, maxDelay }`), `dedup.ttl`, `repeat.every`, plus `-0`, `0`, `NaN`, `±Infinity`, fractional `maxAttempts`, `MAX_JOB_DURATION_MS ± 1`, `MAX_JOB_ATTEMPTS + 1`, and reference identity (`expect(normalizeJobInput(clean)).toBe(clean)`) when unchanged.
- [ ] **Step 2: Refactor `src/domain/job/optionNormalize.ts` to direct inline checks**
  - Eliminate `NUMERIC_FIELDS` array iteration and tuple destructuring; fast-path already-valid numbers while delegating edge values to `coerceNumericString`, `clampFinite`, and `attemptCount`.
- [ ] **Step 3: Verify tests pass**
  - Run: `bun test test/option-normalize.test.ts test/job-options-validation.test.ts`

---

### Task 6: 3-Way A/B Benchmark, Re-Profile, Docs, Harness & Full Gates

**Files:**
- Modify: `docs/features/tcp-protocol.md`, `docs/features/data-structures.md`, `docs/src/content/docs/changelog.md`, `sdk/typescript/CHANGELOG.md`, `feature_list.json`, `progress.md`

- [ ] **Step 1:** Run controlled 3-way benchmark (`bench-before.json` vs `bench-after.json` Wave 1 vs `bench-wave2.json`) and re-run isolated 4,000 Hz CPU + GC profiles to confirm hotspots collapsed.
- [ ] **Step 2:** Record `dep-completions-obliterate-compact` as a separate `not-started` work item in `feature_list.json`.
- [ ] **Step 3:** Update internal technical docs and `[Unreleased]` changelogs.
- [ ] **Step 4:** Run host checks (`bun run typecheck`, `bun run format:check`, `bun run check:client-parity`, `bun run test:model`, `sdk/typescript` E2E + property, `./init.sh`, `test/agent-harness-state.test.ts`).
- [ ] **Step 5:** Run full Linux gates (`test:sandbox`, `test:sandbox:sdk`, stock PG 19.0) on a fresh disposable Debian 13 Proxmox KVM VM (`qm destroy --purge` on exit; confirm `qm list` empty).
- [ ] **Step 6:** Run Pre-Commit Skeptic on the complete diff (after user approves commit, or inspect full working diff before reporting readiness).

# MessagePack Codec Hotpaths & Zero-Decode `job.data` Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Eliminate per-frame `DataView` allocations, extend inline ASCII encoding to 64 chars, remove redundant TCP response framing copies, and pass JSON-safe TCP `PUSH`/`PUSHB` `job.data` through RAM, SQLite, and `PULL`/`PULLB` without decode, `JSON.stringify`, or re-encode.

**Architecture:** Part A optimizes the low-level MessagePack slab/decoder primitives in `src/shared/msgpack/` and `sdk/typescript/src/` plus zero-copy framed TCP responses in `src/infrastructure/server/tcp/responses.ts`. Part B introduces `RawMsgpackData`, a streaming JSON-safe MessagePack validator (`rawScan.ts`), a `PUSH`/`PUSHB`-aware TCP command decoder (`tcpDecode.ts`), and lazy `_rawData` unboxing/pass-through on `CompactJob`, `encodeCompactJob`, and SQLite persistence.

**Tech Stack:** Bun 1.4.5, TypeScript ESM, `bun:sqlite`, zero runtime dependencies.

**Spec:** `docs/superpowers/specs/2026-12-11-msgpack-zero-decode-design.md`

## Global Constraints

- Zero runtime dependencies; zero `Bun.*` globals in `src/shared/msgpack/` or `sdk/typescript/src/`.
- All `src/` files `<= 300` lines; all `sdk/typescript/src/` files `<= 250` lines.
- Typecheck only with `bun check` (`bun run typecheck`); format only with `bun fmt`.
- Exact wire-v3 compatibility across Bun, Node, Deno, Workerd, Python, Go, and Rust SDKs.
- Zero business-logic changes: `BigInt`, `> 10 MB` serialized JSON, malformed UTF-8, depth `> 128`, legacy `name === undefined`, flow `parentId`, `updateJobData`, and in-place mutations behave identically.

## Review Focus

- `Uint8Array` (`bin`) payloads near 1.1 MB expand >10x under `JSON.stringify` (`{"0":0,...}`): `rawScan.ts` MUST reject `bin` from fast-path and rewind to normal decode + `JSON.stringify`.
- Non-string primitive map keys (e.g. `{ 1: "x" }`) normalize to string keys under decode->encode: `rawScan.ts` MUST require string map keys (`fixstr`/`str8`/`str16`/`str32`) and rewind otherwise.
- Batch `PUSHB` frames contain 100+ jobs in one buffer: raw slices MUST be copied via `Uint8Array.prototype.slice.call` (never `subarray`) so 1 surviving job cannot pin a whole batch frame.
- In-place mutation of `job.data` after a read (e.g. `(job.data as any).x = 1`): `CompactJob` `get data()` MUST clear `_rawData = undefined` upon lazy decode so SQLite and `PULL` never emit stale bytes.
- Duplicate keys or out-of-order `"cmd"` in TCP command maps: `tcpDecode.ts` MUST only capture raw `"data"` after `"cmd"` is known to be `"PUSH"`/`"PUSHB"`, safely falling back to standard decode otherwise, and preserve `__proto__` own-property safety.

---

### Task 0: Capture Clean BEFORE Baseline Benchmark on `be1ca7cf`

**Files:**
- Create (scratch): `<artifactDir>/scratch/bench-msgpack-ab.ts`

- [ ] **Step 1:** Run `<artifactDir>/scratch/bench-msgpack-ab.ts --label before --out <artifactDir>/scratch/bench-before.json` on unmodified `be1ca7cf` and verify exact-once checks pass across all suites.

---

### Task 1: Part A — Codec Micro-Hotpaths (Broker + `sdk/typescript` + Framed TCP Response)

**Files:**
- Modify: `src/shared/msgpack/slab.ts` (`writeString` inline ASCII `<= 64`)
- Modify: `src/shared/msgpack/ext.ts` (`decodeTimestampExtBytes` without `DataView`)
- Modify: `src/shared/msgpack/decode.ts` (static 8-byte scratch buffer, export internal reader helpers for `tcpDecode.ts`)
- Modify: `src/infrastructure/server/tcp/responses.ts` (`encodeFramedMessagePack`)
- Modify: `sdk/typescript/src/msgpack-slab.ts` (`writeStr` inline ASCII `<= 64`)
- Modify: `sdk/typescript/src/msgpack-decode.ts` (static 8-byte scratch buffer)
- Test: `test/native-msgpack-codec.test.ts` and `sdk/typescript/tests/native-msgpack.test.ts`

**Interfaces:**
- Produces in `src/shared/msgpack/decode.ts`:
  - `export interface DecoderState`
  - `export function createDecoderState(buffer: Uint8Array, strictUtf8: boolean): { state: DecoderState; release: () => void }`
  - `export function readMsgpackValue(s: DecoderState, depth: number): unknown`
  - `export function readMsgpackMapKey(s: DecoderState, depth: number): string`
  - `export function readMsgpackU16(s: DecoderState, label: string): number`
  - `export function readMsgpackU32(s: DecoderState, label: string): number`
  - `export function setSafeMapProperty(obj: Record<string, unknown>, key: string, val: unknown): void`

- [ ] **Step 1 (RED):** Add boundary tests in `test/native-msgpack-codec.test.ts` and `sdk/typescript/tests/native-msgpack.test.ts` covering:
  - 31/32/36 (UUIDv7)/64/65-char pure ASCII strings and 32..64-char strings containing multi-byte UTF-8 at start, middle, and end (`str8` `0xd9` exact byte headers).
  - Float32, Float64 (`NaN`, `±Infinity`, `-0`, timestamps), uint64/int64, and timestamp ext (`4/8/12` bytes) decoded from non-zero `byteOffset` subarrays and re-entrantly.
  - `serializeTcpResponse` / `tcpErrorResponse` exact 4-byte BE length-prefixed framing parity.
- [ ] **Step 2 (GREEN):** Implement Part A in `slab.ts`, `ext.ts`, `decode.ts`, `responses.ts`, `sdk/typescript/src/msgpack-slab.ts`, and `sdk/typescript/src/msgpack-decode.ts`.
- [ ] **Step 3 (VERIFY):** Run `bun test test/native-msgpack-codec.test.ts test/msgpack-byte-views.test.ts` and `bun --cwd sdk/typescript test tests/native-msgpack.test.ts` + line-count check (`<= 300` / `<= 250`).

---

### Task 2: Part B1 — `RawMsgpackData`, Streaming Validator (`rawScan.ts`), and `decodeTcpCommand` (`tcpDecode.ts`)

**Files:**
- Create: `src/shared/msgpack/rawData.ts`
- Create: `src/shared/msgpack/rawScan.ts`
- Create: `src/shared/msgpack/tcpDecode.ts`
- Modify: `src/shared/msgpack/index.ts` and `src/shared/msgpack.ts` (export `decodeTcpCommand`, `RawMsgpackData`, `unwrapRawMsgpackData`)
- Test: `test/msgpack-zero-decode.test.ts`

**Interfaces:**
- Consumes: `src/shared/msgpack/decode.ts` internal helpers, `src/shared/msgpack/utf8.ts` (`validateUtf8Span`), `src/shared/msgpack/slab.ts` (`MSGPACK_ENCODE`, `writeRaw`).
- Produces:
  - `RawMsgpackData` class (`bytes: Uint8Array`, `decode(): unknown`, `toJSON(): unknown`, `[MSGPACK_ENCODE]`)
  - `unwrapRawMsgpackData(value: unknown): unknown`
  - `MAX_FAST_RAW_DATA_BYTES = 1_400_000`
  - `tryScanJsonSafeMsgpack(s: DecoderState, depth: number, maxBytes: number): boolean`
  - `decodeTcpCommand<T = unknown>(buffer: Uint8Array): T`

- [ ] **Step 1 (RED):** Write `test/msgpack-zero-decode.test.ts` asserting:
  - `PUSH` and `PUSHB` capture `RawMsgpackData` with exact owned `bytes` (`bytes.buffer.byteLength === bytes.byteLength`, mutating source frame does not corrupt `bytes`).
  - `BigInt` (`0xcf`/`0xd3`/`0x42`), `Uint8Array` (`bin` `0xc4..0xc6`), `Date` (`ext 0xff`), `Set`/`RegExp`/`Error`/`TypedArray`, non-string map keys (`{ 1: "x" }`), and `> 1_400_000`-byte payloads fall back cleanly to decoded JS values (never wrapped in `RawMsgpackData`).
  - Malformed UTF-8, depth `> 128`, truncated frames, `0xc1`, disallowed ext, non-primitive map keys, and trailing bytes throw identically to `decodeMessagePack`.
  - Out-of-order `"data"` before `"cmd"` and `"__proto__"` keys behave identically to `decodeMessagePack`.
- [ ] **Step 2:** Run `bun test test/msgpack-zero-decode.test.ts` and verify RED failure.
- [ ] **Step 3 (GREEN):** Implement `rawData.ts`, `rawScan.ts`, `tcpDecode.ts`, and re-exports in `index.ts` / `msgpack.ts`.
- [ ] **Step 4 (VERIFY):** Run `bun test test/msgpack-zero-decode.test.ts` -> PASS.

---

### Task 3: Part B2 — Wire Zero-Decode Pass-Through into TCP, Validation, `CompactJob`, and SQLite

**Files:**
- Modify: `src/domain/job/mutations.ts` (`validateJobData` O(1) for `RawMsgpackData`)
- Modify: `src/domain/job/payload.ts` (`normalizeLegacyJobPayload` unwrap only when `name === undefined`)
- Modify: `src/application/operations/parentLinkInput.ts` (unwrap `input.data` when `parentId` set)
- Modify: `src/domain/job/compactJob.ts` (`_data`, `_rawData`, lazy `get data()` clearing `_rawData`, `set data()`, `rawJobDataBytes(job)`)
- Modify: `src/domain/types/job.ts` (re-export `rawJobDataBytes`)
- Modify: `src/domain/job/compactJobMsgpack.ts` (`_rawData` direct `writeRaw`)
- Modify: `src/infrastructure/persistence/batchInsert.ts` (`rawJobDataBytes(job) ?? pack(job.data)`)
- Modify: `src/infrastructure/persistence/sqlite/jobLifecycle.ts` (`rawJobDataBytes(job) ?? pack(job.data)`)
- Modify: `src/infrastructure/server/tcp.ts` (`decodeTcpCommand<Command>(frame)`)
- Test: `test/msgpack-zero-decode.test.ts` (end-to-end TCP, SQLite restart recovery, HTTP, Embedded, `updateJobData`, legacy `name`, `BigInt`, `> 10 MB` `Uint8Array` & string, in-place mutation, `cloneJob`, `materializeJob`, `FlowProducer`)

- [ ] **Step 1 (RED):** Add end-to-end integration tests to `test/msgpack-zero-decode.test.ts` proving:
  - `CompactJob` created with `RawMsgpackData` keeps `_rawData` through `cloneJob()`, `encodeCompactJob()` (byte-for-byte equal to `encodeMessagePack(job.toJSON())`), and SQLite persistence, and clears `_rawData` upon `job.data` read (in-place mutation safety) and `job.data = next` (`updateJobData`).
  - Live TCP `PUSH` & `PUSHB` -> SQLite WAL -> restart recovery -> `PULL` & `PULLB` roundtrips nested JSON, Unicode, `undefined`, `null`, arrays, and rejects `BigInt` (`'Job data must be JSON serializable'`), `> 10 MB` JSON string (`'Job data too large (max 10MB)'`), and `1.5 MB Uint8Array` (`'Job data too large (max 10MB)'`).
  - Legacy pre-v3 TCP `PUSH` without `cmd.name` (`{ name: 'legacy-job', x: 1 }`) extracts `job.name === 'legacy-job'` and `job.data === { x: 1 }`.
  - TCP `PUSH` -> HTTP `GET /jobs/:id`, `updateJobData`, and `FlowProducer` parent-child links work identically.
- [ ] **Step 2:** Run `bun test test/msgpack-zero-decode.test.ts` and verify RED failure on the new integration assertions.
- [ ] **Step 3 (GREEN):** Apply the edits across the 9 touchpoints above, keeping every file `<= 300` lines.
- [ ] **Step 4 (VERIFY):** Run targeted unit + TCP + SQLite tests (`msgpack-zero-decode`, `native-msgpack-codec`, `compact-job-memory-invariants`, `msgpack-byte-views`, `repro-client-tcp-nodelay-and-msgpack-validate`, `repro-cloud-command-jobs`, `repro-job-options-mcp`) + `bun run typecheck` + `bun run format:check`.

---

### Task 4: Run Controlled AFTER Benchmark & Compare Before vs After

- [ ] **Step 1:** Run `<artifactDir>/scratch/bench-msgpack-ab.ts --label after --out <artifactDir>/scratch/bench-after.json` (exact same script, fresh processes, 1 warm-up + 5 runs, exact-once verified).
- [ ] **Step 2:** Compute and inspect side-by-side Before vs After medians, deltas, and min/max ranges.

---

### Task 5: Update Internal `/docs`, Changelog `[Unreleased]`, and Run Full Mandatory Validation Gates

**Files:**
- Modify: `docs/features/data-structures.md`, `docs/features/client-transport.md`, `docs/architecture.md`, `docs/src/content/docs/changelog.md`
- Modify: `feature_list.json`, `progress.md`

- [ ] **Step 1:** Update `/docs` and `[Unreleased]` changelog (zero em/en dashes in public docs/changelog).
- [ ] **Step 2:** Run host checks: `bun run typecheck`, `bun run format:check`, `bun --cwd sdk/typescript run check`, `bun run check:client-parity`, `bun run test:model`, `./init.sh`, and `git diff --check`.
- [ ] **Step 3:** Run full Linux validation on a fresh disposable Debian 13 Proxmox KVM VM (`test:sandbox`, `test:sandbox:sdk`, stock PG 19.0; destroy+purge VM on exit, `qm list` empty).
- [ ] **Step 4:** Report the Before vs After benchmark table and gate results to the user and ask for explicit authorization before committing/pushing.

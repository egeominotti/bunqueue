# MessagePack Codec Hotpaths & Zero-Decode `job.data` Pass-Through Design

**Date:** 2026-12-11
**Base Commit:** `be1ca7cf` (`main`)
**Branch:** `perf-msgpack-zero-decode`
**Work Item:** `perf-msgpack-zero-decode`

## Intent & Why

After shipping bunqueue's zero-dependency native MessagePack codec in `v2.9.28`, profiling the TCP hot path revealed four avoidable CPU/allocation costs on every job lifecycle:

1. Every 36-character UUIDv7 (`job.id`, `token`, `reqId`, `customId`) misses the `< 32` inline ASCII fast-path in `writeString`/`writeStr` and falls through to `writeUtf8Bytes`.
2. Every decoded frame containing a float64 timestamp (`0xcb`, present on every job) allocates a new `DataView` object via `getView(s)`.
3. `serializeTcpResponse` calls `FrameParser.frame(encodeMessagePack(response))`, allocating and copying every outbound TCP frame instead of using `encodeFramedMessagePack`.
4. Every TCP `PUSH`/`PUSHB` job pays a 5x serialization tax: client `encode` -> server `decode` into JS object graph -> `validateJobData` running `JSON.stringify(data)` on every job -> SQLite `pack(job.data)` re-encode -> `PULL`/`PULLB` `encodeCompactJob` re-encode.

## Goals, Non-Goals & Anti-Goals

- **Goals:**
  - Eliminate per-job `decode` + `JSON.stringify` + SQLite re-`pack` + `PULL`/`PULLB` re-`encode` for standard TCP JSON-safe `job.data` payloads.
  - Eliminate per-frame `new DataView` allocations in both broker and `sdk/typescript` decoders, extend inline ASCII encoding to `<= 64` chars, and eliminate the redundant framing copy in `serializeTcpResponse`.
  - Reduce broker RAM and JSC GC marking load for queued TCP jobs by retaining a single flat owned `Uint8Array` instead of a decoded JS object graph until `job.data` is actually read.
  - Measure controlled Before (`be1ca7cf`) vs After A/B benchmarks across micro codec, TCP in-memory, TCP SQLite WAL, latency tails, and broker RAM.
- **Non-Goals:**
  - Wire protocol version changes, SQLite/PostgreSQL schema migrations, or public API changes.
  - Changes to business logic, scheduling, ordering, deduplication, retry, flow, or error semantics.
- **Anti-Goals:**
  - Accepting any payload `validateJobData` would reject (`BigInt`, `> 10 MB` JSON-serialized size, malformed UTF-8, depth `> 128`, disallowed extensions, non-primitive map keys).
  - Pinning whole batch TCP frames in memory via `subarray` views on queued jobs.
  - Stale raw bytes surviving after an in-place mutation of decoded `job.data` or `updateJobData()`.

## Constraints

- Zero runtime dependencies; zero `Bun.*` globals inside `src/shared/msgpack/` and `sdk/typescript/src/`.
- `src/` files `<= 300` lines; `sdk/typescript/src/` files `<= 250` lines.
- Type checking only via `bun check` (`bun run typecheck`); formatting only via `bun fmt`.
- Exact wire-v3 compatibility across Bun, Node 20+, Deno 2+, Cloudflare Workers, Python, Go, and Rust SDKs.
- All mandatory validation gates (`test:model`, Proxmox Debian 13 KVM `test:sandbox` and `test:sandbox:sdk`, PG 19.0) green before commit.

## Approaches Considered

1. **Approach 1 (Selected): `RawMsgpackData` + single-pass JSON-safe streaming scanner + lazy `CompactJob.data` getter/setter**
   - Captures owned `frame.slice(start, end)` bytes on TCP `PUSH`/`PUSHB` after a single-pass streaming scan verifies MessagePack validity, string-only map keys, JSON-safe opcodes only, and `rawLen <= 1_400_000` bytes (mathematically guaranteeing `JSON.stringify(data).length <= 8.4 MB < 10 MB` even under worst-case `6x` `\uXXXX` expansion).
   - Anything outside the fast path (`BigInt`, `bin`/`Uint8Array`, `ext != 0x00`, non-string map keys, `> 1.4 MB`, malformed frames, legacy `name === undefined`, flow `parentId`) rewinds and runs normal `decode` + `JSON.stringify` with 100% identical behavior and errors.
   - `CompactJob` unboxes `RawMsgpackData` into `_rawData: Uint8Array | undefined` + `_data: unknown` (`RAW_UNSET` sentinel). Reading `job.data` lazily decodes and immediately clears `_rawData = undefined` (preventing both double RAM and stale bytes after in-place mutation). Writing `job.data` clears `_rawData`.
   - `encodeCompactJob` and SQLite (`BatchInsertManager`, `SqliteJobLifecycle`) emit `_rawData` directly (`memcpy` / direct BLOB).
2. **Approach 2 (Rejected): Eager decode on `PUSH` + cache raw bytes on `CompactJob`**
   - Still pays server `decode`, `JSON.stringify`, and full JS object-graph heap/GC overhead on every queued job.
3. **Approach 3 (Rejected): Side-channel `WeakMap<Job, Uint8Array>`**
   - Adds per-job `WeakMap` hashing on push/insert/pull while still needing lazy `CompactJob.data` unboxing to avoid eager decode.

## Decisions Left to Implementation

- Exact helper decomposition under `src/shared/msgpack/` (`rawData.ts`, `rawScan.ts`, `tcpDecode.ts`) to stay well under the 300-line ceiling while reusing `decode.ts` primitives without duplication.
- Exact `sdk/typescript` mirror changes in `msgpack-slab.ts` and `msgpack-decode.ts` (`<= 250` lines).

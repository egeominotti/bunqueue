# MessagePack & TCP Framing Wave 2 Optimization Design

- **Date:** 2026-12-11
- **Branch:** `perf-msgpack-zero-decode`
- **Status:** Approved (Approach A selected by user)
- **Predecessor:** `docs/superpowers/specs/2026-12-11-msgpack-zero-decode-design.md` (Wave 1)

## Intent & Evidence

After Wave 1 delivered up to +58% TCP throughput and -51.4% broker RSS on 2 KB payloads, a 4-layer isolated profiling campaign (4,000 Hz CPU on isolated broker/client/worker/WAL processes, broker heap snapshot, 5-cycle leak-proof, and `BUN_JSC_logGC=1` pause traces under `artifacts/profiling-msgpack-w2/`) exposed five remaining hot-path bottlenecks:

1. **Broker TCP framing & GC churn:** `tcp.ts` calls `frameParser.addData(data)` (`source.slice` copying every frame, up to 11.6% self CPU on 100B full drain and **65.5% of broker GC allocation pressure** via 173 KB oversized `Uint8Array` copies) plus `Buffer -> Uint8Array -> Buffer` wrapper round-trips and 4 `FrameParser.frame(encodeMessagePack(...))` copies on event/job-stream fanout.
2. **Broker `rawScan.ts` recursion:** 55.7% total / ~33.5% self CPU on `broker-mem-push-2kb` due to recursive `scanMap`/`scanArray`/`scanStringKey` calls and heap `s.pos` loads/stores.
3. **Client/Broker/SDK encoder `DataView` + 8 KiB slab doubling:** `ensureRoom` takes 12.1% self CPU on `client-push-2kb` (8.5% on `s.view = new DataView(...)` alone; 8.9% on `client-push-100b`), plus uncached `Buffer.utf8Write` lookups in `writeString` (28.4% self).
4. **Worker/SDK decoder `fromCharCode` + `keyCache` collisions:** `fromCharCode` takes 10.4% self CPU (`Buffer.toString('latin1')` is 1.13x-1.82x faster for `len = 5..8`), and 1-way `keyCache` suffers 3 live hash collisions (`createdAt <-> budgetUsd`, `idx <-> taxRate`, `queue <-> audit`), burning 8.0%-9.2% self CPU on repeated allocations and RegExp checks.
5. **Broker `normalizeJobInput`:** 2.9%-3.0% self CPU on every push from iterating and destructuring `NUMERIC_FIELDS` tuples.

## Approaches Considered

- **Approach A (Selected):** Address all 5 profiled hotspots across broker framing/codec, SDK TypeScript codec, workflow `EncoderState` callers, and `optionNormalize.ts`. Record the unrelated `DependencyCompletionTracker.recentOrder` tombstone slack discovered during leak-proof as a separate `not-started` work item to keep scope clean.
- **Approach B (Rejected):** Codec and framing only, skipping `optionNormalize.ts`. Narrower diff, but leaves a trivial ~3% broker CPU win on the table across all push sizes.

## Constraints

- **Zero business-logic changes:** 100% wire-v3 compatibility, identical error messages, depth (`<= 128`), UTF-8/WTF-8 validation, `copyBuffers: true` owned plain `Uint8Array` binaries, and security limits (never pre-allocate `FrameParser` buffers from untrusted length headers; `clear()` releases parser buffer on drain so idle connections retain 0 buffer RAM).
- **Zero dependencies** and portable across Bun, Node 20+, Deno 2+, and Cloudflare Workers (`nodejs_compat`).
- **Source size limits:** every `src/` file `<= 300` lines; every `sdk/typescript/src/` file `<= 250` lines.
- **Tooling:** `bun check` and `bun fmt` only; zero em/en dashes in public docs/changelogs.

## Component Design

1. **Zero-copy TCP framing (`frameParser.ts`, `tcp.ts`, `tcp/connections.ts`, `tcp/jobStreamSubscriptions.ts`):**
   - `FrameParser.forEachFrame` operates directly on `chunk` (no `Buffer -> Uint8Array` materialization) and `append` uses `Buffer.allocUnsafeSlow` when `Buffer` is available (no zero-fill, direct `Buffer` into decoder). `addData` keeps owned `Uint8Array` slices for legacy callers.
   - `tcp.ts` decodes and validates synchronously inside `frameParser.forEachFrame`, dispatching commands via a zero-array single-frame fast path (`firstPromise` / lazy `extraPromises`).
   - `connections.ts` (3 sites) and `jobStreamSubscriptions.ts` (1 site) switch from `FrameParser.frame(encodeMessagePack(...))` to `encodeFramedMessagePack(...)`.
2. **Flat iterative `rawScan.ts`:**
   - Single `while (sp > 0)` loop with local `pos` register, static `Int32Array(132)` / `Uint8Array(132)` container stacks, map-key parity check `(rem & 1) === 0`, and inline ASCII loops for `fixstr`/`str8`. Exact depth (`MAX_MSGPACK_DEPTH = 128`) and empty-container parity with `decode.ts`.
3. **Zero-`DataView` encoder + 64 KiB initial slab (`slab.ts`, `encode.ts`, `utf8.ts`, `storeCodec.ts`, `sdk/typescript/src/msgpack-{slab,encode,utf8}.ts`):**
   - Remove `view: DataView` from `EncoderState` / `Slab`; export `writeU32Be`, `writeF64Be`, `writeI64Be`, `writeU64Be` (bit-shifts for 16/32-bit, `Buffer.writeDoubleBE`/`writeBigInt64BE`/`writeBigUInt64BE` with static 8-byte scratch fallback).
   - Raise `INITIAL_SLAB_BYTES` / `INITIAL_SLAB` to `64 * 1024`, inline room guards on hot writes, and cache `Buffer.prototype.utf8Write` once at module load.
4. **2-way collision-free `keyCache` + `latin1` (`>= 5`) + inline `fixstr` in `readMap` (`utf8.ts`, `decode.ts`, `sdk/typescript/src/msgpack-{utf8,decode}.ts`):**
   - 4-point multiplicative hash into 2048 x 2-way LRU sets (`slot0 = h & 4094`, `slot1 = slot0 | 1`). Determine cacheability from ASCII fast-path / `validateUtf8Span` return value with zero RegExp.
   - `decodeShortAscii` uses `String.fromCharCode` only for `len <= 4` and `Buffer.toString('latin1', pos, end)` for `5..64`.
   - Inline `fixstr` key path inside `readMap`.
5. **Zero-iterator `normalizeJobInput` (`optionNormalize.ts`):**
   - Replace `NUMERIC_FIELDS` tuple loop with direct inline checks and fast-path skips for already-valid numbers, preserving exact `Object.is`, `-0`, `NaN`, `±Infinity`, numeric string, clamp, and `attemptCount` semantics.

# Incremental Job Streaming (`job.stream()` / TCP / HTTP SSE) Design

**Date:** 2026-12-09
**Branch:** `feat-job-streaming-sse`
**Work Item:** `job-streaming-sse`

## Intent & Problem

Long-running AI, LLM, agent, and GPU inference jobs emit tokens, tool calls, reasoning traces, and intermediate artifacts over seconds or minutes. Abusing `updateProgress()` (numeric 0-100) or `addLog()` (unstructured strings without live push) forces teams to run a separate Redis Pub/Sub or custom WebSocket broker just to stream output to clients.

bunqueue adds first-class, bounded, lease-fenced incremental chunk streaming from active workers to consumers over Embedded, TCP, HTTP SSE, and multi-broker PostgreSQL HA with zero breaking changes.

## Approaches Considered

1. **Pub/Sub fire-and-forget only (no replay buffer):** Rejected. Any client attaching 50 ms after a worker starts, or reconnecting over flaky mobile/proxy HTTP SSE, permanently loses early tokens and misses terminal completion.
2. **Reuse `bunqueue_job_logs`:** Rejected. Logs are text-only strings with no monotonic `seq`, no typed SSE `event` channel, no live push subscription, and synchronous deletion on `removeOnComplete` which drops final chunks in multi-broker PG mode.
3. **Bounded per-job replay buffer + live push + PostgreSQL v27 `bunqueue_job_streams` + guaranteed pre-`done` final flush (Chosen):**
   - Zero overhead for non-streaming jobs (lazy allocation; zero SQLite DDL).
   - Hard RAM bounds (`1,024` chunks/job, `2 MiB`/job, `64 KiB`/chunk, `10,000` jobs LRU, `5 min` post-terminal TTL).
   - Strictly monotonic 1-based per-job `seq` (survives retries without resetting), lease-token fencing against zombie workers, capture-before-replay subscriber attach with `seq`-dedup, and guaranteed pre-`done` final PG flush so cross-broker Broker A -> Broker B streams never lose the final chunk before `ACK`.

## Wire Protocol & Public API

### Domain Limits & Validation
- `event`: optional, default `'chunk'`. `1..64` chars, no `\r`, `\n`, `\0`, cannot be reserved `'done'`.
- `data`: any JSON/MessagePack-serializable value (not `undefined`), serialized UTF-8 byte length `<= 65,536` bytes.
- `token`: optional non-empty string (`<= 256` chars). When provided, MUST match the job's current active lease token and unexpired lease; when omitted on a locked job with an expired lease, rejected as stale.
- `afterSeq`: optional non-negative safe integer (default `0`).
- `limit`: optional positive safe integer (`1..1,024`).

### TCP Commands & Unsolicited Frames
- `StreamChunk`: `{ cmd: 'StreamChunk', id, data, event?, token? }` -> `{ ok: true, data: { seq, event, timestamp } }`
- `GetJobStream`: `{ cmd: 'GetJobStream', id, afterSeq?, limit? }` -> `{ ok: true, data: { chunks, closed, state?, result?, error?, truncated } }`
- `SubscribeJobStream`: `{ cmd: 'SubscribeJobStream', id, afterSeq? }` -> `{ ok: true, data: { subscribed: true, id, closed, state?, truncated } }`, followed by unsolicited `{ type: 'stream', jobId, chunk }` frames and terminal `{ type: 'streamEnd', jobId, state, result?, error?, truncated? }`.
- `UnsubscribeJobStream`: `{ cmd: 'UnsubscribeJobStream', id? }` -> `{ ok: true }`.

### HTTP Routes
- `POST /jobs/:id/stream`: JSON `{ data, event?, token? }` -> `200 { ok: true, data: { seq, event, timestamp } }`.
- `GET /jobs/:id/stream`:
  - Default SSE (`text/event-stream`, `Cache-Control: no-cache, no-transform`, `X-Accel-Buffering: no`), supports `?afterSeq=<n>` and `Last-Event-ID` header. Emits `id: <seq>\nevent: <chunk.event>\ndata: <json>\n\n`, `:heartbeat\n\n`, and closes with `event: done\ndata: <json>\n\n`.
  - `?mode=json`: returns `{ ok: true, data: JobStreamResult }`.
  - CORS `Access-Control-Allow-Headers` includes `Last-Event-ID`.

### PostgreSQL HA Schema v27
- Table `bunqueue_job_streams (namespace, job_id, seq, event, payload, created_at, PRIMARY KEY (namespace, job_id, seq))` + index `bunqueue_job_streams_created_idx (namespace, created_at)`.
- `NOTIFY bunqueue_job_streams` carries a `<256B` wakeup hint `{ namespace, jobId, seq }` (never hits PG's 8000B NOTIFY ceiling even for 64 KiB chunks).
- `PostgresJobStreamHub` listens lazily only while active subscribers exist (plus 250ms fallback poll) and executes a final PG read before emitting `done` on terminal events.
- Rows are NOT deleted synchronously on `complete`/`fail` (preserving cross-broker final flush and post-completion replay within TTL), deleted on explicit `remove`/`cancel`/`obliterate`/`purgeDlq`/`clean`, and swept past 5-minute TTL during maintenance.

### Client & Official SDKs
- Bun/Node: `job.stream(data, { event? })` (Worker, SandboxedWorker, Bunqueue), `queue.getJobStream(id, { afterSeq?, limit? })`, `queue.streamJob(id, { afterSeq?, signal? })`.
- TypeScript, Python, Go, Rust SDKs: full worker `stream()` + queue `getJobStream()` / `streamJob()` parity + Conformance `C22` on SQLite and PostgreSQL 19.0.

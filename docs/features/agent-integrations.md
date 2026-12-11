# Optional Agent Integrations

> **Category:** Integration · **Source:** `src/agents/*.ts`

## Purpose & Packaging

`bunqueue/agents` is an optional, Bun-only integration boundary in `src/agents/`. It has zero provider-SDK, queue-manager, workflow-engine, or transport imports; its dedicated SQLite journal stores session checkpoints, redacted progress events, and external effect outcomes independently of broker persistence. It never starts workers or alters queue scheduling / workflow compensation.

- **Package export:** `./agents` resolves to `dist/agents/index.js` (+ `dist/agents/index.d.ts`) under Bun and hits the shared Bun-only runtime guard under Node. Included in the versioned API reference (`src/agents/index.ts`, including `EffectRecord`).
- **Consumer verification:** `test/package-consumer-smoke.test.ts` unpacks the real tarball with zero extra dependencies, verifies `AgentJournal`, `consumeAgentTurn`, `runAgentEffect`, `mapClaudeMessages`, strict TypeScript types (`AgentRunIdentity`, `AgentTurnOptions`), and the native Node runtime guard.

## Public Interface

`AgentJournal(path, options?)` requires a dedicated file path (refuses `:memory:`, foreign files, and unsupported schema versions). `close()` is idempotent. All identities (`executionId`, `stepId`, `sessionId`, `callId`) must be non-empty strings of at most 4,096 UTF-8 bytes.

| Operation | Contract |
| --- | --- |
| `checkpointSession(executionId, stepId, sessionId)` | Durable `(executionId, stepId)` upsert |
| `getSession(executionId, stepId)` | Stored session ID or `null`; caller wires provider resume |
| `append(executionId, stepId, event)` | Commits normalized progress/session event; returns monotonic global cursor |
| `replay(executionId, { after?, limit? })` | Consistent snapshot of events, `nextCursor`, and per-run retention gap |
| `consumeAgentTurn(source, options?)` | Consumes normalized async events; returns parsed output/session only on terminal success |
| `mapClaudeMessages(messages)` | Structural Claude init/result adapter excluding raw provider payloads |
| `runAgentEffect({ journal, executionId, stepId, callId, invoke, reconcile? })` | Atomically claims pending work, replays completed results, refuses uncertain re-invocation |
| `agentEffectKey({ executionId, stepId }, callId)` | `bq-agent-` + hex SHA-256 of JSON `[executionId, stepId, callId]` |

### Turn Consumption & Provider Adapters

- `consumeAgentTurn` accepts a structural `{ parse(value): T }` schema. When journaling, explicit run/step identity is required and session events commit before advancing the iterator.
- `failure`, `cancelled`, and `needs_input` are terminal failures (`needs_input` is not automatically a workflow gate). Exhaustion or transport errors throw `AgentTurnError('interrupted')`; schema errors throw `invalid_output` and record failure.
- `mapClaudeMessages` prefers explicit `structured_output` (preserving `null`, `false`, `0`, `""`) and falls back to result text only when `structured_output` is absent or `undefined`.
- **Best-effort failure recording:** after any terminal failure, a secondary byte-cap, closed-journal, or write error never replaces the original `AgentTurnError` classification/cause — it is attached as `recordingError`. Successful turns still require durable recording.
- **Cancellation:** an `AbortSignal` races a blocked iterator and throws typed cancellation; `iterator.return()` is not awaited (it may block behind a read). Callers supply provider-cancel callbacks; remote effects already in flight may remain uncertain.

## SQLite Ownership & Durability

`src/agents/journal-database.ts` creates new files exclusively with mode `0600` and commits the schema, application ID `0x4251414a`, and `user_version = 1` into the main file before enabling WAL.

- **Fail-closed preflight:** inspects main header and committed page-1 WAL frames at the filesystem layer (honoring the latest committed metadata, ignoring uncommitted/superseded frames). Foreign or unsupported-version files are rejected without opening, recovering, or creating WAL/SHM files. Schema columns and pragmas are re-verified after opening.
- **Pragmas & statements:** preserves `PRAGMA synchronous = FULL` and `busy_timeout = 5000` in WAL mode, with `cache_size = -16000`, `temp_store = MEMORY`, and `mmap_size = 67108864`. `AgentJournal` caches its 12 prepared statements and pre-bound `append`/`replay` transactions at construction and finalizes all statements in `close()`.
- **Boundary:** this is an ownership/version guard, not corruption recovery or a hostile-filesystem security boundary. Competing initializers seeing a reserved incomplete file must retry; v1 fails closed on unknown versions.

## Effects & Reconciliation

- SQLite uniqueness and token compare-and-set (CAS) operate across independent connections. `invoke` starts only after durable pending insertion; no transaction spans an `await`. Completed records replay without calling `invoke`.
- Any `invoke`, serialization, or completion failure leaves the effect `pending` and throws `AgentEffectUncertainError` carrying the deterministic key and original `cause`.
- **Reconciliation contract:** `reconcile` must return a plain object with exact shape `{ status: 'not_applied' }`, `{ status: 'unknown' }`, or `{ status: 'completed', result }` (own `result` property required; explicit `undefined` allowed). Malformed objects, extra keys, getters, or thrown errors leave `pending` intact and throw `AgentEffectUncertainError`. Only exact `not_applied` (proven after the prior call stopped) authorizes re-invocation after winning a token CAS. External providers must enforce idempotency themselves.
- **Result validation:** results must be plain JSON-compatible values (or top-level `undefined`) within `maxEventBytes`. `NaN`, infinities, cycles, class instances, accessors, non-JSON/symbol properties, and sparse/extended arrays are rejected (arrays must have `Array.prototype` and exact canonical own keys `0..length-1`, checked via own keys). Failed agent steps are not auto-compensated by the workflow engine.

## Retention & Provider Rules

- **Limits:** `maxEventsPerRun = 1000` (range `1–100000`), `maxEventBytes = 16384` (range `1–1048576`), `replay` default `limit = 100` (max `1000`, non-negative safe-integer `after`).
- **Consistent snapshots:** event insertion, session checkpoint, and eviction share one `IMMEDIATE` transaction; `replay` reads events and `droppedThrough` in one snapshot transaction. Global cursor gaps from other runs do not indicate loss; per-run evictions advance `droppedThrough` and return explicit gap metadata to lagging readers.
- **Redaction & scope:** progress uses an allowlist excluding raw prompts, tool arguments/results, and successful outputs (callers must still redact custom progress strings). Event caps do not bound total runs, session rows, or effect rows; v1 has no automatic session/effect cleanup API.
- **Provider wrappers:** Claude wrappers pass `abortController`, close the query, wire `resume`, and persist transcripts/working directories externally. OpenAI/Mastra wrappers forward `ctx.signal`, reject approval interruptions, construct tools/effect arrays per handler, disable default tool-error-to-text conversion (`errorFunction: null`), and preserve/rethrow the first effect error so LLM text cannot mask a pending effect. All wrappers leave model selection to caller/CLI configuration.

## Verification

- `test/agent-journal.test.ts` (SQLite reopen, isolation, WAL preflight refusal, CAS/reconciliation races, retention) and `test/agent-turn.test.ts` (checkpoints, outcomes, abort, parsing).
- Guide and offline OpenAI/Mastra SDK tests run with scripted models and zero credentials.
- Related: [MCP Task Evaluation](./mcp-evaluation.md) · [Workflow Engine](./workflow-engine.md) · [Public bunqueue Skill](../../skills/bunqueue/SKILL.md)

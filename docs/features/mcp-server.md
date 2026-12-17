# Native MCP Server

> **Category:** Integration · **Source:** `src/mcp/{index,server,serverFactory,adapter,agentProfile,doctor,toolResults,resultSchemas,transportConfig,httpSecurity,httpSessions,httpTransport,httpHandler,prompts,promptHelpers,resources,toolSetup,toolPolicy,toolsets,confirmGuard,confirmImpact,decisionModel}.ts`, `src/mcp/{backend,tools,types,workflow}/`

## Purpose & Scope

The `bunqueue-mcp` binary exposes bunqueue to AI agents via `@modelcontextprotocol/sdk` (optional peer dependency; dynamically imported so queue-only users never install it). Registers **79 tools** by default (plus 3 optional workflow-engine tools), 5 read-only resources, 2 scoped resource templates, and 3 prompt templates.

- **Backends (`BUNQUEUE_MODE`):** `embedded` (default, in-process shared `QueueManager`) or `tcp` (`TcpConnectionPool` to a remote broker).
- **Transports (`BUNQUEUE_MCP_TRANSPORT`):** `stdio` (default, single client) or `http` (opt-in Streamable HTTP on `Bun.serve`, one `McpServer` per session sharing a singleton `AjvJsonSchemaValidator` and module-hoisted Zod v4 schemas). TLS is not built into the MCP HTTP port; terminate TLS at a reverse proxy.
- **Opt-in agent controls:** dynamic toolset disclosure (`BUNQUEUE_MCP_TOOLSETS`), destructive confirmation (`BUNQUEUE_MCP_CONFIRM`), agent preset (`BUNQUEUE_MCP_PROFILE=agent`), SystemOne decision model (`BUNQUEUE_MCP_DECISION_*`), and workflow store inspection/signaling (`BUNQUEUE_MCP_WORKFLOW_*`). See [MCP Evaluation](./mcp-evaluation.md).

## Tool Surface (79 Tools + 3 Optional Workflows)

All tools are prefixed `bunqueue_`, validated by Zod before hitting either backend, wrapped with `withErrorHandler` (recording into the 200-entry `mcpTracker` ring buffer and returning `{ isError: true }` on errors), and emit both legacy text and `structuredContent: { outcome, data, error?, suggestedAction? }`.

| Toolset (count) | Tools |
| --- | --- |
| `jobs` (13) | `add_job`, `add_jobs_bulk`, `get_job`, `get_job_state`, `get_job_result`, `get_job_by_custom_id`, `wait_for_job`, `observe_job`, `get_progress`, `update_progress`, `get_job_logs`, `add_job_log`, `clear_job_logs` |
| `job-control` (7) | `cancel_job`, `discard_job`, `promote_job`, `update_job_data`, `change_job_priority`, `move_to_delayed`, `change_delay` |
| `processing` (8) | `pull_job`, `pull_job_batch`, `ack_job`, `ack_job_batch`, `fail_job`, `job_heartbeat`, `job_heartbeat_batch`, `extend_lock` |
| `queues` (12) | `list_queues`, `count_jobs`, `get_jobs`, `list_jobs_page`, `get_job_counts`, `get_counts_per_priority`, `is_paused`, `pause_queue`, `resume_queue`, `drain_queue`, `clean_queue`, `obliterate_queue` |
| `dlq` (5) | `get_dlq`, `get_dlq_stats`, `retry_dlq`, `purge_dlq`, `retry_completed` |
| `cron` (4) | `add_cron`, `list_crons`, `get_cron`, `delete_cron` |
| `limits` (5) | `set_rate_limit`, `clear_rate_limit`, `set_concurrency`, `clear_concurrency`, `get_queue_limits` |
| `flows` (5) | `add_flow`, `add_flow_chain`, `add_flow_bulk_then`, `get_flow`, `get_children_values` |
| `workers` (7) | `register_worker`, `unregister_worker`, `worker_heartbeat`, `list_workers`, `register_handler`, `unregister_handler`, `list_handlers` |
| `webhooks` (4) | `add_webhook`, `remove_webhook`, `list_webhooks`, `set_webhook_enabled` |
| `monitoring` (9) | `get_stats`, `get_queue_stats`, `get_per_queue_stats`, `get_memory_stats`, `get_storage_status`, `get_prometheus_metrics`, `diagnose_queue`, `get_capabilities`, `compact_memory` |
| `workflows` (3, opt-in) | `list_workflow_executions`, `get_workflow_execution`, `signal_workflow` (SQLite or PG workflow store; `signal_workflow` requires TCP backend + standalone workflow DB) |

### Key Tool & Backend Contracts

- **Jobs & processing:** `add_job`/`add_jobs_bulk` enforce `10 MiB` JSON char cap and `validateJobOptions` in both backends (`groupId` omitted). `pull_job`/`pull_job_batch` require `owner` when `lockTtl` is given; `ack_job`/`ack_job_batch`/`fail_job` preserve broker `already-finalized` / `ignoredIndices` outcomes (`outcome: "not_applied"`) and validate replies via `src/client/worker/ackOutcome.ts`. `wait_for_job` (`100..30_000` ms) checks `removedResults` / PG completions and errors on unknown IDs.
- **Bounded observation:** `diagnose_queue` surfaces counts, limits, blockers, and <= 5 safe samples without payloads; `observe_job` polls up to `30_000` ms with bounded result projection; `list_jobs_page` caps serialized page data at `64 KiB` (`4 KiB`/value, 256-char strings, depth 6, omitting payloads unless `includeData: true`).
- **DLQ, queues & crons:** `get_dlq` (`limit` 1..100, default 20) returns `{ entries, hasMore }` with each job nested inside its entry (`attempts` capped at 10, error at 1,000 chars); blank retry `jobId` is rejected. `count_jobs` sums all `getJobCounts` buckets (paused-aware via `pausedView`); `clean_queue` without `state` cleans `completed` then `failed` (never `waiting`). `SerializedCron` normalizes inactive `schedule`/`repeatEvery` to `undefined` and out-of-range timestamps to `null` (policy flags/jobOptions are applied but not echoed by broker replies).
- **Flows & handlers:** flow tools accept strict `opts` (rejecting `deduplication`, `tags`, `durable`) and instantiate TCP `FlowProducer` with `embedded: false`. `HttpHandlerRegistry` runs one `Worker` (`concurrency: 1`, max `64` distinct queues) per queue (remote TCP in TCP mode, never opening embedded SQLite), delivering through shared IP-pinned `pinnedSsrfRequest` (`src/shared/ssrfFetch.ts`) with `http:`/`https:` scheme enforcement (blocking `file://` unconditionally), SSRF URL/DNS/IP validation enabled by default (`BUNQUEUE_MCP_ALLOW_PRIVATE_URLS=true` opt-out), redirect refusal, CRLF/header-count (`<= 32`)/value-length (`<= 4 KiB`) validation, `1 MiB` response body cap, `timeoutMs` (`1_000..120_000`, default `30_000`), and credential/header redaction in `bunqueue_list_handlers` and registration responses. `bunqueue_get_jobs` caps page span `end - start <= 1000`.
- **TCP reply classification (`backend/tcp/base.ts`):** pool uses `MCP_TCP_COMMAND_TIMEOUT_MS = 45_000`. `send` throws `BrokerError` on `{ ok: false }`; `sendFlag` maps only known negative-outcome replies (`not found`, `cannot be cancelled`, `not active`, `not delayed`, `not in queue`, `invalid token`, `cannot move job from state`) to `false` while throwing auth/runtime/validation errors; `sendLookup` maps only `not found` to `null`. `get_storage_status` redacts non-disk diagnostics via `clientStorageStatus`.
- **Resources & prompts:** 5 static resources (`bunqueue://{stats,queues,crons,workers,webhooks}`, <= 50 rows with `truncated`/`total`/`shown`), 2 URI templates (`bunqueue://queue/{queue}`, `bunqueue://queue/{queue}/jobs/{state}/{offset}/{limit}`), and 3 prompts (`bunqueue_health_report`, `bunqueue_debug_queue`, `bunqueue_incident_response`, capped at 50 rows / 64 KiB, omitting payloads and raw DLQ errors).

## Streamable HTTP Transport

`BUNQUEUE_MCP_TRANSPORT=http` serves POST (JSON-RPC -> SSE), GET (standalone SSE), and DELETE (close session) on one exact path. Request pipeline:
1. **Host / Origin guard (`403`):** validates `Host` (cached up to 64 valid hosts) against loopback/bound host/`BUNQUEUE_MCP_HTTP_ALLOWED_HOSTS` and `Origin` (when present) against accepted hosts/`ALLOWED_ORIGINS` (DNS-rebinding protection).
2. **Path (`404`), Auth (`401`):** constant-time SHA-256 comparison of `Authorization: Bearer <token>`; non-loopback binds refuse to start without `BUNQUEUE_MCP_HTTP_TOKEN`.
3. **Method (`405`):** GET, POST, DELETE only (no CORS headers). Bodies > `4 MiB` return `413`. Disables Bun idle timeout (`server.timeout(req, 0)`) only after session lookup or `initialize` body validation completes so slowloris POSTs remain subject to server timeouts.
4. **Sessions (`HttpSessionRegistry`):** POST `initialize` opens a session (`Mcp-Session-Id` UUID, capped at `maxSessions`, `503` + `Retry-After: 1` when full); sweeps non-busy idle sessions past TTL. Graceful shutdown closes sessions and stops `Bun.serve` (5 s grace).

## Opt-In Agent Features

- **Structured results (`toolResults.ts`, `resultSchemas.ts`):** wraps all tools with `outcome` (`success` | `not_applied` | `confirmation_required` | `error`), typed error codes, `retryable: true` (unavailable reads only), and `outcomeUncertain: true` (ambiguous write decode/transport failures requiring reconciliation).
- **Agent preset (`BUNQUEUE_MCP_PROFILE=agent`):** defaults `BUNQUEUE_MCP_TOOLSETS=dynamic` and `BUNQUEUE_MCP_CONFIRM=destructive` when unset (explicit env vars win).
- **Doctor (`bunqueue-mcp --doctor [--json]`):** validates configuration and read-only TCP `Stats` (or filesystem readiness in embedded mode without opening SQLite/creating WAL sidecars), redacting paths, tokens, and secrets.
- **Tool policy (`toolPolicy.ts`):** `assertPolicyCoverage()` fails startup if any registered primary tool lacks a policy (`toolset`, `readOnly`, `destructive`, `idempotent`, `openWorld`, optional `confirm` target, `optional`).
- **Toolsets (`BUNQUEUE_MCP_TOOLSETS`):** `all`, comma list (`queues,dlq`), or `dynamic[,preload...]`. `dynamic` exposes `bunqueue_enable_toolsets` + `bunqueue_call_tool` (plus `bunqueue_find_tools` with a decision model), cutting initial catalog bytes from 144,912 to 5,264. Per-session dynamic state is isolated over HTTP.
- **Confirmation (`BUNQUEUE_MCP_CONFIRM=destructive`):** guards 10 tools (`obliterate_queue`, `drain_queue`, `clean_queue`, `purge_dlq`, `cancel_job`, `clear_job_logs`, `delete_cron`, `remove_webhook`, bulk `retry_completed`, `signal_workflow`). Builds an impact preview (`describeImpact`), uses MCP `elicitation` with `relatedRequestId` when supported, else requires matching `confirm` target (plus `userRequest` scored >= `BUNQUEUE_MCP_DECISION_THRESHOLD` by a configured SystemOne decision model — fail-closed). Refusals bypass `mcpTracker`.
- **Decision models (`decisionModel.ts`):** supports `typesafe` (`jev-latest`), `cloudflare` (`clef-flash`), or generic `systemone` endpoints; 10 s timeout, 1 retry on transient network/429/5xx errors; never sees job payloads outside `signal_workflow`'s 500-char preview.
- **Workflow tools (`workflow/`):** `WorkflowDb` (SQLite, opens existing file without create, `busy_timeout = 5000`, `close(true)` per call) or `PostgresWorkflowDb` (single-connection `Bun.SQL`, verifies `bunqueue_workflow_executions` without DDL). `signal_workflow` checks awaited event, records via `SignalCoordinator.record`, enqueues `wf:step` (`removeOnComplete: true`), and calls `restoreSignalWait` on enqueue failure; disabled if MCP is embedded or shares the SQLite `jobs` DB.

## Configuration

| Env var | Default | Rule / Effect |
| --- | --- | --- |
| `BUNQUEUE_MODE` | `embedded` | `tcp` or `embedded` (`--doctor` rejects other values) |
| `BUNQUEUE_HOST` / `BUNQUEUE_PORT` / `BUNQUEUE_TOKEN` | `localhost` / `6789` / unset | TCP broker connection (`BUNQUEUE_PORT`: strict int `1..65535`) |
| `BUNQUEUE_POOL_SIZE` | `2` | `1..65535` (low/non-whole warns -> `2`; `>65535`/Inf aborts) |
| `BUNQUEUE_DATA_PATH` (+ aliases) | unset (in-memory) | Embedded SQLite path (ignored in TCP mode) |
| `BUNQUEUE_MCP_TRANSPORT` | `stdio` | `stdio` or `http` |
| `BUNQUEUE_MCP_HTTP_{HOST,PORT,PATH}` | `127.0.0.1` / `6791` / `/mcp` | Non-loopback host requires `BUNQUEUE_MCP_HTTP_TOKEN` |
| `BUNQUEUE_MCP_HTTP_TOKEN` | unset | Comma-separated bearer tokens (no whitespace/control chars) |
| `BUNQUEUE_MCP_HTTP_{MAX_SESSIONS,SESSION_TTL_MS}` | `100` / `1800000` | Session cap (`503` above) & idle TTL |
| `BUNQUEUE_MCP_HTTP_ALLOWED_{HOSTS,ORIGINS}` | unset | Extra Host/Origin allowlists |
| `BUNQUEUE_MCP_ALLOW_PRIVATE_URLS` | `false` | Opt-out permitting localhost/private URLs in MCP HTTP handlers |
| `BUNQUEUE_MCP_{PROFILE,TOOLSETS,CONFIRM}` | unset | `agent` / `all\|list\|dynamic` / `destructive\|off` |
| `BUNQUEUE_MCP_DECISION_{PROVIDER,MODEL,API_KEY,ACCOUNT_ID,URL,TIMEOUT_MS,THRESHOLD}` | unset / `10000` / `0.8` | SystemOne decision-model settings |
| `BUNQUEUE_MCP_WORKFLOW_{DB,POSTGRES_URL,POSTGRES_NAMESPACE,QUEUE}` | unset / `default` / `__wf:steps` | Workflow store (`DB` and `POSTGRES_URL` mutually exclusive) |
| `BUNQUEUE_CLOUD_URL` | unset | Enables `CloudAgent` MCP telemetry in embedded mode (validated pre-bind) |

## Related Docs

- [MCP Evaluation](./mcp-evaluation.md) · [Core Queue Engine](./core-queue-engine.md) · [TCP Server Handlers](./tcp-server-handlers.md)
- [Workflow Engine](./workflow-engine.md) · [Cloud Integration](./cloud-integration.md) · [Data Model](../data-model.md)

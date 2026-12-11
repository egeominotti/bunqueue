# MCP Task Evaluation

> **Category:** Integration · **Source:** `scripts/mcp-eval/*.ts`, `scripts/test-mcp-all.ts`

## Offline Task & Catalog Evaluation (`scripts/mcp-eval/`)

Runs five deterministic functional tasks in fresh embedded and TCP fixtures (unique temporary SQLite dir, dynamic TCP port, real production MCP server factory + MCP SDK client over linked in-memory transports, zero LLM/provider credentials). Checks tool semantics and backend parity rather than stdio/HTTP session transports.

| Module | Responsibility |
| --- | --- |
| `task-types.ts` | Driver, context, output, check/result, mode, and call-record types |
| `task-harness.ts` | Real client/server/backend wiring, UTF-8 byte counting, target trace, cleanup |
| `task-scenarios.ts` | Fixture setup and independent post-run backend assertions |
| `offline-driver.ts` | Scripted reference driver using public MCP tools only |
| `task-eval.ts` | Sequential execution, error/cleanup capture, aggregation, CLI exit status |
| `catalog-measurement.ts` | Full `tools/list` and disclosure payload serialization measurements |

### Contracts & Measurements

- **Five tasks:** retained `null` result completion/accounting; permanent failure vs unknown ID; exact 5-ID traversal over 2-row pages + oversized limit refusal; pause/delay/concurrency diagnosis with accurate blockers; confirmation preview leaving all jobs intact.
- **Independent verification:** backend state is queried directly after each task regardless of driver claims. Dynamic fallback calls trace their actual target. Thrown exceptions (including empty `Error` messages or `""`) fail the task even if state checks pass; any failure or empty run exits `1`.
- **Harness boundaries:** `TaskDriver.run(TaskContext)` receives no backend handle and is not an LLM generalization benchmark. Execution is sequential and requires no pre-existing shared embedded singleton.
- **Serialization metrics:** counts compact UTF-8 JSON bytes of `tools/list` and `tools/call` (structured + text); `approxTokens = ceil(bytes / 4)`. Tool-call count excludes `listTools`. Catalog baseline: **79 default primary tools** (+2 optional workflow inspection + 1 TCP signal; dynamic discovery adds 2 + `find_tools` with a configured decision model).

```bash
bun scripts/mcp-eval/task-eval.ts
bun scripts/mcp-eval/catalog-measurement.ts
```

See [scripts/mcp-eval/README.md](../../scripts/mcp-eval/README.md) and [RESULTS.md](../../scripts/mcp-eval/RESULTS.md); unit coverage in `test/mcp-task-eval.test.ts` and `test/mcp-catalog-measurement.test.ts`.

## Standalone MCP Regression Runner (`scripts/test-mcp-all.ts`)

Runs all maintained MCP Bun tests under `test/` (embedded/TCP contracts, transports, confirmations, state/counter checks), forwarding optional `bun test` flags (e.g. `-t <pattern>`) and `SIGINT`/`SIGTERM`.

- **Environment isolation:** strips caller DB paths, broker endpoints, tokens, and provider env vars; sets `BUN_OPTIONS=--no-env-file` and passes `--no-env-file` explicitly (including to nested `doctor` child binaries) so caller `.env` files cannot redirect tests to live databases.
- **No sentinel inference:** retired ACK/FAIL attempts cannot claim success, and empty retry targets cannot bypass declined confirmations; tests assert backend state independently.
- **Isolation tests:** `test/standalone-protocol-runner.test.ts` and `test/standalone-protocol-isolation.test.ts` verify runner forwarding, all four persistence aliases, and synthetic `.env` isolation.

## Related Docs

- [MCP Server](./mcp-server.md) · [Optional Agent Integrations](./agent-integrations.md)

# Omega Certification Acts and Invariants

## Acts 1 through 8

| Act | Module | Scope | Hard Invariants Verified |
| --- | --- | --- | --- |
| 1 | `scripts/omega/act1-polyglot.sh` | Go (200 orders + 10 decoys) + Node.js `bunqueue-client` (100 orders) -> Python worker (`tags`, `ack_batch`, `job.stream()`, SHA-256) -> Rust `--release` worker (FNV-1a in isolated temp crate, bounded 30 s) -> Bun `SandboxedWorker(process)` | `300/300` unique orders pass full SHA-256 + FNV-1a chain across `4` OS PIDs; `10/10` decoys untouched in `poly-s1`; dynamic ports and zero tracked-repo writes |
| 2 | `scripts/omega/act2-crash-recovery.ts`, `act2-workflow-restart.ts` | Mid-flight broker `SIGKILL` + cold SQLite WAL restart | `1,000/1,000` ledger jobs conserved (`sum === 499,500`); `50/50` delayed; `15/15` `FlowProducer` trees in strict child-before-parent order; `10/10` `keepLastIfActive` keys execute `rev=3` and never `rev=2`; `5/5` crons survive; cold SQLite Workflow executes `s1` exactly once |
| 3 | `scripts/omega/act3-hostile-sandbox.ts` | Hostile `SandboxedWorker(isolation: 'process')` chaos | `120/120` healthy IPC jobs finish across `>= 2` OS PIDs while OOM (`maxMemory: 95` MB RSS kill), infinite loop timeout, self-`SIGKILL`, zero-retry `DataCloneError`, zero-retry `UnrecoverableError`, zero-attempt-burn `DelayedError` (`updateData` across IPC + recovery), and live `Observable` `cancelJob()` all settle with matching error causes |
| 4 | `scripts/omega/act4-bullmq-parity.ts` | BullMQ v5 parity, Pro groups, manual mode, Simple Mode | `5` FIFO tenants x `15` jobs in strict monotonic sequence; dynamic active-parent `moveToWaitingChildren` collects `2` child values; custom `backoffStrategy` + `jitter: 0` delay spacing (`d1 >= 30 ms`, `d2 >= 65 ms`); `KeepJobs { count: 3 }`; `class Job` & `Job.fromId`; `getNextJob` + `extendJobLocks` + `processJobManually`; Simple Mode `Bunqueue` middleware (`20/20`) |
| 5 | `scripts/omega/act5-transports.ts`, `act5-tls-edge.ts` | HTTP REST, SSE, WS, Webhooks, Prometheus, Dashboard, TLS hot-reload, Edge Forwarder | REST `asc=false` strictly descending `[9,8,7,6,5]`; `/prometheus` and `/dashboard` 200 OK; `20` SSE clients survive `1.2 s` silent TTFT and receive `800/800` frames; `10` authenticated WS clients; HMAC-SHA256 `X-Webhook-Signature` verified; `100/100` TLS jobs + `QueueEvents`/`QueueEventsProducer` across live `prepareTlsReload().commit()`; `50/50` Edge `queue.forward()` jobs verified waiting on central queue |
| 6 | `scripts/omega/act6-durable-ai-cli.ts`, `act6-mcp-cli.ts` | Workflow DSL, Saga, `AgentJournal`, MCP Streamable HTTP, CLI | Every DSL step verified (`parallel`, `branch` `HIGH`, `map` `230`, `doWhile` `c === 3`, `sleep`, `subWorkflow` `20`, `waitFor`/`signal` `OK-OMEGA`); Saga reverse rollback `["undo-charge","undo-reserve"]`; `AgentJournal` exact-once `runAgentEffect` (`1` run across cold reopen); parsed MCP JSON-RPC `bunqueue_add_job`; structured CLI JSON `push` + `stats` (`waiting >= 2`) |
| 7 | `scripts/omega/act7-postgres-ha.ts` | 2-broker active-active PostgreSQL 19.0 HA + live `SIGKILL` failover + PG Workflows | Fails closed if `OMEGA_REQUIRE_POSTGRES=1` and URL missing; Broker A processes `>= 40` jobs before `SIGKILL`; Broker B takes over expired leases (`>= 1` post-kill) and completes `300/300` jobs + `10/10` `FlowProducer` trees with zero order violations; `10/10` PG workflows produce `(i + 7) * 3` |
| 8 | `scripts/omega/act8-hygiene.ts` + VM `pgrep` | Memory & OS process hygiene | After `3 x 1,000` drains, all 15 leakable `QueueManager` counters equal `0`; kernel check confirms `ORPHAN_PROCS=0` |

## Artifacts layout

```text
artifacts/omega-certification/<UTC-timestamp>/
  act1-broker.log       # Act 1 broker output (clean SIGTERM shutdown)
  omega-act1.json       # Act 1 polyglot cryptographic relay summary
  omega-acts-2-8.json   # Verdict, skipped list, failures list, and per-act metrics
  orphans.json          # Final Linux kernel pgrep orphan count (must be 0)
```

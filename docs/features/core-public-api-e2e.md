# Core Public API End-to-End Matrix

> **Category:** Verification · **Source:** `test/core-e2e/`, `.github/workflows/ci.yml`, `package.json`

## Purpose

Fail-closed end-to-end matrix proving every callable instance method on Bun's public client and workflow classes executes a real broker operation. `test/core-e2e/support/public-surface.ts` discovers exported classes (plus the `Job` interface) via the TypeScript compiler from `src/client/` entrypoints (excluding inherited `EventEmitter` methods and standalone functions/errors). Any new public method fails CI until covered by a real scenario.

## Audited Surface (327 Methods / 617 Applicable Cells)

| Surface | Methods | Surface | Methods |
| --- | ---: | --- | ---: |
| `Queue` | 133 | `QueueGroup` | 12 |
| `Bunqueue` | 47 | `FlowProducer` | 11 |
| `Job` | 34 | `WorkflowEmitter` | 8 |
| `Worker` | 23 | `QueueEvents` | 6 |
| `Engine` | 17 | `SandboxedWorker` | 6 |
| `TcpConnectionPool` | 14 | `Forwarder` | 2 |
| `Workflow` | 14 | **Total** | **327** |

- **617 applicable checks** (313 embedded, 304 TCP; 621 tests including inventory/hygiene): 290 dual-mode methods, 14 TCP-only `TcpConnectionPool` methods (`N/A` in embedded), and 23 legacy synchronous snapshot methods (`N/A` in TCP; authoritative async companions cover both modes).
- Outputs `artifacts/core-e2e/public-api-matrix.md` and `artifacts/core-e2e/public-api-matrix.json` (uploaded by CI as `core-public-api-e2e-matrix` for 30 days, even on failure).

## Runtime Contract & Isolation

- **Embedded:** fresh `QueueManager` + unique temporary SQLite file.
- **TCP:** fresh dynamic-port broker + unique temporary SQLite file with explicit `embedded: false` (overrides the repo test preload `BUNQUEUE_EMBEDDED=1`).
- **Zero test doubles:** a source scan rejects mocks, spies, and stubs under `test/core-e2e/{contracts,support,fixtures}`. A cell records `PASS` only after real execution and state assertions succeed; there is no sentinel-success or expected-rejection escape hatch.
- **Timer overrides:** `CoreE2eHarness.start(mode, prefix, timers?)` accepts optional `stallCheckMs` and `dlqMaintenanceMs` (reused by `restartBroker()`), used by guide suites (`100 ms`) only when testing sweeps.
- **Boundary rules:**
  - `QueueEvents`, `Worker.stalled`, `Queue.waitJobUntilFinished`, and `FlowProducer.getParentResult(s)` run authoritatively in both modes (including auth, queue filter, unsubscribe, reconnect/resubscribe).
  - Sync `QueueGroup` bulk ops and sync snapshot reads are embedded-only; `*Async` counterparts run in both modes.
  - Fire-and-forget mutations verify eventual state through authoritative queries.
  - Worker `cancelAllJobs()` waits for processor entry readiness (not merely active buffered batch leases).
- Modes run sequentially because the embedded manager is a process-wide singleton.

## Contract Layout (`test/core-e2e/contracts/`)

Split by responsibility: Queue (query, control, limits, discovery, schedulers, DLQ, deps, forwarding, events), Worker (lifecycle, manual processing, locks, cancellation, limiters, `SandboxedWorker`), live `Job` methods, `FlowProducer`, `QueueGroup`, `Bunqueue`, `TcpConnectionPool`, and Workflow (`Workflow`, `Engine`, `WorkflowEmitter`).

## Commands & Maintenance

```bash
bun run test:core-e2e
```

CI executes `test-core-e2e` as a required `quality-gate` job and `bun run test:sandbox` also runs it inside the unit container. When adding a public method, add a real scenario rather than an allowlist; confirmed engine bugs also require a focused `test/repro-*.test.ts`.

## Related Docs

- [Public API Completeness](./public-api-completeness.md) · [Documented Feature Verification](./documented-feature-verification.md) · [Model-Based Testing](./model-based-testing.md) · [Testing](../testing.md)

# Stats, Metrics & Monitoring

> **Category:** Observability · **Source:** `src/application/{metricsExporter,prometheusOperationalMetrics,queueTelemetryJournal,statsManager,latencyTracker,workerManager}.ts`, `src/infrastructure/persistence/sqlite/{telemetryStore,telemetryWrites}.ts`, `src/shared/storageHealth.ts`, `src/infrastructure/server/{httpHealth,statsLog,ws/snapshots}.ts`, `monitoring/`

## Purpose & Scope

Reports queue state, lifetime counters, worker capacity, latency histograms, process/runtime identity, active connections, persistence health, and S3 backup telemetry across Prometheus (`/prometheus`), HTTP probes, TCP/CLI diagnostics, bundled Grafana dashboards, and Prometheus/Alertmanager rules.

## Queue Metric Journal (`QueueTelemetryJournal`)

Public `Queue` API (embedded and TCP `Metrics` / `TrimEvents`):
- `queue.getMetrics(type: 'completed' | 'failed', start = 0, end = -1)` — newest-first continuous 1-minute buckets (gaps zero-filled, `[]` when empty; inclusive `[start, end]`, `end = -1` through oldest; `meta.count` is cumulative while top-level `count` is pre-pagination bucket count). Counts **terminal** completions/failures only (retryable failures stay in the event journal without incrementing failed metrics).
- `queue.trimEvents(maxLength)` — reduces retained event count without altering metrics (`obliterate` clears both).

Storage behavior:
- **Memory-only:** stores counts only (no payload retention); `metrics` and `eventCounts` are `LRUMap`s bounded by `maxCustomIds` (`50_000`). Empty-queue cleanup drops `eventCounts` while preserving cumulative metric history.
- **SQLite (`telemetryStore.ts`, `telemetryWrites.ts`):** persists `queue_event_counts`, `queue_metrics_meta`, and `queue_metric_buckets` (defaults: `10_000` events/queue, `20_160` minute buckets/queue/type). Processes `PUSHB`/`PULLB`/`ACKB` in one transaction with an LRU count cache (`50_000`), skips non-terminal writes once a queue hits `maxEvents`, and falls back to scalar writes if a batch transaction fails.
- **PostgreSQL:** namespace-scoped durable `bunqueue_events`, `bunqueue_metric_buckets`, `bunqueue_metric_totals`, and deferred `bunqueue_metric_pending` queried asynchronously.

## HTTP Endpoint Contracts

| Endpoint | Auth | Healthy | Degraded / Failure |
| --- | --- | --- | --- |
| `GET /healthz`, `/live` | never | `200` plain `OK` | liveness only |
| `GET /ready` | never | `200 { ok: true, ready: true }` | `503` on disk-full or any storage error |
| `GET /health` | never | `200` detailed JSON (connections, uptime, version, counts, memory MiB) | `503`, `status: "degraded"` (SQLite exposes `diskFull` + error; non-disk errors redacted to `Internal server error`) |
| `GET /prometheus` | optional (`METRICS_AUTH`) | Prometheus text (trailing LF) | `503` if `METRICS_AUTH=true` with no `AUTH_TOKENS` |
| `GET /stats`, `/metrics`, `/heapstats`, `POST /gc` | bearer auth | JSON (`metrics` is small JSON, not Prometheus) | normal HTTP error |

Health/liveness/readiness bypass auth and rate limiting. On PostgreSQL, `healthEndpointDurable` (`httpHealth.ts`) short-circuits immediately to `503` when already degraded, coalesces concurrent probes into one in-flight `getStatsDurable(signal)` call, and falls back to the in-memory snapshot after `500 ms` while aborting the signal so `PostgresOperationGate` waiters evict cleanly.

## Prometheus Metrics & Semantics

`generatePrometheusMetrics` emits:
- **State gauges:** `bunqueue_jobs_{waiting,prioritized,delayed,active,completed,dlq}` (SQLite `completed` reads trigger-maintained `completed_job_counts`, accurate past hot-cache eviction).
- **Per-queue labelled gauges:** `bunqueue_queue_jobs_{waiting,prioritized,delayed,active,dlq}{queue="..."}` (labels escaped safely via `escapeLabel`, fallback `'[invalid]'`). Capped at `METRICS_MAX_QUEUES` (`100`; `0` disables; `exported + omitted == registered` reported by `bunqueue_queue_metrics_{exported,omitted}`). Never encode job/user/tenant IDs into queue names.
- **Lifetime counters:** `bunqueue_jobs_{pushed,pulled,completed,failed}_total`.
- **Histograms (SI seconds):** `bunqueue_{push,pull,ack}_duration_seconds` (`_bucket`/`_sum`/`_count`, bounds `0.0001..10, +Inf`; internal tracking stays in ms for TCP stats). Reset on restart; use `rate()` / `histogram_quantile()`.
- **Fleet & registrations:** `bunqueue_uptime_seconds`, `bunqueue_{cron_jobs,workers,webhooks}_registered`, `bunqueue_{workers_active,webhooks_enabled}`, `bunqueue_worker_{active_jobs,concurrency_slots}` (capacity denominator = concurrency slots of active workers within `WORKER_TIMEOUT_MS`), `bunqueue_workers_{processed,failed}_total`. (Local unregister subtracts only `active_jobs`; PG dashboard/WS/SSE/HTTP queue-worker views query durable shared registries.)
- **Storage, process & identity:** `bunqueue_storage_{degraded,disk_full}`, optional `bunqueue_sqlite_database_size_bytes`, `bunqueue_process_{heap_used,heap_total,resident_memory}_bytes`, standard `process_{cpu_seconds_total,start_time_seconds,resident_memory_bytes,heap_bytes}`, `bunqueue_build_info{version,bun_version}`, `bunqueue_connections{transport="tcp|websocket|sse"}`.
- **Backup telemetry (always present, zero-initialized):** `bunqueue_backup_{enabled,scheduler_running,in_progress,interval_seconds,retention,consecutive_failures}`, `bunqueue_backup_{attempts,successes,failures,overlap_rejections}_total`, last timestamps/duration/compressed size. Invariant: `attempts_total == successes_total + failures_total + (in_progress ? 1 : 0)`.

Note: `/stats` EMA rates are sampled in-process state; prefer Prometheus counters for alerting.

## Bundled Stack & Alert Rules

`docker compose --profile monitoring up -d` starts `prom/prometheus:v3.13.1` (5 s scrape), `prom/alertmanager:v0.33.1` (local-only default receiver), and `grafana/grafana:13.1.0` (loopback-bound, provisioned `monitoring/grafana/dashboards/bunqueue.json`, telemetry/plugin-downloads disabled). `monitoring/alert_rules.yml` defines 13 starter rules (DLQ, ready backlog `waiting + prioritized > 10k`, zero-worker backlog, target down, degraded storage, backup health/freshness, omitted queue metrics, stalled throughput, >95% slot saturation); verified with `promtool test rules monitoring/alert_rules.test.yml`.

## Configuration

Validated at startup (`resolveServerConfig`) and `QueueManager` construction (`readMonitoringThresholds` in `src/config/componentEnv.ts`). Negative/unreadable threshold values warn and resolve to `0` (disabled); misread forms (`1e12`, `30s`) error. `clearQueueMonitoringState` / `clearWorkerMonitoringState` prune stale tracking maps on queue/worker removal.

| Env var | Default | Effect |
| --- | --- | --- |
| `METRICS_AUTH` / `METRICS_MAX_QUEUES` | `false` / `100` | Require bearer token on `/prometheus` (503 if no tokens) / per-queue series cap (`0` disables) |
| `STATS_INTERVAL_MS` | `300000` | Periodic stats log interval (`safeInterval`, whole ms `>= 1`; does not affect scraping) |
| `LOG_LEVEL` / `LOG_FORMAT` | `info` / `text` | Structured logging floor & format (file `logging.*` overrides env) |
| `QUEUE_IDLE_THRESHOLD_MS` / `WORKER_OVERLOAD_THRESHOLD_MS` | `30000` | Dashboard alert thresholds (`0` disables) |
| `QUEUE_SIZE_THRESHOLD` / `MEMORY_WARNING_MB` / `STORAGE_WARNING_MB` | `0` | Waiting count / heap MB / SQLite MB warnings (90% re-arm hysteresis for memory/storage) |

## Related Docs

- [HTTP API](./http-api.md) · [Security](./security-tls-auth.md) · [Workers Management](./workers-management.md)
- [Configuration](./configuration.md) · [S3 Backup](./backup-s3.md) · [PostgreSQL 17-19 Multi-Broker](./postgres-multibroker.md)

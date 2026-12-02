---
title: 'CLI: Run and Manage bunqueue from the Terminal'
description: 'The bunqueue CLI starts the server and talks to a running one: push and process jobs, manage the DLQ and cron, and script everything with JSON output.'
head:
  - tag: meta
    attrs:
      property: og:image
      content: https://bunqueue.dev/og/guide/cli.png
---

<div class="bq-wrap bq-hero">
  <span class="bq-eyebrow">server · cli</span>
  <h1 class="bq-hero-h1 bq-bench-h1">The queue, from the <em>CLI.</em></h1>
  <p class="bq-hero-sub">One binary, two roles: <code>bunqueue start</code> runs the server, every other command talks to a running one. Push, pull, ack, DLQ, cron, backups, and monitoring, all scriptable with JSON output.</p>
</div>

## Start the Server

```bash
bunqueue start                                      # defaults: TCP 6789, HTTP 6790
bunqueue start --tcp-port 7000 --http-port 7001    # custom ports
bunqueue start --host 127.0.0.1 -p 6789            # bind to a specific host
bunqueue start --data-path ./data/production.db    # persistent storage
bunqueue start --data-path ./data/production.db \
  --completed-retention-ms 604800000               # retain completions for 7 days
bunqueue start --auth-tokens secret-token          # with authentication (comma-separated)
bunqueue start --tls-cert ./cert.pem --tls-key ./key.pem  # native TLS
bunqueue start -c ./bunqueue.config.ts             # with a config file (--config)
```

On startup the server prints its ports, data path, and enabled features (TLS, auth, S3 backup, cloud, shard count).

| Option                           | Short | Default   | Env fallback / notes                                                          |
| -------------------------------- | ----- | --------- | ----------------------------------------------------------------------------- |
| `--tcp-port <port>`              | -     | `6789`    | `TCP_PORT` (`0` lets the OS pick a free port)                                 |
| `--http-port <port>`             | -     | `6790`    | `HTTP_PORT` (`0` lets the OS pick a free port)                                |
| `--host <host>`                  | -     | `0.0.0.0` | `HOST`                                                                        |
| `--data-path <path>`             | -     | -         | `BUNQUEUE_DATA_PATH`, `DATA_PATH` (SQLite database path; must not be empty)   |
| `--auth-tokens <list>`           | -     | -         | `AUTH_TOKENS` (comma-separated auth tokens; must not be empty)                |
| `--tls-cert <file>`              | -     | -         | `TLS_CERT_FILE` (PEM certificate for native TLS; must not be empty)           |
| `--tls-key <file>`               | -     | -         | `TLS_KEY_FILE` (PEM private key for native TLS; must not be empty)            |
| `--config <file>`                | `-c`  | -         | Path to config file (defaults to `./bunqueue.config.ts` if present)           |
| `--max-completed-jobs <n>`       | -     | `50000`   | `BUNQUEUE_MAX_COMPLETED_JOBS` (hot completed-job cache, minimum 1)            |
| `--completed-retention-ms <ms>`  | -     | disabled  | `BUNQUEUE_COMPLETED_RETENTION_MS` (durable SQLite cleanup age, minimum 0)     |
| `--removed-result-retention-ms`  | -     | `60000`   | `BUNQUEUE_REMOVED_RESULT_RETENTION_MS` (`0` disables in-memory result cache)  |
| `--max-removed-results <n>`      | -     | `1000`    | `BUNQUEUE_MAX_REMOVED_RESULTS` (`0` disables in-memory result cache)          |

`--max-completed-jobs` bounds only the completed-job hot cache (default
50,000). `--completed-retention-ms` separately opts SQLite into durable
age-based cleanup; without it, completed rows remain until an explicit clean or
obliterate operation. `--removed-result-retention-ms` (default 60,000) and
`--max-removed-results` (default 1,000) bound how long, and for how many jobs, the
result of a job removed on completion stays in memory for a late
`waitUntilFinished()`; `0` turns it off.

The global `--port` / `-p` option takes a whole number from 1 to 65535 for client
commands; on client commands, an invalid or missing value stops the command
instead of falling back to 6789. With `start`, `--port` / `-p` accepts 0 to 65535
and forwards to `--tcp-port`: a non-port or missing value prints a warning and is
ignored so the server's configured or default port applies, while a value earlier
releases misread (such as `1e4`) stops startup with an error. `--port=` (empty)
means "not given": the port then comes from `TCP_PORT`, `BUNQUEUE_TCP_PORT` or
`BQ_TCP_PORT`, and an env value that is not a port (such as the
`tcp://10.96.0.12:6789` Kubernetes sets for a Service named `bunqueue-tcp`) prints
a warning and uses 6789.

Server port flags follow the rules of their environment variables: ports 0 to
65535 (`0` lets the OS pick a free port; `6789.5` and `+6789` are read as 6789).
As in earlier releases, a value that is not a port (`abc`, `70000`, `-5`) prints
a warning and starts on the default port (6789 for `--tcp-port`, 6790 for
`--http-port`), and `-p abc` with `start` is ignored with a warning. A value
earlier releases misread, such as `1e4` (read as port 1), stops the server with
an error that names the flag:
`Fatal error: Invalid --tcp-port: "1e4" (expected a whole number between 0 and 65535)`.
`--max-completed-jobs` (at least 1), `--completed-retention-ms`,
`--removed-result-retention-ms` and `--max-removed-results` (at least 0)
read their value like a JavaScript number (`1e5` is 100000); an invalid one is
ignored with a warning, `Warning: Invalid completed-job retention "-1" (...). Ignoring it.`,
and the config file or environment value applies. An empty value (`--tcp-port=`,
`--http-port=`, `--host=`, `--config=`) means "not given"; `--data-path`,
`--auth-tokens`, `--tls-cert` and `--tls-key` must not be empty.

:::tip[Configuration File]
Instead of CLI flags and env vars, you can centralize all settings in a typed `bunqueue.config.ts`. See [Configuration File](/guide/configuration/).
:::

## Connect to a Server

Client commands default to `localhost:6789`:

```bash
bunqueue stats                                     # local server
bunqueue stats --host 192.168.1.100 --port 6789   # remote server
bunqueue stats --token secret-token               # with authentication
```

Set the token once via environment variable instead of repeating the flag. Priority: `--token` flag > `BQ_TOKEN` > `BUNQUEUE_TOKEN`.

```bash
export BQ_TOKEN=my-secret-token
```

## Push, Pull, Ack, Fail

The core loop: add a job, take it, and report the outcome.

```bash
bunqueue push emails '{"to":"user@example.com","subject":"Welcome"}'
# Job created: 019ce9d7-6983-7000-946f-48737be2b0f9
```

Job IDs are UUID v7 strings (time-ordered). Push accepts options for priority, retries, deduplication, and more:

```bash
bunqueue push emails '{"to":"vip@example.com"}' --priority 10          # higher = sooner
bunqueue push notifications '{"msg":"hi"}' --delay 5000                # run in 5s
bunqueue push orders '{"orderId":"ORD-123"}' --job-id order-ORD-123    # retained-ownership dedup
bunqueue push emails '{"to":"a@b.c"}' --max-attempts 5 --backoff 2000  # retry config
bunqueue push notifications '{"userId":"1"}' -u user-1-notify          # unique key (dedup)
bunqueue push aggregate '{"type":"sum"}' --depends-on job-1,job-2      # wait for other jobs
```

Custom IDs suppress duplicates while the generation is live: memory/SQLite
check `customIdMap` (50,000-ID default LRU) with `jobIndex` fallback, whereas
PostgreSQL checks the database. See
[Custom-ID limits](/guide/queue/deduplication/#custom-id-limits); keep external
effects idempotent.

| Option                 | Short | Default | Description                         |
| ---------------------- | ----- | ------- | ----------------------------------- |
| `--priority`           | `-P`  | `0`     | Higher = processed first            |
| `--delay`              | `-d`  | `0`     | Delay in ms before processing       |
| `--job-id`             | -     | -       | Custom ID for deduplication         |
| `--max-attempts`       | -     | `3`     | Max retry attempts                  |
| `--backoff`            | -     | `1000`  | Delay between retries (ms)          |
| `--ttl`                | -     | -       | Time-to-live in ms                  |
| `--timeout`            | -     | -       | Processing timeout in ms            |
| `--unique-key`         | `-u`  | -       | Deduplication key                   |
| `--depends-on`         | -     | -       | Comma-separated job IDs to wait for |
| `--tags`               | -     | -       | Comma-separated tags                |
| `--group-id`           | `-g`  | -       | Group identifier                    |
| `--lifo`               | -     | `false` | Last in, first out ordering         |
| `--remove-on-complete` | -     | `false` | Auto-delete on completion           |
| `--remove-on-fail`     | -     | `false` | Auto-delete on failure              |

Pull the next job (typically a worker's job, but handy for debugging):

```bash
bunqueue pull emails                  # prints the job, or "No job available"
bunqueue pull emails --timeout 5000   # wait up to 5s for a job
```

Then acknowledge (mark done) or fail it:

```bash
bunqueue ack 019ce9d7-... --result '{"delivered":true}'   # short: -r; result retrievable later
bunqueue fail 019ce9d7-... --error "SMTP connection timeout"  # short: -e
```

A failed job is retried with backoff while attempts remain, then moved to the [DLQ](/guide/dlq/).

## Inspect and Control Jobs

```bash
bunqueue job get <id>        # full details (use --json for the raw object)
bunqueue job state <id>      # just the state
bunqueue job result <id>     # the stored result
bunqueue job logs <id>       # log entries attached to the job

bunqueue job cancel <id>     # remove a waiting/delayed or completed job
bunqueue job promote <id>    # run a delayed job now
bunqueue job discard <id>    # send a job to the DLQ

bunqueue job progress <id> 50 --message "Halfway"   # short: -m, alias: --msg (active jobs)
bunqueue job update <id> '{"to":"new@example.com"}' # replace job data
bunqueue job priority <id> 20                       # change priority
bunqueue job delay <id> 60000                       # move an active job back to delayed
bunqueue job wait <id> --timeout 30000              # block until completed, print result
bunqueue job log <id> "Checkpoint reached" --level info  # short: -l; levels: info, warn, error
```

Commands print `OK` on success, or `Error: Job not found ...` with exit code 1. `job wait` exits 1 if the job does not complete within the timeout.

## Queue Control

```bash
bunqueue queue list                       # list all queues
bunqueue queue count emails               # queued jobs (waiting + prioritized + delayed) in a queue
bunqueue queue pause emails               # workers stop picking new jobs
bunqueue queue resume emails
bunqueue queue paused emails              # prints "Queue is paused" or "Queue is active"

bunqueue queue jobs emails --state waiting --limit 10   # list jobs by state (-s, -l, -o/--offset)
# states: waiting, delayed, active, completed, failed, prioritized, paused,
# waiting-children

bunqueue queue clean emails --grace 3600000 --state completed  # remove old jobs (-g, -s, -l)
# accepted --state values: waiting, delayed, active, completed, failed
# (prioritized, paused, and waiting-children are rejected by queue clean)
# default state when omitted: waiting/delayed; --limit caps per call (default 1000)
# --state active is accepted but removes nothing: the server never cleans in-flight jobs

bunqueue queue drain emails         # remove all waiting jobs (active ones keep running)
bunqueue queue obliterate emails    # remove EVERYTHING for this queue
```

## DLQ

Inspect and recover permanently failed jobs (see [Dead Letter Queue](/guide/dlq/)):

```bash
bunqueue dlq list emails                 # entries with error and timestamp (--count / -c 10)
bunqueue dlq retry emails                # re-queue all, prints the count moved
bunqueue dlq retry emails --id <job-id>  # re-queue one
bunqueue dlq purge emails                # delete all entries, prints the count
```

## Cron

Schedule recurring jobs (see [Cron Jobs](/guide/cron/)):

```bash
# Cron expression: daily at 6 AM (optionally --timezone/-z Europe/Rome)
bunqueue cron add daily-report -q reports -d '{"type":"daily"}' -s "0 6 * * *"
# Cron scheduled: daily-report (next run: 2024-01-16T06:00:00.000Z)

# Plain interval: every 30 minutes, with priority and execution limit (0 = unlimited)
bunqueue cron add health-check -q health -d '{"check":"all"}' -e 1800000 -P 5 --max-limit 100

bunqueue cron list      # name, queue, schedule, executions, next run
bunqueue cron delete daily-report
```

`cron add` also accepts `-P` / `--priority <n>` for the priority of generated jobs and `--max-limit <n>` to stop after `n` executions (`0` means unlimited).

## Rate and Concurrency Limits

```bash
bunqueue rate-limit set emails 100    # max 100 jobs/second
bunqueue concurrency set emails 10    # max 10 concurrent jobs
bunqueue rate-limit clear emails
bunqueue concurrency clear emails
```

## Monitoring

```bash
bunqueue ping                   # quickest TCP liveness check
bunqueue stats                  # waiting/active/delayed/completed/failed/DLQ counts, uptime, rates
bunqueue metrics                # Prometheus text format, same as GET /prometheus
bunqueue health                 # alias of stats over TCP
bunqueue healthcheck            # shell-free HTTP container probe (defaults to HTTP_PORT)
bunqueue healthcheck https://queue.internal:6790/health
bunqueue version                # client + server version, warns on mismatch
bunqueue top                    # live terminal dashboard (TUI)
```

`bunqueue healthcheck [url]` performs a shell-free HTTP/HTTPS health probe intended for container health checks (never starts a broker). With no argument it probes `http://127.0.0.1:$HTTP_PORT/health` (defaulting to port 6790), times out after 5 seconds, rejects redirects, requires an HTTP 2xx response with `"status": "healthy"`, supports `--json`, and exits `0` when healthy or `1` otherwise.

For a JSON health payload (status, version, memory, connections), use the HTTP endpoint: `curl http://localhost:6790/health`.

`bunqueue doctor` runs a production diagnostic report: client and server version, reachability, health status, uptime, connections, queue counts, and memory, printing `All checks passed.` when healthy. With no flags, both `bunqueue doctor` and `bunqueue version` take the TCP `--port` (default 6789) and probe `http://<host>:<port + 1>/health` over plain HTTP (or use `--http-port <port>` on `doctor` for a non-adjacent HTTP port).

Pass optional deep-check flags to `bunqueue doctor` (`bunqueue doctor --help`) to audit the live transport, storage, and host in one command (works with `--json` for CI and runbooks):

```bash
bunqueue doctor --deep --host 127.0.0.1 --port 6789 --token "$BQ_TOKEN"
bunqueue doctor --tcp --sqlite /var/lib/bunqueue/bunqueue.db --systemd
bunqueue doctor --pg "$DATABASE_URL" --json
```

- `--deep`: enables `--tcp`, Bun runtime and `ulimit -n` checks, auto-detected SQLite (`BUNQUEUE_DATA_PATH`/`DATA_PATH`/`SQLITE_PATH`) and PostgreSQL (`BUNQUEUE_POSTGRES_URL`/`DATABASE_URL`), plus `--systemd` when `bunqueue.service` is installed on Linux.
- `--tcp`: verifies real TCP/TLS connectivity, optional `Auth`, `Hello`, and `Ping` round-trip latency.
- `--sqlite <path>`: read-only check of file permissions, `journal_mode=wal`, WAL file size, `PRAGMA quick_check`, and volume disk headroom.
- `--pg <url>`: bounded `Bun.SQL` check for PostgreSQL 16+ version, latency, and bunqueue tables/indexes (never prints credentials).
- `--systemd`: checks `bunqueue.service` active state, `/etc/bunqueue/bunqueue.env` non-world-readable permissions, and `/var/lib/bunqueue` writability on Linux.

## Live Terminal Dashboard (`bunqueue top`)

`bunqueue top` opens a live terminal UI over a single persistent TCP connection (supporting `--host`, `--port`, `--token`, and `--tls*`) with a 4-row truecolor Braille throughput area graph, 4 live color themes (`cyber`, `tokyo`, `amber`, `mono`), latency percentiles (`p50`/`p95`/`p99`), heap/RSS gauge, 7 interactive views (including `[7] Workflows` over zero-DDL SQLite `--workflow-db` or PostgreSQL 16-19 `--workflow-pg` with live signal delivery), queue and job+logs drill-down, instant deterministic DLQ error clustering, live broker controls, a `k9s`-style `:` command palette, and a zero-setup `--demo` simulator.

```bash
bunqueue top                                       # interactive TUI (1000ms refresh)
bunqueue top --demo                                # interactive built-in simulator (no server needed)
bunqueue top --interval 500 --theme tokyo          # faster refresh + Tokyo Night theme
bunqueue top --queue billing --view dlq            # jump straight into DLQ triage
bunqueue top --host 10.0.0.5 -p 6789 --tls -t tok  # remote TLS + auth server
bunqueue top --once                                # render a single frame and exit
bunqueue top --json                                # emit one live snapshot as JSON
```

| Key | Action |
| --- | --- |
| `1`..`7` or `Tab`/`Shift+Tab` | Switch views: Queues, Workers, Crons, DLQ Triage, Webhooks, Activity, Workflows |
| `Up`/`Down` or `j`/`k` | Move selection (`PgUp`/`PgDn`, `g`/`G` for top/bottom) |
| `Enter` / `Esc` | Drill down (Queue -> Job + Logs, Workflow -> Steps, or DLQ cluster sample) / go back |
| `p` / `l` / `c` / `n` / `D` | Pause/resume, rate limit, concurrency, quick push job, drain (`y/N`) |
| `d` | Open deterministic DLQ triage clusters for the selected queue |
| `R` / `A` / `P` (in DLQ view) | Retry canary job / retry all / purge DLQ (all ask `y/N`) |
| `x` / `m` / `X` (in Job view) | Cancel (`y/N`) / promote delayed / discard to DLQ (`y/N`) |
| `e` / `X` (Webhooks / Crons) | Toggle webhook enabled / delete cron or webhook (`y/N`) |
| `:` | Open `k9s`-style command palette (`:dlq`, `:theme`, `:pause`, `:compact`) |
| `/` / `s` / `S` | Live filter / cycle queue sort column / reverse sort |
| `t` / `v` / `+`/`-` / `Space` | Cycle theme / toggle split preview / change speed / freeze polling |
| `M` / `r` / `?` / `q` / `Ctrl+C` | Compact memory (`y/N`) / refresh / help overlay / quit cleanly |

See the dedicated [Terminal UI (`bunqueue top`) guide](/guide/top/) to try the live browser simulator and explore the full command palette, DLQ clustering, and CI snapshot options.

## Workers and Webhooks

```bash
bunqueue worker list                                   # registered workers with status
bunqueue worker register email-worker -q emails,notifications
bunqueue worker unregister w-abc123
```

:::caution
CLI worker registrations are transient: the server unregisters a worker when its TCP connection closes, and the one-shot CLI process exits immediately (the CLI warns about this). For persistent workers, run a long-lived process with the SDK `Worker` class.
:::

```bash
bunqueue webhook list
bunqueue webhook add https://example.com/hooks -e job.completed,job.failed -q emails
# Webhook added: <id>   (keep the ID for webhook remove)
bunqueue webhook remove <id>
```

`--events` (`-e`) is required; valid events are `job.pushed`, `job.started`, `job.completed`, `job.failed`, `job.progress`. Optional: `--queue`/`-q` filter and `--secret`/`-s` HMAC secret. See [Webhooks](/guide/webhooks/).

## Backups

Backup commands run **locally**, not through the TCP server, and read the same
configuration as the server: the config file (`bunqueue.config.ts` in the working
directory, or `--config <file>` / `-c <file>`), then the environment. They need a
persistent SQLite path (`storage.dataPath`, else `BUNQUEUE_DATA_PATH` or its
aliases) and S3 credentials from the `backup` section or the `S3_*` variables,
including temporary `S3_SESSION_TOKEN` credentials when used (see
[S3 Backup](/guide/backup/)).

```bash
bunqueue backup now              # create a backup, prints key/size/duration (alias: backup create)
bunqueue backup list             # list backups in the bucket
bunqueue backup status           # show configuration
bunqueue backup restore <key> -f # restore; requires --force, stop the server first
bunqueue backup status -c ./config/production.config.ts  # use a specific config file
```

Stopping is mandatory for restore. The command validates a temporary candidate
and quarantines stale SQLite WAL/SHM sidecars, but it cannot invalidate a
database handle held by a running server.

## Global Options

| Option            | Short | Description                                              | Default     |
| ----------------- | ----- | -------------------------------------------------------- | ----------- |
| `--host`          | `-H`  | Server hostname                                          | `localhost` |
| `--port`          | `-p`  | TCP port                                                 | `6789`      |
| `--token`         | `-t`  | Authentication token (env: `BQ_TOKEN`, `BUNQUEUE_TOKEN`) | -           |
| `--tls`           | -     | Connect with TLS (verify with system CAs)                | `false`     |
| `--tls-ca <file>` | -     | Trust a custom CA cert (implies `--tls`)                 | -           |
| `--tls-no-verify` | -     | TLS without cert verification (self-signed, dev only)    | `false`     |
| `--json`          | -     | Output as JSON                                           | `false`     |
| `--help`          | `-h`  | Show help (`-h` applies at top level before a command)   | -           |
| `--version`       | `-v`  | Show version (`-v` applies at top level before a command) | -           |

:::note
Two subcommands define their own short `-t` (`--timeout`): `pull` and `job wait`. There, use the long `--token` form.
:::

## Scripting with JSON

Every command supports `--json`. Server commands print the raw server response (`{ "ok": true, ... }`), so nest your `jq` path under the response field (`.stats`, `.jobs`, `.job`, `.counts`, ...); the local `backup` commands print `{ "success", "message", "data" }` instead:

```bash
bunqueue stats --json | jq '.stats.waiting'
# 234
```

Process a job manually:

```bash
JOB=$(bunqueue pull emails --json)          # { "ok": true, "job": { ... } }
JOB_ID=$(echo $JOB | jq -r '.job.id')
echo "Processing job $JOB_ID..."            # your logic here
bunqueue ack $JOB_ID --result '{"processed":true}'
```

Daily maintenance script:

```bash
#!/bin/bash
bunqueue queue clean emails --grace 86400000 --state completed
bunqueue dlq purge emails
bunqueue backup now
```

# Elixir client SDK

`sdk/elixir/` is the official OTP-native client for bunqueue server mode. It
uses the version 3 TCP protocol and MessagePack framing, including the separate
job-name capability; the broker remains a Bun application.

## Components

- `Bunqueue.Connection` owns one authenticated TCP or TLS socket in a
  `GenServer`, reconnects lazily, and closes a stream whose state becomes
  ambiguous after a timeout.
- `Bunqueue.Queue` and the query/control/admin modules expose produce, bulk,
  lookup, queue control, DLQ, scheduler, rate-limit, and concurrency commands.
- `Bunqueue.Worker`, `Bunqueue.WorkerLifecycle`, and `Bunqueue.WorkerProcessor`
  bound `PULLB` by free concurrency, process jobs with `Task.async_stream`,
  renew leases through an independent connection, and report ACK or FAIL
  exactly once. The lifecycle barrier rejects new runs during shutdown, drains
  active handlers through ACK/FAIL, coordinates concurrent `stop/1` calls, then
  terminates without retaining an idle process.
- `Bunqueue.FlowProducer` plans trees and chains locally
  (`Bunqueue.FlowPlanner`), commits each graph with one broker-atomic `PUSHF`
  command, and builds returned nodes from validated broker snapshots
  (`Bunqueue.FlowSnapshots`), with no multi-push creation or client-side
  rollback.
- `Bunqueue.Telemetry` delivers optional structured connection and command
  events in isolated lightweight processes.

All public modules are split below the repository's 300-line source limit.

## Job options

`Bunqueue.Options.job/2` is the single option mapper for `Queue.add/4`,
`Queue.add_bulk/2` entries, flow nodes, and scheduler job templates. Keys are
allowlisted and renamed to their wire fields; an unknown key raises
`ArgumentError`. Inside bulk and flow input, `jobId` becomes `customId`.

`deduplication` (a map or keyword list with atom or string keys) is resolved
after every other key, so the result does not depend on option order:

- `id` becomes `uniqueKey`, the only field the broker deduplicates on. An
  explicit `uniqueKey` option other than `nil` or `""` wins over it.
- `ttl`, `extend`, and `replace` form the nested `dedup` policy with string
  keys. `nil` values are dropped, and `dedup` is omitted when nothing remains.
- A missing, empty, or non-string `id`, an unknown or duplicate field, a value
  that is not a map or keyword list, or combining it with the raw `dedup`
  option raises `ArgumentError`. `deduplication: nil` adds nothing.
- `uniqueKey` and `dedup` remain raw passthrough options. Atomic flows reject
  both (and therefore `deduplication`); scheduler job templates reject them
  because `jobOptions` carries only retry and timing fields.

## Transport invariants

- Authentication is the first frame on every socket generation.
- TLS verifies the certificate chain and hostname by default. A custom CA can
  be supplied; verification can only be disabled explicitly.
- Outgoing frames are rejected when the MessagePack body exceeds 64 MiB.
- Incoming ext type 0 becomes `nil`; other invalid extensions are rejected.
- Integers outside the signed int32 range are recursively converted to
  float64 for JavaScript interoperability.
- `PULLB`, `WaitJob`, and batch sizes are clamped to server protocol limits.
- Job payloads, results, tokens, and TLS secrets never appear in telemetry.
- Explicit connection shutdown emits a payload-free `close` event.

## Validation

The ExUnit suites cover wire encoding, option mapping, typed errors,
connection lifecycle, telemetry isolation, Queue behavior, Worker bounds and
lease handling, graceful/idempotent stop (`test/worker_stop_test.exs`),
duration/clamp/compatibility validation (`test/duration_validation_test.exs`,
`test/option_clamps_test.exs`, `test/option_compat_test.exs`), lease timeout
authority (`test/worker_timeout_authority_test.exs`), `StreamData` flow-planner
properties (`test/flow_planner_property_test.exs`), broker snapshot validation
(`test/flow_snapshots_test.exs`), lifecycle process cleanup, and real broker
integration. Scheduled/manual mutation testing runs `mix mutants` (`Muex`) over
`flow_planner.ex` and `flow_snapshots.ex`. Hardening adds independent-process
custom-id and single-lease contention, fixed-seed generated payloads,
malformed-term mutations, a 512-job spike, and SIGKILL/restart visibility for a
durable job. The tagged `:soak` profile is excluded from the bounded suite and
sustains one OTP-owned connection for a configurable duration. The Elixir
conformance driver must pass all 18 shared protocol checks.

```bash
cd sdk/elixir
mix format --check-formatted
mix compile --warnings-as-errors
mix test
# --timeout must exceed the soak: ExUnit kills a test at 60s by default.
BUNQUEUE_SDK_SOAK_SECONDS=3600 mix test --include soak --timeout 3900000 test/soak_test.exs

cd ../conformance
bun runner.ts --driver \
  "cd ../elixir && mix run ../conformance/drivers/elixir.exs"
```

The authoritative repository gate is `bun run test:sandbox:sdk`, which runs
these checks in a disposable Elixir/OTP image without external networking or
host mounts.

### Test broker lifecycle

`Bunqueue.TestBroker` (`test/support/broker.ex`) starts a real broker as an OS
process (`bun src/main.ts`) through an Erlang port held by an owner process
linked to the caller. Closing a port does not stop the OS process, so the owner
traps exits and, when its caller exits for any reason, sends `SIGTERM` (then
`SIGKILL` after 500 ms) before exiting itself. This matters because ExUnit ends
a test process with `exit(:shutdown)`, kills a timed-out one, and only then
runs its `on_exit/1` callbacks: a `stop/1` registered there used to find the
owner already dead, and every `mix test` run left six brokers running (three
per-test brokers in `deduplication_options_test.exs`, three in
`connection_test.exs`), about 136 MiB of anonymous memory and 108 tasks in the
sandbox container. `setup_all` brokers were not affected because that process
exits normally. `test/test_broker_test.exs` covers the `:shutdown`, `:kill`,
and `:normal` exit paths. Repeating the whole suite six times in one VM now
keeps `:erlang.memory(:total)` at about 54 MiB, 116 BEAM processes, 3 ports,
42 ETS tables, and no broker OS process after each run.

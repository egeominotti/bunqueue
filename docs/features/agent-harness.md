# Agent Harness Reliability

> **Category:** Contributor Tooling · **Source:** `scripts/test-sandbox*.ts`, `.agents/skills/bunqueue-running-machine-gates/scripts/`, `scripts/agents/`

Internal reliability invariants for the contributor harness (startup, work ownership, isolated validation, CI watching, and skill evaluations). Entry points and contracts live in [Agent Harness](../agents/README.md). Separate from the queue runtime and [Optional Agent Integrations](./agent-integrations.md).

## Sandbox Verdicts & Cleanup

- `scripts/test-sandbox.ts` builds one image and runs unit, TCP, and embedded suites in disposable network-isolated containers.
- `scripts/test-sandbox-report.ts` exports `suitePassed` (shared across product/SDK gates, Markdown, JSON, and baseline diffs): requires exit `0`, zero failures/errors, nonempty valid totals, and complete consistent summaries for unit/TCP/embedded suites. A zero exit never overrides failed counters or truncated output.
- `scripts/test-sandbox-cleanup.ts` clears container ownership only on confirmed removal or absent-container response; Docker errors retain ownership, log diagnostics, mark telemetry failed, and preserve peer results. Signal cleanup attempts every owned container.
- Optional baselines validate suite names, exit codes, finite non-negative timings/memory, and safe counters; corrupt baselines are ignored so the current report still writes.

## Proxmox Debian 13 KVM VM Ownership & Evidence

- `proxmox-gate.sh` + `proxmox-vm.sh` create a fresh disposable Debian 13 KVM VM on Proxmox (`--cpu host`, `--balloon 0`, `BUNQUEUE_PROXMOX_HOST` via env) from an explicit staged Git snapshot. Zero host filesystem mounts, credentials, or forwarded SSH agents enter the VM.
- **VMID & cleanup safety:** queries `qm list` and `pct list` before allocating a free VMID and refuses any occupied `--vmid`. Cleanup destroys and purges only the exact owned VMID (`qm stop` + `qm destroy --purge 1 --destroy-unreferenced-disks 1`, retried up to 5 times until `qm status` fails).
- **Evidence completeness (`machine-evidence.sh`):** partial log copy-back fails with `COPY_INFRA` even if `DONE` and `steps.tsv` arrived. Required test summaries must be complete, consistent, nonempty, and failure-free independently of step exit receipts; typecheck requires both project completion markers and format requires its marker. Exit `130` requires the owned VM destroyed (`--keep` + interrupt leaves a VM and exits `4`).

## CI Watcher & Skill Evaluations

- **CI watcher (`ci-watch.sh`):** read-only GitHub inspection whose deadline bounds queries, retries, and attempt history. Verdict precedence: `FAILED > NO VERDICT > FLAKY > GREEN`. Never reruns or approves workflows.
- **Process supervisor (`scripts/agents/bounded-command.ts`, `skill-eval-process.ts`):** installs cancellation handlers *before* `spawn()` so a signal during process launch is queued until the child PID exists and tears down the detached process group cleanly.
- **Skill evaluations (`skill-eval-agents.ts`):** abort before scheduling sessions if discovery fails; timeouts kill the owned CLI tree even if `SIGTERM` is ignored; `SIGTERM`/`SIGINT` halts scheduling and active children and exits `143`/`130`. Codex attribution requires successful completed commands referencing canonical paths inside this checkout (handling shell quoting/escaped spaces). Launch failures preserve collected outcomes, write diagnostics, and fail the campaign. See [Skill Evaluations](../agents/skill-evals.md).

## Regression Coverage

Harness tests run real entry points against temporary repos and fake Docker, Proxmox SSH, GitHub, and agent CLIs to assert verdicts, VMID safety, cleanup failures, and partial evidence. Shared `CLAUDE.md`/`AGENTS.md` instruction contracts enforce user-change preservation, synchronous shard sections, exactly-once invariants, deterministic pagination/migrations, and whole-test-tree type checking. State files track ownership and never authorize commit, push, or publication.

## Related Docs

- [Agent Harness](../agents/README.md) · [Skill Evaluations](../agents/skill-evals.md) · [Testing](../testing.md)

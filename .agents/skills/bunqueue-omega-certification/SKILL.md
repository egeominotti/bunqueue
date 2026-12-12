---
name: bunqueue-omega-certification
description: "Runs and interprets the 8-Act Bunqueue Omega Certification Suite (bun run test:omega and bun run test:omega:proxmox). Use when asked to certify that all of bunqueue works end-to-end across all runtimes, SDKs, storage backends, transports, and failure modes, when running the 4-language cryptographic polyglot relay (Go, Node.js, Python, Rust, Bun SandboxedWorker), when testing live SIGKILL crash recovery on SQLite WAL or 2-broker active-active PostgreSQL 19 HA failover, when diagnosing an Omega act failure, or when reading reports under artifacts/omega-certification. Not a replacement for bun run test:sandbox or bun run test:sandbox:sdk (bunqueue-running-gates), and not for the standard Proxmox unit/TCP/embedded VM gate (bunqueue-running-machine-gates)."
license: MIT
metadata:
  short-description: 8-Act zero-mock end-to-end Omega Certification Suite for bunqueue
---

# Running the Bunqueue Omega Certification Suite

The Omega Certification Suite is bunqueue's zero-mock, full-surface production reality
test across **8 interlocking acts** backed by mathematical and cryptographic conservation
laws. It supplements `bun run test:sandbox`, `bun run test:sandbox:sdk`, and
`proxmox-gate.sh`; it never replaces them ([docs/testing.md](../../../docs/testing.md#omega-certification-suite-testomega--testomegaproxmox)).

Entrypoints and reference:

- [scripts/omega/run.ts](../../../scripts/omega/run.ts): executes Acts 2 through 8 locally
  or inside the Proxmox VM and writes `omega-acts-2-8.json`.
- [scripts/omega/act1-polyglot.sh](../../../scripts/omega/act1-polyglot.sh): executes Act 1
  (Go + Node.js -> Python -> Rust `--release` -> Bun `SandboxedWorker(process)` relay) on
  dynamic loopback ports and an isolated temp Rust crate.
- [scripts/proxmox-omega.sh](../../../scripts/proxmox-omega.sh): provisions a fresh
  disposable Debian 13 Proxmox KVM VM (`--cpu host --balloon 0`), starts PostgreSQL 19.0,
  runs Acts 1 through 8 with `OMEGA_REQUIRE_POSTGRES=1`, checks `ORPHAN_PROCS=0`, copies
  JSON artifacts to `artifacts/omega-certification/<timestamp>/`, and destroys+purges the
  VM on every exit path.
- [references/acts-and-invariants.md](references/acts-and-invariants.md): exact breakdown
  of all 8 acts, invariants, failure modes, and artifact schema.

## Run locally (diagnostic: Acts 2-6 and 8)

```bash
bun run test:omega
```

- Runs Acts 2, 3, 4, 5, 6, and 8 against real brokers on dynamic loopback ports (~15 s).
- Act 7 skips (`SKIPPED_NO_PG_URL`, verdict `PASS_WITH_SKIPPED`) unless
  `BUNQUEUE_TEST_POSTGRES_URL` is exported. Set `OMEGA_REQUIRE_POSTGRES=1` to fail closed
  when PostgreSQL is missing.
- Writes `artifacts/omega-certification/omega-acts-2-8.json` (override with
  `OMEGA_OUT_DIR`).

## Run full 8-Act Linux certification on Proxmox

1. Freeze the candidate: confirm `git diff --check` is clean and capture either a commit
   ref (`HEAD`) or staged tree hash (`git write-tree`).
2. Configure Proxmox strictly via environment variables (never hardcode a private host or
   IP in the repository):

   ```bash
   export BUNQUEUE_PROXMOX_HOST=root@<proxmox-host>
   bash scripts/proxmox-omega.sh --help
   bun run test:omega:proxmox "$(git write-tree)"
   ```

   Optional overrides: `BUNQUEUE_PROXMOX_IMAGE`, `BUNQUEUE_PROXMOX_STORAGE`,
   `BUNQUEUE_PROXMOX_BRIDGE`, `BUNQUEUE_PROXMOX_CORES` (default `16`),
   `BUNQUEUE_PROXMOX_MEMORY` (default `16384`), `BUNQUEUE_PROXMOX_DISK_GB` (default `60`),
   `BUNQUEUE_PROXMOX_SSH_PUBKEY`, `BUNQUEUE_BUN_VERSION`.
3. Inspect the collected reports under `artifacts/omega-certification/<timestamp>/`:
   - `omega-act1.json`: `status === "PASS"`, `verifiedOrders === 300`,
     `untouchedDecoys === 10`, `sandboxedOsPids >= 2`.
   - `omega-acts-2-8.json`: `verdict === "PASS"`, `skipped: []`, `failures: []`, Act 2
     `ledgerSum === 499500`, Act 7 `brokerAPreKillProcessed >= 40` and
     `brokerBPostKillProcessed >= 1` and `haJobsCompletedAfterBrokerASigkill === 300`,
     Act 8 `leakedCollections === 0`.
   - `orphans.json`: `{"orphanProcs": 0}`.
4. Confirm `DESTROY_CODES=0` and that `qm list` shows no leftover `bq-omega-*` VM.

## Diagnose failures

- **Act 1 failure:** inspect `artifacts/omega-certification/<timestamp>/act1-broker.log` and
  confirm Go, Node.js, Python (`msgpack`), and Rust toolchains completed inside the VM.
- **Act 2 or Act 7 failure:** check `failures` in `omega-acts-2-8.json` and confirm broker
  stderr diagnostics printed by `scripts/omega/harness.ts`.
- **Act 3 failure:** verify the hostile child error message matches the expected watchdog
  or control-flow cause (`maxMemory`, timeout, `SIGKILL`, `DataCloneError`,
  `UnrecoverableError`, `Observable` cancel).
- **VM cleanup failure (exit 6):** read the printed `destroy.log` stderr output, inspect
  `qm list` on Proxmox, and manually run `qm stop <vmid> && qm destroy <vmid> --purge 1`.

## Gotchas

- **Never use OrbStack Machines:** Linux Omega certification runs only on a fresh
  disposable Debian 13 Proxmox KVM VM. Local macOS runs (`bun run test:omega`) are
  diagnostic only and skip Acts 1 and 7 unless PostgreSQL is supplied.
- **Never hardcode private IPs or credentials:** always pass `BUNQUEUE_PROXMOX_HOST` via
  the shell environment.
- **Stage changes before passing `git write-tree`:** `proxmox-omega.sh` archives the git
  tree with `git archive`; untracked files are omitted until staged.
- **Fail closed on PostgreSQL:** `proxmox-omega.sh` exports `OMEGA_REQUIRE_POSTGRES=1` so
  Act 7 can never silently report `SKIPPED_NO_PG_URL` during a certification run.
- **Interrupt cleanly with `SIGTERM`, never `kill -9`:** `proxmox-omega.sh` disarms traps
  once in `cleanup()`, copies back artifacts, and destroys+purges the VM; `kill -9` skips
  cleanup and can leave an orphaned VM on Proxmox.
- **Never skip mandatory commit gates:** a green Omega run does not replace
  `bun run test:sandbox`, `bun run test:sandbox:sdk` (for `sdk/` changes), `bun run typecheck`,
  `bun run format:check`, `./init.sh`, or Skeptic audits.

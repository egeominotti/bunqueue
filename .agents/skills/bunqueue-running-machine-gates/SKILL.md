---
name: bunqueue-running-machine-gates
description: "Runs the bunqueue Proxmox clean Debian 13 KVM VM gate with scripts/proxmox-gate.sh. Use when a candidate or release needs its Linux validation on a fresh disposable Debian 13 Proxmox VM rather than macOS or Docker, when asked to validate on Proxmox or a clean Linux host, when proxmox-gate.sh exits non-zero or an older manifest shows the retired exit 3, when copying a sanitized snapshot into an isolated Proxmox VM, or when reading or rerunning a manifest under artifacts/machines. Never use OrbStack Machines. Not a replacement for bun run test:sandbox, and not for Docker sandbox failures (bunqueue-running-gates)."
license: MIT
metadata:
  short-description: Proxmox clean Debian 13 KVM VM gate for bunqueue
---

# Running the Proxmox Debian 13 VM gate

The rules are in [CLAUDE.md](../../../CLAUDE.md#mandatory-gates) and
[docs/testing.md](../../../docs/testing.md#proxmox-debian-13-vm-gate-checklist): never
use OrbStack Machines or macOS virtualization for Linux validation (a macOS-host run is
diagnostic only); the canonical Linux gate for both candidates and releases is a **fresh
disposable Debian 13 KVM VM created from scratch on Proxmox** (`--cpu host --balloon 0`,
native Linux `x86_64` KVM, zero host mounts, zero forwarded SSH agent, zero secrets,
CI's pinned Bun and frozen lockfile). Every VM is stopped, destroyed, and purged
(`qm destroy --purge`) on every exit path. The VM gate supplements the container
sandboxes (`bun run test:sandbox`, `bun run test:sandbox:sdk`) and never replaces them.

The scripts handle the full lifecycle from any host with SSH access to Proxmox
(never hardcode a private host or IP in the repository; configure via environment
variables):

- [scripts/proxmox-gate.sh](scripts/proxmox-gate.sh): the entry point (whitespace check,
  sanitized `git archive` snapshot, secret scan, VM lifecycle, log copy-back, destroy,
  verdict);
- [scripts/proxmox-vm.sh](scripts/proxmox-vm.sh): Proxmox KVM VM helpers (free VMID
  allocation never touching existing VMs, clean Debian 13 cloud-init creation, guest IP
  discovery, verified `qm stop + qm destroy --purge` cleanup);
- [scripts/machine-steps.sh](scripts/machine-steps.sh): the steps executed inside the
  fresh Debian 13 VM (`install`, `build-client`, `unit`, `tcp`, `embedded`, `typecheck`,
  `format`, `tinyfs`, plus `--content-hash`);
- [scripts/machine-verdict.sh](scripts/machine-verdict.sh): writes `manifest.md` and
  computes the exit code;
- [scripts/machine-evidence.sh](scripts/machine-evidence.sh): validates complete,
  nonempty final result summaries independently of step exit receipts.

## Run it

1. Freeze the candidate: stage all intended changes, then confirm `git diff --check`
   and `git diff --cached --check` are clean (the VM receives no `.git`). Record the
   tree with `git write-tree`.
2. Set `BUNQUEUE_PROXMOX_HOST` in your shell environment (never commit it), e.g.
   `export BUNQUEUE_PROXMOX_HOST=root@<proxmox-host>`. Optional overrides:
   `BUNQUEUE_PROXMOX_IMAGE` (default
   `/var/lib/vz/template/iso/debian-13-genericcloud-amd64.qcow2`),
   `BUNQUEUE_PROXMOX_STORAGE` (`local-zfs`), `BUNQUEUE_PROXMOX_BRIDGE` (`vmbr0`),
   `BUNQUEUE_PROXMOX_CORES` (`16`), `BUNQUEUE_PROXMOX_MEMORY` (`16384`),
   `BUNQUEUE_PROXMOX_DISK_GB` (`40`), `BUNQUEUE_PROXMOX_SSH_PUBKEY`.
3. Preview first (creates, copies, writes, and destroys nothing):

   ```bash
   bash .agents/skills/bunqueue-running-machine-gates/scripts/proxmox-gate.sh --dry-run --tree <hash>
   ```

4. Run it in the background:

   ```bash
   bash .agents/skills/bunqueue-running-machine-gates/scripts/proxmox-gate.sh --tree <hash>
   ```

   It creates a fresh Debian 13 VM from the clean cloud image, waits for cloud-init and
   SSH, proves isolation inside the guest (no `/Users`, `/mnt/mac`, `docker.sock`, or
   `SSH_AUTH_SOCK`), installs base packages and CI's pinned Bun, transfers the snapshot
   via `rsync` over SSH (`ForwardAgent=no`, `ClearAllForwardings=yes`), verifies the
   SHA-256 content hash inside the VM, runs all steps detached while printing progress
   every 30 s, copies `gate-out/` and `gate-runner.log` back to
   `artifacts/machines/<run-id>/`, destroys and purges the VM, and writes
   `artifacts/machines/<run-id>/manifest.md`.
5. Read `manifest.md`, verify `qm list` shows no leftover gate VM, and copy the verdict,
   totals, and path into `feature_list.json` evidence.

`--steps` takes a subset for diagnosis (verdict `DIAGNOSTIC`, exit 5). `--keep` leaves
the VM running for debugging (also exit 5; destroy it yourself with
`qm stop <vmid> && qm destroy <vmid> --purge 1 --destroy-unreferenced-disks 1`).

## Exit codes

| Exit | Verdict | What it means |
| --- | --- | --- |
| 0 | PASS | evidence: every step passed in a clean Debian 13 Proxmox VM and the VM was destroyed and purged (valid for both candidates and releases) |
| 5 | DIAGNOSTIC | passed, but not evidence: a step subset, non-`debian:13` distro, or `--keep` |
| 1 | FAIL | a real failure: read the step log the manifest names; classify as in bunqueue-running-gates |
| 4 | INFRASTRUCTURE FAILURE | no evidence (Proxmox unreachable, missing `BUNQUEUE_PROXMOX_HOST`, whitespace, secret scan, VMID conflict, creation/SSH/rsync/hash failure, timeout, missing logs, incomplete summaries, or VM not destroyed) |
| 130 | INTERRUPTED | SIGTERM or SIGINT, and the VM was confirmed destroyed and purged; exit 4 if not destroyed |
| 2 | usage error | fix the options |
| 3 | retired | never returned: the former Bun-only `node` gap is closed in the tests; an older manifest showing exit 3 reclassifies as 1 |

`--classify <run-dir>` (same as `machine-verdict.sh <run-dir>`) re-reads a run
directory, prints its manifest, and exits with its verdict without touching Proxmox.

## Node in the Debian 13 VM

The fresh Debian 13 VM installs Bun and no Node, and the gate installs no `node->bun`
shim. `test/repro-docker-version-gate-errors.test.ts` and
`test/repro-release-source-commit.test.ts` link a temporary `node` to the running Bun
first on their child bash `PATH`, proven by
`test/repro-ci-script-tests-without-node.test.ts`. Any unit failure is a real failure
(exit 1). Never install a `node` shim in the VM to hide a test defect.

## Evidence

```text
Proxmox Debian 13 KVM VM (proxmox-gate.sh exit 0, artifacts/machines/<run-id>/manifest.md)
on staged tree <hash>: Debian 13, x86_64 (--cpu host), Bun <version>: unit <n> pass / 0
fail / <n> skip, tcp <n>/<n>, embedded <n>/<n>, typecheck and format clean, tinyfs <n> / 0;
VM destroyed and purged.
```

Manual steps and manifest field definitions:
[references/manual-procedure.md](references/manual-procedure.md).

## Gotchas

- **Never use OrbStack Machines:** OrbStack macOS virtualization is retired for
  bunqueue Linux gates. Always use a fresh Proxmox Debian 13 KVM VM created from
  scratch.
- **Never hardcode private IPs or credentials in the repository:** pass
  `BUNQUEUE_PROXMOX_HOST` through the environment only.
- **Never touch pre-existing VMs:** `proxmox-gate.sh` checks `qm list` and `pct list`
  before allocating a VMID and refuses any occupied `--vmid`. On cleanup it destroys
  only the exact VMID it created.
- **Always confirm VM destruction:** `proxmox-gate.sh` retries
  `qm stop && qm destroy --purge 1 --destroy-unreferenced-disks 1` up to 5 times until
  `qm status <vmid>` fails; if exit 4 reports `not-deleted`, inspect `qm list` on the
  Proxmox host and destroy the leaked VM manually.
- **Interrupt cleanly with SIGTERM, never `kill -9`:** a `SIGTERM` trap copies back
  available logs and destroys+purges the VM cleanly; `kill -9` skips cleanup and can
  orphan a VM on Proxmox.
- **Snapshot uses `git archive <tree>`:** untracked files are excluded until staged.
  Stage every intended file before capturing `git write-tree`.
- **No host mounts or SSH agent forwarding:** guest SSH always sets `ForwardAgent=no`
  and `ClearAllForwardings=yes` (and uses `ProxyJump` through `BUNQUEUE_PROXMOX_HOST`
  by default so private bridge IPs work without routing changes).
- **Container sandboxes on Proxmox:** `bun run test:sandbox` and `bun run test:sandbox:sdk`
  can also run natively inside a fresh Debian 13 Proxmox VM with Docker installed when
  you want full Linux KVM execution for container gates as well.
- **Benchmarks remain native macOS / dedicated benchmark methodology:** never publish
  unit-gate timings as benchmark tables.

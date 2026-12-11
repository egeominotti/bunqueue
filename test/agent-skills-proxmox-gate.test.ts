/**
 * Agent Skills contract: Proxmox clean Debian 13 KVM VM gate lifecycle.
 *
 * Tests proxmox-gate.sh against controlled fake ssh, rsync, and git commands:
 * - requires BUNQUEUE_PROXMOX_HOST (no hardcoded private IP);
 * - blocks secrets (.env, *.key) before touching Proxmox;
 * - refuses an already-occupied --vmid without creating or destroying it;
 * - allocates a free VMID, creates a clean Debian 13 VM (--cpu host --balloon 0),
 *   verifies the remote content hash, copies back logs, writes PASS manifest,
 *   and always destroys+purges the VM (even when cleanup or a step fails).
 */

import { afterAll, describe, expect, test } from 'bun:test';
import {
  chmodSync,
  cpSync,
  existsSync,
  mkdirSync,
  mkdtempSync,
  readFileSync,
  rmSync,
  writeFileSync,
} from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { ROOT } from './agent-harness-support';
import { MACHINE_SKILL, bunLog, steps, writeMachine } from './agent-skills-fakes';

const scratch = mkdtempSync(join(tmpdir(), 'bunqueue-proxmox-gate-'));
afterAll(() => rmSync(scratch, { recursive: true, force: true }));

const mkExec = (path: string, body: string) => {
  writeFileSync(path, `#!/bin/sh\n${body}`);
  chmodSync(path, 0o755);
};

interface ProxmoxBed {
  gate: string;
  repo: string;
  state: string;
  snapshot: string;
  env: Record<string, string>;
  sshCalls: () => string;
}

function proxmoxBed(
  name: string,
  opts: { occupied?: number[]; destroyFails?: boolean } = {}
): ProxmoxBed {
  const dir = join(scratch, name);
  const repo = join(dir, 'repo');
  const state = join(dir, 'state');
  const fakes = join(dir, 'fakes');
  const snapshot = join(dir, 'snapshot');
  const remoteOut = join(state, 'remote-gate-out');
  const pubkey = join(dir, 'id_test.pub');

  for (const p of [fakes, state, join(snapshot, '.github/workflows')])
    mkdirSync(p, { recursive: true });
  cpSync(join(ROOT, MACHINE_SKILL), join(repo, MACHINE_SKILL), { recursive: true });
  writeFileSync(join(snapshot, '.github/workflows/ci.yml'), "env:\n  BUN_VERSION: '1.4.5'\n");
  writeFileSync(join(snapshot, 'README.md'), 'proxmox-fixture\n');
  writeFileSync(pubkey, 'ssh-ed25519 AAAAC3NzaC1lZDI1NTE5AAAAITestKey test@fixture\n');

  writeMachine(remoteOut, steps(), {
    install: 'installed\n',
    'build-client': 'built\n',
    unit: bunLog([], 100),
    tcp: 'Suites: 1/1 passed\nAssertions: 1/1 passed\n',
    embedded: 'Test Suites: 1/1 passed\nIndividual Tests: 1/1 passed\n',
    typecheck: 'No type errors in 10 files\nNo type errors in 20 files\n',
    format: 'All 10 files are formatted\n',
    tinyfs: bunLog([], 2),
  });
  writeFileSync(join(state, 'remote-runner.log'), 'done\n');

  const occupiedRows = (opts.occupied ?? []).map((id) => `      ${id} existing running`).join('\n');
  const destroyFails = opts.destroyFails ? '1' : '0';
  const expectedHash = Bun.spawnSync([
    'bash',
    join(repo, MACHINE_SKILL, 'scripts/machine-steps.sh'),
    '--content-hash',
    snapshot,
  ])
    .stdout.toString()
    .trim();

  mkExec(
    join(fakes, 'git'),
    `[ "$1" = -C ] && shift 2
case "$1" in
  write-tree) echo 2222222222222222222222222222222222222222 ;;
  rev-parse) case "$*" in *--git-dir*) echo .git ;; *--short*) echo def5678 ;; *) echo 2222222222222222222222222222222222222222 ;; esac ;;
  archive) tar -c -C "${snapshot}" . ;;
  *) exit 0 ;;
esac\n`
  );

  mkExec(
    join(fakes, 'ssh'),
    `state="${state}"
for last; do :; done
echo "$*" >> "$state/ssh.calls"
case "$last" in
  *qm\\ list*)
    printf '      VMID NAME STATUS\\n%s\\n' '${occupiedRows}' ;;
  pveversion)
    echo 'pve-manager/9.2.31/fake' ;;
  *qm\\ create*)
    vmid=$(printf '%s' "$last" | sed -nE 's/.*qm create ([0-9]+).*/\\1/p')
    touch "$state/vm-$vmid" ;;
  *qm\\ config*)
    echo 'AA:BB:CC:DD:EE:FF' ;;
  *network-get-interfaces*)
    echo '198.51.100.240' ;;
  *qm\\ destroy*)
    vmid=$(printf '%s' "$last" | sed -nE 's/.*qm destroy ([0-9]+).*/\\1/p')
    if [ "${destroyFails}" = 1 ]; then exit 1; fi
    rm -f "$state/vm-$vmid"
    echo "$vmid" >> "$state/destroyed" ;;
  *!\\ qm\\ status*)
    vmid=$(printf '%s' "$last" | sed -nE 's/.*qm status ([0-9]+).*/\\1/p')
    [ ! -e "$state/vm-$vmid" ] ;;
  *--content-hash*)
    echo '${expectedHash}' ;;
  *gate-out/DONE*)
    echo done ;;
  *progress.log*)
    echo '[00:00:01] done' ;;
  true | *SSH_AUTH_SOCK* | *apt-get* | *bun.sh/install* | *nohup*)
    exit 0 ;;
  *)
    exit 0 ;;
esac\n`
  );

  mkExec(
    join(fakes, 'rsync'),
    `state="${state}"
echo "$*" >> "$state/rsync.calls"
for last; do :; done
case "$*" in
  *:gate-out/*) mkdir -p "$last"; cp -R "${remoteOut}/." "$last/" ;;
  *:gate-runner.log*) cp "${state}/remote-runner.log" "$last/gate-runner.log" ;;
esac
exit 0\n`
  );

  return {
    gate: join(repo, MACHINE_SKILL, 'scripts/proxmox-gate.sh'),
    repo,
    state,
    snapshot,
    env: {
      PATH: `${fakes}:${process.env.PATH}`,
      HOME: process.env.HOME ?? dir,
      BUNQUEUE_PROXMOX_HOST: 'root@pve.example.invalid',
      BUNQUEUE_PROXMOX_SSH_PUBKEY: pubkey,
      BUNQUEUE_MACHINE_POLL_SECONDS: '1',
      BUNQUEUE_PROXMOX_RETRY_SECONDS: '0.05',
    },
    sshCalls: () =>
      existsSync(join(state, 'ssh.calls')) ? readFileSync(join(state, 'ssh.calls'), 'utf8') : '',
  };
}

describe('Proxmox Debian 13 VM gate: lifecycle and safety', () => {
  test('fails closed without BUNQUEUE_PROXMOX_HOST (no hardcoded private IP)', () => {
    const bed = proxmoxBed('missing-host');
    const env = { ...bed.env };
    delete env.BUNQUEUE_PROXMOX_HOST;
    const res = Bun.spawnSync(['bash', bed.gate, '--run-id', 'no-host'], { env });
    expect(res.exitCode).toBe(4);
    expect(res.stderr.toString()).toContain('BUNQUEUE_PROXMOX_HOST is required');
    expect(bed.sshCalls()).toBe('');
  });

  test('secret scan blocks .env before touching Proxmox', () => {
    const bed = proxmoxBed('secret-scan');
    writeFileSync(join(bed.snapshot, '.env'), 'SECRET=1\n');
    const res = Bun.spawnSync(['bash', bed.gate, '--run-id', 'secret-hit'], { env: bed.env });
    expect(res.exitCode).toBe(4);
    expect(res.stderr.toString()).toContain('secret scan blocked .env');
    expect(bed.sshCalls()).not.toContain('qm create');
  });

  test('refuses an already-occupied --vmid without creating or destroying it', () => {
    const bed = proxmoxBed('vmid-conflict', { occupied: [255] });
    const res = Bun.spawnSync(['bash', bed.gate, '--run-id', 'conflict', '--vmid', '255'], {
      env: bed.env,
    });
    expect(res.exitCode).toBe(4);
    expect(res.stderr.toString()).toContain('VMID 255 already exists');
    expect(bed.sshCalls()).not.toContain('qm create');
    expect(bed.sshCalls()).not.toContain('qm destroy');
  });

  test('runs clean Debian 13 VM, verifies hash, copies logs, destroys+purges VM, exits 0', () => {
    const bed = proxmoxBed('happy-path', { occupied: [240] });
    const res = Bun.spawnSync(['bash', bed.gate, '--run-id', 'happy'], { env: bed.env });
    expect(res.exitCode).toBe(0);
    const manifest = readFileSync(join(bed.repo, 'artifacts/machines/happy/manifest.md'), 'utf8');
    expect(manifest).toContain('# Proxmox Debian 13 VM gate, run happy');
    expect(manifest).toContain('- Verdict: **PASS** (exit 0)');
    expect(manifest).toContain('canonical Proxmox Debian 13 VM scope');
    expect(manifest).toContain('vmid=241');
    expect(existsSync(join(bed.state, 'vm-241'))).toBe(false);
    expect(readFileSync(join(bed.state, 'destroyed'), 'utf8').trim()).toBe('241');
  });

  test('surfaces exit 4 when VM destruction fails so leaked VMs are never hidden', () => {
    const bed = proxmoxBed('destroy-fail', { destroyFails: true });
    const res = Bun.spawnSync(['bash', bed.gate, '--run-id', 'leak'], { env: bed.env });
    expect(res.exitCode).toBe(4);
    const manifest = readFileSync(join(bed.repo, 'artifacts/machines/leak/manifest.md'), 'utf8');
    expect(manifest).toContain('Machines: not-deleted');
    expect(manifest).toContain('INFRASTRUCTURE FAILURE');
  });
});

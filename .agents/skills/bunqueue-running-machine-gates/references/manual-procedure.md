# The Proxmox Debian 13 VM gate by hand

Use this only when `scripts/proxmox-gate.sh` cannot run (for example when running
additional container sandboxes or custom diagnostics inside a clean Debian 13 VM) or
to understand a manifest. Each step mirrors what `scripts/proxmox-gate.sh` performs in
order. See also [docs/testing.md](../../../../docs/testing.md#proxmox-debian-13-vm-isolation).

## Contents

- [1. Snapshot one tree](#1-snapshot-one-tree)
- [2. Create a clean Debian 13 VM on Proxmox](#2-create-a-clean-debian-13-vm-on-proxmox)
- [3. Prepare the VM](#3-prepare-the-vm)
- [4. Copy and verify the snapshot](#4-copy-and-verify-the-snapshot)
- [5. Run the gate steps](#5-run-the-gate-steps)
- [6. Copy logs back, destroy and purge](#6-copy-logs-back-destroy-and-purge)
- [Manifest fields](#manifest-fields)

## 1. Snapshot one tree

```bash
git diff --check && git diff --cached --check
tree=$(git write-tree)
git archive --format=tar "$tree" > snapshot.tar
mkdir snapshot && tar -x -C snapshot -f snapshot.tar
```

`git archive` carries tracked/staged content only: no `.git`, `node_modules`,
`artifacts`, SQLite files, or ignored files. Scan the snapshot for secrets (`.env`,
`*.pem`, `*.key`, `id_rsa*`, `.npmrc`, `*.db`, etc.; only reviewed `.env.example` is
allowed) and compute the deterministic content hash with:

```bash
bash .agents/skills/bunqueue-running-machine-gates/scripts/machine-steps.sh --content-hash snapshot
```

## 2. Create a clean Debian 13 VM on Proxmox

Never hardcode a private IP in committed files; set `BUNQUEUE_PROXMOX_HOST` in your
shell. Check `qm list` and `pct list` first so you pick a free VMID and never touch
pre-existing VMs:

```bash
run_id=$(date -u +%Y%m%dT%H%M%SZ)
vmid=240
vm_name="bunqueue-debian-$run_id"
image=/var/lib/vz/template/iso/debian-13-genericcloud-amd64.qcow2
storage=local-zfs

ssh -o BatchMode=yes "$BUNQUEUE_PROXMOX_HOST" "
  qm create $vmid --name '$vm_name' --ostype l26 --machine q35 --cpu host \
    --cores 16 --memory 16384 --balloon 0 --net0 virtio,bridge=vmbr0 \
    --scsihw virtio-scsi-single --serial0 socket --vga serial0 --agent enabled=1
  qm importdisk $vmid '$image' '$storage' --format raw
  vol=\$(qm config $vmid | sed -nE 's/^unused0: (.*)$/\1/p' | head -n 1)
  qm set $vmid --scsi0 \"\${vol},discard=on,iothread=1\" --boot order=scsi0 \
    --ide2 '${storage}:cloudinit' --ciuser bunqueue --ipconfig0 ip=dhcp \
    --sshkeys /path/to/authorized.pub
  qm disk resize $vmid scsi0 40G
  qm start $vmid
"
```

Always use `--cpu host` and `--balloon 0` for native KVM performance and accurate
memory accounting. Never attach host mounts or forward your SSH agent.

## 3. Prepare the VM

Once cloud-init brings up DHCP and SSH (connect with `-o ProxyJump=$BUNQUEUE_PROXMOX_HOST`
if the VM bridge is private):

```bash
ssh_opts="-o BatchMode=yes -o ForwardAgent=no -o ClearAllForwardings=yes -o ProxyJump=$BUNQUEUE_PROXMOX_HOST"
ssh $ssh_opts "bunqueue@$vm_ip" 'test ! -e /Users && test ! -e /mnt/mac && test ! -S /var/run/docker.sock && test -z "${SSH_AUTH_SOCK:-}"'
ssh $ssh_opts "bunqueue@$vm_ip" 'cloud-init status --wait || true; sudo -n apt-get update -qq && sudo -n env DEBIAN_FRONTEND=noninteractive apt-get install -y -qq --no-install-recommends ca-certificates curl jq openssl procps rsync unzip'
bun_version=$(sed -nE "s/^[[:space:]]*BUN_VERSION:[[:space:]]*['\"]?([0-9][^'\"[:space:]]*)['\"]?.*/\1/p" snapshot/.github/workflows/ci.yml | head -n 1)
ssh $ssh_opts "bunqueue@$vm_ip" "curl -fsSL https://bun.sh/install | bash -s bun-v$bun_version"
```

## 4. Copy and verify the snapshot

```bash
rsync -a --delete -e "ssh $ssh_opts" snapshot/ "bunqueue@$vm_ip:bunqueue/"
rsync -a -e "ssh $ssh_opts" .agents/skills/bunqueue-running-machine-gates/scripts/machine-steps.sh "bunqueue@$vm_ip:gate/"
ssh $ssh_opts "bunqueue@$vm_ip" 'bash gate/machine-steps.sh --content-hash bunqueue'
```

The hash printed inside the VM must equal the host content hash before any test runs.

## 5. Run the gate steps

Inside the VM, run detached so an SSH drop never aborts the run:

```bash
nohup bash gate/machine-steps.sh --repo bunqueue --out gate-out \
  --steps unit,tcp,embedded,typecheck,format,tinyfs --bun-version "$bun_version" \
  >gate-runner.log 2>&1 </dev/null &
```

`machine-steps.sh` runs `bun install --frozen-lockfile --ignore-scripts`,
`bun run build:client`, `bun test --parallel=4`, `bun scripts/tcp/run-all-tests.ts`,
`bun scripts/embedded/run-all-tests.ts`, `bun run typecheck`, `bun run format:check`,
and the 16 MiB `tmpfs` `BUNQUEUE_TINYFS` disk-full test (`test/repro-disk-full.test.ts`).
Never install a `node` shim in the VM.

## 6. Copy logs back, destroy and purge

Do this on every exit path, including after failures or interrupts, and only for the
VMID this run created:

```bash
mkdir -p "artifacts/machines/$run_id/$vm_name"
rsync -a -e "ssh $ssh_opts" "bunqueue@$vm_ip:gate-out/" "artifacts/machines/$run_id/$vm_name/"
rsync -a -e "ssh $ssh_opts" "bunqueue@$vm_ip:gate-runner.log" "artifacts/machines/$run_id/$vm_name/"
ssh -o BatchMode=yes "$BUNQUEUE_PROXMOX_HOST" \
  "qm stop $vmid --skiplock 1 --timeout 30 || true; qm destroy $vmid --purge 1 --destroy-unreferenced-disks 1"
ssh -o BatchMode=yes "$BUNQUEUE_PROXMOX_HOST" "qm list"
```

## Manifest fields

| Field | Source | Why it is recorded |
| --- | --- | --- |
| Verdict | classification of the VM run | the one line quoted in evidence |
| Tree, archive sha256, content hash | host | proves which exact bytes ran |
| Content hash in the Machine | `content-hash.txt` inside VM | proves unmodified transfer |
| Machines, `qm destroy --purge` exit codes | `cleanup=`, `cleanup_note=`, `delete_exit=` | proves the VM was completely destroyed and purged |
| Scope | `distros` and `steps` | `debian:13` with all 6 steps is full candidate and release evidence |
| Hypervisor | `pveversion`, VMID, cores, RAM | proves native KVM Debian 13 execution |
| OS, arch, kernel, Bun, node | `environment.txt` | confirms Debian 13, `x86_64`, pinned Bun, and `node: absent` |
| Steps table | `steps.tsv` and step logs | exact exit codes, durations, and parsed totals |

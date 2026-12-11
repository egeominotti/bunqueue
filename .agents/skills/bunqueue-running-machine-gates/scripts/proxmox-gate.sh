#!/usr/bin/env bash
# The bunqueue Proxmox clean Debian 13 KVM VM gate (../SKILL.md).
# Creates one fresh disposable Debian 13 VM from scratch (--cpu host, --balloon 0),
# transfers a sanitized git-archive snapshot, runs the gate steps, copies back logs,
# and always destroys and purges the VM on every exit path. Compatible with bash 3.2.
set -euo pipefail

readonly ALL_STEPS='unit,tcp,embedded,typecheck,format,tinyfs'
readonly POLL_SECONDS=${BUNQUEUE_MACHINE_POLL_SECONDS:-30}
readonly TIMEOUT_SECONDS=10800

usage() {
  cat <<'EOF'
Usage: proxmox-gate.sh [options]
       proxmox-gate.sh --classify <run-dir>

Runs the bunqueue Linux validation gate on a fresh disposable Debian 13 KVM VM
created from scratch on Proxmox (--cpu host, --balloon 0, zero host mounts, zero
forwarded SSH agent, zero OrbStack virtualization). Copies a sanitized git-archive
snapshot over SSH, verifies the content hash, installs CI's pinned Bun, runs the
gate steps, copies all logs back to artifacts/machines/<run-id>/, and always stops,
destroys, and purges the VM on every exit path (success, failure, SIGTERM, SIGINT).

Environment variables (no private host or IP is hardcoded in the repository):
  BUNQUEUE_PROXMOX_HOST       SSH target for Proxmox host (required, e.g. root@pve)
  BUNQUEUE_PROXMOX_IMAGE      Debian 13 cloud image path on Proxmox
                              (default: /var/lib/vz/template/iso/debian-13-genericcloud-amd64.qcow2)
  BUNQUEUE_PROXMOX_STORAGE    Proxmox storage pool (default: local-zfs)
  BUNQUEUE_PROXMOX_BRIDGE     Network bridge (default: vmbr0)
  BUNQUEUE_PROXMOX_CORES      VM vCPU count (default: 16)
  BUNQUEUE_PROXMOX_MEMORY     VM RAM in MiB (default: 16384)
  BUNQUEUE_PROXMOX_DISK_GB    VM disk size in GiB (default: 40)
  BUNQUEUE_PROXMOX_VMID_START First VMID to try when auto-allocating (default: 240)
  BUNQUEUE_PROXMOX_SSH_PUBKEY Path to SSH public key injected via cloud-init
  BUNQUEUE_PROXMOX_JUMP       1 (default) to ProxyJump guest SSH via Proxmox host, 0 direct

Options:
  --tree <tree-ish>    Tree to gate (default: the index, as `git write-tree` prints it)
  --steps <list>       Subset of unit,tcp,embedded,typecheck,format,tinyfs (default: all)
  --run-id <id>        Run id and VM name suffix, [A-Za-z0-9-] (default: UTC time)
  --vmid <id>          Explicit unused Proxmox VMID (100-999); fails if already exists
  --allow-file <path>  Reviewed tracked file the secret scan allows (default: .env.example)
  --keep               Keep the VM for debugging; verdict becomes DIAGNOSTIC (exit 5)
  --dry-run            Print every planned step; create, copy, write, and destroy nothing
  --classify <dir>     Print manifest of an existing run directory (machine-verdict.sh)
  -h, --help           Show this help

Exit codes:
  0    PASS: every step passed in a clean Debian 13 Proxmox VM and the VM was destroyed
  1    FAIL: at least one gate step failed
  2    usage error
  4    precondition/infrastructure failure (Proxmox unreachable, whitespace error, secret
       scan hit, VMID conflict, hash mismatch, timeout, or VM not destroyed)
  5    DIAGNOSTIC: passed with a step subset or --keep
  130  INTERRUPTED (SIGINT or SIGTERM) and VM confirmed destroyed (4 if not destroyed)
EOF
}

say() { printf '%s\n' "$*" >&2; }
die() { local code=$1; shift; say "proxmox-gate.sh: $*"; exit "$code"; }
usage_error() { say "proxmox-gate.sh: $*"; say 'Run with --help for usage.'; exit 2; }
need_value() { [ "$2" -ge 2 ] || usage_error "$1 needs a value"; }

script_dir=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
repo=$(cd "$script_dir/../../../.." && pwd)
source "$script_dir/proxmox-vm.sh"

tree='' steps=$ALL_STEPS run_id='' vmid_arg='' keep=0 dry_run=0 classify_dir='' allowed='.env.example'
while [ $# -gt 0 ]; do
  case "$1" in
    --tree) need_value "$1" $# && tree=$2 && shift 2 ;;
    --steps) need_value "$1" $# && steps=$2 && shift 2 ;;
    --run-id) need_value "$1" $# && run_id=$2 && shift 2 ;;
    --vmid) need_value "$1" $# && vmid_arg=$2 && shift 2 ;;
    --allow-file) need_value "$1" $# && allowed="$allowed $2" && shift 2 ;;
    --keep) keep=1 && shift ;;
    --dry-run) dry_run=1 && shift ;;
    --classify) need_value "$1" $# && classify_dir=$2 && shift 2 ;;
    -h | --help) usage && exit 0 ;;
    *) usage_error "unknown option '$1'" ;;
  esac
done

for step in $(printf '%s' "$steps" | tr ',' ' '); do
  case ",$ALL_STEPS," in *",$step,"*) ;; *) usage_error "unknown step '$step'" ;; esac
done
[ -n "$(printf '%s' "$steps" | tr -d ', ')" ] || usage_error '--steps is empty'
[ -z "$run_id" ] || printf '%s' "$run_id" | grep -Eq '^[A-Za-z0-9][A-Za-z0-9-]{0,39}$' || usage_error "bad --run-id '$run_id'"
[ -z "$tree" ] || printf '%s' "$tree" | grep -Eq '^[A-Za-z0-9._/^~@{}-]+$' || usage_error "bad --tree '$tree'"
[ -z "$vmid_arg" ] || printf '%s' "$vmid_arg" | grep -Eq '^[1-9][0-9]{2}$' || usage_error "bad --vmid '$vmid_arg' (100-999)"
for path in $allowed; do
  case "$path" in /* | *..*) usage_error "--allow-file takes a repository-relative path: $path" ;; esac
done
[ -z "$classify_dir" ] || exec bash "$script_dir/machine-verdict.sh" "$classify_dir"

proxmox_host=${BUNQUEUE_PROXMOX_HOST:-}
proxmox_image=${BUNQUEUE_PROXMOX_IMAGE:-/var/lib/vz/template/iso/debian-13-genericcloud-amd64.qcow2}
proxmox_storage=${BUNQUEUE_PROXMOX_STORAGE:-local-zfs}
proxmox_bridge=${BUNQUEUE_PROXMOX_BRIDGE:-vmbr0}
proxmox_cores=${BUNQUEUE_PROXMOX_CORES:-16}
proxmox_memory=${BUNQUEUE_PROXMOX_MEMORY:-16384}
proxmox_disk=${BUNQUEUE_PROXMOX_DISK_GB:-40}
vmid_start=${BUNQUEUE_PROXMOX_VMID_START:-240}
run_id=${run_id:-$(date -u +%Y%m%dT%H%M%SZ)}
vm_name="bunqueue-debian-${run_id}"
run_dir="$repo/artifacts/machines/$run_id"

ci_bun_version() {
  local v
  v=$(sed -nE "s/^[[:space:]]*BUN_VERSION:[[:space:]]*['\"]?([0-9][^'\"[:space:]]*)['\"]?.*/\1/p" "$1" | head -n 1)
  printf '%s' "$v" | grep -Eq '^[0-9]+\.[0-9]+\.[0-9]+$' || die 4 "BUN_VERSION in $1 is not X.Y.Z: '$v'"
  echo "$v"
}

if [ "$dry_run" -eq 1 ]; then
  bun_version=$(ci_bun_version "$repo/.github/workflows/ci.yml")
  host_label=${proxmox_host:-'<BUNQUEUE_PROXMOX_HOST>'}
  vmid_label=${vmid_arg:-"<free-vmid>=${vmid_start}>"}
  cat <<EOF
proxmox-gate.sh: dry run; nothing is created, copied, written, or destroyed
run id $run_id; artifacts would go to artifacts/machines/$run_id/
+ git -C $repo diff --check HEAD ${tree:-<tree>}
+ git -C $repo archive --format=tar ${tree:-<tree>}
# secret scan (allowed: $allowed), content hash, Bun $bun_version from ci.yml
+ ssh $PSSH_OPTS $host_label qm list
+ qm create $vmid_label --name $vm_name --ostype l26 --machine q35 --cpu host --cores $proxmox_cores --memory $proxmox_memory --balloon 0 --net0 virtio,bridge=$proxmox_bridge
+ qm importdisk $vmid_label $proxmox_image $proxmox_storage --format raw && qm set ... --ciuser bunqueue --ipconfig0 ip=dhcp && qm start $vmid_label
+ ssh $(guest_ssh_opts "$host_label") bunqueue@<vm-ip> 'isolation check + apt-get install + bun-v$bun_version'
+ rsync -a --delete -e "ssh $(guest_ssh_opts "$host_label")" <snapshot>/ bunqueue@<vm-ip>:bunqueue/
+ ssh $(guest_ssh_opts "$host_label") bunqueue@<vm-ip> 'bash gate/machine-steps.sh --content-hash bunqueue'
+ ssh $(guest_ssh_opts "$host_label") bunqueue@<vm-ip> 'nohup bash gate/machine-steps.sh --repo bunqueue --out gate-out --steps $steps --bun-version $bun_version'
+ rsync -a -e "ssh $(guest_ssh_opts "$host_label")" bunqueue@<vm-ip>:gate-out/ $run_dir/$vm_name/
+ ssh $PSSH_OPTS $host_label 'qm stop $vmid_label --skiplock 1 && qm destroy $vmid_label --purge 1 --destroy-unreferenced-disks 1'
# then machine-verdict.sh writes manifest.md; exit 0 pass, 1 fail, 4 infra, 5 diagnostic, 130 interrupted
EOF
  exit 0
fi

[ -n "$proxmox_host" ] || die 4 'BUNQUEUE_PROXMOX_HOST is required (e.g. root@<proxmox-host>)'
for tool in ssh rsync git tar base64 bun; do command -v "$tool" >/dev/null 2>&1 || die 4 "$tool is not installed"; done
pubkey=${BUNQUEUE_PROXMOX_SSH_PUBKEY:-}
if [ -z "$pubkey" ]; then
  for cand in "$HOME/.ssh/id_ed25519.pub" "$HOME/.ssh/id_rsa.pub"; do
    [ -f "$cand" ] && pubkey=$cand && break
  done
fi
[ -f "$pubkey" ] || die 4 'no SSH public key found (set BUNQUEUE_PROXMOX_SSH_PUBKEY)'
[ ! -e "$run_dir" ] || die 4 "$run_dir already exists; pick another --run-id"
git -C "$repo" rev-parse --git-dir >/dev/null 2>&1 || die 4 "$repo is not a Git checkout"
if [ -z "$tree" ]; then tree=$(git -C "$repo" write-tree) || die 4 'git write-tree failed'; fi
tree_hash=$(git -C "$repo" rev-parse --verify --quiet "$tree^{tree}") || die 4 "not a tree: $tree"
if git -C "$repo" rev-parse --verify --quiet HEAD >/dev/null; then
  git -C "$repo" diff --check HEAD "$tree_hash" >&2 || die 4 "git diff --check HEAD $tree_hash reports whitespace errors"
fi

if [ -n "$vmid_arg" ]; then
  check_vmid_free "$proxmox_host" "$vmid_arg" || die 4 "VMID $vmid_arg already exists or Proxmox unreachable"
  vmid=$vmid_arg
else
  vmid=$(allocate_vmid "$proxmox_host" "$vmid_start") || die 4 "could not allocate free VMID on $proxmox_host"
fi

mkdir -p "$run_dir/$vm_name"
state_dir=$(mktemp -d "${TMPDIR:-/tmp}/bunqueue-proxmox-gate.XXXXXX")
vm_created=0 vm_ip='' finished=0 interrupted=0

cleanup() {
  local rc=$1 copy_note='not-attempted' cleanup_state='none' del_codes=''
  [ "$finished" = 0 ] || return 0
  finished=1
  trap '' INT TERM
  if [ "$vm_created" = 1 ]; then
    if [ -n "$vm_ip" ]; then
      local gopts
      gopts=$(guest_ssh_opts "$proxmox_host")
      if rsync -a -e "ssh $gopts" "bunqueue@$vm_ip:gate-out/" "$run_dir/$vm_name/" >>"$run_dir/cleanup.log" 2>&1 &&
         rsync -a -e "ssh $gopts" "bunqueue@$vm_ip:gate-runner.log" "$run_dir/$vm_name/" >>"$run_dir/cleanup.log" 2>&1; then
        copy_note="copied($vm_name)"
      else
        copy_note="copy-failed($vm_name)"
        [ -f "$run_dir/$vm_name/INFRA" ] || echo 'failed to copy gate-out or gate-runner.log from VM' >"$run_dir/$vm_name/COPY_INFRA"
      fi
    fi
    if [ "$keep" = 1 ]; then
      cleanup_state='kept'
    else
      if del_codes=$(destroy_debian_vm "$proxmox_host" "$vmid" "$run_dir/delete.log"); then
        cleanup_state='deleted'
      else
        cleanup_state='not-deleted'
      fi
    fi
  fi
  {
    echo "cleanup=$cleanup_state"
    echo "cleanup_note=$copy_note; vmid=$vmid"
    [ -z "$del_codes" ] || echo "delete_exit=$vm_name:$del_codes"
    [ "$interrupted" = 0 ] || echo 'interrupted=yes'
    echo "finished=$(date -u +%Y-%m-%dT%H:%M:%SZ)"
  } >>"$run_dir/run.env"
  printf 'machine\tstep\texit\tseconds\tstart_utc\tend_utc\tcommand\n' >"$run_dir/steps.tsv"
  [ ! -f "$run_dir/$vm_name/steps.tsv" ] || awk -v m="$vm_name" 'NR > 1 { print m "\t" $0 }' "$run_dir/$vm_name/steps.tsv" >>"$run_dir/steps.tsv"
  rc=0
  bash "$script_dir/machine-verdict.sh" "$run_dir" >"$run_dir/manifest.md" || rc=$?
  echo "proxmox-gate.sh: exit $rc; manifest artifacts/machines/$run_id/manifest.md"
  rm -rf "$state_dir"
  return "$rc"
}
on_exit() { local rc=$?; trap - EXIT; cleanup "$rc" || rc=$?; exit "$rc"; }
trap on_exit EXIT
trap 'interrupted=1; say "proxmox-gate.sh: interrupted; copying logs and destroying VM $vmid"; exit 130' INT TERM

snapshot="$state_dir/snapshot"
mkdir "$snapshot"
git -C "$repo" archive --format=tar "$tree_hash" >"$state_dir/snapshot.tar" || die 4 'git archive failed'
tar -x -C "$snapshot" -f "$state_dir/snapshot.tar"
hits=$(cd "$snapshot" && find . \( -path ./node_modules -o -path ./artifacts -o -name .git \) -prune -print -o -type f \( \
  -name '.env' -o -name '.env.*' -o -name '*.pem' -o -name '*.key' -o -name '*.p12' -o -name '*.pfx' -o \
  -name 'id_rsa*' -o -name 'id_ed25519*' -o -name 'id_ecdsa*' -o -name '.npmrc' -o -name '.netrc' -o \
  -name '.pypirc' -o -name '*.db' -o -name '*.db-wal' -o -name '*.db-shm' -o -name '*.sqlite' -o \
  -name '*.sqlite3' \) -print | sed 's#^\./##' | LC_ALL=C sort)
while IFS= read -r path; do
  [ -n "$path" ] || continue
  case " $allowed " in *" $path "*) ;; *) die 4 "secret scan blocked $path (--allow-file $path if reviewed)" ;; esac
done <<<"$hits"
bun_version=$(ci_bun_version "$snapshot/.github/workflows/ci.yml")
content_hash=$(bash "$script_dir/machine-steps.sh" --content-hash "$snapshot")
outside=$(git -C "$repo" status --porcelain --untracked-files=all | grep -c -E '^(.[MD]|\?\?)' || true)
pve_ver=$(proxmox_ssh "$proxmox_host" 'pveversion' 2>/dev/null | head -n 1 || echo 'unknown')
{
  echo "run_id=$run_id"
  echo "tree=$tree_hash"
  echo "archive_sha256=$(bash -c 'command -v sha256sum >/dev/null && sha256sum "$1" || shasum -a 256 "$1"' _ "$state_dir/snapshot.tar" | cut -d ' ' -f 1)"
  echo "content_hash=$content_hash"
  echo "files=$(cd "$snapshot" && find . -type f | wc -l | tr -d ' ')"
  echo "distros=debian:13"
  echo "steps=$steps"
  echo "machines=$vm_name"
  echo "arch=amd64"
  echo "bun=$bun_version"
  echo "host=$(uname -s) $(uname -m)"
  echo "hypervisor=Proxmox VE ($pve_ver), vmid=$vmid, cores=$proxmox_cores, mem=${proxmox_memory}MiB"
  echo "head=$(git -C "$repo" rev-parse --short HEAD 2>/dev/null || echo none)"
  echo "outside=$outside unstaged or untracked working-tree paths"
  echo "started=$(date -u +%Y-%m-%dT%H:%M:%SZ)"
} >"$run_dir/run.env"

infra_fail() { say "proxmox-gate.sh: $*"; printf '%s\n' "$*" >"$run_dir/$vm_name/INFRA"; exit 4; }
say "proxmox-gate.sh: run $run_id, tree $tree_hash, Bun $bun_version, Proxmox VM $vm_name (vmid $vmid)"
create_rc=0
create_debian_vm "$proxmox_host" "$vmid" "$vm_name" "$proxmox_image" "$proxmox_storage" \
  "$proxmox_bridge" "$proxmox_cores" "$proxmox_memory" "$proxmox_disk" "$pubkey" \
  >"$run_dir/$vm_name/create.log" 2>&1 || create_rc=$?
if [ "$create_rc" -eq 0 ] || grep -qx "BQ_VM_CREATED=$vmid" "$run_dir/$vm_name/create.log" 2>/dev/null; then
  vm_created=1
fi
[ "$create_rc" -eq 0 ] || infra_fail 'Proxmox VM creation failed (see create.log)'
vm_ip=$(discover_vm_ip "$proxmox_host" "$vmid" "$proxmox_bridge" 180) || infra_fail 'VM IP did not appear within 180s'
say "[$vm_name] booted at $vm_ip; waiting for SSH"
waited=0
while ! guest_ssh "$proxmox_host" "$vm_ip" true >/dev/null 2>&1; do
  sleep 2 && waited=$((waited + 2))
  [ "$waited" -le 180 ] || infra_fail 'SSH did not come up within 180s'
done

guest_ssh "$proxmox_host" "$vm_ip" 'for p in /Users /mnt/mac /var/run/docker.sock; do [ ! -e "$p" ] || exit 1; done; [ -z "${SSH_AUTH_SOCK:-}" ]' \
  >"$run_dir/$vm_name/isolation.txt" 2>&1 || infra_fail 'VM isolation check failed'
guest_ssh "$proxmox_host" "$vm_ip" 'cloud-init status --wait >/dev/null 2>&1 || true; sudo -n apt-get update -qq && sudo -n env DEBIAN_FRONTEND=noninteractive apt-get install -y -qq -o Dpkg::Use-Pty=0 --no-install-recommends ca-certificates curl jq openssl procps rsync unzip' \
  >"$run_dir/$vm_name/apt.log" 2>&1 || infra_fail 'apt-get install failed (see apt.log)'
guest_ssh "$proxmox_host" "$vm_ip" "curl -fsSL https://bun.sh/install | bash -s bun-v$bun_version && test \"\$(\$HOME/.bun/bin/bun --version)\" = $bun_version" \
  >"$run_dir/$vm_name/bun-install.log" 2>&1 || infra_fail "Bun $bun_version install failed (see bun-install.log)"
gopts=$(guest_ssh_opts "$proxmox_host")
rsync -a --delete -e "ssh $gopts" "$snapshot/" "bunqueue@$vm_ip:bunqueue/" >"$run_dir/$vm_name/rsync.log" 2>&1 || infra_fail 'snapshot rsync failed'
rsync -a -e "ssh $gopts" "$script_dir/machine-steps.sh" "bunqueue@$vm_ip:gate/" >>"$run_dir/$vm_name/rsync.log" 2>&1 || infra_fail 'script rsync failed'
rhash=$(guest_ssh "$proxmox_host" "$vm_ip" 'bash gate/machine-steps.sh --content-hash bunqueue') || infra_fail 'remote content hash failed'
printf '%s\n' "$rhash" >"$run_dir/$vm_name/content-hash.txt"
[ "$rhash" = "$content_hash" ] || infra_fail "content hash mismatch: host $content_hash vs VM $rhash"

guest_ssh "$proxmox_host" "$vm_ip" "nohup bash gate/machine-steps.sh --repo bunqueue --out gate-out --steps $steps --bun-version $bun_version >gate-runner.log 2>&1 </dev/null & echo \$! >gate-runner.pid" \
  || infra_fail 'failed to launch machine-steps.sh'
waited=0 seen=0
while :; do
  state=$(guest_ssh "$proxmox_host" "$vm_ip" 'if [ -e gate-out/DONE ]; then echo done; elif kill -0 "$(cat gate-runner.pid 2>/dev/null)" 2>/dev/null; then echo running; else echo dead; fi' 2>/dev/null || echo unreachable)
  new=$(guest_ssh "$proxmox_host" "$vm_ip" "tail -n +$((seen + 1)) gate-out/progress.log 2>/dev/null" 2>/dev/null || true)
  if [ -n "$new" ]; then
    printf '%s\n' "$new" | sed "s/^/[$vm_name] /" >&2
    seen=$((seen + $(printf '%s\n' "$new" | wc -l)))
  fi
  case "$state" in
    done) exit 0 ;;
    dead) infra_fail 'machine-steps.sh exited without DONE' ;;
  esac
  [ "$waited" -lt "$TIMEOUT_SECONDS" ] || infra_fail 'VM gate timed out'
  sleep "$POLL_SECONDS" && waited=$((waited + POLL_SECONDS))
done

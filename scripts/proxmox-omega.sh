#!/usr/bin/env bash
# Runs the full 8-Act Bunqueue Omega Certification Suite on a fresh disposable
# Debian 13 Proxmox KVM VM (--cpu host --balloon 0, destroyed+purged on exit).
set -euo pipefail

if [ "${1:-}" = "-h" ] || [ "${1:-}" = "--help" ]; then
  cat <<'USAGE'
Usage: BUNQUEUE_PROXMOX_HOST=root@<proxmox-host> bash scripts/proxmox-omega.sh [git-ref-or-tree]

Provisions a fresh disposable Debian 13 KVM VM on Proxmox, executes Act 1
(4-language cryptographic polyglot relay) and Acts 2-8 (crash recovery, hostile
sandbox, BullMQ parity, transports/TLS, Workflow/Saga/AgentJournal/MCP/CLI,
2-broker PostgreSQL 19 HA failover, and zero-leak/zero-orphan checks), copies
JSON artifacts to artifacts/omega-certification/, and destroys+purges the VM.
USAGE
  exit 0
fi

REPO="$(cd "$(dirname "$0")/.." && pwd)"
REF="${1:-HEAD}"
HOST="${BUNQUEUE_PROXMOX_HOST:?set BUNQUEUE_PROXMOX_HOST (e.g. root@<proxmox-host>)}"
IMAGE="${BUNQUEUE_PROXMOX_IMAGE:-/var/lib/vz/template/iso/debian-13-genericcloud-amd64.qcow2}"
STORAGE="${BUNQUEUE_PROXMOX_STORAGE:-local-zfs}"
BRIDGE="${BUNQUEUE_PROXMOX_BRIDGE:-vmbr0}"
CORES="${BUNQUEUE_PROXMOX_CORES:-16}"
MEMORY="${BUNQUEUE_PROXMOX_MEMORY:-16384}"
DISK_GB="${BUNQUEUE_PROXMOX_DISK_GB:-60}"
BUN_VERSION="${BUNQUEUE_BUN_VERSION:-$(sed -nE "s/.*BUN_VERSION: *'?([0-9.]+)'?.*/\1/p" "$REPO/.github/workflows/ci.yml" | head -n1)}"
BUN_VERSION="${BUN_VERSION:-1.4.5}"

# Fail fast BEFORE touching Proxmox if ref, Bun version, or whitespace check is invalid.
git -C "$REPO" rev-parse --verify "${REF}^{tree}" >/dev/null 2>&1 || {
  echo "Invalid git ref or tree: $REF" >&2
  exit 2
}
[[ "$BUN_VERSION" =~ ^[0-9]+(\.[0-9]+)*$ ]] || {
  echo "Invalid BUN_VERSION: $BUN_VERSION" >&2
  exit 2
}
git -C "$REPO" diff --check

PUBKEY="${BUNQUEUE_PROXMOX_SSH_PUBKEY:-}"
if [ -z "$PUBKEY" ]; then
  for cand in "$HOME/.ssh/id_ed25519.pub" "$HOME/.ssh/id_rsa.pub"; do
    if [ -f "$cand" ]; then PUBKEY="$cand"; break; fi
  done
fi
test -f "$PUBKEY" || { echo "No SSH pubkey found (set BUNQUEUE_PROXMOX_SSH_PUBKEY)" >&2; exit 4; }

# shellcheck source=/dev/null
source "$REPO/.agents/skills/bunqueue-running-machine-gates/scripts/proxmox-vm.sh"

RUN_TMP=$(mktemp -d /tmp/bq-pve-omega.XXXXXX)
DESTROY_LOG="$RUN_TMP/destroy.log"
RUN_STAMP=$(date -u +"%Y-%m-%dT%H-%M-%SZ")
VMID=""
IP=""
SSH_OPTS=""

cleanup() {
  local rc=$?
  trap - EXIT INT TERM
  if [ -n "$IP" ] && [ -n "$SSH_OPTS" ]; then
    local out_run="$REPO/artifacts/omega-certification/$RUN_STAMP"
    mkdir -p "$out_run"
    rsync -az -e "ssh $SSH_OPTS" "bunqueue@${IP}:/home/bunqueue/omega-out/" "$out_run/" 2>/dev/null || true
    cp -f "$out_run/"*.json "$REPO/artifacts/omega-certification/" 2>/dev/null || true
  fi
  if [ -n "$VMID" ]; then
    echo "=== Destroying and purging VM $VMID ==="
    local codes=""
    local destroy_rc=0
    codes=$(destroy_debian_vm "$HOST" "$VMID" "$DESTROY_LOG") || destroy_rc=$?
    echo "DESTROY_CODES=$codes"
    if [ "$destroy_rc" -ne 0 ]; then
      echo "ERROR: Failed to destroy VM $VMID (rc=$destroy_rc)" >&2
      cat "$DESTROY_LOG" >&2 || true
      rc=6
    fi
    proxmox_ssh "$HOST" "qm list" || true
  fi
  rm -rf "$RUN_TMP"
  exit "$rc"
}
trap cleanup EXIT INT TERM

cat > "$RUN_TMP/remote-omega.sh" <<'REMOTE_EOF'
#!/usr/bin/env bash
set -euo pipefail
export PATH="$HOME/.bun/bin:$HOME/.cargo/bin:/usr/local/go/bin:$PATH"
export GOTOOLCHAIN=auto

tar -xzf /home/bunqueue/snap.tar.gz -C /home/bunqueue/work
rm -f /home/bunqueue/snap.tar.gz
cd /home/bunqueue/work
bun install --frozen-lockfile --ignore-scripts >/dev/null
(cd sdk/typescript && bun run build >/dev/null)
python3 -m pip install --break-system-packages -q msgpack >/dev/null

OUT=/home/bunqueue/omega-out
mkdir -p "$OUT"
export OMEGA_OUT_DIR="$OUT"
export OMEGA_WORK_DIR=/home/bunqueue/work
export OMEGA_REQUIRE_POSTGRES=1

docker run -d --name pg19 -e POSTGRES_USER=bunqueue -e POSTGRES_PASSWORD=bunqueue \
  -e POSTGRES_DB=bunqueue -p 5432:5432 postgres:19.0 >/dev/null
PG_READY=0
for _ in $(seq 1 45); do
  if docker exec pg19 pg_isready -U bunqueue -d bunqueue >/dev/null 2>&1; then
    PG_READY=1
    break
  fi
  sleep 1
done
if [ "$PG_READY" -ne 1 ]; then
  echo "FAIL: PostgreSQL 19.0 failed to become ready" >&2
  docker logs pg19 >&2 || true
  exit 1
fi
export BUNQUEUE_TEST_POSTGRES_URL='postgres://bunqueue:bunqueue@127.0.0.1:5432/bunqueue'

bash scripts/omega/act1-polyglot.sh
bun run scripts/omega/run.ts

ORPHANS=$(pgrep -f 'src/main.ts|omega_s3_proc|hostile-proc|bq-sandbox' | wc -l || true)
echo "ORPHAN_PROCS=$ORPHANS"
echo "{\"orphanProcs\":$ORPHANS}" > "$OUT/orphans.json"
[ "$ORPHANS" -eq 0 ] || { echo "FAIL: Found $ORPHANS orphan processes!" >&2; exit 3; }

docker rm -f pg19 >/dev/null
echo '=== THE BUNQUEUE OMEGA CERTIFICATION: 100% PASS ==='
REMOTE_EOF
bash -n "$RUN_TMP/remote-omega.sh"

VMID=$(allocate_vmid "$HOST" 244)
echo "=== Creating clean Debian 13 KVM VM $VMID for BUNQUEUE OMEGA CERTIFICATION ($REF) ==="
create_debian_vm "$HOST" "$VMID" "bq-omega-${VMID}" "$IMAGE" "$STORAGE" "$BRIDGE" "$CORES" "$MEMORY" "$DISK_GB" "$PUBKEY"

IP=$(discover_vm_ip "$HOST" "$VMID" "$BRIDGE" 180)
SSH_READY=0
for _ in $(seq 1 60); do
  if guest_ssh "$HOST" "$IP" "echo ready" >/dev/null 2>&1; then
    SSH_READY=1
    break
  fi
  sleep 2
done
[ "$SSH_READY" -eq 1 ] || { echo "FAIL: Guest SSH on $IP never became ready" >&2; exit 5; }

guest_ssh "$HOST" "$IP" "
  set -euo pipefail
  sudo cloud-init status --wait >/dev/null 2>&1 || true
  export DEBIAN_FRONTEND=noninteractive
  sudo apt-get update -qq
  sudo apt-get install -y -qq ca-certificates curl unzip openssl rsync docker.io python3 python3-pip golang-go nodejs build-essential pkg-config libssl-dev >/dev/null
  sudo usermod -aG docker bunqueue
  sudo systemctl enable --now docker
  curl -fsSL https://bun.sh/install | bash -s -- bun-v${BUN_VERSION} >/dev/null
  curl -fsSL https://sh.rustup.rs | sh -s -- -y --profile minimal --default-toolchain 1.85.0 >/dev/null
  mkdir -p /home/bunqueue/work /home/bunqueue/omega-out
"

git -C "$REPO" archive --format=tar "$REF" | gzip -1 >"$RUN_TMP/snap.tar.gz"
SSH_OPTS=$(guest_ssh_opts "$HOST")
scp $SSH_OPTS "$RUN_TMP/snap.tar.gz" "bunqueue@${IP}:/home/bunqueue/snap.tar.gz" >/dev/null
scp $SSH_OPTS "$RUN_TMP/remote-omega.sh" "bunqueue@${IP}:/home/bunqueue/remote-omega.sh" >/dev/null

guest_ssh "$HOST" "$IP" "bash /home/bunqueue/remote-omega.sh"
echo "=== OMEGA CERTIFICATION COMPLETE ==="

#!/bin/sh
# bunqueue production-grade installer (macOS, Linux glibc & musl/Alpine)
# Usage: curl -fsSL https://bunqueue.dev/install.sh | sh
#        curl -fsSL https://bunqueue.dev/install.sh | sh -s -- --version 2.9.29
#        curl -fsSL https://bunqueue.dev/install.sh | sudo sh -s -- --systemd
set -eu

REPO="egeominotti/bunqueue"
DOWNLOAD_BASE="${BUNQUEUE_DOWNLOAD_BASE:-https://github.com/$REPO}"
VERSION="${BUNQUEUE_VERSION:-latest}"
BIN_DIR="${BUNQUEUE_INSTALL_DIR:-}"
NO_MODIFY_PATH="${BUNQUEUE_NO_MODIFY_PATH:-0}"
VERIFY_ATTESTATION="${BUNQUEUE_VERIFY_ATTESTATION:-0}"
SYSTEMD_MODE=0
UNINSTALL_MODE=0
DRY_RUN=0
FORCE_INSTALL=0
QUIET=0
TMP_DIR=""
RELOAD_HINT=""

cleanup() {
  if [ -n "$TMP_DIR" ] && [ -d "$TMP_DIR" ]; then
    rm -rf "$TMP_DIR"
  fi
}
trap cleanup EXIT INT TERM HUP

use_color() { [ -t 1 ] && [ -z "${NO_COLOR:-}" ] && [ "${TERM:-}" != "dumb" ]; }

use_truecolor() {
  use_color || return 1
  case "${COLORTERM:-}" in
    truecolor|24bit|TRUECOLOR|24BIT) return 0 ;;
  esac
  case "${TERM_PROGRAM:-}" in
    iTerm.app|WezTerm|ghostty|vscode|Hyper|Alacritty|kitty) return 0 ;;
  esac
  return 1
}

init_palette() {
  if use_truecolor; then
    C_RST="$(printf '\033[0m')"
    C_BOLD="$(printf '\033[1m')"
    C_DIM="$(printf '\033[2m')"
    C_B1="$(printf '\033[38;2;244;114;182m')"
    C_B2="$(printf '\033[38;2;217;70;239m')"
    C_B3="$(printf '\033[38;2;129;140;248m')"
    C_GRN="$(printf '\033[38;2;52;211;153m')"
    C_CYN="$(printf '\033[38;2;56;189;248m')"
    C_AMB="$(printf '\033[38;2;251;191;36m')"
  elif use_color; then
    C_RST="$(printf '\033[0m')"
    C_BOLD="$(printf '\033[1m')"
    C_DIM="$(printf '\033[2m')"
    C_B1="$(printf '\033[35m')"
    C_B2="$(printf '\033[35m')"
    C_B3="$(printf '\033[35m')"
    C_GRN="$(printf '\033[32m')"
    C_CYN="$(printf '\033[36m')"
    C_AMB="$(printf '\033[33m')"
  else
    C_RST=""; C_BOLD=""; C_DIM=""
    C_B1=""; C_B2=""; C_B3=""
    C_GRN=""; C_CYN=""; C_AMB=""
  fi
}

log() { [ "$QUIET" -eq 1 ] && return 0; printf '%s\n' "$*"; }
step() {
  [ "$QUIET" -eq 1 ] && return 0
  printf '  %s✓%s %s%-10s%s %s\n' "$C_GRN" "$C_RST" "$C_DIM" "$1" "$C_RST" "$2"
}
warn() {
  [ "$QUIET" -eq 1 ] && return 0
  printf '  %s!%s %s\n' "$C_AMB" "$C_RST" "$*"
}
die() {
  if [ -t 2 ] && [ -z "${NO_COLOR:-}" ]; then
    printf '\033[1;31mError:\033[0m %s\n' "$*" >&2
  else
    printf 'Error: %s\n' "$*" >&2
  fi
  exit 1
}

print_banner() {
  [ "$QUIET" -eq 1 ] && return 0
  subtitle="$1"
  printf '\n'
  printf '  %s(\\(\\%s\n' "$C_B1" "$C_RST"
  printf '  %s( -.-)%s      %s%sbunqueue installer%s  %s%s%s\n' "$C_B2" "$C_RST" "$C_BOLD" "$C_B1" "$C_RST" "$C_DIM" "$subtitle" "$C_RST"
  printf '  %so_(")(")%s    %sOne queue. Any language.%s\n' "$C_B3" "$C_RST" "$C_DIM" "$C_RST"
  printf '\n'
}

usage() {
  cat <<'EOF'
bunqueue installer (macOS, Linux glibc & musl)

Usage:
  install.sh [options]

Options:
  --version <ver>       Install specific version (e.g. 2.9.29 or v2.9.29, default: latest)
  --bin-dir <dir>       Install directory (default: $HOME/.bunqueue/bin, or /usr/local/bin for --systemd)
  --no-modify-path      Do not edit shell profile files (~/.zshrc, ~/.bashrc, ~/.profile)
  --verify-attestation  Verify GitHub Sigstore build provenance via `gh attestation verify`
  --systemd             Provision hardened Linux systemd service (/etc/bunqueue, /var/lib/bunqueue)
  --uninstall           Remove installed bunqueue binary (with --systemd: remove unit, keep data)
  --dry-run             Print resolved target, URLs, and actions without modifying disk
  -f, --force           Reinstall even when already on the target version
  -q, --quiet           Suppress informational output
  -h, --help            Show this help message

Environment:
  BUNQUEUE_VERSION, BUNQUEUE_INSTALL_DIR, BUNQUEUE_NO_MODIFY_PATH,
  BUNQUEUE_VERIFY_ATTESTATION, BUNQUEUE_DOWNLOAD_BASE
EOF
}

parse_args() {
  while [ "$#" -gt 0 ]; do
    case "$1" in
      --version) [ "$#" -ge 2 ] || die "--version requires a value"; VERSION="$2"; shift 2 ;;
      --version=*) VERSION="${1#*=}"; shift ;;
      --bin-dir) [ "$#" -ge 2 ] || die "--bin-dir requires a value"; BIN_DIR="$2"; shift 2 ;;
      --bin-dir=*) BIN_DIR="${1#*=}"; shift ;;
      --no-modify-path) NO_MODIFY_PATH=1; shift ;;
      --verify-attestation) VERIFY_ATTESTATION=1; shift ;;
      --systemd) SYSTEMD_MODE=1; shift ;;
      --uninstall) UNINSTALL_MODE=1; shift ;;
      --dry-run) DRY_RUN=1; shift ;;
      -f|--force) FORCE_INSTALL=1; shift ;;
      -q|--quiet) QUIET=1; shift ;;
      -h|--help) usage; exit 0 ;;
      *) die "Unknown option: $1 (run with --help)" ;;
    esac
  done
}

validate_version() {
  [ "$VERSION" = "latest" ] && return 0
  clean="${VERSION#v}"
  case "$clean" in
    *[!0-9A-Za-z.-]*|""|*..*|-*|*-) die "Invalid version: $VERSION" ;;
  esac
  if ! printf '%s' "$clean" | grep -Eq '^[0-9]+\.[0-9]+\.[0-9]+(-[0-9A-Za-z.-]+)?$'; then
    die "Invalid version: $VERSION (expected semantic version like 2.9.29)"
  fi
  VERSION="v$clean"
}

validate_base_url() {
  case "$DOWNLOAD_BASE" in
    https://*) ALLOW_HTTP=0 ;;
    http://127.0.0.1:*|http://127.0.0.1|http://localhost:*|http://localhost) ALLOW_HTTP=1 ;;
    *) die "Refusing insecure download base URL: $DOWNLOAD_BASE (HTTPS required)" ;;
  esac
}

detect_platform() {
  raw_os="$(uname -s)"
  raw_arch="$(uname -m)"
  case "$raw_os" in
    Darwin) TARGET_OS="darwin" ;;
    Linux) TARGET_OS="linux" ;;
    *) die "Unsupported OS: $raw_os (use install.ps1 on Windows)" ;;
  esac
  case "$raw_arch" in
    x86_64|amd64) TARGET_ARCH="x64" ;;
    arm64|aarch64) TARGET_ARCH="arm64" ;;
    *) die "Unsupported architecture: $raw_arch (supported: x64, arm64)" ;;
  esac
  if [ "$TARGET_OS" = "darwin" ] && [ "$TARGET_ARCH" = "x64" ]; then
    if [ "$(sysctl -n sysctl.proc_translated 2>/dev/null || printf '0')" = "1" ]; then
      TARGET_ARCH="arm64"
    fi
  fi
  LIBC_SUFFIX=""
  if [ "$TARGET_OS" = "linux" ]; then
    if [ -f /etc/alpine-release ] || (ldd --version 2>&1 || true) | grep -qi musl; then
      LIBC_SUFFIX="-musl"
    elif ls /lib/ld-musl-*.so.1 >/dev/null 2>&1 && ! ls /lib64/ld-linux-*.so.* /lib/ld-linux-*.so.* >/dev/null 2>&1; then
      LIBC_SUFFIX="-musl"
    fi
  fi
  BIN_NAME="bunqueue-${TARGET_OS}-${TARGET_ARCH}${LIBC_SUFFIX}"
  ARCHIVE_NAME="${BIN_NAME}.tar.gz"
}

detect_installed_version() {
  PREV_TAG=""
  if [ -x "$TARGET_BIN" ] && [ ! -d "$TARGET_BIN" ]; then
    raw_ver="$("$TARGET_BIN" --version 2>/dev/null || true)"
    parsed_ver="$(printf '%s' "$raw_ver" | grep -Eo '[0-9]+\.[0-9]+\.[0-9]+(-[0-9A-Za-z.-]+)?' | head -n 1 || true)"
    if [ -n "$parsed_ver" ]; then PREV_TAG="v$parsed_ver"; fi
  fi
}

format_size() {
  bytes="$1"
  if [ "$bytes" -ge 1048576 ]; then
    awk -v b="$bytes" 'BEGIN { printf "%.1f MB", b / 1048576 }'
  elif [ "$bytes" -ge 1024 ]; then
    awk -v b="$bytes" 'BEGIN { printf "%.1f KB", b / 1024 }'
  else
    printf '%s B' "$bytes"
  fi
}

fetch_file() {
  url="$1"; dest="$2"; show_progress="${3:-0}"
  if command -v curl >/dev/null 2>&1; then
    if [ "$show_progress" -eq 1 ] && use_color && [ "$QUIET" -eq 0 ]; then
      if [ "$ALLOW_HTTP" -eq 1 ]; then
        curl -fL -# --retry 3 --retry-delay 1 --connect-timeout 15 --max-time 300 -o "$dest" "$url" || die "Download failed: $url"
      else
        curl -fL -# --proto '=https' --tlsv1.2 --retry 3 --retry-delay 1 --connect-timeout 15 --max-time 300 -o "$dest" "$url" || die "Download failed: $url"
      fi
    else
      if [ "$ALLOW_HTTP" -eq 1 ]; then
        curl -fsSL --retry 3 --retry-delay 1 --connect-timeout 15 --max-time 300 -o "$dest" "$url" || die "Download failed: $url"
      else
        curl -fsSL --proto '=https' --tlsv1.2 --retry 3 --retry-delay 1 --connect-timeout 15 --max-time 300 -o "$dest" "$url" || die "Download failed: $url"
      fi
    fi
  elif command -v wget >/dev/null 2>&1; then
    wget -q -T 30 -O "$dest" "$url" || die "Download failed: $url"
  else
    die "Neither curl nor wget is installed"
  fi
}

resolve_tag() {
  if [ "$VERSION" != "latest" ]; then
    TAG="$VERSION"
    return 0
  fi
  latest_url="${DOWNLOAD_BASE%/}/releases/latest"
  if command -v curl >/dev/null 2>&1; then
    if [ "$ALLOW_HTTP" -eq 1 ]; then
      eff="$(curl -fsSL -I -o /dev/null -w '%{url_effective}' --connect-timeout 15 "$latest_url" 2>/dev/null || true)"
    else
      eff="$(curl -fsSL --proto '=https' --tlsv1.2 -I -o /dev/null -w '%{url_effective}' --connect-timeout 15 "$latest_url" 2>/dev/null || true)"
    fi
  elif command -v wget >/dev/null 2>&1; then
    eff="$(wget --spider -S --max-redirect=5 "$latest_url" 2>&1 | awk '/^[[:space:]]*Location:/ {loc=$2} END {gsub(/\r/,"",loc); print loc}' || true)"
  else
    die "Neither curl nor wget is installed"
  fi
  cand="$(printf '%s' "$eff" | sed -n 's|.*/releases/tag/\(v[0-9][0-9]*\.[0-9][0-9]*\.[0-9][0-9]*[^/?#]*\).*|\1|p')"
  [ -n "$cand" ] || die "Could not resolve latest release tag from $latest_url (pass --version X.Y.Z)"
  TAG="$cand"
}

compute_sha256() {
  file="$1"
  if command -v sha256sum >/dev/null 2>&1; then
    sha256sum "$file" | awk '{print tolower($1)}'
  elif command -v shasum >/dev/null 2>&1; then
    shasum -a 256 "$file" | awk '{print tolower($1)}'
  elif command -v openssl >/dev/null 2>&1; then
    openssl dgst -sha256 "$file" | awk '{print tolower($NF)}'
  else
    die "No SHA-256 tool found (need sha256sum, shasum, or openssl)"
  fi
}

verify_checksum() {
  archive="$1"; sums="$2"
  expected="$(awk -v target="$ARCHIVE_NAME" '$2 == target || $2 == ("*" target) {print tolower($1); exit}' "$sums")"
  [ -n "$expected" ] || die "Missing entry for $ARCHIVE_NAME in SHA256SUMS"
  printf '%s' "$expected" | grep -Eq '^[0-9a-f]{64}$' || die "Malformed SHA-256 digest in SHA256SUMS"
  actual="$(compute_sha256 "$archive")"
  [ "$actual" = "$expected" ] || die "SHA256 checksum mismatch for $ARCHIVE_NAME (expected $expected, got $actual)"
  short_sha="$(printf '%s' "$expected" | cut -c1-8)...$(printf '%s' "$expected" | cut -c59-64)"
  step "Checksum" "sha256 verified ($short_sha)"
}

verify_tar_entries() {
  archive="$1"
  entries="$(tar -tzf "$archive" 2>/dev/null)" || die "Corrupt tar.gz archive"
  count=0
  while IFS= read -r entry; do
    [ -z "$entry" ] && continue
    clean_entry="${entry#./}"
    case "$clean_entry" in
      /*|*..*|*/*|"") die "Refusing archive with unsafe path: $entry" ;;
    esac
    [ "$clean_entry" = "$BIN_NAME" ] || die "Unexpected entry in archive: $entry (expected $BIN_NAME)"
    count=$((count + 1))
  done <<EOF
$entries
EOF
  [ "$count" -eq 1 ] || die "Archive must contain exactly 1 binary entry (found $count)"
}

update_shell_path() {
  RELOAD_HINT=""
  if [ "$SYSTEMD_MODE" -eq 1 ]; then
    return 0
  fi
  case ":${PATH:-}:" in *":$BIN_DIR:"*) return 0 ;; esac
  if [ "$NO_MODIFY_PATH" -eq 1 ]; then
    RELOAD_HINT="export PATH=\"$BIN_DIR:\$PATH\""
    return 0
  fi
  [ -n "${HOME:-}" ] || return 0
  esc_dir="$(printf '%s' "$BIN_DIR" | sed "s/'/'\\\\''/g")"
  sh_name="$(basename "${SHELL:-sh}")"
  case "$sh_name" in
    zsh) rc="$HOME/.zshrc"; display_rc="~/.zshrc"; line="export PATH='${esc_dir}':\$PATH # bunqueue"; reload_cmd="source ~/.zshrc" ;;
    bash) rc="$HOME/.bashrc"; display_rc="~/.bashrc"; line="export PATH='${esc_dir}':\$PATH # bunqueue"; reload_cmd="source ~/.bashrc" ;;
    fish) rc="$HOME/.config/fish/config.fish"; display_rc="~/.config/fish/config.fish"; mkdir -p "$(dirname "$rc")" 2>/dev/null || return 0; line="fish_add_path '${esc_dir}' # bunqueue"; reload_cmd="source ~/.config/fish/config.fish" ;;
    *) rc="$HOME/.profile"; display_rc="~/.profile"; line="export PATH='${esc_dir}':\$PATH # bunqueue"; reload_cmd=". ~/.profile" ;;
  esac
  RELOAD_HINT="$reload_cmd"
  if [ -f "$rc" ] && grep -Fq "# bunqueue" "$rc"; then
    return 0
  fi
  if printf '\n%s\n' "$line" >> "$rc" 2>/dev/null; then
    step "PATH" "added $BIN_DIR to $display_rc"
  else
    warn "Could not update $rc; add $BIN_DIR to your PATH manually."
  fi
}

print_next_steps() {
  [ "$QUIET" -eq 1 ] && return 0
  printf '\n'
  if [ -n "$RELOAD_HINT" ]; then
    printf '  %sReload PATH in this shell:%s\n' "$C_DIM" "$C_RST"
    printf '    %s%s%s\n\n' "$C_CYN" "$RELOAD_HINT" "$C_RST"
  fi
  printf '  %sNext steps:%s\n' "$C_BOLD" "$C_RST"
  printf '    %sbunqueue top --demo%s    %sLive terminal dashboard%s\n' "$C_CYN" "$C_RST" "$C_DIM" "$C_RST"
  printf '    %sbunqueue start%s         %sStart the queue broker%s\n' "$C_CYN" "$C_RST" "$C_DIM" "$C_RST"
  printf '    %sbunqueue update%s        %sSelf-update in one command%s\n' "$C_CYN" "$C_RST" "$C_DIM" "$C_RST"
  printf '\n'
}

render_systemd_unit() {
  cat <<EOF
[Unit]
Description=bunqueue Job Queue Server
Documentation=https://bunqueue.dev/guide/deployment/
After=network-online.target
Wants=network-online.target

[Service]
Type=simple
User=bunqueue
Group=bunqueue
EnvironmentFile=/etc/bunqueue/bunqueue.env
ExecStart=$TARGET_BIN start
Restart=on-failure
RestartSec=3
LimitNOFILE=65536
NoNewPrivileges=true
PrivateTmp=true
ProtectSystem=strict
ProtectHome=true
ReadWritePaths=/var/lib/bunqueue
ProtectKernelTunables=true
ProtectKernelModules=true
ProtectControlGroups=true
RestrictSUIDSGID=true
LockPersonality=true

[Install]
WantedBy=multi-user.target
EOF
}

provision_systemd() {
  [ "$TARGET_OS" = "linux" ] || die "--systemd is supported only on Linux"
  [ "$(id -u)" -eq 0 ] || die "--systemd requires root privileges (re-run with sudo)"
  command -v systemctl >/dev/null 2>&1 || die "systemctl not found"
  if ! id -u bunqueue >/dev/null 2>&1; then
    if command -v useradd >/dev/null 2>&1; then
      useradd --system --home-dir /var/lib/bunqueue --shell /usr/sbin/nologin --user-group bunqueue
    else
      adduser -S -D -H -h /var/lib/bunqueue -s /sbin/nologin bunqueue
    fi
  fi
  install -d -m 0750 -o bunqueue -g bunqueue /var/lib/bunqueue
  install -d -m 0750 -o root -g bunqueue /etc/bunqueue
  if [ ! -f /etc/bunqueue/bunqueue.env ]; then
    token="$(openssl rand -hex 32 2>/dev/null || od -An -tx1 -N32 /dev/urandom | tr -d ' \n')"
    umask 027
    cat > /etc/bunqueue/bunqueue.env <<EOF
HOST=127.0.0.1
TCP_PORT=6789
HTTP_PORT=6790
DATA_PATH=/var/lib/bunqueue/bunqueue.db
LOG_FORMAT=json
AUTH_TOKENS=$token
EOF
    chown root:bunqueue /etc/bunqueue/bunqueue.env
    chmod 0640 /etc/bunqueue/bunqueue.env
    step "Config" "created /etc/bunqueue/bunqueue.env with generated AUTH_TOKENS (0640)"
  else
    step "Config" "preserved existing /etc/bunqueue/bunqueue.env"
  fi
  render_systemd_unit > /etc/systemd/system/bunqueue.service
  chmod 0644 /etc/systemd/system/bunqueue.service
  systemctl daemon-reload
  systemctl enable bunqueue.service
  systemctl restart bunqueue.service
  hc_host="$(awk -F= '/^[[:space:]]*HOST=/{v=$2} END{print v}' /etc/bunqueue/bunqueue.env 2>/dev/null | tr -d ' \r\t"'\''')"
  hc_port="$(awk -F= '/^[[:space:]]*HTTP_PORT=/{v=$2} END{print v}' /etc/bunqueue/bunqueue.env 2>/dev/null | tr -d ' \r\t"'\''')"
  case "$hc_host" in
    ""|"0.0.0.0"|"::") hc_host="127.0.0.1" ;;
  esac
  hc_port="${hc_port:-6790}"
  hc_url="http://${hc_host}:${hc_port}/health"
  hc_ok=0
  for _try in 1 2 3 4 5; do
    if "$TARGET_BIN" healthcheck "$hc_url" >/dev/null 2>&1; then
      hc_ok=1
      break
    fi
    sleep 1
  done
  [ "$hc_ok" -eq 1 ] || die "Healthcheck failed at $hc_url; inspect: journalctl -u bunqueue -n 50"
  step "Systemd" "bunqueue.service enabled, running, and healthy ($hc_url)"
}

do_uninstall() {
  if [ "$SYSTEMD_MODE" -eq 1 ]; then
    [ "$TARGET_OS" = "linux" ] || die "--systemd is supported only on Linux"
    [ "$(id -u)" -eq 0 ] || die "--systemd --uninstall requires root privileges"
    if [ "$DRY_RUN" -eq 1 ]; then
      log "[dry-run] Would stop/disable/remove /etc/systemd/system/bunqueue.service and remove $TARGET_BIN (preserving /var/lib/bunqueue and /etc/bunqueue)"
      return 0
    fi
    systemctl disable --now bunqueue.service 2>/dev/null || true
    rm -f /etc/systemd/system/bunqueue.service
    systemctl daemon-reload 2>/dev/null || true
    step "Systemd" "removed bunqueue.service (preserved /var/lib/bunqueue and /etc/bunqueue)"
  fi
  if [ "$DRY_RUN" -eq 1 ]; then
    log "[dry-run] Would remove $TARGET_BIN"
    return 0
  fi
  rm -f "$TARGET_BIN" "${TARGET_BIN}.prev"
  step "Removed" "$TARGET_BIN"
}

main() {
  parse_args "$@"
  init_palette
  validate_version
  validate_base_url
  detect_platform
  if [ -z "$BIN_DIR" ]; then
    if [ "$SYSTEMD_MODE" -eq 1 ]; then BIN_DIR="/usr/local/bin"; else BIN_DIR="${HOME:-/tmp}/.bunqueue/bin"; fi
  fi
  TARGET_BIN="${BIN_DIR%/}/bunqueue"
  if [ "$UNINSTALL_MODE" -eq 1 ]; then do_uninstall; exit 0; fi
  if [ "$DRY_RUN" -eq 1 ]; then
    TAG_PREVIEW="$VERSION"
    [ "$TAG_PREVIEW" = "latest" ] && TAG_PREVIEW="<latest-release-tag>"
    log "[dry-run] Target:    ${TARGET_OS}/${TARGET_ARCH}${LIBC_SUFFIX} (${ARCHIVE_NAME})"
    log "[dry-run] Tag:       ${TAG_PREVIEW}"
    log "[dry-run] Archive:   ${DOWNLOAD_BASE%/}/releases/download/${TAG_PREVIEW}/${ARCHIVE_NAME}"
    log "[dry-run] Checksums: ${DOWNLOAD_BASE%/}/releases/download/${TAG_PREVIEW}/SHA256SUMS"
    log "[dry-run] Install:   ${TARGET_BIN}"
    if [ "$SYSTEMD_MODE" -eq 1 ]; then
      log "[dry-run] Config:    /etc/bunqueue/bunqueue.env (0640, preserved if present)"
      log "[dry-run] Unit:      /etc/systemd/system/bunqueue.service"
      render_systemd_unit
    fi
    exit 0
  fi

  resolve_tag
  detect_installed_version
  print_banner "${TAG} · ${TARGET_OS}/${TARGET_ARCH}${LIBC_SUFFIX}"

  if [ -n "$PREV_TAG" ] && [ "$PREV_TAG" = "$TAG" ] && [ "$FORCE_INSTALL" -eq 0 ] && [ "$SYSTEMD_MODE" -eq 0 ]; then
    step "Version" "Already up to date (${TAG})"
    step "Installed" "${TARGET_BIN}"
    update_shell_path
    print_next_steps
    exit 0
  fi

  step "Target" "${TARGET_OS}/${TARGET_ARCH}${LIBC_SUFFIX} (${ARCHIVE_NAME})"
  if [ -n "$PREV_TAG" ] && [ "$PREV_TAG" != "$TAG" ]; then
    step "Version" "${PREV_TAG} -> ${TAG}"
  else
    step "Version" "${TAG}"
  fi

  TMP_DIR="$(umask 077 && mktemp -d "${TMPDIR:-/tmp}/bunqueue-install.XXXXXX")"
  archive_path="$TMP_DIR/$ARCHIVE_NAME"
  sums_path="$TMP_DIR/SHA256SUMS"
  t_start="$(date +%s)"
  fetch_file "${DOWNLOAD_BASE%/}/releases/download/${TAG}/${ARCHIVE_NAME}" "$archive_path" 1
  t_end="$(date +%s)"
  dl_secs=$((t_end - t_start))
  dl_bytes="$(wc -c < "$archive_path" | tr -d '[:space:]')"
  step "Download" "$(format_size "$dl_bytes") in ${dl_secs}s"
  fetch_file "${DOWNLOAD_BASE%/}/releases/download/${TAG}/SHA256SUMS" "$sums_path" 0
  verify_checksum "$archive_path" "$sums_path"

  if [ "$VERIFY_ATTESTATION" -eq 1 ]; then
    command -v gh >/dev/null 2>&1 || die "--verify-attestation requires GitHub CLI (gh)"
    gh attestation verify "$archive_path" --repo "$REPO" >/dev/null || die "Sigstore attestation verification failed"
    step "Provenance" "GitHub Sigstore attestation verified"
  fi

  verify_tar_entries "$archive_path"
  tar -xzf "$archive_path" -C "$TMP_DIR"
  staged_bin="$TMP_DIR/$BIN_NAME"
  [ ! -L "$staged_bin" ] && [ -f "$staged_bin" ] || die "Extracted entry is missing or not a regular file: $BIN_NAME"
  chmod 0755 "$staged_bin"
  if ! ver_out="$("$staged_bin" --version 2>&1)"; then
    if printf '%s' "$ver_out" | grep -qiE 'libstdc\+\+|libgcc|error loading shared'; then
      die "Smoke check failed (missing C++ runtime library: $ver_out). On Alpine run: apk add --no-cache libgcc libstdc++ ; on Debian/Ubuntu run: apt-get install -y libstdc++6"
    fi
    die "Smoke check failed: extracted binary could not run --version ($ver_out)"
  fi

  if [ "$SYSTEMD_MODE" -eq 1 ]; then
    install -d -m 0755 "$BIN_DIR"
  else
    mkdir -p "$BIN_DIR"
  fi
  tmp_target="${TARGET_BIN}.tmp.$$"
  backup="${TARGET_BIN}.prev"
  cp "$staged_bin" "$tmp_target"
  chmod 0755 "$tmp_target"
  had_prev=0
  if [ -f "$TARGET_BIN" ]; then cp -p "$TARGET_BIN" "$backup"; had_prev=1; fi
  mv -f "$tmp_target" "$TARGET_BIN"
  if ! "$TARGET_BIN" --version >/dev/null 2>&1; then
    if [ "$had_prev" -eq 1 ]; then mv -f "$backup" "$TARGET_BIN"; else rm -f "$TARGET_BIN"; fi
    die "Post-install smoke check failed; restored previous binary"
  fi
  rm -f "$backup"
  step "Installed" "$ver_out -> $TARGET_BIN"
  update_shell_path
  if [ "$SYSTEMD_MODE" -eq 1 ]; then provision_systemd; fi
  print_next_steps
}

main "$@"

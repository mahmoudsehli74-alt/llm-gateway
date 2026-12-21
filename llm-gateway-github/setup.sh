#!/usr/bin/env bash
# LLM API Gateway — one-command Linux setup & build script.
#
# Usage:  sudo bash setup.sh [--no-start]
#
# What it does:
#   1. Installs the Go toolchain if it is missing (Linux amd64/arm64).
#   2. Builds a single static, stripped binary (CGO disabled).
#   3. Installs it to /opt/llm-gateway with a dedicated system user.
#   4. Installs the systemd unit and starts the service.
#   5. On FIRST install only, copies config.example.json (or config.json)
#      to /opt/llm-gateway/config.json — an existing config.json with your
#      API keys is NEVER overwritten.
set -euo pipefail

APP="llm-gateway"
INSTALL_DIR="${LLMGW_INSTALL_DIR:-/opt/${APP}}"
SERVICE_USER="llmgw"
GO_VERSION="1.22.6"
START=1
[[ "${1:-}" == "--no-start" ]] && START=0

log() { printf '\033[1;34m==>\033[0m %s\n' "$*"; }
die() { printf '\033[1;31mERROR:\033[0m %s\n' "$*" >&2; exit 1; }

[[ $EUID -ne 0 ]] && die "run as root: sudo bash setup.sh"

SRC_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
[[ -f "$SRC_DIR/go.mod" ]] || die "go.mod not found next to setup.sh — run from the source tree"

# Sample config: prefer config.example.json, fall back to config.json.
SAMPLE_CONFIG="$SRC_DIR/config.example.json"
[[ -f "$SAMPLE_CONFIG" ]] || SAMPLE_CONFIG="$SRC_DIR/config.json"
[[ -f "$SAMPLE_CONFIG" ]] || die "neither config.example.json nor config.json found next to setup.sh"

# --- 1. Ensure Go toolchain ---------------------------------------------------
if ! command -v go >/dev/null 2>&1; then
  log "Go not found — installing Go ${GO_VERSION}"
  case "$(uname -m)" in
    x86_64)        GO_ARCH="amd64" ;;
    aarch64|arm64) GO_ARCH="arm64" ;;
    *)             die "unsupported architecture: $(uname -m)" ;;
  esac
  command -v curl >/dev/null 2>&1 || die "curl is required to download Go (apt-get install -y curl)"
  tmp="$(mktemp -d)"
  curl -fsSL "https://go.dev/dl/go${GO_VERSION}.linux-${GO_ARCH}.tar.gz" -o "$tmp/go.tgz"
  rm -rf /usr/local/go
  tar -C /usr/local -xzf "$tmp/go.tgz"
  rm -rf "$tmp"
  export PATH="/usr/local/go/bin:$PATH"
fi
log "Go version: $(go version)"

# --- 2. Build static binary ---------------------------------------------------
log "Building ${APP} (static, stripped)"
(
  cd "$SRC_DIR"
  export CGO_ENABLED=0 GOOS=linux
  go build -trimpath -ldflags="-s -w" -o "${APP}" .
)
log "Binary built: $(du -h "$SRC_DIR/${APP}" | cut -f1)"

# --- 3. Install ---------------------------------------------------------------
id "$SERVICE_USER" >/dev/null 2>&1 || \
  useradd --system --no-create-home --shell /usr/sbin/nologin "$SERVICE_USER"
mkdir -p "$INSTALL_DIR"
install -m 0755 "$SRC_DIR/${APP}" "$INSTALL_DIR/${APP}"
if [[ ! -f "$INSTALL_DIR/config.json" ]]; then
  install -m 0640 "$SAMPLE_CONFIG" "$INSTALL_DIR/config.json"
  log "Config installed from $(basename "$SAMPLE_CONFIG") — EDIT IT: add your API keys"
else
  log "Existing $INSTALL_DIR/config.json kept (your API keys are never overwritten)"
fi
install -m 0644 "$SRC_DIR/${APP}.service" "/etc/systemd/system/${APP}.service"
chown -R "${SERVICE_USER}:${SERVICE_USER}" "$INSTALL_DIR"

# --- 4. systemd ---------------------------------------------------------------
if command -v systemctl >/dev/null 2>&1 && [[ -d /run/systemd/system ]] \
   && [[ "$(cat /proc/1/comm 2>/dev/null || true)" == "systemd" ]]; then
  systemctl daemon-reload
  systemctl enable "$APP" >/dev/null
  if [[ "$START" == "1" ]]; then
    systemctl restart "$APP"
    sleep 1
    systemctl --no-pager status "$APP" || true
  fi
else
  log "systemd not running — unit file installed, service not started here"
fi

log "Done. Next steps:"
echo "  1. Edit $INSTALL_DIR/config.json  (add API keys)"
echo "  2. sudo systemctl restart $APP"
echo "  3. curl http://127.0.0.1:8080/healthz"
echo "  4. curl http://127.0.0.1:8080/v1/status"
echo "  5. Web UI: http://127.0.0.1:8080/ui  (no login required)"

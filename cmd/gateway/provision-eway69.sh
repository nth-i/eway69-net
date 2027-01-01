#!/usr/bin/env bash
set -euo pipefail


# Zero-Touch Provisioning Script (provision-eway69.sh)
#Embed this script into your OS golden image (e.g., Raspberry Pi OS, Ubuntu Core, or Debian preseed) or run it via #cloud-init. When the box powers on at a remote site, it installs the binary, runs one-time mTLS enrollment if not already #enrolled, and hands control to systemd.

# --- Configuration (Injected via factory image or DHCP/cloud-init) ---
EWAY_VERSION="v1.4.2"
CONTROL_URL="https://eway69.net"
PUB_KEY_HEX="9f86d081884c7d659a2feaa0c55ad015a3bf4f1b2b0b822cd15d6c15b0f00a08"
ENROLL_TOKEN_FILE="/boot/firmware/eway69-enroll.token"

STATE_DIR="/var/lib/eway69"
CONFIG_DIR="/etc/eway69"
BIN_PATH="/usr/local/bin/eway69-gateway"

# 1. Create dedicated unprivileged system user
if ! id -u eway69 >/dev/null 2>&1; then
    useradd --system --no-create-home --shell /usr/sbin/nologin eway69
fi

mkdir -p "$STATE_DIR" "$CONFIG_DIR"
chown -R eway69:eway69 "$STATE_DIR" "$CONFIG_DIR"
chmod 0700 "$STATE_DIR"

# 2. Fetch and verify initial binary if not baked into image
if [ ! -f "$BIN_PATH" ]; then
    ARCH=$(uname -m)
    case "$ARCH" in
        x86_64)  GOARCH="amd64" ;;
        aarch64) GOARCH="arm64" ;;
        *) echo "Unsupported arch: $ARCH"; exit 1 ;;
    esac

    TMP_BIN=$(mktemp)
    curl -fsSL "https://eway69.net{EWAY_VERSION}/eway69-gateway-linux-${GOARCH}" -o "$TMP_BIN"
    curl -fsSL "https://eway69.net{EWAY_VERSION}/eway69-gateway-linux-${GOARCH}.sha256" -o "${TMP_BIN}.sha256"

    echo "$(cat "${TMP_BIN}.sha256")  $TMP_BIN" | sha256sum -c -
    install -m 0755 -o eway69 -g eway69 "$TMP_BIN" "$BIN_PATH"
    rm -f "$TMP_BIN" "${TMP_BIN}.sha256"
fi

# 3. Write immutable root public key for manifest/binary verification
echo "$PUB_KEY_HEX" > "${CONFIG_DIR}/root_ed25519.pub"
chown eway69:eway69 "${CONFIG_DIR}/root_ed25519.pub"
chmod 0644 "${CONFIG_DIR}/root_ed25519.pub"

# 4. One-Time Zero-Touch Enrollment (exchanges bootstrap token for mTLS cert + encrypted secrets)
if [ ! -f "${STATE_DIR}/secrets.enc" ]; then
    if [ ! -f "$ENROLL_TOKEN_FILE" ]; then
        echo "Waiting for enrollment token at $ENROLL_TOKEN_FILE..."
        exit 1
    fi

    TOKEN=$(tr -d '[:space:]' < "$ENROLL_TOKEN_FILE")
    sudo -u eway69 "$BIN_PATH" enroll \
        --control-url "$CONTROL_URL" \
        --token "$TOKEN" \
        --state-dir "$STATE_DIR" \
        --pub-key "${CONFIG_DIR}/root_ed25519.pub"

    # Shred single-use bootstrap token after successful mTLS identity creation
    shred -u "$ENROLL_TOKEN_FILE"
fi

# 5. Enable and start systemd supervisor
systemctl daemon-reload
systemctl enable --now eway69-gateway.service
echo "eway69-net edge gateway provisioned and active."

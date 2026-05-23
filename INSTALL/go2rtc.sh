#!/bin/bash
# go2rtc installer for Shinobi
# Supports: Debian, Ubuntu, Rocky Linux, AlmaLinux
# https://github.com/AlexxIT/go2rtc

echo "========================================================="
echo "==        go2rtc Installer for Shinobi                =="
echo "========================================================="

# --- Detect OS ---
if [ -f /etc/os-release ]; then
    . /etc/os-release
    DISTRO_ID=$(echo "$ID" | tr '[:upper:]' '[:lower:]')
    DISTRO_ID_LIKE=$(echo "${ID_LIKE:-}" | tr '[:upper:]' '[:lower:]')
else
    DISTRO_ID=""
    DISTRO_ID_LIKE=""
fi

is_debian_like=false
is_redhat_like=false

case "$DISTRO_ID" in
    debian|ubuntu|linuxmint|raspbian)
        is_debian_like=true ;;
    rocky|almalinux|rhel|centos|fedora)
        is_redhat_like=true ;;
    *)
        # Check ID_LIKE as a fallback
        if echo "$DISTRO_ID_LIKE" | grep -qE '(debian|ubuntu)'; then
            is_debian_like=true
        elif echo "$DISTRO_ID_LIKE" | grep -qE '(rhel|centos|fedora)'; then
            is_redhat_like=true
        fi ;;
esac

if [ "$is_debian_like" = false ] && [ "$is_redhat_like" = false ]; then
    echo "ERROR: Unsupported OS: ${PRETTY_NAME:-$DISTRO_ID}"
    echo "This installer supports: Debian, Ubuntu, Rocky Linux, AlmaLinux."
    exit 1
fi

echo "Detected OS: ${PRETTY_NAME:-$DISTRO_ID}"

# --- Detect architecture ---
ARCH=$(uname -m)
case "$ARCH" in
    x86_64)         GO2RTC_ARCH="amd64" ;;
    aarch64|arm64)  GO2RTC_ARCH="arm64" ;;
    armv7l|armv6l)  GO2RTC_ARCH="arm" ;;
    *)
        echo "ERROR: Unsupported architecture: $ARCH"
        exit 1 ;;
esac

echo "Architecture: $ARCH -> go2rtc binary: go2rtc_linux_$GO2RTC_ARCH"

# --- Install curl if missing ---
if ! command -v curl &>/dev/null; then
    echo "Installing curl..."
    if [ "$is_debian_like" = true ]; then
        sudo apt-get install -y curl
    else
        sudo dnf install -y curl
    fi
fi

# --- Check if go2rtc is already installed ---
GO2RTC_BIN="/usr/local/bin/go2rtc"
if [ -x "$GO2RTC_BIN" ]; then
    CURRENT_VER=$("$GO2RTC_BIN" --version 2>&1 | head -n1 || echo "unknown")
    echo "go2rtc is already installed: $CURRENT_VER"
    echo "Reinstalling..."
fi

# --- Fetch latest release version ---
echo "Fetching latest go2rtc release..."
LATEST_VERSION=$(curl -fsSL "https://api.github.com/repos/AlexxIT/go2rtc/releases/latest" \
    | grep '"tag_name"' | head -1 | sed 's/.*"tag_name": *"\(.*\)".*/\1/')

if [ -z "$LATEST_VERSION" ]; then
    echo "ERROR: Could not fetch latest go2rtc version from GitHub."
    exit 1
fi

echo "Latest version: $LATEST_VERSION"

# --- Download binary ---
DOWNLOAD_URL="https://github.com/AlexxIT/go2rtc/releases/download/${LATEST_VERSION}/go2rtc_linux_${GO2RTC_ARCH}"
echo "Downloading from: $DOWNLOAD_URL"

TMP_BIN=$(mktemp)
if ! curl -fsSL -o "$TMP_BIN" "$DOWNLOAD_URL"; then
    echo "ERROR: Download failed."
    rm -f "$TMP_BIN"
    exit 1
fi

sudo install -o root -g root -m 0755 "$TMP_BIN" "$GO2RTC_BIN"
rm -f "$TMP_BIN"

echo "go2rtc installed to $GO2RTC_BIN"
"$GO2RTC_BIN" --version 2>&1 | head -n1 || true

# --- Create default config if missing ---
GO2RTC_CONFIG="/etc/go2rtc.yaml"
if [ ! -f "$GO2RTC_CONFIG" ]; then
    echo "Creating default config at $GO2RTC_CONFIG..."
    sudo tee "$GO2RTC_CONFIG" > /dev/null <<'EOF'
api:
  listen: ":1984"

webrtc:
  listen: ":8555/tcp"
  candidates:
    - stun:8555
EOF
fi

# --- Create systemd service ---
SYSTEMD_SERVICE="/etc/systemd/system/go2rtc.service"
echo "Creating systemd service at $SYSTEMD_SERVICE..."

sudo tee "$SYSTEMD_SERVICE" > /dev/null <<EOF
[Unit]
Description=go2rtc - WebRTC bridge for Shinobi two-way audio
Documentation=https://github.com/AlexxIT/go2rtc
After=network.target

[Service]
ExecStart=$GO2RTC_BIN -config $GO2RTC_CONFIG
Restart=always
RestartSec=5
User=root

[Install]
WantedBy=multi-user.target
EOF

# --- Enable and start service ---
echo "Enabling and starting go2rtc service..."
sudo systemctl daemon-reload
sudo systemctl enable go2rtc
sudo systemctl restart go2rtc

# --- Verify ---
sleep 2
if systemctl is-active --quiet go2rtc; then
    echo "========================================================="
    echo "go2rtc is running on port 1984."
    echo "Enable it in Shinobi by adding to conf.json:"
    echo '  "go2rtc": { "enabled": true, "host": "localhost", "port": 1984 }'
    echo "========================================================="
else
    echo "WARNING: go2rtc service did not start. Check: journalctl -u go2rtc"
    exit 1
fi

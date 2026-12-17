#!/bin/bash
set -euo pipefail

LABEL="com.raj.crypto-v2.desk"
SRC_PLIST="/Users/raj/Desktop/Crypto/launchagents/${LABEL}.plist"
DST_DIR="${HOME}/Library/LaunchAgents"
DST_PLIST="${DST_DIR}/${LABEL}.plist"
DOMAIN="gui/$(id -u)"

mkdir -p "${DST_DIR}"
cp "${SRC_PLIST}" "${DST_PLIST}"
xattr -c "${DST_PLIST}" 2>/dev/null || true
chmod 644 "${DST_PLIST}"
plutil -lint "${DST_PLIST}"

if launchctl print "${DOMAIN}/${LABEL}" >/dev/null 2>&1; then
  launchctl bootout "${DOMAIN}/${LABEL}" || true
  for _ in 1 2 3 4 5 6 7 8 9 10; do
    if ! launchctl print "${DOMAIN}/${LABEL}" >/dev/null 2>&1; then
      break
    fi
    sleep 1
  done
fi

launchctl enable "${DOMAIN}/${LABEL}" || true

if ! launchctl bootstrap "${DOMAIN}" "${DST_PLIST}"; then
  echo "Bootstrap failed. Diagnostic state:"
  ls -la@ "${DST_PLIST}"
  launchctl print-disabled "${DOMAIN}" | grep -i "crypto" || true
  exit 1
fi

launchctl kickstart -k "${DOMAIN}/${LABEL}"
sleep 2
launchctl print "${DOMAIN}/${LABEL}" | grep -E "state =|pid =|CRYPTO_DESK_LAUNCHAGENT|path =" || true

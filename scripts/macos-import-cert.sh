#!/bin/bash
# Import the Developer ID certificate into a temporary keychain on a CI runner,
# for macos-sign.sh.
#
# Required environment variables:
#   MACOS_CERTIFICATE          - base64 of the .p12
#   MACOS_CERTIFICATE_PASSWORD - its password
#
# Usage: ./scripts/macos-import-cert.sh <temp-dir>
set -euo pipefail

TEMP_DIR="${1:?Usage: macos-import-cert.sh <temp-dir>}"
KEYCHAIN_PATH="$TEMP_DIR/signing.keychain-db"
KEYCHAIN_PASSWORD="$(openssl rand -base64 32)"

echo "$MACOS_CERTIFICATE" | base64 --decode > "$TEMP_DIR/certificate.p12"
security create-keychain -p "$KEYCHAIN_PASSWORD" "$KEYCHAIN_PATH"
security set-keychain-settings -lut 21600 "$KEYCHAIN_PATH"
security unlock-keychain -p "$KEYCHAIN_PASSWORD" "$KEYCHAIN_PATH"
security import "$TEMP_DIR/certificate.p12" -P "$MACOS_CERTIFICATE_PASSWORD" \
    -A -t cert -f pkcs12 -k "$KEYCHAIN_PATH"
security set-key-partition-list -S apple-tool:,apple: -k "$KEYCHAIN_PASSWORD" "$KEYCHAIN_PATH"
security list-keychains -d user -s "$KEYCHAIN_PATH" login.keychain
rm "$TEMP_DIR/certificate.p12"

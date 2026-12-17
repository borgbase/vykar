#!/bin/bash
# Assemble "Vykar Backup.app" in a cargo release directory from the vykar-gui
# and vykar binaries built there.
#
# Usage: ./scripts/build-macos-app.sh <release-dir>
#
# Requires rsvg-convert (brew install librsvg).
set -euo pipefail

RELEASE_DIR="${1:?Usage: build-macos-app.sh <release-dir>}"
REPO_ROOT="$(cd "$(dirname "$0")/.." && pwd)"
APP_BUNDLE="${RELEASE_DIR}/Vykar Backup.app"

mkdir -p "${APP_BUNDLE}/Contents/MacOS" "${APP_BUNDLE}/Contents/Resources"
cp "${REPO_ROOT}/crates/vykar-gui/macos/Info.plist" "${APP_BUNDLE}/Contents/"
cp "${RELEASE_DIR}/vykar-gui" "${APP_BUNDLE}/Contents/MacOS/"
# The CLI ships inside the bundle as well. macOS only grants Full Disk
# Access reliably to bundled executables, so scheduled launchd jobs must
# invoke .../Vykar Backup.app/Contents/MacOS/vykar rather than a bare
# binary on PATH. See docs/src/content/docs/daemon.md.
cp "${RELEASE_DIR}/vykar" "${APP_BUNDLE}/Contents/MacOS/"
"${REPO_ROOT}/crates/vykar-gui/macos/create-icns.sh" \
    "${REPO_ROOT}/docs/public/images/logo-colored-gradient.svg" \
    "${APP_BUNDLE}/Contents/Resources/AppIcon.icns"

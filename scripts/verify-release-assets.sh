#!/bin/bash
# Check the desktop downloads of a release before it is published. Their
# filenames are linked from the website via releases/latest/download/.
#
# Usage: ./scripts/verify-release-assets.sh <dist-dir>
#
# Environment:
#   FULL_RELEASE          - true: every platform must be present
#   LINUX, MACOS, WINDOWS - otherwise a platform is checked when its value is "success"
#   IS_STABLE             - true: the AppImage must come with a .zsync
set -euo pipefail

cd "${1:?Usage: verify-release-assets.sh <dist-dir>}"

fail() { echo "Error: $*" >&2; exit 1; }
wanted() { [[ "${FULL_RELEASE:-}" == true || "$1" == success ]]; }

if wanted "${LINUX:-}"; then
    [ -s Vykar-Linux-x86_64.AppImage ] || fail "Vykar-Linux-x86_64.AppImage missing"
    if [[ "${IS_STABLE:-}" == true ]]; then
        [ -s Vykar-Linux-x86_64.AppImage.zsync ] || fail "Vykar-Linux-x86_64.AppImage.zsync missing"
    fi
    tar tzf vykar-gui-*.tar.gz | grep -Fx vykar-gui > /dev/null || fail "vykar-gui tarball lacks vykar-gui"
fi
if wanted "${MACOS:-}"; then
    unzip -tq Vykar-macOS-arm64.zip
    binaries=$(unzip -Z1 Vykar-macOS-arm64.zip | grep '^Vykar Backup[.]app/Contents/MacOS/.' | sort)
    [ "$binaries" = "$(printf '%s\n' "Vykar Backup.app/Contents/MacOS/"{vykar,vykar-gui})" ] \
        || fail "Vykar-macOS-arm64.zip: unexpected binaries in Contents/MacOS: $binaries"
fi
if wanted "${WINDOWS:-}"; then
    [ -s Vykar-Windows-x64.exe ] || fail "Vykar-Windows-x64.exe missing"
    [ "$(unzip -Z1 vykar-*-pc-windows-msvc.zip | sort)" = "$(printf '%s\n' vykar-server.exe vykar.exe)" ] \
        || fail "Windows zip must hold exactly vykar.exe and vykar-server.exe"
fi

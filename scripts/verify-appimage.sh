#!/bin/bash
# Check a built vykar-gui AppImage: update information, the AppDir contract,
# the embedded version, and that no GPU/driver library got bundled.
#
# Usage: ./scripts/verify-appimage.sh <AppImage>
#
# Reads LDAI_VERSION and, when set, LDAI_UPDATE_INFORMATION: the values
# build-appimage.sh built with. In CI, set APPIMAGE_EXTRACT_AND_RUN=1.
set -euo pipefail

APPIMAGE="$(realpath "${1:?Usage: verify-appimage.sh <AppImage>}")"
: "${LDAI_VERSION:?LDAI_VERSION is not set}"

fail() { echo "Error: $*" >&2; exit 1; }

chmod +x "$APPIMAGE"
if [ -n "${LDAI_UPDATE_INFORMATION:-}" ]; then
    # With APPIMAGE_EXTRACT_AND_RUN set, the runtime starts the app instead of printing this.
    info="$(env -u APPIMAGE_EXTRACT_AND_RUN "$APPIMAGE" --appimage-updateinformation)"
    [ "$info" = "$LDAI_UPDATE_INFORMATION" ] \
        || fail "update information differs from LDAI_UPDATE_INFORMATION"
    [ -s "${APPIMAGE}.zsync" ] || fail "no .zsync next to the AppImage"
fi

WORKDIR="$(mktemp -d)"
trap 'rm -rf "$WORKDIR"' EXIT
cd "$WORKDIR"
"$APPIMAGE" --appimage-extract > /dev/null
ROOT=squashfs-root

# AppDir contract
[ -x "$ROOT/AppRun" ] || fail "AppRun missing"
[ -f "$ROOT/vykar-gui.desktop" ] || fail "vykar-gui.desktop missing"
grep -qFx "X-AppImage-Version=${LDAI_VERSION}" "$ROOT/vykar-gui.desktop" \
    || fail "desktop file does not carry X-AppImage-Version=${LDAI_VERSION}"
[ -f "$ROOT/vykar-gui.png" ] || fail "vykar-gui.png missing"
[ -x "$ROOT/usr/bin/vykar-gui" ] || fail "usr/bin/vykar-gui missing"

# Must-not-bundle: GPU/driver libs come from the host.
for lib in libGL libEGL libvulkan libdrm; do
    if compgen -G "$ROOT/usr/lib/${lib}.so*" > /dev/null; then
        fail "${lib} is bundled"
    fi
done
echo "AppImage OK: $APPIMAGE"

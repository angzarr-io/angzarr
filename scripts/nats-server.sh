#!/usr/bin/env bash
# Fetch the pinned nats-server (crates/angzarr-bus-nats/nats-server.pin) into
# target/nats-server/<version>/nats-server, its archive checked against the
# pinned SHA-256: the NATS adapter's tests spawn it. Repo-local, never a
# system install; CI runs this same script (`just nats-server`). Nothing is
# fetched when the pinned binary is there already.
#   scripts/nats-server.sh
set -euo pipefail
cd "$(dirname "$0")/.."
pin=crates/angzarr-bus-nats/nats-server.pin
version=$(sed -n 's/^version=//p' "$pin")
case "$(uname -s)-$(uname -m)" in
  Linux-x86_64) platform=linux-amd64 ;;
  Linux-aarch64 | Linux-arm64) platform=linux-arm64 ;;
  Darwin-x86_64) platform=darwin-amd64 ;;
  Darwin-arm64) platform=darwin-arm64 ;;
  *) echo "FAIL nats-server: no pinned build for $(uname -s)-$(uname -m)" >&2; exit 1 ;;
esac
sha=$(sed -n "s/^sha256-$platform=//p" "$pin")
[ -n "$version" ] && [ -n "$sha" ] || { echo "FAIL nats-server: $pin names no $platform build" >&2; exit 1; }
dir=target/nats-server/$version
if [ -x "$dir/nats-server" ]; then
  echo "ok   nats-server $version (there)"
  exit 0
fi
name=nats-server-$version-$platform
mkdir -p target
work=$(mktemp -d target/nats-server-fetch.XXXXXX)
trap 'rm -rf "$work"' EXIT
curl -fsSL --retry 3 -o "$work/$name.tar.gz" \
  "https://github.com/nats-io/nats-server/releases/download/$version/$name.tar.gz"
if command -v sha256sum >/dev/null; then
  got=$(sha256sum "$work/$name.tar.gz" | cut -d' ' -f1)
else
  got=$(shasum -a 256 "$work/$name.tar.gz" | cut -d' ' -f1)
fi
[ "$got" = "$sha" ] || { echo "FAIL nats-server: $name.tar.gz is $got, the pin says $sha" >&2; exit 1; }
tar -xzf "$work/$name.tar.gz" -C "$work" "$name/nats-server"
mkdir -p "$dir"
mv "$work/$name/nats-server" "$dir/nats-server"
echo "ok   nats-server $version (fetched)"

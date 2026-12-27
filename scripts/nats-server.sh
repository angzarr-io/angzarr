#!/usr/bin/env bash
# Fetch the pinned nats-server (crates/angzarr-bus-nats/nats-server.pin) into
# target/nats-server/<version>/nats-server, its archive checked against the
# pinned SHA-256: the tests of the NATS adapter and of
# angzarr-embedded-conformance spawn it. Repo-local, never a system install.
# Nothing is fetched when the pinned binary is there already, here or in a
# directory above (where the tests look too): a scratch tree
# under the checkout (the hooks' staged tree, under target/) uses the
# checkout's, and one that has none fetches into the outermost checkout above
# it holding the pin, so the throwaway tree never holds the only copy.
#
#   scripts/nats-server.sh                  fetch it (`just nats-server`)
#   scripts/nats-server.sh --for PACKAGE... the test gates' setup (the
#                                           justfile's `test_setup`): fetch it
#                                           when the packages tested include
#                                           either of the two or are
#                                           `--workspace`, saying nothing when
#                                           it is there
#
# A failure prints one line naming the cause, last, and exits 1.
set -euo pipefail
cd "$(dirname "$0")/.."
root=$(pwd)
pin=crates/angzarr-bus-nats/nats-server.pin
version=$(sed -n 's/^version=//p' "$pin")

quiet=
if [ "${1:-}" = --for ]; then
  shift
  case " $* " in
    *" --workspace "* | *" angzarr-bus-nats "* | *" angzarr-embedded-conformance "*) quiet=1 ;;
    *) exit 0 ;;
  esac
fi

die() {
  if [ -n "$quiet" ]; then
    echo "nats-server $version could not be fetched: $1 (the tests spawn it; see scripts/nats-server.sh)" >&2
  else
    echo "FAIL nats-server: $version could not be fetched: $1" >&2
  fi
  exit 1
}

case "$(uname -s)-$(uname -m)" in
  Linux-x86_64) platform=linux-amd64 ;;
  Linux-aarch64 | Linux-arm64) platform=linux-arm64 ;;
  Darwin-x86_64) platform=darwin-amd64 ;;
  Darwin-arm64) platform=darwin-arm64 ;;
  *) die "no pinned build for $(uname -s)-$(uname -m)" ;;
esac
sha=$(sed -n "s/^sha256-$platform=//p" "$pin")
[ -n "$version" ] && [ -n "$sha" ] || die "$pin names no $platform build"

# There already, here or above; else where to put it: the outermost directory
# from here up holding the pin.
home=$root
dir=$root
while :; do
  if [ -x "$dir/target/nats-server/$version/nats-server" ]; then
    [ -n "$quiet" ] || echo "ok   nats-server $version (there)"
    exit 0
  fi
  [ -f "$dir/$pin" ] && home=$dir
  [ "$dir" != / ] || break
  dir=$(dirname "$dir")
done

name=nats-server-$version-$platform
mkdir -p "$home/target"
work=$(mktemp -d "$home/target/nats-server-fetch.XXXXXX")
trap 'rm -rf "$work"' EXIT
url=https://github.com/nats-io/nats-server/releases/download/$version/$name.tar.gz
if ! err=$(curl -fsSL --retry 3 -o "$work/$name.tar.gz" "$url" 2>&1); then
  err=$(printf '%s' "$err" | grep . | tail -1 || true)
  die "${err:-curl failed on $url}"
fi
if command -v sha256sum >/dev/null; then
  got=$(sha256sum "$work/$name.tar.gz" | cut -d' ' -f1)
else
  got=$(shasum -a 256 "$work/$name.tar.gz" | cut -d' ' -f1)
fi
[ "$got" = "$sha" ] || die "$name.tar.gz is $got, the pin says $sha"
tar -xzf "$work/$name.tar.gz" -C "$work" "$name/nats-server" 2> "$work/tar.err" \
  || die "$name.tar.gz holds no $name/nats-server: $(grep . "$work/tar.err" | tail -1 || true)"
mkdir -p "$home/target/nats-server/$version"
mv "$work/$name/nats-server" "$home/target/nats-server/$version/nats-server"
echo "ok   nats-server $version (fetched)"

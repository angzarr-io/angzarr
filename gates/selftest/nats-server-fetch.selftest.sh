#!/usr/bin/env bash
# Self-test of scripts/nats-server.sh, the fetch of the pinned nats-server the
# NATS adapter's tests spawn. It must work in a fresh checkout (no target/ yet:
# a new clone or worktree, CI), install exactly the archive whose SHA-256 the
# pin names, and refuse any other. curl is stubbed: nothing leaves the machine.
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd)
root=$(dirname "$(dirname "$here")")
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
fail() { echo "FAIL nats-server-fetch.selftest: $*" >&2; exit 1; }

case "$(uname -s)-$(uname -m)" in
  Linux-x86_64) platform=linux-amd64 ;;
  Linux-aarch64 | Linux-arm64) platform=linux-arm64 ;;
  Darwin-x86_64) platform=darwin-amd64 ;;
  Darwin-arm64) platform=darwin-arm64 ;;
  *) echo "ok   nats-server-fetch.selftest (no pinned build for this host)"; exit 0 ;;
esac
sum() { if command -v sha256sum >/dev/null; then sha256sum "$1" | cut -d' ' -f1; else shasum -a 256 "$1" | cut -d' ' -f1; fi; }

version=v0.0.0-selftest
name=nats-server-$version-$platform
mkdir -p "$tmp/archive/$name"
printf '#!/bin/sh\necho fake\n' > "$tmp/archive/$name/nats-server"
chmod +x "$tmp/archive/$name/nats-server"
tar -czf "$tmp/archive.tar.gz" -C "$tmp/archive" "$name"

# A stub curl that serves the archive to whatever -o names.
mkdir -p "$tmp/bin"
cat > "$tmp/bin/curl" <<STUB
#!/usr/bin/env bash
while [ \$# -gt 0 ]; do case "\$1" in -o) cp "$tmp/archive.tar.gz" "\$2"; shift 2 ;; *) shift ;; esac; done
STUB
chmod +x "$tmp/bin/curl"

checkout() { # $1: dir, $2: the pinned sha
  mkdir -p "$1/scripts" "$1/crates/angzarr-bus-nats"
  cp "$root/scripts/nats-server.sh" "$1/scripts/"
  printf 'version=%s\nsha256-%s=%s\n' "$version" "$platform" "$2" > "$1/crates/angzarr-bus-nats/nats-server.pin"
}

# A fresh checkout, no target/: fetched and installed.
good=$tmp/good
checkout "$good" "$(sum "$tmp/archive.tar.gz")"
PATH="$tmp/bin:$PATH" "$good/scripts/nats-server.sh" > "$tmp/good.out" 2>&1 || fail "a fresh checkout fails: $(cat "$tmp/good.out")"
[ -x "$good/target/nats-server/$version/nats-server" ] || fail "nothing installed in a fresh checkout"

# An archive whose hash is not the pin's: refused, nothing installed.
bad=$tmp/bad
checkout "$bad" 0000000000000000000000000000000000000000000000000000000000000000
if PATH="$tmp/bin:$PATH" "$bad/scripts/nats-server.sh" > "$tmp/bad.out" 2>&1; then fail "an archive off the pin was accepted"; fi
grep -q 'the pin says' "$tmp/bad.out" || fail "an archive off the pin failed for another reason: $(cat "$tmp/bad.out")"
[ ! -e "$bad/target/nats-server/$version/nats-server" ] || fail "an archive off the pin was installed"

echo "ok   nats-server-fetch.selftest"

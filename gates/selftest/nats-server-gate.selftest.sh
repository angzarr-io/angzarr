#!/usr/bin/env bash
# Self-test of the test gates' setup (`_test-setup`, the justfile's
# `test_setup`): before any test gate builds a test, the pinned nats-server
# that the tests of angzarr-bus-nats and angzarr-embedded-conformance spawn is
# fetched (scripts/nats-server.sh --for),
# so a fresh clone or worktree runs them without a manual step. Why: without
# it, every NATS test panics on its own and the gate's one line says
# "113 failed", naming no cause. Checks, in a fixture checkout (the real
# justfile, gates/ and scripts/ over a three-crate workspace, a stub cargo
# recording its calls and a stub curl serving a fake release: nothing leaves
# the machine):
#   - a test gate over either of the two, or the whole workspace (`test`,
#     `test-pkg`, `test-ignored`), in a tree with no nats-server fetches it,
#     then runs the tests; once it is there, it fetches nothing and says
#     nothing of it;
#   - a test gate over other crates only fetches nothing;
#   - a fetch that fails (offline, an archive off the pin) stops the gate
#     before any test is built or run, with one FAIL line naming the cause;
#   - a scratch tree under the checkout (the hooks' staged tree) uses the
#     checkout's nats-server, and fetches into the checkout when there is
#     none, so the throwaway tree never holds the only copy.
set -euo pipefail
while IFS= read -r v; do unset "$v"; done < <(git rev-parse --local-env-vars)
here=$(cd "$(dirname "$0")" && pwd)
top=$(dirname "$(dirname "$here")")
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
fail() { echo "FAIL nats-server-gate.selftest: $*" >&2; exit 1; }

case "$(uname -s)-$(uname -m)" in
  Linux-x86_64) platform=linux-amd64 ;;
  Linux-aarch64 | Linux-arm64) platform=linux-arm64 ;;
  Darwin-x86_64) platform=darwin-amd64 ;;
  Darwin-arm64) platform=darwin-arm64 ;;
  *) echo "ok   nats-server-gate.selftest (no pinned build for this host)"; exit 0 ;;
esac
sum() { if command -v sha256sum >/dev/null; then sha256sum "$1" | cut -d' ' -f1; else shasum -a 256 "$1" | cut -d' ' -f1; fi; }

version=v0.0.0-selftest
name=nats-server-$version-$platform
mkdir -p "$tmp/archive/$name"
printf '#!/bin/sh\necho fake\n' > "$tmp/archive/$name/nats-server"
chmod +x "$tmp/archive/$name/nats-server"
tar -czf "$tmp/archive.tar.gz" -C "$tmp/archive" "$name"
good_sha=$(sum "$tmp/archive.tar.gz")

# Stubs: curl serves the archive to whatever -o names, or fails as curl does
# offline (CURL_OFFLINE=1); cargo is the real one for `metadata` and records
# every other call, passing (`nextest --version` included).
stubs=$tmp/stubs
mkdir -p "$stubs"
cat > "$stubs/curl" <<STUB
#!/usr/bin/env bash
echo curl >> "\$CURL_LOG"
if [ "\${CURL_OFFLINE:-}" = 1 ]; then echo "curl: (6) Could not resolve host: github.com" >&2; exit 6; fi
while [ \$# -gt 0 ]; do case "\$1" in -o) cp "$tmp/archive.tar.gz" "\$2"; shift 2 ;; *) shift ;; esac; done
STUB
real_cargo=$(command -v cargo)
cat > "$stubs/cargo" <<STUB
#!/bin/sh
[ "\$1" = metadata ] && exec "$real_cargo" "\$@"
printf '%s\n' "\$*" >> "\$CARGO_LOG"
exit 0
STUB
chmod 755 "$stubs/curl" "$stubs/cargo"
export CURL_LOG=$tmp/curl.log CARGO_LOG=$tmp/cargo.log

checkout() { # $1: dir, $2: the pinned sha
  mkdir -p "$1"
  cp -R "$top/justfile" "$top/gates" "$top/just" "$top/scripts" "$1/"
  printf '[workspace]\nresolver = "2"\nmembers = ["crates/angzarr-bus-nats", "crates/angzarr-embedded-conformance", "crates/other"]\n' > "$1/Cargo.toml"
  for crate in angzarr-bus-nats angzarr-embedded-conformance other; do
    mkdir -p "$1/crates/$crate/src"
    printf '[package]\nname = "%s"\nversion = "0.0.0"\nedition = "2021"\n' "$crate" > "$1/crates/$crate/Cargo.toml"
    : > "$1/crates/$crate/src/lib.rs"
  done
  printf 'version=%s\nsha256-%s=%s\n' "$version" "$platform" "$2" > "$1/crates/angzarr-bus-nats/nats-server.pin"
}
installed() { [ -x "$1/target/nats-server/$version/nats-server" ]; }

gate() { # $1: checkout; the rest: the just recipe and its arguments
  local co=$1
  shift
  : > "$CURL_LOG"
  : > "$CARGO_LOG"
  rc=0
  (cd "$co" && env -u MAKEFLAGS PATH="$stubs:$PATH" STEVE_JOBSERVER="$tmp/no-steve" \
      just --justfile "$co/justfile" "$@") > "$tmp/out" 2> "$tmp/err" || rc=$?
}
ran_tests() { grep -q '^nextest run ' "$CARGO_LOG"; }
built_tests() { grep -qE '^test .*--no-run' "$CARGO_LOG"; }
fetches() { wc -l < "$CURL_LOG" | tr -d ' '; }
said() { cat "$tmp/out" "$tmp/err"; }

# A test gate over angzarr-bus-nats, in a tree with none: fetched, then run.
co=$tmp/pkg
checkout "$co" "$good_sha"
gate "$co" test-pkg angzarr-bus-nats
[ "$rc" = 0 ] || fail "test-pkg angzarr-bus-nats with no nats-server exited $rc: $(said)"
installed "$co" || fail "test-pkg angzarr-bus-nats did not fetch the nats-server"
[ "$(fetches)" = 1 ] || fail "test-pkg angzarr-bus-nats fetched $(fetches) times, want 1"
ran_tests || fail "test-pkg angzarr-bus-nats did not run the tests once fetched: $(cat "$CARGO_LOG")"
grep -qxE 'ok   test-pkg \(angzarr-bus-nats\) [0-9]+\.[0-9]s' "$tmp/out" && [ "$(wc -l < "$tmp/out")" = 1 ] && [ ! -s "$tmp/err" ] \
  || fail "a fetch and a pass is not the gate's one ok line: $(said)"

# There already: nothing fetched, nothing said of it, even in the log.
gate "$co" test-pkg angzarr-bus-nats
[ "$rc" = 0 ] || fail "test-pkg angzarr-bus-nats with the nats-server there exited $rc: $(said)"
[ "$(fetches)" = 0 ] || fail "a nats-server already there was fetched again"
ran_tests || fail "test-pkg angzarr-bus-nats did not run the tests: $(cat "$CARGO_LOG")"
if grep -q nats-server "$co/target/logs/test-pkg.log"; then fail "the no-op setup said something: $(cat "$co/target/logs/test-pkg.log")"; fi

# The conformance runner spawns it too: fetched, then run.
co=$tmp/conformance
checkout "$co" "$good_sha"
gate "$co" test-pkg angzarr-embedded-conformance
[ "$rc" = 0 ] || fail "test-pkg angzarr-embedded-conformance with no nats-server exited $rc: $(said)"
installed "$co" || fail "test-pkg angzarr-embedded-conformance did not fetch the nats-server"
ran_tests || fail "test-pkg angzarr-embedded-conformance did not run the tests once fetched: $(cat "$CARGO_LOG")"

# A test gate over another crate only: nothing fetched.
co=$tmp/other
checkout "$co" "$good_sha"
gate "$co" test-pkg other
[ "$rc" = 0 ] || fail "test-pkg other exited $rc: $(said)"
[ "$(fetches)" = 0 ] && ! installed "$co" || fail "test-pkg other fetched the nats-server, which its tests do not spawn"
ran_tests || fail "test-pkg other did not run the tests: $(cat "$CARGO_LOG")"

# The whole workspace (`test`, `test-ignored`): fetched, then run.
for recipe in test test-ignored; do
  co=$tmp/$recipe
  checkout "$co" "$good_sha"
  gate "$co" "$recipe"
  [ "$rc" = 0 ] || fail "$recipe with no nats-server exited $rc: $(said)"
  installed "$co" || fail "$recipe did not fetch the nats-server"
  ran_tests || fail "$recipe did not run the tests once fetched: $(cat "$CARGO_LOG")"
done

# Offline: one FAIL line naming the cause, and no test built or run.
co=$tmp/offline
checkout "$co" "$good_sha"
for recipe in test "test-pkg angzarr-bus-nats" test-ignored; do
  read -ra args <<< "$recipe"
  gate_name=${args[0]}
  CURL_OFFLINE=1 gate "$co" "${args[@]}"
  [ "$rc" != 0 ] || fail "$recipe passed with the nats-server unfetchable"
  built_tests && fail "$recipe built the tests with the nats-server unfetchable: $(cat "$CARGO_LOG")"
  ran_tests && fail "$recipe ran the tests with the nats-server unfetchable: $(cat "$CARGO_LOG")"
  want="FAIL $gate_name: nats-server $version could not be fetched: curl: (6) Could not resolve host: github.com (the tests spawn it; see scripts/nats-server.sh) (full log: target/logs/$gate_name.log)"
  [ "$(cat "$tmp/err")" = "$want" ] && [ ! -s "$tmp/out" ] \
    || fail "$recipe offline: not the one named FAIL line. got: $(said)"
done
installed "$co" && fail "an offline fetch installed something"

# An archive off the pin: refused, named, no test run.
co=$tmp/off-pin
checkout "$co" 0000000000000000000000000000000000000000000000000000000000000000
gate "$co" test-pkg angzarr-bus-nats
[ "$rc" != 0 ] || fail "test-pkg passed with an archive off the pin"
ran_tests && fail "test-pkg ran the tests with an archive off the pin"
grep -qx "FAIL test-pkg: nats-server $version could not be fetched: $name.tar.gz is $good_sha, the pin says 0\{64\} (the tests spawn it; see scripts/nats-server.sh) (full log: target/logs/test-pkg.log)" "$tmp/err" \
  && [ "$(wc -l < "$tmp/err")" = 1 ] || fail "an archive off the pin: not the one named FAIL line. got: $(said)"
installed "$co" && fail "an archive off the pin was installed"

# A scratch tree under the checkout (target/staged-tree): none anywhere, so
# fetched into the checkout; then the checkout's is used, even offline.
co=$tmp/outer
checkout "$co" "$good_sha"
checkout "$co/target/staged-tree" "$good_sha"
gate "$co/target/staged-tree" test-pkg angzarr-bus-nats
[ "$rc" = 0 ] || fail "the scratch tree's gate exited $rc: $(said)"
installed "$co" || fail "the scratch tree did not fetch into the checkout"
installed "$co/target/staged-tree" && fail "the scratch tree fetched into itself"
CURL_OFFLINE=1 gate "$co/target/staged-tree" test-pkg angzarr-bus-nats
[ "$rc" = 0 ] && [ "$(fetches)" = 0 ] || fail "the scratch tree did not use the checkout's nats-server: $(said)"

echo "ok   nats-server-gate.selftest"

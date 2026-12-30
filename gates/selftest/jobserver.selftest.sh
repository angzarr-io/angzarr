#!/usr/bin/env bash
# Self-test of gates/jobserver.sh and gates.just's `export MAKEFLAGS`, through
# which every gate's cargo, nextest and Cherenkov claim their job tokens from
# the machine's jobserver, steve (/dev/steve; STEVE_JOBSERVER names another
# path, this test's seam, so the real device is never touched). Why: on a
# machine shared by many builds, a gate that ignores steve overloads it; on a
# machine without steve (CI, macOS, Windows) a gate must run exactly as it did.
# Checks:
#   - a writable jobserver there and no MAKEFLAGS: MAKEFLAGS names it; beside
#     other make flags, it is added to them; a caller's MAKEFLAGS that already
#     names a jobserver is left as it is (a nested `just` keeps its parent's);
#   - no jobserver at the path, one not writable, or a regular file: MAKEFLAGS
#     is the caller's, unchanged (empty when she set none);
#   - the command form (`jobserver.sh CMD...`) runs CMD under `stevie` when
#     steve is there (a stub stevie stands in), directly when not, passing
#     arguments, exit codes and signals (128+n) through;
#   - the justfile's MAKEFLAGS, which every recipe inherits, is the script's;
#   - `_tests`, the test run of every test gate, runs its test executions
#     under stevie and its builds with MAKEFLAGS when steve is there, and
#     neither when it is not (a stub cargo records each call), exit code kept;
#   - `_run`'s one-line ok and FAIL output and exit code are the same joined
#     and not.
set -euo pipefail
while IFS= read -r v; do unset "$v"; done < <(git rev-parse --local-env-vars)
here=$(cd "$(dirname "$0")" && pwd)
top=$(dirname "$(dirname "$here")")
js=$top/gates/jobserver.sh
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
fail() { echo "FAIL jobserver.selftest: $*" >&2; exit 1; }
[ -f "$js" ] || fail "$js is missing"

fifo=$tmp/steve
mkfifo "$fifo"
absent=$tmp/absent
want="--jobserver-auth=fifo:$fifo"
got() { env -u MAKEFLAGS "$@" sh "$js"; }

# The MAKEFLAGS form.
out=$(got STEVE_JOBSERVER="$fifo")
[ "$out" = "$want" ] || fail "a writable jobserver: got '$out', want '$want'"
out=$(got STEVE_JOBSERVER="$fifo" MAKEFLAGS="-k")
[ "$out" = "-k $want" ] || fail "beside other flags: got '$out', want '-k $want'"
for theirs in "--jobserver-auth=fifo:/elsewhere" "-j8 --jobserver-auth=3,4" "--jobserver-fds=3,4 -j"; do
    out=$(got STEVE_JOBSERVER="$fifo" MAKEFLAGS="$theirs")
    [ "$out" = "$theirs" ] || fail "the caller's jobserver was changed: got '$out', want '$theirs'"
done
out=$(got STEVE_JOBSERVER="$absent")
[ -z "$out" ] || fail "no jobserver: got '$out', want nothing"
out=$(got STEVE_JOBSERVER="$absent" MAKEFLAGS="-k")
[ "$out" = "-k" ] || fail "no jobserver beside the caller's flags: got '$out', want '-k'"
if [ "$(id -u)" != 0 ]; then
    ro=$tmp/ro; mkfifo -m 0400 "$ro"
    out=$(got STEVE_JOBSERVER="$ro")
    [ -z "$out" ] || fail "a jobserver not writable: got '$out', want nothing"
fi
plain=$tmp/plain; : > "$plain"
out=$(got STEVE_JOBSERVER="$plain")
[ -z "$out" ] || fail "a regular file is no jobserver: got '$out', want nothing"

# The justfile's own variable: what every recipe, the hooks' included, is given.
jf() { (cd "$top" && env "$@" just --justfile "$top/justfile" "${JF_ARGS[@]}"); }
JF_ARGS=(--evaluate MAKEFLAGS)
out=$(jf -u MAKEFLAGS STEVE_JOBSERVER="$fifo")
[ "$out" = "$want" ] || fail "the justfile's MAKEFLAGS: got '$out', want '$want'"
out=$(jf STEVE_JOBSERVER="$fifo" MAKEFLAGS="--jobserver-auth=fifo:/elsewhere")
[ "$out" = "--jobserver-auth=fifo:/elsewhere" ] || fail "the justfile changed the caller's jobserver: got '$out'"
out=$(jf -u MAKEFLAGS STEVE_JOBSERVER="$absent")
[ -z "$out" ] || fail "the justfile with no jobserver: got '$out', want nothing"
JF_ARGS=(_jobserver-env)
out=$(jf -u MAKEFLAGS STEVE_JOBSERVER="$fifo")
[ "$out" = "$want" ] || fail "a recipe's environment: got '$out', want '$want'"

# The command form. A stub `stevie` first on PATH records what it was given,
# marks the command as run under it, and runs it, as the real one does once it
# holds a token.
stubs=$tmp/stubs; mkdir -p "$stubs"
cat > "$stubs/stevie" <<'STUB'
#!/bin/sh
# stub: stevie --jobserver <dev> CMD...
[ "$1" = "--jobserver" ] || exit 99
printf 'stevie %s\n' "$2" >> "$STUB_LOG"
shift 2
UNDER_STEVIE=1 exec "$@"
STUB
chmod 755 "$stubs/stevie"
export STUB_LOG=$tmp/stub.log

: > "$STUB_LOG"
out=$(PATH="$stubs:$PATH" STEVE_JOBSERVER="$fifo" sh "$js" printf '%s|' a "b c")
[ "$out" = "a|b c|" ] || fail "under stevie: the command's output or arguments changed: '$out'"
[ "$(cat "$STUB_LOG")" = "stevie $fifo" ] || fail "under stevie: stevie was not given the jobserver: '$(cat "$STUB_LOG")'"
: > "$STUB_LOG"
out=$(PATH="$stubs:$PATH" STEVE_JOBSERVER="$absent" sh "$js" printf '%s|' a "b c")
[ "$out" = "a|b c|" ] || fail "no jobserver: the command's output changed: '$out'"
[ ! -s "$STUB_LOG" ] || fail "no jobserver: stevie was used"
: > "$STUB_LOG"
PATH="$stubs:$PATH" STEVE_JOBSERVER="$plain" sh "$js" true
[ ! -s "$STUB_LOG" ] || fail "a regular file is no jobserver: stevie was used"

# steve there, stevie not on PATH: the command runs, and it is said.
nostevie=$tmp/nostevie; mkdir -p "$nostevie"
ln -s "$(type -P sh)" "$nostevie/sh"; ln -s "$(type -P true)" "$nostevie/true"
err=$(PATH="$nostevie" STEVE_JOBSERVER="$fifo" "$nostevie/sh" "$js" true 2>&1 >/dev/null) \
    || fail "stevie missing: the command did not run"
case "$err" in *"stevie is not on PATH"*) ;; *) fail "stevie missing: no note said: '$err'" ;; esac

# Exit codes pass through, a signal's as 128+n, with and without stevie.
for dev in "$fifo" "$absent"; do
    for code in 0 1 17 100 101 102; do
        rc=0; PATH="$stubs:$PATH" STEVE_JOBSERVER="$dev" sh "$js" sh -c "exit $code" || rc=$?
        [ "$rc" = "$code" ] || fail "$dev: exit $code came back as $rc"
    done
    rc=$( { PATH="$stubs:$PATH" STEVE_JOBSERVER="$dev" sh "$js" sh -c 'kill -TERM $$'; echo $?; } 2>/dev/null )
    [ "$rc" = 143 ] || fail "$dev: a command killed by SIGTERM came back as $rc, want 143"
done

# `_tests`, the run behind test, test-delete, test-pkg, test-staged and the
# hooks, its setup off (`test_setup`: nats-server-gate.selftest.sh tests it,
# and a tree without the nats-server would fetch it here): a stub cargo records each call it is given (`metadata` is the real
# one's: gates/harnessless.py lists the workspace with it), whether it ran under
# stevie and the MAKEFLAGS it saw; its nextest run exits $NEXTEST_RC.
real_cargo=$(command -v cargo)
cat > "$stubs/cargo" <<STUB
#!/bin/sh
[ "\$1" = metadata ] && exec "$real_cargo" "\$@"
printf '%s|stevie=%s|%s\n' "\$*" "\${UNDER_STEVIE:-0}" "\${MAKEFLAGS-}" >> "\$CARGO_LOG"
[ "\$1" = nextest ] && exit "\${NEXTEST_RC:-0}"
exit 0
STUB
chmod 755 "$stubs/cargo"
export CARGO_LOG=$tmp/cargo.log
tests_under() {
    : > "$CARGO_LOG"
    rc=0
    (cd "$top" && env -u MAKEFLAGS PATH="$stubs:$PATH" STEVE_JOBSERVER="$1" NEXTEST_RC="$2" \
        just --justfile "$top/justfile" --set test_setup '' _tests --workspace) > "$tmp/tests.out" 2>&1 || rc=$?
}
call() { grep -E "$1" "$CARGO_LOG" || fail "_tests made no call matching '$1': $(cat "$CARGO_LOG")"; }

tests_under "$fifo" 0
[ "$rc" = 0 ] || fail "_tests under steve exited $rc: $(cat "$tmp/tests.out")"
call '^test .*--no-run' | grep -q "|stevie=0|$want$" || fail "the test build did not claim tokens from steve: $(cat "$CARGO_LOG")"
for run in '^nextest run ' '^test .*--test ' '^test .*--doc '; do
    call "$run" > "$tmp/calls"
    if grep -qv "|stevie=1|$want$" "$tmp/calls"; then fail "a test run ('$run') was not under stevie: $(cat "$tmp/calls")"; fi
done
tests_under "$absent" 0
[ "$rc" = 0 ] || fail "_tests with no steve exited $rc: $(cat "$tmp/tests.out")"
if grep -qv '|stevie=0|$' "$CARGO_LOG"; then fail "with no steve, a call saw it: $(cat "$CARGO_LOG")"; fi
for dev in "$fifo" "$absent"; do
    tests_under "$dev" 100
    [ "$rc" = 100 ] || fail "$dev: a red nextest run's 100 came back from _tests as $rc"
done

# `_run`'s output: one line, the same shape and exit code joined or not.
run_gate() {
    rc=0
    (cd "$top" && env -u MAKEFLAGS PATH="$stubs:$PATH" STEVE_JOBSERVER="$1" GATE_LOG_DIR="$tmp/logs" \
        just --justfile "$top/justfile" _run jselftest scope cargo sh "$js" sh -c "$2") > "$tmp/run.out" 2> "$tmp/run.err" || rc=$?
}
for dev in "$fifo" "$absent"; do
    : > "$STUB_LOG"
    run_gate "$dev" 'echo built'
    [ "$rc" = 0 ] || fail "$dev: a passing gate exited $rc"
    grep -qxE 'ok   jselftest \(scope\) [0-9]+\.[0-9]s' "$tmp/run.out" && [ "$(wc -l < "$tmp/run.out")" = 1 ] && [ ! -s "$tmp/run.err" ] \
        || fail "$dev: a pass is not its one ok line: $(cat "$tmp/run.out" "$tmp/run.err")"
    run_gate "$dev" 'echo "src/a.rs:1:2: error: boom"; exit 101'
    [ "$rc" = 101 ] || fail "$dev: a failing gate's 101 came back as $rc"
    [ ! -s "$tmp/run.out" ] || fail "$dev: a failure wrote to stdout: $(cat "$tmp/run.out")"
    printf 'FAIL jselftest: 1 error (full log: target/logs/jselftest.log)\nsrc/a.rs:1:2: error: boom\n' | diff - "$tmp/run.err" > /dev/null \
        || fail "$dev: a failure's output changed: $(cat "$tmp/run.err")"
    if [ "$dev" = "$fifo" ]; then
        [ "$(sort -u "$STUB_LOG")" = "stevie $fifo" ] || fail "the gate's command did not join steve"
    else
        [ ! -s "$STUB_LOG" ] || fail "with no steve, the gate's command used stevie"
    fi
done

echo "ok   jobserver.selftest"

#!/usr/bin/env bash
# Self-test of gates/push-servers.sh, which picks the tests against a server that a
# push runs. One that it leaves out is a program that is broken for whoever runs it
# distributed, while every gate is green, which is what those tests are there for; one
# that it runs for nothing costs minutes on every push.
#
# Over this repository's own crates, in a clone with a commit added to it: a change to
# the store of Postgres runs its tests and the program's, one to the core all of them,
# one to a crate that none depends on none; a second push judges what it adds alone; a
# failing recipe fails the push.
set -euo pipefail
while IFS= read -r v; do unset "$v"; done < <(git rev-parse --local-env-vars)
here=$(cd "$(dirname "$0")" && pwd)
root=$(dirname "$(dirname "$here")")
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
fail() { echo "FAIL push-servers.selftest: $*" >&2; exit 1; }

# The repository as it is, committed, at a remote that has it.
ws=$tmp/ws
git clone -q --shared --no-checkout "$root" "$ws"
git -C "$ws" config user.name t
git -C "$ws" config user.email t@t
git -C "$ws" config core.hooksPath /dev/null
git -C "$ws" checkout -q -b work
git -C "$root" diff --binary HEAD | git -C "$ws" apply --index --allow-empty
cp "$root/gates/push-servers.sh" "$root/gates/affected.sh" "$ws/gates/"
git -C "$ws" add -A
git -C "$ws" commit -q --allow-empty -m "as it is"
start=$(git -C "$ws" rev-parse HEAD)
none=0000000000000000000000000000000000000000

# just, whose tests against a server are only named.
cat > "$tmp/fakejust" <<'F'
#!/usr/bin/env bash
case "${!#}" in
test-*) echo "${!#}" >> "$FAKE_LOG"; exit "${FAKE_RC:-0}" ;;
esac
exec just "$@"
F
chmod +x "$tmp/fakejust"
export FAKE_LOG=$tmp/fake.log PRE_PUSH_JUST=$tmp/fakejust

# changed <path>...: a commit on the last one that adds a line to each.
changed() {
    for path in "$@"; do echo "# changed" >> "$ws/$path"; done
    git -C "$ws" commit -qam "$*"
}
# expect <description> <recipes> <the remote's tip>: what the push of HEAD runs.
expect() {
    local got
    : > "$FAKE_LOG"
    echo "refs/heads/work $(git -C "$ws" rev-parse HEAD) refs/heads/work $3" \
        | "$ws/gates/push-servers.sh" origin justfile > "$tmp/said" 2>&1 || fail "$1: $(cat "$tmp/said")"
    got=$(tr '\n' ' ' < "$FAKE_LOG")
    [ "${got% }" = "$2" ] || fail "$1: expected [$2], ran [${got% }]"
}

changed crates/angzarr-store-postgres/Cargo.toml
expect "the store of Postgres" "test-postgres test-coordinator" "$start"
last=$(git -C "$ws" rev-parse HEAD)
changed tools/archlint/Cargo.toml README.md
expect "a crate that nobody has" "" "$last"
expect "both, to a tip that has neither" "test-postgres test-coordinator" "$start"
last=$(git -C "$ws" rev-parse HEAD)
changed crates/angzarr-ports/Cargo.toml
expect "the core" "test-postgres test-rabbitmq test-coordinator" "$last"
last=$(git -C "$ws" rev-parse HEAD)
changed scripts/test-rabbitmq.sh
expect "the recipe's own script" "test-rabbitmq" "$last"
last=$(git -C "$ws" rev-parse HEAD)
changed Cargo.lock
expect "a workspace-wide file" "test-postgres test-rabbitmq test-coordinator" "$last"
if echo "refs/heads/work $last refs/heads/work $start" \
    | FAKE_RC=1 "$ws/gates/push-servers.sh" origin > /dev/null 2>&1; then fail "a failing recipe passed"; fi
: > "$FAKE_LOG"
echo "(delete) $none refs/heads/work $last" | "$ws/gates/push-servers.sh" origin > /dev/null
[ ! -s "$FAKE_LOG" ] || fail "a deletion ran $(cat "$FAKE_LOG")"

# The hook runs it, with git's refs.
grep -B4 'run: gates/push-servers.sh {1} {files}$' "$root/lefthook.yml" | grep -q 'use_stdin: true' \
    || fail "lefthook.yml's pre-push does not run gates/push-servers.sh with the pushed refs"
echo "ok   push-servers.selftest"

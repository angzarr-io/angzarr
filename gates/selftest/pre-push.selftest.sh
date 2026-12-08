#!/usr/bin/env bash
# Self-test of the pre-push gate: pre-push.sh runs `just check` and nothing
# else (no mutation run: that is the weekly CI pass), and a failing check
# fails the push.
set -euo pipefail
while IFS= read -r v; do unset "$v"; done < <(git rev-parse --local-env-vars)
here=$(cd "$(dirname "$0")" && pwd)
root=$(dirname "$(dirname "$here")")
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
fail() { echo "FAIL pre-push.selftest: $*" >&2; exit 1; }

cat > "$tmp/fakejust" <<'F'
#!/usr/bin/env bash
echo "$@" >> "$FAKE_LOG"
F
chmod +x "$tmp/fakejust"
export FAKE_LOG=$tmp/fake.log PRE_PUSH_JUST=$tmp/fakejust
echo "refs/heads/b aaaa refs/heads/b bbbb" | "$root/gates/pre-push.sh" origin justfile
[ "$(cat "$FAKE_LOG")" = check ] || fail "pre-push ran more or other than check: $(cat "$FAKE_LOG")"

# A failing check fails the push.
cat > "$tmp/failcheck" <<'F'
#!/usr/bin/env bash
[ "$1" != check ] || exit 1
F
chmod +x "$tmp/failcheck"
if PRE_PUSH_JUST=$tmp/failcheck "$root/gates/pre-push.sh" origin </dev/null 2>/dev/null; then fail "a failing check passed"; fi
echo "ok   pre-push.selftest"

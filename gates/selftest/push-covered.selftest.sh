#!/usr/bin/env bash
# Self-test of gates/push-covered.sh, which lets `push-check` leave a pushed
# commit's tests to `just check` (gates/pre-push.sh) when they would be the
# same run twice. Skipping a commit check does not test is a red commit on the
# default branch; testing one check does test is minutes per landing.
#
# Covered: one ref pushed, whose commit's tree is HEAD's, from a clean working
# tree. Not covered: a commit whose tree differs (an older commit, a branch
# not checked out), two refs, a modified tracked file, an untracked file.
# And the pre-push hook still runs gates/pre-push.sh, which runs `just check`:
# without them nothing tests what push-check skips.
set -euo pipefail
while IFS= read -r v; do unset "$v"; done < <(git rev-parse --local-env-vars)
here=$(cd "$(dirname "$0")" && pwd)
root=$(dirname "$(dirname "$here")")
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
fail() { echo "FAIL push-covered.selftest: $*" >&2; exit 1; }

repo=$tmp/repo
git init -q "$repo"
g() { git -C "$repo" -c user.name=t -c user.email=t@t "$@"; }
echo one > "$repo/f"
g add f
g commit -qm one
first=$(g rev-parse HEAD)
echo two > "$repo/f"
g commit -qam two
head=$(g rev-parse HEAD)
zero=0000000000000000000000000000000000000000

covered() { (cd "$repo" && "$root/gates/push-covered.sh" "$repo"); }

# The commit checked out, alone, from a clean tree: check tests that tree.
out=$(echo "refs/heads/main $head refs/heads/main $first" | covered) \
    || fail "a pushed commit whose tree is the clean working tree's was not covered"
[ -n "$out" ] || fail "a covered push gave no reason"

# A commit with the same tree under another sha (a merge's twin, an amend
# with only the message changed) is the same tree: covered.
twin=$(g commit-tree "$head^{tree}" -p "$head" -m twin)
echo "refs/heads/main $twin refs/heads/main $head" | covered > /dev/null \
    || fail "a commit whose tree is HEAD's, under another sha, was not covered"

# A commit whose tree differs: push-check tests it.
if echo "refs/heads/main $first refs/heads/main $zero" | covered > /dev/null; then
    fail "a commit whose tree differs from HEAD's was covered"
fi

# Two refs: check tests one tree.
if printf 'refs/heads/main %s refs/heads/main %s\nrefs/heads/x %s refs/heads/x %s\n' \
    "$head" "$first" "$head" "$zero" | covered > /dev/null; then
    fail "a push of two refs was covered"
fi

# Nothing pushed (stdin empty): nothing to cover.
if covered < /dev/null > /dev/null; then fail "an empty push was covered"; fi

# A modified tracked file: check tests the working tree, not the commit's.
echo dirty > "$repo/f"
if echo "refs/heads/main $head refs/heads/main $first" | covered > /dev/null; then
    fail "a push from a working tree with a modified file was covered"
fi
g checkout -q -- f

# A staged change: the same.
echo staged > "$repo/f"
g add f
if echo "refs/heads/main $head refs/heads/main $first" | covered > /dev/null; then
    fail "a push from a working tree with a staged change was covered"
fi
g reset -q --hard

# An untracked file: the working tree's build can see it, the commit's cannot.
echo new > "$repo/new.rs"
if echo "refs/heads/main $head refs/heads/main $first" | covered > /dev/null; then
    fail "a push from a working tree with an untracked file was covered"
fi
rm "$repo/new.rs"

# The hook that tests what push-check leaves: lefthook.yml's pre-push runs
# gates/pre-push.sh, and it runs `just check`, whose `test` is every test.
grep -q 'run: gates/pre-push.sh' "$root/lefthook.yml" \
    || fail "lefthook.yml's pre-push no longer runs gates/pre-push.sh, which tests what push-check skips"
grep -q 'just} check$' "$root/gates/pre-push.sh" \
    || fail "gates/pre-push.sh no longer runs just check"
grep -qE '^check:.* test( |$)' "$root/justfile" \
    || fail "just check no longer runs test"
echo "ok   push-covered.selftest"

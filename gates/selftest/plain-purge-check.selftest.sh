#!/usr/bin/env bash
# Self-test of scripts/plain-purge-check.sh: it passes on the plain build,
# where every purge surface refuses and history stays, and fails on a build
# WITH `purge`, where the purges remove history: naming the first surface
# that answered as if it purged and the history it changed, so a check that
# passes everything, or one blind to history removed, turns red here.
set -euo pipefail
while IFS= read -r v; do unset "$v"; done < <(git rev-parse --local-env-vars)
here=$(cd "$(dirname "$0")" && pwd)
root=$(dirname "$(dirname "$here")")
check=$root/scripts/plain-purge-check.sh
fail() { echo "FAIL plain-purge-check.selftest: $*" >&2; exit 1; }

out=$("$check" 2>&1) || fail "the plain build was refused: $out"
[ -z "$out" ] || fail "a pass must be silent: $out"

rc=0
out=$(PLAIN_PURGE_FEATURES=purge "$check" 2>&1) || rc=$?
[ "$rc" = 1 ] || fail "a build with purge exited $rc, not 1"
grep -q "the store's Purge::purge answered Ok(2)" <<< "$out" || fail "the refusal does not name the store's purge: $out"
grep -q "the store's Purge::purge changed history" <<< "$out" || fail "the refusal does not name the history removed: $out"
echo "ok   plain-purge-check.selftest"

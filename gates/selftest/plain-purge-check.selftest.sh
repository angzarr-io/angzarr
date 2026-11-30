#!/usr/bin/env bash
# Self-test of scripts/plain-purge-check.sh: it passes on the plain build, and
# fails, naming the first purge surface it finds, on a build WITH `purge`, so a
# check that passes everything turns red here.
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
grep -q "angzarr_embedded::Purge is present" <<< "$out" || fail "the refusal does not name Purge: $out"
echo "ok   plain-purge-check.selftest"

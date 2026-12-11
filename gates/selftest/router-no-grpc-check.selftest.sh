#!/usr/bin/env bash
# Self-test of scripts/router-no-grpc-check.sh: it passes on the router's
# own build, and fails, naming tonic and tonic-prost, on the
# router resolved with angzarr-proto-component's stubs, so a check that
# passes everything turns red here.
set -euo pipefail
while IFS= read -r v; do unset "$v"; done < <(git rev-parse --local-env-vars)
here=$(cd "$(dirname "$0")" && pwd)
root=$(dirname "$(dirname "$here")")
check=$root/scripts/router-no-grpc-check.sh
fail() { echo "FAIL router-no-grpc-check.selftest: $*" >&2; exit 1; }

out=$("$check" 2>&1) || fail "the router's build was refused: $out"
[ -z "$out" ] || fail "a pass must be silent: $out"

rc=0
out=$(ROUTER_NO_GRPC_FEATURES=angzarr-proto-component/services "$check" 2>&1) || rc=$?
[ "$rc" = 1 ] || fail "the router with the stubs exited $rc, not 1"
grep -q "depends on gRPC service stubs" <<< "$out" || fail "the refusal is not the stubs': $out"
grep -q '^tonic v' <<< "$out" || fail "the refusal does not name tonic: $out"
grep -q '^tonic-prost v' <<< "$out" || fail "the refusal does not name tonic-prost: $out"
echo "ok   router-no-grpc-check.selftest"

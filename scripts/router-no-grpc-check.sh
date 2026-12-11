#!/usr/bin/env bash
# angzarr-router builds no gRPC service stub (the owner's ruling R10): the
# business-side dispatcher takes angzarr-proto-component's messages only,
# so its normal and build dependencies, on every target, have neither tonic
# nor tonic-prost: the stubs' feature `services` is exactly those two, and
# without them nothing could compile a stub. A dev-dependency is not the
# router's: only these edges are walked.
#
# The control: the router's tree must hold angzarr-proto-component itself,
# so a tree that failed to resolve, or walked nothing, cannot pass as
# "absent".
#
# ROUTER_NO_GRPC_FEATURES=angzarr-proto-component/services resolves the
# router WITH the stubs: the self-test's way to prove this check refuses it.
#
# Usage: router-no-grpc-check.sh
# Silent on a pass; on a failure the first line is the summary, then the
# offending lines of the tree; exit 1.
set -euo pipefail
root=$(cd "$(dirname "$0")/.." && pwd)

features=${ROUTER_NO_GRPC_FEATURES:-}
flags=()
[ -n "$features" ] && flags=(--features "$features")

tree=$(cargo tree -q --manifest-path "$root/Cargo.toml" -p angzarr-router \
    -e normal,build --target all --prefix none ${flags[@]+"${flags[@]}"})

if ! grep -q '^angzarr-proto-component v' <<< "$tree"; then
    echo "router no-grpc check: the router's tree has no angzarr-proto-component, so nothing below can be believed"
    exit 1
fi

found=$(grep -E '^(tonic|tonic-prost) v' <<< "$tree" | sed 's/ (\*)$//' | sort -u || true)
if [ -n "$found" ]; then
    echo "router no-grpc check: angzarr-router depends on gRPC service stubs"
    echo "$found"
    exit 1
fi

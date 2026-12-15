#!/usr/bin/env bash
# `just lint`'s plain pass: clippy over the bodies a feature compiles out,
# every `cfg(not(feature = "X"))` outside a crate's tests.
#
# The workspace pass (`cargo clippy --workspace --all-targets`) builds every
# test target, so every dev-dependency's features are on in it: the crates'
# tests turn `purge` on in angzarr-ports, -store-sqlite, -embedded and
# -embedded-host, and angzarr-embedded-host's default turns `opentelemetry` on
# in angzarr-embedded. A body under `not(feature = "X")` of a crate whose X is
# on there is never linted by it. This lints each such crate's library alone
# (`--lib`: no test target, so no dev-dependency) in a build where X is off.
#
# The crates are linted in GROUPS, one clippy run each: one build, so one set
# of unified features. Every such crate is in the one group below, on its own
# default features but angzarr-embedded-host's, whose `opentelemetry` turns
# angzarr-embedded's on (so `--no-default-features`, with
# `angzarr-coordinator-grpc/default` putting that crate's back), and with
# angzarr-ports' `contract` and `memory`, which hold such bodies. A crate whose
# X another crate's build needs on goes in another group.
#
# The bodies, and the check that every one is linted, are
# scripts/feature-off.sh's (`sites bodies`, `units lib`, `guard`): it reads the
# build's own record of each linted library's features (cargo's
# `compiler-artifact` messages), and a crate with such a body that no group
# lints with its X off fails the pass.
#
# Usage: plain-lint.sh [CRATE...] (from `just lint`, and `just lint-staged`
# with the crates it lints). With crates named, only they are held: a group
# runs, whole, when it holds one of them (its features unified as always),
# and only their bodies must be linted. Prints clippy's diagnostics; exits
# 1 on a warning, an error or a body no group lints with its feature off.
set -euo pipefail
root=$(cd "$(dirname "$0")/.." && pwd)
cd "$root"

# "<crates>|<cargo arguments>": clippy runs once per group. Off here:
# `purge` everywhere, angzarr-embedded's `opentelemetry` and
# angzarr-coordinator-grpc's `tls`.
groups=(
    "angzarr-ports angzarr-store-sqlite angzarr-embedded angzarr-embedded-host angzarr-coordinator-grpc|--no-default-features --features angzarr-ports/contract,angzarr-ports/memory,angzarr-coordinator-grpc/default"
)

format=json-diagnostic-short
[ "${VERBOSE:-}" = 1 ] && format=json-diagnostic-rendered-ansi
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
only=("$@")
# Whether the crate is one to hold: every crate when none is named.
held() {
    [ "${#only[@]}" -eq 0 ] && return 0
    local crate
    for crate in "${only[@]}"; do [ "$crate" = "$1" ] && return 0; done
    return 1
}
: > "$work/linted"

rc=0
for n in "${!groups[@]}"; do
    read -ra crates <<< "${groups[$n]%%|*}"
    read -ra args <<< "${groups[$n]#*|}"
    hit=
    for crate in "${crates[@]}"; do held "$crate" && hit=1; done
    [ -n "$hit" ] || continue
    packages=()
    for crate in "${crates[@]}"; do packages+=(-p "$crate"); done
    status=0
    cargo clippy -q --message-format="$format" "${packages[@]}" --lib "${args[@]}" \
        -- -D warnings > "$work/$n.json" || status=$?
    jq -rj 'select(.reason == "compiler-message") | .message.rendered' "$work/$n.json"
    [ "$status" -eq 0 ] || rc=$status
    # Only the group's own crates: clippy lints no other.
    scripts/feature-off.sh units lib "$work/$n.json" "${crates[@]}" >> "$work/linted"
done
[ "$rc" -eq 0 ] || exit 1

scripts/feature-off.sh sites bodies | while read -r crate feature; do
    if held "$crate"; then echo "$crate $feature"; fi
done > "$work/sites"
scripts/feature-off.sh guard "$work/sites" "$work/linted" "plain lint (scripts/plain-lint.sh's groups)"

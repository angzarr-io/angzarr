#!/usr/bin/env bash
# `just lint`'s plain pass: clippy over the bodies a feature compiles out,
# every `cfg(not(feature = "X"))` outside a crate's tests.
#
# The workspace pass (`cargo clippy --workspace --all-targets`) builds every
# test target, so every dev-dependency's features are on in it: the crates'
# tests turn `delete` on in angzarr-ports, -store-sqlite, -embedded and
# -embedded-host, and angzarr-embedded-host's default turns `opentelemetry` on
# in angzarr-embedded. A body under `not(feature = "X")` of a crate whose X is
# on there is never linted by it. This lints each such crate's library alone
# (`--lib`: no test target, so no dev-dependency) in a build where X is off.
#
# The crates are linted in GROUPS, one clippy run each: one build, so one set
# of unified features. The first has every such crate but one on its own
# default features, but angzarr-embedded-host's, whose `opentelemetry` turns
# angzarr-embedded's on (so `--no-default-features`), and with
# angzarr-ports' `contract` and `memory`, which hold such bodies.
# angzarr-coordinator-grpc is by itself, on its defaults: its tests depend on it,
# so cargo takes `angzarr-coordinator-grpc/default` for that dependency's. A crate
# whose X another crate's build needs on goes in another group too.
#
# The bodies, and the check that every one is linted, are
# scripts/feature-off.sh's (`sites bodies`, `units lib`, `guard`): it reads the
# build's own record of each linted library's features (cargo's
# `compiler-artifact` messages), and a crate with such a body that no group
# lints with its X off fails the pass.
#
# Usage: plain-lint.sh (from `just lint`). Prints clippy's diagnostics; exits
# 1 on a warning, an error or a body no group lints with its feature off.
set -euo pipefail
root=$(cd "$(dirname "$0")/.." && pwd)
cd "$root"

# "<crates>|<cargo arguments>": clippy runs once per group. Off here:
# `delete` everywhere, `opentelemetry` of angzarr-embedded and angzarr-app, and
# angzarr-coordinator-grpc's `tls` and `subscribe`.
groups=(
    "angzarr-ports angzarr-store-sqlite angzarr-store-postgres angzarr-embedded angzarr-embedded-host|--no-default-features --features angzarr-ports/contract,angzarr-ports/memory"
    "angzarr-coordinator-grpc|"
    "angzarr-app|--no-default-features"
)

format=json-diagnostic-short
[ "${VERBOSE:-}" = 1 ] && format=json-diagnostic-rendered-ansi
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT

rc=0
for n in "${!groups[@]}"; do
    read -ra crates <<< "${groups[$n]%%|*}"
    read -ra args <<< "${groups[$n]#*|}"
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

scripts/feature-off.sh sites bodies > "$work/sites"
scripts/feature-off.sh guard "$work/sites" "$work/linted" "plain lint (scripts/plain-lint.sh's groups)"

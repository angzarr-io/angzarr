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
# The check that every body is linted reads the build's own record of each
# library's features (cargo's `compiler-artifact` messages): a crate with such
# a body that no group lints with its X off fails the pass.
#
# Usage: plain-lint.sh (from `just lint`). Prints clippy's diagnostics; exits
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

rc=0
for n in "${!groups[@]}"; do
    crates=${groups[$n]%%|*}
    read -ra args <<< "${groups[$n]#*|}"
    packages=()
    for crate in $crates; do packages+=(-p "$crate"); done
    status=0
    cargo clippy -q --message-format="$format" "${packages[@]}" --lib "${args[@]}" \
        -- -D warnings > "$work/$n.json" || status=$?
    jq -rj 'select(.reason == "compiler-message") | .message.rendered' "$work/$n.json"
    [ "$status" -eq 0 ] || rc=$status
    # Each linted library's features, as "<crate> <feature>" lines (and
    # "<crate>" alone), the crate as its package is named.
    for crate in $crates; do
        lib=${crate//-/_}
        jq -r --arg lib "$lib" --arg crate "$crate" \
            'select(.reason == "compiler-artifact" and .target.name == $lib
                and (.target.kind | index("lib")))
             | $crate, ($crate + " " + .features[])' "$work/$n.json"
    done >> "$work/linted"
done
[ "$rc" -eq 0 ] || exit 1

# Every `not(feature = "X")` outside the tests, as "<crate> <X>": the crate
# must be linted in some group with X off (in more groups than with X on).
while read -r crate feature; do
    groups_in=$(grep -cx "$crate" "$work/linted" || true)
    with_on=$(grep -cx "$crate $feature" "$work/linted" || true)
    if [ "$groups_in" -le "$with_on" ]; then
        echo "plain lint: $crate has a body under not(feature = \"$feature\") that no group lints with $feature off: add $crate to a group of scripts/plain-lint.sh where it is off"
        exit 1
    fi
done < <(grep -rnoE --include='*.rs' 'not\(\s*feature\s*=\s*"[^"]+"' crates/*/src \
    | grep -v '\.test\.rs:' \
    | sed -E 's#^crates/([^/]+)/.*feature\s*=\s*"([^"]+)"$#\1 \2#' | sort -u)

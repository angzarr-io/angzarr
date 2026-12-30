#!/usr/bin/env bash
# `just test`'s plain pass: the tests a feature compiles out, every
# `not(feature = "X")` in a crate's tests, run in a build where X is off.
#
# `test` builds the whole workspace's tests at once, so the features every
# dev-dependency turns on are on in it: `delete` in angzarr-ports
# (angzarr-store-remote's tests) and angzarr-store-sqlite (angzarr-embedded's
# and -embedded-host's), so their tests of the plain build, the delete that is
# not enabled, are compiled out of it. This
# runs the tests of every crate with such a test (scripts/feature-off.sh
# `sites tests`), those crates alone, as `just test-pkg` does: their own
# dev-dependencies are the only ones in the build.
#
# It builds them first with cargo's JSON messages, and scripts/feature-off.sh
# `guard` fails the pass (1) if a crate with such a test is built with its X
# on: a test no build runs. Then `_tests`, the gates' own run, on those crates.
#
# Usage: plain-test.sh (from `just test-plain`). Exits as `_tests` does (101:
# the tests did not build; 100: a test failed; 102: a doc test failed), or 1.
set -euo pipefail
root=$(cd "$(dirname "$0")/.." && pwd)
cd "$root"

work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT

scripts/feature-off.sh sites tests > "$work/sites"
mapfile -t crates < <(cut -d' ' -f1 "$work/sites" | sort -u)
if [ "${#crates[@]}" -eq 0 ]; then
    echo "plain test: no crate has a test a feature compiles out"
    exit 0
fi
packages=()
for crate in "${crates[@]}"; do packages+=(--package "$crate"); done

format=json-diagnostic-short
[ "${VERBOSE:-}" = 1 ] && format=json-diagnostic-rendered-ansi
status=0
cargo test --manifest-path "$root/Cargo.toml" --no-run -q --message-format="$format" "${packages[@]}" \
    > "$work/build.json" || status=$?
jq -rj 'select(.reason == "compiler-message") | .message.rendered' "$work/build.json"
[ "$status" -eq 0 ] || exit 101

scripts/feature-off.sh units test "$work/build.json" "${crates[@]}" > "$work/units"
scripts/feature-off.sh guard "$work/sites" "$work/units" "plain test (scripts/plain-test.sh)"

echo "plain test: ${crates[*]}"
exec just --justfile "$root/justfile" _tests "${crates[@]}"

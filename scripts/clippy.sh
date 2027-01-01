#!/usr/bin/env bash
# `cargo clippy ARGS...`, every warning denied, and `unwrap` and `expect`
# denied where clippy's own settings cannot tell: in production code alone.
# Every clippy run of `just lint` is one of these.
#
# The two lints run in the same pass, as warnings that fail nothing
# (`--force-warn`), and their places are judged here, so a pass costs what it
# did without them. Production code is the library and the programs of every
# crate of the workspace, a new one's too, but for:
#   - a crate whose Cargo.toml's description begins "Test-only". One that a
#     production crate depends on is no such crate, and fails the run;
#   - tests: every *.test.rs, the targets under tests/, benches/ and examples/,
#     and what is under `#[cfg(test)]` beside the code (clippy.toml's
#     allow-unwrap-in-tests and allow-expect-in-tests);
#   - what only a test's build turns on: the contract suites of angzarr-ports
#     and angzarr-bus (contract.rs, *_contract.rs, contract/), which are in no
#     other crate, and angzarr-embedded's `testing`;
#   - a build script, whose stop is how cargo is told that a build failed.
# A constant's (`const { .. }`) is clippy's own exception: it stops the
# compiler, never a program.
#
# Clippy sees neither in the body of a `macro_rules!`, nor one that is passed on
# by its path (`.map(Option::unwrap)`): a search of the same sources finds both.
# It reads lines, not Rust: a path by another name (`type Maybe = Option<u8>`) or
# a method's name handed to a macro passes it.
#
# Not held: the crate of `waiting` below, whose places are still there.
#
# Usage: clippy.sh ARGS... (from `just lint` and scripts/plain-lint.sh).
# Prints a line per diagnostic, `VERBOSE=1` the whole of each. CLIPPY_JSON: a
# file to leave cargo's messages in.
set -euo pipefail
waiting='["angzarr-codegen"]'
not_production='\.test\.rs$|^crates/angzarr-(ports|bus)/src/([a-z_]+_)?contract(\.rs$|/)|^crates/angzarr-embedded/src/testing\.rs$'

format=json-diagnostic-short
[ "${VERBOSE:-}" = 1 ] && format=json-diagnostic-rendered-ansi
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
json=${CLIPPY_JSON:-$work/messages.json}

cargo metadata --no-deps --offline --format-version 1 > "$work/metadata"
jq '[.packages[] | select((.description // "") | startswith("Test-only")) | .name]' \
    "$work/metadata" > "$work/test-only"
leaned_on=$(jq -r --slurpfile test_only "$work/test-only" '$test_only[0] as $t
    | .packages[] | select(.name as $n | $t | index($n) | not)
    | .name as $by | .dependencies[] | select(.kind != "dev" and (.name as $n | $t | index($n)))
    | "\($by) depends on \(.name), which its description calls test-only"' "$work/metadata")
if [ -n "$leaned_on" ]; then
    echo "$leaned_on"
    exit 1
fi

rc=0
cargo clippy -q --message-format="$format" "$@" -- -D warnings \
    --force-warn clippy::unwrap_used --force-warn clippy::expect_used > "$json" || rc=$?

jq -c --argjson waiting "$waiting" --arg not_production "$not_production" --slurpfile test_only "$work/test-only" --slurpfile metadata "$work/metadata" '
    ($metadata[0].packages | map({(.id): .name}) | add) as $name
    | select(.reason == "compiler-message")
    | (.message.code.code // "" | IN("clippy::unwrap_used", "clippy::expect_used")) as $stops
    | if $stops | not then .message.rendered
      else
        select(.target.kind | inside(["lib", "rlib", "cdylib", "staticlib", "proc-macro", "bin"]))
        | select($name[.package_id] as $n | $test_only[0] + $waiting | index($n) | not)
        | select(.message.spans | map(select(.is_primary).file_name
            | test($not_production)) | any | not)
        | .message.rendered | sub("warning"; "error")
      end' "$json" | awk '!seen[$0]++' | jq -rj . > "$work/shown"

jq -r --argjson waiting "$waiting" --slurpfile test_only "$work/test-only" '(.workspace_root + "/") as $root
    | .packages[] | select(.name as $n | $test_only[0] + $waiting | index($n) | not)
    | .manifest_path | ltrimstr($root) | rtrimstr("Cargo.toml") + "src"' "$work/metadata" \
    | xargs -I{} find {} -name '*.rs' | { grep -vE "$not_production" || true; } | xargs -r awk '
    FNR == 1 { within = 0 }
    { sub(/\/\/.*/, ""); match($0, /^ */); indent = RLENGTH }
    /macro_rules!/ { within = 1; opened = indent }
    /(Option|Result)(::<.*>)?::(unwrap|expect)(_err)?([^_a-z]|$)/ || within && /\.(unwrap|expect)(_err)?\(/ {
        printf "%s:%d: error: used `%s` where clippy does not look: a macro'"'"'s body, or its path\n",
            FILENAME, FNR, /expect/ ? "expect" : "unwrap"
    }
    /macro_rules!.*}$/ || indent == opened && /^ *[})]/ { within = 0 }' >> "$work/shown"
cat "$work/shown"
[ "$rc" -eq 0 ] || exit "$rc"
! grep -qE 'used `(unwrap|expect)' "$work/shown"

#!/usr/bin/env bash
# Self-test of the mutation pass's coverage of the workspace: every member
# (`cargo metadata`) is in a group of the weekly pass
# (.github/workflows/mutation.yml's GROUP_TABLE), under a threshold of the
# justfile's `mutation_thresholds`, and has its sources in what the full pass
# mutates (`_mutation-sources`). A member outside a group or the sources is
# never mutated; one under no threshold fails every push that changes it.
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd)
top=$(cd "$here/../.." && pwd)
fail() { echo "FAIL mutation-coverage.selftest: $*" >&2; exit 1; }

members=$(cargo metadata --format-version 1 --no-deps --offline --manifest-path "$top/Cargo.toml" \
    | jq -r '.packages[] | "\(.name) \(.manifest_path | sub("/Cargo.toml$"; ""))"')
[ -n "$members" ] || fail "cargo metadata listed no member"
table=$(awk '/GROUP_TABLE: \|/ { on = 1; next } on && /^ *run: \|/ { exit } on' \
    "$top/.github/workflows/mutation.yml")
grouped=$(jq -r '.[].crates | split(" ")[]' <<< "$table") || fail "mutation.yml's GROUP_TABLE does not parse"
thresholds=$(just --justfile "$top/justfile" --evaluate mutation_thresholds)
while read -r name dir; do
    dir=${dir#"$top"/}
    grep -qx -- "$name" <<< "$grouped" || fail "$name ($dir) is in no group of mutation.yml"
    tiered=0
    for t in $thresholds; do
        [[ $dir/ == "${t%%=*}"/* ]] && tiered=1
    done
    [ "$tiered" = 1 ] || fail "$dir is under no threshold of mutation_thresholds ($thresholds)"
done <<< "$members"

sources=$(just --justfile "$top/justfile" _mutation-sources)
while read -r name dir; do
    dir=${dir#"$top"/}
    grep -q -- "^$dir/" <<< "$sources" || fail "$name: no source of $dir is in _mutation-sources"
done <<< "$members"

# MUTANTS_ONLY narrows the sources to the members it names.
only=$(MUTANTS_ONLY=archlint just --justfile "$top/justfile" _mutation-sources)
[ -n "$only" ] || fail "MUTANTS_ONLY=archlint selected nothing"
if grep -v -q '^tools/archlint/' <<< "$only"; then
    fail "MUTANTS_ONLY=archlint selected another member's sources: $only"
fi
echo "ok   mutation-coverage.selftest"

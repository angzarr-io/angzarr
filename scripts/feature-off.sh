#!/usr/bin/env bash
# The code a feature compiles out, `not(feature = "X")` in a crate's sources,
# and the check that a build compiled it: shared by the plain passes,
# scripts/plain-lint.sh (`lint`) and scripts/plain-test.sh (`test`). The
# workspace's own passes build every target, so the features the
# dev-dependencies and defaults turn on are on in them, and such code is in
# none of their builds.
#
#   feature-off.sh sites bodies
#       "<crate> <X>" once for each X whose `not(feature = "X")` is in the
#       crate's code outside its tests (src/, but its *.test.rs).
#   feature-off.sh sites tests
#       the same for its tests (*.test.rs under src/, and tests/).
#   feature-off.sh units lib|test JSON CRATE...
#       From cargo's JSON messages in the file JSON, for each library unit
#       (lib) or test unit (test) of a CRATE that the build made: a line
#       "<crate>", then "<crate> <feature>" for each feature it was built with.
#   feature-off.sh guard SITES UNITS PASS
#       Exit 1, naming it, at the first site of the file SITES whose crate has
#       no unit in the file UNITS with that feature off; PASS names the pass.
set -euo pipefail
root=$(cd "$(dirname "$0")/.." && pwd)
cd "$root"

# "<path>:<line>:not(feature = "X"" for every match under the paths given.
matches() {
    grep -rnoE --include='*.rs' 'not\(\s*feature\s*=\s*"[^"]+"' "$@" 2>/dev/null || true
}

as_sites() {
    sed -E 's#^crates/([^/]+)/.*feature\s*=\s*"([^"]+)"$#\1 \2#' | sort -u
}

case ${1:-} in
sites)
    case ${2:-} in
    bodies) matches crates/*/src | { grep -v '\.test\.rs:' || true; } | as_sites ;;
    tests)
        {
            matches crates/*/src | grep '\.test\.rs:' || true
            matches crates/*/tests
        } | as_sites
        ;;
    *) echo "usage: feature-off.sh sites bodies|tests" >&2; exit 2 ;;
    esac
    ;;
units)
    kind=${2:-} json=${3:-}
    [[ $kind == lib || $kind == test ]] && [ -f "$json" ] && [ "$#" -ge 4 ] \
        || { echo "usage: feature-off.sh units lib|test JSON CRATE..." >&2; exit 2; }
    shift 3
    test=false
    [ "$kind" = test ] && test=true
    for crate in "$@"; do
        jq -r --arg manifest "$root/crates/$crate/Cargo.toml" --arg crate "$crate" --argjson test "$test" \
            'select(.reason == "compiler-artifact" and .manifest_path == $manifest
                and .profile.test == $test
                and ($test or (.target.kind | index("lib"))))
             | $crate, ($crate + " " + .features[])' "$json"
    done
    ;;
guard)
    sites=${2:-} units=${3:-} pass=${4:-}
    [ -f "$sites" ] && [ -f "$units" ] && [ -n "$pass" ] \
        || { echo "usage: feature-off.sh guard SITES UNITS PASS" >&2; exit 2; }
    while read -r crate feature; do
        built=$(grep -cx "$crate" "$units" || true)
        with_on=$(grep -cx "$crate $feature" "$units" || true)
        if [ "$built" -le "$with_on" ]; then
            echo "$pass: $crate has code under not(feature = \"$feature\") that no build of the pass compiles: it builds $crate with $feature on, or not at all"
            exit 1
        fi
    done < "$sites"
    ;;
*)
    echo "usage: feature-off.sh sites|units|guard ..." >&2
    exit 2
    ;;
esac

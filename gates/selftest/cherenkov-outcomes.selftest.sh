#!/usr/bin/env bash
# Self-test of the Cherenkov mutation gate's conversion, gates/cherenkov-outcomes.sh,
# and its hand-off to `_mutants-verdict`, over fixture event streams
# (`cherenkov run --format json`): each verdict lands in the outcome the
# threshold rule counts it as; a mutant planned and never decided is found but
# not tested; a mutant decided in a file outside the scoped list (exit 5) and an
# `error` verdict (exit 6) are refused; a run whose every mutant is unsupported
# or unviable judged nothing and fails; and the recipe refuses to run with no
# cherenkov on PATH.
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd)
top=$(cd "$here/../.." && pwd)
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
fail() { echo "FAIL cherenkov-outcomes.selftest: $*" >&2; exit 1; }
convert=$top/gates/cherenkov-outcomes.sh
thresholds="crates=90"

# stream <name> <file:verdict> ...: planned then decided events for each mutant;
# a spec ending ":planned" is planned and never decided.
stream() {
    local name=$1; shift
    local n=0 file verdict
    : > "$tmp/$name.jsonl"
    for spec in "$@"; do
        n=$((n + 1))
        file=${spec%%:*} verdict=${spec#*:}
        jq -nc --arg f "$file" --arg id "m$n" '{event:"mutant.planned",id:$id,file:$f,line:1,column:1,function:"f",description:"d"}' >> "$tmp/$name.jsonl"
        [ "$verdict" = planned ] || \
            jq -nc --arg f "$file" --arg id "m$n" --arg v "$verdict" '{event:"mutant.decided",id:$id,file:$f,line:1,column:1,function:"f",description:"d",verdict:$v}' >> "$tmp/$name.jsonl"
    done
}
# judged <name> <rc-of-conversion-var>: convert, then the verdict; prints nothing.
A=crates/core/a.rs
printf '%s\n' "$A" crates/core/b.rs > "$tmp/allowed"
run() { # name -> sets conv rc, verdict rc
    mkdir -p "$tmp/out-$1"
    conv=0; "$convert" "$tmp/allowed" "$tmp/out-$1" "$tmp/$1.jsonl" || conv=$?
    verdict=0
    if [ "$conv" = 0 ]; then
        just --justfile "$top/justfile" _mutants-verdict mutants-selftest "$tmp/out-$1" 0 "$thresholds" >"$tmp/out-$1/said" 2>&1 || verdict=$?
    fi
}

# Every verdict maps; 9 killed, 1 timeout (counted killed), 1 unviable: passes.
specs=(); for i in 1 2 3 4 5 6 7 8 9; do specs+=("$A:killed"); done
specs+=("$A:timeout" "$A:unviable")
stream pass "${specs[@]}"; run pass
[ "$conv" = 0 ] && [ "$verdict" = 0 ] || fail "a passing run: conv $conv verdict $verdict: $(cat "$tmp/out-pass/said")"
[ "$(jq '.total_mutants' "$tmp/out-pass/mutants.out/outcomes.json")" = 11 ] || fail "total_mutants"

# survived, not-called and not-reached are missed: 9 of 12 killed is below 90.
stream miss "$A:killed" "$A:killed" "$A:killed" "$A:killed" "$A:killed" "$A:killed" "$A:killed" "$A:killed" "$A:killed" "$A:survived" "$A:not-called" "$A:not-reached"; run miss
[ "$conv" = 0 ] && [ "$verdict" = 1 ] || fail "survivors passed: conv $conv verdict $verdict"
[ "$(wc -l < "$tmp/out-miss/mutants.out/missed.txt")" = 3 ] || fail "missed.txt: $(cat "$tmp/out-miss/mutants.out/missed.txt")"
grep -q "9/12 killed" "$tmp/out-miss/said" || fail "kill rate said: $(cat "$tmp/out-miss/said")"

# A mutant planned and never decided: found but not tested.
stream undecided "$A:killed" "$A:planned"; run undecided
[ "$conv" = 0 ] && [ "$verdict" = 1 ] || fail "an undecided mutant passed: conv $conv verdict $verdict"
grep -q "2 mutants found but 1 tested" "$tmp/out-undecided/said" || fail "undecided said: $(cat "$tmp/out-undecided/said")"

# Unsupported counts neither way, is listed, and an all-unsupported run judged nothing.
stream unsup "$A:killed" "$A:unsupported"; run unsup
[ "$conv" = 0 ] && [ "$verdict" = 0 ] || fail "an unsupported mutant failed a run: $verdict"
[ "$(wc -l < "$tmp/out-unsup/mutants.out/unsupported.txt")" = 1 ] || fail "unsupported.txt"
stream allunsup "$A:unsupported" "$A:unviable"; run allunsup
[ "$conv" = 0 ] && [ "$verdict" = 1 ] || fail "a run that judged nothing passed: $verdict"

# A mutant outside the scoped files is refused (exit 5) and named.
stream outside "$A:killed" "crates/core/elsewhere.rs:killed"; run outside
[ "$conv" = 5 ] || fail "a file outside the scope was not refused: $conv"
grep -qx "crates/core/elsewhere.rs" "$tmp/out-outside/outside.txt" || fail "outside.txt: $(cat "$tmp/out-outside/outside.txt")"

# An errored mutant is refused (exit 6).
stream errored "$A:killed" "$A:error"; run errored
[ "$conv" = 6 ] || fail "an errored mutant was not refused: $conv"

# No cherenkov on PATH: the recipe fails rather than skipping.
mkdir -p "$tmp/bin"
# sh: just's own shell, which loads the justfile's MAKEFLAGS (gates/jobserver.sh).
for tool in just bash sh; do ln -s "$(command -v "$tool")" "$tmp/bin/$tool"; done
if said=$(PATH="$tmp/bin" just --justfile "$top/justfile" _require-cherenkov selftest 2>&1); then
    fail "passed without cherenkov: $said"
fi
grep -q "cherenkov is not installed" <<< "$said" || fail "the refusal names cherenkov: $said"
echo "ok   cherenkov-outcomes.selftest"

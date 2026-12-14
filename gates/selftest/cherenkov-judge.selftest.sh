#!/usr/bin/env bash
# Self-test of `_cherenkov-judge`'s check for files the run did not build: a
# file `cherenkov plan` has mutants for and the run planned none of fails the
# gate (exit 8), and only such a file. A file with no mutants at all (a
# lib.rs of `mod` lines) and a file whose every mutant the family's config
# excludes (as an equivalent mutant is, with an `exclude_re`) were built, and
# the gate judges the rest.
#
# The recipe runs as it is, in a throwaway git tree holding the repository's
# justfiles and gates and a one-crate workspace, with a stand-in `cherenkov`
# first on PATH. The stand-in does what Cherenkov does with a family config
# (checked against cherenkov 0.1.0): `plan --config` and `run --config` drop
# the mutants its `exclude_re` matches, so the run plans none of them, and
# `plan --no-config` lists them all.
set -euo pipefail
# The throwaway tree is its own repository: a caller's git environment (a
# hook run from a linked worktree exports GIT_DIR) must not reach it.
while IFS= read -r v; do unset "$v"; done < <(git rev-parse --local-env-vars)
here=$(cd "$(dirname "$0")" && pwd)
top=$(cd "$here/../.." && pwd)
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
fail() { echo "FAIL cherenkov-judge.selftest: $*" >&2; exit 1; }

# The tree: the repository's recipes, and crates/demo, whose a.rs has two
# mutants, excluded.rs one its config excludes, lib.rs (its `mod` lines)
# none, and unbuilt.rs one the run does not build.
tree=$tmp/tree
mkdir -p "$tree/just" "$tree/.cargo" "$tree/crates/demo/src"
cp -r "$top/gates" "$tree/"
cp "$top/justfile" "$tree/"
cp "$top/just/core.just" "$tree/just/"
printf '[workspace]\nmembers = ["crates/demo"]\nresolver = "2"\n' > "$tree/Cargo.toml"
printf '[package]\nname = "demo"\nversion = "0.1.0"\nedition = "2021"\n' > "$tree/crates/demo/Cargo.toml"
for f in a excluded unbuilt; do echo "// $f" > "$tree/crates/demo/src/$f.rs"; done
printf 'mod a;\nmod excluded;\nmod unbuilt;\n' > "$tree/crates/demo/src/lib.rs"
printf "exclude_re = ['''crates/demo/src/excluded\\\\.rs:''']\n" > "$tree/.cargo/mutants.toml"
(cd "$tree" && cargo generate-lockfile --offline -q && git init -q . && git add -A \
    && git -c user.name=selftest -c user.email=selftest@invalid commit -qm tree) \
    || fail "the throwaway tree could not be made"

# The stand-in: each mutant is "file|excluded", one a line, of $FAKE_MUTANTS;
# a file named in $FAKE_UNBUILT is not in the run's build.
mkdir -p "$tmp/bin"
cat > "$tmp/bin/cherenkov" <<'F'
#!/usr/bin/env bash
set -euo pipefail
[ "${1:-}" = --version ] && { echo "cherenkov selftest"; exit 0; }
cmd=$1; shift
files=() config=0
while [ $# -gt 0 ]; do
    case $1 in
        -f) files+=("$2"); shift ;;
        --config) config=1; shift ;;
        --exclude|--format|--test-workspace) shift ;;
    esac
    shift
done
n=0
while IFS='|' read -r file excluded; do
    [ -n "$file" ] || continue
    n=$((n + 1))
    printf '%s\n' "${files[@]}" | grep -qx -- "$file" || continue
    [ "$config" = 1 ] && [ "$excluded" = 1 ] && continue
    if [ "$cmd" = plan ]; then
        echo "$file:$n:1: replace f -> u32 with 0"
    elif ! grep -qx -- "$file" <<< "${FAKE_UNBUILT:-}"; then
        jq -nc --arg f "$file" --arg id "m$n" '{event:"mutant.planned",id:$id,file:$f,line:1,column:1,function:"f",description:"d"}'
        jq -nc --arg f "$file" --arg id "m$n" '{event:"mutant.decided",id:$id,file:$f,line:1,column:1,function:"f",description:"d",verdict:"killed"}'
    fi
done <<< "${FAKE_MUTANTS:-}"
[ "$cmd" = plan ] || echo '{"event":"run.finished","status":"passed"}'
F
chmod +x "$tmp/bin/cherenkov"
export FAKE_MUTANTS="crates/demo/src/a.rs|0
crates/demo/src/a.rs|0
crates/demo/src/excluded.rs|1
crates/demo/src/unbuilt.rs|0"

# judge <name> <file>...: the gate over the files; sets rc and said.
judge() {
    local name=$1; shift
    printf '%s\n' "$@" > "$tmp/$name.files"
    rc=0
    said=$(PATH="$tmp/bin:$PATH" GATE_LOG_DIR="$tmp/logs-$name" \
        just --justfile "$tree/justfile" _cherenkov-judge mutants-selftest "$tmp/$name.files" 2>&1) || rc=$?
}

# A file with no mutants: no verdict to give, and no failure.
judge mods crates/demo/src/lib.rs
[ "$rc" = 0 ] || fail "a file with no mutants failed the gate (exit $rc): $said"
grep -q "no mutants" <<< "$said" || fail "a file with no mutants: $said"

# A file whose every mutant its config excludes, beside one judged: built.
judge excluded crates/demo/src/a.rs crates/demo/src/excluded.rs
[ "$rc" = 0 ] || fail "a file whose mutants are all excluded failed the gate (exit $rc): $said"
grep -q "2/2 killed" <<< "$said" || fail "the judged file's verdict: $said"

# A file the run did not build fails the gate, and is named.
export FAKE_UNBUILT=crates/demo/src/unbuilt.rs
judge unbuilt crates/demo/src/a.rs crates/demo/src/unbuilt.rs
unset FAKE_UNBUILT
[ "$rc" = 8 ] || fail "a file the run did not build passed (exit $rc): $said"
grep -q "crates/demo/src/unbuilt.rs" "$tmp/logs-unbuilt/mutants-selftest/unbuilt.txt" \
    || fail "unbuilt.txt: $(cat "$tmp/logs-unbuilt/mutants-selftest/unbuilt.txt" 2>/dev/null)"
echo "ok   cherenkov-judge.selftest"

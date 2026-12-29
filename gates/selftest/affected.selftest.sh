#!/usr/bin/env bash
# Self-test of gates/affected.sh, the selection of what a commit changes that
# the commit hook's tests (`test-commit`, `test-staged`) judge. A crate it
# misses is a crate the commit hook does not test; a staged workspace-wide
# file it reads as one crate's leaves the rest untested until the push. The
# hook tests the staged crates alone (the owner's rule: the hook's workspace
# clippy type-checks every dependent, the push tests them), so a dependent it
# selects is a commit slowed for nothing; `--dependents` (`just test-staged
# dependents`, by hand) adds them.
#
# Over a throwaway workspace (a, b depending on a, c alone; d, whose tests alone depend
# on c, and e depending on d): a staged change
# to a selects a alone, and with `--dependents` a and its dependent b; one to
# c selects c alone, with `--dependents` d too and never e; a staged file in no crate and not
# workspace-wide selects nothing; a staged workspace-wide file, or Rust
# source no crate owns, selects the workspace, in either mode.
set -euo pipefail
while IFS= read -r v; do unset "$v"; done < <(git rev-parse --local-env-vars)
here=$(cd "$(dirname "$0")" && pwd)
root=$(dirname "$(dirname "$here")")
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
fail() { echo "FAIL affected.selftest: $*" >&2; exit 1; }

ws=$tmp/ws
mkdir -p "$ws"/crates/{a,b,c,d,e}/src
cat > "$ws/Cargo.toml" <<'T'
[workspace]
resolver = "2"
members = ["crates/*"]
T
for crate in a b c d e; do
    printf '[package]\nname = "%s"\nversion = "0.0.0"\nedition = "2021"\n' "$crate" > "$ws/crates/$crate/Cargo.toml"
    echo "pub fn f() {}" > "$ws/crates/$crate/src/lib.rs"
done
printf '\n[dependencies]\na = { path = "../a" }\n' >> "$ws/crates/b/Cargo.toml"
printf '\n[dependencies]\nd = { path = "../d" }\n' >> "$ws/crates/e/Cargo.toml"
printf '\n[dev-dependencies]\nc = { path = "../c" }\n' >> "$ws/crates/d/Cargo.toml"
echo "readme" > "$ws/README.md"
echo "# lock" > "$ws/Cargo.lock"
git -C "$ws" init -q
git -C "$ws" -c user.name=t -c user.email=t@t add -A
git -C "$ws" -c user.name=t -c user.email=t@t commit -qm init
wide="Cargo.toml Cargo.lock clippy.toml"

# expect [--dependents] <description> <expected output> <path>...: stage a
# one-line change to each path, and the selection is the expected one.
expect() {
    local mode=() what want got
    if [ "$1" = --dependents ]; then mode=(--dependents); shift; fi
    what=$1 want=$2
    shift 2
    git -C "$ws" reset -q --hard
    for path in "$@"; do
        mkdir -p "$(dirname "$ws/$path")"
        case $path in *.rs) echo "// changed" ;; *) echo "# changed" ;; esac >> "$ws/$path"
        git -C "$ws" add "$path"
    done
    got=$(cd "$ws" && "$root/gates/affected.sh" ${mode[@]+"${mode[@]}"} "$ws" "$wide") || fail "$what: affected.sh failed"
    [ "$got" = "$want" ] || fail "$what: expected [$want], got [$got]"
}

expect "a crate, not its dependent" $'changed a\na' crates/a/src/lib.rs
expect "a crate no crate depends on" $'changed c\nc' crates/c/src/lib.rs
expect "a manifest is its crate's" $'changed c\nc' crates/c/Cargo.toml
expect "two crates" $'changed a c\na\nc' crates/a/src/lib.rs crates/c/src/lib.rs
expect "a file in no crate" none README.md
expect "a workspace-wide file" "workspace Cargo.lock" Cargo.lock
expect "Rust no crate owns" "workspace src/stray.rs" src/stray.rs
expect --dependents "a crate and its dependent" $'changed a\na\nb' crates/a/src/lib.rs
expect --dependents "a crate no crate depends on" $'changed e\ne' crates/e/src/lib.rs
expect --dependents "a crate that another's tests depend on" $'changed c\nc\nd' crates/c/src/lib.rs
expect --dependents "two crates and a dependent" $'changed a c\na\nb\nc\nd' crates/a/src/lib.rs crates/c/src/lib.rs
expect --dependents "a file in no crate" none README.md
expect --dependents "a workspace-wide file" "workspace Cargo.lock" Cargo.lock

# A push's range is judged as committed, whatever is staged beside it.
git -C "$ws" reset -q --hard
base=$(git -C "$ws" rev-parse HEAD)
echo "// changed" >> "$ws/crates/a/src/lib.rs"
git -C "$ws" -c user.name=t -c user.email=t@t commit -qam a
echo "// changed" >> "$ws/crates/c/src/lib.rs"
git -C "$ws" add -A
got=$(cd "$ws" && "$root/gates/affected.sh" --dependents --range "$base..HEAD" "$ws" "$wide")
[ "$got" = $'changed a\na\nb' ] || fail "a range: got [$got]"
echo "ok   affected.selftest"

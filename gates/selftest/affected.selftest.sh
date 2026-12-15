#!/usr/bin/env bash
# Self-test of gates/affected.sh, the one selection of what a commit changes
# that the commit hook's tests (`test-staged`) and its clippy (`lint-staged`)
# both use. A crate it misses is a crate the commit hook neither tests nor
# lints; a staged workspace-wide file it reads as one crate's leaves the rest
# unjudged until the push.
#
# Over a throwaway workspace (a, b depending on a, c alone): a staged change
# to a selects a and its dependent b; one to c selects c alone; a staged file
# in no crate and not workspace-wide selects nothing; a staged
# workspace-wide file, or Rust source no crate owns, selects the workspace.
set -euo pipefail
while IFS= read -r v; do unset "$v"; done < <(git rev-parse --local-env-vars)
here=$(cd "$(dirname "$0")" && pwd)
root=$(dirname "$(dirname "$here")")
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
fail() { echo "FAIL affected.selftest: $*" >&2; exit 1; }

ws=$tmp/ws
mkdir -p "$ws/crates/a/src" "$ws/crates/b/src" "$ws/crates/c/src"
cat > "$ws/Cargo.toml" <<'T'
[workspace]
resolver = "2"
members = ["crates/a", "crates/b", "crates/c"]
T
for crate in a b c; do
    printf '[package]\nname = "%s"\nversion = "0.0.0"\nedition = "2021"\n' "$crate" > "$ws/crates/$crate/Cargo.toml"
    echo "pub fn f() {}" > "$ws/crates/$crate/src/lib.rs"
done
printf '\n[dependencies]\na = { path = "../a" }\n' >> "$ws/crates/b/Cargo.toml"
echo "readme" > "$ws/README.md"
echo "# lock" > "$ws/Cargo.lock"
git -C "$ws" init -q
git -C "$ws" -c user.name=t -c user.email=t@t add -A
git -C "$ws" -c user.name=t -c user.email=t@t commit -qm init
wide="Cargo.toml Cargo.lock clippy.toml"

# expect <description> <expected output> <path>...: stage a one-line change
# to each path, and the selection is the expected one.
expect() {
    local what=$1 want=$2 got
    shift 2
    git -C "$ws" reset -q --hard
    for path in "$@"; do
        mkdir -p "$(dirname "$ws/$path")"
        case $path in *.rs) echo "// changed" ;; *) echo "# changed" ;; esac >> "$ws/$path"
        git -C "$ws" add "$path"
    done
    got=$(cd "$ws" && "$root/gates/affected.sh" "$ws" "$wide") || fail "$what: affected.sh failed"
    [ "$got" = "$want" ] || fail "$what: expected [$want], got [$got]"
}

expect "a crate and its dependent" $'changed a\na\nb' crates/a/src/lib.rs
expect "a crate no crate depends on" $'changed c\nc' crates/c/src/lib.rs
expect "a manifest is its crate's" $'changed c\nc' crates/c/Cargo.toml
expect "two crates" $'changed a c\na\nb\nc' crates/a/src/lib.rs crates/c/src/lib.rs
expect "a file in no crate" none README.md
expect "a workspace-wide file" "workspace Cargo.lock" Cargo.lock
expect "Rust no crate owns" "workspace src/stray.rs" src/stray.rs
echo "ok   affected.selftest"

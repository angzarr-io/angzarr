#!/usr/bin/env bash
# Self-test of scripts/scaffold-pins.sh, over a repository made for it: a call that the
# pin lacks is refused unless listed; the list passes in the commit that adds the call
# and on main itself, and is refused in the next change; and it is refused once stale.
set -euo pipefail
while IFS= read -r v; do unset "$v"; done < <(git rev-parse --local-env-vars)
here=$(cd "$(dirname "$0")" && pwd)
check=$(dirname "$(dirname "$here")")/scripts/scaffold-pins.sh
repo=$(mktemp -d)
trap 'rm -rf "$repo"' EXIT
export SCAFFOLD_PINS_ROOT=$repo
export GIT_AUTHOR_NAME=t GIT_AUTHOR_EMAIL=t@t GIT_COMMITTER_NAME=t GIT_COMMITTER_EMAIL=t@t
fail() { echo "FAIL scaffold-pins.selftest: $*" >&2; exit 1; }
passes() { local out; out=$("$check" 2>&1) || fail "$1 was refused: $out"; [ -z "$out" ] || fail "a pass must be silent: $out"; }
refuses() { local out rc=0; out=$("$check" 2>&1) || rc=$?; [ "$rc" = 1 ] || fail "$1 exited $rc"; grep -q "$2" <<< "$out" || fail "$1: $out"; }
commit() { git -C "$repo" add -A; git -C "$repo" -c core.hooksPath=/dev/null commit -qm "$1"; git -C "$repo" rev-parse HEAD; }
# The templates, pinned at `$1`, with the list `$2`.
app() {
    printf '// not-at-the-pins:%s\npub const ANGZARR_BUILD_REV: &str = "%s";\npub const ANGZARR_EMBEDDED_REV: &str = "%s";\n    "angzarr_build::generate() angzarr_embedded::App"\n' \
        "$2" "$1" "$1" > "$repo/crates/angzarr-codegen/src/app.rs"
}

git init -q -b main "$repo"
mkdir -p "$repo"/crates/angzarr-{codegen,build,embedded}/src
echo 'pub fn wire() {}' > "$repo/crates/angzarr-build/src/lib.rs"
printf 'pub use app::{\n    App, Other,\n};\n' > "$repo/crates/angzarr-embedded/src/lib.rs"
old=$(commit old)

echo 'pub fn generate() {}' > "$repo/crates/angzarr-build/src/lib.rs"
app "$old" ''
refuses "a call that the pin lacks" "angzarr_build::generate"
app "$old" ' angzarr_build::generate'
passes "a call listed in the change that adds it"
new=$(commit new)
git -C "$repo" update-ref refs/remotes/origin/main "$new"
passes "main's own commit"
echo > "$repo/other"
commit next > /dev/null
refuses "the change after it" "move ANGZARR_BUILD_REV"
app "$new" ' angzarr_build::generate'
refuses "a list that is stale" "but there"
app "$new" ''
passes "pins that were moved"
echo "ok   scaffold-pins.selftest"

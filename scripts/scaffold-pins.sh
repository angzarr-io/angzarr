#!/usr/bin/env bash
# A scaffolded application builds against angzarr at the commits that the generator
# pins (ANGZARR_BUILD_REV and ANGZARR_EMBEDDED_REV, crates/angzarr-codegen/src/app.rs).
# So each item of angzarr's that the scaffold's templates in that file call must be
# public there. A commit cannot pin itself, so one that adds such an item lists it as
# `not-at-the-pins:`. It fails
#   - on a call that the pinned commit lacks and the list does not have;
#   - on a listed one that the pinned commit has, or that no template calls;
#   - on a list that main has already, in a change that comes after it: main then has a
#     commit to pin. On main's own commit it passes, as a merge cannot know its hash.
#
# SCAFFOLD_PINS_ROOT names another checkout, for the self-test.
# Silent on a pass; on a failure the first line is the summary; exit 1.
set -euo pipefail
root=${SCAFFOLD_PINS_ROOT:-$(cd "$(dirname "$0")/.." && pwd)}
app=crates/angzarr-codegen/src/app.rs
# A CI container's checkout is another user's.
git() { command git -c safe.directory='*' -C "$root" "$@"; }

rev() { sed -n "s/^pub const $1: &str = \"\([0-9a-f]*\)\";.*/\1/p" "$root/$app"; }
listed() { sed -n 's|^// not-at-the-pins:||p' | tr -s ' ' '\n' | sed '/^$/d' | sort -u; }
build=$(rev ANGZARR_BUILD_REV) embedded=$(rev ANGZARR_EMBEDDED_REV)
calls=$(grep -vE '^ *//|^use ' "$root/$app" | grep -oE '\bangzarr_[a-z_]+::[A-Za-z0-9_]+' | sort -u)
if [ -z "$build" ] || [ -z "$embedded" ] || [ -z "$calls" ]; then
    echo "scaffold pins: no pins, or no calls, found in $app, so nothing below can be believed"
    exit 1
fi
for commit in "$build" "$embedded"; do
    # A shallow checkout, as CI's, has the last commit alone.
    git cat-file -e "$commit^{commit}" 2>/dev/null \
        || git fetch -q --depth=1 origin "$commit" \
        || { echo "scaffold pins: the pinned commit $commit cannot be fetched"; exit 1; }
done

# Whether crate `$2` at commit `$1` makes `$3` public at its root.
has() {
    local source
    source=$(git show "$1:crates/$2/src/lib.rs" 2>/dev/null) || return 1
    grep -qE "^(pub (async )?(fn|struct|enum|trait|type|mod|const|use) $3\b|macro_rules! $3\b)" <<< "$source" \
        || tr '\n' ' ' <<< "$source" | grep -oE 'pub use [^;]*;' | grep -qwE "$3"
}
lacking=""
for call in $calls; do
    crate=${call%%::*} commit=$embedded
    [ "$crate" = angzarr_build ] && commit=$build
    has "$commit" "${crate//_/-}" "${call##*::}" || lacking+="$call"$'\n'
done
lacking=$(sed '/^$/d' <<< "$lacking")
known=$(listed < "$root/$app")

missing=$(comm -23 <(echo "$lacking") <(echo "$known") | sed '/^$/d')
if [ -n "$missing" ]; then
    echo "scaffold pins: a scaffolded application calls what the pinned commits do not have; pin one on main that does, or, where this change adds it, list it as not-at-the-pins in $app"
    echo "$missing"
    exit 1
fi
stale=$(comm -13 <(echo "$lacking") <(echo "$known") | sed '/^$/d')
if [ -n "$stale" ]; then
    echo "scaffold pins: listed as not-at-the-pins in $app, but there, or not called"
    echo "$stale"
    exit 1
fi
main=$(git rev-parse -q --verify refs/remotes/origin/main || true)
if [ -n "$known" ] && [ -n "$main" ] && [ "$main" != "$(git rev-parse HEAD)" ] \
    && git merge-base --is-ancestor "$main" HEAD \
    && [ "$(git show "$main:$app" | listed)" = "$known" ]; then
    echo "scaffold pins: main has what $app lists as not-at-the-pins: move ANGZARR_BUILD_REV and ANGZARR_EMBEDDED_REV to $main and empty the list"
    echo "$known"
    exit 1
fi

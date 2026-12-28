#!/usr/bin/env bash
# The dev image's name and pin check (just/dev-image.just), in a scratch
# repository. Why: the tag is what says which commit an image is of, so a
# release's name must be given to the release alone, and versionator counts
# from any tag as if it were one; and a wasm-bindgen runner of another version
# than Cargo.lock's refuses every wasm32 test in the image; and a workflow left
# at an older digest runs its gates with other tools than the rest, as an image
# of deploy/ would be built with others.
set -euo pipefail
top=$(cd "$(dirname "$0")/../.." && pwd)
tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
fail() { echo "FAIL dev-image self-test: $*" >&2; exit 1; }
# A hook's git variables would point the scratch repository at this one.
while IFS= read -r var; do unset "$var"; done < <(git rev-parse --local-env-vars)

mkdir -p "$tmp/just" "$tmp/scripts" "$tmp/.devcontainer" "$tmp/.github" "$tmp/deploy"
cp "$top/deploy/Containerfile" "$tmp/deploy/"
cp -R "$top/.github/workflows" "$tmp/.github/"
cp "$top/just/dev-image.just" "$tmp/just/"
cp "$top/scripts/tool-versions.sh" "$tmp/scripts/"
cp "$top/.devcontainer/Containerfile" "$tmp/.devcontainer/"
cp "$top/Cargo.lock" "$top/VERSION" "$top/.versionator.yaml" "$tmp/"
echo "mod dev-image 'just/dev-image.just'" > "$tmp/justfile"
cd "$tmp"
git init -q
git config user.name selftest
git config user.email selftest@invalid
git config commit.gpgsign false
git config tag.gpgsign false
git add -A
git commit -qm one
image=ghcr.io/angzarr-io/angzarr-dev
version=v$(cat VERSION)
dev="$image:$version-dev\.[0-9]{14}\.g[0-9a-f]{7}"
expect() {
    local got
    got=$(just dev-image::name) || fail "$1: no name"
    [[ $got =~ ^$2$ ]] || fail "$1: '$got' is not $2"
    # What a registry takes for a tag.
    [[ ${got##*:} =~ ^[A-Za-z0-9_][A-Za-z0-9_.-]{0,127}$ ]] || fail "$1: '$got' holds no tag a registry takes"
}

expect "an untagged commit" "$dev"
git tag attic/x
expect "a commit with a tag that is no version" "$dev"
git tag "$version"
expect "the release" "$image:$version"
: > untracked
expect "the release beside an untracked file" "$image:$version"
echo >> Cargo.lock
expect "a changed file on the release" "$dev\.dirty"
git commit -qam two
expect "a commit past the release" "$dev"

just dev-image::check > /dev/null || fail "the pins of this tree disagree"
# In a hook of a worktree git's variables are set, and git then takes the
# folder a recipe starts in for the top of the tree.
GIT_DIR=$tmp/.git just dev-image::check > /dev/null || fail "the check does not find the tree in a git hook"
sed -i.bak 's/^ARG WASM_BINDGEN_VERSION=.*/ARG WASM_BINDGEN_VERSION=0.0.1/' .devcontainer/Containerfile
if just dev-image::check > /dev/null 2>&1; then fail "a wasm-bindgen other than the lock's passed"; fi
mv .devcontainer/Containerfile.bak .devcontainer/Containerfile
sed -i.bak 's/@sha256:[0-9a-f]*/@sha256:1/' .github/workflows/mutation.yml
if just dev-image::check > /dev/null 2>&1; then fail "a workflow on another image passed"; fi
mv .github/workflows/mutation.yml.bak .github/workflows/mutation.yml
sed -i.bak 's/angzarr-dev@sha256:[0-9a-f]*/angzarr-dev@sha256:1/' deploy/Containerfile
if just dev-image::check > /dev/null 2>&1; then fail "images built in another image passed"; fi

echo "ok   dev-image self-test"

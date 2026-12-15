#!/usr/bin/env bash
# Whether `just check` (gates/pre-push.sh, the pre-push step after
# `push-check`) tests the very tree a push carries, so that push-check's own
# run of every test would be the same run twice.
#
#     gates/push-covered.sh <root> < <git's pushed refs>
#
# Exits 0, printing why, when exactly one ref is pushed, its commit's tree is
# HEAD's, and the working tree of <root> is clean (no change to a tracked
# file, staged or not, and no untracked file): `check` tests the working
# tree, which is then that commit's tree. Exits 1 otherwise, printing
# nothing: push-check tests the commit alone in its throwaway tree.
set -euo pipefail
root=$1
mapfile -t refs
[ "${#refs[@]}" -eq 1 ] || exit 1
read -r _ local_sha _ _ <<< "${refs[0]}"
[ -n "${local_sha:-}" ] || exit 1
pushed=$(git -C "$root" rev-parse --verify --quiet "$local_sha^{tree}") || exit 1
head=$(git -C "$root" rev-parse --verify --quiet "HEAD^{tree}") || exit 1
[ "$pushed" = "$head" ] || exit 1
[ -z "$(git -C "$root" status --porcelain --untracked-files=all)" ] || exit 1
echo "its tree is the clean working tree's, which just check's test (gates/pre-push.sh, next) runs every test of; a failure there refuses the push"

#!/usr/bin/env bash
# What the staged change touches: the commit hook's selection of the crates
# its tests judge (`test-staged`, inside the staged tree).
#
#     gates/affected.sh [--dependents] <root> "<workspace_wide globs>"
#
# Maps each path of `git diff --cached HEAD` to the workspace crate owning it
# (the longest manifest directory it is under, from cargo metadata of <root>).
# Those crates alone are judged: the commit hook's clippy type-checks every
# dependent against the change, and the push tests the whole workspace. With
# `--dependents`, it closes over the workspace crates depending on those
# (normal, dev or build), transitively. Prints one of:
#
#     workspace <path>      <path> is workspace-wide (one of the globs, `*`
#                           crossing `/`), or Rust source or a manifest no
#                           crate owns (a crate moved or removed): judge the
#                           whole workspace.
#     none                  no staged path is in a crate.
#     changed <crate>...    the crates changed, then one line per crate to
#                           judge (those, and with `--dependents` their
#                           dependents), sorted.
set -euo pipefail
dependents=
if [ "${1:-}" = --dependents ]; then dependents=1; shift; fi
root=$1
read -ra wide <<< "${2:-}"
meta=$(cargo metadata --format-version 1 --no-deps --offline --manifest-path "$root/Cargo.toml")
declare -A dir_of=() selected=()
while IFS=$'\t' read -r name dir; do dir_of[$name]=$dir; done < <(jq -r --arg root "$root/" \
    '.packages[] | "\(.name)\t\(.manifest_path | ltrimstr($root) | rtrimstr("/Cargo.toml"))"' <<< "$meta")
whole=
while IFS= read -r -d '' path; do
    for pattern in ${wide[@]+"${wide[@]}"}; do
        # shellcheck disable=SC2053 # the glob is the point
        [[ $path == $pattern ]] && whole="$path"
    done
    owner= owner_dir=
    for name in "${!dir_of[@]}"; do
        dir=${dir_of[$name]}
        if [[ $path == "$dir"/* && ${#dir} -gt ${#owner_dir} ]]; then owner=$name owner_dir=$dir; fi
    done
    if [ -n "$owner" ]; then
        selected[$owner]=1
    elif [[ $path == *.rs || $path == */Cargo.toml ]]; then
        whole="$path"
    fi
done < <(git -C "$root" diff --cached --name-only --no-renames -z HEAD)
if [ -n "$whole" ]; then
    echo "workspace $whole"
    exit 0
fi
if [ "${#selected[@]}" -eq 0 ]; then
    echo none
    exit 0
fi
changed=$(printf '%s\n' "${!selected[@]}" | sort | tr '\n' ' ')
mapfile -t edges < <(jq -r '[.packages[].name] as $ws | .packages[] as $p
    | $p.dependencies[] | select(.path != null and (.name as $n | any($ws[]; . == $n)))
    | "\(.name)\t\($p.name)"' <<< "$meta")
grew=$dependents
while [ -n "$grew" ]; do
    grew=
    for edge in ${edges[@]+"${edges[@]}"}; do
        IFS=$'\t' read -r dep dependent <<< "$edge"
        if [ -n "${selected[$dep]:-}" ] && [ -z "${selected[$dependent]:-}" ]; then
            selected[$dependent]=1
            grew=1
        fi
    done
done
echo "changed ${changed% }"
printf '%s\n' "${!selected[@]}" | sort

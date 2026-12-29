#!/usr/bin/env bash
# What a change touches: the commit hook's selection of the crates its tests
# judge (`test-staged`, inside the staged tree), and the push's of the tests
# against a server (gates/push-servers.sh).
#
#     gates/affected.sh [--dependents] [--range <base>..<commit>] <root> "<workspace_wide globs>"
#
# Maps each path of the staged change (`git diff --cached HEAD`), or of the
# range given, to the workspace crate owning it
# (the longest manifest directory it is under, from cargo metadata of <root>).
# Those crates alone are judged: the commit hook's clippy type-checks every
# dependent against the change, and the push tests the whole workspace. With
# `--dependents`, it closes over the workspace crates depending on those
# (normal or build), transitively, and has each crate whose tests alone depend on one
# (dev).
#
# Not followed: from a crate reached only by its dev-dependency, to who depends on
# that crate. It is safe because cargo builds a crate's dev-dependencies into that
# crate's own tests alone: its library, which its dependents link, has nothing of the
# change, so no test of theirs can run a changed line through it. A dependent that
# reaches the change by a normal or build dependency too is selected by that one.
#
# Prints one of:
#
#     workspace <path>      <path> is workspace-wide (one of the globs, `*`
#                           crossing `/`), or Rust source or a manifest no
#                           crate owns (a crate moved or removed): judge the
#                           whole workspace.
#     none                  no path is in a crate.
#     changed <crate>...    the crates changed, then one line per crate to
#                           judge (those, and with `--dependents` their
#                           dependents), sorted.
set -euo pipefail
dependents=
if [ "${1:-}" = --dependents ]; then dependents=1; shift; fi
diff=(--cached HEAD)
if [ "${1:-}" = --range ]; then diff=("$2"); shift 2; fi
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
done < <(git -C "$root" diff --name-only --no-renames -z "${diff[@]}" --)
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
    | "\(.name)\t\($p.name)\t\(.kind // "normal")"' <<< "$meta")
declare -A tests_only=()
grew=$dependents
while [ -n "$grew" ]; do
    grew=
    for edge in ${edges[@]+"${edges[@]}"}; do
        IFS=$'\t' read -r dep dependent kind <<< "$edge"
        if [ -z "${selected[$dep]:-}" ] || [ -n "${selected[$dependent]:-}" ]; then
            continue
        elif [ "$kind" = dev ]; then
            tests_only[$dependent]=1
        else
            selected[$dependent]=1
            grew=1
        fi
    done
done
echo "changed ${changed% }"
printf '%s\n' "${!selected[@]}" "${!tests_only[@]}" | sort -u

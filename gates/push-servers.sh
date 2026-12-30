#!/usr/bin/env bash
# The pre-push gate of the tests against a real server, which `just check` leaves
# out for want of one: each of the recipes below whose crates, or a crate that
# they depend on, the push changes. They test the working tree, as `check` does,
# in containers (CONTAINER_ENGINE, podman by default), and one that has no engine
# to run in fails.
#
#     gates/push-servers.sh <remote> [files] < <git's pushed refs>
#
# lefthook gives the remote's name as $1 and a `{files}` argument that only keeps
# it from skipping the command; that one is ignored. What the push changes is
# since the remote's tip of the branch, or since its default branch for a branch
# that it has not (`_push-base`); with no such base every recipe runs.
#
# Self-test: gates/selftest/push-servers.selftest.sh.
set -euo pipefail
root=$(cd "$(dirname "$0")/.." && pwd)
remote=$1
just=${PRE_PUSH_JUST:-just}
wide=$("$just" --justfile "$root/justfile" --evaluate workspace_wide)

# A recipe, whose script is scripts/<recipe>.sh, and the crates that it tests.
recipes=(
    "test-postgres angzarr-store-postgres angzarr-scheduler angzarr-scheduler-app angzarr-scheduler-pod"
    "test-rabbitmq angzarr-bus-rabbitmq angzarr-embedded-conformance"
    "test-coordinator angzarr-coordinator-app angzarr-component-serve-app"
)

touched=
while read -r _ local_sha remote_ref remote_sha; do
    [ -n "${local_sha//0/}" ] || continue # a deletion
    if base=$("$just" --justfile "$root/justfile" _push-base "$remote" "$local_sha" "$remote_sha"); then
        touched+=$("$root/gates/affected.sh" --dependents --range "$base..$local_sha" "$root" "$wide" | sed '/^changed /d')$'\n'
        touched+=$(git -C "$root" diff --name-only --no-renames "$base" "$local_sha" -- scripts)$'\n'
    else
        touched+="workspace $remote_ref"$'\n'
    fi
done

ran=
for recipe in "${recipes[@]}"; do
    read -ra crates <<< "$recipe"
    name=${crates[0]}
    crates[0]=scripts/$name.sh
    if grep -q '^workspace ' <<< "$touched" || grep -qxFf <(printf '%s\n' "${crates[@]}") <<< "$touched"; then
        "$just" --justfile "$root/justfile" "$name"
        ran=1
    fi
done
[ -n "$ran" ] || echo "ok   push-servers (the push changes no crate that is tested against a server)"

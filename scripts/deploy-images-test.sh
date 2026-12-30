#!/usr/bin/env bash
# `just deploy::images-test`: each image of the example shop, run as its pod runs
# it: no network, a read-only root, no capability, the socket in a volume that a
# container beside it shares. Asked over that socket, as a coordinator asks, for
# its health and what it is; then told to stop.
#
# Why: a program that wants root, a writable root or a library the base lacks
# starts nowhere but in a cluster to say so, minutes later and in a pod's log.
#
# An ingester's program calls its coordinator, and ends where there is none: it has one
# beside it, without a database, so that its calls wait.
#
# The coordinator's images and the scheduler's, alone: each is alive with nothing around it, drains by its
# own subcommand, and stops when told.
#
#   scripts/deploy-images-test.sh <engine> <tag> <component>...
set -euo pipefail
cd "$(dirname "$0")/.."
engine=$1 tag=$2
shift 2
fail() { echo "$*" >&2; exit 1; }

# The container beside it: the image that built the programs, for its curl.
beside=$(sed -n 's/^FROM \(.*\) AS builder$/\1/p' deploy/Containerfile)
socket=/run/angzarr/component/component.sock
run=angzarr-deploy-test-$$
taken_in_at=/run/angzarr/coordinator/coordinator.sock
trap '"$engine" rm --force "$run" "$run-coordinator" > /dev/null 2>&1; "$engine" volume rm "$run" > /dev/null 2>&1 || true' EXIT

# One unary call without arguments (an empty gRPC message), its answer in hex. It
# is tried again until the program listens.
ask() {
    "$engine" run --rm --network none --user 65532:65532 --volume "$run:/run/angzarr" "$beside" bash -c '
        printf "\0\0\0\0\0" > /tmp/empty
        curl --silent --show-error --http2-prior-knowledge --retry 20 --retry-delay 1 --retry-all-errors \
            --max-time 30 --unix-socket "$1" --header "content-type: application/grpc" --header "te: trailers" \
            --data-binary @/tmp/empty "http://component/$2" | od -An -v -tx1 | tr -d " \n"' ask "$socket" "$1"
}

# not_root_and_no_shell <image>
not_root_and_no_shell() {
    local image=$1 user shell
    user=$("$engine" image inspect --format '{{.Config.User}}' "$image") || fail "$image is not built"
    [ "$user" = 65532:65532 ] || fail "$image runs as '$user'"
    for shell in /bin/sh /bin/bash /busybox/sh; do
        if "$engine" run --rm --network none --entrypoint "$shell" "$image" -c true 2> /dev/null; then
            fail "$image has a shell, $shell"
        fi
    done
}
# as_in_a_pod <option of `run` or image>...: started, named $run.
as_in_a_pod() {
    "$engine" run --detach --name "$run" --network none --read-only --cap-drop ALL \
        --security-opt no-new-privileges "$@" > /dev/null
}
# stops <image>
stops() {
    local ended
    "$engine" stop --time 10 "$run" > /dev/null
    ended=$("$engine" inspect --format '{{.State.ExitCode}}' "$run")
    [ "$ended" = 0 ] || fail "$1 ended with $ended when told to stop"
    "$engine" rm "$run" > /dev/null
}

for program in coordinator coordinator-delete scheduler-pod; do
    binary=angzarr-${program%-delete}
    image=ghcr.io/angzarr-io/angzarr-$program:$tag
    not_root_and_no_shell "$image"
    as_in_a_pod --env ANGZARR_SOCKET=/run/angzarr/component/component.sock \
        --env ANGZARR_STORE_URL=postgres://nobody@127.0.0.1:1/none --env ANGZARR_EVENT_BUS_URL=nats://127.0.0.1:1 "$image"
    alive=
    for _ in $(seq 50); do
        if "$engine" logs "$run" 2>&1 | grep -q 'the database is waited for'; then alive=1; break; fi
        sleep 0.1
    done
    [ "${alive:-}" = 1 ] || { "$engine" logs "$run" >&2; fail "$image does not wait for its database"; }
    "$engine" exec "$run" "/usr/local/bin/$binary" drain || fail "$image does not drain"
    "$engine" logs "$run" 2>&1 | grep -q drained || fail "$image has not drained"
    stops "$image"
    echo "$image: waits for what is away, drains, stops when told"
done

for component; do
    image=ghcr.io/angzarr-io/angzarr-shop-$component:$tag
    not_root_and_no_shell "$image"

    # As an emptyDir: anyone may write in it, and it lies in memory.
    "$engine" volume create --opt type=tmpfs --opt device=tmpfs --opt o=mode=1777 "$run" > /dev/null
    if [[ $component == ingester-* ]]; then
        "$engine" run --detach --name "$run-coordinator" --network none --volume "$run:/run/angzarr" \
            --env "ANGZARR_SOCKET=$socket" --env "ANGZARR_COORDINATOR_SOCKET=$taken_in_at" \
            --env ANGZARR_STORE_URL=postgres://nobody@127.0.0.1:1/none \
            "ghcr.io/angzarr-io/angzarr-coordinator:$tag" > /dev/null
        for _ in $(seq 50); do
            if "$engine" logs "$run-coordinator" 2>&1 | grep -q 'the database is waited for'; then break; fi
            sleep 0.1
        done
    fi
    as_in_a_pod --volume "$run:/run/angzarr" --env "ANGZARR_SOCKET=$socket" \
        --env "ANGZARR_COORDINATOR_SOCKET=$taken_in_at" "$image"
    # HealthCheckResponse{status: SERVING}
    health=$(ask grpc.health.v1.Health/Check) || { "$engine" logs "$run" >&2; fail "$image does not answer"; }
    [ "$health" = 00000000020801 ] || fail "$image is not serving: '$health'"
    described=$(ask io.angzarr.component.v1.ComponentService/Describe)
    # ComponentDescriptor's first field is the name: an aggregate's is its domain, an
    # upcaster's its component's.
    name=${component#agg-} name=${name%-upcaster}
    expected=$(printf '\n%b%s' "\\x$(printf %x ${#name})" "$name" | od -An -v -tx1 | tr -d ' \n')
    [[ ${described:10} == "$expected"* ]] || fail "$image does not describe itself as $name: '$described'"

    stops "$image"
    if [[ $component == ingester-* ]]; then "$engine" rm --force "$run-coordinator" > /dev/null; fi
    "$engine" volume rm "$run" > /dev/null
    echo "$image: serves $component, stops when told"
done

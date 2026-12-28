#!/usr/bin/env bash
# `just deploy::images-test`: each image of the example shop, run as its pod runs
# it: no network, a read-only root, no capability, the socket in a volume that a
# container beside it shares. Asked over that socket, as a coordinator asks, for
# its health and what it is; then told to stop.
#
# Why: a program that wants root, a writable root or a library the base lacks
# starts nowhere but in a cluster to say so, minutes later and in a pod's log.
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
trap '"$engine" rm --force "$run" > /dev/null 2>&1; "$engine" volume rm "$run" > /dev/null 2>&1 || true' EXIT

# One unary call without arguments (an empty gRPC message), its answer in hex. It
# is tried again until the program listens.
ask() {
    "$engine" run --rm --network none --user 65532:65532 --volume "$run:/run/angzarr" "$beside" bash -c '
        printf "\0\0\0\0\0" > /tmp/empty
        curl --silent --show-error --http2-prior-knowledge --retry 20 --retry-delay 1 --retry-all-errors \
            --max-time 30 --unix-socket "$1" --header "content-type: application/grpc" --header "te: trailers" \
            --data-binary @/tmp/empty "http://component/$2" | od -An -v -tx1 | tr -d " \n"' ask "$socket" "$1"
}

for component; do
    image=ghcr.io/angzarr-io/angzarr-shop-$component:$tag
    user=$("$engine" image inspect --format '{{.Config.User}}' "$image") || fail "$image is not built"
    [ "$user" = 65532:65532 ] || fail "$image runs as '$user'"
    for shell in /bin/sh /bin/bash /busybox/sh; do
        if "$engine" run --rm --network none --entrypoint "$shell" "$image" -c true 2> /dev/null; then
            fail "$image has a shell, $shell"
        fi
    done

    # As an emptyDir: anyone may write in it, and it lies in memory.
    "$engine" volume create --opt type=tmpfs --opt device=tmpfs --opt o=mode=1777 "$run" > /dev/null
    "$engine" run --detach --name "$run" --network none --read-only --cap-drop ALL \
        --security-opt no-new-privileges --volume "$run:/run/angzarr" \
        --env "ANGZARR_SOCKET=$socket" "$image" > /dev/null
    # HealthCheckResponse{status: SERVING}
    health=$(ask grpc.health.v1.Health/Check) || { "$engine" logs "$run" >&2; fail "$image does not answer"; }
    [ "$health" = 00000000020801 ] || fail "$image is not serving: '$health'"
    described=$(ask io.angzarr.component.v1.ComponentService/Describe)
    # ComponentDescriptor's first field is the name: an aggregate's is its domain.
    name=${component#agg-}
    expected=$(printf '\n%b%s' "\\x$(printf %x ${#name})" "$name" | od -An -v -tx1 | tr -d ' \n')
    [[ ${described:10} == "$expected"* ]] || fail "$image does not describe itself as $name: '$described'"

    "$engine" stop --time 10 "$run" > /dev/null
    ended=$("$engine" inspect --format '{{.State.ExitCode}}' "$run")
    [ "$ended" = 0 ] || fail "$image ended with $ended when told to stop"
    "$engine" rm "$run" > /dev/null
    "$engine" volume rm "$run" > /dev/null
    echo "$image: serves $component, stops when told"
done

#!/usr/bin/env bash
# `just test-rabbitmq`: angzarr-bus-rabbitmq's integration tests, and the
# coordinator contract's rows over RabbitMQ, against one RabbitMQ in a container of
# its own, removed at the end. CONTAINER_ENGINE picks podman (the default) or docker.
#
# The tests are given the server's port, its container and the engine
# (ANGZARR_TEST_RABBITMQ_*), and make an exchange each. Those that stop or
# starve the server (`alone::`) run after all others, one at a time.
set -euo pipefail
root=$(cd "$(dirname "$0")/.." && pwd)
cd "$root"
engine=${CONTAINER_ENGINE:-podman}
image=docker.io/library/rabbitmq:4.4.2

# On a port that is named here, below those that a system gives out by itself: docker
# would pick another when a test starts the container again. Tried again: it may be taken.
server=angzarr-test-rabbitmq-$$
trap '"$engine" rm --force --volumes "$server" > /dev/null 2>&1' EXIT
for try in 1 2 3 4 5; do
    port=$((20000 + RANDOM % 10000))
    "$engine" run --detach --name "$server" --publish "127.0.0.1:$port:5672" "$image" && break
    "$engine" rm --force --volumes "$server"
    [ "$try" -lt 5 ] || exit 1
done

# As the server's own user: root's first call would write the cookie that the
# server then cannot read. By its number, 999 in this image: podman looks a name up in
# the container's files from outside, and does not find them while others remove theirs.
for _ in $(seq 120); do
    "$engine" exec --user 999 "$server" rabbitmq-diagnostics -q check_port_listener 5672 \
        > /dev/null 2>&1 && ready=1 && break
    sleep 0.5
done
[ "${ready:-}" = 1 ] || { "$engine" logs "$server"; echo "RabbitMQ does not answer"; exit 1; }
export ANGZARR_TEST_RABBITMQ_PORT=$port
export ANGZARR_TEST_RABBITMQ_CONTAINER=$server
export ANGZARR_TEST_RABBITMQ_ENGINE=$engine

echo "against $engine's $image"
tests() {
    gates/jobserver.sh cargo nextest run --hide-progress-bar --no-fail-fast \
        --package angzarr-bus-rabbitmq --features server "$@"
}
rc=0
tests -E 'not test(/^alone::/)' || rc=$?
tests --test-threads 1 -E 'test(/^alone::/)' || rc=$?
gates/jobserver.sh cargo nextest run --hide-progress-bar \
    --package angzarr-embedded-conformance --features rabbitmq \
    -E 'test(/^tests::.*over_rabbitmq$/)' || rc=$?
exit "$rc"

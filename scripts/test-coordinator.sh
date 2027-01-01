#!/usr/bin/env bash
# `just test-coordinator`: the coordinator program as it is deployed. The example
# shop's programs (angzarr-component-serve-app), a coordinator beside each, one
# Postgres with a database for each, or one for all through PgBouncer (pgbouncer.sh), and a
# broker: nats-server (the pinned one), then RabbitMQ. Postgres, PgBouncer and RabbitMQ are in containers of their own, removed at the end;
# CONTAINER_ENGINE picks podman (the default) or docker.
#
# The tests are given where all of it is (ANGZARR_TEST_*), and start, kill and stop
# the programs and the brokers themselves.
set -euo pipefail
root=$(cd "$(dirname "$0")/.." && pwd)
cd "$root"
engine=${CONTAINER_ENGINE:-podman}
. scripts/pgbouncer.sh
postgres=angzarr-test-coordinator-postgres-$$
rabbitmq=angzarr-test-coordinator-rabbitmq-$$

scripts/nats-server.sh
version=$(sed -n 's/^version=//p' crates/angzarr-bus-nats/nats-server.pin)
dir=$root
until [ -x "$dir/target/nats-server/$version/nats-server" ]; do dir=$(dirname "$dir"); done
export ANGZARR_TEST_NATS_SERVER=$dir/target/nats-server/$version/nats-server

# The programs that the tests start beside the one they are the tests of.
gates/jobserver.sh cargo build --package angzarr-component-serve-app --bins
target=$(cargo metadata --no-deps --format-version 1 | sed 's/.*"target_directory":"\([^"]*\)".*/\1/')
export ANGZARR_TEST_PROGRAMS=$target/debug

trap 'pgbouncer_end "$engine" "$postgres"; "$engine" rm --force --volumes "$postgres" "$rabbitmq" > /dev/null 2>&1' EXIT
# On a port that is named here, below those that a system gives out by itself: docker
# would pick another when the container is started again. Tried again: it may be taken.
# The arguments: the container's name, its port, then what `run` takes; `at` is the
# host's port.
started() {
    local name=$1 port=$2 try
    shift 2
    for try in 1 2 3 4 5; do
        at=$((20000 + RANDOM % 10000))
        "$engine" run --detach --name "$name" --publish "127.0.0.1:$at:$port" "$@" && return
        "$engine" rm --force --volumes "$name"
    done
    return 1
}
# The arguments: the container's name, the user to ask as, then what succeeds in it once
# it answers.
answers() {
    local name=$1 user=$2
    shift 2
    for _ in $(seq 120); do
        "$engine" exec --user "$user" "$name" "$@" > /dev/null 2>&1 && return
        sleep 0.5
    done
    "$engine" logs "$name"
    echo "$name does not answer"
    return 1
}
started "$postgres" 5432 --env POSTGRES_PASSWORD=postgres $pgbouncer_ports \
    docker.io/library/postgres:16 -c max_connections=500 -c fsync=off
export ANGZARR_TEST_POSTGRES_PORT=$at
started "$rabbitmq" 5672 docker.io/library/rabbitmq:4.4.2
export ANGZARR_TEST_RABBITMQ_PORT=$at
# Over TCP: the image's first server, which only makes the cluster, listens on none.
# Its user by number: podman may not know the name in a container that has just begun.
answers "$postgres" 999 pg_isready --quiet --host 127.0.0.1
pgbouncer_start "$engine" "$postgres"
# As the server's own user: root's first call would write the cookie that the server
# then cannot read.
# Its own user by number, as in test-rabbitmq.sh.
answers "$rabbitmq" 999 rabbitmq-diagnostics -q check_port_listener 5672
export ANGZARR_TEST_RABBITMQ_CONTAINER=$rabbitmq ANGZARR_TEST_RABBITMQ_ENGINE=$engine

echo "with $engine"
tests() {
    gates/jobserver.sh cargo nextest run --hide-progress-bar --no-fail-fast \
        --package angzarr-coordinator-app --features "$features" "$@"
}
# The ordinary build of the program, which does not start the shop's policy: that one
# declares deletes. The shop's own tests run it on the build that makes them.
rc=0
features=server
tests -E 'not test(/^(deletes::deleting|held|hung|receipts|released|shop|telemetry|upcaster)::/)' || rc=$?
features=server,delete
# Those over RabbitMQ one at a time: they share the server, and one kills it.
tests -E 'not test(/_over_rabbitmq|::an_ordinary_program_/)' || rc=$?
tests --test-threads 1 -E 'test(/_over_rabbitmq/)' || rc=$?
exit "$rc"

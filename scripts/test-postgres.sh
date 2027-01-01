#!/usr/bin/env bash
# `just test-postgres`: angzarr-store-postgres's integration tests, in both
# flavours, the scheduler's tests on Postgres and the kernel's (`over_postgres`), against one Postgres in a
# container of its own, and the same through PgBouncer (pgbouncer.sh); all are removed at
# the end.
# CONTAINER_ENGINE picks podman (the default) or docker.
#
# The tests are given the server's port (ANGZARR_TEST_POSTGRES_PORT) and the poolers'
# (ANGZARR_TEST_PGBOUNCER_<WAY>_PORT), make a database each, and start nothing.
set -euo pipefail
root=$(cd "$(dirname "$0")/.." && pwd)
cd "$root"
engine=${CONTAINER_ENGINE:-podman}
. scripts/pgbouncer.sh

# Nothing of it outlives the run, so it need not be on disk to be committed. Tried
# again: a rootless engine can pick a host port that another program just took.
server=angzarr-test-postgres-$$
trap 'pgbouncer_end "$engine" "$server"; "$engine" rm --force --volumes "$server" > /dev/null 2>&1' EXIT
for try in 1 2 3 4 5; do
    "$engine" run --detach --name "$server" --publish 127.0.0.1::5432 $pgbouncer_ports \
        --env POSTGRES_PASSWORD=postgres docker.io/library/postgres:16 \
        -c max_connections=1000 -c fsync=off && break
    "$engine" rm --force --volumes "$server"
    [ "$try" -lt 5 ] || exit 1
done

# Over TCP: the image's first server, which only makes the cluster, listens on
# none.
for _ in $(seq 120); do
    "$engine" exec "$server" pg_isready --quiet --host 127.0.0.1 && ready=1 && break
    sleep 0.5
done
[ "${ready:-}" = 1 ] || { "$engine" logs "$server"; echo "Postgres does not answer"; exit 1; }
address=$("$engine" port "$server" 5432)
export ANGZARR_TEST_POSTGRES_PORT=${address##*:}
pgbouncer_start "$engine" "$server"

echo "against $engine's postgres:16, and through PgBouncer"
for features in server server,delete; do
    gates/jobserver.sh cargo nextest run --hide-progress-bar --no-fail-fast \
        --package angzarr-store-postgres --features "$features"
done
gates/jobserver.sh cargo nextest run --hide-progress-bar --no-fail-fast \
    --package angzarr-scheduler --package angzarr-scheduler-app --package angzarr-scheduler-pod \
    --features angzarr-scheduler/server,angzarr-scheduler-app/server,angzarr-scheduler-pod/server
gates/jobserver.sh cargo nextest run --hide-progress-bar --no-fail-fast \
    --package angzarr-embedded --features angzarr-embedded/server \
    -E 'test(over_postgres)'

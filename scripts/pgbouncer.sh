# Sourced by test-postgres.sh and test-coordinator.sh: PgBouncer before a Postgres in a
# container, once for each way that the tests reach it, each in a container of its own on
# the server's network. Nothing is set but what differs from one to the next: an operator
# who sets nothing else has the same.

# PgBouncer 1.26.2.
pgbouncer=docker.io/edoburu/pgbouncer@sha256:60da975e9d47dd4785df5f855ee803dd54a185cc9509a6c81497b18756cabc08
# The way, the port in the container, how it lends, how many connections of the server's
# to each database, then one more line of its file.
pgbouncers="session 6001 session 20
transaction 6002 transaction 3
single 6003 transaction 1
untracked 6004 transaction 1 max_prepared_statements=0"

# What the server's container is to be run with, so that the poolers are reached.
pgbouncer_ports=$(echo "$pgbouncers" | while read -r _ port _; do printf ' --publish 127.0.0.1::%s' "$port"; done)

# Removes them, with the engine $1, before $2, the server's container, which is removed
# after them: an engine keeps one whose network another uses.
pgbouncer_end() {
    "$1" rm --force --volumes $(echo "$pgbouncers" | sed "s/^\([a-z]*\) .*/$2-\1/") > /dev/null 2>&1
}

# Starts them with the engine $1 before $2, the server's container, and exports
# ANGZARR_TEST_PGBOUNCER_<WAY>_PORT for each. A server's connection is closed soon after
# its last use: every test has a database of its own, and each keeps some.
pgbouncer_start() {
    local engine=$1 server=$2 way port lends size line at
    while read -r way port lends size line; do
        "$engine" run --detach --name "$server-$way" --network "container:$server" \
            --entrypoint sh "$pgbouncer" -c "cat > /tmp/pgbouncer.ini << 'INI'
[databases]
* = host=127.0.0.1 port=5432 user=postgres password=postgres
[pgbouncer]
listen_addr = 0.0.0.0
listen_port = $port
auth_type = any
admin_users = postgres
pool_mode = $lends
default_pool_size = $size
max_client_conn = 5000
server_idle_timeout = 1
$line
INI
exec pgbouncer /tmp/pgbouncer.ini" > /dev/null
        at=$("$engine" port "$server" "$port" | head -n 1)
        export "ANGZARR_TEST_PGBOUNCER_${way^^}_PORT=${at##*:}"
    done <<< "$pgbouncers"
}

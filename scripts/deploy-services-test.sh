#!/usr/bin/env bash
# `just deploy::services-test`: a pod reaches Postgres, NATS and RabbitMQ
# (deploy/cluster/servers/) by the names of their Services, and each answers in its own
# protocol: a query, JetStream switched on, and the greeting of a RabbitMQ that has
# what the adapter needs. Run in the cluster (scripts/deploy-cluster.sh run).
#
# Why: a coordinator that cannot reach one only says "not ready"; this tells a
# fault of the cluster (its DNS, its Services) from one of ours.
set -euo pipefail
cd "$(dirname "$0")/.."
image=$(sed -n 's/^ *image: //p' deploy/cluster/servers/postgres.yaml)

# The Postgres image, for its psql and its bash, which opens a TCP connection.
kubectl delete pod reach --ignore-not-found > /dev/null
trap 'kubectl delete pod reach --ignore-not-found --wait=false > /dev/null' EXIT
kubectl run reach --image "$image" --image-pull-policy IfNotPresent --restart Never --quiet --rm --stdin \
    --env PGPASSWORD=postgres --command -- bash -s << 'POD'
set -euo pipefail
fail() { echo "$*"; exit 1; }
answer=$(psql --host postgres --username postgres --no-align --tuples-only --command 'select 6 * 7')
[ "$answer" = 42 ] || fail "postgres answered '$answer'"
echo "postgres: reached by name"

exec 3<> /dev/tcp/nats/4222
IFS= read -r -t 10 info <&3 || fail "nats says nothing"
[[ $info == INFO*'"jetstream":true'* ]] || fail "nats is without JetStream: $info"
[[ $info == *'"auth_required":true'* ]] || fail "nats demands no login: $info"
exec 3>&-
echo "nats: reached by name, with JetStream, behind a login"

exec 3<> /dev/tcp/rabbitmq/5672
printf 'AMQP\0\0\x9\x1' >&3
# Connection.Start: the server's properties, its version among them.
# A frame's bytes 4 to 7 are the length of what follows.
read -r -a head <<< "$(timeout 10 head -c 7 <&3 | od -An -v -tu1)"
size=$(((head[3] << 24) + (head[4] << 16) + (head[5] << 8) + head[6]))
start=$(timeout 10 head -c "$size" <&3 | tr -c '[:print:]' ' ')
[[ $start == *RabbitMQ* ]] || fail "rabbitmq answered '$start'"
[[ $start == *version*4.[3-9].* ]] || fail "rabbitmq is older than 4.3: '$start'"
echo "rabbitmq: reached by name, $(grep -oE '4\.[0-9]+\.[0-9]+' <<< "$start" | head -n 1)"
POD

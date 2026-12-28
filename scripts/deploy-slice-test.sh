#!/usr/bin/env bash
# `just deploy::slice-test`: the example shop as an application runs, from the chart, in
# the test cluster, over NATS and then over RabbitMQ: orders placed, a pod killed, the
# broker stopped, a release under load, a pod away (angzarr-coordinator-app's
# tests/it/cluster.rs, which prints a line for each step).
#
#   scripts/deploy-slice-test.sh <engine> <tag> [nats|rabbitmq]...   both unless said
set -euo pipefail
cd "$(dirname "$0")/.."
engine=$1 tag=$2
shift 2
[ $# -gt 0 ] || set -- nats rabbitmq
cluster() { scripts/deploy-cluster.sh "$engine" "$@"; }

# Built before anything runs that would wait for it.
gates/jobserver.sh cargo nextest run --cargo-quiet --no-run --package angzarr-coordinator-app --features cluster
ANGZARR_TEST_ORDER_CALLS=$(cluster at 30051)
ANGZARR_TEST_STOCK_CALLS=$(cluster at 30052)
ANGZARR_TEST_POLICY_MANAGEMENT=$(cluster at 30063)
ANGZARR_TEST_PROJECTOR_MANAGEMENT=$(cluster at 30064)
export ANGZARR_TEST_ORDER_CALLS ANGZARR_TEST_STOCK_CALLS ANGZARR_TEST_POLICY_MANAGEMENT ANGZARR_TEST_PROJECTOR_MANAGEMENT

rc=0
for bus; do
    cluster run scripts/deploy-shop.sh remove
    cluster run scripts/deploy-shop.sh install "$tag" "$bus"
    export ANGZARR_TEST_BUS=$bus ANGZARR_TEST_ENGINE=$engine
    cluster run gates/jobserver.sh cargo nextest run --cargo-quiet --hide-progress-bar --no-capture \
        --package angzarr-coordinator-app --features cluster -E 'test(/^cluster::/)' || rc=$?
    if [ "$rc" -ne 0 ]; then
        cluster run kubectl --namespace shop get pods
        for component in agg-order agg-stock policy-order-stock projector-stock-reservations; do
            echo "the coordinator of $component:"
            cluster run kubectl --namespace shop logs --tail 40 --container coordinator \
                --selector "app.kubernetes.io/name=$component" || true
        done
        exit "$rc"
    fi
    cluster run scripts/deploy-shop.sh remove
done

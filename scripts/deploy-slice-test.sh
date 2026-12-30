#!/usr/bin/env bash
# `just deploy::slice-test`: the example shop as an application runs, from the chart, in
# the test cluster, over NATS and then over RabbitMQ: orders placed, a pod killed, the
# broker stopped, a release under load, a pod away, a stock deleted, a program that hangs,
# an alarm, the scheduler's node drained, payments that a bank says.
# Each step is a test of angzarr-coordinator-app's tests/it/cluster.rs, and prints a line.
#
#   scripts/deploy-slice-test.sh <engine> <tag> [nats|rabbitmq | <step>]...
#                                                         both brokers, and every step, unless said
#
# A step that fails ends none of the others: they go on with a shop that is installed
# anew, since the one it leaves may lack its broker or a pod.
set -euo pipefail
cd "$(dirname "$0")/.."
engine=$1 tag=$2
shift 2
buses=() steps=()
for asked; do
    case "$asked" in nats | rabbitmq) buses+=("$asked") ;; *) steps+=("$asked") ;; esac
done
[ ${#buses[@]} -gt 0 ] || buses=(nats rabbitmq)
cluster() { scripts/deploy-cluster.sh "$engine" "$@"; }
slice() { gates/jobserver.sh cargo nextest "$@" --package angzarr-coordinator-app --features cluster; }

# Built before anything runs that would wait for it.
slice run --cargo-quiet --no-run
listed=$(slice list --cargo-quiet --message-format json)
binary=$(jq --raw-output '."rust-suites"["angzarr-coordinator-app::it"]."binary-path"' <<< "$listed")
mapfile -t all < <(jq --raw-output '."rust-suites"[].testcases | keys[] | select(startswith("cluster::")) | ltrimstr("cluster::")' <<< "$listed")
[ ${#steps[@]} -gt 0 ] || steps=("${all[@]}")
[ ${#steps[@]} -gt 0 ] || { echo "cluster.rs has no steps" >&2; exit 1; }
for step in "${steps[@]}"; do
    printf '%s\n' "${all[@]}" | grep -qxF -- "$step" \
        || { echo "'$step' is neither nats nor rabbitmq nor a step: ${all[*]}" >&2; exit 2; }
done

ANGZARR_TEST_ORDER_CALLS=$(cluster at 30051)
ANGZARR_TEST_STOCK_CALLS=$(cluster at 30052)
ANGZARR_TEST_POLICY_MANAGEMENT=$(cluster at 30063)
ANGZARR_TEST_PROJECTOR_MANAGEMENT=$(cluster at 30064)
ANGZARR_TEST_REACTOR_MANAGEMENT=$(cluster at 30065)
ANGZARR_TEST_BANK=$(cluster at 30066)
ANGZARR_TEST_INGESTER_MANAGEMENT=$(cluster at 30067)
export ANGZARR_TEST_BANK ANGZARR_TEST_INGESTER_MANAGEMENT
export ANGZARR_TEST_ORDER_CALLS ANGZARR_TEST_STOCK_CALLS ANGZARR_TEST_POLICY_MANAGEMENT ANGZARR_TEST_PROJECTOR_MANAGEMENT ANGZARR_TEST_REACTOR_MANAGEMENT

failed=()
for bus in "${buses[@]}"; do
    export ANGZARR_TEST_BUS=$bus ANGZARR_TEST_ENGINE=$engine
    there=
    for step in "${steps[@]}"; do
        if [ -z "$there" ]; then
            began=$SECONDS
            cluster run scripts/deploy-shop.sh remove
            cluster run scripts/deploy-shop.sh install "$tag" "$bus"
            there=yes
            echo "time $bus install: $((SECONDS - began))s"
        fi
        began=$SECONDS outcome=ok
        # The program itself: cargo would wait for whatever else is being built, and the
        # step's time would be that.
        cluster run "$binary" --exact "cluster::$step" --no-capture || outcome=FAIL
        echo "time $bus $step: $((SECONDS - began))s, $outcome"
        if [ "$outcome" = FAIL ]; then
            failed+=("$bus/$step")
            cluster run scripts/deploy-shop.sh logs
            there=
        fi
    done
done
cluster run scripts/deploy-shop.sh remove
[ ${#failed[@]} -eq 0 ] || { echo "failed: ${failed[*]}" >&2; exit 1; }

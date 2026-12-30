#!/usr/bin/env bash
# The example shop in the test cluster, by the chart, in the namespace `shop`, held to
# the `restricted` Pod Security Standard: over the servers of deploy/cluster/servers/,
# a database for each component. Run in the cluster (scripts/deploy-cluster.sh run).
#
#   scripts/deploy-shop.sh install <tag> nats|rabbitmq   new, with empty databases and an empty broker
#   scripts/deploy-shop.sh upgrade   every pod replaced, as a release does
#   scripts/deploy-shop.sh logs      its pods, and what their coordinators and the updates of the databases say
#   scripts/deploy-shop.sh remove
set -euo pipefail
cd "$(dirname "$0")/.."
helm=${HELM:-helm}
components=(agg-order agg-stock ingester-bank-payments policy-order-deadline policy-order-stock projector-stock-reservations reactor-order-receipt)
declare -A schemes=([nats]=nats [rabbitmq]=amqp) ports=([nats]=4222 [rabbitmq]=5672)

secret() { kubectl --namespace shop create secret generic "$1" --from-literal "url=$2"; }

case "$1" in
    install)
        tag=$2 scheme=${schemes[$3]}
        # As its operator writes the address: the login percent-encoded.
        login=$(kubectl get secret broker-login --output json \
            | jq --raw-output '.data | map_values(@base64d | @uri) | "\(.user):\(.password)"')
        # What the broker still had for a shop of the same names would be this one's.
        kubectl delete "statefulset/$3" "persistentvolumeclaim/data-$3-0" --ignore-not-found
        kubectl apply --filename "deploy/cluster/servers/$3.yaml"
        kubectl rollout status "statefulset/$3" --timeout 120s
        kubectl create namespace shop
        kubectl label namespace shop pod-security.kubernetes.io/enforce=restricted
        # The printer of the receipts and the bank, outside the shop: new, with nothing
        # printed and nothing paid.
        for outside in printer bank; do
            kubectl delete "deployment/$outside" --ignore-not-found
            sed "s|:TAG$|:$tag|" "deploy/cluster/$outside.yaml" | kubectl apply --filename -
        done
        secret event-bus "$scheme://$login@$3.default:${ports[$3]}"
        images=(--set "coordinator.tag=$tag")
        for component in "${components[@]}" agg-scheduler; do
            for statement in "drop database if exists \"$component\" with (force)" "create database \"$component\""; do
                kubectl exec postgres-0 -- psql --username postgres --quiet --command "$statement"
            done
            secret "$component-store" "postgres://postgres:postgres@postgres.default:5432/$component" # gitleaks:allow
        done
        for component in "${components[@]}"; do
            images+=(--set "components.$component.image=ghcr.io/angzarr-io/angzarr-shop-$component:$tag")
        done
        for component in agg-order policy-order-stock; do
            images+=(--set "components.$component.upcaster.image=ghcr.io/angzarr-io/angzarr-shop-$component-upcaster:$tag")
        done
        "$helm" install shop deploy/chart --namespace shop --values deploy/rendered/shop.values.yaml \
            "${images[@]}" --wait --timeout 180s || { scripts/deploy-shop.sh logs; exit 1; }
        kubectl --namespace shop apply --filename deploy/cluster/outside.yaml
        ;;
    upgrade)
        # Any value that is in every pod makes a release of all of them.
        "$helm" upgrade shop deploy/chart --namespace shop --reuse-values --set stopSeconds=15 --wait --timeout 180s
        ;;
    logs)
        kubectl --namespace shop get pods
        for component in "${components[@]}" agg-scheduler; do
            echo "the coordinator of $component:"
            kubectl --namespace shop logs --tail 40 --container coordinator \
                --selector "app.kubernetes.io/name=$component" || true
            # Gone, once it has gone well.
            kubectl --namespace shop logs --tail 40 "job/$component-migrate" 2> /dev/null || true
        done
        ;;
    remove)
        kubectl delete namespace shop --ignore-not-found
        kubectl delete --filename deploy/cluster/printer.yaml --filename deploy/cluster/bank.yaml --ignore-not-found
        ;;
    *)
        echo "$1 is none of install, upgrade, logs and remove" >&2
        exit 2
        ;;
esac

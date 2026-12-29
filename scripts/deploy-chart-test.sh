#!/usr/bin/env bash
# `just deploy::chart-test`: the API server of the cluster takes what the chart
# renders, without a warning, in a namespace held to the `restricted` Pod Security
# Standard. Nothing is made but that namespace, which goes again. Run in the cluster
# (scripts/deploy-cluster.sh run).
#
# Why: Helm renders a field that Kubernetes does not know as gladly as one that it
# does, and the server alone says that a pod would be refused.
set -euo pipefail
cd "$(dirname "$0")/.."
helm=${HELM:-helm}
space=angzarr-chart-test
said=$(mktemp)
trap 'rm -f "$said"; kubectl delete namespace "$space" --ignore-not-found > /dev/null' EXIT
kubectl create namespace "$space"
kubectl label namespace "$space" pod-security.kubernetes.io/enforce=restricted pod-security.kubernetes.io/warn=restricted

kube=$(kubectl version --output json | jq --raw-output '.serverVersion.gitVersion')
for values in deploy/rendered/*.values.yaml; do
    "$helm" template shop deploy/chart --values "$values" --kube-version "$kube" \
        | kubectl apply --namespace "$space" --dry-run=server --validate=strict --filename - 2> "$said" \
        || { cat "$said"; exit 1; }
    if [ -s "$said" ]; then cat "$said"; echo "the cluster warns of what the chart renders for $values"; exit 1; fi
done

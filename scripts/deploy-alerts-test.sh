#!/usr/bin/env bash
# `just deploy::alerts-test`: deploy/alerts-prometheus.promtool.yaml, over the rules as
# deploy/rendered/ keeps them, by Prometheus' own promtool. The argument: podman or docker.
#
# Why: a query that finds nothing is no error to Prometheus, so an alert with a misspelt
# name would never fire, and nobody would hear of it.
set -euo pipefail
cd "$(dirname "$0")/.."
engine=$1
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
# A rule file is a PrometheusRule's `spec`.
sed -n '/^spec:$/,$p' deploy/rendered/alerts-prometheus.yaml | sed '1d; s/^  //' > "$work/rules.yaml"
cp deploy/alerts-prometheus.promtool.yaml "$work/tests.yaml"
chmod -R a+rX "$work"
"$engine" run --rm --name "angzarr-test-alerts-$$" --network none --volume "$work:/rules:ro,z" \
    --workdir /rules --entrypoint promtool docker.io/prom/prometheus:v3.17.0 test rules tests.yaml

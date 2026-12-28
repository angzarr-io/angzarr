#!/usr/bin/env bash
# `just deploy::chart`: the chart (deploy/chart) passes Helm's lint, renders to the
# kept copies in deploy/rendered/, refuses values that it does not know, and is of
# the workspace's version. ANGZARR_BLESS=1 writes the copies anew, to be read in the
# diff. HELM names the helm to use; Helm 3 and 4 render the same.
#
# Why: a pod's fields say nothing when one is lost (a probe, the order of a stop),
# and a misspelt value would silently be the default.
set -euo pipefail
cd "$(dirname "$0")/.."
helm=${HELM:-helm}
command -v "$helm" > /dev/null || {
    echo "Helm is not installed ('$helm' is not on PATH), so nothing of the chart was checked. Install Helm 3.19 or 4: https://helm.sh/docs/intro/install"
    exit 1
}
fail() { echo "$*"; exit 1; }

version=$(cat VERSION)
for field in version appVersion; do
    grep -qxF "$field: $version" deploy/chart/Chart.yaml \
        || fail "deploy/chart/Chart.yaml's $field is not the workspace's, $version (VERSION)"
done

"$helm" lint --strict deploy/chart
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
for values in deploy/rendered/*.values.yaml; do
    kept=${values%.values.yaml}.yaml
    "$helm" lint --strict deploy/chart --values "$values"
    # Helm 4 sets blank lines between the manifests, Helm 3 none.
    "$helm" template shop deploy/chart --values "$values" | sed '/^$/d' > "$work/rendered.yaml"
    if [ "${ANGZARR_BLESS:-}" = 1 ]; then cp "$work/rendered.yaml" "$kept"; fi
    diff -u "$kept" "$work/rendered.yaml" \
        || fail "$kept is not what the chart renders: if the change is meant, ANGZARR_BLESS=1 just deploy::chart writes it"
done

# refused <what> <values>: by the schema.
refused() {
    if "$helm" template shop deploy/chart --values - <<< "$2" > /dev/null 2>&1; then fail "$1 is taken: $2"; fi
}
refused "a misspelt value" 'migrat: true'
refused "a component's misspelt value" 'components: {agg-order: {image: a, replica: 2}}'
refused "a component without an image" 'components: {agg-order: {replicas: 2}}'
refused "a name that no Service can have" 'components: {agg_order: {image: a}}'
refused "a time that is none" 'stopSeconds: 0'

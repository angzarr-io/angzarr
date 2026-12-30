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

# Named, or Helm takes the one of its own time, and the chart refuses that of a Helm
# older than it.
kube=$(sed -n 's/^kubeVersion: ">=\(.*\)-0"$/\1/p' deploy/chart/Chart.yaml)
[ -n "$kube" ] || fail "deploy/chart/Chart.yaml's kubeVersion is not of the form \">=1.33.0-0\""
template() { "$helm" template "$@" --kube-version "$kube"; }

"$helm" lint --strict deploy/chart
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
for values in deploy/rendered/*.values.yaml; do
    kept=${values%.values.yaml}.yaml
    "$helm" lint --strict deploy/chart --values "$values"
    # Helm 4 sets blank lines between the manifests, Helm 3 none.
    template shop deploy/chart --values "$values" | sed '/^$/d' > "$work/rendered.yaml"
    if [ "${ANGZARR_BLESS:-}" = 1 ]; then cp "$work/rendered.yaml" "$kept"; fi
    diff -u "$kept" "$work/rendered.yaml" \
        || fail "$kept is not what the chart renders: if the change is meant, ANGZARR_BLESS=1 just deploy::chart writes it"
done

# refused <what> <values>: by the schema.
refused() {
    if template shop deploy/chart --values - <<< "$2" > /dev/null 2>&1; then fail "$1 is taken: $2"; fi
}
refused "a misspelt value" 'migrat: true'
refused "a component's misspelt value" 'components: {agg-order: {image: a, replica: 2}}'
refused "a component without an image" 'components: {agg-order: {replicas: 2}}'
refused "an upcaster without an image" 'components: {agg-order: {image: a, upcaster: {}}}'
refused "an upcaster's misspelt value" 'components: {agg-order: {image: a, upcaster: {image: a, replicas: 2}}}'
refused "a name that no Service can have" 'components: {agg_order: {image: a}}'
refused "a time that is none" 'stopSeconds: 0'
refused "a start time that is a date alone" 'components: {reactor-a: {image: a, handleFrom: "2027-01-01"}}'
refused "a scheduler said twice" 'scheduler: true
components: {agg-scheduler: {image: a}}'
refused "a login's Secret by its bare name" 'imagePullSecrets: [registry-login]'

# An upgrade updates no database unless it is told to, and an installation does.
one='components: {agg-order: {image: a}}'
jobs() { template a.shop deploy/chart --values - "$@" <<< "$one" | grep -c '^kind: Job$' || true; }
[ "$(jobs)" = 1 ] || fail "a first installation makes no database ready"
[ "$(jobs --is-upgrade)" = 0 ] || fail "an upgrade updates databases, not being told to"
[ "$(jobs --is-upgrade --set migrate=true)" = 1 ] || fail "an upgrade that is told to update databases does not"

[ "$(jobs --set scheduler=true)" = 2 ] || fail "a first installation makes no database ready for the alarms"

# Why (624): a registry of one's own is said once, for the coordinator.
template shop deploy/chart --values - --set 'scheduler=true,coordinator.image=registry.example/a/coordinator,coordinator.tag=t' <<< "$one" \
    | grep -qF 'image: registry.example/a/angzarr-scheduler-pod:t' || fail "the scheduler's image is not from the coordinator's registry"

# Why: a copy that ends while the next one stands already can leave an alarm that nobody
# tells of. So a release ends the old copy before it starts the new one.
template shop deploy/chart --set scheduler=true --show-only templates/scheduler.yaml \
    | sed -n '/^  strategy:/,/^  [^ ]/p' | grep -qxF '    type: Recreate' \
    || fail "a release of the scheduler has two copies of it for a moment: its strategy is not Recreate"

# named <release> <namespace> [argument]...: each name that a coordinator is told for the
# application on its broker.
named() {
    template "$1" deploy/chart --namespace "$2" --values - "${@:3}" <<< "$one" \
        | sed -n '/name: ANGZARR_EVENT_BUS_NAME$/{n;s/^ *value: "\{0,1\}\([^"]*\)"\{0,1\}$/\1/p}'
}
# Why (ruling 775): two installations of one name on a broker would take each other's
# events, and nothing would say so.
[ "$(named a.shop live)" = live_a_shop ] \
    || fail "the application's name on the broker is not its namespace's and its release's: $(named a.shop live)"
[ "$(named b-c a)" != "$(named c a-b)" ] || fail "two installations have one name on the broker: $(named b-c a)"
# Said once: of two variables of one name, a server-side apply takes neither.
chosen=$(named shop live --set 'coordinator.env[0].name=ANGZARR_EVENT_BUS_NAME,coordinator.env[0].value=mine')
[ "$chosen" = mine ] || fail "the name that whoever installs it chose is not the application's alone: $chosen"

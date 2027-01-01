#!/usr/bin/env bash
# `just deploy::chart`: the application's chart (deploy/chart) and that of the alert rules
# (deploy/alerts-prometheus) pass Helm's lint, render to the kept copies in
# deploy/rendered/, refuse values that they do not know, and are of the workspace's version. ANGZARR_BLESS=1 writes the copies anew, to be read in the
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
for chart in chart alerts-prometheus; do
    for field in version appVersion; do
        grep -qxF "$field: $version" "deploy/$chart/Chart.yaml" \
            || fail "deploy/$chart/Chart.yaml's $field is not the workspace's, $version (VERSION)"
    done
done

# Named, or Helm takes the one of its own time, and the chart refuses that of a Helm
# older than it.
kube=$(sed -n 's/^kubeVersion: ">=\(.*\)-0"$/\1/p' deploy/chart/Chart.yaml)
[ -n "$kube" ] || fail "deploy/chart/Chart.yaml's kubeVersion is not of the form \">=1.33.0-0\""
template() { "$helm" template "$@" --kube-version "$kube"; }

"$helm" lint --strict deploy/chart
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
# rendered <kept copy> <release> <chart> [argument]...: the copy is what the chart renders.
rendered() {
    local kept=$1
    # Helm 4 sets blank lines between the manifests, Helm 3 none.
    template "${@:2}" | sed '/^$/d' > "$work/rendered.yaml"
    if [ "${ANGZARR_BLESS:-}" = 1 ]; then cp "$work/rendered.yaml" "$kept"; fi
    diff -u "$kept" "$work/rendered.yaml" \
        || fail "$kept is not what the chart renders: if the change is meant, ANGZARR_BLESS=1 just deploy::chart writes it"
}
for values in deploy/rendered/*.values.yaml; do
    "$helm" lint --strict deploy/chart --values "$values"
    rendered "${values%.values.yaml}.yaml" shop deploy/chart --values "$values"
    # Why (ruling 874): who watches an application is not who installs it.
    if grep -q '^kind: PrometheusRule$' "${values%.values.yaml}.yaml"; then
        fail "an application's chart installs alert rules"
    fi
done
"$helm" lint --strict deploy/alerts-prometheus
rendered deploy/rendered/alerts-prometheus.yaml angzarr-alerts deploy/alerts-prometheus

# Why (ruling 874): whoever installs the rules has thresholds and labels of his own, and one
# that is misspelt would silently be the usual one.
own=$(template angzarr-alerts deploy/alerts-prometheus --values - <<< '{labels: {release: watch},
    behindSeconds: 1200, failingMinutes: 6, deadLetters: 7, disconnectedMinutes: 8}')
for line in 'release: watch' '(angzarr_outbox_oldest_age_seconds) > 1200' 'for: 6m' \
    '(angzarr_dead_letters_entries) > 7' 'for: 8m'; do
    grep -qF "$line" <<< "$own" || fail "the alerts' own value is not heeded: no '$line' in: $own"
done
for wrong in 'behindMinutes: 5' 'behindSeconds: 0' 'failingMinutes: "6"' 'deadLetters: -1' 'labels: {a: 1}'; do
    if template angzarr-alerts deploy/alerts-prometheus --values - <<< "$wrong" > /dev/null 2>&1; then
        fail "the alerts' chart takes $wrong"
    fi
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
refused "no stream at once" 'components: {reactor-a: {image: a, streamsAtOnce: 0}}'
refused "a number of streams in quotes" 'components: {reactor-a: {image: a, streamsAtOnce: "20"}}'
refused "fewer crashes than none" 'components: {reactor-a: {image: a, deadLetterAfterCrashes: -1}}'
refused "a value beside the components that switches the scheduler on" 'scheduler: true'
refused "a scheduler's misspelt value" 'components: {agg-scheduler: {replica: 2}}'
refused "a scheduler without its braces, which would else be none" 'components: {agg-scheduler: }'
refused "a login's Secret by its bare name" 'imagePullSecrets: [registry-login]'

# An upgrade updates no database unless it is told to, and an installation does.
one='components: {agg-order: {image: a}}'
jobs() { template a.shop deploy/chart --values - "$@" <<< "$one" | grep -c '^kind: Job$' || true; }
[ "$(jobs)" = 1 ] || fail "a first installation makes no database ready"
[ "$(jobs --is-upgrade)" = 0 ] || fail "an upgrade updates databases, not being told to"
[ "$(jobs --is-upgrade --set migrate=true)" = 1 ] || fail "an upgrade that is told to update databases does not"

# The scheduler is a component as the others (846), but that it needs no image said and has
# no program beside its coordinator.
# scheduler <its entry> [argument]...: its Deployment, beside another component's.
scheduler() {
    template shop deploy/chart --values - --set coordinator.image=registry.example/a/coordinator,coordinator.tag=t "${@:2}" \
        <<< "components: {agg-order: {image: a}, agg-scheduler: $1}" \
        | sed -n '/^kind: Deployment$/,/^---$/p' | sed -n '/^  name: agg-scheduler$/,/^---$/p'
}
# has <what> <lines> <in>: each of the lines stands there, one after the other.
has() { [[ "$(sed 's/^ *//' <<< "$3")" == *"$2"* ]] || fail "$1: no '$2' in: $3"; }

plain=$(scheduler '{}')
# Why (624): a registry of one's own is said once, for the coordinator.
has "the scheduler's image is not from the coordinator's registry" 'image: registry.example/a/angzarr-scheduler-pod:t' "$plain"
has "the scheduler's copies" 'replicas: 1' "$plain"
[ "$(grep -c '^ *image: ' <<< "$plain")" = 1 ] || fail "the scheduler has a program beside it: $plain"

own=$(scheduler '{image: mirror.example/alarms:7, replicas: 2, storeSecret: alarms, resources: {limits: {memory: 1Gi}},
    env: [{name: ANGZARR_LOG, value: debug}]}' --set 'coordinator.env[0].name=ANGZARR_LOG,coordinator.env[0].value=info')
has "the scheduler's own image" 'image: mirror.example/alarms:7' "$own"
has "the scheduler's own copies" 'replicas: 2' "$own"
has "the scheduler's own Secret" 'name: alarms' "$own"
has "the scheduler's own resources" $'limits:\nmemory: 1Gi' "$own"
# Once: of two variables of one name, a server-side apply takes neither.
has "the scheduler's own variable" $'name: ANGZARR_LOG\nvalue: debug' "$own"
[ "$(grep -c 'name: ANGZARR_LOG$' <<< "$own")" = 1 ] || fail "a variable of the scheduler's is there twice: $own"

# Why: `coordinator.env` is for every component. Of two variables of one name the last wins
# without a word, or neither does, and a component's own number would be passed over.
both='components: {reactor-a: {image: a, handleFrom: "2027-01-01T00:00:00Z", streamsAtOnce: 20, deadLetterAfterCrashes: 0}}
coordinator: {env: [{name: ANGZARR_DEAD_LETTER_AFTER_CRASHES, value: "3"}, {name: ANGZARR_STREAMS_AT_ONCE, value: "5"}, {name: ANGZARR_HANDLE_FROM, value: "2020-01-01T00:00:00Z"}]}'
both=$(template shop deploy/chart --values - <<< "$both")
for own in 'ANGZARR_STREAMS_AT_ONCE|"20"' 'ANGZARR_DEAD_LETTER_AFTER_CRASHES|"0"' 'ANGZARR_HANDLE_FROM|"2027-01-01T00:00:00Z"'; do
    has "a component's own value beside everybody's" $'name: '"${own%|*}"$'\nvalue: '"${own#*|}" "$both"
    [ "$(grep -c "name: ${own%|*}$" <<< "$both")" = 1 ] || fail "a variable of a component's is there twice: $both"
done

# What means nothing for it is refused, and whoever wrote it is told why.
means_nothing() {
    local said
    if said=$(scheduler "$1" 2>&1); then fail "the scheduler takes $1"; fi
    grep -qF "$2" <<< "$said" || fail "whoever writes $1 for the scheduler is not told '$2': $said"
}
means_nothing '{upcaster: {image: a}}' "agg-scheduler takes no \`upcaster\`"
means_nothing '{handleFrom: "2027-01-01T00:00:00Z"}' "agg-scheduler takes no \`handleFrom\`"
means_nothing '{streamsAtOnce: 20}' "agg-scheduler takes no \`streamsAtOnce\`"
means_nothing '{deadLetterAfterCrashes: 0}' "agg-scheduler takes no \`deadLetterAfterCrashes\`"
means_nothing '{restartHung: false}' "agg-scheduler takes no \`restartHung\`"

# Its tables are made ready as any component's, by its own image.
with='components: {agg-order: {image: a}, agg-scheduler: {image: mirror.example/alarms:7}}'
migrates() {
    template shop deploy/chart --values - "$@" <<< "$with" | sed -n '/^kind: Job$/,/^---$/p' \
        | sed -n '/^  name: agg-scheduler-migrate$/,/^---$/p' | sed -n 's/^ *image: //p'
}
[ "$(migrates)" = mirror.example/alarms:7 ] || fail "a first installation makes no database ready for the alarms: $(migrates)"
[ -z "$(migrates --is-upgrade)" ] || fail "an upgrade updates the scheduler's database, not being told to"
[ "$(migrates --is-upgrade --set migrate=true)" = mirror.example/alarms:7 ] \
    || fail "an application that runs already cannot be given a scheduler"

# Why (rulings 848, 849): an application writes one address, and no two of its components may
# meet in one schema, the pod and the Job that updates its tables both told the same.
# stores <component> [argument]...: the Secret and the schema that each of the two is told.
stores() {
    template shop deploy/chart --values - "${@:2}" \
        <<< 'components: {agg-order: {image: a}, agg-stock: {image: a, storeSecret: stock}, agg-scheduler: {}}' \
        | awk -v component="$1" '
            /^---$/ { mine = 0 }
            /^  name: / { mine = $2 == component || $2 == component "-migrate" }
            mine && /name: ANGZARR_STORE_URL$/ { secret = 1 }
            mine && secret && /^ *name: / && !/ANGZARR/ { printf "%s ", $2; secret = 0 }
            mine && schema { print $2; schema = 0 }
            mine && /name: ANGZARR_STORE_SCHEMA$/ { schema = 1 }' | sort | uniq --count | sed 's/^ *//'
}
[ "$(stores agg-order)" = '2 store "agg-order"' ] || fail "a component's place in the application's database: $(stores agg-order)"
[ "$(stores agg-scheduler)" = '2 store "agg-scheduler"' ] || fail "the scheduler's place in the application's database: $(stores agg-scheduler)"
[ "$(stores agg-stock)" = '2 stock "agg-stock"' ] || fail "a component's own address: $(stores agg-stock)"
[ "$(stores agg-order --set storeSecret=postgres)" = '2 postgres "agg-order"' ] || fail "the application's Secret by another name: $(stores agg-order --set storeSecret=postgres)"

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

# belongs <release> <namespace> [argument]...: whose each coordinator's measures say they are.
belongs() {
    template "$1" deploy/chart --namespace "$2" --values - "${@:3}" <<< "$one" \
        | sed -n '/name: OTEL_RESOURCE_ATTRIBUTES$/{n;s/^ *value: "\{0,1\}\([^"]*\)"\{0,1\}$/\1/p}'
}
# Why: a trial of an application has components of the same names, whose good work would
# hide from the alert rules that nothing gets through in the one that customers use.
[ "$(belongs shop live)" = service.namespace=live_shop ] \
    || fail "an application's measures do not say whose they are: $(belongs shop live)"
# Once, as any variable.
chosen=$(belongs shop live --set 'coordinator.env[0].name=OTEL_RESOURCE_ATTRIBUTES,coordinator.env[0].value=service.namespace=mine')
[ "$chosen" = service.namespace=mine ] || fail "whose the measures are cannot be said alone: $chosen"

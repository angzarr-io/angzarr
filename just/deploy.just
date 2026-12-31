# The `deploy` module of the root justfile (`just deploy::<recipe>`): the images,
# the chart and the test cluster of distributed mode (deploy/). CONTAINER_ENGINE
# picks podman (the default) or docker. Nothing here is pushed to a registry.

set shell := ["bash", "-euo", "pipefail", "-c"]

TOP := justfile_directory()
engine := env("CONTAINER_ENGINE", "podman")

# The example shop's programs, each a target `shop-<program>` of
# deploy/Containerfile; its other targets are `coordinator`, built twice, and
# `scheduler-pod`. An
# upcaster's is named after its component's.
shop := "agg-order agg-order-upcaster agg-stock ingester-bank-payments policy-order-deadline policy-order-stock policy-order-stock-upcaster projector-stock-reservations reactor-order-receipt"

default:
    @just --list deploy

# The tag of the tree as it stands, the dev image's (`just dev-image::name`).
# Print the tag that the images of this tree get.
tag:
    #!/usr/bin/env bash
    set -euo pipefail
    name=$(just dev-image::name)
    echo "${name##*:}"

# CARGO_BUILD_JOBS is the caller's; another number of jobs builds all again. A tree
# whose Cargo.lock names a local checkout is refused: no image can hold that.
# Build the images: ghcr.io/angzarr-io/angzarr-coordinator; angzarr-coordinator-delete, which deletes streams for good; angzarr-scheduler-pod, for alarms; and the example shop's, angzarr-shop-<component>.
[no-exit-message]
images:
    #!/usr/bin/env bash
    set -euo pipefail
    cd '{{TOP}}'
    if [ -f .cargo/local-pins.toml ]; then
        echo "Cargo.lock names local checkouts (.cargo/local-pins.toml), which an image is not built from: run 'cargo local-pins clear' first." >&2
        exit 1
    fi
    tag=$(just deploy::tag)
    for name in coordinator coordinator-delete scheduler-pod {{prepend("shop-", shop)}}; do
        target=${name%-delete} features=()
        [ "$name" = "$target" ] || features=(--build-arg COORDINATOR_FEATURES=delete)
        just _run "deploy-image-$name" "{{engine}}, $tag" cargo \
            '{{engine}}' build --file deploy/Containerfile --target "$target" \
            ${CARGO_BUILD_JOBS:+--build-arg "CARGO_BUILD_JOBS=$CARGO_BUILD_JOBS"} \
            ${features[@]+"${features[@]}"} \
            --label "org.opencontainers.image.version=$tag" \
            --label "org.opencontainers.image.revision=$(git rev-parse HEAD)" \
            --label org.opencontainers.image.source=https://github.com/angzarr-io/angzarr \
            --tag "ghcr.io/angzarr-io/angzarr-$name:$tag" .
    done

# Run each image as its pod does, and ask it over its socket what it is.
[no-exit-message]
images-test: images
    @just _run deploy-images-test '{{engine}}' cargo \
        scripts/deploy-images-test.sh '{{engine}}' "$(just deploy::tag)" {{shop}}

# In sentences, with the command that mends each, as root's are the owner's to run.
# Say what this machine lacks for the test cluster; nothing is changed.
[no-exit-message]
check:
    @cd '{{TOP}}' && scripts/deploy-check.sh '{{engine}}' && echo 'ok   deploy-check ({{engine}})'

# One node in one container; its kubeconfig is target/deploy/kubeconfig, never the
# user's own. One cluster runs at a time on a machine, but for one that DEPLOY_CLUSTER
# gives another name.
# Bring up the test cluster (kind), after `check`.
[no-exit-message]
up:
    @just _run deploy-up '{{engine}}' cargo {{TOP}}/scripts/deploy-cluster.sh '{{engine}}' up

# Remove the test cluster, its network and its kubeconfig.
[no-exit-message]
down:
    @just _run deploy-down '{{engine}}' cargo {{TOP}}/scripts/deploy-cluster.sh '{{engine}}' down

# Load the images into the cluster, built first.
[no-exit-message]
load: images
    #!/usr/bin/env bash
    set -euo pipefail
    cd '{{TOP}}'
    tag=$(just deploy::tag)
    images=()
    for name in coordinator coordinator-delete scheduler-pod {{prepend("shop-", shop)}}; do images+=("ghcr.io/angzarr-io/angzarr-$name:$tag"); done
    exec just _run deploy-load "{{engine}}, $tag" cargo scripts/deploy-cluster.sh '{{engine}}' load "${images[@]}"

# deploy/cluster/servers/*.yaml, from their plain images, nothing kept. For tests alone.
# Run Postgres, NATS and RabbitMQ in the cluster.
[no-exit-message]
services:
    @just _run deploy-services '{{engine}}' cargo just deploy::_services

_services:
    #!/usr/bin/env bash
    set -euo pipefail
    cd '{{TOP}}'
    cluster() { scripts/deploy-cluster.sh '{{engine}}' "$@"; }
    mapfile -t images < <(sed -n 's/^ *image: //p' deploy/cluster/servers/*.yaml)
    cluster load "${images[@]}"
    # Another password for each cluster, with what an address has a meaning for.
    cluster run kubectl get secret broker-login > /dev/null 2>&1 \
        || cluster run kubectl create secret generic broker-login --from-literal user=angzarr \
            --from-literal "password=$(od -An -N 12 -tx1 /dev/urandom | tr -d ' \n')/@+%"
    for manifest in deploy/cluster/servers/*.yaml; do cluster run kubectl apply --filename "$manifest"; done
    for service in postgres nats rabbitmq; do
        cluster run kubectl rollout status --timeout 180s "statefulset/$service"
    done

# Reach each of `services` from a pod, by its Service's name.
[no-exit-message]
services-test:
    @just _run deploy-services-test '{{engine}}' cargo \
        {{TOP}}/scripts/deploy-cluster.sh '{{engine}}' run {{TOP}}/scripts/deploy-services-test.sh

# Run a command with the cluster's kubeconfig: `just deploy::in-cluster kubectl get pods`.
[no-exit-message]
[positional-arguments]
in-cluster +command:
    @{{TOP}}/scripts/deploy-cluster.sh '{{engine}}' run "$@"

# Needs Helm alone, no cluster: lint, the rendered pods against the kept copies in
# deploy/rendered/ (ANGZARR_BLESS=1 writes them), the values that must be refused.
# Without Helm it says so and passes, but in CI (`CI` is set) it fails.
# Check the charts.
[no-exit-message]
chart:
    #!/usr/bin/env bash
    set -euo pipefail
    if [ -z "${CI:-}" ] && ! command -v "${HELM:-helm}" > /dev/null; then
        echo 'skip deploy-chart: Helm is not installed, so the chart was not checked (Helm 3.19 or 4: https://helm.sh/docs/intro/install)'
        exit 0
    fi
    exec just _run deploy-chart 'deploy/chart' cargo {{TOP}}/scripts/deploy-chart.sh

# In a container of Prometheus' own image: its rule tester evaluates the kept copy of the
# rules (deploy/rendered/alerts-prometheus.yaml) over the series of
# deploy/alerts-prometheus.promtool.yaml, what makes each alert fire and what does not.
# Test the alert rules.
[no-exit-message]
alerts-test:
    @just _run deploy-alerts-test '{{engine}}' cargo {{TOP}}/scripts/deploy-alerts-test.sh '{{engine}}'

# Have the cluster check what the chart renders, and make none of it.
[no-exit-message]
chart-test:
    @just _run deploy-chart-test '{{engine}}' cargo \
        {{TOP}}/scripts/deploy-cluster.sh '{{engine}}' run {{TOP}}/scripts/deploy-chart-test.sh

# Over NATS, then over RabbitMQ, or over the one named; every step, or those named by
# their tests' names in cluster.rs. Needs `up`, `load`, `services`.
# Run the example shop in the cluster, each step told in a line.
[no-exit-message]
slice-test *asked: (_require-nextest)
    #!/usr/bin/env bash
    set -euo pipefail
    cd '{{TOP}}'
    rc=0
    just _run deploy-slice-test '{{engine}}' tests \
        scripts/deploy-slice-test.sh '{{engine}}' "$(just deploy::tag)" {{asked}} || rc=$?
    grep -E '^(step|time|failed:) ' "${GATE_LOG_DIR:-target/logs}/deploy-slice-test.log" || true
    exit "$rc"

_require-nextest:
    @command -v cargo-nextest > /dev/null || { echo 'FAIL deploy-slice-test: cargo-nextest is not installed' >&2; exit 1; }

# With podman, then with CONTAINER_ENGINE=docker, it is what a change to deploy/ is
# tried with. The cluster is taken down whatever the outcome.
# Test all of it: the images, a cluster, its services, the chart and the shop.
[no-exit-message]
test: chart images-test
    #!/usr/bin/env bash
    set -euo pipefail
    just deploy::up
    trap 'just deploy::down' EXIT
    just deploy::load
    just deploy::services
    just deploy::services-test
    just deploy::chart-test
    just deploy::slice-test

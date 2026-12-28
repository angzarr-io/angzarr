# The `deploy` module of the root justfile (`just deploy::<recipe>`): the images,
# the chart and the test cluster of distributed mode (deploy/). CONTAINER_ENGINE
# picks podman (the default) or docker. Nothing here is pushed to a registry.

set shell := ["bash", "-euo", "pipefail", "-c"]

TOP := justfile_directory()
engine := env("CONTAINER_ENGINE", "podman")

# The targets of deploy/Containerfile, each the example shop's component of its name.
shop := "agg-order agg-stock policy-order-stock projector-stock-reservations"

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
# Build the example shop's images, ghcr.io/angzarr-io/angzarr-shop-<component>.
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
    for component in {{shop}}; do
        just _run "deploy-image-$component" "{{engine}}, $tag" cargo \
            '{{engine}}' build --file deploy/Containerfile --target "$component" \
            ${CARGO_BUILD_JOBS:+--build-arg "CARGO_BUILD_JOBS=$CARGO_BUILD_JOBS"} \
            --label "org.opencontainers.image.version=$tag" \
            --label "org.opencontainers.image.revision=$(git rev-parse HEAD)" \
            --label org.opencontainers.image.source=https://github.com/angzarr-io/angzarr \
            --tag "ghcr.io/angzarr-io/angzarr-shop-$component:$tag" .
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
# user's own. One cluster runs at a time on a machine.
# Bring up the test cluster (kind), after `check`.
[no-exit-message]
up:
    @just _run deploy-up '{{engine}}' cargo {{TOP}}/scripts/deploy-cluster.sh '{{engine}}' up

# Remove the test cluster, its network and its kubeconfig.
[no-exit-message]
down:
    @just _run deploy-down '{{engine}}' cargo {{TOP}}/scripts/deploy-cluster.sh '{{engine}}' down

# Load the example shop's images into the cluster, built first.
[no-exit-message]
load: images
    #!/usr/bin/env bash
    set -euo pipefail
    cd '{{TOP}}'
    tag=$(just deploy::tag)
    images=()
    for component in {{shop}}; do images+=("ghcr.io/angzarr-io/angzarr-shop-$component:$tag"); done
    exec just _run deploy-load '{{engine}}, {{shop}}' cargo scripts/deploy-cluster.sh '{{engine}}' load "${images[@]}"

# deploy/cluster/*.yaml, from their plain images, nothing kept. For tests alone.
# Run Postgres, NATS and RabbitMQ in the cluster.
[no-exit-message]
services:
    @just _run deploy-services '{{engine}}' cargo just deploy::_services

_services:
    #!/usr/bin/env bash
    set -euo pipefail
    cd '{{TOP}}'
    cluster() { scripts/deploy-cluster.sh '{{engine}}' "$@"; }
    mapfile -t images < <(sed -n 's/^ *image: //p' deploy/cluster/*.yaml)
    cluster load "${images[@]}"
    for manifest in deploy/cluster/*.yaml; do cluster run kubectl apply --filename "$manifest"; done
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
# Check the chart.
[no-exit-message]
chart:
    @just _run deploy-chart 'deploy/chart' cargo {{TOP}}/scripts/deploy-chart.sh

# Have the cluster check what the chart renders, and make none of it.
[no-exit-message]
chart-test:
    @just _run deploy-chart-test '{{engine}}' cargo \
        {{TOP}}/scripts/deploy-cluster.sh '{{engine}}' run {{TOP}}/scripts/deploy-chart-test.sh

# With podman, then with CONTAINER_ENGINE=docker, it is what a change to deploy/ is
# tried with. The cluster is taken down whatever the outcome.
# Test all of it: the images, a cluster, its services and the chart.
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

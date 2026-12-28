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

# CARGO_BUILD_JOBS is the caller's; another number of jobs builds all again.
# Build the example shop's images, ghcr.io/angzarr-io/angzarr-shop-<component>.
[no-exit-message]
images:
    #!/usr/bin/env bash
    set -euo pipefail
    cd '{{TOP}}'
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

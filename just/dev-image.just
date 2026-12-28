# The `dev-image` module of the root justfile (`just dev-image::<recipe>`):
# angzarr's one Linux dev image (.devcontainer/Containerfile), built, named
# and used. CONTAINER_ENGINE picks podman (the default) or docker.

set shell := ["bash", "-euo", "pipefail", "-c"]

TOP := justfile_directory()
IMAGE := "ghcr.io/angzarr-io/angzarr-dev"
engine := env("CONTAINER_ENGINE", "podman")

default:
    @just --list dev-image

# The image's name and tag for the tree as it stands: `v<VERSION>` on the
# commit tagged so, else `v<VERSION>-dev.<commit time>.g<hash>`, with `.dirty`
# when a tracked file is changed. versionator renders it; what it cannot tell,
# whether HEAD is the release (doc/versionator.md), git is asked here.
# Print the image's name and tag for this tree.
name:
    #!/usr/bin/env bash
    set -euo pipefail
    cd '{{TOP}}'
    stamp() { versionator output version --ignore-untracked --prefix --template "$1"; }
    tag=$(stamp '{{{{Prefix}}{{{{MajorMinorPatch}}')
    dirty=$(stamp '{{{{Dirty}}')
    if [ -n "$dirty" ] || ! git tag --points-at HEAD | grep -qxF "$tag"; then
        tag=$(stamp '{{{{Prefix}}{{{{MajorMinorPatch}}-dev.{{{{CommitDateCompact}}.g{{{{ShortHash}}')${dirty:+.dirty}
    fi
    echo "{{IMAGE}}:$tag"

# Build the image, named by `name` and labelled with its version and commit.
[no-exit-message]
build:
    #!/usr/bin/env bash
    set -euo pipefail
    cd '{{TOP}}'
    name=$(just dev-image::name)
    exec just _run dev-image-build "$name" cargo \
        '{{engine}}' build --tag "$name" --file .devcontainer/Containerfile \
        --label "org.opencontainers.image.version=${name##*:}" \
        --label "org.opencontainers.image.revision=$(versionator output version --template '{{{{Hash}}')" \
        --label "org.opencontainers.image.created=$(versionator output version --template '{{{{BuildDateTimeUTC}}')" \
        --label org.opencontainers.image.source=https://github.com/angzarr-io/angzarr \
        .

# The checkout and its git directory are mounted at their own paths, the
# caller's uid owns what is written, and cargo's output goes to
# target/dev-image, apart from the host's, its download caches beside it. A
# repository the local pins name (.cargo/local-pins.toml) is mounted
# read-only at its own path. `--init` reaps what a test leaves behind.
# CARGO_BUILD_JOBS, GATE_FEATURES and VERBOSE are the caller's.
# Run a just recipe in the image, built first: `just dev-image::run test-pkg angzarr-bus`.
[no-exit-message]
run +recipe: build
    #!/usr/bin/env bash
    set -euo pipefail
    cd '{{TOP}}'
    common=$(git rev-parse --path-format=absolute --git-common-dir)
    out='{{TOP}}/target/dev-image'
    mkdir -p "$out/cargo-registry" "$out/cargo-git"
    args=(--rm --init --workdir '{{TOP}}' --env HOME=/tmp
        --env "CARGO_TARGET_DIR=$out" --env CARGO_BUILD_JOBS --env GATE_FEATURES --env VERBOSE
        --volume '{{TOP}}:{{TOP}}' --volume "$common:$common"
        --volume "$out/cargo-registry:/usr/local/cargo/registry" --volume "$out/cargo-git:/usr/local/cargo/git")
    # The caller's uid, but for a rootless docker, whose root is the caller.
    if [ '{{engine}}' = podman ]; then
        args+=(--userns=keep-id)
    elif ! docker info --format '{{{{.SecurityOptions}}' | grep -q rootless; then
        args+=(--user "$(id -u):$(id -g)")
    fi
    if [ -f .cargo/local-pins.toml ]; then
        while read -r repo; do args+=(--volume "$repo:$repo:ro"); done < <(
            sed -n 's/^[^#]*path = "\([^"]*\)".*/\1/p' .cargo/local-pins.toml \
                | while read -r dir; do git -C "$dir" rev-parse --show-toplevel; done | sort -u)
    fi
    exec '{{engine}}' run "${args[@]}" "$(just dev-image::name)" just {{recipe}}

# wasm-bindgen's test runner must be the version of the library in Cargo.lock,
# which the image's own pin cannot follow by itself; and a workflow cannot read
# the image it runs in from another file, so all must name the one digest; and
# the images of deploy/ are built in it, so by the tools that the gates passed with.
# Check the image's pins against the tree's, and the image that all name.
check:
    #!/usr/bin/env bash
    set -euo pipefail
    cd '{{TOP}}'
    locked=$(grep -A1 -xF 'name = "wasm-bindgen"' Cargo.lock | sed -n 's/^version = "\(.*\)"/\1/p')
    pinned=$(scripts/tool-versions.sh | sed -n 's/^WASM_BINDGEN_VERSION=//p')
    [ "$locked" = "$pinned" ] || {
        echo "FAIL dev-image: Cargo.lock has wasm-bindgen $locked, .devcontainer/Containerfile ${pinned:-none}: move the pin and its checksums" >&2
        exit 1
    }
    images=$(grep -hoE '{{IMAGE}}[@:][^ ]+' .github/workflows/*.yml deploy/Containerfile | sort -u)
    [ "$(grep -c . <<< "$images")" = 1 ] || {
        echo "FAIL dev-image: the workflows and deploy/Containerfile must take one image, by one digest; they name: ${images//$'\n'/ }" >&2
        exit 1
    }
    echo "ok   dev-image (wasm-bindgen $locked, ${images#*@})"

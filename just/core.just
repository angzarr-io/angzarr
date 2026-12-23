# The `core` module of the root justfile (`just core::<recipe>`): the
# shared crates (SHARED_CRATES), each checked by its own justfile on the
# host. `just core::check-shared-crates` is core-ci's gate, and build,
# fmt-check, lint and test run one of its steps across every crate; the
# hooks and every other gate are the root justfile's (gates/gates.just),
# and a recipe here that is a gate calls the root's.

set shell := ["bash", "-c"]

TOP := `git rev-parse --show-toplevel`

default:
    @just --list

# === Shared crates: build, lint, test ===
# The four proto crates are the spec's four packages (decisions 14.64 and
# 14.78): angzarr-proto core's messages (prost only, wasm32),
# angzarr-proto-component the component contract's messages and its
# services' tonic stubs, and one crate per transport.
# angzarr-proto-status beside them is a coded error to and from a gRPC
# status.
# Moved from angzarr-project's rust/. They run on the host, not in a
# toolchain container: protoc, the wasm32-unknown-unknown target,
# wasm-bindgen-test-runner (`just -f crates/angzarr-ports/justfile tools`)
# and node. build.rs reads the protos from the angzarr-project cargo package.

# Every shared crate, in dependency order. Each has a justfile with check,
# fmt, fmt-check, build, lint and test (crates/<crate>/justfile).
SHARED_CRATES := "angzarr-proto angzarr-proto-component angzarr-proto-status angzarr-proto-transport-embedded angzarr-proto-transport-distributed angzarr-ports angzarr-bus angzarr-coordinator-base angzarr-reads angzarr-coordinator angzarr-coordinator-grpc angzarr-yaml angzarr-store-transfer"

# Run one recipe of every shared crate's justfile, stopping at the first
# that fails.
[private]
_each-crate recipe:
    #!/usr/bin/env bash
    set -euo pipefail
    for crate in {{SHARED_CRATES}}; do
        just -f '{{TOP}}/crates/'"$crate"'/justfile' '{{recipe}}'
    done

# Build every shared crate, its test support too
build: (_each-crate "build")

# Format every shared crate
fmt: (_each-crate "fmt")

# Check every shared crate's formatting
fmt-check: (_each-crate "fmt-check")

# Lint every shared crate, warnings denied
lint: (_each-crate "lint")

# Test every shared crate, angzarr-ports' wasm tests too
test: (_each-crate "tests")

# What may enter the dependency graph: licences, sources, advisories
# (deny.toml, every feature): the root's `lint-deps`.
lint-deps:
    just --justfile '{{TOP}}/justfile' lint-deps

# Remove build artifacts
clean:
    cargo clean

# Every check of the shared crates: fmt-check, build, lint, test, wasm, and
# angzarr-ports' wasm-test.
# Each crate's lint denies warnings, so the complexity lints the crates
# inherit from the root Cargo.toml's [workspace.lints] (threshold in the
# root clippy.toml) are a gate here as in the root's `lint`.
check-shared-crates: (_each-crate "check")

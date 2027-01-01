# The one justfile of the merged angzarr workspace (core, router, embedded, build,
# platform). The git-hook gates (fmt, test, test-staged = the staged crates,
# test-commit, push-check, mutants-*, lint-deps, secrets-scan-staged) are
# gates/gates.just, parameterised below for all crates. Core's own recipes
# (per-crate justfiles) are the `core` module: `just core::check-shared-crates`;
# the Linux dev image's are `dev-image` (`just dev-image::run <recipe>`).
# Needs protoc on PATH and network access to github.com (the angzarr-project
# package is a git dependency).

# Git for Windows' bash by path: a bare `bash` is System32's WSL launcher, which the
# process search finds first and which fails on a host without a distribution.
set windows-shell := ["C:/Program Files/Git/bin/bash.exe", "-cu"]

import 'gates/gates.just'
mod core 'just/core.just'
mod dev-image 'just/dev-image.just'
mod deploy 'just/deploy.just'

# Mutation kill-rate thresholds, percent, by path prefix (longest wins):
# every crate 90 (angzarr-codegen 100), one prefix for the crates under
# crates/ and one for the tools under tools/ (archlint, a gate's own code).
# A mutant is judged by the longest prefix its file matches; one matching
# none fails the gate, so a new crate gets a threshold before it gets code.
# Every crate is hand-written code whose behaviour its tests reach
# in-process (angzarr-store-sqlite's SQLite included), so every crate is
# held to the same bar.
mutation_thresholds := "crates=90 crates/angzarr-codegen=100 tools=90"

# Mutation runs one tool run per family (Cherenkov for mutants-push and
# mutants-all, cargo-mutants for mutants-staged), each with its config
# (.cargo/mutants.<family>.toml; the crates of no family use .cargo/mutants.toml):
# "<family>=<crate>,<crate> ...". embedded tests the whole workspace against each
# mutant and carries equivalent-mutant excludes.
mutation_families := "embedded=angzarr-app,angzarr-app-program,angzarr-embedded,angzarr-embedded-catalog-check,angzarr-embedded-conformance,angzarr-embedded-host,angzarr-embedded-host-config,angzarr-embedded-serve,angzarr-store-sql,angzarr-store-sqlite"

# The crates the Windows and macOS CI jobs build and test: the ones that name an
# operating system or sit on its filesystem.
portable_crates := "angzarr-store-sqlite"

# Staged paths outside any crate that test the whole workspace.
workspace_wide := "Cargo.toml Cargo.lock rust-toolchain.toml .cargo/config.toml .cargo/config .config/nextest.toml clippy.toml deny.toml"

# angzarr-embedded has no path dependency outside its tree, so the staged tree can live
# under target/.
staged_tree := "target/staged-tree"

# The features `lint-delete` and `test-delete` turn on across the workspace: the
# flavour with every optional capability on, `delete` and angzarr-coordinator-
# grpc's `tls`, which no crate turns on (ring is its one crypto provider; it
# needs a C compiler, no cmake or nasm).
delete_flavour := "delete angzarr-coordinator-grpc/tls"

# What every test gate runs before it builds a test (gates.just's
# `_test-setup`): the pinned nats-server that the tests of angzarr-bus-nats
# and angzarr-embedded-conformance spawn, fetched when either is among those
# tested and it is not there yet.
test_setup := "scripts/nats-server.sh --for"

# List the recipes.
default:
    @just --list

# Every gate the Linux CI job runs after the build, stopping at the first failure.
# Tests and lint run in BOTH flavours: the default (every delete refused, no
# code that removes history) and the `delete` feature with every other
# optional capability (`delete_flavour`; the owner's rule: both are built and
# released, and CI runs every suite in both).
check: fmt-check lint lint-delete archlint lint-deps _dev-image-check _deploy-chart plain-delete router-no-grpc test test-delete selftest

# `check` cannot name a module's recipe as a dependency: these two do.
[no-exit-message]
_dev-image-check:
    @just dev-image::check

[no-exit-message]
_deploy-chart:
    @just deploy::chart

# The default build refuses every delete and keeps all history: on
# angzarr-embedded, angzarr-embedded-host and angzarr-store-sqlite built
# without dev-dependencies (a probe crate on their default features, run),
# `Delete::delete`, `Kernel::delete_stream` and `App::delete_stream` each answer
# that delete is not enabled and leave the stream as it was, and a handler that
# declares deletes is refused where it is registered. Their own tests build with
# delete on, so only this sees the plain build.
[no-exit-message]
plain-delete:
    @just _run plain-delete workspace cargo {{justfile_directory()}}/scripts/plain-delete-check.sh

# The router builds no gRPC service stub (the owner's ruling R10): its
# normal and build dependencies, on every target, have no tonic or
# tonic-prost, so angzarr-proto-component's feature `services` is off for it.
[no-exit-message]
router-no-grpc:
    @just _run router-no-grpc angzarr-router cargo {{justfile_directory()}}/scripts/router-no-grpc-check.sh

# Build everything, tests included, in the profile the tests run in
# (`test`, cargo-nextest's), so `test` after it reuses every artifact
# rather than compiling the workspace again.
[no-exit-message]
build:
    #!/usr/bin/env bash
    set -euo pipefail
    terse=(-q --message-format=short)
    [ "${VERBOSE:-}" = 1 ] && terse=()
    exec just _run build workspace cargo \
        cargo build "${terse[@]}" --profile test --workspace --all-targets

# Lint the Rust, and check the licence lists: the pre-commit clippy gate.
# The complexity gate is among its lints (Cargo.toml's
# [workspace.lints.clippy] and clippy.toml), denied with every warning. The
# workspace pass builds every target, so what the dev-dependencies and defaults
# turn on is on in it (`delete`, and angzarr-embedded's `opentelemetry` by the
# host's default); the plain pass (`_lint`) lints the bodies those compile out.
[no-exit-message]
lint:
    @just _run lint workspace cargo just _lint

# `lint` with `delete_flavour`'s features on across the workspace.
[no-exit-message]
lint-delete:
    @GATE_FEATURES='{{delete_flavour}}' just _run lint-delete workspace cargo just _lint

# Clippy, warnings denied, over the workspace. `GATE_FEATURES` (a space
# separated list) turns a flavour's features on. With none (the plain flavour)
# a second pass, scripts/plain-lint.sh, lints every crate with a
# `cfg(not(feature = "X"))` body outside its tests on its library alone (no
# test target, so no dev-dependency) in a build where X is off; a crate no
# group of that script lints with X off fails the gate.
[no-exit-message]
_lint:
    #!/usr/bin/env bash
    set -euo pipefail
    terse=(-q --message-format=short)
    [ "${VERBOSE:-}" = 1 ] && terse=()
    features=()
    for extra in ${GATE_FEATURES:-}; do features+=(--features "$extra"); done
    cargo clippy "${terse[@]}" --workspace --all-targets ${features[@]+"${features[@]}"} -- -D warnings
    # angzarr-store-postgres's integration tests, behind its `server` feature:
    # they need a server to run (`just test-postgres`), never to build.
    cargo clippy "${terse[@]}" -p angzarr-store-postgres --all-targets \
        --features "angzarr-store-postgres/server ${GATE_FEATURES:+angzarr-store-postgres/delete}" -- -D warnings
    # What runs the scheduler on Postgres, for the same reason.
    cargo clippy "${terse[@]}" -p angzarr-scheduler -p angzarr-scheduler-app -p angzarr-scheduler-pod --all-targets \
        --features angzarr-scheduler/server,angzarr-scheduler-app/server,angzarr-scheduler-pod/server -- -D warnings
    # The kernel's tests on Postgres, too.
    cargo clippy "${terse[@]}" -p angzarr-embedded --all-targets --features angzarr-embedded/server -- -D warnings
    # angzarr-bus-rabbitmq's, for the same reason (`just test-rabbitmq`).
    cargo clippy "${terse[@]}" -p angzarr-bus-rabbitmq --all-targets --features server -- -D warnings
    cargo clippy "${terse[@]}" -p angzarr-embedded-conformance --all-targets --features rabbitmq -- -D warnings
    # angzarr-coordinator-app's (`just test-coordinator`, `just deploy::slice-test`).
    cargo clippy "${terse[@]}" -p angzarr-coordinator-app --all-targets --features "server,cluster${GATE_FEATURES:+,delete}" -- -D warnings
    if [ -z "${GATE_FEATURES:-}" ]; then
        scripts/plain-lint.sh
    fi
    scripts/scaffold-pins.sh
    just licence-check
    python3 -I scripts/sidecar-settings.py .

# Hold every crate to licences.tsv: its Cargo `license` (Apache-2.0 OR
# BSD-3-Clause), its LICENSE-APACHE and LICENSE-BSD and the README's crate
# table (scripts/licences.sh; `scripts/licences.sh apply` writes them).
[no-exit-message]
licence-check:
    @scripts/licences.sh check

# Benchmarks write databases under target/bench-data (or ANGZARR_BENCH_DIR; the tmpfs
# cells use /dev/shm or ANGZARR_BENCH_RAM_DIR), and the log, with each cell's STATEMENTS
# line, is target/logs/bench.log. Not part of `just check`; takes minutes. The filter
# selects cells by name: command_latency, write_throughput, rehydration,
# projector_catch_up, fsync_floor.
# Run the embedded runtime's criterion benchmarks over a file-backed SQLite store.
bench *filter:
    #!/usr/bin/env bash
    set -euo pipefail
    mkdir -p target/logs
    cargo bench -p angzarr-embedded-host --bench embedded -- {{filter}} 2>&1 | tee target/logs/bench.log

# Fetch the pinned nats-server (crates/angzarr-bus-nats/nats-server.pin) into
# target/nats-server/<version>/, checked against its pinned SHA-256: the tests
# of angzarr-bus-nats and angzarr-embedded-conformance spawn it. Repo-local,
# never a system install. Every test gate fetches it itself before testing
# either (`test_setup`), so this is for a run outside the gates (a bare `cargo
# test`, the mutation pass).
nats-server:
    @scripts/nats-server.sh

# Build the crates that must run in a browser for wasm32-unknown-unknown:
# that they compile for it, so in the dev profile, never release's.
#   rustup target add wasm32-unknown-unknown
wasm:
    cargo build --target wasm32-unknown-unknown --package angzarr-embedded

# The gates' own self-tests: a throwaway worktree let go alone
# (gates/drop-worktree.sh, never a repository-wide prune), and the mutation
# verdict (`_mutants-verdict`) over fixture cargo-mutants outputs, and the
# Cherenkov gate's check for unbuilt files (`_cherenkov-judge`), and every
# workspace member's place in the mutation pass (a group, a threshold, its
# sources), and the pre-push gate's shared mutation lock, and its choice of the
# tests against a server (gates/push-servers.sh), and the gates'
# joining of the machine jobserver (gates/jobserver.sh), and the test gates'
# fetch of the nats-server before they test a crate that spawns it (`test_setup`),
# and the dev image's name and pin check (just/dev-image.just; needs versionator),
# and what a machine is told that it lacks for the test cluster (just/deploy.just).
[no-exit-message]
selftest:
    @{{justfile_directory()}}/gates/selftest/drop-worktree.selftest.sh
    @{{justfile_directory()}}/gates/selftest/mutants-verdict.selftest.sh
    @{{justfile_directory()}}/gates/selftest/cherenkov-outcomes.selftest.sh
    @{{justfile_directory()}}/gates/selftest/cherenkov-judge.selftest.sh
    @{{justfile_directory()}}/gates/selftest/mutation-coverage.selftest.sh
    @{{justfile_directory()}}/gates/selftest/pre-push.selftest.sh
    @{{justfile_directory()}}/gates/selftest/push-covered.selftest.sh
    @{{justfile_directory()}}/gates/selftest/push-servers.selftest.sh
    @{{justfile_directory()}}/gates/selftest/affected.selftest.sh
    @{{justfile_directory()}}/gates/selftest/plain-delete-check.selftest.sh
    @{{justfile_directory()}}/gates/selftest/router-no-grpc-check.selftest.sh
    @{{justfile_directory()}}/gates/selftest/scaffold-pins.selftest.sh
    @{{justfile_directory()}}/gates/selftest/nats-server-fetch.selftest.sh
    @{{justfile_directory()}}/gates/selftest/nats-server-gate.selftest.sh
    @{{justfile_directory()}}/gates/selftest/jobserver.selftest.sh
    @{{justfile_directory()}}/gates/selftest/claude-format.selftest.sh
    @{{justfile_directory()}}/gates/selftest/dev-image.selftest.sh
    @{{justfile_directory()}}/gates/selftest/deploy-check.selftest.sh

# Wire lefthook's git hooks into the repository's .git/hooks. Worktrees share
# .git/hooks, so this is once per clone, and again whenever lefthook.yml or
# gates/lefthook.yml names a hook not installed yet. Needs lefthook, gitleaks,
# cargo-nextest and cargo-deny, at the versions of .devcontainer/Containerfile
# (whose image has them), and jq, flock, setsid, ps and pkill; cargo-mutants,
# for `mutants-staged` alone, by `cargo install cargo-mutants --locked`. cargo-local-pins (its README) for the pin hooks, which pass
# without it.
hooks-install:
    lefthook install

# `cargo local-pins` for the hooks (lefthook.yml): rust-support built from the
# developer's local checkout, its pins moved at commit. Where cargo-local-pins
# is not installed it says so and passes, so a clone without it still commits.
local-pins *args:
    @if command -v cargo-local-pins >/dev/null 2>&1; then cargo local-pins {{args}}; else echo "cargo-local-pins is not installed, local-pins {{args}} skipped"; fi

# The pre-push pin check; `lefthook` is what lefthook.yml passes to stop
# lefthook skipping it, and is ignored.
local-pins-push *lefthook:
    @just local-pins check

# The post-checkout reapply: only for a branch checkout (`flag` 1), never a
# file checkout, which must not re-patch the Cargo.lock it just restored.
local-pins-checkout flag:
    @if [ "{{flag}}" = 1 ]; then just local-pins --reapply; fi

# Module-level layer rules over the router crates (archlint.toml,
# tools/archlint), then CLAUDE.md's one-trait rule: no `pub trait` name
# declared by more than one crate, over every crate; and that no product code
# has a clock or a timer of its own (archlint-time.toml), over every crate; and
# that nothing depends on the scheduler or on a broker's adapter, test-only crates
# and, for the adapters, the coordinator program aside (archlint-scheduler.toml, archlint-bus-nats.toml), over every crate; and that embedded and
# the sidecar are leaves on a core that names no database, broker or transport
# (archlint-layers.toml).
archlint:
    cargo run -q -p archlint -- --package angzarr-router --package angzarr-router-conformance
    cargo run -q -p archlint -- --rules archlint-time.toml
    cargo run -q -p archlint -- --rules archlint-scheduler.toml
    cargo run -q -p archlint -- --rules archlint-bus-nats.toml
    cargo run -q -p archlint -- --rules archlint-layers.toml
    cargo metadata -q --no-deps --format-version 1 | jq -r '.packages[].name | "--package", .' | xargs cargo run -q -p archlint -- --duplicate-traits

# Not in `lint` or `check` while the tree still violates it.
# CLAUDE.md's test-seam rule: each `#[cfg(test)]` field of a library struct
lint-cfg-test-fields:
    cargo run -q -p archlint -- --cfg-test-fields

# The router for the browser (wasm32-unknown-unknown): that it compiles
# for it, in the dev profile.
wasm-router:
    cargo build --target wasm32-unknown-unknown --package angzarr-router

# Run the router's wasm32 test (crates/angzarr-router/tests/it/wasm.rs:
# components that are not Send, hosted and dispatched) under node with
# wasm-bindgen-test-runner, which `just -f crates/angzarr-ports/justfile tools`
# installs at the lock's wasm-bindgen. CI's wasm job runs it.
wasm-router-test:
    CARGO_TARGET_WASM32_UNKNOWN_UNKNOWN_RUNNER=wasm-bindgen-test-runner cargo test --locked --package angzarr-router --target wasm32-unknown-unknown --test it

# The tests of the named crates only, with the gates' own runner (nextest, the
# cucumber targets by `cargo test`, doc tests): `just test-pkg angzarr-ports angzarr-store-sqlite`.
[no-exit-message]
test-pkg +packages: (_require-nextest "test-pkg")
    @just _run test-pkg "{{packages}}" tests just _tests {{packages}}

# angzarr-store-postgres's integration tests (its tests/it: the ports'
# conformance suite, its races, its migrations and its connections), plain and
# with `delete`, the scheduler's on Postgres (its list, two copies of an
# application with alarms, and the scheduler's pod), and the kernel's (a refusal cut off at each point), against a Postgres in a container. CONTAINER_ENGINE picks podman
# (the default) or docker. A `server` feature gates them, so that `test` needs no
# container engine.
[no-exit-message]
test-postgres: (_require-nextest "test-postgres")
    @just _run test-postgres "angzarr-store-postgres angzarr-scheduler angzarr-scheduler-app angzarr-scheduler-pod angzarr-embedded" tests scripts/test-postgres.sh

# angzarr-bus-rabbitmq's integration tests (its tests/it: the bus contract, and what
# RabbitMQ alone can go wrong in), and the coordinator contract's rows over RabbitMQ
# (angzarr-embedded-conformance's `rabbitmq`), against a RabbitMQ in a container.
# CONTAINER_ENGINE picks podman (the default) or docker. Its `server` feature gates
# them, so that `test` needs no container engine.
[no-exit-message]
test-rabbitmq: (_require-nextest "test-rabbitmq")
    @just _run test-rabbitmq angzarr-bus-rabbitmq tests scripts/test-rabbitmq.sh

# The coordinator program as it is deployed (angzarr-coordinator-app's tests/it): the
# example shop's programs, a coordinator beside each, over nats-server and over
# RabbitMQ; its programs and brokers killed, and stopped under load. Postgres and
# RabbitMQ are in containers. CONTAINER_ENGINE picks podman (the default) or docker.
# Its `server` feature gates them, so that `test` needs no container engine.
[no-exit-message]
test-coordinator: (_require-nextest "test-coordinator")
    @just _run test-coordinator angzarr-coordinator-app tests scripts/test-coordinator.sh

# The tests a feature compiles out (`cfg(not(feature = "X"))` in a crate's
# tests), which `test`'s build of the whole workspace, its dev-dependencies'
# features on, cannot hold: scripts/plain-test.sh runs the crates holding them
# alone, as `test-pkg` does, and fails if one of them is built with its X on.
# `test` runs it after the workspace's tests.
[no-exit-message]
test-plain: (_require-nextest "test-plain")
    @just _run test-plain "feature-off tests" tests scripts/plain-test.sh

# The workspace's `#[ignore]`d tests, by cargo-nextest (`--run-ignored only`):
# slow ones (angzarr-build's local apps, built and run against angzarr-embedded
# fetched from github.com), one needing the full history (the codegen pin's
# ancestry) and the round-trip measurement. Weekly in CI
# (.github/workflows/ignored-tests.yml); not in `check` or a hook, so a push
# stays fast. A new ignored test runs here unless named in
# `ignored_needs_host`; a run that selects none fails (`--no-tests=fail`).
[no-exit-message]
test-ignored: (_require-nextest "test-ignored")
    @just _run test-ignored workspace tests just _tests-ignored

# Ignored tests that need what neither a hosted runner nor a checkout has, as a
# nextest filterset: uv and the Python player's checkout (`ANGZARR_PLAYER_DIR`).
ignored_needs_host := "package(angzarr-embedded-host) & (test(/::client_pythons_child_shim_passes_every_step$/) | test(/::the_python_player_comes_up_by_its_default_launch$/))"

# `test-ignored`'s run: the test binaries built (a build failure is cargo's
# 101), then the ignored tests, minus `ignored_needs_host` and the
# `harness = false` targets (gates/harnessless.py), which nextest cannot list
# and which hold no ignored test.
[no-exit-message]
_tests-ignored:
    #!/usr/bin/env bash
    set -euo pipefail
    root='{{justfile_directory()}}'
    terse=(--hide-progress-bar --cargo-quiet)
    cargo_terse=(-q --message-format=short)
    if [ "${VERBOSE:-}" = 1 ]; then
        terse=(--status-level pass --final-status-level flaky --success-output never --failure-output immediate)
        cargo_terse=()
    fi
    excluded='({{ignored_needs_host}})'
    while IFS=$'\t\r\n' read -r pkg target; do
        excluded+=" | binary_id(=$pkg::$target)"
    done < <(python3 -I "$root/gates/harnessless.py" "$root/Cargo.toml")
    just _test-setup --workspace
    cargo test --manifest-path "$root/Cargo.toml" --no-run ${cargo_terse[@]+"${cargo_terse[@]}"} --workspace
    exec "$root/gates/jobserver.sh" cargo nextest run --manifest-path "$root/Cargo.toml" --workspace --run-ignored only \
        --no-fail-fast --no-tests=fail "${terse[@]}" -E "not ($excluded)"

# Build the crates that name an operating system, for the host the job runs
# on, in the profile their tests run in (`test`), as `build` does.
[no-exit-message]
build-portable:
    #!/usr/bin/env bash
    set -euo pipefail
    args=()
    for crate in {{portable_crates}}; do args+=(--package "$crate"); done
    exec just _run build-portable "{{portable_crates}}" cargo \
        cargo build -q --message-format=short --profile test "${args[@]}" --all-targets

# Test them (the Windows and macOS CI jobs; Linux runs the whole workspace).
[no-exit-message]
test-portable:
    @just test-pkg {{portable_crates}}
    @GATE_FEATURES=delete just test-pkg {{portable_crates}}

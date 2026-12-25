#!/usr/bin/env bash
# The default build keeps all history: without the `purge` feature, the purge
# API is in it and refuses (owner's ruling 2026-12-12: a history-destroying
# operation is visible in every build, and where it is not enabled it says
# so). angzarr-embedded's `Purge` re-export and `Kernel::purge`, and
# angzarr-embedded-host's `App::purge` and `App::purge_in`, each answer
# `StoreError::PurgeNotEnabled` and remove nothing; the code that removes
# history is not compiled in.
#
# The crates' own tests dev-depend on themselves with `purge` (so the purge
# code is tested and mutated), which means no unit test or doc test of either
# crate ever sees the plain build. This builds a probe crate that depends on
# them and on angzarr-store-sqlite with their DEFAULT features and no
# dev-dependencies, which is how a downstream application sees them, and runs
# it (scripts/plain-purge-probe.rs.txt): on a store holding history, each surface
# is called at a stream's head, and must answer the refusal and leave the
# stream's events and snapshot as they were; and a policy's delete is logged,
# and neither made nor dead-lettered. A probe that does not build is a
# failure too: the API is not visible, or the setup is broken.
#
# PLAIN_PURGE_FEATURES=purge builds the probe WITH purge: the self-test's way
# to prove this check refuses a build that removes history.
#
# Usage: plain-purge-check.sh
# Silent on a pass; on a failure the first line is the summary, then the
# compiler's or the probe's words; exit 1.
set -euo pipefail
root=$(cd "$(dirname "$0")/.." && pwd)
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
export CARGO_TARGET_DIR=${PLAIN_PURGE_TARGET:-$root/target/plain-purge}
mkdir -p "$work/src"

features=${PLAIN_PURGE_FEATURES:-}
cat > "$work/Cargo.toml" <<EOF
[package]
name = "plain-purge-probe"
version = "0.0.0"
edition = "2021"
publish = false

[workspace]

[dependencies]
angzarr-embedded = { path = "$root/crates/angzarr-embedded" }
angzarr-embedded-host = { path = "$root/crates/angzarr-embedded-host" }
angzarr-store-sqlite = { path = "$root/crates/angzarr-store-sqlite" }
# The probe's runtime: SQLite's driver runs on tokio, as the host's does.
tokio = { version = "1", features = ["macros", "rt", "time"] }
# What the build says of a delete it does not make.
tracing = "0.1"

[features]
purge = ["angzarr-embedded/purge", "angzarr-embedded-host/purge", "angzarr-store-sqlite/purge"]
EOF
cp "$root/Cargo.lock" "$work/Cargo.lock"
cp "$root/scripts/plain-purge-probe.rs.txt" "$work/src/main.rs"

flags=()
[ -n "$features" ] && flags=(--features "$features")

rc=0
out=$(cd "$work" && cargo build -q ${flags[@]+"${flags[@]}"} 2>&1) || rc=$?
if [ "$rc" -ne 0 ]; then
    echo "plain purge check: the probe does not build, so the purge API is not in the plain build as it must be, or the setup is broken (exit $rc)"
    echo "$out"
    exit 1
fi

rc=0
out=$("$CARGO_TARGET_DIR/debug/plain-purge-probe" 2>&1) || rc=$?
if [ "$rc" -ne 0 ]; then
    echo "plain purge check: a purge in the plain build did not answer that purge is not enabled, or changed history (exit $rc)"
    echo "$out"
    exit 1
fi

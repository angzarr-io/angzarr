#!/usr/bin/env bash
# The default build is append-only: without the `purge` feature,
# angzarr-embedded has no `Purge` re-export and no `Kernel::purge`, and
# angzarr-embedded-host has no `App::purge` or `App::purge_in` (owner rulings:
# purge is a capability a build opts into, never a runtime switch).
#
# The crates' own tests dev-depend on themselves with `purge` (so the purge
# code is tested and mutated), which means no unit test or doc test of either
# crate ever sees the plain build. This compiles a probe crate that depends on
# both with their DEFAULT features and no dev-dependencies, which is how a
# downstream application sees them. One control probe (the always-present
# surface) must compile, so a broken setup cannot pass as "absent"; each
# purge probe must then FAIL to compile, with the error a missing item gives
# (E0432 an unresolved import, E0599 an unknown associated item).
#
# PLAIN_PURGE_FEATURES=purge builds the probe WITH purge: the self-test's way
# to prove this check refuses a build that has it.
#
# Usage: plain-purge-check.sh
# Silent on a pass; on a failure the first line is the summary, then the
# compiler's words; exit 1.
set -euo pipefail
root=$(cd "$(dirname "$0")/.." && pwd)
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
export CARGO_TARGET_DIR=${PLAIN_PURGE_TARGET:-$root/target/plain-purge}
mkdir -p "$work/src/bin"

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

[features]
purge = ["angzarr-embedded/purge", "angzarr-embedded-host/purge"]
EOF
cp "$root/Cargo.lock" "$work/Cargo.lock"

probe() { printf '%s\n' "$2" > "$work/src/bin/$1.rs"; }
probe control 'use angzarr_embedded::Kernel;
use angzarr_embedded_host::{app::App, stores::Stores};
fn app<R: Stores>() {
    let _ = App::<R>::handle_in;
}
fn main() {
    let _ = Kernel::new;
}'
probe purge_trait 'use angzarr_embedded::Purge;
fn main() {}'
probe kernel_purge 'fn main() {
    let _ = angzarr_embedded::Kernel::purge;
}'
probe app_purge 'use angzarr_embedded_host::{app::App, stores::Stores};
fn app<R: Stores>() {
    let _ = App::<R>::purge;
}
fn main() {}'
probe app_purge_in 'use angzarr_embedded_host::{app::App, stores::Stores};
fn app<R: Stores>() {
    let _ = App::<R>::purge_in;
}
fn main() {}'

check() { # <bin> -> compiler output on stdout, status in $?
    local flags=()
    [ -n "$features" ] && flags=(--features "$features")
    (cd "$work" && cargo check -q --bin "$1" ${flags[@]+"${flags[@]}"} 2>&1)
}

rc=0
out=$(check control) || rc=$?
if [ "$rc" -ne 0 ]; then
    echo "plain purge check: the control probe does not compile, so nothing below can be believed"
    echo "$out"
    exit 1
fi

while read -r bin code what; do
    rc=0
    out=$(check "$bin") || rc=$?
    if [ "$rc" -eq 0 ] || ! grep -q "error\[$code\]" <<< "$out"; then
        echo "plain purge check: $what is present, or its probe fails for another reason (exit $rc, wanted $code)"
        echo "$out"
        exit 1
    fi
done <<'LIST'
purge_trait E0432 angzarr_embedded::Purge
kernel_purge E0599 Kernel::purge
app_purge E0599 App::purge
app_purge_in E0599 App::purge_in
LIST

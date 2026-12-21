#!/usr/bin/env bash
# Self-test of the lint gate's filesystem rule (clippy.toml's
# disallowed-methods, mirroring rust-support's): every file a crate touches
# goes through rust-support's file_system::Fs, and the temporary directory
# is a host's, never read by a crate (CLAUDE.md, Layout; owner's ruling
# 2026-12-20: no exemptions, build scripts and tests included). Without the
# gate, std::fs keeps coming back unnoticed, so this proves `just lint`
# refuses a new call in each kind of target.
#
# A probe crate under target/ (so clippy finds the workspace's clippy.toml
# above its manifest, as it does for crates/*), its own workspace, linted by
# `_lint`'s clippy command: --all-targets, warnings denied. Clean, it must
# pass, so a refusal below is the rule's and not a broken probe; with one
# offending call, in its library, its build script, its integration test or
# its unit test, it must fail, naming that call.
set -euo pipefail
while IFS= read -r v; do unset "$v"; done < <(git rev-parse --local-env-vars)
here=$(cd "$(dirname "$0")" && pwd)
root=$(dirname "$(dirname "$here")")
fail() { echo "FAIL fs-lint.selftest: $*" >&2; exit 1; }

probe=$root/target/fs-lint-probe
rm -rf "$probe"
trap 'rm -rf "$probe"' EXIT
mkdir -p "$probe/src" "$probe/tests/it"
export CARGO_TARGET_DIR=$root/target/fs-lint-probe-target

cat > "$probe/Cargo.toml" <<'EOF'
[package]
name = "fs-lint-probe"
version = "0.0.0"
edition = "2021"
publish = false
build = "build.rs"

[workspace]

[[test]]
name = "it"
path = "tests/it/main.rs"
EOF

# The probe without an offending call: each case below replaces one file.
clean() {
    cat > "$probe/src/lib.rs" <<'EOF'
//! A probe of the lint gate.
pub fn probe() -> usize {
    1
}

#[cfg(test)]
#[path = "lib.test.rs"]
mod tests;
EOF
    cat > "$probe/src/lib.test.rs" <<'EOF'
#[test]
fn probe_is_one() {
    assert_eq!(super::probe(), 1);
}
EOF
    echo 'fn main() {}' > "$probe/build.rs"
    cat > "$probe/tests/it/main.rs" <<'EOF'
#[test]
fn probe_is_one() {
    assert_eq!(fs_lint_probe::probe(), 1);
}
EOF
}

lint() {
    (cd "$probe" && cargo clippy -q --message-format=short --all-targets -- -D warnings 2>&1)
}

# refused <what> <call>: the lint must fail, naming <call>.
refused() {
    local what=$1 call=$2 rc=0 out
    out=$(lint) || rc=$?
    [ "$rc" != 0 ] || fail "$what: \`$call\` passed the lint"
    grep -q "disallowed method \`$call\`" <<< "$out" ||
        fail "$what: the refusal does not name \`$call\`: $out"
}

clean
out=$(lint) || fail "the clean probe was refused: $out"

clean
cat > "$probe/src/lib.rs" <<'EOF'
//! A probe of the lint gate.
pub fn probe() -> usize {
    std::fs::write("probe", b"x").map_or(0, |()| 1)
}
EOF
refused "a library" std::fs::write

clean
cat > "$probe/build.rs" <<'EOF'
fn main() {
    let _ = std::fs::read_to_string("Cargo.toml");
}
EOF
refused "a build script" std::fs::read_to_string

clean
cat > "$probe/tests/it/main.rs" <<'EOF'
#[test]
fn probe_has_a_scratch_directory() {
    assert!(std::env::temp_dir().is_absolute());
}
EOF
refused "an integration test" std::env::temp_dir

clean
cat > "$probe/src/lib.test.rs" <<'EOF'
#[test]
fn probe_makes_a_file() {
    assert!(std::fs::File::create("probe").is_ok());
}
EOF
refused "a unit test" std::fs::File::create

echo "ok   fs-lint.selftest"

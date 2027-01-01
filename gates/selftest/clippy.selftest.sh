#!/usr/bin/env bash
# Self-test of scripts/clippy.sh, over a workspace made for it and held to this
# repository's clippy.toml: an `unwrap` and an `expect` in a library or a program
# fail it, by their place, in a new crate, in a macro's body and by their path
# too; those of tests, the contract suites, build scripts, constants and test-only
# crates do not; any other warning still does; and every clippy run of `just lint`
# is one of these.
set -euo pipefail
while IFS= read -r v; do unset "$v"; done < <(git rev-parse --local-env-vars)
here=$(cd "$(dirname "$0")" && pwd)
root=$(dirname "$(dirname "$here")")
ws=$(mktemp -d)
trap 'rm -rf "$ws"' EXIT
fail() { echo "FAIL clippy.selftest: $*" >&2; exit 1; }

lint() { (cd "$ws" && CARGO_TARGET_DIR="$ws/target" VERBOSE='' "$root/scripts/clippy.sh" --workspace --all-targets --features angzarr-ports/contract 2>&1); }
passes() { local out; out=$(lint) || fail "$1 was refused: $out"; [ -z "$out" ] || fail "a pass must be silent: $out"; }
refuses() {
    local out rc=0
    out=$(lint) || rc=$?
    [ "$rc" != 0 ] || fail "$1 passed"
    grep -qE "$2" <<< "$out" || fail "the refusal of $1 does not name it: $out"
}
# The crate $1 under crates/, described as $2, with $3 after its manifest.
crate() {
    mkdir -p "$ws/crates/$1/src"
    printf '[package]\nname = "%s"\nversion = "0.0.0"\nedition = "2024"\ndescription = "%s"\n%s\n' \
        "$1" "$2" "${3:-}" > "$ws/crates/$1/Cargo.toml"
    echo 'pub fn stops(given: Option<u8>) -> u8 { given.unwrap() }' > "$ws/crates/$1/src/lib.rs"
}

cp "$root/clippy.toml" "$root/rust-toolchain.toml" "$ws"
printf '[workspace]\nresolver = "2"\nmembers = ["crates/*"]\n' > "$ws/Cargo.toml"
crate fixture 'Test-only: a fixture.'
crate angzarr-ports 'The ports.' $'[features]\ncontract = []'
ports=$ws/crates/angzarr-ports/src
crate real 'A library.' $'[dev-dependencies]\nfixture = { path = "../fixture" }'
real=$ws/crates/real
cat > "$real/src/lib.rs" <<'RS'
pub const ONE: std::num::NonZeroU8 = std::num::NonZeroU8::new(1).unwrap();
#[cfg(test)]
fn beside(given: Option<u8>) -> u8 { given.unwrap() }
#[test]
fn t() { beside(Some(1)); }
RS
cat > "$ports/lib.rs" <<'RS'
#[cfg(feature = "contract")]
pub mod contract;
#[cfg(feature = "contract")]
pub mod rows_contract;
#[cfg(all(test, feature = "contract"))]
#[path = "lib.test.rs"]
mod tests;
RS
mkdir "$ports/contract"
echo 'pub mod saves; pub fn holds(given: Option<u8>) { given.expect("it holds"); }' > "$ports/contract.rs"
echo 'pub fn holds(given: Option<u8>) { given.map(Some).map(Option::unwrap).unwrap(); }' \
    | tee "$ports/contract/saves.rs" > "$ports/rows_contract.rs"
echo 'fn helper(given: Option<u8>) -> u8 { given.unwrap() } #[test] fn t() { helper(Some(1)); }' > "$ports/lib.test.rs"
mkdir "$real/tests"
echo 'fn helper(given: Option<u8>) -> u8 { given.expect("there") } #[test] fn t() { helper(Some(1)); }' > "$real/tests/it.rs"
echo 'fn main() { std::env::var("OUT_DIR").unwrap(); }' > "$real/build.rs"
passes "tests, a contract suite, a build script, a constant and a test-only crate"

cp "$real/src/lib.rs" "$ws/kept"
echo 'pub fn stops(given: Option<u8>) -> u8 { given.unwrap() }' >> "$real/src/lib.rs"
refuses "an unwrap in a library" '^crates/real/src/lib\.rs:[0-9]+:[0-9]+: error: used `unwrap\(\)`'
for named in contract.rs rows_contract.rs contract/saves.rs; do
    cp "$ws/kept" "$real/src/lib.rs"
    mkdir -p "$real/src/contract"
    printf '#[path = "%s"]\npub mod named;\n' "$named" >> "$real/src/lib.rs"
    echo 'pub fn stops(given: Option<u8>) -> u8 { given.unwrap() }' > "$real/src/$named"
    refuses "production code in $named" "^crates/real/src/${named//./\\.}:1:[0-9]+: error: used"
    rm "$real/src/$named"
done
cp "$ws/kept" "$real/src/lib.rs"
cat >> "$real/src/lib.rs" <<'RS'
/// Never `Option::unwrap`.
#[macro_export]
macro_rules! first {
    ($given:expr) => {
        $given.expect("a first")
    };
}
RS
refuses "an expect in a macro's body" '^crates/real/src/lib\.rs:[0-9]+: error: used `expect`'
sed -i 's/\$given\.expect.*/$given/' "$real/src/lib.rs"
echo 'pub fn some(given: Vec<Option<u8>>) -> Vec<u8> { given.into_iter().map(Option::unwrap_or_default).collect() }' >> "$real/src/lib.rs"
passes "a macro and a path that stop nothing"
echo 'pub fn all(given: Vec<Option<u8>>) -> Vec<u8> { given.into_iter().map(Option::unwrap).collect() }' >> "$real/src/lib.rs"
refuses "an unwrap by its path" '^crates/real/src/lib\.rs:[0-9]+: error: used `unwrap`'
cp "$ws/kept" "$real/src/lib.rs"
echo 'fn main() { std::env::args().next().expect("a name"); }' > "$real/src/main.rs"
refuses "an expect in a program" '^crates/real/src/main\.rs:1:[0-9]+: error: used `expect\(\)`'
echo 'fn main() { "x".parse::<u8>().unwrap_err(); }' > "$real/src/main.rs"
refuses "an unwrap_err" 'used `unwrap_err\(\)`'
echo 'fn main() { let unused = 1; }' > "$real/src/main.rs"
refuses "another warning" 'unused variable'
rm "$real/src/main.rs"

crate fresh 'A new library.'
refuses "a new crate" '^crates/fresh/src/lib\.rs:1:'
crate fresh 'A new library.' $'[dependencies]\nfixture = { path = "../fixture" }'
refuses "a production crate on a test-only one" 'fresh depends on fixture'
rm -r "$ws/crates/fresh"
passes "the workspace as it was"

bare=$(grep -nE '^[^#]*cargo clippy' "$root/justfile" "$root/scripts/plain-lint.sh" || true)
[ -z "$bare" ] || fail "a clippy run that is not scripts/clippy.sh: $bare"
echo "ok   clippy.selftest"

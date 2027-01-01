//! End to end on angzarr-embedded and angzarr-router, at the family's pins,
//! as an application outside this repository builds them: the fixture apps
//! under `tests/local` are workspaces of their own, each generated from
//! protos by its `build.rs` and built by cargo here. The apps run against
//! this tree on every push (buy-in, kinds, surface) are workspace members
//! instead, `crates/angzarr-build-*-app`, tested as any crate is; here only
//! their components are held to the scaffold of the day.
//!
//! - `shapes-app`: the shapes fixtures, three packages each referencing
//!   another's types (one of types alone), angzarr's UUID and id newtypes,
//!   Duration, oneofs, nested types and anchors: wire types and
//!   domain layers, whose tests (property tests) convert each domain type to
//!   its wire type, through prost's bytes, and back.
//! - `json-app`: the json fixture's wire types and their generated proto3
//!   JSON, held to golden files, round-tripped (property tests) and
//!   cross-checked with prost-reflect's canonical mapping.
//! - `anchors-app`: the shapes fixtures' aggregates, in a crate whose
//!   components are in two packages, each package's layer at its own
//!   path: the generated adapters, `Components` and the scaffold of the day
//!   type-checked; the orders, declaring their state, snapshot as its wire
//!   type and resume from it, and the catalog, declaring none, takes none.
//! - `blackjack-app`: the blackjack example's protos (the spec's): the
//!   generated layer and the scaffold of the day, `todo!()` bodies and all,
//!   type-checked. `bare-app` is the same for an aggregate with no events. Nothing
//!   of either is run, and the scaffold is written there by the test, not
//!   committed.
//! - The blackjack example generated whole, as an application outside this
//!   repository is: `angzarr scaffold app` writes its manifest (angzarr-embedded
//!   at `ANGZARR_EMBEDDED_REV`, angzarr-build at `ANGZARR_BUILD_REV`), build.rs,
//!   main.rs, driver and components into a directory outside the tree, its
//!   protos vendored beside them, and its binary,
//!   main.rs included, is built, started and stopped. No command is sent to it: its
//!   components are `todo!()` bodies.
//!
//! They build the embedded runtime and its dependencies, fetched from the
//! network on a cold cache, so they are `#[ignore]`d from a plain `cargo
//! test` (and from the mutation runs, which would repeat them for every
//! mutant): `just test-ignored` runs them, weekly in CI.
//! The apps share one target directory.

use std::path::{Path, PathBuf};
use std::process::{Command, Output};

use angzarr_build::{
    ANGZARR_BUILD_REV, ANGZARR_EMBEDDED_REV, AppSeed, Existing, Includes, Protoc, RetrySeed,
    Scaffolded, app_scaffold_into, scaffold_into,
};

use test_dir::TestDir;

use crate::starts::starts_and_stops;

/// The real filesystem the tests' paths are on, a relative one resolved
/// against the crate's directory (Cargo's working directory for a test).
fn real_fs() -> file_system::Os {
    file_system::Os::new(os::host(), Path::new(env!("CARGO_MANIFEST_DIR"))).unwrap()
}

const BUYIN: &[&str] = &[
    "buyin/v1/wallet.proto",
    "buyin/v1/buy_in.proto",
    "buyin/v1/policies.proto",
];
const BUYIN_COMPONENTS: &[&str] = &[
    "default_buy_in.rs",
    "default_buy_in_wallet_policy.rs",
    "default_table.rs",
    "default_table_buy_in_policy.rs",
    "default_wallet.rs",
    "default_wallet_buy_in_policy.rs",
    "default_wallet_table_policy.rs",
];
const KINDS: &[&str] = &["kinds/v1/kinds.proto"];
const KINDS_COMPONENTS: &[&str] = &[
    "default_audit.rs",
    "default_ledger.rs",
    "default_ledger_audit_policy.rs",
    "default_ledger_view.rs",
    "default_tally.rs",
];
/// The blackjack example, in the order its `build.rs` names them.
const BLACKJACK: &[&str] = &[
    "io/angzarr/examples/v1/cards.proto",
    "io/angzarr/examples/v1/wallet.proto",
    "io/angzarr/examples/v1/buy_in.proto",
    "io/angzarr/examples/v1/table.proto",
    "io/angzarr/examples/v1/player.proto",
    "io/angzarr/examples/v1/policies.proto",
    "io/angzarr/examples/v1/ledger.proto",
];
/// The implementations its `src/lib.rs` declares: the scaffold of the
/// example writes exactly these.
const BLACKJACK_COMPONENTS: &[&str] = &[
    "default_buy_in_aggregate.rs",
    "default_buy_in_table_policy.rs",
    "default_buy_in_wallet_policy.rs",
    "default_player_aggregate.rs",
    "default_player_table_policy.rs",
    "default_table_aggregate.rs",
    "default_table_buy_in_policy.rs",
    "default_table_ledger_projector.rs",
    "default_table_player_policy.rs",
    "default_table_wallet_policy.rs",
    "default_wallet_aggregate.rs",
    "default_wallet_buy_in_policy.rs",
    "default_wallet_ledger_projector.rs",
];

/// The workspace member `name`, a fixture app whose tests run as any
/// crate's.
fn member(name: &str) -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("..").join(name)
}

fn app(name: &str) -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("tests/local")
        .join(name)
}

fn fixtures() -> String {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../angzarr-codegen/tests/fixtures")
        .display()
        .to_string()
}

/// The spec's protos, which hold the blackjack example's.
fn spec() -> String {
    angzarr_project::proto_dir().display().to_string()
}

/// `cargo <args>` on `app`'s manifest, in the one target directory the
/// fixture apps share (so the embedded runtime is built once).
fn cargo(app: &Path, args: &[&str]) -> Output {
    let target = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../target/local-apps");
    Command::new(env!("CARGO"))
        .args(args)
        .arg("--manifest-path")
        .arg(app.join("Cargo.toml"))
        .env("CARGO_TARGET_DIR", target)
        // The fixture apps are workspaces of their own: the one pin of the
        // spec is this workspace's, handed to their build scripts.
        .env("ANGZARR_SPEC_PROTO", angzarr_project::proto_dir())
        .output()
        .expect("cargo runs")
}

/// `app`'s components are the scaffold of today's protos: completing a
/// copy of them adds nothing. (So the app is the scaffold's shape, not a
/// hand-made one.)
fn assert_complete_scaffold(
    app: &Path,
    protos: &[&str],
    components: &[&str],
    includes: &Includes<'_>,
) {
    let src = TestDir::new(concat!(env!("CARGO_PKG_NAME"), "-local-test"));
    for file in components {
        crate::disk::copy(app.join("src").join(file), src.join(file)).unwrap();
    }
    let scratch = TestDir::new(concat!(env!("CARGO_PKG_NAME"), "-local-scratch"));
    let protoc = Protoc {
        includes: *includes,
        scratch: &scratch,
        program: Path::new("protoc"),
    };
    let mut done = scaffold_into(&real_fs(), &src, protos, &protoc, Existing::Complete).unwrap();
    done.sort_by_key(|d| format!("{d:?}"));
    // Each is kept as it is, lacking nothing: every method is required
    // (decision 14.76), a declared state's snapshots too (decision 14.170).
    let kept: Vec<(PathBuf, Vec<String>)> = done
        .into_iter()
        .filter_map(|d| match d {
            Scaffolded::Kept { path, notes } => Some((path, notes.lacks)),
            _ => None,
        })
        .collect();
    let expected: Vec<(PathBuf, Vec<String>)> = components
        .iter()
        .map(|file| (src.join(file), Vec::new()))
        .collect();
    assert_eq!(kept, expected);
}

#[test]
fn test_the_apps_components_are_the_complete_scaffold() {
    assert_complete_scaffold(
        &member("angzarr-build-buyin-app"),
        BUYIN,
        BUYIN_COMPONENTS,
        &Includes::embedded(&[&fixtures()]),
    );
    assert_complete_scaffold(
        &member("angzarr-build-kinds-app"),
        KINDS,
        KINDS_COMPONENTS,
        &Includes::embedded(&[&fixtures()]),
    );
}

/// `tests/local/shapes-app`: every domain type of the shapes fixtures
/// round-trips through its wire type, and what the aggregate cannot hold is
/// refused, naming the field.
#[test]
#[ignore = "builds angzarr-embedded and its dependencies: slow; `just test-ignored`"]
fn test_the_shapes_apps_domain_types_round_trip_through_the_wire() {
    let out = cargo(&app("shapes-app"), &["test", "--quiet"]);
    assert!(
        out.status.success(),
        "the shapes app's tests pass:\n{}\n{}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
}

/// `tests/local/json-app`: the generated JSON is its golden files, reads
/// back what it writes, and agrees with prost-reflect's canonical mapping
/// both ways.
#[test]
#[ignore = "builds angzarr-proto, prost-reflect and proptest: slow; `just test-ignored`"]
fn test_the_json_apps_json_is_golden_round_trips_and_agrees_with_prost_reflect() {
    let out = cargo(&app("json-app"), &["test", "--quiet"]);
    assert!(
        out.status.success(),
        "the json app's tests pass:\n{}\n{}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
}

/// `app`'s components, the scaffold of today's protos written fresh into
/// its `src` (never committed: its `.gitignore`), type-check against
/// angzarr-embedded and angzarr-router with the layer its `build.rs`
/// generates. The scaffold's bodies are not written, so nothing runs.
fn assert_scaffold_type_checks(
    app: &Path,
    protos: &[&str],
    components: &[&str],
    includes: &Includes<'_>,
) {
    write_scaffold(app, protos, components, includes);
    assert_type_checks(app);
}

/// The scaffold of today's protos, written fresh into `app`'s `src`: the modules
/// the app declares.
fn write_scaffold(app: &Path, protos: &[&str], components: &[&str], includes: &Includes<'_>) {
    let src = app.join("src");
    for path in crate::disk::entries(&src).unwrap() {
        let scaffolded = path.file_name().and_then(|name| name.to_str());
        if scaffolded.is_some_and(|name| name.starts_with("default_")) {
            crate::disk::remove_file(path).unwrap();
        }
    }
    let scratch = TestDir::new(concat!(env!("CARGO_PKG_NAME"), "-local-scratch"));
    let written = scaffold_into(
        &real_fs(),
        &src,
        protos,
        &Protoc {
            includes: *includes,
            scratch: &scratch,
            program: Path::new("protoc"),
        },
        Existing::Complete,
    )
    .unwrap();
    assert_eq!(
        created(&written),
        components,
        "the scaffold writes the modules the app declares: {written:?}"
    );
}

/// The names of the files a scaffold created, sorted.
fn created(written: &[Scaffolded]) -> Vec<String> {
    let mut files: Vec<String> = written
        .iter()
        .filter_map(|d| match d {
            Scaffolded::Created(path) => path.file_name().map(|n| n.to_string_lossy().to_string()),
            _ => None,
        })
        .collect();
    files.sort();
    files
}

/// `app`'s library type-checks.
fn assert_type_checks(app: &Path) {
    let out = cargo(app, &["check", "--quiet", "--lib"]);
    assert!(
        out.status.success(),
        "{} type-checks:\n{}",
        app.display(),
        String::from_utf8_lossy(&out.stderr)
    );
}

/// The blackjack example's protos, the spec's own: the generated layer
/// (wire types, domain layer, adapters, `Components`) and the scaffold of
/// the day.
#[test]
#[ignore = "builds angzarr-embedded and its dependencies: slow; `just test-ignored`"]
fn test_the_blackjack_examples_generated_layer_and_scaffold_type_check() {
    assert_scaffold_type_checks(
        &app("blackjack-app"),
        BLACKJACK,
        BLACKJACK_COMPONENTS,
        &Includes::vendored(&[], &spec()),
    );
}

/// The blackjack example as `angzarr scaffold app` writes it for an
/// application of its own in `root`: its protos vendored in `proto`, then its manifest,
/// build.rs and main.rs, with a host config and a driver where `retry` has it need one,
/// every component served in process from the store in
/// memory, and its components, in the one call the command makes.
fn write_generated_app(root: &Path, protos: &[&str], retry: RetrySeed) -> Vec<Scaffolded> {
    let spec = spec();
    for proto in protos {
        let vendored = root.join("proto").join(proto);
        crate::disk::create_dir_all(vendored.parent().unwrap()).unwrap();
        crate::disk::copy(Path::new(&spec).join(proto), vendored).unwrap();
    }
    let seed = AppSeed {
        name: "blackjack".to_string(),
        includes: vec!["proto".to_string()],
        languages: Vec::new(),
        expose: Vec::new(),
        retry,
        in_memory: true,
        angzarr_build: None,
        domain: None,
    };
    let includes = Includes::vendored(&[], &spec);
    let scratch = TestDir::new(concat!(env!("CARGO_PKG_NAME"), "-local-scratch"));
    let protoc = Protoc {
        includes,
        scratch: &scratch,
        program: Path::new("protoc"),
    };
    let written = app_scaffold_into(&real_fs(), root, protos, &protoc, &seed).unwrap();
    let mut components: Vec<String> = created(&written);
    components.retain(|file| file.starts_with("default_"));
    assert_eq!(components, BLACKJACK_COMPONENTS, "{written:?}");
    written
}

/// A generated application builds at the pins the generator writes into its
/// manifest, main.rs included: what is generated once and the user's
/// (main.rs calls `angzarr_app` at `ANGZARR_EMBEDDED_REV`) and
/// what its build.rs generates every build (angzarr-build at
/// `ANGZARR_BUILD_REV`) agree with the runtime they pin. The goldens hold
/// main.rs's text; only this compiles it. Both forms are built, with a host config and
/// without one, and each starts, says that it runs, and ends well at a SIGTERM.
#[test]
#[ignore = "builds angzarr-app and angzarr-build at the pins: slow; `just test-ignored`"]
fn test_the_blackjack_example_generated_as_an_app_builds_its_main_at_the_pins() {
    builds_at_the_pins(configured());
    builds_at_the_pins(RetrySeed::default());
}

fn builds_at_the_pins(retry: RetrySeed) {
    let root = TestDir::new(concat!(env!("CARGO_PKG_NAME"), "-local-generated-app"));
    write_generated_app(&root, BLACKJACK, retry);
    let manifest = crate::disk::read_to_string(root.join("Cargo.toml")).unwrap();
    for rev in [ANGZARR_EMBEDDED_REV, ANGZARR_BUILD_REV] {
        assert!(manifest.contains(&format!("rev = \"{rev}\"")), "{manifest}");
    }
    let out = cargo(&root, &["build", "--quiet", "--bin", "blackjack"]);
    assert!(
        out.status.success(),
        "the generated blackjack app builds:\n{}",
        String::from_utf8_lossy(&out.stderr)
    );
    starts_and_stops(&root, "blackjack");
}

/// The same with every crate of this repository taken from this tree: what the
/// generator writes today and what the runtime is today agree, whatever the pins
/// name. A generator's change that the pins do not hold yet is seen here first. Both
/// forms are built, with a host config and without one, each with a second program and
/// a test of its author's, which use its types and its components, and started.
#[test]
#[ignore = "builds angzarr-app and angzarr-build: slow; `just test-ignored`"]
fn test_the_blackjack_example_generated_as_an_app_builds_its_main_on_this_tree() {
    builds_on_this_tree(configured());
    builds_on_this_tree(RetrySeed::default());
}

fn builds_on_this_tree(retry: RetrySeed) {
    let root = TestDir::new(concat!(env!("CARGO_PKG_NAME"), "-local-generated-app"));
    write_generated_app(&root, BLACKJACK, retry);
    let second = "use blackjack::Components;\nuse blackjack::domain::*;\n\n\
                  fn main() {\n    println!(\"{}\", std::any::type_name::<Components>());\n}\n";
    for path in ["src/bin/second.rs", "tests/whole.rs"] {
        let path = root.join(path);
        crate::disk::create_dir_all(path.parent().unwrap()).unwrap();
        crate::disk::write(path, second).unwrap();
    }
    assert_builds_on_this_tree(&root);
}

/// Why: a crate that `cargo init --lib` made keeps its manifest and its library, which
/// have nothing of what the new main needs. The lines that the run names for the two are
/// all that the author has to add: with them and nothing else the application builds.
#[test]
#[ignore = "builds angzarr-app and angzarr-build: slow; `just test-ignored`"]
fn test_a_new_library_builds_as_an_app_with_the_lines_that_it_is_told() {
    let root = TestDir::new(concat!(env!("CARGO_PKG_NAME"), "-local-library-app"));
    let made = Command::new(env!("CARGO"))
        .args(["init", "--quiet", "--lib", "--vcs", "none"])
        .args(["--name", "blackjack"])
        .arg(&*root)
        .status();
    assert!(made.expect("cargo runs").success());
    let written = write_generated_app(&root, BLACKJACK, RetrySeed::default());
    let lacks = |name: &str| -> Vec<String> {
        let kept = written.iter().find_map(|done| match done {
            Scaffolded::Kept { path, notes } if path.ends_with(name) => Some(notes),
            _ => None,
        });
        kept.unwrap_or_else(|| panic!("{name}: {written:?}"))
            .lacks
            .clone()
    };
    let mut manifest = crate::disk::read_to_string(root.join("Cargo.toml")).unwrap();
    let mut table = String::new();
    for line in lacks("Cargo.toml") {
        if line.starts_with('[') {
            table = format!("{line}\n");
            if !manifest.contains(&table) {
                manifest += &format!("\n{table}");
            }
        } else {
            manifest = manifest.replace(&table, &format!("{table}{line}\n"));
        }
    }
    crate::disk::write(root.join("Cargo.toml"), &manifest).unwrap();
    let library = crate::disk::read_to_string(root.join("src/lib.rs")).unwrap();
    let library = format!("{}\n{library}", lacks("src/lib.rs").join("\n"));
    crate::disk::write(root.join("src/lib.rs"), library).unwrap();
    assert_builds_on_this_tree(&root);
}

/// The generated application at `root` builds, its programs and its tests, with every
/// crate of this repository taken from this tree, and its own program starts and stops.
fn assert_builds_on_this_tree(root: &Path) {
    let crates = Path::new(env!("CARGO_MANIFEST_DIR")).join("..");
    let patches: Vec<String> = ["angzarr-build", "angzarr-embedded", "angzarr-embedded-host"]
        .into_iter()
        .chain(["angzarr-proto", "angzarr-router", "angzarr-app"])
        .map(|name| {
            let path = crates.join(name).display().to_string();
            format!("patch.\"https://github.com/angzarr-io/angzarr\".{name}.path={path:?}")
        })
        .collect();
    let mut args = vec!["build", "--quiet", "--bins", "--tests"];
    for patch in &patches {
        args.extend(["--config", patch]);
    }
    let out = cargo(root, &args);
    assert!(
        out.status.success(),
        "the generated blackjack app builds:\n{}",
        String::from_utf8_lossy(&out.stderr)
    );
    starts_and_stops(root, "blackjack");
}

/// A retry setting, which an application needs a host config to say.
fn configured() -> RetrySeed {
    RetrySeed {
        max_retries: Some(3),
        max_race_runs: None,
    }
}

/// An aggregate with no events: its decisions return nothing (or a refusal),
/// and the adapter still builds each decision's `Emit` of no events.
#[test]
#[ignore = "builds angzarr-embedded and its dependencies: slow; `just test-ignored`"]
fn test_an_aggregate_with_no_events_generated_layer_and_scaffold_type_check() {
    assert_scaffold_type_checks(
        &app("bare-app"),
        &["bare/v1/bare.proto"],
        &["default_bare.rs"],
        &Includes::vendored(&[&fixtures()], &spec()),
    );
}

/// The shapes fixtures' protos: one package of types alone, and two whose
/// components are aggregates, one of them keeping a state.
const SHAPES: &[&str] = &[
    "shapes/common/v1/common.proto",
    "shapes/catalog/v1/catalog.proto",
    "shapes/order/v1/order.proto",
];

/// `tests/local/anchors-app`: aggregates in a crate whose components are
/// in two packages, each package's domain layer at its own path. The
/// generated adapters and `Components` over the scaffold of the day
/// type-check; then the orders' aggregate snapshots as its declared
/// state's wire type and resumes from it, the catalog's, declaring none,
/// takes none, and `Components` lists each with the state it declares (the
/// app's tests).
#[test]
#[ignore = "builds angzarr-embedded and its dependencies: slow; `just test-ignored`"]
fn test_state_anchors_of_two_packages_type_check_and_snapshot() {
    let app = app("anchors-app");
    write_scaffold(
        &app,
        SHAPES,
        &["default_catalog.rs", "default_order.rs"],
        &Includes::embedded(&[&fixtures()]),
    );
    assert_type_checks(&app);
    let out = cargo(&app, &["test", "--quiet"]);
    assert!(
        out.status.success(),
        "the anchors app's tests pass:\n{}\n{}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
}

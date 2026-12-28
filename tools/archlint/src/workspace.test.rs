use std::path::{Path, PathBuf};
use std::sync::Arc;

use file_system::{Fs, Perms, Rooted};

use super::*;

/// `text` at `path` on `fs`, its directories made first.
fn write(fs: &Rooted, path: &Path, text: &str) {
    let dir = path.parent().expect("a file in a directory");
    fs.create_dir_all(dir, os::Mode::DIR).unwrap();
    fs.write_atomic(path, text.as_bytes(), Perms::Exact(os::Mode::FILE))
        .unwrap();
}

fn target(name: &str, kind: &str, src: &str) -> Target {
    Target {
        name: name.into(),
        kind: vec![kind.into()],
        src_path: src.into(),
    }
}

fn dep(name: &str, rename: Option<&str>, kind: Option<&str>) -> Dependency {
    Dependency {
        name: name.into(),
        rename: rename.map(String::from),
        kind: kind.map(String::from),
    }
}

#[test]
fn lib_name_comes_from_the_library_target() {
    let p = Package {
        name: "my-crate".into(),
        manifest_path: "/ws/Cargo.toml".into(),
        targets: vec![
            target("tool", "bin", "src/main.rs"),
            target("my_lib", "cdylib", "src/lib.rs"),
        ],
        dependencies: vec![],
    };
    assert_eq!(p.lib_name(), "my_lib");
    let bin_only = Package {
        targets: vec![target("tool", "bin", "src/main.rs")],
        ..p
    };
    assert_eq!(bin_only.lib_name(), "my_crate");
}

#[test]
fn non_library_targets_get_kind_tagged_roots_and_scopes() {
    assert_eq!(target("x", "lib", "").root_module("app"), "app");
    assert_eq!(
        target("saga", "test", "").root_module("app"),
        "app::test#saga"
    );
    assert_eq!(
        target("build-script-build", "custom-build", "").root_module("app"),
        "app::build#build-script-build"
    );
    assert_eq!(
        Target {
            name: "t".into(),
            kind: vec![],
            src_path: "".into()
        }
        .root_module("app"),
        "app::target#t"
    );
    assert_eq!(target("x", "lib", "").scope(), Scope::Lib);
    assert_eq!(target("x", "bin", "").scope(), Scope::Lib);
    assert_eq!(target("x", "custom-build", "").scope(), Scope::Lib);
    for kind in ["test", "bench", "example"] {
        assert_eq!(target("x", kind, "").scope(), Scope::Test, "{kind}");
    }
}

#[test]
fn dependency_code_name_and_scope() {
    assert_eq!(
        dep("angzarr-router", None, None).code_name(),
        "angzarr_router"
    );
    assert_eq!(
        dep("angzarr-router", Some("core-x"), None).code_name(),
        "core_x"
    );
    assert_eq!(dep("a", None, Some("dev")).scope(), Scope::Test);
    assert_eq!(dep("a", None, Some("build")).scope(), Scope::Lib);
    assert_eq!(dep("a", None, None).scope(), Scope::Lib);
}

#[test]
fn build_model_scans_targets_and_manifest_edges() {
    let fs = Rooted::temp().unwrap();
    let dir = PathBuf::from("/ws");
    write(&fs, &dir.join("core/src/lib.rs"), "pub mod error;");
    write(&fs, &dir.join("core/src/error.rs"), "");
    write(
        &fs,
        &dir.join("ffi/src/lib.rs"),
        "use core_crate::error::E;",
    );
    write(
        &fs,
        &dir.join("ffi/tests/abi.rs"),
        "use ffi::X; use helper::Y;",
    );
    let meta = Metadata {
        workspace_root: dir.clone(),
        packages: vec![
            Package {
                name: "core-crate".into(),
                manifest_path: dir.join("core/Cargo.toml"),
                targets: vec![
                    target(
                        "core_crate",
                        "lib",
                        dir.join("core/src/lib.rs").to_str().unwrap(),
                    ),
                    target(
                        "core_crate",
                        "rlib",
                        dir.join("core/src/lib.rs").to_str().unwrap(),
                    ),
                ],
                dependencies: vec![],
            },
            Package {
                name: "ffi".into(),
                manifest_path: dir.join("ffi/Cargo.toml"),
                targets: vec![
                    target("ffi", "lib", dir.join("ffi/src/lib.rs").to_str().unwrap()),
                    target(
                        "abi",
                        "test",
                        dir.join("ffi/tests/abi.rs").to_str().unwrap(),
                    ),
                ],
                dependencies: vec![
                    dep("core-crate", None, None),
                    dep("helper", None, Some("dev")),
                    dep("gen", None, Some("build")),
                ],
            },
        ],
    };
    let (m, warnings) = build_model(Arc::new(fs), &meta, &[]).unwrap();
    assert!(warnings.is_empty(), "{warnings:?}");
    let e: Vec<(String, String, Scope)> = m
        .edges
        .iter()
        .map(|e| (e.from.clone(), e.to.clone(), e.scope))
        .collect();
    for want in [
        ("ffi", "core_crate::error", Scope::Lib),
        ("ffi", "core_crate", Scope::Lib),
        ("ffi", "helper", Scope::Test),
        ("ffi::test#abi", "ffi", Scope::Test),
        ("ffi::test#abi", "helper::Y", Scope::Test),
    ] {
        let want = (want.0.to_string(), want.1.to_string(), want.2);
        assert!(e.contains(&want), "missing {want:?} in {e:?}");
    }
    let via = |to: &str| {
        m.edges
            .iter()
            .find(|e| e.from == "ffi" && e.to == to)
            .unwrap()
            .via
            .clone()
    };
    assert_eq!(via("helper"), "[dev-dependencies] helper");
    assert_eq!(via("core_crate"), "[dependencies] core-crate");
    assert_eq!(via("gen"), "[build-dependencies] gen");
    assert!(m.modules.contains_key("core_crate::error"));
    assert_eq!(m.workspace_crates.len(), 2);
}

#[test]
fn metadata_reports_cargo_failures() {
    let err = metadata(std::path::Path::new("/nonexistent/Cargo.toml")).unwrap_err();
    assert!(err.starts_with("cargo metadata:"), "{err}");
    assert!(
        err.contains("/nonexistent/Cargo.toml"),
        "carries cargo's stderr: {err}"
    );
}

#[test]
fn metadata_reads_the_workspace() {
    let manifest = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("Cargo.toml");
    let meta = metadata(&manifest).unwrap();
    let me = meta
        .packages
        .iter()
        .find(|p| p.name == "archlint")
        .expect("archlint package");
    assert!(me.targets.iter().any(|t| t.kind == ["bin"]));
}

#[test]
fn a_package_outside_the_scope_is_external() {
    let fs = Rooted::temp().unwrap();
    let dir = PathBuf::from("/ws");
    write(&fs, &dir.join("mine/src/lib.rs"), "use other::Thing;");
    write(&fs, &dir.join("other/src/lib.rs"), "pub struct Thing;");
    let package = |name: &str, deps: Vec<Dependency>| Package {
        name: name.into(),
        manifest_path: dir.join(name).join("Cargo.toml"),
        targets: vec![target(
            name,
            "lib",
            dir.join(name).join("src/lib.rs").to_str().unwrap(),
        )],
        dependencies: deps,
    };
    let meta = Metadata {
        workspace_root: dir.clone(),
        packages: vec![
            package("mine", vec![dep("other", None, None)]),
            package("other", vec![]),
        ],
    };
    let (m, _) = build_model(Arc::new(fs), &meta, &["mine".to_string()]).unwrap();
    assert_eq!(
        m.workspace_crates.iter().collect::<Vec<_>>(),
        ["mine"],
        "only the scoped package is a workspace crate"
    );
    assert!(
        !m.modules.keys().any(|k| k.starts_with("other")),
        "the out-of-scope package is not scanned"
    );
}

/// Each way that a manifest may name the crate `{crate}`, `{at}` being where it is:
/// under its own name or another, in every table.
const NAMING_IT: [&str; 7] = [
    "[dependencies]\n{crate} = { {at} }",
    "[dependencies]\nother = { package = \"{crate}\", {at} }",
    "[dependencies]\nother = { package = \"{crate}\", optional = true, {at} }",
    "[dev-dependencies]\nother = { package = \"{crate}\", {at} }",
    "[build-dependencies]\nother = { package = \"{crate}\", {at} }",
    "[target.'cfg(windows)'.dependencies]\nother = { package = \"{crate}\", {at} }",
    "[dependencies]\nother.workspace = true",
];

/// The model of a workspace on the disk, as cargo reads it: the crate
/// `on`, and `core`, whose manifest has `entry` and whose code is `code`.
fn planted(on: &str, entry: &str, code: &str) -> Model {
    const PACKAGE: &str = "version = \"0.1.0\"\nedition = \"2021\"\n";
    let dir = test_dir::TestDir::new("archlint-manifests");
    let fs = file_system::Os::new(os::host(), &dir).unwrap();
    let write = |path: &str, text: &str| {
        let path = dir.join(path);
        let parent = path.parent().expect("a file in a directory");
        fs.create_dir_all(parent, os::Mode::DIR).unwrap();
        fs.write_atomic(&path, text.as_bytes(), Perms::Exact(os::Mode::FILE))
            .unwrap();
    };
    let of = |name: &str| format!("[package]\nname = \"{name}\"\n{PACKAGE}");
    let entry = (entry.replace("{crate}", on)).replace("{at}", &format!("path = \"../{on}\""));
    write(
        "Cargo.toml",
        &format!(
            "[workspace]\nresolver = \"2\"\nmembers = [\"core\", \"{on}\"]\n\
             [workspace.dependencies]\n\
             other = {{ package = \"{on}\", path = \"{on}\" }}\n"
        ),
    );
    write(&format!("{on}/Cargo.toml"), &of(on));
    write(&format!("{on}/src/lib.rs"), "pub const EN_US: &str = \"\";");
    write("core/Cargo.toml", &format!("{}{entry}\n", of("core")));
    write("core/src/lib.rs", code);
    let meta = metadata(&dir.join("Cargo.toml")).unwrap();
    build_model(Arc::new(fs), &meta, &[]).unwrap().0
}

/// That `rules` refuse each manifest of `core`'s that names the crate `on`, and pass
/// one that does not.
fn assert_refused(rules: &str, on: &str) {
    let rules = crate::rules::parse(rules).unwrap();
    let broken = |entry: &str| {
        let model = planted(on, entry, "");
        let found = crate::rules::check(&rules, &model);
        let edges = found
            .iter()
            .map(|v| (v.edge.from.clone(), v.edge.to.clone()));
        edges.collect::<Vec<_>>()
    };
    let edge = [("core".to_string(), on.replace('-', "_"))];
    for entry in NAMING_IT {
        assert_eq!(broken(entry), edge, "{entry}");
    }
    assert_eq!(broken(""), []);
}

/// Why (ruling 493): a crate of angzarr's that depends on the scheduler brings it
/// to every application, whatever the manifest calls it: a check of the name
/// alone is passed by a rename.
#[test]
fn a_manifest_that_names_the_scheduler_is_refused_under_any_name() {
    let rules = include_str!("../../../archlint-scheduler.toml");
    assert_refused(rules, "angzarr-scheduler");
}

/// Why (ruling 532): how a bus carries is its own. A crate of angzarr's that knew the
/// adapter of NATS, or RabbitMQ's, in its tests too, would be written against one bus, and
/// every other would have to be like it.
#[test]
fn a_manifest_that_names_a_brokers_adapter_is_refused_under_any_name() {
    let rules = include_str!("../../../archlint-bus-nats.toml");
    assert_refused(rules, "angzarr-bus-nats");
    assert_refused(rules, "angzarr-bus-rabbitmq");
}

/// Why: a rule names a crate's module by the crate's own name. Code that reaches
/// it by the manifest's other name is the same use of it.
#[test]
fn code_that_uses_a_renamed_crate_is_known_by_the_crates_own_name() {
    let code = "use other::EN_US; pub fn f() { ::other::register(); }";
    let model = planted("angzarr-scheduler", NAMING_IT[1], code);
    let to: Vec<&str> = model.edges.iter().map(|edge| &*edge.to).collect();
    // The item is in the crate's root module, so the edge is to that.
    assert_eq!(to, ["angzarr_scheduler"; 3]);
}

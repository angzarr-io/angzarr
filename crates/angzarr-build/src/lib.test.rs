use coded_diagnostic::{Diagnostic, code};
use file_system::Fs;
use test_dir::TestDir;

use super::{
    AngzarrProtos, BuildError, EN_US, English, Includes, Out, collect_python, error_samples,
    read_set, rerun_directives, with_angzarr, with_siblings,
};

/// The real filesystem the tests' paths are on, a relative one resolved
/// against the crate's directory (Cargo's working directory for a test).
fn real_fs() -> file_system::Os {
    file_system::Os::new(os::host(), std::path::Path::new(env!("CARGO_MANIFEST_DIR"))).unwrap()
}

/// Every crate's catalog a build script shows, in Fluent, the spec's for
/// a refusal under a spec key.
fn fluent() -> presentation::Catalog {
    presentation::Catalog::en_us(&[angzarr_codegen::EN_US, EN_US, angzarr_proto::REASONS_EN_US])
        .expect("the catalogs load")
}

/// `d` as Fluent renders it, strictly: a code with no message, or a
/// message that does not format, fails the test.
fn rendered(catalog: &presentation::Catalog, d: &dyn Diagnostic) -> String {
    catalog.render(d).expect("the catalog renders it")
}

/// A build script's English is Fluent's rendering of the catalogs, for
/// every error it can show: its own, and the generator's refusals (as
/// [`BuildError::Codegen`]), a spec key's the spec's message.
#[test]
fn a_build_scripts_english_is_the_catalogs_for_every_error() {
    let catalog = fluent();
    for error in error_samples() {
        assert_eq!(
            format!("{error:?}"),
            rendered(&catalog, &error),
            "{}",
            error.code()
        );
    }
    for refusal in angzarr_codegen::diagnostic_samples() {
        let shown = English(super::catalog_of(&*refusal), &*refusal).to_string();
        assert_eq!(shown, rendered(&catalog, &*refusal), "{}", refusal.code());
    }
    let keyed = BuildError::Codegen(
        angzarr_codegen::UseError::PolicyNameTaken {
            name: "TablePolicy".to_string(),
            first: "table.v1.TablePolicy".to_string(),
            second: "seat.v1.TablePolicy".to_string(),
        }
        .into(),
    );
    assert_eq!(format!("{keyed:?}"), rendered(&catalog, &keyed));
}

/// Why: a build answers the generator's refusal as the refusal itself
/// (decision 14.157), its code and args and what it relates, never a code
/// of its own around it: the host and the tools answer one key for one
/// condition.
#[test]
fn a_generators_refusal_displays_as_its_own_code_and_args() {
    let refused = BuildError::Codegen(
        angzarr_codegen::AppError::Refused {
            first: angzarr_codegen::AppLint::DuplicateComponent {
                name: "table".to_string(),
            },
            more: vec![angzarr_codegen::AppLint::EmptyLaunch {
                name: "dealer".to_string(),
            }],
        }
        .into(),
    );
    assert_eq!(
        refused.to_string(),
        "ANGZARR_REASON_DUPLICATE_COMPONENT registered=table refused=table"
    );
    let related: Vec<String> = refused.related().iter().map(|d| d.to_string()).collect();
    assert_eq!(related, ["angzarr-codegen-app-empty-launch name=dealer"]);
    let own = BuildError::Codegen(
        angzarr_codegen::UseError::NoWirePath {
            package: "shop.v1".to_string(),
        }
        .into(),
    );
    assert_eq!(
        own.to_string(),
        "angzarr-codegen-no-wire-path package=shop.v1"
    );
    let keyed = BuildError::Codegen(
        angzarr_codegen::UseError::PolicyNameTaken {
            name: "TablePolicy".to_string(),
            first: "table.v1.TablePolicy".to_string(),
            second: "seat.v1.TablePolicy".to_string(),
        }
        .into(),
    );
    assert_eq!(keyed.code(), "ANGZARR_REASON_GENERATED_NAME_TAKEN");
    assert_eq!(
        keyed.to_string(),
        "ANGZARR_REASON_GENERATED_NAME_TAKEN name=TablePolicy first=table.v1.TablePolicy second=seat.v1.TablePolicy"
    );
}

#[test]
fn an_error_displays_as_its_code_and_args() {
    let error = BuildError::ExternPackageListed {
        package: "shop.v1".to_string(),
        proto: "shop/v1/shop.proto".to_string(),
    };
    assert_eq!(
        error.to_string(),
        format!(
            "{} package=shop.v1 proto=shop/v1/shop.proto",
            code!("extern-package-listed")
        )
    );
}

/// Cargo reruns a vendored build when the declared `options.proto`
/// changes; an embedded build names no such file.
#[test]
fn a_vendored_build_reruns_when_the_vendored_options_change() {
    let dir = TestDir::new(concat!(env!("CARGO_PKG_NAME"), "-rerun"));
    let options = dir.join("root/io/angzarr/v1/options.proto");
    std::fs::create_dir_all(options.parent().unwrap()).unwrap();
    std::fs::write(&options, "syntax = \"proto3\";\n").unwrap();
    let root = dir.join("root").display().to_string();
    let out = dir.join("out");
    let vendored = Includes {
        own: &[],
        angzarr: AngzarrProtos::Vendored(&root),
    };
    let (roots, found) = with_angzarr(&real_fs(), &out, &vendored).unwrap();
    let lines = rerun_directives(&real_fs(), &[], &roots, found.as_deref()).unwrap();
    let want = format!("cargo:rerun-if-changed={}", options.display());
    assert!(lines.contains(&want), "{lines:?}");
    let (roots, found) = with_angzarr(&real_fs(), &out, &Includes::embedded(&[])).unwrap();
    let lines = rerun_directives(&real_fs(), &[], &roots, found.as_deref()).unwrap();
    assert!(!lines.contains(&want), "{lines:?}");
}

/// Cargo reads a rerun directive's file itself, so the directive names where
/// the build's filesystem keeps the proto, found under the first root holding
/// it: on a re-rooted filesystem, under its root, never the caller's path.
#[test]
fn a_rerun_directive_names_where_the_filesystem_keeps_the_proto() {
    let rooted = file_system::Rooted::temp().unwrap();
    let proto = std::path::Path::new("/held/shop/v1/shop.proto");
    rooted
        .create_dir_all(proto.parent().unwrap(), os::Mode::DIR)
        .unwrap();
    rooted
        .write_atomic(proto, b"", file_system::Perms::Exact(os::Mode::FILE))
        .unwrap();
    let roots = [
        std::path::PathBuf::from("/empty"),
        std::path::PathBuf::from("/held"),
    ];
    let lines =
        rerun_directives(&rooted, &["shop/v1/shop.proto".to_string()], &roots, None).unwrap();
    let on_disk = rooted.root().join("held/shop/v1/shop.proto");
    assert_eq!(
        lines,
        [format!("cargo:rerun-if-changed={}", on_disk.display())]
    );
}

/// The fixture protos the fixture apps generate from, as their build
/// scripts name the root.
const FIXTURES: &str = "../angzarr-codegen/tests/fixtures";

/// Cargo's directive naming the fixture proto `proto`, where the tests'
/// filesystem keeps it.
fn rerun_on_fixture(proto: &str) -> String {
    let on_disk = real_fs()
        .real_path(&std::path::Path::new(FIXTURES).join(proto))
        .unwrap();
    format!("cargo:rerun-if-changed={}", on_disk.display())
}

/// Why: once a build script names one file to Cargo, Cargo reruns it for
/// the named files alone, and a generation reads more than the protos it is
/// given: every other proto of their directories (kinds-app lists
/// `kinds.proto`; its sibling `one_source.proto` declares a component it
/// generates) and every import (reactors-app lists the ledger's proto, whose
/// generated projector is built from the events of the orders and payments
/// protos it imports). A file read but not named leaves the previous
/// generated layer in `OUT_DIR` after it changes, so every file read is
/// named, once (the vendored options are read and declared both); and
/// nothing the build writes under `OUT_DIR` itself (angzarr's embedded
/// protos), which would rerun it on every build.
#[test]
fn a_build_reruns_when_a_sibling_or_an_import_of_its_protos_changes() {
    let dir = TestDir::new(concat!(env!("CARGO_PKG_NAME"), "-reads"));
    let out = dir.join("out");
    let spec = angzarr_project::proto_dir().display().to_string();
    let fs = real_fs();
    let out = Out {
        fs: &fs,
        dir: &out,
        protoc: std::path::Path::new("protoc"),
    };
    let kinds = Includes::vendored(&[FIXTURES], &spec);
    let (_, sibling) = read_set(&out, &["kinds/v1/kinds.proto"], &kinds).unwrap();
    let ledger = ["reactors/ledger/v1/ledger.proto"];
    let embedded = Includes::embedded(&[FIXTURES]);
    let (_, import) = read_set(&out, &ledger, &embedded).unwrap();
    let unnamed: Vec<&str> = [
        (&sibling, "kinds/v1/kinds.proto"),
        (&sibling, "kinds/v1/one_source.proto"),
        (&import, "reactors/ledger/v1/ledger.proto"),
        (&import, "reactors/orders/v1/orders.proto"),
        (&import, "reactors/payments/v1/payments.proto"),
    ]
    .into_iter()
    .filter(|(lines, read)| !lines.contains(&rerun_on_fixture(read)))
    .map(|(_, read)| read)
    .collect();
    assert!(
        unnamed.is_empty(),
        "unnamed: {unnamed:?}\n{sibling:?}\n{import:?}"
    );
    for lines in [&sibling, &import] {
        for line in lines {
            let times = lines.iter().filter(|l| *l == line).count();
            assert_eq!(times, 1, "{line}: {lines:?}");
        }
    }
    let lines = [sibling, import].concat();
    let written = real_fs().real_path(out.dir).unwrap().display().to_string();
    assert!(
        lines.iter().all(|line| !line.contains(&written)),
        "{lines:?}"
    );
}

/// A scaffold reads `protos` and every other proto of their directories,
/// each once: a listed one is not read twice, a sibling is added, and a
/// file that is not a proto is not.
#[test]
fn with_siblings_adds_each_other_proto_of_the_directory_once() {
    let dir = TestDir::new(concat!(env!("CARGO_PKG_NAME"), "-siblings"));
    let sub = dir.join("shop/v1");
    std::fs::create_dir_all(&sub).unwrap();
    for name in ["shop.proto", "b.proto", "a.proto", "notes.txt"] {
        std::fs::write(sub.join(name), "").unwrap();
    }
    let includes = [dir.join("elsewhere"), dir.to_path_buf()];
    let inputs = with_siblings(
        &real_fs(),
        &["shop/v1/shop.proto", "missing/x.proto"],
        &includes,
    );
    assert_eq!(
        inputs,
        [
            "shop/v1/shop.proto",
            "missing/x.proto",
            "shop/v1/a.proto",
            "shop/v1/b.proto",
        ]
    );
}

/// The Python modules of a tree are its `.py` and `.pyi` files, at any
/// depth, and nothing else.
#[test]
fn collect_python_finds_py_and_pyi_files_at_any_depth_and_nothing_else() {
    let dir = TestDir::new(concat!(env!("CARGO_PKG_NAME"), "-collect"));
    let sub = dir.join("pkg");
    std::fs::create_dir_all(&sub).unwrap();
    for path in ["a.py", "b.pyi", "c.pyc", "d.txt", "pkg/e.py", "pkg/f.rs"] {
        std::fs::write(dir.join(path), "").unwrap();
    }
    let mut found = Vec::new();
    collect_python(&real_fs(), dir.path(), &mut found).unwrap();
    let mut names: Vec<String> = found
        .iter()
        .map(|p| p.strip_prefix(&dir).unwrap().display().to_string())
        .collect();
    names.sort();
    assert_eq!(names, ["a.py", "b.pyi", "pkg/e.py"]);
}

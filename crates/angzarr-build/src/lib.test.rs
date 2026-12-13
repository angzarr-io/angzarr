use coded_diagnostic::{Diagnostic, code};
use file_system::Fs;
use test_dir::TestDir;

use super::{
    AngzarrProtos, BuildError, EN_US, English, Includes, collect_python, error_samples,
    rerun_directives, with_angzarr, with_siblings,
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
/// every error it can show: its own, and the generator's refusals (nested
/// in [`BuildError::Codegen`]).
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
        // A refusal under a spec key (decision 14.157) in the spec's English.
        let text = match angzarr_proto::reason_key_args(refusal.code()) {
            Some(_) => angzarr_proto::REASONS_EN_US.1,
            None => angzarr_codegen::EN_US.1,
        };
        let shown = English(text, &*refusal).to_string();
        assert_eq!(shown, rendered(&catalog, &*refusal), "{}", refusal.code());
    }
}

#[test]
fn an_error_displays_as_its_code_and_args() {
    let refusal = angzarr_codegen::UseError::NoWirePath {
        package: "shop.v1".to_string(),
    };
    let error = BuildError::Codegen(refusal.clone().into());
    assert_eq!(
        error.to_string(),
        format!(
            "{} error={} error.package=shop.v1",
            code!("codegen"),
            refusal.code()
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
    let lines = rerun_directives(&rooted, &["shop/v1/shop.proto"], &roots, None).unwrap();
    let on_disk = rooted.root().join("held/shop/v1/shop.proto");
    assert_eq!(
        lines,
        [
            format!("cargo:rerun-if-changed={}", on_disk.display()),
            "cargo:rerun-if-env-changed=PROTOC".to_string(),
        ]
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

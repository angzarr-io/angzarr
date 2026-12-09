use coded_diagnostic::{Diagnostic, code};

use super::{
    AngzarrProtos, BuildError, EN_US, English, Includes, collect_python, error_samples,
    rerun_directives, with_angzarr, with_siblings,
};

/// Every crate's catalog a build script shows, in Fluent.
fn fluent() -> presentation::Catalog {
    presentation::Catalog::en_us(&[angzarr_codegen::EN_US, EN_US]).expect("the catalogs load")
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
        let shown = English(angzarr_codegen::EN_US.1, &*refusal).to_string();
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
    let dir = std::env::temp_dir().join(format!("angzarr-build-rerun-{}", std::process::id()));
    let options = dir.join("root/io/angzarr/v1/options.proto");
    std::fs::create_dir_all(options.parent().unwrap()).unwrap();
    std::fs::write(&options, "syntax = \"proto3\";\n").unwrap();
    let root = dir.join("root").display().to_string();
    let out = dir.join("out");
    let vendored = Includes {
        own: &[],
        angzarr: AngzarrProtos::Vendored(&root),
    };
    let (roots, found) = with_angzarr(&out, &vendored).unwrap();
    let lines = rerun_directives(&[], &roots, found.as_deref());
    let want = format!("cargo:rerun-if-changed={}", options.display());
    assert!(lines.contains(&want), "{lines:?}");
    let (roots, found) = with_angzarr(&out, &Includes::embedded(&[])).unwrap();
    let lines = rerun_directives(&[], &roots, found.as_deref());
    assert!(!lines.contains(&want), "{lines:?}");
    std::fs::remove_dir_all(&dir).unwrap();
}

/// A scaffold reads `protos` and every other proto of their directories,
/// each once: a listed one is not read twice, a sibling is added, and a
/// file that is not a proto is not.
#[test]
fn with_siblings_adds_each_other_proto_of_the_directory_once() {
    let dir = std::env::temp_dir().join(format!("angzarr-build-siblings-{}", std::process::id()));
    let sub = dir.join("shop/v1");
    std::fs::create_dir_all(&sub).unwrap();
    for name in ["shop.proto", "b.proto", "a.proto", "notes.txt"] {
        std::fs::write(sub.join(name), "").unwrap();
    }
    let includes = [dir.join("elsewhere"), dir.clone()];
    let inputs = with_siblings(&["shop/v1/shop.proto", "missing/x.proto"], &includes);
    std::fs::remove_dir_all(&dir).unwrap();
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
    let dir = std::env::temp_dir().join(format!("angzarr-build-collect-{}", std::process::id()));
    let sub = dir.join("pkg");
    std::fs::create_dir_all(&sub).unwrap();
    for path in ["a.py", "b.pyi", "c.pyc", "d.txt", "pkg/e.py", "pkg/f.rs"] {
        std::fs::write(dir.join(path), "").unwrap();
    }
    let mut found = Vec::new();
    collect_python(&dir, &mut found).unwrap();
    std::fs::remove_dir_all(&dir).unwrap();
    let mut names: Vec<String> = found
        .iter()
        .map(|p| p.strip_prefix(&dir).unwrap().display().to_string())
        .collect();
    names.sort();
    assert_eq!(names, ["a.py", "b.pyi", "pkg/e.py"]);
}

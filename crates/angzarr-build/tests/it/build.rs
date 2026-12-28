//! What this crate says of a failure, in its codes and in English, and where the
//! scaffold works and what it imports.

use std::path::Path;

use angzarr_build::{
    BuildError, Existing, Includes, LayerPaths, Protoc, Scaffolded, scaffold_into,
    scaffold_with_into,
};

use test_dir::TestDir;

/// The real filesystem the tests' paths are on, a relative one resolved
/// against the crate's directory (Cargo's working directory for a test).
fn real_fs() -> file_system::Os {
    file_system::Os::new(os::host(), Path::new(env!("CARGO_MANIFEST_DIR"))).unwrap()
}

fn fixtures() -> String {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../angzarr-codegen/tests/fixtures")
        .display()
        .to_string()
}

/// A fresh, empty output directory.
fn out_dir() -> TestDir {
    TestDir::new(concat!(env!("CARGO_PKG_NAME"), "-test"))
}

/// The shapes fixtures.
const SHAPES: &[&str] = &[
    "shapes/common/v1/common.proto",
    "shapes/catalog/v1/catalog.proto",
    "shapes/order/v1/order.proto",
];

/// The scaffold, each component's implementation importing its package's
/// layer where the caller says it is, whatever the default.
#[test]
fn test_scaffold_with_into_imports_each_packages_layer_at_its_path() {
    let src = TestDir::new(concat!(env!("CARGO_PKG_NAME"), "-scaffold-with"));
    let domain = [
        ("shapes.catalog.v1", "crate::catalog"),
        ("shapes.order.v1", "crate::order"),
    ];
    let done = scaffold_with_into(
        &real_fs(),
        &src,
        SHAPES,
        &Protoc {
            includes: Includes::embedded(&[&fixtures()]),
            scratch: &out_dir(),
            program: Path::new("protoc"),
        },
        Existing::Keep,
        &LayerPaths {
            wire: &[],
            domain: &domain,
        },
    )
    .unwrap();
    assert!(
        done.contains(&Scaffolded::Created(src.join("default_order.rs"))),
        "{done:?}"
    );
    let order = crate::disk::read_to_string(src.join("default_order.rs")).unwrap();
    assert!(order.contains("use crate::order::*;\n"), "{order}");
}

#[test]
fn test_every_error_has_a_catalog_message_with_its_args() {
    let ftl = angzarr_build::EN_US.1;
    let samples = angzarr_build::diagnostic_samples();
    let problems = coded_diagnostic::catalog::check(angzarr_build::EN_US.0, ftl, &samples);
    assert!(problems.is_empty(), "{problems:#?}");
    // Fluent's own parser and formatter agree: every message formats with
    // exactly its error's args.
    let fluent = presentation::Catalog::en_us(&[angzarr_build::EN_US]).expect("the catalog loads");
    for sample in &samples {
        fluent
            .render(&**sample)
            .unwrap_or_else(|e| panic!("{}: {e:?}", sample.code()));
    }
    // A sample of every message the catalog has.
    let mut codes: Vec<&str> = samples.iter().map(|d| d.code()).collect();
    codes.sort_unstable();
    let mut messages: Vec<&str> = ftl
        .lines()
        .filter_map(|l| l.split_once(" = ").map(|(id, _)| id))
        .collect();
    messages.sort_unstable();
    assert_eq!(codes, messages);
}

/// A build script's `main` returning the error prints its `Debug`: that is
/// where a person reads it, so it is the English, the generator's refusal
/// as its own.
#[test]
fn test_a_failing_build_script_prints_the_errors_english() {
    let s = || "x y".to_string();
    let cases = [
        (
            BuildError::NoOutDir,
            "OUT_DIR is unset: run this from a build script",
        ),
        (
            BuildError::Io {
                path: "a/b".to_string(),
                ext_err_txt: s(),
            },
            "a/b: x y",
        ),
        (
            BuildError::Protoc { ext_err_txt: s() },
            "protoc failed: x y",
        ),
        (
            BuildError::Prost { ext_err_txt: s() },
            "prost-build failed: x y",
        ),
        (
            BuildError::Buf { ext_err_txt: s() },
            "buf generate failed: x y",
        ),
        (BuildError::Uv { ext_err_txt: s() }, "uv failed: x y"),
        (
            BuildError::Codegen(angzarr_codegen::CodegenError::Use(
                angzarr_codegen::UseError::NoWirePath {
                    package: "shop.v1".to_string(),
                },
            )),
            "no Rust path is given for the prost types of package shop.v1",
        ),
    ];
    for (error, english) in cases {
        assert_eq!(format!("{error:?}"), english);
    }
}

/// Why: the text protoc, prost-build, buf, uv or the OS gives is a third
/// party's, carried verbatim under the platform's one arg for it,
/// `ext_err_txt`, so a catalog renders every such text alike and none is
/// mistaken for angzarr's own words.
#[test]
fn test_a_third_partys_text_is_its_ext_err_txt() {
    let s = || "x y".to_string();
    for error in [
        BuildError::Io {
            path: "a/b".to_string(),
            ext_err_txt: s(),
        },
        BuildError::Protoc { ext_err_txt: s() },
        BuildError::Prost { ext_err_txt: s() },
        BuildError::Buf { ext_err_txt: s() },
        BuildError::Uv { ext_err_txt: s() },
    ] {
        assert!(
            error.to_string().ends_with(" ext_err_txt=\"x y\""),
            "{error}"
        );
    }
}

/// Every error displays as its code and args, never English (decision
/// 14.37), and core's catalog check agrees with the catalog.
#[test]
fn test_every_error_displays_as_its_code_and_args() {
    let (krate, ftl) = angzarr_build::EN_US;
    let problems =
        coded_diagnostic::catalog::check(krate, ftl, &angzarr_build::diagnostic_samples());
    assert_eq!(problems, Vec::new());
}

/// The directory protoc works in is the host's: the crate picks none of
/// its own (no temporary directory read from the environment). A scratch
/// the host names that cannot hold a directory fails naming it, so the run
/// went there and nowhere else.
#[test]
fn test_protoc_works_in_the_scratch_directory_the_host_gives() {
    let dir = out_dir();
    let not_a_dir = dir.join("a-file");
    crate::disk::write(&not_a_dir, "").unwrap();
    let fixtures = fixtures();
    let own = [fixtures.as_str()];
    let scaffold = |scratch: &Path| {
        let protoc = Protoc {
            includes: Includes::embedded(&own),
            scratch,
            program: Path::new("protoc"),
        };
        let wallet = &["buyin/v1/wallet.proto"];
        scaffold_into(
            &real_fs(),
            &dir.join("src"),
            wallet,
            &protoc,
            Existing::Keep,
        )
    };
    let error = scaffold(&not_a_dir).unwrap_err();
    let BuildError::Io { path, .. } = error else {
        panic!("an I/O failure on the scratch directory, not {error:?}");
    };
    assert_eq!(path, not_a_dir.display().to_string());
    // And it is left as it was found.
    let scratch = out_dir();
    scaffold(&scratch).unwrap();
    assert_eq!(crate::disk::entries(&scratch).unwrap().len(), 0);
}

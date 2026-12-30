//! An application's own code, compiled against this crate, or a wiring crate and
//! its aggregates', with rustc and the libraries that cargo built for these tests.

use std::path::{Path, PathBuf};
use std::process::Command;

use file_system::{Fs, Perms};
use test_dir::TestDir;

/// The real filesystem, `dir` its working directory: the test's files and
/// cargo's build output are on the disk, where rustc reads them.
pub fn real(dir: &Path) -> file_system::Os {
    file_system::Os::new(os::host(), dir).expect("an absolute directory")
}

/// The libraries that a source may name.
const LIBRARIES: [&str; 4] = [
    "angzarr_build_surface_app",
    "angzarr_build_wiring_app",
    "angzarr_build_wiring_approvals_app",
    "angzarr_build_wiring_scheduler_app",
];

/// The library `name` that cargo built the test program `test` with, by cargo's own record
/// of that build: `.fingerprint/<package>-<hash>/`, a folder for each thing it built, named
/// by the hash in the file's name. What a test was built with is listed there by the hash
/// of its record, which each library's folder holds.
///
/// The folder of libraries has one for each set of features that was ever built, and rustc
/// takes no two of different sets together. Which of them is newest says nothing.
///
/// The record is cargo's to change with a release of it, and the toolchain is pinned. No
/// answer is guessed: what is not found as it is described here is a panic.
fn built_with(test: &Path, name: &str) -> PathBuf {
    let deps = test.parent().expect("the test is in deps");
    let records = deps.with_file_name(".fingerprint");
    let fs = real(deps);
    let program = test.file_stem().and_then(|file| file.to_str());
    let (target, hash) =
        (program.and_then(|file| file.rsplit_once('-'))).expect("a test's name ends in its hash");
    let own = records.join(format!("{}-{hash}", env!("CARGO_PKG_NAME")));
    let own = fs.read_to_string(&own.join(format!("test-integration-test-{target}.json")));
    let own = own.expect("cargo's record of this test");
    // `[<package>,"<library>",<whether public>,<the hash of its record>]`
    let listed = own.split_once(&format!(",\"{name}\","));
    let listed = listed
        .and_then(|(_, rest)| rest.split_once(']'))
        .map(|(it, _)| it);
    let record = listed.and_then(|it| it.rsplit(',').next()?.parse::<u64>().ok());
    let record = record.unwrap_or_else(|| panic!("{name} is not in {own}"));
    let record: String = (record.to_le_bytes().iter())
        .map(|byte| format!("{byte:02x}"))
        .collect();

    let package = format!("{}-", name.replace('_', "-"));
    let entries = fs.read_dir(&records).expect("cargo's records");
    let hash = entries.into_iter().find_map(|entry| {
        let folder = entry.name.to_str()?;
        let hash = folder.strip_prefix(&package)?;
        let held = fs.read_to_string(&records.join(folder).join(format!("lib-{name}")));
        (held.ok()? == record).then(|| hash.to_string())
    });
    let hash = hash.unwrap_or_else(|| panic!("no record {record} of {name}: build the test anew"));
    deps.join(format!("lib{name}-{hash}.rlib"))
}

/// rustc on `source`, a library naming [`LIBRARIES`]: its diagnostics, or `None`
/// if it compiled.
pub fn compile(source: &str) -> Option<String> {
    let exe = std::env::current_exe().expect("the test's path");
    let deps = exe.parent().expect("the test is in deps");
    let dir = TestDir::new(concat!(env!("CARGO_PKG_NAME"), "-undeclared-send"));
    real(&dir)
        .write_atomic(
            &dir.join("reaction.rs"),
            source.as_bytes(),
            Perms::Exact(os::Mode::FILE),
        )
        .unwrap();
    let rustc = std::env::var("RUSTC").unwrap_or_else(|_| "rustc".to_string());
    let externs = LIBRARIES.into_iter().flat_map(|name| {
        let library = built_with(&exe, name);
        let library = format!("{name}={}", library.display());
        ["--extern".to_string(), library]
    });
    let out = Command::new(rustc)
        .current_dir(env!("CARGO_MANIFEST_DIR"))
        .args([
            "--edition=2024",
            "--crate-type=lib",
            "--crate-name=reaction",
        ])
        .arg("--out-dir")
        .arg(dir.path())
        .arg("-L")
        .arg(format!("dependency={}", deps.display()))
        .args(externs)
        .arg(dir.join("reaction.rs"))
        .output()
        .expect("rustc runs");
    (!out.status.success()).then(|| String::from_utf8_lossy(&out.stderr).into_owned())
}

/// Why: `just check` builds the workspace with two sets of features into one folder. A
/// change that has one library of the four built again there leaves the newest ones mixed,
/// and rustc refuses them, which says nothing of what is tested.
#[test]
fn the_libraries_are_those_that_the_test_was_built_with() {
    let dir = TestDir::new(concat!(env!("CARGO_PKG_NAME"), "-built-with"));
    let fs = real(&dir);
    let written = |path: String, text: &str| {
        let path = dir.join(path);
        fs.create_dir_all(path.parent().unwrap(), os::Mode::DIR)
            .unwrap();
        fs.write_atomic(&path, text.as_bytes(), Perms::Exact(os::Mode::FILE))
            .unwrap();
    };
    let own = env!("CARGO_PKG_NAME");
    // Of each set of features, a test and its library; 258 is 0x0102.
    for (test, library, record, held) in [
        ("aa", "11", 258, "0201000000000000"),
        ("bb", "22", 3, "0300000000000000"),
    ] {
        let deps = format!(r#"{{"deps":[[9,"other",false,7],[1,"a_lib",false,{record}]]}}"#);
        written(
            format!(".fingerprint/{own}-{test}/test-integration-test-it.json"),
            &deps,
        );
        written(format!(".fingerprint/a-lib-{library}/lib-a_lib"), held);
        written(format!("deps/liba_lib-{library}.rlib"), "");
    }
    // Checked and not built, and another package whose name begins alike.
    written(".fingerprint/a-lib-33/invoked.timestamp".to_string(), "");
    written(
        ".fingerprint/a-lib-more-44/lib-a_lib_more".to_string(),
        "0201000000000000",
    );
    for (test, library) in [("aa", "11"), ("bb", "22")] {
        let found = built_with(&dir.join(format!("deps/it-{test}")), "a_lib");
        assert_eq!(found, dir.join(format!("deps/liba_lib-{library}.rlib")));
    }
}

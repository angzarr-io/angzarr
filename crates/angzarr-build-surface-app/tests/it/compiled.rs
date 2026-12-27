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

/// The newest `lib<name>-*.rlib` in `deps`: the library `name`, as cargo built
/// it for this test.
fn rlib(deps: &Path, name: &str) -> PathBuf {
    let prefix = format!("lib{name}-");
    let fs = real(deps);
    let mut found: Vec<(std::time::SystemTime, PathBuf)> = fs
        .read_dir(deps)
        .expect("the deps directory reads")
        .into_iter()
        .map(|entry| deps.join(entry.name))
        .filter(|path| {
            let file = path
                .file_name()
                .and_then(|f| f.to_str())
                .unwrap_or_default();
            file.starts_with(&prefix) && file.ends_with(".rlib")
        })
        .filter_map(|path| Some((fs.metadata(&path).ok()?.modified, path)))
        .collect();
    found.sort();
    found.pop().expect("the library is built").1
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
        let library = rlib(deps, name);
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

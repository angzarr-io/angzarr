//! `lock_python`: `uv lock` in the project, failing as `uv` does. A `uv` of
//! the test's own, first on the PATH, writes what uv would. Alone in its
//! process (`alone`), as it sets the PATH for the process.

use crate::alone::alone;
use angzarr_build::{BuildError, lock_python};
use test_dir::TestDir;

/// The real filesystem the tests' paths are on, a relative one resolved
/// against the crate's directory (Cargo's working directory for a test).
fn real_fs() -> file_system::Os {
    file_system::Os::new(os::host(), std::path::Path::new(env!("CARGO_MANIFEST_DIR"))).unwrap()
}

/// A `uv` in `bin` running `script`.
fn uv(bin: &std::path::Path, script: &str) {
    let path = bin.join("uv");
    std::fs::write(&path, format!("#!/bin/sh\n{script}\n")).unwrap();
    std::fs::set_permissions(&path, std::os::unix::fs::PermissionsExt::from_mode(0o755)).unwrap();
}

#[test]
fn lock_python_runs_uv_lock_in_the_project_and_fails_as_uv_does() {
    alone(
        concat!(
            module_path!(),
            "::lock_python_runs_uv_lock_in_the_project_and_fails_as_uv_does"
        ),
        || {
            let bin = TestDir::new(concat!(env!("CARGO_PKG_NAME"), "-uv-bin"));
            let path = std::env::var_os("PATH").unwrap_or_default();
            let path = std::env::join_paths(
                std::iter::once(bin.to_path_buf()).chain(std::env::split_paths(&path)),
            )
            .unwrap();
            // SAFETY: this process runs this test alone (`alone`); nothing else
            // reads the environment.
            unsafe { std::env::set_var("PATH", path) };

            let root = TestDir::new(concat!(env!("CARGO_PKG_NAME"), "-lock"));
            uv(&bin, "[ \"$1\" = lock ] && echo locked > uv.lock");
            lock_python(&real_fs(), &root).unwrap();
            assert_eq!(
                std::fs::read_to_string(root.join("uv.lock")).unwrap(),
                "locked\n"
            );

            uv(&bin, "echo unsolvable >&2\nexit 2");
            assert_eq!(
                lock_python(&real_fs(), &root),
                Err(BuildError::Uv {
                    ext_err_txt: "unsolvable".to_string()
                })
            );
        },
    );
}

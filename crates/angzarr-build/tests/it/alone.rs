//! A test that sets the process's environment (`OUT_DIR`, `PATH`, as Cargo
//! sets a build script's) runs in a process of its own: the test binary
//! again, asked for that one test alone. So no other test reads the
//! environment while it is set, whether the runner (`cargo test`, nextest, a
//! mutation tool) runs other tests beside it in one process or not.

use std::process::Command;

/// Set, in the process a test runs itself in, to that test's name.
const ALONE: &str = "ANGZARR_TEST_ALONE";

/// Run `body` in a process of its own: in that process (`test` named in
/// [`ALONE`]), `body` runs; anywhere else, the test binary is run again for
/// `test` alone, one test thread, and must pass. `test` is the test's path
/// from the crate's root, as `module_path!()` and its name give it
/// (`concat!(module_path!(), "::", "name")`).
pub fn alone(test: &str, body: impl FnOnce()) {
    let name = test.split_once("::").map_or(test, |(_, path)| path);
    if std::env::var(ALONE).as_deref() == Ok(name) {
        body();
        return;
    }
    let exe = std::env::current_exe().expect("the test binary");
    let ran = Command::new(exe)
        .args([name, "--exact", "--test-threads=1", "--nocapture"])
        .env(ALONE, name)
        .output()
        .expect("the test binary runs");
    let stdout = String::from_utf8_lossy(&ran.stdout);
    let stderr = String::from_utf8_lossy(&ran.stderr);
    assert!(
        ran.status.success() && stdout.contains("1 passed"),
        "{name}, alone in its process:\n{stdout}\n{stderr}"
    );
}

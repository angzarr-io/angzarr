//! The Python library's own tests of `angzarr probe`, run with the program of this tree.

use std::path::Path;
use std::process::Command;

use angzarr_codegen::{CLIENT_PYTHON_GIT, CLIENT_PYTHON_REV};
use test_dir::TestDir;

use crate::ended;

/// Why: the library's tests write a host config and read the probe's answer, and its own
/// CI has no `angzarr` to run them with. Skipped there, they would go on passing once the
/// config or the answer is another. Run here against the commit that a project in Python
/// is given, as anyone fetches it.
#[test]
#[ignore = "needs uv and the network: the library from GitHub, the rest from PyPI; `just test-ignored`"]
fn the_librarys_tests_of_the_probe_pass_with_this_program() {
    let dir = TestDir::new("angzarr-cli-library");
    let at = dir.path();
    run(at, "git init --quiet");
    let fetch = format!("git fetch --quiet --depth 1 {CLIENT_PYTHON_GIT} {CLIENT_PYTHON_REV}");
    run(at, &fetch);
    run(at, "git checkout --quiet --detach FETCH_HEAD");
    run(at, "git submodule --quiet update --init --depth 1");
    for made in ["proto", "fixtures"] {
        let line = format!("uv run --quiet --extra dev python scripts/proto_build.py {made}");
        run(at, &line);
    }
    let tests = "uv run --quiet --extra dev pytest -q -p no:cacheprovider \
                 tests/router/test_probe.py";
    let said = run(at, tests);
    assert!(
        said.contains("4 passed") && !said.contains("skipped"),
        "{said}"
    );
}

/// What `line` wrote, run in `dir` with the program of this tree to be found.
fn run(dir: &Path, line: &str) -> String {
    let mut words = line.split(' ');
    let mut command = Command::new(words.next().unwrap());
    command.args(words).current_dir(dir);
    command.env("ANGZARR_PROGRAM", env!("CARGO_BIN_EXE_angzarr"));
    let (exit, out, err) = ended(&mut command);
    assert_eq!(exit, Some(0), "{line}\n{out}\n{err}");
    out
}

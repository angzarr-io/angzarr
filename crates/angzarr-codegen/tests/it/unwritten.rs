//! The marker in the files that `angzarr scaffold components` writes, angzarr-embedded's
//! `unwritten!`, compiled by itself: this workspace denies the warning that it is for.

use std::process::{Command, Output};

use test_dir::TestDir;

use crate::common::write;

/// The library: the marker's own file, and a failure.
const LIBRARY: &str = concat!(
    include_str!("../../../angzarr-embedded/src/unwritten.rs"),
    r#"
#[derive(Debug)]
pub struct Bug(pub &'static str);
impl Unwritten for Bug {
    fn unwritten(at: &'static str) -> Self { Bug(at) }
}
"#
);

/// A handler as it is scaffolded, async or not, and its run.
const HANDLER: &str = r#"use angzarr_embedded::{unwritten, Bug};

fn stream_deleted() -> Result<u8, Bug> {
    unwritten!("Nothing to do when a stream is deleted? Delete this line.");
    Ok(7)
}

async fn asynchronous() -> Result<(), Bug> {
    unwritten!("Nothing to do when a stream ends? Delete this line.");
    Ok(())
}

fn main() {
    println!("{:?}", stream_deleted());
    drop(asynchronous());
}
"#;

/// `handler` built as a program over the library: what rustc says, and where it is.
fn built(dir: &TestDir, handler: &str, also: &[&str]) -> Output {
    // The library's docs are its own file's inner ones, so it is included as it is.
    write(dir.join("library.rs"), LIBRARY).unwrap();
    write(dir.join("handler.rs"), handler).unwrap();
    let rustc = std::env::var("RUSTC").unwrap_or_else(|_| "rustc".to_string());
    let rustc = |args: &[&str]| {
        let mut run = Command::new(&rustc);
        let run = run.current_dir(dir).arg("--edition=2021").args(args);
        run.output().expect("rustc on PATH")
    };
    let library = rustc(&[
        "--crate-type=lib",
        "--crate-name=angzarr_embedded",
        "library.rs",
    ]);
    assert!(library.status.success(), "{library:?}");
    let with = ["--extern=angzarr_embedded=libangzarr_embedded.rlib"];
    rustc(&[&with[..], also, &["handler.rs"]].concat())
}

/// Why (rulings 628 and 636): an author may build and run before every handler is
/// settled, but must be told: the build shows the marker's own text at its line, and
/// the function fails when it is run, saying where. A build that denies warnings
/// stops. Deleting the one line is all that is asked: below it is the code for a
/// handler that has nothing to do.
#[test]
fn a_marked_function_builds_with_a_warning_and_fails_until_the_line_is_deleted() {
    let dir = TestDir::new(concat!(env!("CARGO_PKG_NAME"), "-unwritten"));
    let ran = || {
        let ran = Command::new(dir.join("handler")).output().expect("it runs");
        String::from_utf8(ran.stdout).unwrap()
    };

    let marked = built(&dir, HANDLER, &[]);
    let said = String::from_utf8_lossy(&marked.stderr).into_owned();
    assert!(marked.status.success(), "{said}");
    for shown in [
        "Nothing to do when a stream is deleted? Delete this line.",
        "handler.rs:4:",
        "Nothing to do when a stream ends? Delete this line.",
        "2 warnings emitted",
    ] {
        assert!(said.contains(shown), "{shown}: {said}");
    }
    assert_eq!(ran(), "Err(Bug(\"handler.rs:4\"))\n");

    let denied = built(&dir, HANDLER, &["-Dwarnings"]);
    assert!(!denied.status.success(), "{denied:?}");

    let settled = HANDLER.lines().filter(|line| !line.contains("unwritten!("));
    let settled = settled.collect::<Vec<_>>().join("\n");
    let settled = settled.replace("{unwritten, Bug}", "Bug");
    let clean = built(&dir, &settled, &["-Dwarnings"]);
    assert!(clean.status.success(), "{clean:?}");
    assert_eq!(ran(), "Ok(7)\n");
}

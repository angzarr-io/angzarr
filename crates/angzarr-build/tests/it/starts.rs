//! A generated application's program run as its user runs it. angzarr-cli's tests share
//! this file.

use std::fs::File;
use std::path::Path;
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

/// How long a wait lasts before it fails the test: never the way it passes.
const SAFETY_NET: Duration = Duration::from_secs(60);

/// The program `name`, which cargo built last into the target directory of the apps,
/// starts in `folder`, says that it runs, and ends well at a SIGTERM.
pub fn starts_and_stops(folder: &Path, name: &str) {
    let built = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../target/local-apps/debug");
    let log = folder.join("program.log");
    let mut program = Command::new(built.join(name))
        .current_dir(folder)
        .env_remove("ANGZARR_LOG")
        .stdin(Stdio::null())
        .stderr(File::create(&log).expect("a log"))
        .spawn()
        .expect("it starts");
    let said = || std::fs::read_to_string(&log).expect("its log");
    let id = program.id().to_string();
    let running = until(&mut program, || {
        said().contains("running, ") && hears_sigterm(&id)
    });
    if running {
        let sent = Command::new("kill").args(["-TERM", &id]).status();
        assert!(sent.expect("kill runs").success());
        until(&mut program, || false);
    }
    // Ended by now, unless it hangs: then this ends it, and the status tells.
    let _ = program.kill();
    let status = program.wait().expect("waited for");
    assert!(running && status.success(), "{name}: {status}\n{}", said());
}

/// Whether `so` came to be; not, if `program` ended first or the time is over.
fn until(program: &mut Child, so: impl Fn() -> bool) -> bool {
    let begun = Instant::now();
    while begun.elapsed() < SAFETY_NET && program.try_wait().expect("asked").is_none() {
        if so() {
            return true;
        }
        std::thread::sleep(Duration::from_millis(20));
    }
    false
}

/// Whether the process `id` handles a SIGTERM itself: its `main` begins to just after
/// the line that it runs.
fn hears_sigterm(id: &str) -> bool {
    let status = std::fs::read_to_string(format!("/proc/{id}/status")).unwrap_or_default();
    let caught = status
        .lines()
        .find_map(|line| line.strip_prefix("SigCgt:"))
        .and_then(|set| u64::from_str_radix(set.trim(), 16).ok());
    caught.is_some_and(|set| set >> 14 & 1 == 1)
}

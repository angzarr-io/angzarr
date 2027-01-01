use std::os::unix::process::ExitStatusExt as _;
use std::process::Stdio;

use tokio::process::Command;

use super::*;

/// A socket in `folder`, with a file there, as a child's that serves on it.
fn socket(folder: &test_dir::TestDir) -> (Arc<SocketFile>, std::path::PathBuf) {
    let socket = SocketFile::fresh(crate::disk::given(), folder.path()).expect("placed");
    let path = socket.to_path_buf();
    crate::disk::write(&path, "").expect("written");
    (Arc::new(socket), path)
}

/// A process that goes on by itself, the first of a group of its own, with another in it.
fn goes_on() -> Child {
    let mut command = Command::new("sh");
    command.args(["-c", "sleep 60 & echo $!; wait"]);
    let command = command.process_group(0).kill_on_drop(true);
    command.stdout(Stdio::piped()).spawn().expect("it runs")
}

/// Why: what is killed as a program ends is found by nobody afterwards: what a child started
/// has to go with the rest, and so has the file of its socket; and no other may come then.
#[tokio::test]
async fn whatever_was_started_is_killed_with_what_it_started() {
    use tokio::io::{AsyncBufReadExt as _, AsyncReadExt as _, BufReader};
    let children = Children::default();
    let folder = test_dir::TestDir::new("angzarr-children");
    let (served, file) = socket(&folder);
    let first = children.started(&served, || Ok(goes_on()));
    let (mut first, _running) = first.expect("one");
    let mut output = BufReader::new(first.stdout.take().expect("piped"));
    let mut started = String::new();
    output.read_line(&mut started).await.expect("read");
    children.clone().kill();
    assert!(!file.exists(), "it is removed");
    assert_eq!(first.wait().await.expect("ended").signal(), Some(9));
    // What it had started holds the other end of its output.
    assert_eq!(output.read_to_end(&mut Vec::new()).await.expect("read"), 0);
    let late = children.started(&served, || unreachable!("none is started any more"));
    assert!(late.is_err());
}

/// Why: a program that was told twice ends right after the kill. A child that was being
/// started meanwhile, in place of one that the kill had just ended, was in no list yet, and
/// lived on with nobody's knowledge. So the kill waits for it.
#[tokio::test]
async fn a_child_that_is_being_started_is_waited_for_and_killed() {
    use std::sync::mpsc;
    let children = Children::default();
    let folder = test_dir::TestDir::new("angzarr-children");
    let (tells, killed) = mpsc::channel();
    let kills = children.clone();
    let starting = || {
        let child = goes_on();
        std::thread::spawn(move || {
            kills.kill();
            let _ = tells.send(());
        });
        // Long enough for a kill that does not wait; one that does has no say in it.
        let early = killed.recv_timeout(std::time::Duration::from_millis(300));
        assert!(
            early.is_err(),
            "it is over, and this child is not in the list"
        );
        Ok(child)
    };
    let (mut child, _running) = children.started(&socket(&folder).0, starting).expect("one");
    assert_eq!(child.wait().await.expect("ended").signal(), Some(9));
}

/// Why: the number of a process that ended is given to another, which is nobody's here.
#[tokio::test]
async fn one_that_ended_is_none_of_them() {
    let children = Children::default();
    let folder = test_dir::TestDir::new("angzarr-children");
    let started = children.started(&socket(&folder).0, || Ok(goes_on()));
    let (mut child, running) = started.expect("one");
    drop(running);
    children.kill();
    assert!(child.try_wait().expect("asked").is_none(), "it goes on");
    child.kill().await.expect("killed");
}

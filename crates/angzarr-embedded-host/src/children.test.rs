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

/// Why: what is killed as a program ends is found by nobody afterwards: a child that was
/// started in the last moment, or by a child, has to go with the rest, and so has the file
/// of its socket.
#[tokio::test]
async fn whatever_was_started_is_killed_with_what_it_started() {
    use tokio::io::{AsyncBufReadExt as _, AsyncReadExt as _, BufReader};
    let children = Children::default();
    let mut first = goes_on();
    let folder = test_dir::TestDir::new("angzarr-children");
    let (served, file) = socket(&folder);
    let _running = children.one(&first, &served);
    let mut output = BufReader::new(first.stdout.take().expect("piped"));
    let mut started = String::new();
    output.read_line(&mut started).await.expect("read");
    children.clone().kill();
    assert!(!file.exists(), "it is removed");
    assert_eq!(first.wait().await.expect("ended").signal(), Some(9));
    // What it had started holds the other end of its output.
    assert_eq!(output.read_to_end(&mut Vec::new()).await.expect("read"), 0);
    let mut late = goes_on();
    let _late = children.one(&late, &served);
    assert_eq!(late.wait().await.expect("ended").signal(), Some(9));
}

/// Why: the number of a process that ended is given to another, which is nobody's here.
#[tokio::test]
async fn one_that_ended_is_none_of_them() {
    let children = Children::default();
    let mut child = goes_on();
    let folder = test_dir::TestDir::new("angzarr-children");
    drop(children.one(&child, &socket(&folder).0));
    children.kill();
    assert!(child.try_wait().expect("asked").is_none(), "it goes on");
    child.kill().await.expect("killed");
}

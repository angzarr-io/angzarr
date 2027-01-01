//! Whether a host launched this program, when that host is gone, and the program's end then.

use std::fs::File;
use std::future::{Future, pending};
use std::io::stdin;
use std::os::fd::AsFd as _;
use std::os::unix::fs::FileTypeExt as _;
use std::path::Path;
use std::time::Duration;

use angzarr_embedded::{Spawn, Time};
use angzarr_embedded_host::is_childs_socket;
use tokio::io::{copy, sink};
use tokio::net::unix::pipe::Receiver;

/// How long the program has, beyond its grace, to end by itself once its host is gone.
const MARGIN: Duration = Duration::from_secs(1);

/// Ends once the host that launched this program to serve at `place` has closed its input,
/// or is gone: killed too, for the system closes it then. Never for a program that no host
/// launched.
///
/// What tells the two apart is what the host gives already, and both are needed: a socket
/// that it named ([`is_childs_socket`]), and a pipe, which it writes nothing into and holds
/// open (the child protocol, section 5). In a pod whoever wrote it names the socket; a pipe
/// alone is anybody's, a shell's or a scheduler of jobs'. That it is a pipe is asked and not
/// whether it has ended, for a host may be gone before its child comes to ask.
pub(crate) fn host_gone(place: &Path) -> std::io::Result<impl Future<Output = ()> + use<>> {
    let input = File::from(stdin().as_fd().try_clone_to_owned()?);
    let is_launched = is_childs_socket(place) && input.metadata()?.file_type().is_fifo();
    // Waited for by the runtime, so that one with nothing to read now has not ended.
    let input = is_launched
        .then(|| Receiver::from_file(input))
        .transpose()?;
    Ok(async move {
        match input {
            Some(mut input) => drop(copy(&mut input, &mut sink()).await),
            None => pending().await,
        }
    })
}

/// Ends the process as it is dropped.
struct Ends;

impl Drop for Ends {
    fn drop(&mut self) {
        std::process::exit(0);
    }
}

/// Ends the process, whose host is gone, a second after its `grace`, or as soon as its
/// runtime ends: that would wait for work that blocks its thread, for good if it hangs, and
/// nobody is left who would kill the program.
pub(crate) fn end_after(grace: Duration, spawn: &dyn Spawn, time: impl Time + 'static) {
    let ends = Ends;
    spawn.spawn(Box::pin(async move {
        // Dropped with this task, which the end of the runtime drops first of all.
        let _ends = ends;
        time.sleep(grace.saturating_add(MARGIN)).await;
    }));
}

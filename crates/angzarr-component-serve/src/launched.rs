//! Whether a host launched this program, and when that host is gone.

use std::fs::File;
use std::future::{Future, pending};
use std::io::{copy, sink, stdin};
use std::os::fd::AsFd as _;
use std::os::unix::fs::FileTypeExt as _;
use std::thread::Builder;

use tokio::sync::oneshot;

/// Ends once the host that launched this program has closed its input, or is gone: killed
/// too, for the system closes it then. Never for a program that no host launched.
///
/// What tells the two apart is what the host gives already: a pipe, which it writes nothing
/// into and holds open (the child protocol, section 5). Kubernetes gives a program none: its
/// input is closed, or `/dev/null`. That it is a pipe is asked and not whether it has ended,
/// for a host may be gone before its child comes to ask.
pub(crate) fn host_gone() -> std::io::Result<impl Future<Output = ()>> {
    let mut input = File::from(stdin().as_fd().try_clone_to_owned()?);
    let is_launched = input.metadata()?.file_type().is_fifo();
    let (tells, gone) = oneshot::channel::<()>();
    if is_launched {
        // A thread of its own, which the end of the program does not wait for, as it does
        // for one of its runtime's.
        Builder::new().name("angzarr-host".into()).spawn(move || {
            let _ = copy(&mut input, &mut sink());
            let _ = tells.send(());
        })?;
    }
    Ok(async move {
        match is_launched {
            true => drop(gone.await),
            false => pending().await,
        }
    })
}

//! Where a child's output goes: the host's choice ([`ChildOutput`]), asked
//! for each stream of each child as it is launched. A child's output is
//! its own, never parsed: the host only routes it. By default
//! ([`ToStderr`]) a child's stdout is copied to the host process's stderr
//! (a child's stdout is never the host's stdout, which may be the
//! application's own output) and its stderr is the host process's own.

use std::pin::Pin;
use std::process::Stdio;

use angzarr_embedded::Spawn;
use tokio::io::{AsyncRead, AsyncWrite};

/// One of a child's output streams.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Stream {
    Stdout,
    Stderr,
}

/// Where one of a child's streams goes.
pub enum Route {
    /// The host process's own stream of the same name, shared with the
    /// child: nothing is copied.
    Inherit,
    /// Nowhere: the child writes to the null device.
    Discard,
    /// Copied into this writer, from the child's launch until the stream
    /// ends, on a task handed to the host's spawner. The writer must keep
    /// taking what it is given: one that stops leaves the child blocked on
    /// a full pipe.
    Into(Pin<Box<dyn AsyncWrite + Send>>),
}

/// Where each child's output goes, by its component and stream: what a
/// daemon routes into its own log, labelled by component, or discards.
/// Asked again for a restarted child.
pub trait ChildOutput: Send + Sync {
    /// Where the `stream` of the child of `component` (its `component`
    /// entry name) goes.
    fn route(&self, component: &str, stream: Stream) -> Route;
}

/// The default [`ChildOutput`]: a child's stdout copied to the host
/// process's stderr, its stderr the host process's own.
#[derive(Clone, Copy, Debug, Default)]
pub struct ToStderr;

impl ChildOutput for ToStderr {
    fn route(&self, _component: &str, stream: Stream) -> Route {
        match stream {
            Stream::Stdout => Route::Into(Box::pin(tokio::io::stderr())),
            Stream::Stderr => Route::Inherit,
        }
    }
}

/// `route` as the child's end of its stream, and the writer its output is
/// copied into, if any.
pub(crate) fn stdio(route: Route) -> (Stdio, Option<Pin<Box<dyn AsyncWrite + Send>>>) {
    match route {
        Route::Inherit => (Stdio::inherit(), None),
        Route::Discard => (Stdio::null(), None),
        Route::Into(writer) => (Stdio::piped(), Some(writer)),
    }
}

/// Copies `read`, the `stream` of the child of `component`, into `writer`
/// until it ends, on a task handed to `spawn`, the host's spawner: drained
/// from the launch, so the child never blocks on a full pipe while the
/// writer takes what it is given. Nothing is spawned for a stream that is
/// not copied. A copy that fails ends, closing the child's pipe, and is
/// logged (`angzarr_embedded::log::child_output_failed`).
pub(crate) fn copied(
    spawn: &dyn Spawn,
    (component, stream): (&str, Stream),
    read: Option<impl AsyncRead + Send + Unpin + 'static>,
    writer: Option<Pin<Box<dyn AsyncWrite + Send>>>,
) {
    if let (Some(mut read), Some(mut writer)) = (read, writer) {
        let component = component.to_string();
        spawn.spawn(Box::pin(async move {
            if let Err(error) = tokio::io::copy(&mut read, &mut writer).await {
                let output = match stream {
                    Stream::Stdout => "stdout",
                    Stream::Stderr => "stderr",
                };
                let text = error.to_string();
                angzarr_embedded::log::child_output_failed(&component, output, &text);
            }
        }));
    }
}

#[cfg(test)]
#[path = "output.test.rs"]
mod tests;

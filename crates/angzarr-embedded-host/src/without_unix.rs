//! What the host does where there are no Unix sockets (Windows): a child
//! is reached on one (the child protocol's transport, [`crate::rpc`]'s
//! `dial_unix`), and no other transport is designed, so no child is
//! started. Each function here stands for its Unix namesake in
//! [`crate::host`] or [`crate::rpc`], so the callers are one shape on every
//! platform. A Unix build compiles none of this, so its mutation run cannot
//! judge it (`.cargo/mutants.toml` excludes it by name).

use tokio::process::{Child, Command};

/// No child is started: `Unsupported`, which the caller refuses as
/// [`HostError::Spawn`](crate::error::HostError::Spawn), before anything
/// runs.
pub(crate) fn spawn(_command: &mut Command) -> std::io::Result<Child> {
    Err(std::io::ErrorKind::Unsupported.into())
}

/// Ends `child` as this platform can: with no SIGTERM, the gentler step is
/// the kill itself, started here and waited on by the caller.
pub(crate) fn terminate(child: &mut Child) {
    let _ = child.start_kill();
}

/// Nothing: no child is started here.
pub(crate) fn kill_group(_first: u32) {}

/// No connection to a process on a socket: `Unsupported`. The
/// stream's type is a placeholder, never made.
pub(crate) async fn dial_unix(_socket: &std::path::Path) -> std::io::Result<tokio::net::TcpStream> {
    Err(std::io::ErrorKind::Unsupported.into())
}

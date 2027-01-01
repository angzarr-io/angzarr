//! [`Children`]: the processes that a host has started, to be ended in a moment.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use tokio::process::Child;

use crate::host::{kill_group, SocketFile};

/// The processes that a [`Host`](crate::Host) has started and that have not ended, each
/// the first of a process group of its own. It keeps no host: whoever has it may end them
/// all when nothing is waited for any more. Its clones are of the same processes.
#[derive(Clone, Default)]
pub struct Children(Arc<Mutex<Groups>>);

#[derive(Default)]
struct Groups {
    /// Whether they were killed: none is started any more.
    killed: bool,
    /// Each with the socket that it serves on.
    running: BTreeMap<u32, Arc<SocketFile>>,
}

impl Children {
    /// Kills each of them, with all that it started in its group, and from now on the host
    /// starts none. None is asked, and none is waited for: it is for a program that
    /// ends in the next moment, and drops nothing then, so their sockets are removed here.
    /// [`Host::shutdown`](crate::Host::shutdown) stops them in
    /// order.
    pub fn kill(&self) {
        let mut groups = self.locked();
        groups.killed = true;
        for (first, socket) in &groups.running {
            kill_group(*first);
            socket.remove();
        }
    }

    /// What `start` starts to serve on `socket`, one of them until the [`Running`] is
    /// dropped, which is to be once it has ended: its number is another process's then.
    /// They are not killed between its start and its being one of them, and once they were,
    /// nothing is started: the program may end at once after that.
    pub(crate) fn started(
        &self,
        socket: &Arc<SocketFile>,
        start: impl FnOnce() -> std::io::Result<Child>,
    ) -> std::io::Result<(Child, Running)> {
        let mut groups = self.locked();
        if groups.killed {
            return Err(std::io::ErrorKind::Interrupted.into());
        }
        let child = start()?;
        let first = child.id();
        if let Some(first) = first {
            groups.running.insert(first, Arc::clone(socket));
        }
        let of = self.clone();
        Ok((child, Running { first, of }))
    }

    fn locked(&self) -> MutexGuard<'_, Groups> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

/// One of [`Children`], as long as it is held.
pub(crate) struct Running {
    first: Option<u32>,
    of: Children,
}

impl Drop for Running {
    fn drop(&mut self) {
        if let Some(first) = self.first {
            self.of.locked().running.remove(&first);
        }
    }
}

#[cfg(all(test, unix))]
#[path = "children.test.rs"]
mod tests;

//! [`Children`]: the processes that a host has started, to be ended in a moment.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex, PoisonError};

use tokio::process::Child;

use crate::host::{kill_group, SocketFile};

/// The processes that a [`Host`](crate::Host) has started and that have not ended, each
/// the first of a process group of its own. It keeps no host: whoever has it may end them
/// all when nothing is waited for any more. Its clones are of the same processes.
#[derive(Clone, Default)]
pub struct Children(Arc<Mutex<Groups>>);

#[derive(Default)]
struct Groups {
    /// Whether they were killed, and so is each one from now on.
    killed: bool,
    /// Each with the socket that it serves on.
    running: BTreeMap<u32, Arc<SocketFile>>,
}

impl Children {
    /// Kills each of them, with all that it started in its group, and from now on whatever
    /// the host starts. None is asked, and none is waited for: it is for a program that
    /// ends in the next moment, and drops nothing then, so their sockets are removed here.
    /// [`Host::shutdown`](crate::Host::shutdown) stops them in
    /// order.
    pub fn kill(&self) {
        self.with(|groups| {
            groups.killed = true;
            for (first, socket) in &groups.running {
                kill_group(*first);
                socket.remove();
            }
        });
    }

    /// `child`, just started to serve on `socket`, one of them until the answer is dropped, which is to be once
    /// it has ended: its number is another process's then.
    pub(crate) fn one(&self, child: &Child, socket: &Arc<SocketFile>) -> Running {
        let first = child.id();
        self.with(|groups| match first {
            Some(first) if groups.killed => kill_group(first),
            Some(first) => _ = groups.running.insert(first, Arc::clone(socket)),
            None => {}
        });
        Running {
            first,
            of: self.clone(),
        }
    }

    fn with(&self, change: impl FnOnce(&mut Groups)) {
        change(&mut self.0.lock().unwrap_or_else(PoisonError::into_inner));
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
            self.of.with(|groups| _ = groups.running.remove(&first));
        }
    }
}

#[cfg(all(test, unix))]
#[path = "children.test.rs"]
mod tests;

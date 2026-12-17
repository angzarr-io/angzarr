//! Turns on a handler and a stream, shared by every hub driven over one
//! store ([`Hub::turning`](crate::Hub::turning)): what keeps two drives
//! (two calls', a call's and a triggered catch-up's) from handing one
//! subscription one stream at once, each having read the same mark, and so
//! handing its events twice. A drive takes the turn of a subscription on a
//! stream before it reads the subscription's mark there, and holds it
//! while it hands the stream and moves the mark, so the mark it read is
//! the one it hands from and records from. A drive over other streams, or
//! of other subscriptions, never waits for it. A served hub takes none: one
//! serve's lanes order each stream.
//!
//! The host keeps one [`Turns`] per store and gives it to every hub it
//! drives over the store; another path that hands a subscription a stream
//! from its mark (a host's own) takes the same turn. Waits on no clock:
//! a turn waited for is woken when a turn ends.

use std::collections::BTreeSet;
use std::sync::{Mutex, MutexGuard, PoisonError};

use angzarr_ports::CommitSignal;
use angzarr_proto::v1::Cover;

/// A subscription's name and a stream (aggregate, root, edition), as a
/// turn names them.
type Turned = (String, String, Vec<u8>, Option<String>);

/// The turns held over one store. See the module.
#[derive(Default)]
pub struct Turns {
    held: Mutex<BTreeSet<Turned>>,
    ended: CommitSignal,
}

/// A turn of a subscription on a stream ([`Turns::turn`]): held until
/// dropped, the next one's on that pair then.
#[must_use = "the turn ends when it is dropped"]
pub struct Turn<'t> {
    turns: &'t Turns,
    turned: Turned,
}

impl Drop for Turn<'_> {
    fn drop(&mut self) {
        self.turns.held().remove(&self.turned);
        self.turns.ended.notify();
    }
}

impl Turns {
    /// None held.
    pub fn new() -> Turns {
        Turns::default()
    }

    fn held(&self) -> MutexGuard<'_, BTreeSet<Turned>> {
        // Nothing panics under the lock with the set half-changed.
        self.held.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Subscription `name`'s turn on `stream`, once no other holds it.
    pub async fn turn(&self, name: &str, stream: &Cover) -> Turn<'_> {
        let root = stream.root.as_ref().map(|root| root.value.to_vec());
        let turned: Turned = (
            name.to_string(),
            stream.aggregate.clone(),
            root.unwrap_or_default(),
            stream.edition.clone(),
        );
        loop {
            let ended = self.ended.wait();
            if self.held().insert(turned.clone()) {
                return Turn {
                    turns: self,
                    turned,
                };
            }
            ended.await;
        }
    }
}

#[cfg(test)]
#[path = "turns.test.rs"]
mod tests;

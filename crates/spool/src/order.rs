//! What every backing decides alike: which waiting entry a claim takes,
//! what a settle does under the queue's guarantee, and the times.

use std::collections::btree_map::Entry;
use std::collections::{BTreeMap, BTreeSet};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use crate::{Guarantee, QueueError, Settle, Settled};

/// A waiting entry, as a claim weighs it: its place, its sequence (its
/// escaped ordering key), when it may be claimed, and the backing's handle.
pub(crate) struct Waiting<H> {
    pub(crate) sequence: u64,
    pub(crate) group: String,
    pub(crate) not_before: u64,
    pub(crate) handle: H,
}

/// Of `waiting`, the entry a claim takes at `now`: each ordering key's head
/// (its least sequence), of the keys not `blocked` whose head may be
/// claimed by now, the least sequence. A head not yet due blocks its key.
pub(crate) fn next<H>(waiting: Vec<Waiting<H>>, blocked: &BTreeSet<String>, now: u64) -> Option<H> {
    let mut heads: BTreeMap<String, Waiting<H>> = BTreeMap::new();
    for entry in waiting.into_iter().filter(|w| !blocked.contains(&w.group)) {
        match heads.entry(entry.group.clone()) {
            Entry::Vacant(head) => {
                head.insert(entry);
            }
            Entry::Occupied(mut head) if entry.sequence < head.get().sequence => {
                head.insert(entry);
            }
            Entry::Occupied(_) => {}
        }
    }
    (heads.into_values())
        .filter(|head| head.not_before <= now)
        .min_by_key(|head| head.sequence)
        .map(|head| head.handle)
}

/// What a settle does to its entry.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Action {
    /// Remove it, answering this.
    Spend(Settled),
    /// Put it back in its place, its attempt one more, claimable no earlier
    /// than this from now.
    Hold(Option<Duration>),
    /// Move it aside, kept.
    Dead,
}

/// What `settle` does under `guarantee`.
pub(crate) fn action(guarantee: Guarantee, settle: Settle) -> Action {
    match (settle, guarantee) {
        (Settle::Handled, _) => Action::Spend(Settled::Spent),
        (Settle::Held { after }, _) => Action::Hold(after),
        (Settle::DeadLettered, _) => Action::Dead,
        (Settle::Unconfirmed, Guarantee::AtMostOnce) => Action::Spend(Settled::SpentUnconfirmed),
        (Settle::Unconfirmed, _) => Action::Hold(None),
    }
}

/// `guarantee`, if a queue can keep it: `exactly-once` is refused.
pub(crate) fn supported(guarantee: Guarantee) -> Result<Guarantee, QueueError> {
    match guarantee {
        Guarantee::ExactlyOnce => Err(QueueError::Unsupported {
            guarantee: guarantee.name().to_string(),
        }),
        kept => Ok(kept),
    }
}

/// `time` in nanoseconds since the Unix epoch: 0 before it, and at most
/// `u64::MAX`.
pub(crate) fn nanos(time: SystemTime) -> u64 {
    (time.duration_since(UNIX_EPOCH)).map_or(0, |since| {
        u64::try_from(since.as_nanos()).unwrap_or(u64::MAX)
    })
}

/// The time `nanos` after the Unix epoch.
pub(crate) fn time_of(nanos: u64) -> SystemTime {
    UNIX_EPOCH + Duration::from_nanos(nanos)
}

/// When an entry held at `now` for `after` may be claimed again: at once
/// (0) for none.
pub(crate) fn not_before(now: u64, after: Option<Duration>) -> u64 {
    after.map_or(0, |after| {
        now.saturating_add(u64::try_from(after.as_nanos()).unwrap_or(u64::MAX))
    })
}

#[cfg(test)]
#[path = "order.test.rs"]
mod tests;

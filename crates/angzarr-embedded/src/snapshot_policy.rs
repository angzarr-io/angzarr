//! How often the kernel stores the snapshot an aggregate's state offers: the
//! framework's storage policy, configured per aggregate
//! (docs/design/snapshots.md §1). Snapshots are never business data, so
//! business code never decides when one is taken: a state offers itself
//! with every answer ([`State::snapshot`](super::State::snapshot)), and
//! this decides which offers the kernel writes.
//!
//! - **Frequency**, per aggregate: a snapshot is written at a write's last
//!   event once at least `every` events have been written since the
//!   snapshot the write's load started from (since the stream's first
//!   event, for a load that started from none). Every write by default
//!   (`every` is 1); an aggregate may be given its own.
//! - **Retention** is the newest only, the default and the store's one
//!   policy: angzarr-ports' `SnapshotStore` keeps the snapshot written
//!   last, each write replacing the one before.
//!
//! A snapshot that is due is written with its events, in the step's one
//! write ([`angzarr_ports::Append::snapshot`]), so a store that refuses
//! it refuses the step. It is a cache still: one the load cannot use (its state type or rules version not the
//! registered ones: [`Catalog::snapshot_usable`](super::Catalog::snapshot_usable))
//! counts as none, so the next write that is due replaces it.

use std::collections::BTreeMap;
use std::num::NonZeroU64;

use angzarr_proto::v1::Snapshot;

/// The kernel's snapshot storage policy: how many events an aggregate's
/// stream gains between the snapshots written of it, by aggregate, with one
/// for every aggregate not named. The default writes one at every write.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SnapshotPolicy {
    every: NonZeroU64,
    aggregates: BTreeMap<String, NonZeroU64>,
}

/// The default policy: a snapshot at every write, of every aggregate.
pub(crate) static EVERY_WRITE: SnapshotPolicy = SnapshotPolicy::every_write();

/// The state a step's events leave its stream in, in snapshot form, as the
/// policy judged it before the step's write.
#[derive(Clone, Copy, Debug)]
pub(crate) struct StepState<'a> {
    /// The state, when the component offers one: what the state cache keeps
    /// once the write lands.
    pub(crate) snapshot: Option<&'a Snapshot>,
    /// Whether the policy says to store it with the step's events.
    due: bool,
}

impl<'a> StepState<'a> {
    /// No state offered: a step of no event, or a component with none.
    pub(crate) const NONE: StepState<'static> = StepState {
        snapshot: None,
        due: false,
    };

    /// The snapshot the step's write carries: the state, when it is due.
    pub(crate) fn stored(self) -> Option<&'a Snapshot> {
        self.snapshot.filter(|_| self.due)
    }
}

impl Default for SnapshotPolicy {
    fn default() -> Self {
        SnapshotPolicy::every_write()
    }
}

impl SnapshotPolicy {
    /// A snapshot at every write, of every aggregate: the default.
    pub const fn every_write() -> SnapshotPolicy {
        SnapshotPolicy {
            every: NonZeroU64::MIN,
            aggregates: BTreeMap::new(),
        }
    }

    /// A snapshot of every aggregate's stream once it has gained `events`
    /// events since its last.
    pub const fn every(events: NonZeroU64) -> SnapshotPolicy {
        SnapshotPolicy {
            every: events,
            aggregates: BTreeMap::new(),
        }
    }

    /// This policy, `aggregate`'s streams snapshotted once each has gained
    /// `events` events since its last, in place of the policy's own.
    pub fn aggregate(mut self, aggregate: impl Into<String>, events: NonZeroU64) -> SnapshotPolicy {
        self.aggregates.insert(aggregate.into(), events);
        self
    }

    /// How many events `aggregate`'s stream gains between its snapshots.
    pub fn events(&self, aggregate: &str) -> NonZeroU64 {
        self.aggregates
            .get(aggregate)
            .copied()
            .unwrap_or(self.every)
    }

    /// `snapshot`, the state a step's events leave its `aggregate` stream
    /// in, judged ([`SnapshotPolicy::due`]) before the step's write.
    pub(crate) fn judged<'a>(
        &self,
        aggregate: &str,
        since: Option<u64>,
        snapshot: Option<&'a Snapshot>,
    ) -> StepState<'a> {
        StepState {
            snapshot,
            due: snapshot.is_some_and(|s| self.due(aggregate, since, s.plain_sequence())),
        }
    }

    /// Whether a snapshot of an `aggregate` stream at `sequence`, a write's
    /// last event, is written, given the sequence of the snapshot the
    /// write's load started from (`None`: it started from none).
    fn due(&self, aggregate: &str, since: Option<u64>, sequence: u64) -> bool {
        let gained = match since {
            Some(since) => sequence.saturating_sub(since),
            None => sequence.saturating_add(1),
        };
        gained >= self.events(aggregate).get()
    }
}

#[cfg(test)]
#[path = "snapshot_policy.test.rs"]
mod tests;

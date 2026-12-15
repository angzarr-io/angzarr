//! A general point-to-point queue: writers put keyed entries, consumers
//! compete to claim them, and each claimed entry is settled once. Its shapes
//! are a pull bus feed's (angzarr-bus's `Feed`): [`Queue::try_next`] hands a
//! token and a [`Delivery`], and [`Queue::settle`] answers it with a
//! [`Settle`]. It shares a bus name only where it behaves as the bus does:
//! the feed's `next` waits for a delivery, and `try_next` never waits. It is
//! a separate interface all the same: nothing fans out, no consumer has a
//! position, and the queue has a [`Guarantee`].
//!
//! It depends on no angzarr crate (archlint's `spool-is-general`), so it can
//! move to rust-support whole.
//!
//! # The guarantee
//!
//! Fixed per queue: stamped in the queue's metadata when it is created, and
//! an open under another refused ([`QueueError::GuaranteeMismatch`]).
//!
//! | Guarantee | A claimed entry whose consumer died |
//! |---|---|
//! | [`Guarantee::AtLeastOnce`] | delivered again, first of its ordering key, its attempt one more |
//! | [`Guarantee::AtMostOnce`] | never sent again: handed as [`Next::Unconfirmed`], for the host to settle |
//! | [`Guarantee::ExactlyOnce`] | declared, refused ([`QueueError::Unsupported`]): never a panic, never another guarantee |
//!
//! # Settling
//!
//! | [`Settle`] | [`Guarantee::AtLeastOnce`] | [`Guarantee::AtMostOnce`] |
//! |---|---|---|
//! | `Handled` | spent, removed | spent, removed |
//! | `Held { after }` | back in its place, claimable no earlier than `after`, its attempt one more | the same: an entry never sent |
//! | `DeadLettered` | moved aside and kept, never delivered again | the same |
//! | `Unconfirmed` | held in place (the receiver drops a duplicate) | spent, and answered [`Settled::SpentUnconfirmed`]: the notice |
//!
//! # The order
//!
//! Each entry has a key (the receiver's dedupe id) and may have an ORDERING
//! KEY; the entries with none form one sequence of their own. Within an
//! ordering key, [`Queue::try_next`] hands entries strictly in the order they
//! were put, each a sequence number one more than the last put. An entry
//! claimed and not yet settled, or held until a time still to come, blocks
//! its ordering key (head of line); the other keys pass it, the oldest head
//! first. Several consumers may claim from one queue, and the blocking holds
//! across them. A leftover (a claim whose consumer died) is handed before
//! anything else.
//!
//! The time an entry carries, and the time `after` is counted from, are the
//! host's [`Clock`]'s; the order is never the clock's.
//!
//! # Backings
//!
//! - [`Maildir`]: a directory the host gives, through rust-support's
//!   [`file_system::Fs`]; its layout and its files are its own docs'.
//! - [`Memory`]: in one process, for tests and in-process use.
//!
//! A Maildir leaves files behind a process that dies (a put's scratch
//! file, a consumer's liveness lock file): [`Maildir::sweep`] removes them
//! when the host calls it. The memory queue leaves nothing behind a
//! consumer dropped, and has no sweep.
//!
//! Both pass the one conformance suite: `contract` and `queue_contract!`,
//! under the `contract` feature, for any backing's own tests.
//!
//! # Codecs
//!
//! An entry's body is stored as one JSON value, written and read by the
//! queue's [`Codec`]: [`Json`] (serde's own, for any
//! `M: Serialize + DeserializeOwned`) by default, and with the `proto-any`
//! feature [`AnyJson`], a `prost_types::Any` as proto3 JSON through a
//! descriptor pool the host gives. The envelope around it is versioned by
//! tidemark ([`envelope`]); how a body evolves is its codec's business.
//!
//! # The host is in control
//!
//! The crate reads no clock, environment or well-known path, and starts
//! nothing: the host gives the [`Clock`], the [`Fs`](file_system::Fs) and
//! the directory, and drives the futures, on its runtime or, in a short
//! synchronous program, with [`block_on`]. The Maildir's and the memory
//! queue's calls do their work when called and return a ready future, and
//! none waits on anything.
//!
//! # A held lock is busy
//!
//! The Maildir takes the queue's lock (a flock, held only for an open, a
//! put, a claim or a hold) and, at its first claim, its consumer's
//! liveness lock, each through rust-support's `file-lock`, tried once and
//! never waited for. One another holds answers [`QueueError::Busy`],
//! naming it, with nothing done: the host tries again on its own clock (a
//! timer on its runtime, the next turn of its loop), so no call stalls the
//! thread it runs on. The memory queue has no lock another can hold, and
//! never answers busy.
//!
//! # Dependencies
//!
//! - `coded-diagnostic`: every error is a coded diagnostic.
//! - `file-system`, `os`: every file operation, through the host's `Fs`.
//! - `file-lock`: the queue's lock and each consumer's liveness lock.
//! - `tidemark`: the envelope's and the metadata's versions.
//! - `serde`, `serde_json`: the envelope, and the default codec.
//! - `uuid`: a consumer's name, random, and a put's scratch file's.
//! - `prost-types`, `prost-reflect` (`proto-any` only): the `Any` codec.

#[cfg(feature = "proto-any")]
mod any;
mod block;
mod codec;
#[cfg(feature = "contract")]
pub mod contract;
pub mod envelope;
mod error;
mod maildir;
mod memory;
pub mod name;
mod order;
mod send;

use std::fmt;
use std::future::Future;
use std::time::{Duration, SystemTime};

use serde::{Deserialize, Serialize};

#[cfg(feature = "proto-any")]
pub use any::AnyJson;
pub use block::block_on;
pub use codec::{Codec, Json, Undecoded};
pub use error::{diagnostic_samples, QueueError, SweepError, Unreadable, EN_US, LOCALES};
pub use maildir::{Durability, Maildir, Swept, Token, BAD, CUR, DEAD, NEW, TMP};
pub use memory::{Memory, MemoryToken};
pub use send::{MaybeSend, MaybeSync};

/// What a queue promises of a claimed entry whose consumer died before it
/// was settled. Fixed when the queue is created.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum Guarantee {
    /// Delivered again: a receiver drops what it has seen, by the key.
    AtLeastOnce,
    /// Never sent twice: a claim spends the entry for every send but the
    /// one it hands, and a leftover is reported, never resent.
    AtMostOnce,
    /// Declared, and refused: no backing here can promise it.
    ExactlyOnce,
}

impl Guarantee {
    /// Its name, as the metadata and the errors spell it.
    pub fn name(self) -> &'static str {
        match self {
            Guarantee::AtLeastOnce => "at-least-once",
            Guarantee::AtMostOnce => "at-most-once",
            Guarantee::ExactlyOnce => "exactly-once",
        }
    }
}

/// The host's clock: what an entry's time is, and what a hold's `after`
/// counts from.
pub trait Clock: MaybeSend + MaybeSync {
    /// Now.
    fn now(&self) -> SystemTime;
}

/// One claimed entry, as [`Queue::try_next`] hands it.
#[derive(Clone, Debug, PartialEq)]
pub struct Delivery<M> {
    /// The receiver's dedupe id, as it was put.
    pub key: String,
    /// The sequence it is ordered in; `None`, the one sequence of entries
    /// put without one.
    pub ordering_key: Option<String>,
    /// How many times it was delivered before (a hold, or a redelivery
    /// after a crash, raises it by one).
    pub attempt: u32,
    /// Its place: one more than the entry put before it, in this queue.
    pub sequence: u64,
    /// When it was put, by the host's clock.
    pub time: SystemTime,
    /// What was put.
    pub body: M,
}

/// What [`Queue::try_next`] hands.
#[derive(Debug)]
pub enum Next<T, M> {
    /// An entry, claimed: deliver it, then settle it by its token.
    Delivery(T, Delivery<M>),
    /// [`Guarantee::AtMostOnce`]: an entry claimed by a consumer that died
    /// before settling it, so it may have arrived. It is never delivered
    /// again by the queue: settle it (`Unconfirmed` or `Handled` spends it;
    /// `Held`, for an entry the host knows was never sent, puts it back in
    /// its place). Until then it blocks its ordering key.
    Unconfirmed(T, Delivery<M>),
    /// A stored entry this build cannot read: moved aside and kept, never
    /// deleted, with why. Its ordering key goes on without it.
    Unreadable(Unreadable),
}

/// How a claimed entry is settled (angzarr-bus's `Settle`, and
/// `Unconfirmed`, the queue's own).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Settle {
    /// Delivered (the receiver applied it, or answered it a duplicate):
    /// spent, removed.
    Handled,
    /// Not delivered, worth trying again: back in its place, claimable no
    /// earlier than `after` from now (`None`: at once), its attempt one
    /// more. It still blocks its ordering key.
    Held {
        /// How long to hold it first.
        after: Option<Duration>,
    },
    /// Given up: moved aside and kept, never delivered again.
    DeadLettered,
    /// Sent, and it may or may not have arrived: [`Guarantee::AtMostOnce`]
    /// spends it ([`Settled::SpentUnconfirmed`]); [`Guarantee::AtLeastOnce`]
    /// holds it in place, as `Held { after: None }`.
    Unconfirmed,
}

/// What a settle did.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Settled {
    /// Spent: removed.
    Spent,
    /// Spent unconfirmed: the notice that an entry that may not have
    /// arrived will never be sent again.
    SpentUnconfirmed,
    /// Back in its place.
    Held,
    /// Moved aside and kept.
    DeadLettered,
}

/// A point-to-point queue of `M`.
pub trait Queue<M>: MaybeSend + MaybeSync {
    /// A claimed entry's handle, settled once.
    type Token: Clone + fmt::Debug + MaybeSend + MaybeSync;

    /// The queue's guarantee.
    fn guarantee(&self) -> Guarantee;

    /// Put `body` under `key`, in the sequence of `ordering_key`: its
    /// sequence number. Refused, nothing written: an empty key, an empty or
    /// too long ordering key, a body the codec cannot write, a lock held
    /// elsewhere ([`QueueError::Busy`]).
    fn put(
        &self,
        key: &str,
        ordering_key: Option<&str>,
        body: &M,
    ) -> impl Future<Output = Result<u64, QueueError>> + MaybeSend;

    /// The next entry, claimed: a leftover first, then, of the ordering
    /// keys not blocked, the head with the least sequence. `None` when
    /// nothing is claimable now: it waits neither for an entry nor for a
    /// lock ([`QueueError::Busy`], nothing claimed).
    fn try_next(
        &self,
    ) -> impl Future<Output = Result<Option<Next<Self::Token, M>>, QueueError>> + MaybeSend;

    /// Settle the entry `token` names, as [`Settle`] says. A token already
    /// settled, or of another consumer, is refused
    /// ([`QueueError::NotClaimed`]); a hold that finds a lock held
    /// elsewhere answers [`QueueError::Busy`], the entry still claimed.
    fn settle(
        &self,
        token: Self::Token,
        settle: Settle,
    ) -> impl Future<Output = Result<Settled, QueueError>> + MaybeSend;
}

#[cfg(test)]
#[path = "fixture.test.rs"]
mod fixture;

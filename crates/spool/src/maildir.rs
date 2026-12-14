//! [`Maildir`]: a queue in a directory the host gives, every file call
//! through the host's [`Fs`].
//!
//! | Path | What |
//! |---|---|
//! | `queue.json` | the metadata: the guarantee, stamped when the queue is created ([`envelope`](crate::envelope)) |
//! | `sequence` | the last sequence number given, in decimal |
//! | `lock` | the queue's lock (a flock): a put's sequence and landing, a claim, a hold |
//! | `consumers/<consumer>` | each consumer's liveness lock, held while it lives |
//! | `tmp/` | a put's file while it is written; never read |
//! | `new/` | the entries waiting, by [`name`](crate::name) |
//! | `cur/` | the entries claimed, each named for its claimant |
//! | `dead/` | the entries dead-lettered, kept |
//! | `bad/` | the files no entry this build reads, kept, never deleted |
//!
//! Each entry is one file of one JSON line, its envelope.
//!
//! - **A put** takes the lock, raises the sequence, writes `tmp/`, syncs
//!   the file, renames it into `new/` (never over a file) and syncs `new/`;
//!   then lets the lock go. Landing under the lock is what makes the
//!   sequence the order: no entry lands after a later one. The host may opt
//!   out of the syncs ([`Durability::Unsynced`]).
//! - **A claim** takes the lock, reads `cur/` (an entry of a living
//!   consumer blocks its ordering key; one whose consumer's liveness lock
//!   is free is a leftover, handed first) and `new/` (each ordering key's
//!   head, its `not before` passed), and renames the chosen entry into
//!   `cur/` under the consumer's name: atomic, so two consumers never hold
//!   one entry.
//! - **A settle** removes the entry (`Handled`, and `Unconfirmed` under
//!   at-most-once), renames it back into `new/` under its sequence with its
//!   attempt one more and its `not before` (`Held`, under the lock), or
//!   into `dead/` (`DeadLettered`).
//! - A file this build cannot read is moved to `bad/` and reported, never
//!   deleted.
//!
//! A consumer is a `Maildir` value: it takes its liveness lock at its first
//! claim and removes it when dropped. A consumer that dies (or is dropped)
//! holding claims leaves them in `cur/`, leftovers to the next claim of any
//! consumer.

use std::future::{ready, Future};
use std::marker::PhantomData;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use file_system::Fs;
use serde::de::DeserializeOwned;
use serde::Serialize;

use crate::{Clock, Codec, Guarantee, Json, MaybeSend, Next, Queue, QueueError, Settle, Settled};

/// A put's scratch directory: never read.
pub const TMP: &str = "tmp";
/// The entries waiting.
pub const NEW: &str = "new";
/// The entries claimed.
pub const CUR: &str = "cur";
/// The entries dead-lettered, kept.
pub const DEAD: &str = "dead";
/// The files no entry this build reads, kept.
pub const BAD: &str = "bad";

/// Whether a put syncs its file and `new/` before it returns.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Durability {
    /// Synced: an entry put survives a crash of the machine.
    #[default]
    Synced,
    /// Not synced: faster, and an entry put may be lost with the machine
    /// (never with the process alone).
    Unsynced,
}

/// A claimed entry's handle: its file's name in `cur/`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Token(String);

impl Token {
    /// Its file's name in `cur/`.
    pub fn name(&self) -> &str {
        &self.0
    }
}

/// A queue in a directory, as one consumer (and writer) holds it.
pub struct Maildir<M, C = Json> {
    fs: Arc<dyn Fs>,
    dir: PathBuf,
    guarantee: Guarantee,
    clock: Arc<dyn Clock>,
    codec: C,
    durability: Durability,
    body: PhantomData<fn() -> M>,
}

impl<M: Serialize + DeserializeOwned> Maildir<M, Json> {
    /// The queue in `dir` on `fs`, its bodies serde's JSON, its puts
    /// synced: created with `guarantee` if it is not there, else opened,
    /// refused unless it was created with `guarantee`. `exactly-once` is
    /// refused ([`QueueError::Unsupported`]) before anything is touched.
    pub fn open(
        fs: Arc<dyn Fs>,
        dir: impl Into<PathBuf>,
        guarantee: Guarantee,
        clock: Arc<dyn Clock>,
    ) -> Result<Self, QueueError> {
        Maildir::open_with(fs, dir, guarantee, clock, Json, Durability::Synced)
    }
}

impl<M, C: Codec<M>> Maildir<M, C> {
    /// [`Maildir::open`], its bodies through `codec`, its puts as
    /// `durability` says.
    pub fn open_with(
        fs: Arc<dyn Fs>,
        dir: impl Into<PathBuf>,
        guarantee: Guarantee,
        clock: Arc<dyn Clock>,
        codec: C,
        durability: Durability,
    ) -> Result<Self, QueueError> {
        let _ = (fs, dir.into(), guarantee, clock, codec, durability);
        unimplemented!("red: Maildir::open_with")
    }

    /// Its directory.
    pub fn dir(&self) -> &Path {
        &self.dir
    }
}

impl<M, C: Codec<M>> Maildir<M, C> {
    fn put_now(&self, key: &str, ordering_key: Option<&str>, body: &M) -> Result<u64, QueueError> {
        let Maildir {
            fs,
            clock,
            codec,
            durability,
            body: kind,
            ..
        } = self;
        let _ = (fs, clock, codec, durability, kind, key, ordering_key, body);
        unimplemented!("red: Maildir::put")
    }

    fn next_now(&self) -> Result<Option<Next<Token, M>>, QueueError> {
        unimplemented!("red: Maildir::next")
    }

    fn settle_now(&self, token: Token, settle: Settle) -> Result<Settled, QueueError> {
        let _ = (token, settle);
        unimplemented!("red: Maildir::settle")
    }
}

/// Each call does its file work when it is called, and its future is
/// ready: a Maildir waits on nothing but its lock.
impl<M: MaybeSend, C: Codec<M>> Queue<M> for Maildir<M, C> {
    type Token = Token;

    fn guarantee(&self) -> Guarantee {
        self.guarantee
    }

    fn put(
        &self,
        key: &str,
        ordering_key: Option<&str>,
        body: &M,
    ) -> impl Future<Output = Result<u64, QueueError>> + MaybeSend {
        ready(self.put_now(key, ordering_key, body))
    }

    fn next(&self) -> impl Future<Output = Result<Option<Next<Token, M>>, QueueError>> + MaybeSend {
        ready(self.next_now())
    }

    fn settle(
        &self,
        token: Token,
        settle: Settle,
    ) -> impl Future<Output = Result<Settled, QueueError>> + MaybeSend {
        ready(self.settle_now(token, settle))
    }
}

#[cfg(test)]
#[path = "maildir.test.rs"]
mod tests;

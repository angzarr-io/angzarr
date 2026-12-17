//! The change feed: what a store tells a follower about what changed. A
//! follower that keeps a view of many streams (a subscription's lanes, a
//! read model, a cache) must learn which streams a commit wrote without
//! listing and reading them all: [`Changes`] answers, for a cursor, the
//! streams touched since, each with its head now, and whether it was purged.
//!
//! **The cursor** ([`ChangeCursor`]) is opaque bytes a store makes and a
//! follower hands back: it names a position in that store's feed, and
//! nothing else (so it crosses a wire as it is). It stays valid for as long
//! as the store keeps the feed behind it (a store-defined retention, never
//! less than a thousand touches) and is the same store's: a cursor older
//! than the retention, from the future, from another store, or a backup's
//! restore, is not understood.
//!
//! **A cursor not understood is a [`Changed::Overflow`]**: the feed cannot say
//! what changed, so the follower lists the streams and reads their heads once
//! (a full scan, correctly slow) and carries on from the cursor the answer
//! gives. A follower never guesses, and a store never answers a cursor it
//! does not understand with a partial list.
//!
//! **Durability is the store's.** A store with persistence (SQLite)
//! keeps its feed as it keeps its events, or an overflow says it did
//! not: a follower never misses a commit silently across a reopen. A store
//! with none (the in-memory store) has no reopen and no restart; its feed is
//! as non-durable as its events, on purpose. A follower that outlives such a
//! store (a remote store, a coordinator that restarted) holds a cursor of a
//! feed that is gone: foreign, so an overflow, and it resyncs with a full
//! scan, correctly.
//!
//! **Distribution.** The feed is a read (`changed_since`), not a callback, so
//! a store held by a coordinator serves it over the wire as it serves a
//! read: a request of a cursor and a limit, an answer of changes and the next
//! cursor, long-polled or paired with a commit notification
//! ([`CommitNotify`](crate::CommitNotify), the doorbell) to wake a follower.
//! Locally the doorbell and the feed are the same store's. A store with no
//! feed has no `Changes`: a follower then scans in full, and says so (it
//! chooses that, explicitly, and is slower).
//!
//! The answer to a cursor is the streams touched after it, **each once, in
//! the order first touched**, with the **head as it is now** (so a stream
//! touched again since still appears once, at its latest head). A write that
//! lands no event (a position, an outbox entry, a refused write) touches no
//! stream.

use std::future::Future;

use angzarr_proto::v1::Cover;

use crate::{MaybeSend, MaybeSync, StoreError};

/// A position in a store's change feed: opaque bytes the store made, handed
/// back to [`Changes::changed_since`]. See the module.
#[derive(Clone, PartialEq, Eq, Hash, Debug, Default)]
pub struct ChangeCursor(Vec<u8>);

impl ChangeCursor {
    /// A cursor of exactly `bytes`: for a store's own use, or a wire's.
    pub fn from_bytes(bytes: Vec<u8>) -> ChangeCursor {
        ChangeCursor(bytes)
    }

    /// Its bytes.
    pub fn as_bytes(&self) -> &[u8] {
        &self.0
    }

    /// A cursor made of a store's `identity` and a `position` in its feed.
    pub fn at(identity: u64, position: u64) -> ChangeCursor {
        let mut bytes = identity.to_be_bytes().to_vec();
        bytes.extend(position.to_be_bytes());
        ChangeCursor(bytes)
    }

    /// The identity and position [`ChangeCursor::at`] made it of, if it is
    /// one.
    pub fn parts(&self) -> Option<(u64, u64)> {
        let identity = u64::from_be_bytes(self.0.get(..8)?.try_into().ok()?);
        let position = u64::from_be_bytes(self.0.get(8..16)?.try_into().ok()?);
        (self.0.len() == 16).then_some((identity, position))
    }
}

/// One stream a commit touched.
#[derive(Clone, PartialEq, Eq, Debug)]
pub struct StreamChange {
    /// The stream.
    pub stream: Cover,
    /// Its head now, as reading the stream returns it: the next sequence,
    /// 0 if it reads as no events. A purged stream keeps its tombstone, so
    /// its head is the one past it; an ended edition stream keeps its
    /// `EditionEnded`, so its head is the one past that.
    pub head: u64,
    /// Whether it was purged at some point since the cursor:
    /// a main stream's purge is a tombstone among the events a follower
    /// reads like any other, so this only says one landed.
    pub purged: bool,
}

/// What a store changed since a cursor.
#[derive(Clone, PartialEq, Eq, Debug)]
pub enum Changed {
    /// These streams were touched: each once, in the order first touched.
    /// No other stream was. `next` is where to ask again; an answer with no
    /// changes and a `next` equal to the cursor asked is "caught up". An
    /// answer may be shorter than everything touched (the limit asked): ask
    /// again from `next`.
    Streams {
        /// The streams touched.
        changes: Vec<StreamChange>,
        /// Where to continue from.
        next: ChangeCursor,
    },
    /// The cursor is not understood: read everything (list the streams,
    /// read their heads) and continue from `next`.
    Overflow {
        /// Where to continue from, once everything was read.
        next: ChangeCursor,
    },
}

impl Changed {
    /// Where to continue from.
    pub fn next(&self) -> &ChangeCursor {
        match self {
            Changed::Streams { next, .. } | Changed::Overflow { next } => next,
        }
    }
}

/// Opt-in: the streams a store's commits touched, since a cursor, through
/// any handle. See the module.
pub trait Changes: MaybeSend + MaybeSync {
    /// The feed's cursor now: what has been committed so far is before it.
    /// A follower reads this before it reads everything, so what is
    /// committed between is told again, never missed.
    fn changes_cursor(&self) -> impl Future<Output = Result<ChangeCursor, StoreError>> + MaybeSend;

    /// The streams touched after `since`, at most `limit` log entries'
    /// worth (at least 1), and the cursor to continue from; or an overflow if
    /// `since` is not understood.
    fn changed_since(
        &self,
        since: &ChangeCursor,
        limit: usize,
    ) -> impl Future<Output = Result<Changed, StoreError>> + MaybeSend;

    /// Everything the feed tells after `since`, as a follower reads it:
    /// asked `page` touches at a time ([`Changes::changed_since`]) until an
    /// answer is caught up (no changes), every answer's changes in order (a
    /// stream told in two answers is in both, the later at its later head)
    /// and the cursor after the last; or the overflow, as soon as an answer
    /// is one. A follower reads what it names, or everything on an overflow,
    /// and continues from `next`.
    fn changed_through(
        &self,
        since: &ChangeCursor,
        page: usize,
    ) -> impl Future<Output = Result<Changed, StoreError>> + MaybeSend {
        async move {
            let mut since = since.clone();
            let mut told = Vec::new();
            loop {
                let (changes, next) = match self.changed_since(&since, page).await? {
                    Changed::Streams { changes, next } => (changes, next),
                    overflow @ Changed::Overflow { .. } => return Ok(overflow),
                };
                since = next;
                if changes.is_empty() {
                    return Ok(Changed::Streams {
                        changes: told,
                        next: since,
                    });
                }
                told.extend(changes);
            }
        }
    }
}

/// A shared handle's feed is its store's: every call forwarded, so a host
/// that shares one store (its calls and its bus) follows one feed.
impl<T: Changes + ?Sized> Changes for std::sync::Arc<T> {
    fn changes_cursor(&self) -> impl Future<Output = Result<ChangeCursor, StoreError>> + MaybeSend {
        (**self).changes_cursor()
    }

    fn changed_since(
        &self,
        since: &ChangeCursor,
        limit: usize,
    ) -> impl Future<Output = Result<Changed, StoreError>> + MaybeSend {
        (**self).changed_since(since, limit)
    }

    fn changed_through(
        &self,
        since: &ChangeCursor,
        page: usize,
    ) -> impl Future<Output = Result<Changed, StoreError>> + MaybeSend {
        (**self).changed_through(since, page)
    }
}

/// How many touches a follower asks the feed for at a time
/// ([`Changes::changed_through`]).
pub const CHANGES_PAGE: usize = 1024;

/// Opt-in: where a follower of the feed keeps its place, by key, in the
/// store whose feed it follows: the bus's restart cursor (the owner's
/// amendment of decision 14.166; angzarr-project's `bus-interface.md`
/// §16.4, item 9), one per subscription, its name the key. A serve's
/// start reads what changed since the cursor kept, and keeps a later one
/// once nothing up to it is owed, so an event committed and never handed
/// before a crash is handed at the next start.
///
/// It is the store's operational state, kept beside positions, never an
/// event: a store with persistence keeps it as it keeps its feed, across
/// a reopen (SQLite's table `feed_cursors`). A cursor is the bytes the feed
/// made, kept and read back exactly; keeping one again under its key
/// replaces the last, and keeping one touches no stream (the feed tells
/// nothing of it). An export carries none: a cursor names one store's
/// feed, which an import's store does not have.
pub trait FeedCursors: MaybeSend + MaybeSync {
    /// The cursor kept under `key`; `None` if none was.
    fn feed_cursor(
        &self,
        key: &str,
    ) -> impl Future<Output = Result<Option<ChangeCursor>, StoreError>> + MaybeSend;

    /// Keep `cursor` under `key`, in place of the last.
    fn keep_feed_cursor(
        &self,
        key: &str,
        cursor: &ChangeCursor,
    ) -> impl Future<Output = Result<(), StoreError>> + MaybeSend;
}

/// A shared handle's cursors are its store's.
impl<T: FeedCursors + ?Sized> FeedCursors for std::sync::Arc<T> {
    fn feed_cursor(
        &self,
        key: &str,
    ) -> impl Future<Output = Result<Option<ChangeCursor>, StoreError>> + MaybeSend {
        (**self).feed_cursor(key)
    }

    fn keep_feed_cursor(
        &self,
        key: &str,
        cursor: &ChangeCursor,
    ) -> impl Future<Output = Result<(), StoreError>> + MaybeSend {
        (**self).keep_feed_cursor(key, cursor)
    }
}

#[cfg(all(test, feature = "memory", not(target_arch = "wasm32")))]
#[path = "changes.test.rs"]
mod tests;

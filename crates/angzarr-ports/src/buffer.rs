//! An ingester's buffer: the facts that its program handed in, until each is recorded where
//! it goes, and where each of its feeds stands (angzarr-project's `ingesters.md` §2 and §3).
//!
//! **A line** is what facts are sent in the order of: a feed, or, of a source that keeps its
//! own place, one target stream. It is named as a stream is ([`feed_line`], [`target_line`]),
//! with the ingester's name for the aggregate, and is none: it has no events.
//!
//! **The outbox's rules hold for it.** A fact's row is its entry too: it waits for one, the
//! ingester. It goes in the ingester's own [`Write`](crate::Write) that says
//! [`Pending::Buffer`](crate::Pending::Buffer), as an entry in the outbox does
//! ([`crate::outbox::step`]): sent, with the position that moves past it; failed, into its
//! dead letter, the only copy from then on.
//!
//! **What came in is known for a while** (`ingesters.md` §3): the [`FactKey`] of each fact is
//! written with it and outlives it, never with any of its content. A fact whose key the
//! ingester has is not taken in again, whichever line it is for. The key goes with age
//! ([`Ids`]), and with the fact's dead letter when that is thrown out
//! ([`DeadLetterStore::discard`](crate::DeadLetterStore::discard)).

use std::collections::BTreeSet;
use std::future::Future;

use angzarr_proto::ids::{compute_root, UuidError};

use angzarr_proto::uuid::Uuid;
use angzarr_proto::v1::Sequence;
use angzarr_proto::v1::{event_page, Cover, DeliveryOutcome, EventMeta, EventPage};
use angzarr_proto::v1::{ReferenceBook, RejectedFact};
use angzarr_proto::Any;
use prost::{Message as _, Name as _};

use crate::outbox::Backlog;
use crate::Slice;
use crate::{MaybeSend, MaybeSync, StoreError, StreamRef, Timestamp, Touched};
use std::sync::Arc;

/// Facts handed in, saved in one write or not at all ([`Buffer::take_in`]).
#[derive(Clone, Copy, Debug)]
pub enum TakeIn<'a> {
    /// Of a feed, with where it stands. It may be of no fact: then only the place moves.
    Feed(Line<'a>, Place<'a>),
    /// Of a source that keeps its own place: each line once.
    Unplaced(&'a [Line<'a>]),
}

/// Facts for the end of one line, in their order.
#[derive(Clone, Copy, Debug)]
pub struct Line<'a> {
    pub stream: StreamRef<'a>,
    /// Each made by [`fact_page`]; the store numbers them.
    pub facts: &'a [EventPage],
}

/// Where a feed stands, in its own form.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct Place<'a> {
    /// Where whoever hands in believes it to stand; none, if nothing was ever taken in.
    pub held: Option<&'a [u8]>,
    /// Where it stands after this.
    pub through: &'a [u8],
}

/// What an ingester knows a fact by: its type, by full name, and its id. Two facts of two
/// types from one record may share the record's id.
#[derive(Clone, PartialEq, Eq, PartialOrd, Ord, Debug)]
pub struct FactKey {
    pub type_name: String,
    pub id: Uuid,
}

/// The time that facts are taken in at, and how old a key may get, by the caller's clock.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct Ids {
    pub at: Timestamp,
    /// The ingester's keys of before this go, a few in each write that adds one, the oldest
    /// first. None: every key is kept for ever.
    pub forget_before: Option<Timestamp>,
}

/// How many old keys go in a write that adds `added`: more than it adds, or they would never
/// be gone, and few enough that no ingester waits for them.
pub fn forgotten_at_once(added: usize) -> usize {
    2 * added + 64
}

/// What became of facts handed in.
#[derive(Clone, Debug)]
pub enum TakenIn {
    /// They are saved, and the feed's place.
    Saved {
        /// Each line that got any, with its new facts, as a write says of a stream's events.
        touched: Vec<Touched>,
        /// Of each fact, line by line as they were handed in: `Applied`, it was taken in now,
        /// or `Duplicate`, its key was known, or came before in the same call.
        outcomes: Vec<DeliveryOutcome>,
    },
    /// Nothing is: the feed stands elsewhere, or nothing was ever taken in.
    Moved { stands: Option<Vec<u8>> },
}

/// Opt-in: the buffer of every ingester whose store this is.
///
/// A line's facts are numbered by one from 0, in the order that they are taken in, whoever
/// takes them in: its number goes on when it is empty, and is never given twice.
pub trait Buffer: MaybeSend + MaybeSync {
    /// Save what is handed in, and the feed's place with it, in one write: only if the feed
    /// still stands at [`Place::held`]. Of two copies that hand in at one place, one has
    /// [`TakenIn::Moved`].
    ///
    /// The key of each fact is saved in that write too. A fact whose key the ingester has is
    /// left out, and the feed's place moves on all the same: of two calls with one key at one
    /// moment, one takes the fact in. A fact without an id is always new.
    fn take_in(
        &self,
        taking: TakeIn<'_>,
        ids: Ids,
    ) -> impl Future<Output = Result<TakenIn, StoreError>> + MaybeSend;

    /// Where the feed of `line` stands; none, if nothing was ever taken in.
    fn feed_place(
        &self,
        line: StreamRef<'_>,
    ) -> impl Future<Output = Result<Option<Vec<u8>>, StoreError>> + MaybeSend;

    /// The facts of `line` with `from <= sequence < to` (`to` `None`: to the end), in order,
    /// and the number that its next one gets. One that is in its dead letter is among them,
    /// for it is given again from there; one that was sent is not. When the last was
    /// recorded is not said.
    fn buffered_facts(
        &self,
        line: StreamRef<'_>,
        from: u64,
        to: Option<u64>,
    ) -> impl Future<Output = Result<Slice, StoreError>> + MaybeSend;

    /// The lines of `ingester` with a fact in the buffer, as
    /// [`EventStore::open_streams`](crate::EventStore::open_streams) answers a hearer's.
    fn open_lines(
        &self,
        ingester: &str,
        after: Option<StreamRef<'_>>,
        limit: usize,
    ) -> impl Future<Output = Result<Vec<(Cover, u64)>, StoreError>> + MaybeSend;

    /// What each of `ingesters` has yet to send, as
    /// [`EventStore::backlog`](crate::EventStore::backlog) says of a hearer.
    fn buffer_backlog(
        &self,
        ingesters: &[&str],
    ) -> impl Future<Output = Result<Vec<Backlog>, StoreError>> + MaybeSend;
}

/// A shared handle's buffer is that of the store it holds.
impl<T: Buffer + ?Sized> Buffer for Arc<T> {
    fn take_in(
        &self,
        taking: TakeIn<'_>,
        ids: Ids,
    ) -> impl Future<Output = Result<TakenIn, StoreError>> + MaybeSend {
        (**self).take_in(taking, ids)
    }
    fn feed_place(
        &self,
        line: StreamRef<'_>,
    ) -> impl Future<Output = Result<Option<Vec<u8>>, StoreError>> + MaybeSend {
        (**self).feed_place(line)
    }
    fn buffered_facts(
        &self,
        line: StreamRef<'_>,
        from: u64,
        to: Option<u64>,
    ) -> impl Future<Output = Result<Slice, StoreError>> + MaybeSend {
        (**self).buffered_facts(line, from, to)
    }
    fn open_lines(
        &self,
        ingester: &str,
        after: Option<StreamRef<'_>>,
        limit: usize,
    ) -> impl Future<Output = Result<Vec<(Cover, u64)>, StoreError>> + MaybeSend {
        (**self).open_lines(ingester, after, limit)
    }
    fn buffer_backlog(
        &self,
        ingesters: &[&str],
    ) -> impl Future<Output = Result<Vec<Backlog>, StoreError>> + MaybeSend {
        (**self).buffer_backlog(ingesters)
    }
}

/// The line of `ingester`'s feed `feed`: its root is [`compute_root`] of the ingester and
/// `feed:` with the name (angzarr-project's `ingesters.md` §3), so that a store brought
/// into another finds the feed again.
///
/// # Errors
///
/// An ingester's name that no root can be derived under.
pub fn feed_line(ingester: &str, feed: &str) -> Result<Cover, UuidError> {
    line(ingester, &format!("feed:{feed}"))
}

/// The line of `ingester`'s facts for `target` that are of no feed: its root is
/// [`compute_root`] of the ingester and `stream:` with the target's aggregate and root.
///
/// # Errors
///
/// As [`feed_line`]'s.
pub fn target_line(ingester: &str, target: StreamRef<'_>) -> Result<Cover, UuidError> {
    let (aggregate, root) = (target.aggregate, target.root);
    line(ingester, &format!("stream:{aggregate}:{root}"))
}

fn line(ingester: &str, key: &str) -> Result<Cover, UuidError> {
    Ok(Cover {
        aggregate: ingester.to_string(),
        root: Some(compute_root(ingester, key)?),
        edition: None,
    })
}

/// `fact`, of `feed` (empty: of none), as a line holds it, under `meta`: when it was taken
/// in, and its correlation. The bytes are those of a dead letter's
/// [`RejectedFact`], which it is if its target refuses it.
pub fn fact_page(feed: &str, fact: ReferenceBook, meta: EventMeta) -> EventPage {
    let kept = RejectedFact {
        feed: feed.to_string(),
        fact: Some(fact),
    };
    EventPage {
        body: Some(event_page::Body::Event(Any {
            type_url: RejectedFact::type_url(),
            value: kept.encode_to_vec().into(),
        })),
        meta: Some(meta),
        ..EventPage::default()
    }
}

/// The fact in a page that [`fact_page`] made; none in any other.
pub fn fact_of(page: &EventPage) -> Option<RejectedFact> {
    let Some(event_page::Body::Event(event)) = &page.body else {
        return None;
    };
    if event.type_url != RejectedFact::type_url() {
        return None;
    }
    RejectedFact::decode(&event.value[..]).ok()
}

/// What the ingester knows the fact in `page` by; none, if it has no id.
pub fn key_of(page: &EventPage) -> Option<FactKey> {
    let fact = fact_of(page)?.fact?.page?;
    let type_url = fact.payload.unwrap_or_default().type_url;
    let type_name = type_url.rsplit('/').next().unwrap_or_default();
    Some(FactKey {
        type_name: type_name.to_string(),
        id: Uuid::try_from(&fact.fact_id?).ok()?,
    })
}

/// What `lines` hold that is `new`, each line's facts by themselves, and what became of each
/// fact. A key is taken out of `new` by the first fact that has it.
pub fn unknown(
    lines: &[Line<'_>],
    new: &mut BTreeSet<FactKey>,
) -> (Vec<Vec<EventPage>>, Vec<DeliveryOutcome>) {
    let mut outcomes = Vec::new();
    let mut is_new = |fact: &&EventPage| {
        let new = key_of(fact).is_none_or(|key| new.remove(&key));
        outcomes.push(match new {
            true => DeliveryOutcome::Applied,
            false => DeliveryOutcome::Duplicate,
        });
        new
    };
    let of = |line: &Line<'_>| line.facts.iter().filter(&mut is_new).cloned().collect();
    (lines.iter().map(of).collect(), outcomes)
}

/// `facts` numbered on from `first`, as a store keeps them.
pub fn numbered(facts: &[EventPage], first: u64) -> Vec<EventPage> {
    let at = |(sequence, page): (u64, &EventPage)| EventPage {
        sequence: Some(Sequence::at(sequence)),
        ..page.clone()
    };
    (first..).zip(facts).map(at).collect()
}

/// `facts`, those of a line that a store found in its buffer and in its dead letters, as
/// [`Buffer::buffered_facts`] answers them: those from `from` to `to`, in order.
pub fn slice(mut facts: Vec<EventPage>, (from, to): (u64, Option<u64>), next: u64) -> Slice {
    let asked = from..to.unwrap_or(u64::MAX);
    facts.retain(|fact| asked.contains(&fact.plain_sequence()));
    facts.sort_by_key(EventPage::plain_sequence);
    Slice {
        next_sequence: next,
        last_recorded_at: None,
        pages: facts,
    }
}

#[cfg(test)]
#[path = "buffer.test.rs"]
mod tests;

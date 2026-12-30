//! The outbox's rules, once for every store and with no I/O: who hears of an event, and
//! which entries a step makes and which go with it. What an entry is, and when a store
//! keeps and removes them, is the port's ([`EventStore`](crate::EventStore)).

use std::collections::{BTreeMap, BTreeSet};
use std::ops::Range;
use std::sync::Arc;

use angzarr_proto::v1::EventPage;

use crate::notify::Touched;
use crate::store::{EventStore, Write};
use crate::stream::StreamRef;
use crate::time::Timestamp;
use crate::StoreError;

/// How many events a write answers for each hearer ([`Written::waiting`]), lowest first.
/// For each, and not for the stream: after an hour without a broker the lowest of a stream
/// are all the broker's, and a handler would not see the event just saved.
///
/// [`Written::waiting`]: crate::Written::waiting
pub const WAITING_PAGE: usize = 64;

/// One who has to hear of an aggregate's events: a handler beside the store that
/// follows it, or what sends its events to a broker. A handler that follows several
/// aggregates is one for each.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct Hearer<'a> {
    /// What its entries are kept under: a handler's registered name, as its positions are.
    pub name: &'a str,
    pub aggregate: &'a str,
}

/// What waits for one hearer on the stream that was written.
#[derive(Clone, PartialEq, Eq, Debug)]
pub struct Waiting {
    pub hearer: String,
    /// The sequences, lowest first, at least one and at most [`WAITING_PAGE`]. As many as
    /// that: there may be more ([`EventStore::waiting`](crate::EventStore::waiting)).
    pub events: Vec<u64>,
}

/// What one hearer has yet to do ([`EventStore::backlog`](crate::EventStore::backlog)):
/// what waits for it, and what it failed on. An event is in one of the two at most.
#[derive(Clone, PartialEq, Eq, Debug, Default)]
pub struct Backlog {
    pub hearer: String,
    /// Its entries in the outbox.
    pub entries: u64,
    /// When the oldest of their events was recorded; none, where no event that waits
    /// says when it was.
    pub oldest: Option<Timestamp>,
    /// The dead letters kept for it.
    pub dead_letters: u64,
    /// When the event of the one kept longest failed first.
    pub oldest_dead_letter: Option<Timestamp>,
}

/// Once a write that is in `store`'s hand on `stream` has ended, whose answer was lost: a
/// write of nothing, by the component `by`, comes after it ([`Append`](crate::Append)). Who
/// looks for what it left has to wait for this, or may look too early.
///
/// # Errors
///
/// The store's.
pub async fn ended<S: EventStore>(
    store: &S,
    by: &str,
    stream: StreamRef<'_>,
) -> Result<(), StoreError> {
    let nothing = Write::append(by, stream, 0, &[]);
    let ended = store.write(nothing).await.map(drop);
    // The stream has events, or none.
    ended.or_else(|error| match error.first() {
        StoreError::Conflict { .. } => Ok(()),
        _ => Err(error),
    })
}

/// One for each of `hearers`, in their order, of what was `found` of them: nothing, of one
/// for whom there is nothing.
pub fn backlogs(hearers: &[&str], found: impl IntoIterator<Item = Backlog>) -> Vec<Backlog> {
    let mut found: BTreeMap<String, Backlog> = (found.into_iter())
        .map(|one| (one.hearer.clone(), one))
        .collect();
    let of = |hearer: &&str| {
        let none = || Backlog {
            hearer: hearer.to_string(),
            ..Backlog::default()
        };
        found.remove(*hearer).unwrap_or_else(none)
    };
    hearers.iter().map(of).collect()
}

impl Waiting {
    /// What the hearer is told of the write that `saved`: which event waits first, and
    /// those that were just saved, as far as the page names them. Behind a full page
    /// there may be others before them, and these are read first.
    pub fn told(&self, saved: &Touched) -> Touched {
        let named = |page: &&Arc<EventPage>| self.events.contains(&page.plain_sequence());
        Touched {
            stream: saved.stream.clone(),
            from: self.events.first().copied().unwrap_or(saved.from),
            head: saved.head,
            pages: saved.pages.iter().filter(named).cloned().collect(),
            causes: saved.causes.clone(),
        }
    }
}

/// The entries of one hearer for a run of a stream's events.
#[derive(Clone, PartialEq, Eq, Debug)]
pub struct Entries<'a> {
    pub stream: StreamRef<'a>,
    pub hearer: &'a str,
    pub events: Range<u64>,
}

/// What a write does to the outbox ([`step`]). A store that has a transaction makes it
/// there; one that has none removes only once the rest has landed.
#[derive(Clone, PartialEq, Eq, Debug, Default)]
pub struct Step<'a> {
    /// The entries that go.
    pub gone: Vec<Entries<'a>>,
    /// The entries that come, by hearer: they stay, whatever goes in the same write.
    pub made: Vec<Entries<'a>>,
    /// Those the write answers for, by name ([`Written::waiting`]); nobody, if it saves no
    /// event.
    ///
    /// [`Written::waiting`]: crate::Written::waiting
    pub asked: Vec<&'a str>,
}

/// What `write` does to the outbox, whatever the store holds.
pub fn step<'a>(write: &Write<'a>) -> Step<'a> {
    let own = |stream, events| Entries {
        stream,
        hearer: write.owner,
        events,
    };
    let marks = (write.marks.iter()).map(|mark| own(mark.stream, 0..mark.next));
    let failed = write.failure.iter();
    // The event's own: it stands past the position where a delete took those between.
    let failed = failed.map(|one| (one.stream, one.event.plain_sequence()));
    let failed = failed.map(|(stream, at)| own(stream, at..at + 1));
    let taken = (write.taken.iter()).map(|(stream, events)| own(*stream, events.clone()));
    let gone: Vec<_> = marks.chain(failed).chain(taken).collect();
    let Some(append) = write.events.filter(|events| !events.pages.is_empty()) else {
        return Step {
            gone,
            ..Step::default()
        };
    };
    Step {
        made: made(append.stream, append.pages, append.hearers),
        asked: names(append.stream, append.hearers).into_iter().collect(),
        gone,
    }
}

/// The entries that a delete's `tombstone` on `stream` has. Those of the events that it
/// removes go, whoever they are for.
pub fn of_tombstone<'a>(
    stream: StreamRef<'a>,
    tombstone: &EventPage,
    hearers: &[Hearer<'a>],
) -> Vec<Entries<'a>> {
    made(stream, std::slice::from_ref(tombstone), hearers)
}

/// Those of `hearers` who follow `stream`'s aggregate, each once.
fn names<'a>(stream: StreamRef<'_>, hearers: &[Hearer<'a>]) -> BTreeSet<&'a str> {
    let follow = hearers
        .iter()
        .filter(|one| one.aggregate == stream.aggregate);
    follow.map(|one| one.name).collect()
}

/// An entry for each of `pages`, which run on by one, and each who has to hear of it.
fn made<'a>(
    stream: StreamRef<'a>,
    pages: &[EventPage],
    hearers: &[Hearer<'a>],
) -> Vec<Entries<'a>> {
    let (Some(first), Some(last)) = (pages.first(), pages.last()) else {
        return Vec::new();
    };
    let events = first.plain_sequence()..last.plain_sequence() + 1;
    let entries = |hearer| Entries {
        stream,
        hearer,
        events: events.clone(),
    };
    names(stream, hearers).into_iter().map(entries).collect()
}

/// `rows`, an entry each, by hearer and lowest first, as a write answers them: a page for
/// each.
pub fn pages(rows: impl IntoIterator<Item = (String, u64)>) -> Vec<Waiting> {
    let mut waiting: Vec<Waiting> = Vec::new();
    for (hearer, sequence) in rows {
        match waiting.last_mut() {
            Some(one) if one.hearer == hearer => {
                if one.events.len() < WAITING_PAGE {
                    one.events.push(sequence);
                }
            }
            _ => waiting.push(Waiting {
                hearer,
                events: vec![sequence],
            }),
        }
    }
    waiting
}

#[cfg(test)]
#[path = "outbox.test.rs"]
mod tests;

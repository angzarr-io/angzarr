//! [`Buffered`]: the ingesters' facts and where their feeds stand, in memory. What goes is
//! [`crate::outbox`]'s to say.

use std::collections::btree_map::Entry;
use std::collections::{BTreeMap, BTreeSet};
use std::ops::Bound;

use angzarr_proto::v1::{Cover, EventPage};

use crate::buffer::{
    forgotten_at_once, key_of, numbered, unknown, FactKey, Ids, Line, TakeIn, TakenIn,
};
use crate::notify::Touched;
use crate::outbox::Entries;
use crate::store::{ExportRow, SeenFact};
use crate::stream::{cover, key, Key};
use crate::time::{StoredInstant as _, Timestamp};
use prost::Message as _;

/// A line: the number of its next fact, and where its feed stands.
#[derive(Clone, Default)]
struct Feed {
    next: u64,
    place: Option<Vec<u8>>,
}

/// Every line that ever got a fact or a place, and the facts that wait. No line of
/// `facts` is empty.
#[derive(Clone, Default)]
pub(super) struct Buffered {
    feeds: BTreeMap<Key, Feed>,
    facts: BTreeMap<Key, BTreeMap<u64, EventPage>>,
    /// What each ingester knows, and since when.
    seen: BTreeMap<(String, FactKey), Timestamp>,
}

impl Buffered {
    pub(super) fn is_empty(&self) -> bool {
        self.feeds.is_empty() && self.seen.is_empty()
    }

    pub(super) fn take_in(&mut self, taking: TakeIn<'_>, ids: Ids) -> TakenIn {
        let (lines, place) = match &taking {
            TakeIn::Feed(line, place) => (std::slice::from_ref(line), Some(place)),
            TakeIn::Unplaced(lines) => (*lines, None),
        };
        if let (Some(place), [line]) = (place, lines) {
            let k = key(line.stream);
            let stands = self.place(&k);
            if stands.as_deref() != place.held {
                return TakenIn::Moved { stands };
            }
            self.feeds.entry(k).or_default().place = Some(place.through.to_vec());
        }
        let (facts, outcomes) = unknown(lines, &mut self.learn(lines, ids));
        let lines = lines.iter().zip(&facts).map(|(line, facts)| Line {
            stream: line.stream,
            facts,
        });
        TakenIn::Saved {
            touched: lines.filter_map(|line| self.add(line)).collect(),
            outcomes,
        }
    }

    /// The keys of `lines` that were not known, and now are; and some that are old go.
    fn learn(&mut self, lines: &[Line<'_>], ids: Ids) -> BTreeSet<FactKey> {
        let mut new = BTreeSet::new();
        for line in lines {
            for known in line.facts.iter().filter_map(key_of) {
                let place = (line.stream.aggregate.to_string(), known.clone());
                if let Entry::Vacant(place) = self.seen.entry(place) {
                    place.insert(ids.at);
                    new.insert(known);
                }
            }
        }
        let own = lines.first().map(|line| line.stream.aggregate);
        if let (Some(before), Some(ingester), false) = (ids.forget_before, own, new.is_empty()) {
            let old = self.seen.iter().filter(|((of, _), _)| of == ingester);
            let old = old.filter(|(_, at)| **at < before);
            let mut old: Vec<_> = old.map(|(place, at)| (*at, place.clone())).collect();
            old.sort();
            for (_, place) in old.iter().take(forgotten_at_once(new.len())) {
                self.seen.remove(place);
            }
        }
        new
    }

    /// `ingester` knows `fact` no more.
    pub(super) fn forget(&mut self, ingester: &str, fact: FactKey) {
        self.seen.remove(&(ingester.to_string(), fact));
    }

    pub(super) fn put_seen(&mut self, seen: &SeenFact) {
        let place = (seen.ingester.clone(), seen.fact.clone());
        self.seen.insert(place, seen.at);
    }

    /// What every ingester knows, in its order.
    pub(super) fn seen(&self) -> impl Iterator<Item = ExportRow> + '_ {
        self.seen.iter().map(|((ingester, fact), at)| {
            ExportRow::SeenFact(SeenFact {
                ingester: ingester.clone(),
                fact: fact.clone(),
                at: *at,
            })
        })
    }

    /// The facts of `line` numbered on; none, of none.
    fn add(&mut self, line: Line<'_>) -> Option<Touched> {
        if line.facts.is_empty() {
            return None;
        }
        let k = key(line.stream);
        let feed = self.feeds.entry(k.clone()).or_default();
        let facts = numbered(line.facts, feed.next);
        feed.next += facts.len() as u64;
        let kept = facts
            .iter()
            .map(|fact| (fact.plain_sequence(), super::as_bytes(fact)));
        self.facts.entry(k).or_default().extend(kept);
        Some(Touched::wrote(line.stream.to_cover(), &facts))
    }

    /// `next` and `place` of `k`, as an import has them.
    pub(super) fn put_feed(&mut self, k: Key, next: u64, place: Option<Vec<u8>>) {
        self.feeds.insert(k, Feed { next, place });
    }

    /// `facts` of `k`, numbered, as an import has them.
    pub(super) fn put_facts(&mut self, k: Key, facts: &[EventPage]) {
        let kept = facts
            .iter()
            .map(|fact| (fact.plain_sequence(), super::as_bytes(fact)));
        self.facts.entry(k).or_default().extend(kept);
    }

    pub(super) fn place(&self, k: &Key) -> Option<Vec<u8>> {
        self.feeds.get(k)?.place.clone()
    }

    pub(super) fn next(&self, k: &Key) -> u64 {
        self.feeds.get(k).map_or(0, |feed| feed.next)
    }

    /// The facts of `k` from `from` on, that are in the buffer.
    pub(super) fn of(&self, k: &Key, from: u64) -> impl Iterator<Item = &EventPage> + '_ {
        let of_it = self.facts.get(k).into_iter();
        of_it.flat_map(move |facts| facts.range(from..).map(|(_, fact)| fact))
    }

    /// The hearer of a line is its ingester, and nobody else.
    pub(super) fn remove(&mut self, gone: &Entries<'_>) {
        let k = key(gone.stream);
        if gone.hearer != gone.stream.aggregate {
            return;
        }
        let Some(facts) = self.facts.get_mut(&k) else {
            return;
        };
        facts.retain(|sequence, _| !gone.events.contains(sequence));
        if facts.is_empty() {
            self.facts.remove(&k);
        }
    }

    /// `ingester`'s lines after `after` with a fact in the buffer.
    fn lines<'a>(
        &'a self,
        ingester: &'a str,
        after: Option<Key>,
    ) -> impl Iterator<Item = (&'a Key, &'a BTreeMap<u64, EventPage>)> + 'a {
        let after = after.map_or(Bound::Unbounded, Bound::Excluded);
        let lines = self.facts.range((after, Bound::Unbounded));
        lines.filter(move |((of, ..), _)| of == ingester)
    }

    /// Those, each with the number after its last fact's.
    pub(super) fn open<'a>(
        &'a self,
        ingester: &'a str,
        after: Option<Key>,
    ) -> impl Iterator<Item = (Cover, u64)> + 'a {
        let lines = self.lines(ingester, after);
        lines.filter_map(|(k, facts)| Some((cover(k), facts.last_key_value()?.0 + 1)))
    }

    /// When each fact of `ingester`'s was taken in, if it says so.
    pub(super) fn taken_in<'a>(
        &'a self,
        ingester: &'a str,
    ) -> impl Iterator<Item = Option<Timestamp>> + 'a {
        let facts = self
            .lines(ingester, None)
            .flat_map(|(_, facts)| facts.values());
        facts.map(|fact| Some(fact.meta.as_ref()?.recorded_at.as_ref()?.nearest()))
    }

    /// Every line.
    pub(super) fn keys(&self) -> impl Iterator<Item = &Key> {
        self.feeds.keys()
    }

    pub(super) fn export<'a>(&'a self, k: &'a Key) -> impl Iterator<Item = ExportRow> + 'a {
        let feed = self.feeds.get(k).map(|feed| ExportRow::Feed {
            stream: cover(k),
            next: feed.next,
            place: feed.place.clone(),
        });
        let facts = self.of(k, 0).map(|fact| ExportRow::Fact {
            stream: cover(k),
            sequence: fact.plain_sequence(),
            stored: fact.encode_to_vec(),
        });
        feed.into_iter().chain(facts)
    }
}

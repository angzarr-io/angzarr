//! [`Outbox`]: who has yet to have which event, in memory. What comes and goes is
//! [`crate::outbox`]'s to say.

use std::collections::{BTreeMap, BTreeSet};
use std::ops::Bound;

use angzarr_proto::v1::Cover;

use crate::outbox::Entries;
use crate::stream::{cover, key, Key};

/// The entries, by hearer, then by stream in its order. None of them is empty.
#[derive(Clone, Default)]
pub(super) struct Outbox {
    waiting: BTreeMap<String, BTreeMap<Key, BTreeSet<u64>>>,
}

impl Outbox {
    /// Kept, not doubled, if they are there already.
    pub(super) fn add(
        &mut self,
        Entries {
            stream,
            hearer,
            events,
        }: &Entries<'_>,
    ) {
        let streams = self.waiting.entry((*hearer).to_string()).or_default();
        let of_it = streams.entry(key(*stream)).or_default();
        of_it.extend(events.clone());
    }

    pub(super) fn remove(
        &mut self,
        Entries {
            stream,
            hearer,
            events,
        }: &Entries<'_>,
    ) {
        let Some(streams) = self.waiting.get_mut(*hearer) else {
            return;
        };
        let k = key(*stream);
        if let Some(of_it) = streams.get_mut(&k) {
            of_it.retain(|sequence| !events.contains(sequence));
            if of_it.is_empty() {
                streams.remove(&k);
            }
        }
        if streams.is_empty() {
            self.waiting.remove(*hearer);
        }
    }

    /// Whoever they are for.
    #[cfg(feature = "delete")]
    pub(super) fn remove_all(
        &mut self,
        stream: crate::StreamRef<'_>,
        events: &std::ops::Range<u64>,
    ) {
        let hearers: Vec<String> = self.waiting.keys().cloned().collect();
        for hearer in &hearers {
            let events = events.clone();
            self.remove(&Entries {
                stream,
                hearer,
                events,
            });
        }
    }

    /// What waits for `hearer` on `k` from `from` on, lowest first.
    pub(super) fn of(&self, k: &Key, hearer: &str, from: u64) -> impl Iterator<Item = u64> + '_ {
        let of_it = self.waiting.get(hearer).and_then(|streams| streams.get(k));
        of_it
            .into_iter()
            .flat_map(move |of_it| of_it.range(from..).copied())
    }

    /// Every entry of `hearer`'s: its stream, and its event.
    pub(super) fn for_one(&self, hearer: &str) -> impl Iterator<Item = (&Key, u64)> + '_ {
        let streams = self.waiting.get(hearer).into_iter().flatten();
        streams.flat_map(|(k, of_it)| of_it.iter().map(move |sequence| (k, *sequence)))
    }

    /// Every entry of `k`, by hearer.
    pub(super) fn on<'a>(&'a self, k: &'a Key) -> impl Iterator<Item = (&'a String, u64)> + 'a {
        let hearers = self.waiting.iter();
        hearers.flat_map(move |(hearer, streams)| {
            let of_it = streams.get(k).into_iter().flatten();
            of_it.map(move |sequence| (hearer, *sequence))
        })
    }

    /// `hearer`'s streams after `after`, each with the sequence after its last.
    pub(super) fn open(
        &self,
        hearer: &str,
        after: Option<Key>,
    ) -> impl Iterator<Item = (Cover, u64)> + '_ {
        let after = after.map_or(Bound::Unbounded, Bound::Excluded);
        let streams = self.waiting.get(hearer).into_iter();
        let streams =
            streams.flat_map(move |streams| streams.range((after.clone(), Bound::Unbounded)));
        streams.filter_map(|(k, of_it)| Some((cover(k), of_it.last()? + 1)))
    }
}

//! The outbox's checks, each run against a store whose outbox is broken on purpose:
//! [`Leaky`], a `MemoryStore` for all but the outbox, which it keeps itself as the shared
//! rules say ([`rules::step`]), with one thing wrong.

use std::collections::BTreeSet;
use std::sync::{Arc, Mutex};

use angzarr_ports::contract;
use angzarr_ports::memory::MemoryStore;
use angzarr_ports::outbox::{self as rules, Entries, Step};
use angzarr_ports::{
    angzarr_proto::v1::Cover, Append, Backlog, Begun, DeadLetterStore, EventStore, Export,
    ExportRow, Hearer, Import, ImportRow, Imported, Letter, LetterId, Mark, PositionKey,
    PositionStore, Slice, SnapshotStore, Standing, Start, Store, StoreError, StoredInstant as _,
    StreamRef, Timestamp, Uuid, Waiting, Write, Written, WAITING_PAGE,
};
#[cfg(feature = "delete")]
use angzarr_ports::{angzarr_proto::v1::EventMeta, Delete};

use super::{bug_caught, caught, honest_passed, run, Owned};

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Bug {
    /// None: every check passes it.
    Honest,
    // ---- entries that come
    /// An event has no entry.
    KeepsNone,
    /// An event waits for hearers of every aggregate.
    IgnoresTheAggregate,
    /// A refused write leaves its entries.
    RefusedWriteKeeps,
    /// An entry says nothing of its stream's edition.
    IgnoresEditions,
    /// Two hearers are one but for the case of a letter.
    IgnoresCase,
    // ---- entries that go
    /// Only the first position of a write, and the first run taken, takes entries.
    FirstAloneTakes,
    /// A position takes everybody's entries.
    MoveTakesEveryones,
    /// A position takes none.
    MoveTakesNone,
    /// A position that did not move takes its entries.
    RefusedMoveTakes,
    /// A write takes the entries of whoever is not named in it.
    TakesWhatIsNotNamed,
    /// An entry taken takes those below it.
    TakesAllBelow,
    /// An entry taken moves the position past it.
    TakenMovesThePosition,
    /// A dead letter's event keeps its entry.
    DeadLetterKeepsItsEntry,
    /// A dead letter takes the entries behind it.
    DeadLetterTakesAllBehind,
    #[cfg(feature = "delete")]
    /// A delete keeps the entries of the events it removes.
    DeleteTakesNone,
    #[cfg(feature = "delete")]
    /// A delete takes the entries of those alone who hear of it.
    DeleteTakesTheNamed,
    #[cfg(feature = "delete")]
    /// Nobody hears of a delete.
    DeleteIsUnheard,
    #[cfg(feature = "delete")]
    /// A delete that finds the stream deleted already takes what waits.
    RepeatedDeleteTakes,
    // ---- what is read
    /// A write answers its own events alone.
    AnswersItsOwnAlone,
    /// A write answers what waits highest first.
    AnswersHighestFirst,
    /// A write answers one page for the stream.
    AnswersAPageForTheStream,
    /// A write answers what waits on every stream.
    AnswersEveryStream,
    /// A write answers a dead letter's event among the rest.
    AnswersDeadLetters,
    /// A write that saves no event answers too.
    AnswersWithNoEvent,
    /// A page begins with the lowest that waits, wherever it is to begin.
    PageIgnoresFrom,
    /// A page holds all that waits.
    PageIgnoresLimit,
    /// The open streams begin with the first, wherever they are to begin.
    OpenIgnoresAfter,
    /// A stream is open at its lowest event, not after its last.
    OpenAtItsLowest,
    /// The backlog counts the streams on which something waits.
    BacklogCountsStreams,
    /// The backlog says nothing of a hearer for whom nothing waits.
    BacklogOmitsTheIdle,
    /// The backlog's oldest is the lowest by stream, not by time.
    BacklogIsAsOldAsItsFirst,
    /// The backlog's oldest is the youngest.
    BacklogIsAsOldAsItsYoungest,
    /// The backlog has no age while an event without a time waits.
    BacklogHasNoAgeByOne,
    /// The backlog leaves an event without a time out.
    BacklogOmitsTheUntimed,
    /// The backlog counts a dead letter's event among those that wait too.
    BacklogCountsTheDeadTwice,
    /// The backlog leaves out the events that are given again.
    BacklogOmitsGivenAgain,
    /// The backlog's oldest dead letter is the one that failed the longest ago.
    BacklogOfTheEarliestFailure,
    /// The backlog's dead letters are everybody's.
    BacklogOfEveryonesLetters,
    // ---- import
    /// An import drops the entries.
    ImportDropsEntries,
    /// An import makes an entry for each event.
    ImportMakesEntries,
    /// An import takes an entry twice.
    ImportTakesOneTwice,
    /// An import takes an entry whose event is missing.
    ImportTakesWhatIsMissing,
}

/// An entry: its hearer, its stream in the streams' order, its event.
type Entry = (String, (String, Option<String>, [u8; 16]), u64);

fn entry(stream: StreamRef<'_>, hearer: &str, sequence: u64) -> Entry {
    let edition = stream.edition.map(str::to_string);
    let stream = (
        stream.aggregate.to_string(),
        edition,
        stream.root.into_bytes(),
    );
    (hearer.to_string(), stream, sequence)
}

fn stream_of(entry: &Entry) -> Owned {
    let (aggregate, edition, root) = entry.1.clone();
    Owned(aggregate, edition, Uuid::from_bytes(root))
}

struct Leaky {
    inner: MemoryStore,
    bug: Bug,
    kept: Arc<Mutex<BTreeSet<Entry>>>,
}

fn leaky(bug: Bug) -> Leaky {
    Leaky {
        inner: MemoryStore::new(),
        bug,
        kept: Arc::default(),
    }
}

impl Leaky {
    fn is(&self, bug: Bug) -> bool {
        self.bug == bug
    }

    /// What it keeps the entries of `hearer` on `stream` under.
    fn kept_under<'a>(&self, stream: StreamRef<'a>, hearer: &str) -> (StreamRef<'a>, String) {
        let edition = stream.edition.filter(|_| !self.is(Bug::IgnoresEditions));
        let hearer = match self.is(Bug::IgnoresCase) {
            true => hearer.to_lowercase(),
            false => hearer.to_string(),
        };
        (StreamRef { edition, ..stream }, hearer)
    }

    fn add(&self, entries: &Entries<'_>) {
        let (stream, hearer) = self.kept_under(entries.stream, entries.hearer);
        let added = (entries.events.clone()).map(|sequence| entry(stream, &hearer, sequence));
        self.kept.lock().unwrap().extend(added);
    }

    fn remove(&self, gone: impl Fn(&Entry) -> bool) {
        self.kept.lock().unwrap().retain(|entry| !gone(entry));
    }

    /// What waits for `hearer` on `stream`.
    fn of(&self, stream: StreamRef<'_>, hearer: &str) -> Vec<u64> {
        let (stream, hearer) = self.kept_under(stream, hearer);
        let kept = self.kept.lock().unwrap();
        let of_it = kept.iter().filter(|(name, ..)| *name == hearer);
        let of_it = of_it.filter(|entry| stream_of(entry).get() == stream);
        of_it.map(|(.., sequence)| *sequence).collect()
    }

    /// The hearers as the bug sees them.
    fn bent_hearers<'a>(&self, stream: StreamRef<'a>, hearers: &[Hearer<'a>]) -> Vec<Hearer<'a>> {
        let mut bent = hearers.to_vec();
        for hearer in &mut bent {
            if self.is(Bug::IgnoresTheAggregate) {
                hearer.aggregate = stream.aggregate;
            }
        }
        bent.retain(|_| !self.is(Bug::KeepsNone));
        bent
    }

    /// What of `write`'s step goes, as the bug bends it.
    fn bent_gone(&self, write: &Write<'_>, step: &Step<'_>) {
        for (at, gone) in step.gone.iter().enumerate() {
            let failure = at == write.marks.len() && write.failure.is_some();
            let taken = at >= write.marks.len() && !failure;
            let mut events = gone.events.clone();
            match self.bug {
                Bug::MoveTakesNone if !taken && !failure => continue,
                Bug::DeadLetterKeepsItsEntry if failure => continue,
                Bug::DeadLetterTakesAllBehind if failure => events.end = u64::MAX,
                Bug::TakesAllBelow if taken => events.start = 0,
                Bug::FirstAloneTakes if at != 0 && !failure => continue,
                _ => {}
            }
            let (stream, hearer) = self.kept_under(gone.stream, gone.hearer);
            self.remove(|one| {
                let of_it = one.0 == hearer || self.is(Bug::MoveTakesEveryones);
                of_it && stream_of(one).get() == stream && events.contains(&one.2)
            });
        }
    }

    /// `step` made, as the bug bends it.
    fn kept_by(&self, write: &Write<'_>, step: &Step<'_>) {
        self.bent_gone(write, step);
        if let (Bug::TakesWhatIsNotNamed, Some(events)) = (self.bug, write.events) {
            let named = |name: &str| events.hearers.iter().any(|one| one.name == name);
            self.remove(|one| stream_of(one).get() == events.stream && !named(&one.0));
        }
        step.made.iter().for_each(|made| self.add(made));
    }

    /// What `write` answers, as the bug bends it.
    async fn answered(&self, write: &Write<'_>, step: &Step<'_>) -> Vec<Waiting> {
        let mut rows = Vec::new();
        let on = write.events.map(|events| events.stream);
        let mut asked: BTreeSet<&str> = step.asked.iter().copied().collect();
        if self.is(Bug::AnswersWithNoEvent) {
            let named = write.events.map_or(&[][..], |events| events.hearers);
            asked.extend(named.iter().map(|one| one.name));
        }
        for hearer in asked {
            let mut of_it: Vec<u64> = on.map_or(Vec::new(), |on| self.of(on, hearer));
            match self.bug {
                Bug::AnswersItsOwnAlone => {
                    of_it.retain(|at| step.made.iter().any(|made| made.events.contains(at)));
                }
                Bug::AnswersEveryStream => {
                    let kept = self.kept.lock().unwrap();
                    of_it.extend(kept.iter().filter(|one| one.0 == hearer).map(|one| one.2));
                }
                Bug::AnswersDeadLetters => {
                    let letters = self.inner.letters(Some(hearer), on, None, 9).await.unwrap();
                    of_it.extend(letters.iter().map(|one| one.event.plain_sequence()));
                }
                _ => {}
            }
            of_it.sort_unstable();
            if self.is(Bug::AnswersHighestFirst) {
                of_it.reverse();
            }
            rows.extend(of_it.into_iter().map(|at| (hearer.to_string(), at)));
        }
        if self.is(Bug::AnswersAPageForTheStream) {
            rows.sort_by_key(|row| row.1);
            rows.truncate(WAITING_PAGE);
            rows.sort();
        }
        rules::pages(rows)
    }

    /// What a refused write does all the same, as the bug has it.
    fn despite_refusal(&self, write: &Write<'_>, step: &Step<'_>) {
        match self.bug {
            Bug::RefusedWriteKeeps => step.made.iter().for_each(|made| self.add(made)),
            Bug::RefusedMoveTakes => self.bent_gone(write, step),
            _ => {}
        }
    }
}

impl EventStore for Leaky {
    async fn write(&self, write: Write<'_>) -> Result<Written, StoreError> {
        let named = write.events.map_or(&[][..], |events| events.hearers);
        let hearers = match write.events {
            Some(events) => self.bent_hearers(events.stream, named),
            None => Vec::new(),
        };
        let hearers = &hearers[..];
        let events = write.events.map(|events| Append { hearers, ..events });
        let write = Write { events, ..write };
        let step = rules::step(&write);
        let unheard = write.events.map(|events| Append {
            hearers: &[],
            ..events
        });
        let written = self.inner.write(Write {
            events: unheard,
            taken: &[],
            ..write
        });
        let written = match written.await {
            Ok(written) => written,
            Err(refused) => {
                self.despite_refusal(&write, &step);
                return Err(refused);
            }
        };
        self.kept_by(&write, &step);
        if let (Bug::TakenMovesThePosition, [(stream, events)]) = (self.bug, write.taken) {
            let marks = [Mark {
                stream: *stream,
                expected: self.position(at(write.owner, *stream)).await?,
                next: events.end,
            }];
            self.inner.write(Write::marks(write.owner, &marks)).await?;
        }
        Ok(Written {
            waiting: self.answered(&write, &step).await,
            ..written
        })
    }

    async fn read(
        &self,
        stream: StreamRef<'_>,
        from: u64,
        to: Option<u64>,
    ) -> Result<Slice, StoreError> {
        self.inner.read(stream, from, to).await
    }

    async fn find_command(
        &self,
        stream: StreamRef<'_>,
        id: Uuid,
    ) -> Result<Vec<angzarr_ports::angzarr_proto::v1::EventPage>, StoreError> {
        self.inner.find_command(stream, id).await
    }

    async fn probe(&self) -> Result<(), StoreError> {
        self.inner.probe().await
    }

    async fn covers(&self, aggregate: &str) -> Result<Vec<Cover>, StoreError> {
        self.inner.covers(aggregate).await
    }

    async fn waiting(
        &self,
        stream: StreamRef<'_>,
        hearer: &str,
        from: u64,
        limit: usize,
    ) -> Result<Vec<u64>, StoreError> {
        let mut of_it = self.of(stream, hearer);
        of_it.retain(|sequence| *sequence >= from || self.is(Bug::PageIgnoresFrom));
        if !self.is(Bug::PageIgnoresLimit) {
            of_it.truncate(limit);
        }
        Ok(of_it)
    }

    async fn open_streams(
        &self,
        hearer: &str,
        after: Option<StreamRef<'_>>,
        limit: usize,
    ) -> Result<Vec<(Cover, u64)>, StoreError> {
        let after = after.filter(|_| !self.is(Bug::OpenIgnoresAfter));
        let after = after.map(|after| entry(after, hearer, u64::MAX));
        let kept = self.kept.lock().unwrap();
        let (_, hearer) = self.kept_under(StreamRef::main("", Uuid::nil()), hearer);
        let of_it = kept.iter().filter(|one| one.0 == hearer);
        let mut open: Vec<(Cover, u64)> = Vec::new();
        for one in of_it.filter(|one| after.as_ref().is_none_or(|after| *one > after)) {
            let stream = stream_of(one).get().to_cover();
            match open.last_mut() {
                Some((of, _)) if *of == stream && self.is(Bug::OpenAtItsLowest) => {}
                Some((of, next)) if *of == stream => *next = one.2 + 1,
                _ => open.push((stream, one.2 + 1)),
            }
        }
        open.truncate(limit);
        Ok(open)
    }

    async fn backlog(&self, hearers: &[&str]) -> Result<Vec<Backlog>, StoreError> {
        let mut backlogs = Vec::new();
        for hearer in hearers {
            let one = Backlog {
                hearer: hearer.to_string(),
                ..self.waits(hearer).await?
            };
            backlogs.push(self.with_dead_letters(one).await?);
        }
        if self.is(Bug::BacklogOmitsTheIdle) {
            backlogs.retain(|one| one.entries > 0);
        }
        Ok(backlogs)
    }
}

impl Leaky {
    /// How many entries `hearer` has, and the oldest, as the bug sees them.
    async fn waits(&self, hearer: &str) -> Result<Backlog, StoreError> {
        let kept = self.kept.lock().unwrap().clone();
        let mut times = Vec::new();
        let mut streams = BTreeSet::new();
        for one in kept.iter().filter(|one| one.0 == hearer) {
            let of = stream_of(one);
            let read = self.inner.read(of.get(), one.2, Some(one.2 + 1)).await?;
            let meta = read.pages.first().and_then(|page| page.meta.clone());
            times.push(
                meta.and_then(|meta| meta.recorded_at)
                    .map(|at| at.nearest()),
            );
            streams.insert(one.1.clone());
        }
        let timed = || times.iter().flatten().copied();
        let oldest = match self.bug {
            Bug::BacklogIsAsOldAsItsFirst => timed().next(),
            Bug::BacklogIsAsOldAsItsYoungest => timed().max(),
            Bug::BacklogHasNoAgeByOne if times.contains(&None) => None,
            _ => timed().min(),
        };
        let entries = match self.bug {
            Bug::BacklogCountsStreams => streams.len(),
            Bug::BacklogOmitsTheUntimed => timed().count(),
            _ => times.len(),
        };
        Ok(Backlog {
            entries: entries as u64,
            oldest,
            ..Backlog::default()
        })
    }

    /// `backlog`, and its hearer's dead letters, as the bug sees them.
    async fn with_dead_letters(&self, backlog: Backlog) -> Result<Backlog, StoreError> {
        let of = Some(&*backlog.hearer).filter(|_| !self.is(Bug::BacklogOfEveryonesLetters));
        let letters = self.inner.letters(of, None, None, usize::MAX).await?;
        let twice = match self.is(Bug::BacklogCountsTheDeadTwice) {
            true => letters.len() as u64,
            false => 0,
        };
        let oldest_dead_letter = match self.bug {
            Bug::BacklogOfTheEarliestFailure => letters.iter().map(|one| one.failure.at).min(),
            _ => letters.first().map(|one| one.failure.at),
        };
        let mut given = self.letters_given_again(of, None, None, usize::MAX).await?;
        given.retain(|_| !self.is(Bug::BacklogOmitsGivenAgain));
        let since = given.iter().filter_map(|one| one.again);
        Ok(Backlog {
            entries: backlog.entries + twice + given.len() as u64,
            oldest: backlog.oldest.into_iter().chain(since).min(),
            dead_letters: letters.len() as u64,
            oldest_dead_letter,
            ..backlog
        })
    }
}

fn at<'a>(handler: &'a str, stream: StreamRef<'a>) -> PositionKey<'a> {
    PositionKey { handler, stream }
}

impl SnapshotStore for Leaky {
    async fn read_snapshot(
        &self,
        stream: StreamRef<'_>,
    ) -> Result<Option<angzarr_ports::angzarr_proto::v1::Snapshot>, StoreError> {
        self.inner.read_snapshot(stream).await
    }
}

impl PositionStore for Leaky {
    async fn position(&self, key: PositionKey<'_>) -> Result<u64, StoreError> {
        self.inner.position(key).await
    }

    async fn start(&self, start: Start<'_>) -> Result<Begun, StoreError> {
        self.inner.start(start).await
    }

    async fn note_compensation(
        &self,
        key: PositionKey<'_>,
        position: u64,
    ) -> Result<(), StoreError> {
        self.inner.note_compensation(key, position).await
    }

    async fn standing(&self, key: PositionKey<'_>) -> Result<Standing, StoreError> {
        self.inner.standing(key).await
    }
}

impl Store for Leaky {
    fn runtime_store(&self) -> &impl angzarr_ports::RuntimeStore {
        self.inner.runtime_store()
    }
}

impl DeadLetterStore for Leaky {
    async fn letters(
        &self,
        handler: Option<&str>,
        stream: Option<StreamRef<'_>>,
        after: Option<LetterId>,
        limit: usize,
    ) -> Result<Vec<Letter>, StoreError> {
        self.inner.letters(handler, stream, after, limit).await
    }

    async fn letters_given_again(
        &self,
        handler: Option<&str>,
        stream: Option<StreamRef<'_>>,
        after: Option<LetterId>,
        limit: usize,
    ) -> Result<Vec<Letter>, StoreError> {
        let given = self
            .inner
            .letters_given_again(handler, stream, after, limit);
        given.await
    }

    async fn give_again(&self, id: LetterId, at: Timestamp) -> Result<bool, StoreError> {
        self.inner.give_again(id, at).await
    }

    async fn discard(&self, id: LetterId, forgets: bool) -> Result<bool, StoreError> {
        self.inner.discard(id, forgets).await
    }
}

#[cfg(feature = "delete")]
impl Delete for Leaky {
    async fn delete(
        &self,
        stream: StreamRef<'_>,
        expected: u64,
        meta: &EventMeta,
        hearers: &[Hearer<'_>],
    ) -> Result<u64, StoreError> {
        let removed = self.inner.delete(stream, expected, meta, &[]).await?;
        if removed == 0 && !self.is(Bug::RepeatedDeleteTakes) {
            return Ok(removed);
        }
        let named = |name: &str| hearers.iter().any(|one| one.name == name);
        self.remove(|one| {
            let of_it = !self.is(Bug::DeleteTakesTheNamed) || named(&one.0);
            stream_of(one).get() == stream && of_it && !self.is(Bug::DeleteTakesNone)
        });
        let tombstone = angzarr_ports::tombstone::page(expected, meta.clone());
        let heard = removed > 0 && !self.is(Bug::DeleteIsUnheard);
        if heard {
            let made = rules::of_tombstone(stream, &tombstone, hearers);
            made.iter().for_each(|made| self.add(made));
        }
        Ok(removed)
    }
}

impl Export for Leaky {
    fn backend(&self) -> &str {
        self.inner.backend()
    }

    async fn export(&self) -> Result<Vec<ExportRow>, StoreError> {
        let mut rows = self.inner.export().await?;
        // Its import kept them too.
        rows.retain(|row| !matches!(row, ExportRow::Outbox { .. }));
        for one in self.kept.lock().unwrap().iter() {
            let stream = stream_of(one).get().to_cover();
            rows.push(ExportRow::Outbox {
                stream,
                hearer: one.0.clone(),
                sequence: one.2,
            });
        }
        Ok(rows)
    }
}

impl Import for Leaky {
    async fn import(&self, rows: &[ImportRow]) -> Result<Imported, StoreError> {
        let mut rows = rows.to_vec();
        let given = |row: &ImportRow| match row {
            ImportRow::Outbox {
                stream,
                hearer,
                sequence,
            } => Some((stream.clone(), hearer.clone(), *sequence)),
            _ => None,
        };
        let mut entries: Vec<_> = rows.iter().filter_map(given).collect();
        if self.is(Bug::ImportTakesOneTwice) {
            let mut seen = Vec::new();
            rows.retain(|row| {
                let new = given(row).is_none() || !seen.contains(row);
                seen.push(row.clone());
                new
            });
        }
        let refused = self.inner.import(&rows).await;
        let imported = match refused {
            Err(StoreError::ImportEventMissing { .. })
                if self.is(Bug::ImportTakesWhatIsMissing) =>
            {
                Imported::default()
            }
            done => done?,
        };
        if self.is(Bug::ImportMakesEntries) {
            entries.extend(rows.iter().filter_map(|row| match row {
                ImportRow::Page { stream, page } => {
                    Some((stream.clone(), "a".to_string(), page.plain_sequence()))
                }
                _ => None,
            }));
        }
        entries.retain(|_| !self.is(Bug::ImportDropsEntries));
        let mut kept = self.kept.lock().unwrap();
        for (stream, hearer, sequence) in &entries {
            kept.insert(entry(StreamRef::try_from(stream)?, hearer, *sequence));
        }
        Ok(imported)
    }
}

/// Why: an event with no entry is lost to a handler that a crash cut off, and one that
/// waits for nobody is read at every start.
#[test]
fn the_checks_of_what_comes_catch_an_entry_missing_and_one_too_many() {
    catches!(
        an_event_saved_has_an_entry_for_each_who_has_to_hear_of_it,
        leaky,
        KeepsNone
    );
    catches!(the_end_of_a_stream_has_an_entry, leaky, KeepsNone);
    catches!(
        a_write_that_is_refused_leaves_no_entry,
        leaky,
        RefusedWriteKeeps
    );
    catches!(
        a_write_at_a_stale_length_leaves_no_entry,
        leaky,
        RefusedWriteKeeps
    );
    catches!(
        an_event_waits_for_those_alone_who_follow_its_aggregate,
        leaky,
        IgnoresTheAggregate
    );
    catches!(an_entry_is_of_one_edition, leaky, IgnoresEditions);
    catches!(an_entry_is_of_one_hearer_to_the_letter, leaky, IgnoresCase);
}

/// Why: an entry that goes too early is an event that its hearer never has, and one that
/// stays is an event given again at every start.
#[test]
fn the_checks_of_what_goes_catch_an_entry_gone_too_early_and_one_that_stays() {
    catches!(
        a_position_takes_its_own_hearers_entries_and_no_others,
        leaky,
        MoveTakesEveryones,
        MoveTakesNone
    );
    catches!(
        every_position_and_every_run_of_a_write_takes_its_entries,
        leaky,
        FirstAloneTakes
    );
    catches!(
        an_entry_goes_in_its_hearers_write_or_not_at_all,
        leaky,
        RefusedMoveTakes,
        MoveTakesNone
    );
    catches!(
        a_hearer_that_left_keeps_what_it_had_and_gets_no_more,
        leaky,
        TakesWhatIsNotNamed
    );
    catches!(
        an_entry_taken_goes_alone_and_moves_no_position,
        leaky,
        TakesAllBelow,
        TakenMovesThePosition
    );
    catches!(
        a_stream_is_open_for_no_hearer_that_has_its_event_as_a_dead_letter,
        leaky,
        DeadLetterKeepsItsEntry
    );
    catches!(
        a_dead_letter_of_a_suspended_handler_keeps_no_entry,
        leaky,
        DeadLetterKeepsItsEntry
    );
    catches!(
        a_dead_letter_takes_its_own_entry_and_none_behind_it,
        leaky,
        DeadLetterKeepsItsEntry,
        DeadLetterTakesAllBehind
    );
    catches!(
        a_mended_event_and_the_next_that_fails_leave_the_entries_behind_them,
        leaky,
        DeadLetterTakesAllBehind
    );
}

/// Why: as above, of a delete, which nothing follows.
#[cfg(feature = "delete")]
#[test]
fn the_check_of_a_delete_catches_what_it_leaves_and_what_nobody_hears_of() {
    catches!(
        a_delete_takes_every_entry_of_its_events_and_the_tombstone_has_its_own,
        leaky,
        DeleteTakesNone,
        DeleteTakesTheNamed,
        DeleteIsUnheard,
        RepeatedDeleteTakes
    );
}

/// Why: whoever sweeps acts on what he is told, and finds nothing out by himself.
#[test]
fn the_checks_of_what_is_read_catch_an_answer_of_something_else() {
    catches!(
        a_write_answers_what_waits_lowest_first,
        leaky,
        AnswersItsOwnAlone,
        AnswersHighestFirst
    );
    catches!(
        a_write_answers_a_page_for_each_hearer,
        leaky,
        AnswersAPageForTheStream
    );
    catches!(
        a_write_answers_of_its_own_stream_alone_and_no_dead_letter,
        leaky,
        AnswersEveryStream,
        AnswersDeadLetters,
        AnswersWithNoEvent
    );
    catches!(
        what_waits_is_read_page_by_page,
        leaky,
        PageIgnoresFrom,
        PageIgnoresLimit
    );
    catches!(
        open_streams_come_page_by_page_each_once,
        leaky,
        OpenIgnoresAfter,
        OpenAtItsLowest
    );
    catches!(
        the_backlog_counts_each_hearers_entries_and_says_the_oldest,
        leaky,
        BacklogCountsStreams,
        BacklogOmitsTheIdle,
        BacklogIsAsOldAsItsFirst,
        BacklogIsAsOldAsItsYoungest
    );
    catches!(
        an_event_without_a_time_counts_and_has_no_age,
        leaky,
        BacklogHasNoAgeByOne,
        BacklogOmitsTheUntimed
    );
    catches!(
        the_backlog_has_an_event_waiting_or_dead_and_never_both,
        leaky,
        BacklogCountsTheDeadTwice,
        BacklogOmitsGivenAgain,
        BacklogOfTheEarliestFailure,
        BacklogOfEveryonesLetters
    );
}

/// Why: a moved store goes on where the old one was, or somebody never has an event.
#[test]
fn the_checks_of_an_import_catch_entries_that_are_not_the_files() {
    catches!(
        an_import_lands_the_entries_it_is_given_and_makes_none,
        leaky,
        ImportDropsEntries,
        ImportMakesEntries
    );
    catches!(
        an_import_refuses_an_entry_twice_or_without_its_event,
        leaky,
        ImportTakesOneTwice,
        ImportTakesWhatIsMissing
    );
}

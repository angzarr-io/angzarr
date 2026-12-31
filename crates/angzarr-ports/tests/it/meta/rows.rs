//! The checks of a store whose rows others can reach, each run against one broken on
//! purpose: [`Shown`], a `MemoryStore` whose database is played by [`Feet`], what was
//! done past it, with one thing wrong.

#[cfg(feature = "delete")]
use std::future::Future;
use std::sync::{Arc, Mutex};

use angzarr_ports::contract::{self, page, RowsFixture, Value};
use angzarr_ports::memory::MemoryStore;
#[cfg(feature = "delete")]
use angzarr_ports::{angzarr_proto::v1::EventMeta, Delete, ListStreams, MaybeSend};
use angzarr_ports::{
    angzarr_proto::v1::{Cover, EventPage, Snapshot},
    Arg, Backlog, Begun, Cause, DeadLetterStore, EventStore, Import, ImportRow, Imported, Letter,
    LetterId, PositionKey, PositionStore, RuntimeStore, Slice, SnapshotStore, Standing, Start,
    Store, StoreError, StreamRef, Suspended, Suspension, Timestamp, Uuid, Write, Written,
};

use super::{bug_caught, caught, honest_passed, run};

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Bug {
    /// None: every check passes it.
    Honest,
    // ---- what the database takes
    /// Any row, wherever its stream is.
    AnyRow,
    /// Of rows refused, those that run on.
    RowsPartly,
    /// A row below the head.
    RowsBelowTheHead,
    /// An edition's rows only where main's are.
    EditionsRowsByMains,
    /// Any row, once an import has landed.
    AnyRowAfterAnImport,
    // ---- what the store says of damage
    /// That it is away.
    DamageIsAway,
    /// Nothing: what the row said before.
    DamageUntold,
    /// Another stream than the damaged one's.
    DamageElsewhere,
    /// The damage of one stream, asked for any.
    DamageEverywhere,
    /// Nothing of where it is.
    DamageUnplaced,
    #[cfg(feature = "delete")]
    /// A listing without the damaged streams.
    ListsTheSoundAlone,
    // ---- a delete
    #[cfg(feature = "delete")]
    /// One that fails has taken the events.
    DeleteInHalf,
    #[cfg(feature = "delete")]
    /// One that fails says that it landed.
    DeleteSaysItLanded,
    #[cfg(feature = "delete")]
    /// It deletes whatever has come since the head it is told.
    DeleteAtAnyHead,
    #[cfg(feature = "delete")]
    /// A write lands at the head that a delete left, though told another.
    WriteAtAnyHead,
}

/// What was done to the rows past the store.
#[derive(Default)]
struct Feet {
    imported: bool,
    removed: Option<u64>,
    /// The streams whose events are damaged.
    events: Vec<Cover>,
    /// The column of the dead letters or of the suspensions that is damaged, and what
    /// was put there.
    letters: Option<(String, Value)>,
    suspensions: Option<(String, Value)>,
    keeps_snapshots: bool,
}

#[derive(Clone)]
struct Shown {
    inner: MemoryStore,
    feet: Arc<Mutex<Feet>>,
    bug: Bug,
}

/// A fixture of stores with one bug.
struct Fakes(Bug);

fn fakes(bug: Bug) -> Fakes {
    Fakes(bug)
}

impl RowsFixture for Fakes {
    type Store = Shown;
    type Location = Shown;

    async fn store(&self) -> (Shown, Shown) {
        let shown = Shown {
            inner: MemoryStore::new(),
            feet: Arc::default(),
            bug: self.0,
        };
        (shown.clone(), shown)
    }

    async fn insert(&self, at: &Shown, stream: StreamRef<'_>, events: &[(u64, Vec<u8>)]) -> bool {
        let sequences: Vec<u64> = events.iter().map(|(sequence, _)| *sequence).collect();
        let head = at.inner.head(stream).await.unwrap().next_sequence;
        let mains = StreamRef {
            edition: None,
            ..stream
        };
        let from = match self.0 {
            Bug::EditionsRowsByMains => at.inner.head(mains).await.unwrap().next_sequence,
            _ => head,
        };
        let runs_on = (from..).zip(&sequences).all(|(next, at)| next == *at);
        let imported = at.feet.lock().unwrap().imported;
        let below = self.0 == Bug::RowsBelowTheHead && sequences.iter().all(|at| *at < head);
        if self.0 == Bug::AnyRow || below || (imported && self.0 == Bug::AnyRowAfterAnImport) {
            return true;
        }
        if !runs_on && self.0 != Bug::RowsPartly {
            return false;
        }
        for sequence in (head..head + sequences.len() as u64).filter(|at| sequences.contains(at)) {
            let page = [page(sequence, 1)];
            let landed = contract::append(&at.inner, stream, sequence, &page).await;
            landed.unwrap();
        }
        runs_on
    }

    async fn remove(&self, at: &Shown, sequence: u64) {
        at.feet.lock().unwrap().removed = Some(sequence);
    }

    async fn damage(&self, at: &Shown, table: &str, column: &str, value: Value) -> bool {
        let streams = at.inner.covers("tasks").await.unwrap();
        let mut feet = at.feet.lock().unwrap();
        let damaged = Some((column.to_string(), value));
        match table {
            "events" => feet.events = streams,
            "dead_letters" => feet.letters = damaged,
            _ => feet.suspensions = damaged,
        }
        true
    }

    async fn keep_snapshots(&self, at: &Shown) {
        at.feet.lock().unwrap().keeps_snapshots = true;
    }
}

impl Shown {
    fn is(&self, bug: Bug) -> bool {
        self.bug == bug
    }

    /// What the store says of `value` in `column`, which is none of its own.
    fn cause(&self, (column, value): &(String, Value)) -> Cause {
        if self.is(Bug::DamageUnplaced) {
            return Cause::new("shown-damaged", []);
        }
        match (column.as_str(), value) {
            ("root", Value::Bytes(root)) => {
                let length = Arg::Uint(root.len() as u64);
                Cause::new("shown-bad-root", [("length", length)])
            }
            (column, _) => {
                let column = Arg::Str(column.to_string());
                Cause::new("shown-bad-column", [("column", column)])
            }
        }
    }

    /// `damage` as this store (bug and all) tells it; none where it is untold.
    fn told(&self, damage: StoreError) -> Option<StoreError> {
        match self.bug {
            Bug::DamageUntold => None,
            Bug::DamageIsAway => Some(StoreError::transient(Cause::new("shown-away", []))),
            _ => Some(damage),
        }
    }

    /// `stream`, or another where that is the bug.
    fn named(&self, stream: Cover) -> Cover {
        match self.bug {
            Bug::DamageElsewhere => StreamRef::main("elsewhere", Uuid::nil()).to_cover(),
            _ => stream,
        }
    }
}

impl EventStore for Shown {
    async fn write(&self, write: Write<'_>) -> Result<Written, StoreError> {
        #[cfg(feature = "delete")]
        if let (Bug::WriteAtAnyHead, Some(events)) = (self.bug, write.events) {
            let expected = self.inner.head(events.stream).await?.next_sequence;
            let mut pages = events.pages.to_vec();
            for (page, at) in pages.iter_mut().zip(expected..) {
                page.sequence = Some(angzarr_ports::angzarr_proto::v1::Sequence::at(at));
            }
            let landed = contract::append(&self.inner, events.stream, expected, &pages).await?;
            return Ok(Written {
                next_sequence: Some(landed),
                ..Written::default()
            });
        }
        self.inner.write(write).await
    }

    async fn read(
        &self,
        stream: StreamRef<'_>,
        from: u64,
        to: Option<u64>,
    ) -> Result<Slice, StoreError> {
        let mut read = self.inner.read(stream, from, to).await?;
        let feet = self.feet.lock().unwrap();
        let everywhere = self.is(Bug::DamageEverywhere) && !feet.events.is_empty();
        if everywhere || feet.events.contains(&stream.to_cover()) {
            let damage = StoreError::Unreadable {
                stream: Box::new(self.named(stream.to_cover())),
                sequence: 0,
                reason: Cause::new("shown-undecodable", []),
            };
            if let Some(told) = self.told(damage) {
                return Err(told);
            }
        }
        (read.pages).retain(|page| Some(page.plain_sequence()) != feet.removed);
        Ok(read)
    }

    async fn find_command(
        &self,
        stream: StreamRef<'_>,
        id: Uuid,
    ) -> Result<Vec<EventPage>, StoreError> {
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
        self.inner.waiting(stream, hearer, from, limit).await
    }

    async fn open_streams(
        &self,
        hearer: &str,
        after: Option<StreamRef<'_>>,
        limit: usize,
    ) -> Result<Vec<(Cover, u64)>, StoreError> {
        self.inner.open_streams(hearer, after, limit).await
    }

    async fn backlog(&self, hearers: &[&str]) -> Result<Vec<Backlog>, StoreError> {
        self.inner.backlog(hearers).await
    }
}

impl SnapshotStore for Shown {
    async fn read_snapshot(&self, stream: StreamRef<'_>) -> Result<Option<Snapshot>, StoreError> {
        self.inner.read_snapshot(stream).await
    }
}

impl PositionStore for Shown {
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

impl Store for Shown {
    fn runtime_store(&self) -> &impl RuntimeStore {
        self
    }
}

impl Import for Shown {
    async fn import(&self, rows: &[ImportRow]) -> Result<Imported, StoreError> {
        let imported = self.inner.import(rows).await?;
        self.feet.lock().unwrap().imported = true;
        Ok(imported)
    }
}

impl DeadLetterStore for Shown {
    async fn letters(
        &self,
        handler: Option<&str>,
        stream: Option<StreamRef<'_>>,
        after: Option<LetterId>,
        limit: usize,
    ) -> Result<Vec<Letter>, StoreError> {
        let listed = self.inner.letters(handler, stream, after, limit).await?;
        let damaged = self.feet.lock().unwrap().letters.clone();
        let (Some(damaged), Some(letter)) = (damaged, listed.first()) else {
            return Ok(listed);
        };
        let cause = self.cause(&damaged);
        let damage = match damaged.0.as_str() {
            "domain" | "edition" | "root" => StoreError::Damaged { cause },
            _ => StoreError::dead_letter_unreadable(self.named(letter.stream.clone()), cause),
        };
        self.told(damage).map_or(Ok(listed), Err)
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

impl RuntimeStore for Shown {
    async fn suspend(&self, suspended: &Suspended) -> Result<(), StoreError> {
        self.inner.suspend(suspended).await
    }

    async fn resume_suspension(&self, suspension: &Suspension) -> Result<(), StoreError> {
        self.inner.resume_suspension(suspension).await
    }

    async fn suspensions(&self, component: &str) -> Result<Vec<Suspended>, StoreError> {
        let listed = self.inner.suspensions(component).await?;
        let damaged = self.feet.lock().unwrap().suspensions.clone();
        let damage = damaged.and_then(|damaged| {
            let cause = self.cause(&damaged);
            self.told(StoreError::Damaged { cause })
        });
        damage.map_or(Ok(listed), Err)
    }

    async fn is_suspended(
        &self,
        component: &str,
        stream: StreamRef<'_>,
    ) -> Result<bool, StoreError> {
        self.inner.is_suspended(component, stream).await
    }
}

#[cfg(feature = "delete")]
impl ListStreams for Shown {
    async fn list_streams(&self, aggregate: Option<&str>) -> Result<Vec<(Cover, u64)>, StoreError> {
        let mut listed = self.inner.list_streams(aggregate).await?;
        if self.is(Bug::ListsTheSoundAlone) {
            let feet = self.feet.lock().unwrap();
            listed.retain(|(stream, _)| !feet.events.contains(stream));
        }
        Ok(listed)
    }
}

#[cfg(feature = "delete")]
impl Delete for Shown {
    async fn delete(
        &self,
        stream: StreamRef<'_>,
        expected: u64,
        meta: &EventMeta,
        hearers: &[angzarr_ports::Hearer<'_>],
    ) -> Result<u64, StoreError> {
        let expected = match self.bug {
            Bug::DeleteAtAnyHead => self.inner.head(stream).await?.next_sequence,
            _ => expected,
        };
        if self.feet.lock().unwrap().keeps_snapshots {
            if self.is(Bug::DeleteInHalf) {
                self.inner.delete(stream, expected, meta, hearers).await?;
            }
            return match self.is(Bug::DeleteSaysItLanded) {
                true => Ok(expected),
                false => Err(StoreError::transient(Cause::new("shown-refused", []))),
            };
        }
        self.inner.delete(stream, expected, meta, hearers).await
    }
}

/// One store of one bug: its two calls run one after the other.
#[cfg(feature = "delete")]
struct Raced(Shown);

#[cfg(feature = "delete")]
fn raced(bug: Bug) -> Raced {
    Raced(Shown {
        inner: MemoryStore::new(),
        feet: Arc::default(),
        bug,
    })
}

#[cfg(feature = "delete")]
impl contract::RaceFixture for Raced {
    type Store = Shown;

    async fn store(&self) -> Shown {
        self.0.clone()
    }

    async fn race<A, B, FA, FB>(
        &self,
        first: impl FnOnce(Shown) -> FA,
        second: impl FnOnce(Shown) -> FB,
    ) -> (A, B)
    where
        A: MaybeSend + 'static,
        B: MaybeSend + 'static,
        FA: Future<Output = A> + MaybeSend + 'static,
        FB: Future<Output = B> + MaybeSend + 'static,
    {
        (first(self.0.clone()).await, second(self.0.clone()).await)
    }
}

/// Require `check` to pass the honest fixture, then to catch each bug, each on a fixture
/// of its own.
macro_rules! catches {
    ($check:ident, $make:ident, $($bug:ident),+ $(,)?) => {
        honest_passed(stringify!($check), run(contract::$check($make(Bug::Honest))));
        $(
            bug_caught(stringify!($check), Bug::$bug, caught(contract::$check($make(Bug::$bug))));
        )+
    };
}

#[test]
fn the_row_checks_catch_a_database_that_takes_a_gap() {
    catches!(a_row_skipping_a_sequence_is_refused, fakes, AnyRow);
    catches!(
        rows_out_of_order_are_refused_whole,
        fakes,
        AnyRow,
        RowsPartly
    );
    catches!(
        a_row_into_a_hole_below_the_head_is_refused,
        fakes,
        AnyRow,
        RowsBelowTheHead
    );
    catches!(a_first_row_anywhere_but_zero_is_refused, fakes, AnyRow);
    catches!(
        an_editions_stream_runs_on_by_its_own_rows,
        fakes,
        AnyRow,
        EditionsRowsByMains
    );
    catches!(
        a_gap_is_refused_after_an_import,
        fakes,
        AnyRow,
        AnyRowAfterAnImport
    );
}

#[test]
fn the_damage_checks_catch_damage_untold_misplaced_or_taken_for_an_outage() {
    catches!(
        a_damaged_event_is_unreadable_and_named,
        fakes,
        DamageIsAway,
        DamageUntold,
        DamageElsewhere,
        DamageEverywhere,
    );
    catches!(
        an_undecodable_dead_letter_is_unreadable,
        fakes,
        DamageIsAway,
        DamageUntold,
        DamageElsewhere,
        DamageUnplaced,
    );
    catches!(
        a_dead_letter_whose_streams_name_is_damaged_is_damage,
        fakes,
        DamageIsAway,
        DamageUntold,
        DamageUnplaced,
    );
    catches!(
        a_stored_scope_that_is_no_suspensions_is_refused,
        fakes,
        DamageIsAway,
        DamageUntold,
        DamageUnplaced,
    );
    catches!(
        a_stored_instant_that_does_not_decode_is_refused,
        fakes,
        DamageIsAway,
        DamageUntold,
    );
}

#[cfg(feature = "delete")]
#[test]
fn the_delete_checks_catch_a_listing_of_the_sound_alone_and_a_delete_in_half() {
    catches!(
        a_damaged_event_keeps_no_stream_out_of_the_listing,
        fakes,
        ListsTheSoundAlone
    );
    catches!(
        a_delete_that_fails_part_way_deletes_nothing,
        fakes,
        DeleteInHalf,
        DeleteSaysItLanded
    );
}

#[cfg(feature = "delete")]
#[test]
fn the_race_checks_catch_a_call_that_lands_at_a_head_it_was_not_told() {
    catches!(a_delete_racing_an_append_is_refused, raced, DeleteAtAnyHead);
    catches!(
        an_append_racing_a_delete_lands_after_its_tombstone,
        raced,
        WriteAtAnyHead
    );
}

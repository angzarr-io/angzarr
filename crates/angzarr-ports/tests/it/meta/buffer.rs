//! The checks of an ingester's buffer, each run against a store whose buffer is broken on
//! purpose: [`Holed`], a `MemoryStore` with one thing wrong.

use std::sync::atomic::{AtomicU8, Ordering};

use angzarr_ports::buffer::{Buffer, Ids, Line, LineFacts, Place, TakeIn, TakenIn};
use angzarr_ports::contract;
use angzarr_ports::memory::MemoryStore;
use angzarr_ports::{
    angzarr_proto::v1::Cover, Backlog, Begun, DeadLetterStore, EventStore, Export, ExportRow,
    Import, ImportRow, Imported, Letter, LetterId, Pending, PositionKey, PositionStore, Slice,
    SnapshotStore, Standing, Start, Store, StoreError, StreamRef, Timestamp, Touched, Uuid, Write,
    Written,
};

use super::{bug_caught, caught, honest_passed, run};

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Bug {
    /// None: every check passes it.
    Honest,
    // ---- what is taken in
    /// A line begins at 0 again once it is empty.
    NumbersAgain,
    /// The place is not kept.
    LosesThePlace,
    /// The facts are taken in wherever the feed is held to stand.
    TakesAnyPlace,
    /// Facts whose place is refused are kept.
    MovedKeepsTheFacts,
    /// A place refused is not said where it is.
    MovedSaysNothing,
    /// A place alone is not kept.
    EmptyMovesNothing,
    /// A line that got no fact is told of.
    EmptyIsTold,
    /// Of the lines of no feed the first alone is saved.
    FirstLineAlone,
    /// The facts taken in last take the place of those before.
    KeepsTheLastAlone,
    /// A fact is an event too.
    KeepsEvents,
    // ---- what is known
    /// What was taken in is known to nobody.
    KnowsNothing,
    /// A copy that hands in at a place that has moved makes its facts known.
    MovedLearns,
    /// What is known stays, however old it is.
    NeverForgets,
    /// The fact of a dead letter that is thrown out is known on.
    ThrownOutIsKnown,
    /// The fact of a dead letter that went for it was recorded is known no more.
    RecordedIsNew,
    // ---- how it leaves
    /// What was sent stays.
    SentStays,
    /// What a refused write names goes all the same.
    RefusedWriteTakes,
    /// Whoever writes takes from the buffer.
    AnyWriteTakes,
    /// One ingester's write takes another's facts.
    TakesAnothers,
    /// A write that takes facts takes entries too.
    TakesEntriesToo,
    /// A dead letter's fact stays in the buffer.
    RefusedStays,
    /// A dead letter's fact is not read with its line.
    RefusedIsOutOfSight,
    // ---- what is read
    /// A read begins with the lowest, wherever it is to begin.
    ReadIgnoresFrom,
    /// A read goes to the end.
    ReadIgnoresTo,
    /// The open lines begin with the first, wherever they are to begin.
    OpenIgnoresAfter,
    /// A page holds every open line.
    OpenIgnoresLimit,
    /// The open lines are everybody's.
    OpenIsEverybodys,
    /// The backlog counts lines.
    BacklogCountsLines,
    /// The backlog is as old as its youngest fact.
    BacklogHasNoAge,
    /// The backlog says nothing of an ingester with nothing to send.
    BacklogOmitsTheIdle,
    // ---- moved
    /// An export has no row of the feeds.
    ExportDropsFeeds,
    /// An export has no fact.
    ExportDropsFacts,
    /// An export says nothing of what is known.
    ExportDropsTheKnown,
    /// An import drops what is known.
    ImportDropsTheKnown,
    /// An import drops the feeds' places.
    ImportDropsPlaces,
    /// An import drops the facts.
    ImportDropsFacts,
    /// An import takes a row twice.
    ImportTakesOneTwice,
    /// An import lands what no line numbered.
    ImportTakesTheUnnumbered,
    /// An import does not see that a feed is there.
    ImportOverAFeed,
}

struct Holed {
    inner: MemoryStore,
    bug: Bug,
    /// How often the line began again ([`Bug::NumbersAgain`]).
    begun: AtomicU8,
}

fn holed(bug: Bug) -> Holed {
    Holed {
        inner: MemoryStore::new(),
        bug,
        begun: AtomicU8::new(0),
    }
}

/// Two handles on one store.
fn holed_pair(bug: Bug) -> (Holed, Holed) {
    let one = holed(bug);
    let other = Holed {
        inner: one.inner.clone(),
        ..holed(bug)
    };
    (one, other)
}

/// The ingester whose lines [`Bug::OpenIsEverybodys`] adds.
const OTHER: &str = "stock-feed";

impl Holed {
    fn is(&self, bug: Bug) -> bool {
        self.bug == bug
    }

    /// Where `line`'s facts are kept.
    fn kept_on<'a>(&self, line: StreamRef<'a>) -> StreamRef<'a> {
        let begun = u128::from(self.begun.load(Ordering::SeqCst)) << 64;
        StreamRef {
            root: Uuid::from_u128(line.root.as_u128() ^ begun),
            ..line
        }
    }

    /// The place kept, and the facts on a line of their own that begins again.
    async fn numbered_again(&self, line: Line<'_>, place: Place<'_>, ids: Ids) -> TakenIn {
        let stream = line.stream;
        let empty = Line { stream, facts: &[] };
        let taken = self.inner.take_in(TakeIn::Feed(empty, place), ids).await;
        let on = self.kept_on(stream);
        let kept = self.inner.buffered_facts(on, 0, None).await.unwrap();
        if kept.pages.is_empty() && kept.next_sequence > 0 {
            self.begun.fetch_add(1, Ordering::SeqCst);
        }
        let facts = [Line {
            stream: self.kept_on(stream),
            ..line
        }];
        let saved = self.inner.take_in(TakeIn::Unplaced(&facts), ids).await;
        match (taken.unwrap(), saved.unwrap()) {
            (TakenIn::Saved { .. }, mut saved) => {
                let TakenIn::Saved { touched: lines, .. } = &mut saved else {
                    unreachable!("no feed, no place");
                };
                lines
                    .iter_mut()
                    .for_each(|one| one.stream = stream.to_cover());
                saved
            }
            (moved, _) => moved,
        }
    }

    async fn fed(&self, line: Line<'_>, place: Place<'_>, ids: Ids) -> Result<TakenIn, StoreError> {
        let stands = self.inner.feed_place(line.stream).await?;
        let place = match self.is(Bug::TakesAnyPlace) {
            true => Place {
                held: stands.as_deref(),
                ..place
            },
            false => place,
        };
        if self.is(Bug::NumbersAgain) {
            return Ok(self.numbered_again(line, place, ids).await);
        }
        if self.is(Bug::EmptyMovesNothing) && line.facts.is_empty() {
            return Ok(TakenIn::Saved {
                touched: Vec::new(),
                outcomes: Vec::new(),
            });
        }
        let taken = self.inner.take_in(TakeIn::Feed(line, place), ids).await?;
        Ok(match taken {
            TakenIn::Moved { .. } if self.is(Bug::MovedKeepsTheFacts) => {
                self.inner.take_in(TakeIn::Unplaced(&[line]), ids).await?;
                taken
            }
            TakenIn::Moved { .. } if self.is(Bug::MovedLearns) => {
                let scrap = Line {
                    stream: StreamRef {
                        root: Uuid::from_bytes([99; 16]),
                        ..line.stream
                    },
                    ..line
                };
                let scrap = [scrap];
                self.inner.take_in(TakeIn::Unplaced(&scrap), ids).await?;
                taken
            }
            TakenIn::Moved { .. } if self.is(Bug::MovedSaysNothing) => {
                TakenIn::Moved { stands: None }
            }
            TakenIn::Saved { .. } if self.is(Bug::EmptyIsTold) && line.facts.is_empty() => {
                TakenIn::Saved {
                    touched: vec![Touched::at(line.stream.to_cover(), 0)],
                    outcomes: Vec::new(),
                }
            }
            taken => taken,
        })
    }
}

impl Buffer for Holed {
    async fn take_in(&self, taking: TakeIn<'_>, ids: Ids) -> Result<TakenIn, StoreError> {
        let ids = Ids {
            forget_before: match self.bug {
                Bug::KnowsNothing => Some(Timestamp::MAX),
                Bug::NeverForgets => None,
                _ => ids.forget_before,
            },
            ..ids
        };
        let taken = match taking {
            TakeIn::Feed(line, place) => self.fed(line, place, ids).await?,
            TakeIn::Unplaced(lines) => {
                let kept = match self.is(Bug::FirstLineAlone) {
                    true => &lines[..lines.len().min(1)],
                    false => lines,
                };
                self.inner.take_in(TakeIn::Unplaced(kept), ids).await?
            }
        };
        if let (true, TakenIn::Saved { touched: lines, .. }) =
            (self.is(Bug::KeepsTheLastAlone), &taken)
        {
            for one in lines {
                let stream = StreamRef::try_from(&one.stream)?;
                let before = [(stream, 0..one.from)];
                let write = Write {
                    taken: &before,
                    pending: Pending::Buffer,
                    ..Write::by(stream.aggregate)
                };
                self.inner.write(write).await?;
            }
        }
        if let (true, TakenIn::Saved { touched: lines, .. }) = (self.is(Bug::KeepsEvents), &taken) {
            for one in lines {
                let stream = StreamRef::try_from(&one.stream)?;
                let pages: Vec<_> = one.pages.iter().map(|page| (**page).clone()).collect();
                let write = Write::append(stream.aggregate, stream, one.from, &pages);
                self.inner.write(write).await?;
            }
        }
        Ok(taken)
    }

    async fn feed_place(&self, line: StreamRef<'_>) -> Result<Option<Vec<u8>>, StoreError> {
        let place = self.inner.feed_place(line).await?;
        Ok(place.filter(|_| !self.is(Bug::LosesThePlace)))
    }

    async fn buffered_facts(
        &self,
        line: StreamRef<'_>,
        from: u64,
        to: Option<u64>,
    ) -> Result<LineFacts, StoreError> {
        let from = if self.is(Bug::ReadIgnoresFrom) {
            0
        } else {
            from
        };
        let to = to.filter(|_| !self.is(Bug::ReadIgnoresTo));
        let line = self.kept_on(line);
        let mut slice = self.inner.buffered_facts(line, from, to).await?;
        if self.is(Bug::RefusedIsOutOfSight) {
            let letters = self.inner.letters(None, Some(line), None, 99).await?;
            let refused: Vec<_> = letters.into_iter().map(|letter| letter.event).collect();
            slice.pages.retain(|page| !refused.contains(page));
        }
        Ok(slice)
    }

    async fn open_lines(
        &self,
        ingester: &str,
        after: Option<StreamRef<'_>>,
        limit: usize,
    ) -> Result<Vec<(Cover, u64)>, StoreError> {
        let after = after.filter(|_| !self.is(Bug::OpenIgnoresAfter));
        let limit = match self.is(Bug::OpenIgnoresLimit) {
            true => usize::MAX,
            false => limit,
        };
        let mut open = self.inner.open_lines(ingester, after, limit).await?;
        if self.is(Bug::OpenIsEverybodys) {
            open.extend(self.inner.open_lines(OTHER, None, limit).await?);
        }
        Ok(open)
    }

    async fn buffer_backlog(&self, ingesters: &[&str]) -> Result<Vec<Backlog>, StoreError> {
        let mut backlog = self.inner.buffer_backlog(ingesters).await?;
        for one in &mut backlog {
            if self.is(Bug::BacklogCountsLines) {
                let lines = self.inner.open_lines(&one.hearer, None, usize::MAX).await?;
                one.entries = lines.len() as u64;
            }
            one.oldest = one.oldest.filter(|_| !self.is(Bug::BacklogHasNoAge));
        }
        if self.is(Bug::BacklogOmitsTheIdle) {
            backlog.retain(|one| one.entries > 0);
        }
        Ok(backlog)
    }
}

impl EventStore for Holed {
    async fn write(&self, write: Write<'_>) -> Result<Written, StoreError> {
        let into_the_buffer = write.pending == Pending::Buffer;
        let stays = match self.bug {
            Bug::SentStays => write.failure.is_none(),
            Bug::RefusedStays => write.failure.is_some(),
            _ => false,
        };
        let bent = Write {
            pending: if stays {
                Pending::Outbox
            } else {
                write.pending
            },
            ..write
        };
        let gone: Vec<_> = (write.marks.iter())
            .map(|mark| (mark.stream, 0..mark.next))
            .collect();
        let taken = |owner, pending| Write {
            taken: &gone,
            pending,
            ..Write::by(owner)
        };
        let written = self.inner.write(bent).await;
        let also = match self.bug {
            Bug::RefusedWriteTakes => written.is_err(),
            Bug::AnyWriteTakes => !into_the_buffer,
            _ => false,
        };
        if also {
            self.inner
                .write(taken(write.owner, Pending::Buffer))
                .await?;
        }
        if self.is(Bug::TakesEntriesToo) && into_the_buffer {
            self.inner
                .write(taken(write.owner, Pending::Outbox))
                .await?;
        }
        if let (true, Some((line, _))) = (self.is(Bug::TakesAnothers), gone.first()) {
            self.inner
                .write(taken(line.aggregate, Pending::Buffer))
                .await?;
        }
        written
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

impl SnapshotStore for Holed {
    async fn read_snapshot(
        &self,
        stream: StreamRef<'_>,
    ) -> Result<Option<angzarr_ports::angzarr_proto::v1::Snapshot>, StoreError> {
        self.inner.read_snapshot(stream).await
    }
}

impl PositionStore for Holed {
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

impl Store for Holed {
    fn runtime_store(&self) -> &impl angzarr_ports::RuntimeStore {
        self.inner.runtime_store()
    }
}

impl DeadLetterStore for Holed {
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
        let letters = self.inner.letters(None, None, None, 99).await?;
        let forgets = forgets || self.is(Bug::RecordedIsNew);
        let gone = self.inner.discard(id, forgets).await?;
        let thrown_out = letters.iter().find(|letter| letter.id == id);
        if let (true, Some(letter)) = (self.is(Bug::ThrownOutIsKnown), thrown_out) {
            let line = [Line {
                stream: StreamRef::try_from(&letter.stream)?,
                facts: std::slice::from_ref(&letter.event),
            }];
            let ids = Ids {
                at: Timestamp::UNIX_EPOCH,
                forget_before: None,
            };
            self.inner.take_in(TakeIn::Unplaced(&line), ids).await?;
        }
        Ok(gone)
    }
}

impl Export for Holed {
    fn backend(&self) -> &str {
        self.inner.backend()
    }

    async fn export(&self) -> Result<Vec<ExportRow>, StoreError> {
        let mut rows = self.inner.export().await?;
        rows.retain(|row| match row {
            ExportRow::Feed { .. } => !self.is(Bug::ExportDropsFeeds),
            ExportRow::Fact { .. } => !self.is(Bug::ExportDropsFacts),
            ExportRow::SeenFact(_) => !self.is(Bug::ExportDropsTheKnown),
            _ => true,
        });
        Ok(rows)
    }
}

impl Import for Holed {
    async fn import(&self, rows: &[ImportRow]) -> Result<Imported, StoreError> {
        let mut rows = rows.to_vec();
        if self.is(Bug::ImportTakesOneTwice) {
            let mut seen: Vec<ImportRow> = Vec::new();
            rows.retain(|row| {
                let new = !seen.contains(row);
                seen.push(row.clone());
                new
            });
        }
        rows.retain(|row| {
            !(self.is(Bug::ImportDropsFacts) && matches!(row, ImportRow::Fact { .. })
                || self.is(Bug::ImportDropsTheKnown) && matches!(row, ImportRow::SeenFact(_)))
        });
        for row in &mut rows {
            if let ImportRow::Feed { place, .. } = row {
                *place = place.take().filter(|_| !self.is(Bug::ImportDropsPlaces));
            }
        }
        match self.inner.import(&rows).await {
            Err(StoreError::Discontinuous { .. }) if self.is(Bug::ImportTakesTheUnnumbered) => {
                Ok(Imported::default())
            }
            Err(StoreError::ImportTargetNotEmpty) if self.is(Bug::ImportOverAFeed) => {
                Ok(Imported::default())
            }
            imported => imported,
        }
    }
}

/// Why: a fact that is lost, or taken in twice, is what an ingester has a buffer against.
#[test]
fn the_checks_of_what_is_taken_in_catch_a_fact_lost_or_doubled() {
    catches!(
        facts_land_with_their_feeds_place_numbered_on,
        holed,
        NumbersAgain,
        LosesThePlace,
        ReadIgnoresFrom,
        ReadIgnoresTo
    );
    catches!(
        a_feed_that_stands_elsewhere_takes_nothing_and_says_where,
        holed,
        TakesAnyPlace,
        MovedKeepsTheFacts,
        MovedSaysNothing
    );
    catches!(
        a_feeds_place_moves_with_no_fact,
        holed,
        EmptyMovesNothing,
        EmptyIsTold
    );
    catches!(
        facts_of_no_feed_are_numbered_by_their_lines,
        holed,
        FirstLineAlone
    );
    catches!(a_fact_in_the_buffer_is_no_event, holed, KeepsEvents);
}

/// Why: a record told again would be recorded again, and one that nobody has taken in would
/// be told to be there.
#[test]
fn the_checks_of_what_is_known_catch_a_repeat_taken_in_and_a_new_one_refused() {
    catches!(
        a_fact_that_is_known_is_confirmed_and_not_taken_in_again,
        holed,
        KnowsNothing
    );
    catches!(a_feed_that_moved_learns_nothing, holed, MovedLearns);
    catches!(
        what_is_known_goes_once_it_is_old,
        holed,
        KnowsNothing,
        NeverForgets
    );
    catches!(
        a_fact_whose_dead_letter_is_thrown_out_is_new_again,
        holed,
        ThrownOutIsKnown,
        RecordedIsNew
    );
    catches!(
        two_copies_handing_in_one_fact_take_it_in_once,
        holed_pair,
        KnowsNothing
    );
}

/// Why: a fact that leaves too early is never sent, and one that stays is sent at every start.
#[test]
fn the_checks_of_what_leaves_catch_a_fact_gone_too_early_and_one_that_stays() {
    catches!(
        a_fact_sent_goes_in_the_write_of_the_position,
        holed,
        SentStays,
        RefusedWriteTakes
    );
    catches!(
        a_write_takes_from_the_buffer_only_where_it_says_so,
        holed,
        AnyWriteTakes,
        TakesAnothers,
        TakesEntriesToo
    );
    catches!(
        a_fact_refused_is_in_its_dead_letter_alone_and_is_read_there,
        holed,
        RefusedStays,
        RefusedIsOutOfSight
    );
    catches!(
        a_fact_left_behind_is_read_at_its_place,
        holed,
        RefusedIsOutOfSight
    );
}

/// Why: a start sends what it is told waits, and an operator sees it by the measure.
#[test]
fn the_checks_of_what_is_read_of_a_buffer_catch_an_answer_of_something_else() {
    catches!(
        an_ingesters_open_lines_come_page_by_page,
        holed,
        OpenIgnoresAfter,
        OpenIgnoresLimit,
        OpenIsEverybodys
    );
    catches!(
        the_buffers_backlog_is_each_ingesters_facts_and_the_oldest,
        holed,
        BacklogCountsLines,
        BacklogHasNoAge,
        BacklogOmitsTheIdle
    );
}

/// Why: a moved store goes on where the old one was.
#[test]
fn the_checks_of_a_moved_buffer_catch_what_was_left_or_made_up() {
    catches!(
        an_export_has_the_facts_that_wait_and_where_the_feeds_stand,
        holed,
        ExportDropsFeeds,
        ExportDropsFacts,
        ExportDropsTheKnown
    );
    catches!(
        an_imported_buffer_goes_on_where_it_was,
        holed,
        ImportDropsPlaces,
        ImportDropsFacts,
        ImportDropsTheKnown
    );
    catches!(
        an_import_refuses_a_fact_twice_or_that_its_line_never_had,
        holed,
        ImportTakesOneTwice,
        ImportTakesTheUnnumbered
    );
    catches!(
        an_import_into_a_store_holding_only_a_feed_is_refused,
        holed,
        ImportOverAFeed
    );
}

/// Why: two copies of an ingester run at one time whenever a new version comes.
#[test]
fn the_checks_of_two_copies_catch_facts_doubled_and_lost() {
    catches!(
        two_copies_handing_in_at_one_place_land_one,
        holed_pair,
        TakesAnyPlace
    );
    catches!(
        two_copies_handing_in_of_no_feed_land_both,
        holed_pair,
        KeepsTheLastAlone
    );
}

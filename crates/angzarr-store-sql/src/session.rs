//! What a store does on one connection: each method is what a port's call reads
//! or writes there, and says nothing of the transaction around it.

use std::collections::BTreeMap;
use std::future::Future;
use std::num::NonZeroU32;

use angzarr_ports::admission::{self, Facts, Halt, Landing, Need};
use angzarr_ports::angzarr_proto::v1::{Cover, EventPage, Snapshot};
use angzarr_ports::import::ImportPlan;
use angzarr_ports::outbox::{self, Backlog, Entries};
use angzarr_ports::tombstone;
use angzarr_ports::{
    Append, Begun, Cause, ExportRow, FailedEvent, Head, Letter, LetterId, Pending, PositionKey,
    SignedDuration, Slice, Standing, Start, Started, StoreError, StoredInstant as _, StreamRef,
    Suspended, Suspension, Timestamp, Uuid, Waiting, Write, Written,
};

use crate::error::{bad_column, RowError};
use crate::schema::{BufferedFacts, EntryTable, Outbox};
use crate::statements::StoredKey;
use crate::{buffer, rows, statements, Dialect, SqlRunner, SqlStatement, Stored};

/// The value that `read` finds in `row`'s column `at`; one of a type that the
/// store does not write there is damage, naming the column.
fn sound<R: Stored, T>(
    row: &R,
    read: fn(&R, usize) -> Result<T, sqlx::Error>,
    at: usize,
) -> Result<T, Cause> {
    read(row, at).map_err(|_| bad_column(row.column(at)))
}

/// A stream as a store holds it ([`Session::streams`]).
pub struct Listed {
    pub cover: Cover,
    /// The sequence its next event takes.
    pub head: u64,
    /// Whether it is a deleted one, its last event a tombstone.
    pub deleted: bool,
}

impl Listed {
    /// Of a row `(domain, edition, root, next_sequence, before_last)`, with its
    /// key. `before_last` counts the row just before its last. A stream runs on by
    /// one from 0 or from its latest tombstone, so a last event past 0 with none
    /// just before it is that tombstone.
    pub fn of<D: Dialect>(row: &impl Stored) -> Result<(StoredKey, Listed), StoreError> {
        let domain = row.text(0).map_err(D::unavailable)?;
        let edition = row.text(1).map_err(D::unavailable)?;
        let root = row.bytes(2).map_err(D::unavailable)?;
        let head = row.number(3).map_err(D::unavailable)?;
        let before_last = row.number(4).map_err(D::unavailable)?;
        let listed = Listed {
            cover: rows::cover(&domain, edition.clone(), &root)?,
            head: head.unsigned_abs(),
            deleted: before_last == 0 && head > 1,
        };
        Ok(((domain, edition, root), listed))
    }
}

/// The head after `last`, a stream's last page: 0 and no instant for none.
fn head_after(last: Option<&EventPage>) -> Head {
    Head {
        next_sequence: last.map_or(0, |page| page.plain_sequence() + 1),
        last_recorded_at: last
            .and_then(|page| page.meta.as_ref())
            .and_then(|meta| meta.recorded_at)
            .map(|at| at.nearest()),
    }
}

/// The key of `handler`'s position on `stream`.
fn at<'k>(handler: &'k str, stream: StreamRef<'k>) -> PositionKey<'k> {
    PositionKey { handler, stream }
}

/// How many pages one insert statement takes: each binds up to ten
/// values, well under either database's limit on a statement's variables.
pub(crate) const INSERT_CHUNK: usize = 256;

/// How many selects one statement joins: SQLite takes no more than 500.
const UNION: usize = 256;

/// One connection of a store, in a transaction or out of one. A method that
/// writes decides on what it reads there, so the store sees to it that no other
/// writer changes that until the transaction ends (SQLite's one write lock, a
/// lock for each thing it reads under Postgres).
pub trait Session: SqlRunner {
    /// The store's followers learn `stream` was written to, or deleted, in
    /// this transaction: the events `written`, the last at its head.
    fn touch(&mut self, stream: StreamRef<'_>, written: &[EventPage]);

    /// Every stream held, a deleted one too, of `aggregate` when there is one, in
    /// the key's order. No event is read, and the cost is per stream (decision
    /// 14.166).
    fn streams(
        &mut self,
        aggregate: Option<&str>,
    ) -> impl Future<Output = Result<Vec<Listed>, StoreError>> + Send;

    /// No other writer keeps a dead letter from here until the transaction ends. For
    /// a database that lets writers in one at a time, that is so already.
    fn alone_with_dead_letters(&mut self) -> impl Future<Output = Result<(), StoreError>> + Send {
        async { Ok(()) }
    }

    /// The store's identity. One not sixteen bytes long is damage.
    fn identity(&mut self) -> impl Future<Output = Result<Uuid, StoreError>> + Send {
        async move {
            let rows = self.rows(statements::store_identity()).await?;
            let row = rows.first();
            let row = row.ok_or_else(|| RowError::BadIdentity { length: 0 }.damage())?;
            let bytes = row.bytes(0).map_err(Self::Dialect::unavailable)?;
            Uuid::from_slice(&bytes).map_err(|_| {
                RowError::BadIdentity {
                    length: bytes.len(),
                }
                .damage()
            })
        }
    }

    /// The store's identity, `known`, changed and changed back: a write that
    /// leaves nothing. Not set to what it is, for which a database may write
    /// nothing and say ok on a full disk.
    fn tested(&mut self, known: Uuid) -> impl Future<Output = Result<(), StoreError>> + Send {
        async move {
            let identity = known.into_bytes();
            self.execute(statements::set_identity(identity.map(|byte| !byte)))
                .await?;
            self.execute(statements::set_identity(identity))
                .await
                .map(drop)
        }
    }

    /// `(sequence, page, wire)` rows as `stream`'s pages.
    fn pages(
        &mut self,
        stream: StreamRef<'_>,
        statement: impl SqlStatement,
    ) -> impl Future<Output = Result<Vec<EventPage>, StoreError>> + Send {
        async move {
            let cover = stream.to_cover();
            let mut pages = Vec::new();
            for row in self.rows(statement).await? {
                let sequence = row.number(0).map_err(Self::Dialect::unavailable)?;
                let bytes = row.bytes(1).map_err(Self::Dialect::unavailable)?;
                let wire = row.number(2).map_err(Self::Dialect::unavailable)?;
                pages.push(rows::page(&cover, sequence, wire, &bytes)?);
            }
            Ok(pages)
        }
    }

    /// The stream's head: one past its last page,
    /// and that page's instant.
    fn head(
        &mut self,
        stream: StreamRef<'_>,
    ) -> impl Future<Output = Result<Head, StoreError>> + Send {
        async move { Ok(head_after(self.last(stream).await?.as_ref())) }
    }

    /// The stream's last page, if any.
    fn last(
        &mut self,
        stream: StreamRef<'_>,
    ) -> impl Future<Output = Result<Option<EventPage>, StoreError>> + Send {
        async move {
            let mut last = self.pages(stream, statements::last(stream)).await?;
            Ok(last.pop())
        }
    }

    /// The pages `from <= sequence < to`, with the last event's instant. A read to
    /// the end is one statement ([`Session::read_to_end`]); a bounded one the
    /// range and then the head, the caller's transaction making them one
    /// moment.
    fn read(
        &mut self,
        stream: StreamRef<'_>,
        from: u64,
        to: Option<u64>,
    ) -> impl Future<Output = Result<Slice, StoreError>> + Send {
        async move {
            match to {
                Some(to) => {
                    self.headed(stream, statements::pages(stream, from, to))
                        .await
                }
                None => self.read_to_end(stream, from).await,
            }
        }
    }

    /// The pages that `statement` answers, and then the last event's instant.
    fn headed(
        &mut self,
        stream: StreamRef<'_>,
        statement: impl SqlStatement,
    ) -> impl Future<Output = Result<Slice, StoreError>> + Send {
        async move {
            let pages = self.pages(stream, statement).await?;
            let head = self.head(stream).await?;
            Ok(Slice {
                last_recorded_at: head.last_recorded_at,
                pages,
            })
        }
    }

    /// The pages `from <= sequence` with the last event's instant, in ONE
    /// statement, so they are one moment wherever it runs: the rows from
    /// `from` and the stream's last row, which is the head's. The last row
    /// is a page of the slice only when it is at or after `from`.
    fn read_to_end(
        &mut self,
        stream: StreamRef<'_>,
        from: u64,
    ) -> impl Future<Output = Result<Slice, StoreError>> + Send {
        async move {
            let mut rows = self
                .pages(stream, statements::pages_and_last(stream, from))
                .await?;
            rows.sort_by_key(EventPage::plain_sequence);
            rows.dedup_by_key(|page| page.plain_sequence());
            let head = head_after(rows.last());
            rows.retain(|page| page.plain_sequence() >= from);
            Ok(Slice {
                last_recorded_at: head.last_recorded_at,
                pages: rows,
            })
        }
    }

    /// The prefix recorded at or before `until`, and the last event's instant.
    fn read_until(
        &mut self,
        stream: StreamRef<'_>,
        until: Timestamp,
    ) -> impl Future<Output = Result<Slice, StoreError>> + Send {
        async move { self.headed(stream, statements::until(stream, until)).await }
    }

    fn find_command(
        &mut self,
        stream: StreamRef<'_>,
        command_id: Uuid,
    ) -> impl Future<Output = Result<Vec<EventPage>, StoreError>> + Send {
        async move {
            self.pages(stream, statements::of_command(stream, command_id))
                .await
        }
    }

    fn covers(
        &mut self,
        aggregate: &str,
    ) -> impl Future<Output = Result<Vec<Cover>, StoreError>> + Send {
        async move {
            let held = self.streams(Some(aggregate)).await?;
            Ok(held.into_iter().map(|held| held.cover).collect())
        }
    }

    /// Every stream held but the deleted ones, with its head.
    fn list_streams(
        &mut self,
        aggregate: Option<&str>,
    ) -> impl Future<Output = Result<Vec<(Cover, u64)>, StoreError>> + Send {
        async move {
            let held = self.streams(aggregate).await?;
            Ok((held.into_iter())
                .filter(|held| !held.deleted)
                .map(|held| (held.cover, held.head))
                .collect())
        }
    }

    fn read_snapshot(
        &mut self,
        stream: StreamRef<'_>,
    ) -> impl Future<Output = Result<Option<Snapshot>, StoreError>> + Send {
        async move {
            let rows = self.rows(statements::snapshot_of(stream)).await?;
            let kept = rows.first().map(|row| stored_snapshot(stream, row));
            kept.transpose()
        }
    }

    fn position(
        &mut self,
        key: PositionKey<'_>,
    ) -> impl Future<Output = Result<u64, StoreError>> + Send {
        async move {
            let rows = self.rows(statements::position(key)).await?;
            rows.first()
                .map_or(Ok(0), |row| stored_position::<Self::Dialect>(row, 0))
        }
    }

    /// `start` begun, or changed for as long as it is still there
    /// ([`angzarr_ports::PositionStore::start`]).
    fn start(
        &mut self,
        start: &Start<'_>,
    ) -> impl Future<Output = Result<Begun, StoreError>> + Send {
        async move {
            if let Some(started) = start.started {
                let renew = statements::renew_start::<Self::Dialect>(start, started);
                if self.execute(renew).await? == 1 {
                    return Ok(Begun::Here(started));
                }
                return self.start_left(start).await;
            }
            let begin = statements::begin_start::<Self::Dialect>(start);
            let rows = self
                .rows(begin.map_err(Self::Dialect::unbuildable)?)
                .await?;
            match rows.first() {
                Some(row) => {
                    let begun = row.number(0).map_err(Self::Dialect::unavailable)?;
                    Ok(Begun::Here(Started(begun)))
                }
                None => self.start_left(start).await,
            }
        }
    }

    /// [`angzarr_ports::PositionStore::note_compensation`].
    fn note_compensation(
        &mut self,
        key: PositionKey<'_>,
        position: u64,
    ) -> impl Future<Output = Result<(), StoreError>> + Send {
        async move {
            let noted = statements::note_compensation(key, position);
            if self.insert(noted).await? == 1 {
                return Ok(());
            }
            let stands = self.position(key).await?;
            let moved = StoreError::position_moved;
            Err(moved(key.handler, key.stream, position, stands))
        }
    }

    /// [`angzarr_ports::PositionStore::standing`].
    fn standing(
        &mut self,
        key: PositionKey<'_>,
    ) -> impl Future<Output = Result<Standing, StoreError>> + Send {
        async move {
            let rows = self.rows(statements::stands(key)).await?;
            let Some(row) = rows.first() else {
                return Ok(Standing::default());
            };
            let noted = row.number(1).map_err(Self::Dialect::unavailable)?;
            Ok(Standing {
                position: stored_position::<Self::Dialect>(row, 0)?,
                compensates: noted == 1,
            })
        }
    }

    /// `start` is not the one there: how long that one holds yet.
    fn start_left(
        &mut self,
        start: &Start<'_>,
    ) -> impl Future<Output = Result<Begun, StoreError>> + Send {
        async move {
            let rows = (self.rows(statements::start_left::<Self::Dialect>(start))).await?;
            let left = rows.first().map(|row| row.number(0)).transpose();
            let left = left.map_err(Self::Dialect::unavailable)?.unwrap_or(0);
            Ok(Begun::Elsewhere(SignedDuration::from_nanos(left.max(0))))
        }
    }

    /// Every stream that `handler` has a position on, with it.
    fn processed(
        &mut self,
        handler: &str,
    ) -> impl Future<Output = Result<Vec<(Cover, u64)>, StoreError>> + Send {
        async move {
            let rows = self.rows(statements::handler_positions(handler)).await?;
            let mut positions = Vec::new();
            for row in &rows {
                let aggregate = row.text(0).map_err(Self::Dialect::unavailable)?;
                let edition = row.text(1).map_err(Self::Dialect::unavailable)?;
                let root = row.bytes(2).map_err(Self::Dialect::unavailable)?;
                let next = stored_position::<Self::Dialect>(row, 3)?;
                let cover = rows::cover(&aggregate, edition, &root)?;
                positions.push((cover, next));
            }
            Ok(positions)
        }
    }

    /// The dead letters of `handler` on `stream`, by id: one statement.
    fn letters(
        &mut self,
        handler: Option<&str>,
        stream: Option<StreamRef<'_>>,
        after: Option<LetterId>,
        limit: usize,
    ) -> impl Future<Output = Result<Vec<Letter>, StoreError>> + Send {
        async move {
            let letters = statements::letters(handler, stream, after, limit);
            let rows = self.rows(letters).await?;
            (rows.iter())
                .map(|row| {
                    let (_, stream) = stored_stream(row)?;
                    Ok(stored_letter(stream, row)?.0)
                })
                .collect()
        }
    }

    /// The first of the dead letters that can pass, after `after`: one statement.
    fn next_passing(
        &mut self,
        after: Option<(Timestamp, LetterId)>,
    ) -> impl Future<Output = Result<Option<(Timestamp, LetterId)>, StoreError>> + Send {
        async move {
            let rows = self.rows(statements::next_passing(after)).await?;
            let Some(row) = rows.first() else {
                return Ok(None);
            };
            let at = row.number(0).map_err(Self::Dialect::unavailable)?;
            let id = row.number(1).map_err(Self::Dialect::unavailable)?;
            Ok(Some((rows::instant(at), LetterId(id.unsigned_abs()))))
        }
    }

    /// The fact of `owner`'s write the admission rule needs next, added to
    /// `facts`. A position is asked after by moving it, one statement:
    /// the write's refusal undoes it with its transaction.
    fn learn(
        &mut self,
        owner: &str,
        need: Need<'_>,
        facts: &mut Facts,
    ) -> impl Future<Output = Result<(), StoreError>> + Send {
        async move {
            match need {
                Need::Length(stream) => {
                    facts.length = Some(self.head(stream).await?.next_sequence);
                }
                Need::Position(mark) => {
                    let moved = self.insert(statements::put_position(owner, mark)).await?;
                    facts.positions.push(match moved {
                        1 => mark.expected,
                        _ => self.position(at(owner, mark.stream)).await?,
                    });
                }
                Need::Standing(failed) => {
                    facts.standing = Some(self.position(at(owner, failed.stream)).await?);
                }
                Need::Deleted(failed) => {
                    let last = self.last_tombstone(failed.stream).await?;
                    facts.deleted = Some(last.unwrap_or(0));
                }
            }
            Ok(())
        }
    }

    /// `write`'s events judged ([`admission::lands`]), nothing yet inserted.
    fn admit<'w>(
        &mut self,
        write: &Write<'w>,
        facts: &mut Facts,
    ) -> impl Future<Output = Result<Landing<'w>, StoreError>> + Send {
        async move {
            loop {
                match admission::lands(write, facts) {
                    Ok(landing) => return Ok(landing),
                    Err(Halt::Needs(need)) => self.learn(write.owner, need, facts).await?,
                    Err(Halt::Refused(refused)) => return Err(refused),
                }
            }
        }
    }

    /// A step's write: its events admitted and landed, then its marks and its
    /// failure.
    fn write(
        &mut self,
        write: &Write<'_>,
    ) -> impl Future<Output = Result<Written, StoreError>> + Send {
        async move {
            let mut facts = Facts::default();
            let landing = self.admit(write, &mut facts).await?;
            if let Some(append) = write.events {
                self.land(append).await?;
            }
            let suspended = self.put_marks(write, &landing, &mut facts).await?;
            Ok(Written {
                next_sequence: landing.next_sequence(),
                suspended,
                waiting: self.keep_outbox(write).await?,
            })
        }
    }

    /// What `write` does to the outbox ([`outbox::step`]), or to the buffer where its owner's
    /// entries are there ([`Pending`]), and what then waits on the stream it wrote. What goes is of its owner alone, by key: no other hearer's write
    /// waits for it.
    fn keep_outbox(
        &mut self,
        write: &Write<'_>,
    ) -> impl Future<Output = Result<Vec<Waiting>, StoreError>> + Send {
        async move {
            let step = outbox::step(write);
            for gone in &step.gone {
                let remove = match write.pending {
                    Pending::Outbox => statements::remove_entries::<Outbox>(gone),
                    Pending::Buffer => statements::remove_entries::<BufferedFacts>(gone),
                };
                self.execute(remove).await?;
            }
            let Some(events) = write.events else {
                return Ok(Vec::new());
            };
            let rows = self.made_and_waiting(events.stream, &step);
            let mut waiting = rows.await?;
            waiting.sort_unstable();
            Ok(outbox::pages(waiting))
        }
    }

    /// What `step` makes added, and what waits on `stream` for each whom it asks for, in
    /// no order: a page for each at least. A database that answers what it adds does both in
    /// one statement.
    fn made_and_waiting(
        &mut self,
        stream: StreamRef<'_>,
        step: &outbox::Step<'_>,
    ) -> impl Future<Output = Result<Vec<(String, u64)>, StoreError>> + Send {
        async move {
            self.add_entries(&step.made).await?;
            let mut waiting = Vec::new();
            for hearers in step.asked.chunks(UNION) {
                if let Some(rows) = statements::waiting_for_each(stream, hearers) {
                    waiting.extend(self.entries(rows).await?);
                }
            }
            Ok(waiting)
        }
    }

    fn add_entries(
        &mut self,
        made: &[Entries<'_>],
    ) -> impl Future<Output = Result<(), StoreError>> + Send {
        async move {
            for made in made.chunks(UNION) {
                if let Some(insert) = statements::add_entries(made) {
                    self.insert(insert).await?;
                }
            }
            Ok(())
        }
    }

    /// `(hearer, sequence)` rows.
    fn entries(
        &mut self,
        statement: impl SqlStatement,
    ) -> impl Future<Output = Result<Vec<(String, u64)>, StoreError>> + Send {
        async move {
            let rows = self.rows(statement).await?;
            let entry = |row: &Self::Row| {
                let hearer = row.text(0).map_err(Self::Dialect::unavailable)?;
                Ok((hearer, stored_position::<Self::Dialect>(row, 1)?))
            };
            rows.iter().map(entry).collect()
        }
    }

    /// What waits on `stream` for `hearer` from `from` on, lowest first: one statement.
    fn waiting(
        &mut self,
        stream: StreamRef<'_>,
        hearer: &str,
        from: u64,
        limit: usize,
    ) -> impl Future<Output = Result<Vec<u64>, StoreError>> + Send {
        async move {
            let waiting = self.entries(statements::waiting::<Outbox>(stream, hearer, from, limit));
            Ok((waiting.await?.into_iter()).map(|(_, at)| at).collect())
        }
    }

    /// The streams on which something in `T` waits for `hearer`: one statement.
    fn open_streams<T: EntryTable>(
        &mut self,
        hearer: &str,
        after: Option<StreamRef<'_>>,
        limit: usize,
    ) -> impl Future<Output = Result<Vec<(Cover, u64)>, StoreError>> + Send {
        async move {
            let rows = self.rows(statements::open_streams::<T>(hearer, after, limit));
            let rows = rows.await?;
            let open = |row: &Self::Row| {
                let (_, stream) = stored_stream(row)?;
                Ok((stream, stored_position::<Self::Dialect>(row, 3)?))
            };
            rows.iter().map(open).collect()
        }
    }

    /// What each of `hearers` has yet to do of what is in `T`: one statement.
    fn backlog<T: EntryTable>(
        &mut self,
        hearers: &[&str],
    ) -> impl Future<Output = Result<Vec<Backlog>, StoreError>> + Send {
        async move {
            let rows = match hearers {
                [] => Vec::new(),
                hearers => self.rows(statements::backlog::<T>(hearers)).await?,
            };
            let mut found: BTreeMap<String, Backlog> = BTreeMap::new();
            for row in &rows {
                let part = stored_backlog(row);
                let part = part.map_err(|cause| StoreError::Damaged { cause })?;
                let one = found.entry(part.hearer.clone()).or_default();
                *one = Backlog {
                    entries: one.entries + part.entries,
                    oldest: one.oldest.or(part.oldest),
                    dead_letters: one.dead_letters + part.dead_letters,
                    oldest_dead_letter: one.oldest_dead_letter.or(part.oldest_dead_letter),
                    hearer: part.hearer,
                };
            }
            Ok(outbox::backlogs(hearers, found.into_values()))
        }
    }

    /// The stream part of an admitted write: the pages inserted, the
    /// stream's snapshot replaced by the one it carries, the stream touched.
    fn land(&mut self, append: Append<'_>) -> impl Future<Output = Result<(), StoreError>> + Send {
        async move {
            self.insert_pages(append.stream, append.pages).await?;
            if let Some(snapshot) = append.snapshot {
                self.insert(statements::upsert_snapshot::<Self::Dialect>(
                    append.stream,
                    snapshot,
                ))
                .await?;
            }
            if !append.pages.is_empty() {
                self.touch(append.stream, append.pages);
            }
            Ok(())
        }
    }

    /// `pages` inserted, in as many statements as their number takes.
    fn insert_pages(
        &mut self,
        stream: StreamRef<'_>,
        pages: &[EventPage],
    ) -> impl Future<Output = Result<(), StoreError>> + Send {
        async move {
            for chunk in pages.chunks(INSERT_CHUNK) {
                self.insert(statements::insert_pages::<Self::Dialect>(stream, chunk))
                    .await?;
            }
            Ok(())
        }
    }

    /// The sequence of `stream`'s latest tombstone, if a delete left one.
    fn last_tombstone(
        &mut self,
        stream: StreamRef<'_>,
    ) -> impl Future<Output = Result<Option<u64>, StoreError>> + Send {
        async move {
            let candidates = statements::tombstone_candidates::<Self::Dialect>(stream);
            let candidates = self.pages(stream, candidates).await?;
            let last = candidates.iter().find(|page| tombstone::is(page));
            Ok(last.map(EventPage::plain_sequence))
        }
    }

    /// The write's positions moved and the event its owner failed on, all
    /// admitted ([`Landing::moves`]): a position moved has taken the dead letter that
    /// held the owner there with it (a trigger's), so one that it goes on from is made
    /// such a one first, and the failure the write carries lands after. Whether the
    /// failure suspended the owner.
    fn put_marks(
        &mut self,
        write: &Write<'_>,
        landing: &Landing<'_>,
        facts: &mut Facts,
    ) -> impl Future<Output = Result<bool, StoreError>> + Send {
        async move {
            if let Some(failed) = write.failure.filter(|failed| moves_past(write, failed)) {
                self.execute(statements::leave_behind(write.owner, &failed))
                    .await?;
            }
            loop {
                match landing.moves(facts) {
                    Ok(()) => break,
                    Err(Halt::Needs(need)) => self.learn(write.owner, need, facts).await?,
                    Err(Halt::Refused(refused)) => return Err(refused),
                }
            }
            let Some(failed) = &write.failure else {
                return Ok(false);
            };
            self.alone_with_dead_letters().await?;
            match failed.behind && !moves_past(write, failed) {
                true => self.count_again(write.owner, failed, facts).await?,
                false => {
                    let put = statements::put_letter::<Self::Dialect>(write.owner, failed, None);
                    self.insert(put).await?;
                }
            }
            self.suspend_at(write.owner, failed).await
        }
    }

    /// `failed` counted on the dead letter that `owner`, past its event as `facts` say,
    /// has of it: refused where that is there no more ([`FailedEvent`]).
    fn count_again(
        &mut self,
        owner: &str,
        failed: &FailedEvent<'_>,
        facts: &Facts,
    ) -> impl Future<Output = Result<(), StoreError>> + Send {
        async move {
            let counted = self.execute(statements::count_again(owner, failed)).await?;
            if counted > 0 {
                return Ok(());
            }
            let stands = facts.standing.unwrap_or_default();
            let (stream, position) = (failed.stream, failed.position);
            Err(StoreError::position_moved(owner, stream, position, stands))
        }
    }

    /// `owner` suspended whole if its dead letter of `failed`, kept now, is one too many
    /// ([`FailedEvent::counts`]); whether it was.
    fn suspend_at(
        &mut self,
        owner: &str,
        failed: &FailedEvent<'_>,
    ) -> impl Future<Output = Result<bool, StoreError>> + Send {
        async move {
            let Some(limit) = failed.counts else {
                return Ok(false);
            };
            let stopped = self.rows(statements::stopped_at_least(owner, limit));
            if stopped.await?.is_empty() {
                return Ok(false);
            }
            let whole = Suspension::of_handler(owner);
            let put = statements::put_suspension(&whole, failed.latest.at);
            Ok(self.insert(put).await? == 1)
        }
    }

    /// The dead letter `id` removed, if it is there, and an ingester's fact in it known no
    /// more where it `forgets`.
    fn discard(
        &mut self,
        id: LetterId,
        forgets: bool,
    ) -> impl Future<Output = Result<bool, StoreError>> + Send {
        async move {
            let rows = self.rows(statements::delete_letter(id)).await?;
            let Some(gone) = rows.first() else {
                return Ok(false);
            };
            let handler = gone.text(0).map_err(Self::Dialect::unavailable)?;
            let event = gone.bytes(1).map_err(Self::Dialect::unavailable)?;
            if forgets {
                buffer::forget(self, &handler, &event).await?;
            }
            Ok(true)
        }
    }

    /// `suspended` put in place, unless it is already.
    fn suspend(
        &mut self,
        suspended: &Suspended,
    ) -> impl Future<Output = Result<(), StoreError>> + Send {
        async move {
            let Suspended { suspension, since } = suspended;
            let put = statements::put_suspension(suspension, *since);
            self.insert(put).await.map(drop)
        }
    }

    /// One delete of exactly its row, none deleted being
    /// [`StoreError::SuspensionNotFound`], and for a whole handler's its
    /// dead letters counting no more.
    fn resume(
        &mut self,
        suspension: &Suspension,
    ) -> impl Future<Output = Result<(), StoreError>> + Send {
        async move {
            if self
                .execute(statements::lift_suspension(suspension))
                .await?
                == 0
            {
                return Err(suspension.not_found());
            }
            if suspension.is_of_handler() {
                let cleared = statements::count_none(&suspension.component);
                self.execute(cleared).await?;
            }
            Ok(())
        }
    }

    /// The suspensions that `statement` answers.
    fn suspensions(
        &mut self,
        statement: impl SqlStatement,
    ) -> impl Future<Output = Result<Vec<Suspended>, StoreError>> + Send {
        async move {
            let rows = self.rows(statement).await?;
            rows.iter()
                .map(stored_suspension::<Self::Dialect>)
                .collect()
        }
    }

    fn is_suspended(
        &mut self,
        component: &str,
        stream: StreamRef<'_>,
    ) -> impl Future<Output = Result<bool, StoreError>> + Send {
        async move {
            let found = self.rows(statements::suspended(component, stream)).await?;
            Ok(!found.is_empty())
        }
    }

    /// `stream` deleted, `meta` on the tombstone it leaves, of which `hearers` have to hear,
    /// if it is at `expected`: how many events went.
    #[cfg(feature = "delete")]
    fn delete(
        &mut self,
        stream: StreamRef<'_>,
        expected: u64,
        meta: &angzarr_ports::angzarr_proto::v1::EventMeta,
        hearers: &[angzarr_ports::Hearer<'_>],
    ) -> impl Future<Output = Result<u64, StoreError>> + Send {
        async move {
            // Of what goes no byte is decoded that its going depends on: damage to it
            // must keep nobody's data here.
            let last = self.rows(statements::last(stream)).await?;
            let actual = match last.first() {
                None => 0,
                Some(last) => {
                    let sequence = last.number(0).map_err(Self::Dialect::unavailable)?;
                    sequence.unsigned_abs() + 1
                }
            };
            if actual != expected {
                return Err(StoreError::conflict(stream, expected, actual));
            }
            let from = match self.last_tombstone(stream).await {
                Err(StoreError::Unreadable { .. }) => 0,
                read => read?.map_or(0, |last| last + 1),
            };
            if from > 0 && actual <= from {
                // Deleted already: what is kept on it is of the delete.
                return Ok(0);
            }
            // The stream is kept: the events after its last tombstone are
            // deleted and a tombstone follows them, if there were any, at the
            // head. The tombstone is inserted first, where the stream runs on
            // (the trigger that keeps a stream dense takes a row nowhere else),
            // then the events below it are deleted: a stream is dense from 0 or
            // from its latest tombstone, so it holds events after `from` exactly
            // when its head is past `from`.
            let closed = [tombstone::page(actual, meta.clone())];
            // The dead letters on it go: each holds one of its events whole. They go
            // before the entries in the outbox, as in a handler's own write, or the two
            // could each wait for the other.
            self.execute(statements::delete_letters_on(stream)).await?;
            let deleted = if actual == 0 {
                0
            } else {
                self.insert(statements::insert_pages::<Self::Dialect>(stream, &closed))
                    .await?;
                // Before their events, and by hand: a host's connection to SQLite may
                // keep no foreign key.
                self.execute(statements::remove_everybodys(stream, &(from..actual)))
                    .await?;
                self.add_entries(&outbox::of_tombstone(stream, &closed[0], hearers))
                    .await?;
                self.execute(statements::delete_events_between(stream, from, actual))
                    .await?
            };
            self.execute(statements::delete_snapshot_of(stream)).await?;
            // The positions on it stay: they are its drivers' record of what
            // their handlers processed, which a delete never touches (14.68).
            if deleted > 0 {
                self.touch(stream, &closed);
            }
            Ok(deleted)
        }
    }

    /// Every table's rows, gathered by stream in the key's order, then the
    /// suspensions in their order. Pages, snapshots and dead letters are given as
    /// their columns hold them.
    fn export(&mut self) -> impl Future<Output = Result<Vec<ExportRow>, StoreError>> + Send {
        async move {
            let mut gathered = Gathered::default();
            let pages = self.rows(statements::export_pages()).await?;
            gathered.add(pages, |stream, row| {
                let sequence = row.number(3).map_err(Self::Dialect::unavailable)?;
                let wire = row.number(5).map_err(Self::Dialect::unavailable)?;
                let stored = row.bytes(4).map_err(Self::Dialect::unavailable)?;
                Ok(ExportRow::Page {
                    stored: rows::current_page(&stream, sequence, wire, stored)?,
                    stream,
                    sequence: sequence.unsigned_abs(),
                })
            })?;
            let snapshots = self.rows(statements::export_snapshots()).await?;
            gathered.add(snapshots, |stream, row| {
                let stored = row.bytes(3).map_err(Self::Dialect::unavailable)?;
                let wire = row.number(4).map_err(Self::Dialect::unavailable)?;
                let stored = rows::current_snapshot(&stream, wire, stored)?;
                Ok(ExportRow::Snapshot { stream, stored })
            })?;
            let positions = self.rows(statements::export_positions()).await?;
            gathered.add(positions, |stream, row| {
                Ok(ExportRow::Position {
                    stream,
                    handler: row.text(3).map_err(Self::Dialect::unavailable)?,
                    next: stored_position::<Self::Dialect>(row, 4)?,
                })
            })?;
            let letters = self.rows(statements::export_dead_letters()).await?;
            gathered.add(letters, |stream, row| {
                let (letter, stored) = stored_letter(stream, row)?;
                let letter = Box::new(letter);
                Ok(ExportRow::DeadLetter { letter, stored })
            })?;
            let entries = self.rows(statements::export_outbox()).await?;
            gathered.add(entries, |stream, row| {
                Ok(ExportRow::Outbox {
                    stream,
                    hearer: row.text(3).map_err(Self::Dialect::unavailable)?,
                    sequence: stored_position::<Self::Dialect>(row, 4)?,
                })
            })?;
            buffer::export(self, &mut gathered).await?;
            let held = self.suspensions(statements::export_suspensions()).await?;
            let mut rows: Vec<ExportRow> = gathered.0.into_values().flatten().collect();
            rows.extend(buffer::export_seen(self).await?);
            rows.extend(held.into_iter().map(ExportRow::Suspension));
            Ok(rows)
        }
    }

    /// Land a checked import plan into this transaction: refused
    /// [`StoreError::ImportTargetNotEmpty`] if the store holds a row; its
    /// streams' pages under the bulk-load mark, each stream
    /// touched once; then its snapshots, positions, dead
    /// letters, entries in the outbox, ingesters' lines and suspensions.
    fn land_import(
        &mut self,
        plan: &ImportPlan,
    ) -> impl Future<Output = Result<(), StoreError>> + Send {
        async move {
            if !self.rows(statements::holds_any_row()).await?.is_empty() {
                return Err(StoreError::ImportTargetNotEmpty);
            }
            self.execute(statements::remint_identity::<Self::Dialect>())
                .await?;
            self.insert(statements::bulk_load_begin()).await?;
            for planned in &plan.streams {
                let stream = StreamRef::try_from(&planned.stream)?;
                self.insert_pages(stream, &planned.pages).await?;
                self.touch(stream, &planned.pages);
            }
            self.execute(statements::bulk_load_end()).await?;
            for (stream, snapshot) in &plan.snapshots {
                let stream = StreamRef::try_from(stream)?;
                self.insert(statements::upsert_snapshot::<Self::Dialect>(
                    stream, snapshot,
                ))
                .await?;
            }
            for (stream, handler, next) in &plan.positions {
                let stream = StreamRef::try_from(stream)?;
                self.insert(statements::import_position(stream, handler, *next))
                    .await?;
            }
            for letter in &plan.dead_letters {
                self.import_letter(letter).await?;
            }
            for entries in plan.outbox.chunks(UNION) {
                let entries: Result<Vec<_>, _> = entries.iter().map(|one| one.of()).collect();
                self.add_entries(&entries?).await?;
            }
            buffer::import(self, plan).await?;
            for suspended in &plan.suspensions {
                self.suspend(suspended).await?;
            }
            Ok(())
        }
    }

    /// `letter` landed under its own id.
    fn import_letter(
        &mut self,
        letter: &Letter,
    ) -> impl Future<Output = Result<(), StoreError>> + Send {
        async move {
            let failed = FailedEvent {
                stream: StreamRef::try_from(&letter.stream)?,
                position: letter.event.plain_sequence(),
                behind: letter.behind,
                handler_kind: letter.handler_kind,
                event: &letter.event,
                tries: NonZeroU32::new(letter.failures).unwrap_or(NonZeroU32::MIN),
                first: &letter.first,
                latest: &letter.latest,
                counts: letter.counts.then_some(NonZeroU32::MIN),
                passes: letter.passes,
            };
            let id = Some(letter.id);
            let put = statements::put_letter::<Self::Dialect>(&letter.handler, &failed, id);
            self.insert(put).await.map(drop)
        }
    }
}

/// Whether `write` takes its owner past the event of `failed`, which it goes on from.
fn moves_past(write: &Write<'_>, failed: &FailedEvent<'_>) -> bool {
    failed.behind && (write.marks.iter()).any(|mark| mark.stream == failed.stream && mark.moves())
}

/// A row's stream: its key, from its first three columns, and its cover.
fn stored_stream(row: &impl Stored) -> Result<(StoredKey, Cover), StoreError> {
    let key = || -> Result<StoredKey, Cause> {
        Ok((
            sound(row, Stored::text, 0)?,
            sound(row, Stored::text, 1)?,
            sound(row, Stored::bytes, 2)?,
        ))
    };
    let key = key().map_err(|cause| StoreError::Damaged { cause })?;
    let cover = rows::cover(&key.0, key.1.clone(), &key.2)?;
    Ok((key, cover))
}

/// The position, or the sequence, in `row`'s column `at`.
fn stored_position<D: Dialect>(row: &impl Stored, at: usize) -> Result<u64, StoreError> {
    let next = row.number(at).map_err(D::unavailable)?;
    Ok(next.unsigned_abs())
}

/// The suspension in a row of `statements::suspension_rows`.
fn stored_suspension<D: Dialect>(row: &impl Stored) -> Result<Suspended, StoreError> {
    let root = row.bytes(2).map_err(D::unavailable)?;
    let since = row.bytes(4).map_err(D::unavailable)?;
    let suspension = rows::suspension(
        row.text(0).map_err(D::unavailable)?,
        row.text(1).map_err(D::unavailable)?,
        &root,
        row.text(3).map_err(D::unavailable)?,
    )?;
    let since = rows::since(&since)?;
    Ok(Suspended { suspension, since })
}

/// The dead letter on `stream` in a row of its columns
/// (`statements::letters`), and its event's own bytes.
fn stored_letter(stream: Cover, row: &impl Stored) -> Result<(Letter, Vec<u8>), StoreError> {
    match letter_row(row) {
        Ok(letter) => letter.letter(stream),
        Err(cause) => Err(StoreError::dead_letter_unreadable(stream, cause)),
    }
}

/// The half of a hearer's backlog that a row of [`statements::backlog`] says.
fn stored_backlog<R: Stored>(row: &R) -> Result<Backlog, Cause> {
    let hearer = sound(row, R::text, 0)?;
    let count = |count: i64| u64::try_from(count).unwrap_or_default();
    Ok(match sound(row, R::number_or_none, 1)? {
        Some(entries) => Backlog {
            hearer,
            entries: count(entries),
            oldest: sound(row, R::number_or_none, 2)?.map(rows::recorded),
            ..Backlog::default()
        },
        None => Backlog {
            hearer,
            dead_letters: count(sound(row, R::number, 3)?),
            oldest_dead_letter: Some(rows::first_failed(&sound(row, R::bytes, 4)?)?),
            ..Backlog::default()
        },
    })
}

fn letter_row<R: Stored>(row: &R) -> Result<rows::LetterRow, Cause> {
    let text = |at| sound(row, R::text, at);
    let bytes = |at| sound(row, R::bytes, at);
    let number = |at| sound(row, R::number, at);
    Ok(rows::LetterRow {
        id: number(3)?,
        handler: text(4)?,
        handler_kind: number(5)?,
        event: bytes(6)?,
        failures: number(7)?,
        first: (bytes(8)?, text(9)?, bytes(10)?),
        latest: (bytes(11)?, text(12)?, bytes(13)?),
        counts: number(14)? != 0,
        passing_at: sound(row, R::number_or_none, 15)?,
        behind: number(16)?,
    })
}

/// The snapshot in a `(snapshot, wire)` row on `stream`, decoded as the
/// wire version that wrote it; unreadable, naming the column, where one holds
/// no value that the store writes.
fn stored_snapshot(stream: StreamRef<'_>, row: &impl Stored) -> Result<Snapshot, StoreError> {
    let read = || -> Result<(Vec<u8>, i64), Cause> {
        let bytes = sound(row, Stored::bytes, 0)?;
        Ok((bytes, sound(row, Stored::number, 1)?))
    };
    let (bytes, wire) = read().map_err(|cause| StoreError::unreadable(stream, 0, cause))?;
    rows::snapshot(&stream.to_cover(), wire, &bytes)
}

/// Each stream's export rows, gathered table by table: a stream's pages
/// first, then its snapshot, its positions, its
/// dead letters, its entries in the outbox and its row and facts of an ingester's, as the
/// tables are read in that order.
#[derive(Default)]
pub(crate) struct Gathered(BTreeMap<StoredKey, Vec<ExportRow>>);

impl Gathered {
    /// Add one row of each of `rows`, its stream from its first columns
    /// and the rest made by `make`.
    pub(crate) fn add<R: Stored>(
        &mut self,
        rows: Vec<R>,
        mut make: impl FnMut(Cover, &R) -> Result<ExportRow, StoreError>,
    ) -> Result<(), StoreError> {
        for row in rows {
            let (key, cover) = stored_stream(&row)?;
            let exported = make(cover, &row)?;
            self.0.entry(key).or_default().push(exported);
        }
        Ok(())
    }
}

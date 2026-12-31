//! The statements every SQL store runs, built with sea-query from the schema's
//! identifiers ([`crate::schema`]) and rendered by each with its database's own
//! builder. What a database says in words of its own is its [`Dialect`]'s. The
//! reads of one stream share one condition, its key ([`keyed`]).

use std::num::NonZeroU32;
#[cfg(feature = "delete")]
use std::ops::Range;

use angzarr_ports::angzarr_proto::v1::event_meta::Causation;
use angzarr_ports::angzarr_proto::v1::{EventPage, Snapshot};
use angzarr_ports::outbox::{Entries, WAITING_PAGE};
use angzarr_ports::tombstone;
use angzarr_ports::{
    FailedEvent, Letter, LetterFailure, LetterId, Mark, PositionKey, Start, Started,
    StoredInstant as _, StreamRef, Suspension, Timestamp, Uuid, WireTime as _, WireVersion,
};
use prost::{Message, Name};
use sea_query::{
    Alias, Cond, Condition, DeleteStatement, Expr, ExprTrait, Func, InsertStatement, Keyword,
    OnConflict, Order, Query, SelectStatement, SimpleExpr, UnionType, UpdateStatement, Value,
};

use crate::rows;
use crate::schema::{
    BulkLoad, DeadLetters, EntryTable, Events, Feeds, Keyed, Outbox, Positions, RuntimeState,
    SeenFacts, Snapshots, StoreIdentity,
};
use crate::Dialect;

/// An insert, or why sea-query could not build it: a row of another length than
/// its columns.
pub type Built = Result<InsertStatement, sea_query::error::Error>;

/// A stream's key as its rows hold it: the aggregate (column `domain`),
/// the edition column (`''` for main) and the root's bytes. Its order is
/// `StreamRef`'s: by aggregate, then main first, then each edition by
/// name, then root.
pub type StoredKey = (String, String, Vec<u8>);

/// `stream`'s key as its rows hold it.
pub fn stream_key(stream: StreamRef<'_>) -> StoredKey {
    (
        stream.aggregate.to_string(),
        stream.edition.unwrap_or_default().to_string(),
        stream.root.as_bytes().to_vec(),
    )
}

/// Whether a row of `T` is the stream `key`'s, by `T`'s key columns.
pub fn keyed<T: Keyed>((aggregate, edition, root): StoredKey) -> Condition {
    let [domain_column, edition_column, root_column] = T::KEY;
    Cond::all()
        .add(Expr::col(domain_column).eq(aggregate))
        .add(Expr::col(edition_column).eq(edition))
        .add(Expr::col(root_column).eq(root))
}

/// `value` as a literal of the statement's own text, not a bound
/// parameter: its constants are the same on every run.
pub fn literal(value: impl Into<Value>) -> SimpleExpr {
    SimpleExpr::Constant(value.into())
}

/// `columns`, each to order by, ascending.
pub fn ascending<T, const N: usize>(columns: [T; N]) -> [(T, Order); N] {
    columns.map(|column| (column, Order::Asc))
}

/// `select` as a scalar subquery, `(SELECT ..)`.
pub fn scalar(select: SelectStatement) -> SimpleExpr {
    SimpleExpr::SubQuery(None, Box::new(select.into()))
}

/// A sequence as SQL's 64-bit signed integer. Sequences count events in one
/// stream, so they never reach the sign bit.
pub fn sequence_column(sequence: u64) -> i64 {
    i64::try_from(sequence).unwrap_or(i64::MAX)
}

/// An instant as the `recorded_at` column keeps it: nanoseconds since the
/// epoch, saturating at the column's range.
pub fn instant_column(at: Timestamp) -> i64 {
    let nanos = at.as_nanosecond();
    i64::try_from(nanos).unwrap_or(if nanos < 0 { i64::MIN } else { i64::MAX })
}

/// Rows `(sequence, page, wire)` of `stream` that `condition` holds of;
/// ordered by the caller.
fn timeline(stream: StreamRef<'_>, condition: Condition) -> SelectStatement {
    Query::select()
        .columns([Events::Sequence, Events::Page, Events::Wire])
        .from(Events::Table)
        .cond_where(keyed::<Events>(stream_key(stream)))
        .cond_where(condition)
        .to_owned()
}

/// Rows `(sequence, page, wire)`: the stream's last page.
pub fn last(stream: StreamRef<'_>) -> SelectStatement {
    timeline(stream, Cond::all())
        .order_by(Events::Sequence, Order::Desc)
        .limit(1)
        .to_owned()
}

/// Rows `(sequence, page, wire)` with `from <= sequence < to`, in order.
pub fn pages(stream: StreamRef<'_>, from: u64, to: u64) -> SelectStatement {
    let range = Cond::all()
        .add(Expr::col(Events::Sequence).gte(sequence_column(from)))
        .add(Expr::col(Events::Sequence).lt(sequence_column(to)));
    timeline(stream, range)
        .order_by(Events::Sequence, Order::Asc)
        .to_owned()
}

/// Rows `(sequence, page, wire)` with `from <= sequence`, and the stream's
/// last page whether or not it is in that range (once more if it is: the
/// caller drops the repeat), in one statement: the pages from `from` to
/// the end and the head are one moment, with no transaction round trips.
/// Each member searches the stream's key, as [`pages`] and [`last`] do.
pub fn pages_and_last(stream: StreamRef<'_>, from: u64) -> SelectStatement {
    let rows = |part: SelectStatement, name: &str| {
        Query::select()
            .columns([Events::Sequence, Events::Page, Events::Wire])
            .from_subquery(part, Alias::new(name))
            .to_owned()
    };
    let after = Cond::all().add(Expr::col(Events::Sequence).gte(sequence_column(from)));
    let mut after = timeline(stream, after);
    after.order_by(Events::Sequence, Order::Asc);
    rows(after, "pages")
        .union(UnionType::All, rows(last(stream), "head"))
        .to_owned()
}

/// Rows `(sequence, page, wire)` the command `command_id` caused: the
/// dedup lookup.
pub fn of_command(stream: StreamRef<'_>, command_id: Uuid) -> SelectStatement {
    let caused = Cond::all().add(Expr::col(Events::CommandId).eq(command_id.as_bytes().to_vec()));
    timeline(stream, caused)
        .order_by(Events::Sequence, Order::Asc)
        .to_owned()
}

/// Rows `(sequence, page, wire)` recorded at or before `until`.
pub fn until(stream: StreamRef<'_>, until: Timestamp) -> SelectStatement {
    let before = Cond::all().add(Expr::col(Events::RecordedAt).lte(instant_column(until)));
    timeline(stream, before)
        .order_by(Events::Sequence, Order::Asc)
        .to_owned()
}

/// The columns a position is written in: its stream, its handler, where
/// it stands.
const POSITION: [Positions; 5] = [
    Positions::Domain,
    Positions::Edition,
    Positions::Root,
    Positions::Handler,
    Positions::Next,
];

/// The columns of a position's primary key.
const POSITION_KEY: [Positions; 4] = [
    Positions::Domain,
    Positions::Edition,
    Positions::Root,
    Positions::Handler,
];

/// Whether a `positions` row is `key`'s: its handler's, on its stream.
fn position_of(key: PositionKey<'_>) -> Condition {
    keyed::<Positions>(stream_key(key.stream)).add(Expr::col(Positions::Handler).eq(key.handler))
}

/// Row `(next)`: a handler's position on a stream.
pub fn position(key: PositionKey<'_>) -> SelectStatement {
    Query::select()
        .column(Positions::Next)
        .from(Positions::Table)
        .cond_where(position_of(key))
        .to_owned()
}

/// Where `key`'s handler stands, as a scalar: 0 where it has no row.
fn standing(key: PositionKey<'_>) -> SimpleExpr {
    Func::coalesce([scalar(position(key)), literal(0)]).into()
}

/// Rows `(domain, edition, root, next)` of `handler`'s positions above 0,
/// in stream order.
pub fn handler_positions(handler: &str) -> SelectStatement {
    Query::select()
        .columns(Positions::KEY)
        .column(Positions::Next)
        .from(Positions::Table)
        .cond_where(Expr::col(Positions::Handler).eq(handler))
        .cond_where(Expr::col(Positions::Next).gt(literal(0)))
        .order_by_columns(ascending(Positions::KEY))
        .to_owned()
}

/// Move `owner`'s position on `mark`'s stream to `mark.next`, only if it
/// stands at `mark.expected` (no row standing at 0): one row changed when
/// it moved, none when the position is elsewhere (another instance moved
/// it). A start there is over as it moves, and a compensation is noted no more.
pub fn put_position(owner: &str, mark: &Mark<'_>) -> Built {
    let (aggregate, edition, root) = stream_key(mark.stream);
    let key = PositionKey {
        handler: owner,
        stream: mark.stream,
    };
    let moved = Query::select()
        .exprs([
            Expr::val(aggregate),
            Expr::val(edition),
            Expr::val(root),
            Expr::val(owner),
            Expr::val(sequence_column(mark.next)),
        ])
        .cond_where(Expr::expr(standing(key)).eq(sequence_column(mark.expected)))
        .to_owned();
    let mut there = OnConflict::columns(POSITION_KEY);
    there.update_column(Positions::Next);
    if mark.moves() {
        there.value(Positions::StartUntil, None::<i64>);
        there.value(Positions::Compensates, 0_i64);
    }
    Ok(Query::insert()
        .into_table(Positions::Table)
        .columns(POSITION)
        .select_from(moved)?
        .on_conflict(there)
        .to_owned())
}

/// Note at `key` that a compensation may be out, only where its handler stands at
/// `position` (no row standing at 0): one row changed when it is noted, none when the
/// position is elsewhere.
pub fn note_compensation(key: PositionKey<'_>, position: u64) -> Built {
    let (aggregate, edition, root) = stream_key(key.stream);
    let noted = Query::select()
        .exprs([
            Expr::val(aggregate),
            Expr::val(edition),
            Expr::val(root),
            Expr::val(key.handler),
            Expr::val(sequence_column(position)),
            literal(1),
        ])
        .cond_where(Expr::expr(standing(key)).eq(sequence_column(position)))
        .to_owned();
    let there = OnConflict::columns(POSITION_KEY)
        .update_column(Positions::Compensates)
        .to_owned();
    Ok(Query::insert()
        .into_table(Positions::Table)
        .columns(POSITION.into_iter().chain([Positions::Compensates]))
        .select_from(noted)?
        .on_conflict(there)
        .to_owned())
}

/// Row `(next, compensates)`: where `key`'s handler stands, and 1 where a compensation is
/// noted there; no row where it stands at 0 with none.
pub fn stands(key: PositionKey<'_>) -> SelectStatement {
    position(key).column(Positions::Compensates).to_owned()
}

/// Row `(starts)`: `start` begun, only where its handler stands at its position (no
/// row standing at 0) and no start there holds; no row where it is not.
pub fn begin_start<D: Dialect>(start: &Start<'_>) -> Built {
    let (aggregate, edition, root) = stream_key(start.key.stream);
    let begun = Query::select()
        .exprs([
            Expr::val(aggregate),
            Expr::val(edition),
            Expr::val(root),
            Expr::val(start.key.handler),
            Expr::val(sequence_column(start.position)),
            literal(1),
            holds_until::<D>(start),
        ])
        .cond_where(Expr::expr(standing(start.key)).eq(sequence_column(start.position)))
        .to_owned();
    let until = || Expr::col((Positions::Table, Positions::StartUntil));
    let over = Cond::any()
        .add(until().is_null())
        .add(until().lte(D::clock(start.now)));
    let another = Expr::col((Positions::Table, Positions::Starts)).add(literal(1));
    let replaced = OnConflict::columns(POSITION_KEY)
        .value(Positions::Starts, another)
        .update_column(Positions::StartUntil)
        .action_cond_where(over)
        .to_owned();
    let columns = POSITION.into_iter();
    Ok(Query::insert()
        .into_table(Positions::Table)
        .columns(columns.chain([Positions::Starts, Positions::StartUntil]))
        .select_from(begun)?
        .on_conflict(replaced)
        .returning_col(Positions::Starts)
        .to_owned())
}

/// Until when `start`'s own holds from now on, where it is still the one there: one
/// row changed, none where it is not.
pub fn renew_start<D: Dialect>(start: &Start<'_>, started: Started) -> UpdateStatement {
    Query::update()
        .table(Positions::Table)
        .value(Positions::StartUntil, holds_until::<D>(start))
        .cond_where(position_of(start.key))
        .cond_where(Expr::col(Positions::Next).eq(sequence_column(start.position)))
        .cond_where(Expr::col(Positions::Starts).eq(started.0))
        .cond_where(Expr::col(Positions::StartUntil).is_not_null())
        .to_owned()
}

/// Row `(left)`: how many nanoseconds the start at `start`'s place holds yet, less than
/// none once it is over; no row where there is none.
pub fn start_left<D: Dialect>(start: &Start<'_>) -> SelectStatement {
    Query::select()
        .expr(Expr::col(Positions::StartUntil).sub(D::clock(start.now)))
        .from(Positions::Table)
        .cond_where(position_of(start.key))
        .cond_where(Expr::col(Positions::StartUntil).is_not_null())
        .to_owned()
}

/// The time until when `start` holds, as its column has it.
fn holds_until<D: Dialect>(start: &Start<'_>) -> SimpleExpr {
    D::clock(start.now).add(start.holds_nanos())
}

/// `count` as a statement's `LIMIT`, saturating at SQL's 64-bit signed
/// integer.
fn limit(count: usize) -> u64 {
    i64::try_from(count).unwrap_or(i64::MAX).unsigned_abs()
}

/// Rows `(domain, edition, root, sequence, page, wire)`: every stored
/// page, by stream (the key's order: main's edition `''` first) and
/// sequence. The export's.
pub fn export_pages() -> SelectStatement {
    Query::select()
        .columns(Events::KEY)
        .columns([Events::Sequence, Events::Page, Events::Wire])
        .from(Events::Table)
        .order_by_columns(ascending(Events::KEY))
        .order_by(Events::Sequence, Order::Asc)
        .to_owned()
}

/// Rows `(domain, edition, root, snapshot, wire)`: every stored snapshot, by
/// stream.
pub fn export_snapshots() -> SelectStatement {
    Query::select()
        .columns(Snapshots::KEY)
        .columns([Snapshots::Snapshot, Snapshots::Wire])
        .from(Snapshots::Table)
        .order_by_columns(ascending(Snapshots::KEY))
        .to_owned()
}

/// Rows `(domain, edition, root, handler, next)`: every position above 0, by
/// stream and handler.
pub fn export_positions() -> SelectStatement {
    Query::select()
        .columns(Positions::KEY)
        .column(Positions::Handler)
        .column(Positions::Next)
        .from(Positions::Table)
        .cond_where(Expr::col(Positions::Next).gt(literal(0)))
        .order_by_columns(ascending(Positions::KEY))
        .order_by(Positions::Handler, Order::Asc)
        .to_owned()
}

/// A dead letter's columns, its stream's first.
const LETTER: [DeadLetters; 13] = [
    DeadLetters::Domain,
    DeadLetters::Edition,
    DeadLetters::Root,
    DeadLetters::Id,
    DeadLetters::Handler,
    DeadLetters::HandlerKind,
    DeadLetters::Event,
    DeadLetters::LatestAt,
    DeadLetters::LatestWhyKind,
    DeadLetters::LatestWhy,
    DeadLetters::Counts,
    DeadLetters::PassingAt,
    DeadLetters::Behind,
];

/// Rows of [`LETTER`]: every dead letter, by stream, handler and id.
pub fn export_dead_letters() -> SelectStatement {
    Query::select()
        .columns(LETTER)
        .from(DeadLetters::Table)
        .order_by_columns(ascending(DeadLetters::KEY))
        .order_by(DeadLetters::Handler, Order::Asc)
        .order_by(DeadLetters::Id, Order::Asc)
        .to_owned()
}

/// Rows of [`LETTER`]: the dead letters of `handler` on `stream`, each of any
/// where it is none, after `after`, at most `count`, by id: those `given` again, those
/// that are not, or, where it is none, both. Those given again are few among many: their order
/// is no column, so that a database reads them by their own index and sorts.
pub fn letters(
    given: Option<bool>,
    (handler, stream): (Option<&str>, Option<StreamRef<'_>>),
    (after, count): (Option<LetterId>, usize),
) -> SelectStatement {
    let mut of = Cond::all();
    let mut id = SimpleExpr::from(Expr::col(DeadLetters::Id));
    if let Some(given) = given {
        of = of.add(rests(!given));
    }
    if given == Some(true) {
        id = id.add(0);
    }
    if let Some(handler) = handler {
        of = of.add(Expr::col(DeadLetters::Handler).eq(handler));
    }
    if let Some(stream) = stream {
        of = of.add(letters_on(stream));
    }
    if let Some(after) = after {
        of = of.add(Expr::col(DeadLetters::Id).gt(stored_id(after)));
    }
    Query::select()
        .columns(LETTER)
        .from(DeadLetters::Table)
        .cond_where(of)
        .order_by_expr(id, Order::Asc)
        .limit(limit(count))
        .to_owned()
}

/// `id` as its column holds it.
fn stored_id(id: LetterId) -> i64 {
    i64::try_from(id.0).unwrap_or(i64::MAX)
}

/// One row if the store holds anything an import refuses to land over: an
/// event, a snapshot, a position above 0, a pending
/// dead letter, a feed, a seen fact or any runtime state.
pub fn holds_any_row() -> SelectStatement {
    let one = || Query::select().expr(literal(1)).to_owned();
    let positions = one()
        .from(Positions::Table)
        .cond_where(Expr::col(Positions::Next).gt(literal(0)))
        .to_owned();
    Query::select()
        .expr(literal(1))
        .cond_where(
            Cond::any()
                .add(Expr::exists(one().from(Events::Table).to_owned()))
                .add(Expr::exists(one().from(Snapshots::Table).to_owned()))
                .add(Expr::exists(positions))
                .add(Expr::exists(one().from(DeadLetters::Table).to_owned()))
                .add(Expr::exists(one().from(Feeds::Table).to_owned()))
                .add(Expr::exists(one().from(SeenFacts::Table).to_owned()))
                .add(Expr::exists(one().from(RuntimeState::Table).to_owned())),
        )
        .to_owned()
}

/// Mark the import's transaction as a bulk load: the trigger that keeps a stream dense
/// lets its rows through, their shape checked before any is inserted.
pub fn bulk_load_begin() -> Built {
    Ok(Query::insert()
        .into_table(BulkLoad::Table)
        .columns([BulkLoad::Id])
        .values([literal(1)])?
        .to_owned())
}

/// The import's mark, removed before it commits.
pub fn bulk_load_end() -> DeleteStatement {
    Query::delete().from_table(BulkLoad::Table).to_owned()
}

/// An imported position, into a store with none.
pub fn import_position(stream: StreamRef<'_>, handler: &str, next: u64) -> Built {
    let (aggregate, edition, root) = stream_key(stream);
    Ok(Query::insert()
        .into_table(Positions::Table)
        .columns(POSITION)
        .values([
            aggregate.into(),
            edition.into(),
            root.into(),
            handler.into(),
            sequence_column(next).into(),
        ])?
        .to_owned())
}

/// Whether a `dead_letters` row is on `stream`.
fn letters_on(stream: StreamRef<'_>) -> Condition {
    keyed::<DeadLetters>(stream_key(stream))
}

/// Whether a `dead_letters` row rests, or, where it is not to, its event is given again.
fn rests(rests: bool) -> SimpleExpr {
    let since = Expr::col(DeadLetters::PassingAt);
    match rests {
        true => since.is_null(),
        false => since.is_not_null(),
    }
}

/// `failure`'s when, why's kind and why, as their columns hold them.
fn failure_columns(LetterFailure { at, reasons }: &LetterFailure) -> [SimpleExpr; 3] {
    [
        prost_types::Timestamp::of(*at).encode_to_vec().into(),
        rows::REASONS.into(),
        reasons.encode_to_vec().into(),
    ]
}

/// A dead letter of `failed` of `owner`'s, where none is there: one that `was` in another
/// store, under its id and given again since as it was, or a new one, which rests. The
/// table's columns of a first failure and of a count of them take the one failure, unread.
pub fn put_letter<D: Dialect>(
    owner: &str,
    failed: &FailedEvent<'_>,
    was: Option<&Letter>,
) -> Built {
    let again = was.and_then(|was| was.again).map(rows::nanos);
    let (aggregate, edition, root) = stream_key(failed.stream);
    let mut values: Vec<SimpleExpr> = vec![
        aggregate.into(),
        edition.into(),
        root.into(),
        was.map_or_else(D::next_id, |was| stored_id(was.id).into()),
        owner.into(),
        i32::from(failed.handler_kind).into(),
        failed.event.encode_to_vec().into(),
    ];
    values.extend(failure_columns(failed.failure));
    values.push(i32::from(failed.counts.is_some()).into());
    values.push(again.into());
    values.push(behind(failed).into());
    values.push(1.into());
    values.extend(failure_columns(failed.failure));
    values.extend(D::PAYLOAD_FORMAT.map(SimpleExpr::from));
    let unread = [
        DeadLetters::Failures,
        DeadLetters::FirstAt,
        DeadLetters::FirstWhyKind,
        DeadLetters::FirstWhy,
    ];
    let format = D::PAYLOAD_FORMAT.map(|_| DeadLetters::PayloadFormat);
    let [domain, edition, root] = DeadLetters::KEY;
    let one = [
        domain,
        edition,
        root,
        DeadLetters::Handler,
        DeadLetters::Behind,
    ];
    Ok(Query::insert()
        .into_table(DeadLetters::Table)
        .columns(LETTER.into_iter().chain(unread).chain(format))
        .values(values)?
        .on_conflict(OnConflict::columns(one).do_nothing().to_owned())
        .to_owned())
}

/// The dead letters of `owner` that a write of `failed` may meet: the one that holds it on
/// the stream, and the one of that event which it is past.
fn letters_met(owner: &str, failed: &FailedEvent<'_>) -> Condition {
    letters_on(failed.stream)
        .add(Expr::col(DeadLetters::Handler).eq(owner))
        .add(Expr::col(DeadLetters::Behind).is_in([rows::HELD, behind(failed)]))
}

/// Delete `owner`'s dead letters on the stream of `failed` whose events were given again:
/// its event has now failed.
pub fn delete_given_again(owner: &str, failed: &FailedEvent<'_>) -> DeleteStatement {
    Query::delete()
        .from_table(DeadLetters::Table)
        .cond_where(letters_met(owner, failed).add(rests(false)))
        .to_owned()
}

/// One row if a dead letter of `failed` rests behind `owner`.
pub fn rests_behind(owner: &str, failed: &FailedEvent<'_>) -> SelectStatement {
    let own = letters_met(owner, failed).add(Expr::col(DeadLetters::Behind).ne(rows::HELD));
    Query::select()
        .column(DeadLetters::Id)
        .from(DeadLetters::Table)
        .cond_where(own)
        .to_owned()
}

/// The event of the dead letter `id`, if it rests, is given again since `at`, and the
/// dead letter counts no more.
pub fn give_again(id: LetterId, at: Timestamp) -> UpdateStatement {
    Query::update()
        .table(DeadLetters::Table)
        .value(DeadLetters::PassingAt, rows::nanos(at))
        .value(DeadLetters::Counts, 0)
        .and_where(Expr::col(DeadLetters::Id).eq(stored_id(id)))
        .and_where(rests(true))
        .to_owned()
}

/// What `dead_letters.behind` holds of `failed`.
fn behind(failed: &FailedEvent<'_>) -> i64 {
    match failed.behind {
        true => sequence_column(failed.position),
        false => rows::HELD,
    }
}

/// The dead letter that holds `owner` at the event of `failed`, which it now goes on
/// from, holds it there no more and counts no more: one about another event is left.
pub fn leave_behind(owner: &str, failed: &FailedEvent<'_>) -> UpdateStatement {
    let held = letters_on(failed.stream)
        .add(Expr::col(DeadLetters::Handler).eq(owner))
        .add(Expr::col(DeadLetters::Behind).eq(rows::HELD))
        .add(Expr::col(DeadLetters::Event).eq(failed.event.encode_to_vec()));
    Query::update()
        .table(DeadLetters::Table)
        .value(DeadLetters::Behind, behind(failed))
        .value(DeadLetters::Counts, 0)
        .cond_where(held)
        .to_owned()
}

/// Delete the dead letter `id`.
///
/// Rows `(handler, event)`: whose it was, and on what.
pub fn delete_letter(id: LetterId) -> DeleteStatement {
    Query::delete()
        .from_table(DeadLetters::Table)
        .cond_where(Cond::all().add(Expr::col(DeadLetters::Id).eq(stored_id(id))))
        .returning(Query::returning().columns([DeadLetters::Handler, DeadLetters::Event]))
        .to_owned()
}

/// Whether a `dead_letters` row is a dead letter of `handler`'s that counts, the
/// condition their index is made on.
fn counting(handler: &str) -> Condition {
    Cond::all()
        .add(Expr::col(DeadLetters::Handler).eq(handler))
        .add(Expr::col(DeadLetters::Counts).eq(literal(1)))
}

/// One row if at least `limit` dead letters of `handler`'s count, reading no more
/// than that many.
pub fn stopped_at_least(handler: &str, limit: NonZeroU32) -> SelectStatement {
    Query::select()
        .expr(literal(1))
        .from(DeadLetters::Table)
        .cond_where(counting(handler))
        .limit(1)
        .offset(u64::from(limit.get()) - 1)
        .to_owned()
}

/// Every dead letter of `handler`'s counts no more.
pub fn count_none(handler: &str) -> UpdateStatement {
    Query::update()
        .table(DeadLetters::Table)
        .value(DeadLetters::Counts, 0)
        .cond_where(counting(handler))
        .to_owned()
}

/// Delete every dead letter on `stream`.
#[cfg(feature = "delete")]
pub fn delete_letters_on(stream: StreamRef<'_>) -> DeleteStatement {
    Query::delete()
        .from_table(DeadLetters::Table)
        .cond_where(letters_on(stream))
        .to_owned()
}

/// Whether a row of `T` is one of `entries`.
fn entries_of<T: EntryTable>(
    Entries {
        stream,
        hearer,
        events,
    }: &Entries<'_>,
) -> Condition {
    keyed::<T>(stream_key(*stream))
        .add(Expr::col(T::HEARER).eq(*hearer))
        .add(Expr::col(T::SEQUENCE).gte(sequence_column(events.start)))
        .add(Expr::col(T::SEQUENCE).lt(sequence_column(events.end)))
}

/// Every one of `selects`, in one statement; none, of none.
fn all_of(selects: impl IntoIterator<Item = SelectStatement>) -> Option<SelectStatement> {
    selects.into_iter().reduce(|mut all, one| {
        all.union(UnionType::All, one);
        all
    })
}

/// An entry for each event held that `made` names, with when that was recorded, unless it
/// is there already; none, for none.
pub fn add_entries(made: &[Entries<'_>]) -> Option<Built> {
    let of_events = all_of(made.iter().map(
        |Entries {
             stream,
             hearer,
             events,
         }| {
            Query::select()
                .expr(Expr::val(*hearer))
                .columns(Events::KEY)
                .columns([Events::Sequence, Events::RecordedAt])
                .from(Events::Table)
                .cond_where(keyed::<Events>(stream_key(*stream)))
                .and_where(Expr::col(Events::Sequence).gte(sequence_column(events.start)))
                .and_where(Expr::col(Events::Sequence).lt(sequence_column(events.end)))
                .to_owned()
        },
    ))?;
    let entry = [
        Outbox::Hearer,
        Outbox::Domain,
        Outbox::Edition,
        Outbox::Root,
        Outbox::Sequence,
    ];
    let mut insert = Query::insert();
    let columns = entry.into_iter().chain([Outbox::RecordedAt]);
    insert.into_table(Outbox::Table).columns(columns);
    if let Err(unbuildable) = insert.select_from(of_events) {
        return Some(Err(unbuildable));
    }
    insert.on_conflict(OnConflict::columns(entry).do_nothing().to_owned());
    Some(Ok(insert))
}

/// Delete `entries`, those that are in `T`.
pub fn remove_entries<T: EntryTable>(entries: &Entries<'_>) -> DeleteStatement {
    Query::delete()
        .from_table(T::TABLE)
        .cond_where(entries_of::<T>(entries))
        .to_owned()
}

/// Delete the entries of `events` of `stream`, whoever they are for.
#[cfg(feature = "delete")]
pub fn remove_everybodys(stream: StreamRef<'_>, events: &Range<u64>) -> DeleteStatement {
    Query::delete()
        .from_table(Outbox::Table)
        .cond_where(keyed::<Outbox>(stream_key(stream)))
        .and_where(Expr::col(Outbox::Sequence).gte(sequence_column(events.start)))
        .and_where(Expr::col(Outbox::Sequence).lt(sequence_column(events.end)))
        .to_owned()
}

/// Rows `(hearer, sequence)`: the lowest `count` in `T` that wait for `hearer` on
/// `stream` from `from` on, in order.
pub fn waiting<T: EntryTable>(
    stream: StreamRef<'_>,
    hearer: &str,
    from: u64,
    count: usize,
) -> SelectStatement {
    let events = from..u64::MAX;
    Query::select()
        .columns([T::HEARER, T::SEQUENCE])
        .from(T::TABLE)
        .cond_where(entries_of::<T>(&Entries {
            stream,
            hearer,
            events,
        }))
        .order_by(T::SEQUENCE, Order::Asc)
        .limit(limit(count))
        .to_owned()
}

/// Rows `(hearer, sequence)`: [`waiting`]'s of the outbox, the lowest [`WAITING_PAGE`] for
/// each of `hearers`; none, for none.
pub fn waiting_for_each(stream: StreamRef<'_>, hearers: &[&str]) -> Option<SelectStatement> {
    all_of(hearers.iter().map(|hearer| {
        let of_it = waiting::<Outbox>(stream, hearer, 0, WAITING_PAGE);
        Query::select()
            .columns([Outbox::Hearer, Outbox::Sequence])
            .from_subquery(of_it, Alias::new("lowest"))
            .to_owned()
    }))
}

/// Rows `(domain, edition, root, next)`: the streams on which something in `T` waits for
/// `hearer`, each with the sequence after its last, after `after`, at most `count`, in the
/// key's order.
pub fn open_streams<T: EntryTable>(
    hearer: &str,
    after: Option<StreamRef<'_>>,
    count: usize,
) -> SelectStatement {
    let mut of = Cond::all().add(Expr::col(T::HEARER).eq(hearer));
    if let Some(after) = after {
        let (aggregate, edition, root) = stream_key(after);
        let after: [SimpleExpr; 3] = [aggregate.into(), edition.into(), root.into()];
        let key = Expr::tuple(T::KEY.map(Expr::col));
        of = of.add(key.gt(Expr::tuple(after)));
    }
    Query::select()
        .columns(T::KEY)
        .expr(Func::max(Expr::col(T::SEQUENCE)).add(1))
        .from(T::TABLE)
        .cond_where(of)
        .group_by_columns(T::KEY)
        .order_by_columns(ascending(T::KEY))
        .limit(limit(count))
        .to_owned()
}

/// Rows `(hearer, entries, oldest, dead letters, when the oldest dead letter failed)`: what
/// each of `hearers` has yet to do, in one statement, so as of one moment. One row of its
/// entries in `T`, one of the dead letters that rest and one of its events that are given
/// again, what the others say being NULL; none of nothing.
pub fn backlog<T: EntryTable>(hearers: &[&str]) -> SelectStatement {
    let hearers = || hearers.iter().copied();
    let null = || SimpleExpr::Keyword(Keyword::Null);
    let [counted, dead_letters, first] = ["counted", "dead_letters_kept", "first"].map(Alias::new);
    let letters = Query::select()
        .column(DeadLetters::Handler)
        .expr_as(
            Func::count(Expr::col(DeadLetters::Id)),
            dead_letters.clone(),
        )
        .expr_as(Func::min(Expr::col(DeadLetters::Id)), first.clone())
        .from(DeadLetters::Table)
        .and_where(Expr::col(DeadLetters::Handler).is_in(hearers()))
        .and_where(rests(true))
        .group_by_col(DeadLetters::Handler)
        .to_owned();
    let given_again = Query::select()
        .column(DeadLetters::Handler)
        .expr(Func::count(Expr::col(DeadLetters::Id)))
        .expr(Func::min(Expr::col(DeadLetters::PassingAt)))
        .exprs([null(), null()])
        .from(DeadLetters::Table)
        .and_where(Expr::col(DeadLetters::Handler).is_in(hearers()))
        .and_where(rests(false))
        .group_by_col(DeadLetters::Handler)
        .to_owned();
    let oldest = Expr::col((DeadLetters::Table, DeadLetters::Id));
    let letters = Query::select()
        .column((counted.clone(), DeadLetters::Handler))
        .exprs([null(), null()])
        .column((counted.clone(), dead_letters))
        .column((DeadLetters::Table, DeadLetters::LatestAt))
        .from_subquery(letters, counted.clone())
        .inner_join(DeadLetters::Table, oldest.equals((counted, first)))
        .to_owned();
    Query::select()
        .column(T::HEARER)
        .expr(Func::count(Expr::col(T::SEQUENCE)))
        .expr(Func::min(Expr::col(T::RECORDED_AT)))
        .exprs([null(), null()])
        .from(T::TABLE)
        .and_where(Expr::col(T::HEARER).is_in(hearers()))
        .group_by_col(T::HEARER)
        // Second: Postgres takes a column's type from the first two.
        .union(UnionType::All, letters)
        .union(UnionType::All, given_again)
        .to_owned()
}

/// Rows `(domain, edition, root, hearer, sequence)`: every entry, by stream, hearer and
/// sequence.
pub fn export_outbox() -> SelectStatement {
    Query::select()
        .columns(Outbox::KEY)
        .columns([Outbox::Hearer, Outbox::Sequence])
        .from(Outbox::Table)
        .order_by_columns(ascending(Outbox::KEY))
        .order_by(Outbox::Hearer, Order::Asc)
        .order_by(Outbox::Sequence, Order::Asc)
        .to_owned()
}

/// A suspension's kind, as `runtime_state` keeps it.
const SUSPENSION: &str = "suspension";

/// The columns of a `runtime_state` row, its key whole.
const RUNTIME_STATE: [RuntimeState; 5] = [
    RuntimeState::Kind,
    RuntimeState::Domain,
    RuntimeState::Edition,
    RuntimeState::Root,
    RuntimeState::Component,
];

/// `suspension`'s row: its aggregate, its stream's edition (`''` for main)
/// and root (its bytes), `''` and `x''` for the whole aggregate and for the
/// whole handler, whose aggregate is `''` too, and its component.
fn suspension_row(suspension: &Suspension) -> (String, String, Vec<u8>, String) {
    let (edition, root) = (suspension.stream())
        .map(|stream| {
            let edition = stream.edition.unwrap_or_default().to_string();
            (edition, stream.root.as_bytes().to_vec())
        })
        .unwrap_or_default();
    (
        suspension.aggregate.clone(),
        edition,
        root,
        suspension.component.clone(),
    )
}

/// Whether a `runtime_state` row is a suspension.
fn suspensions() -> Condition {
    Cond::all().add(Expr::col(RuntimeState::Kind).eq(SUSPENSION))
}

/// Whether a `runtime_state` row is `suspension`'s.
fn suspension_of(suspension: &Suspension) -> Condition {
    let (aggregate, edition, root, component) = suspension_row(suspension);
    suspensions()
        .add(Expr::col(RuntimeState::Domain).eq(aggregate))
        .add(Expr::col(RuntimeState::Edition).eq(edition))
        .add(Expr::col(RuntimeState::Root).eq(root))
        .add(Expr::col(RuntimeState::Component).eq(component))
}

/// Keep `suspension` in place since `since`, unless it is kept already: the row
/// kept unchanged.
pub fn put_suspension(suspension: &Suspension, since: Timestamp) -> Built {
    let (aggregate, edition, root, component) = suspension_row(suspension);
    Ok(Query::insert()
        .into_table(RuntimeState::Table)
        .columns(RUNTIME_STATE.into_iter().chain([RuntimeState::Since]))
        .values([
            SUSPENSION.into(),
            aggregate.into(),
            edition.into(),
            root.into(),
            component.into(),
            prost_types::Timestamp::of(since).encode_to_vec().into(),
        ])?
        .on_conflict(OnConflict::columns(RUNTIME_STATE).do_nothing().to_owned())
        .to_owned())
}

/// Delete exactly `suspension`'s row: one row changed when it was kept,
/// none when it was not.
pub fn lift_suspension(suspension: &Suspension) -> DeleteStatement {
    Query::delete()
        .from_table(RuntimeState::Table)
        .cond_where(suspension_of(suspension))
        .to_owned()
}

/// Rows `(domain, edition, root, component, since)` of the suspensions under
/// `condition`, in their order.
fn suspension_rows(condition: Condition) -> SelectStatement {
    let columns = [
        RuntimeState::Domain,
        RuntimeState::Edition,
        RuntimeState::Root,
        RuntimeState::Component,
    ];
    Query::select()
        .columns(columns)
        .column(RuntimeState::Since)
        .from(RuntimeState::Table)
        .cond_where(condition)
        .order_by_columns(ascending(columns))
        .to_owned()
}

/// [`suspension_rows`]: `component`'s suspensions.
pub fn suspensions_of(component: &str) -> SelectStatement {
    suspension_rows(suspensions().add(Expr::col(RuntimeState::Component).eq(component)))
}

/// [`suspension_rows`]: every suspension. An export's.
pub fn export_suspensions() -> SelectStatement {
    suspension_rows(suspensions())
}

/// One row if a suspension holds `component` on `stream`: its component's,
/// of the stream itself, of its whole aggregate or of the whole handler, each
/// looked up by its whole key.
pub fn suspended(component: &str, stream: StreamRef<'_>) -> SelectStatement {
    let holding = [
        Suspension::of_stream(stream, component),
        Suspension::of_aggregate(stream.aggregate, component),
        Suspension::of_handler(component),
    ];
    let any = Cond::any();
    let condition = (holding.iter()).fold(any, |any, one| any.add(suspension_of(one)));
    Query::select()
        .expr(literal(1))
        .from(RuntimeState::Table)
        .cond_where(condition)
        .limit(1)
        .to_owned()
}

/// Row `(identity)`: the store's identity.
pub fn store_identity() -> SelectStatement {
    Query::select()
        .column(StoreIdentity::Identity)
        .from(StoreIdentity::Table)
        .to_owned()
}

/// The store's identity set to `identity`, sixteen bytes: a test write's,
/// changed and then put back.
pub fn set_identity(identity: [u8; 16]) -> UpdateStatement {
    Query::update()
        .table(StoreIdentity::Table)
        .value(StoreIdentity::Identity, identity.to_vec())
        .to_owned()
}

/// The store's identity made again (an import's): sixteen random bytes, the
/// database's own ([`Dialect::RANDOM_IDENTITY`]).
pub fn remint_identity<D: Dialect>() -> UpdateStatement {
    Query::update()
        .table(StoreIdentity::Table)
        .value(StoreIdentity::Identity, Expr::cust(D::RANDOM_IDENTITY))
        .to_owned()
}

/// The columns a page's metadata fills: its correlation id and instant.
pub fn meta_columns(page: &EventPage) -> (Option<Vec<u8>>, Option<i64>) {
    let meta = page.meta.as_ref();
    (
        meta.and_then(|m| m.correlation_id.as_ref())
            .map(|id| id.value.to_vec()),
        meta.and_then(|m| m.recorded_at.as_ref())
            .map(|at| instant_column(at.nearest())),
    )
}

/// `pages`, as the rows they are stored as: one statement.
pub fn insert_pages<D: Dialect>(stream: StreamRef<'_>, pages: &[EventPage]) -> Built {
    let (aggregate, edition, root) = stream_key(stream);
    let columns = [
        Events::Domain,
        Events::Edition,
        Events::Root,
        Events::Sequence,
        Events::CommandId,
        Events::Page,
        Events::CorrelationId,
        Events::RecordedAt,
        Events::Wire,
    ];
    let format = D::PAYLOAD_FORMAT.map(|_| Events::PayloadFormat);
    let mut insert = Query::insert()
        .into_table(Events::Table)
        .columns(columns.into_iter().chain(format))
        .to_owned();
    for page in pages {
        let command_id = page
            .meta
            .as_ref()
            .and_then(|m| m.causation.as_ref())
            .and_then(Causation::input_id)
            .map(|id| id.value.to_vec());
        let (correlation_id, recorded_at) = meta_columns(page);
        let values: [SimpleExpr; 9] = [
            aggregate.clone().into(),
            edition.clone().into(),
            root.clone().into(),
            sequence_column(page.plain_sequence()).into(),
            command_id.into(),
            page.encode_to_vec().into(),
            correlation_id.into(),
            recorded_at.into(),
            i64::from(WireVersion::CURRENT.0).into(),
        ];
        let format = D::PAYLOAD_FORMAT.map(SimpleExpr::from);
        insert.values(values.into_iter().chain(format))?;
    }
    Ok(insert)
}

/// Row `(snapshot, wire)`: the snapshot of `stream`.
pub fn snapshot_of(stream: StreamRef<'_>) -> SelectStatement {
    Query::select()
        .columns([Snapshots::Snapshot, Snapshots::Wire])
        .from(Snapshots::Table)
        .cond_where(keyed::<Snapshots>(stream_key(stream)))
        .to_owned()
}

#[cfg(feature = "delete")]
/// Delete the stream's own events `from <= sequence < to`, and with them
/// the command ids recorded in their rows.
pub fn delete_events_between(stream: StreamRef<'_>, from: u64, to: u64) -> DeleteStatement {
    Query::delete()
        .from_table(Events::Table)
        .cond_where(keyed::<Events>(stream_key(stream)))
        .and_where(Expr::col(Events::Sequence).gte(sequence_column(from)))
        .and_where(Expr::col(Events::Sequence).lt(sequence_column(to)))
        .to_owned()
}

/// Rows `(sequence, page, wire)` of the stream's own whose page holds the
/// bytes of the tombstone's type URL, the latest first: candidates for its
/// tombstones, which the caller decodes to be sure.
pub fn tombstone_candidates<D: Dialect>(stream: StreamRef<'_>) -> SelectStatement {
    let marker = tombstone::StreamDeleted::type_url().into_bytes();
    Query::select()
        .columns([Events::Sequence, Events::Page, Events::Wire])
        .from(Events::Table)
        .cond_where(keyed::<Events>(stream_key(stream)))
        .cond_where(D::page_holds(marker))
        .order_by(Events::Sequence, Order::Desc)
        .to_owned()
}

#[cfg(feature = "delete")]
/// Delete the snapshot of `stream`.
pub fn delete_snapshot_of(stream: StreamRef<'_>) -> DeleteStatement {
    Query::delete()
        .from_table(Snapshots::Table)
        .cond_where(keyed::<Snapshots>(stream_key(stream)))
        .to_owned()
}

/// Delete every stream's snapshot: each can be made again from its stream's
/// events.
pub fn delete_snapshots() -> DeleteStatement {
    Query::delete().from_table(Snapshots::Table).to_owned()
}

/// Keep `snapshot` as `stream`'s, replacing the one before.
pub fn upsert_snapshot<D: Dialect>(stream: StreamRef<'_>, snapshot: &Snapshot) -> Built {
    let (aggregate, edition, root) = stream_key(stream);
    let values: [SimpleExpr; 5] = [
        aggregate.into(),
        edition.into(),
        root.into(),
        snapshot.encode_to_vec().into(),
        i64::from(WireVersion::CURRENT.0).into(),
    ];
    let format = D::PAYLOAD_FORMAT.map(|_| Snapshots::PayloadFormat);
    let kept = || {
        [Snapshots::Snapshot, Snapshots::Wire]
            .into_iter()
            .chain(format)
    };
    Ok(Query::insert()
        .into_table(Snapshots::Table)
        .columns(Snapshots::KEY.into_iter().chain(kept()))
        .values((values.into_iter()).chain(D::PAYLOAD_FORMAT.map(SimpleExpr::from)))?
        .on_conflict(
            OnConflict::columns(Snapshots::KEY)
                .update_columns(kept())
                .to_owned(),
        )
        .to_owned())
}

#[cfg(test)]
#[path = "statements.test.rs"]
mod tests;

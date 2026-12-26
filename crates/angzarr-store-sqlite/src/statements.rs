//! Every statement the store runs, built with sea-query from the schema's
//! identifiers (`schema`), a pragma SQLite reads as a table among them
//! (`data_version`, `integrity_check`), but for these, run as written
//! where they are used: the pragmas `journal_mode`, `secure_delete` and
//! `busy_timeout` (settings), `wal_checkpoint` (an action) and
//! `schema_version` (read for the file's header alone, see
//! `connect::opened`), the transaction's `BEGIN` verb, the backup's
//! `VACUUM INTO` and the migrations' DDL, whose text sqlx's ledger
//! checksums. The reads of one stream share one condition, its key
//! ([`keyed`]).

use std::num::NonZeroU32;

use angzarr_ports::angzarr_proto::v1::event_meta::Causation;
use angzarr_ports::angzarr_proto::v1::{Cover, EventPage, Snapshot};
use angzarr_ports::tombstone;
use angzarr_ports::{
    FailedEvent, LetterFailure, LetterId, Mark, PositionKey, StoreError, StoredInstant as _,
    StreamRef, Suspension, Timestamp, Uuid, Why, WireTime as _, WireVersion,
};
use prost::{Message, Name};
use sea_query::{
    Alias, Asterisk, CaseStatement, Cond, Condition, DeleteStatement, Expr, ExprTrait, Func, Iden,
    InsertStatement, IntoTableRef, OnConflict, Order, Query, SelectStatement, SimpleExpr,
    SqliteQueryBuilder, TableRef, UnionType, UpdateStatement, Value,
};
use sea_query_sqlx::{SqlxBinder, SqlxValues};
use sqlx::{AssertSqlSafe, SqlSafeStr, SqlStr};

use crate::error::unavailable;
use crate::rows;
use crate::schema::{
    Backfills, BulkLoad, DeadLetters, Events, KeepsSnapshots, Keyed, Positions, PragmaDataVersion,
    PragmaIntegrityCheck, ReactorStates, RuntimeState, Snapshots, SqliteMaster, SqlxMigrations,
    StoreIdentity, WireStamp, RULES, TABLES,
};
use crate::Dialect;

/// `statement` as SQLite's text and the values it binds, in order.
///
/// The text is asserted safe to sqlx (`AssertSqlSafe`): sea-query wrote
/// it, and every value is a bound parameter, none spliced into the text.
pub(crate) fn sqlite(statement: &impl SqlxBinder) -> (SqlStr, SqlxValues) {
    let (sql, values) = statement.build_sqlx(SqliteQueryBuilder);
    (AssertSqlSafe(sql).into_sql_str(), values)
}

/// A stream's key as its rows hold it: the aggregate (column `domain`),
/// the edition column (`''` for main) and the root's bytes. Its order is
/// `StreamRef`'s: by aggregate, then main first, then each edition by
/// name, then root.
pub(crate) type StoredKey = (String, String, Vec<u8>);

/// `stream`'s key as its rows hold it.
pub(crate) fn stream_key(stream: StreamRef<'_>) -> StoredKey {
    (
        stream.aggregate.to_string(),
        stream.edition.unwrap_or_default().to_string(),
        stream.root.as_bytes().to_vec(),
    )
}

/// `cover`'s key as its rows hold it.
#[cfg(feature = "purge")]
fn cover_key<D: Dialect>(cover: &Cover) -> StoredKey {
    (cover.aggregate.clone(), D::edition(cover), root(cover))
}

/// Whether a row of `T` is the stream `key`'s, by `T`'s key columns.
fn keyed<T: Keyed>((aggregate, edition, root): StoredKey) -> Condition {
    let [domain_column, edition_column, root_column] = T::KEY;
    Cond::all()
        .add(Expr::col(domain_column).eq(aggregate))
        .add(Expr::col(edition_column).eq(edition))
        .add(Expr::col(root_column).eq(root))
}

/// Which of the rows of a table of snapshots ([`KeepsSnapshots`]): the
/// stream, and the reactor whose it is (`""` where a stream has one row).
pub(crate) type SnapshotKey = (StoredKey, String);

/// `key`'s: a reactor's state's, or a position's.
pub(crate) fn reactor_key(key: PositionKey<'_>) -> SnapshotKey {
    (stream_key(key.stream), key.handler.to_string())
}

/// `stream`'s own snapshot's key.
pub(crate) fn snapshot_key(stream: StreamRef<'_>) -> SnapshotKey {
    (stream_key(stream), String::new())
}

/// Whether a row of `T` is the one at `key`.
fn snapshot_at<T: KeepsSnapshots>((stream, reactor): SnapshotKey) -> Condition {
    let of_stream = keyed::<T>(stream);
    match T::REACTOR {
        Some(column) => of_stream.add(Expr::col(column).eq(reactor)),
        None => of_stream,
    }
}

/// The columns a stored snapshot is read from: `(domain, edition, root,
/// reactor, snapshot)`, by key; `reactor` is `''` where a stream has one row.
fn snapshot_columns<T: KeepsSnapshots>() -> SelectStatement {
    let mut select = Query::select();
    select.columns(T::KEY);
    match T::REACTOR {
        Some(column) => select.column(column),
        None => select.expr(literal("")),
    };
    select
        .column(T::SNAPSHOT)
        .from(T::TABLE)
        .order_by_columns(ascending(T::KEY));
    if let Some(column) = T::REACTOR {
        select.order_by(column, Order::Asc);
    }
    select
}

/// `value` as a literal of the statement's own text, not a bound
/// parameter: its constants are the same on every run.
fn literal(value: impl Into<Value>) -> SimpleExpr {
    SimpleExpr::Constant(value.into())
}

/// `columns`, each to order by, ascending.
fn ascending<T, const N: usize>(columns: [T; N]) -> [(T, Order); N] {
    columns.map(|column| (column, Order::Asc))
}

/// `select` as a scalar subquery, `(SELECT ..)`.
fn scalar(select: SelectStatement) -> SimpleExpr {
    SimpleExpr::SubQuery(None, Box::new(select.into()))
}

/// The root's bytes: the key column every statement matches on.
pub(crate) fn root(cover: &Cover) -> Vec<u8> {
    cover
        .root
        .as_ref()
        .map(|r| r.value.to_vec())
        .unwrap_or_default()
}

/// A sequence as SQL's 64-bit signed integer. Sequences count events in one
/// stream, so they never reach the sign bit.
pub(crate) fn sequence_column(sequence: u64) -> i64 {
    i64::try_from(sequence).unwrap_or(i64::MAX)
}

/// An instant as the `recorded_at` column keeps it: nanoseconds since the
/// epoch, saturating at the column's range.
pub(crate) fn instant_column(at: Timestamp) -> i64 {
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
pub(crate) fn last(stream: StreamRef<'_>) -> SelectStatement {
    timeline(stream, Cond::all())
        .order_by(Events::Sequence, Order::Desc)
        .limit(1)
        .to_owned()
}

/// Rows `(sequence, page, wire)` with `from <= sequence < to`, in order.
pub(crate) fn pages(stream: StreamRef<'_>, from: u64, to: u64) -> SelectStatement {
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
pub(crate) fn pages_and_last(stream: StreamRef<'_>, from: u64) -> SelectStatement {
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
pub(crate) fn of_command(stream: StreamRef<'_>, command_id: Uuid) -> SelectStatement {
    let caused = Cond::all().add(Expr::col(Events::CommandId).eq(command_id.as_bytes().to_vec()));
    timeline(stream, caused)
        .order_by(Events::Sequence, Order::Asc)
        .to_owned()
}

/// Rows `(sequence, page, wire)` recorded at or before `until`.
pub(crate) fn until(stream: StreamRef<'_>, until: Timestamp) -> SelectStatement {
    let before = Cond::all().add(Expr::col(Events::RecordedAt).lte(instant_column(until)));
    timeline(stream, before)
        .order_by(Events::Sequence, Order::Asc)
        .to_owned()
}

/// Row `(domain, edition, root, next_sequence, before_last)` of the first
/// stream after `after` (from the first when `None`), in the key's order: by
/// aggregate, then main first (`''` sorts first), then edition and root. Where
/// there is an `aggregate`, of that one, as `after` is then. `before_last` counts
/// the row just before its last: none where the last is its first, or a
/// tombstone, whose events went. One seek of the key for the stream and one for
/// each of the two (SQLite's min/max optimization over the key's prefix), so
/// listing every stream with its head, one such row at a time, costs per stream
/// and never per event (decision 14.166).
pub(crate) fn stream_after(aggregate: Option<&str>, after: Option<&StoredKey>) -> SelectStatement {
    let listed = Alias::new("s");
    let at = |column: Events| Expr::col((listed.clone(), column));
    let sequence = || Expr::col((Events::Table, Events::Sequence));
    let of_stream = |answered: SimpleExpr| {
        let mut select = Query::select();
        select.expr(answered).from(Events::Table);
        for column in Events::KEY {
            select.and_where(Expr::col((Events::Table, column)).equals((listed.clone(), column)));
        }
        select
    };
    let last = of_stream(Func::max(sequence()).into());
    let mut before_last = of_stream(Func::count(sequence()).into());
    before_last.and_where(sequence().eq(scalar(last.clone()).sub(1)));
    let mut select = Query::select();
    select
        .expr(at(Events::Domain))
        .expr(at(Events::Edition))
        .expr(at(Events::Root))
        .expr(scalar(last).add(1))
        .expr(scalar(before_last))
        .from_as(Events::Table, listed.clone());
    if let Some(aggregate) = aggregate {
        select.and_where(at(Events::Domain).eq(aggregate));
    }
    if let Some((domain, edition, root)) = after {
        let mut key = vec![at(Events::Edition), at(Events::Root)];
        let mut past = vec![Expr::val(edition.clone()), Expr::val(root.clone())];
        // Of one aggregate the domain is the search's already: SQLite would take
        // that and leave the whole key's comparison to each row.
        if aggregate.is_none() {
            key.insert(0, at(Events::Domain));
            past.insert(0, Expr::val(domain.clone()));
        }
        select.and_where(Expr::tuple(key).gt(Expr::tuple(past)));
    }
    select
        .order_by((listed.clone(), Events::Domain), Order::Asc)
        .order_by((listed.clone(), Events::Edition), Order::Asc)
        .order_by((listed, Events::Root), Order::Asc)
        .limit(1)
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

/// Whether a `positions` row is `key`'s: its handler's, on its stream.
fn position_of(key: PositionKey<'_>) -> Condition {
    keyed::<Positions>(stream_key(key.stream)).add(Expr::col(Positions::Handler).eq(key.handler))
}

/// Row `(next)`: a handler's position on a stream.
pub(crate) fn position(key: PositionKey<'_>) -> SelectStatement {
    Query::select()
        .column(Positions::Next)
        .from(Positions::Table)
        .cond_where(position_of(key))
        .to_owned()
}

/// Rows `(domain, edition, root, next)` of `handler`'s positions above 0,
/// in stream order.
pub(crate) fn handler_positions(handler: &str) -> SelectStatement {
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
/// it).
pub(crate) fn put_position(owner: &str, mark: &Mark<'_>) -> Result<InsertStatement, StoreError> {
    let (aggregate, edition, root) = stream_key(mark.stream);
    let key = PositionKey {
        handler: owner,
        stream: mark.stream,
    };
    let standing = Func::coalesce([scalar(position(key)), literal(0)]);
    let moved = Query::select()
        .exprs([
            Expr::val(aggregate),
            Expr::val(edition),
            Expr::val(root),
            Expr::val(owner),
            Expr::val(sequence_column(mark.next)),
        ])
        .cond_where(Expr::expr(standing).eq(sequence_column(mark.expected)))
        .to_owned();
    Ok(Query::insert()
        .into_table(Positions::Table)
        .columns(POSITION)
        .select_from(moved)
        .map_err(unavailable)?
        .on_conflict(
            OnConflict::columns([
                Positions::Domain,
                Positions::Edition,
                Positions::Root,
                Positions::Handler,
            ])
            .update_column(Positions::Next)
            .to_owned(),
        )
        .to_owned())
}

/// `count` as a statement's `LIMIT`, saturating at SQL's 64-bit signed
/// integer.
fn limit(count: usize) -> u64 {
    i64::try_from(count).unwrap_or(i64::MAX).unsigned_abs()
}

/// Rows `(domain, edition, root, sequence, page, wire)`: every stored
/// page, by stream (the key's order: main's edition `''` first) and
/// sequence. The export's.
pub(crate) fn export_pages() -> SelectStatement {
    Query::select()
        .columns(Events::KEY)
        .columns([Events::Sequence, Events::Page, Events::Wire])
        .from(Events::Table)
        .order_by_columns(ascending(Events::KEY))
        .order_by(Events::Sequence, Order::Asc)
        .to_owned()
}

/// Rows `(domain, edition, root, reactor, snapshot, wire)`: every stored
/// snapshot of `T`.
pub(crate) fn export_snapshots<T: KeepsSnapshots>() -> SelectStatement {
    snapshot_columns::<T>().column(T::WIRE).to_owned()
}

/// Rows `(domain, edition, root, handler, next)`: every position above 0, by
/// stream and handler.
pub(crate) fn export_positions() -> SelectStatement {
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
const LETTER: [DeadLetters; 16] = [
    DeadLetters::Domain,
    DeadLetters::Edition,
    DeadLetters::Root,
    DeadLetters::Id,
    DeadLetters::Handler,
    DeadLetters::HandlerKind,
    DeadLetters::Event,
    DeadLetters::Failures,
    DeadLetters::FirstAt,
    DeadLetters::FirstWhyKind,
    DeadLetters::FirstWhy,
    DeadLetters::LatestAt,
    DeadLetters::LatestWhyKind,
    DeadLetters::LatestWhy,
    DeadLetters::Counts,
    DeadLetters::PassingAt,
];

/// Rows of [`LETTER`]: every dead letter, by stream and handler.
pub(crate) fn export_dead_letters() -> SelectStatement {
    Query::select()
        .columns(LETTER)
        .from(DeadLetters::Table)
        .order_by_columns(ascending(DeadLetters::KEY))
        .order_by(DeadLetters::Handler, Order::Asc)
        .to_owned()
}

/// Rows of [`LETTER`]: the dead letters of `handler` on `stream`, each of any
/// where it is none, after `after`, at most `count`, by id.
pub(crate) fn letters(
    handler: Option<&str>,
    stream: Option<StreamRef<'_>>,
    after: Option<LetterId>,
    count: usize,
) -> SelectStatement {
    let mut of = Cond::all();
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
        .order_by(DeadLetters::Id, Order::Asc)
        .limit(limit(count))
        .to_owned()
}

/// One `(passing_at, id)` row at most: the first of the dead letters whose latest
/// failure can pass, in that order, after `after`.
pub(crate) fn next_passing(after: Option<(Timestamp, LetterId)>) -> SelectStatement {
    let place = || {
        let columns = [DeadLetters::PassingAt, DeadLetters::Id];
        Expr::tuple(columns.map(Expr::col))
    };
    let mut passing = Cond::all().add(Expr::col(DeadLetters::PassingAt).is_not_null());
    if let Some((at, id)) = after {
        let after = [rows::nanos(at), stored_id(id)].map(SimpleExpr::from);
        passing = passing.add(place().gt(Expr::tuple(after)));
    }
    Query::select()
        .columns([DeadLetters::PassingAt, DeadLetters::Id])
        .from(DeadLetters::Table)
        .cond_where(passing)
        .order_by(DeadLetters::PassingAt, Order::Asc)
        .order_by(DeadLetters::Id, Order::Asc)
        .limit(1)
        .to_owned()
}

/// `id` as its column holds it.
fn stored_id(id: LetterId) -> i64 {
    i64::try_from(id.0).unwrap_or(i64::MAX)
}

/// One row if the store holds anything an import refuses to land over: an
/// event, a snapshot, a position above 0, a reactor's state, a pending
/// dead letter or any runtime state.
pub(crate) fn holds_any_row() -> SelectStatement {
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
                .add(Expr::exists(one().from(ReactorStates::Table).to_owned()))
                .add(Expr::exists(one().from(DeadLetters::Table).to_owned()))
                .add(Expr::exists(one().from(RuntimeState::Table).to_owned())),
        )
        .to_owned()
}

/// Mark the import's transaction as a bulk load: migration 0011's trigger
/// lets its rows through, their shape checked before any is inserted.
pub(crate) fn bulk_load_begin() -> Result<InsertStatement, StoreError> {
    Ok(Query::insert()
        .into_table(BulkLoad::Table)
        .columns([BulkLoad::Id])
        .values([literal(1)])
        .map_err(unavailable)?
        .to_owned())
}

/// The import's mark, removed before it commits.
pub(crate) fn bulk_load_end() -> DeleteStatement {
    Query::delete().from_table(BulkLoad::Table).to_owned()
}

/// An imported position, into a store with none.
pub(crate) fn import_position(
    stream: StreamRef<'_>,
    handler: &str,
    next: u64,
) -> Result<InsertStatement, StoreError> {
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
        ])
        .map_err(unavailable)?
        .to_owned())
}

/// Whether a `dead_letters` row is on `stream`.
fn letters_on(stream: StreamRef<'_>) -> Condition {
    keyed::<DeadLetters>(stream_key(stream))
}

/// `failure`'s when, why's kind and why, as their columns hold them.
fn failure_columns(LetterFailure { at, why }: &LetterFailure) -> [SimpleExpr; 3] {
    let packed = match why {
        Why::Reason(reason) => reason.encode_to_vec(),
        Why::Transport(why) => why.encode_to_vec(),
    };
    [
        prost_types::Timestamp::of(*at).encode_to_vec().into(),
        why.kind().into(),
        packed.into(),
    ]
}

/// Keep `owner`'s dead letter of `failed`, under `id` when given, else the
/// next. Kept already, the dead letter counts these tries, says why the latest
/// failed and whether that can pass, counts from now on if this failure does,
/// and is otherwise as it was.
pub(crate) fn put_letter(
    owner: &str,
    failed: &FailedEvent<'_>,
    id: Option<LetterId>,
) -> Result<InsertStatement, StoreError> {
    let (aggregate, edition, root) = stream_key(failed.stream);
    let mut values: Vec<SimpleExpr> = vec![
        aggregate.into(),
        edition.into(),
        root.into(),
        id.map(stored_id).into(),
        owner.into(),
        i32::from(failed.handler_kind).into(),
        failed.event.encode_to_vec().into(),
        i64::from(failed.tries.get()).into(),
    ];
    values.extend(failure_columns(failed.first));
    values.extend(failure_columns(failed.latest));
    values.push(i32::from(failed.counts.is_some()).into());
    let passing = (failed.passes).then(|| rows::nanos(failed.latest.at));
    values.push(passing.into());
    let [domain, edition, root] = DeadLetters::KEY;
    let mut again = OnConflict::columns([domain, edition, root, DeadLetters::Handler]);
    let counted = Expr::col((DeadLetters::Table, DeadLetters::Failures));
    again.update_columns([
        DeadLetters::LatestAt,
        DeadLetters::LatestWhyKind,
        DeadLetters::LatestWhy,
        DeadLetters::PassingAt,
    ]);
    if failed.counts.is_some() {
        again.update_column(DeadLetters::Counts);
    }
    again.value(
        DeadLetters::Failures,
        counted.add(i64::from(failed.tries.get())),
    );
    Ok(Query::insert()
        .into_table(DeadLetters::Table)
        .columns(LETTER)
        .values(values)
        .map_err(unavailable)?
        .on_conflict(again)
        .to_owned())
}

/// Whether a `dead_letters` row is a dead letter of `handler`'s that counts, the
/// condition migration 0024's index is made on.
fn counting(handler: &str) -> Condition {
    Cond::all()
        .add(Expr::col(DeadLetters::Handler).eq(handler))
        .add(Expr::col(DeadLetters::Counts).eq(literal(1)))
}

/// One row if at least `limit` dead letters of `handler`'s count, reading no more
/// than that many.
pub(crate) fn stopped_at_least(handler: &str, limit: NonZeroU32) -> SelectStatement {
    Query::select()
        .expr(literal(1))
        .from(DeadLetters::Table)
        .cond_where(counting(handler))
        .limit(1)
        .offset(u64::from(limit.get()) - 1)
        .to_owned()
}

/// Every dead letter of `handler`'s counts no more.
pub(crate) fn count_none(handler: &str) -> UpdateStatement {
    Query::update()
        .table(DeadLetters::Table)
        .value(DeadLetters::Counts, 0)
        .cond_where(counting(handler))
        .to_owned()
}

/// Delete every dead letter on `stream`.
#[cfg(feature = "purge")]
pub(crate) fn delete_letters_on(stream: StreamRef<'_>) -> DeleteStatement {
    Query::delete()
        .from_table(DeadLetters::Table)
        .cond_where(letters_on(stream))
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
pub(crate) fn put_suspension(
    suspension: &Suspension,
    since: Timestamp,
) -> Result<InsertStatement, StoreError> {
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
        ])
        .map_err(unavailable)?
        .on_conflict(OnConflict::columns(RUNTIME_STATE).do_nothing().to_owned())
        .to_owned())
}

/// Delete exactly `suspension`'s row: one row changed when it was kept,
/// none when it was not.
pub(crate) fn lift_suspension(suspension: &Suspension) -> DeleteStatement {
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
pub(crate) fn suspensions_of(component: &str) -> SelectStatement {
    suspension_rows(suspensions().add(Expr::col(RuntimeState::Component).eq(component)))
}

/// [`suspension_rows`]: every suspension. An export's.
pub(crate) fn export_suspensions() -> SelectStatement {
    suspension_rows(suspensions())
}

/// One row if a suspension holds `component` on `stream`: its component's,
/// of the stream itself, of its whole aggregate or of the whole handler, each
/// looked up by its whole key.
pub(crate) fn suspended(component: &str, stream: StreamRef<'_>) -> SelectStatement {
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

/// Row `(identity)`: the store's identity (migration 0017).
pub(crate) fn store_identity() -> SelectStatement {
    Query::select()
        .column(StoreIdentity::Identity)
        .from(StoreIdentity::Table)
        .to_owned()
}

/// The store's identity set to `identity`, sixteen bytes: a test write's,
/// changed and then put back.
pub(crate) fn set_identity(identity: [u8; 16]) -> UpdateStatement {
    Query::update()
        .table(StoreIdentity::Table)
        .value(StoreIdentity::Identity, identity.to_vec())
        .to_owned()
}

/// The store's identity made again (an import's): sixteen random bytes,
/// SQLite's own.
pub(crate) fn remint_identity() -> UpdateStatement {
    Query::update()
        .table(StoreIdentity::Table)
        .value(StoreIdentity::Identity, Expr::cust("randomblob(16)"))
        .to_owned()
}

/// Row `(data_version, total_changes())`: what a change token is made of.
pub(crate) fn change_token() -> SelectStatement {
    Query::select()
        .column(PragmaDataVersion::DataVersion)
        .expr(Func::cust(Alias::new("total_changes")))
        .from(PragmaDataVersion::Table)
        .to_owned()
}

/// Rows `integrity_check`: each problem SQLite finds checking the whole
/// file, or the one row `ok`.
pub(crate) fn integrity_check() -> SelectStatement {
    Query::select()
        .column(PragmaIntegrityCheck::IntegrityCheck)
        .from(PragmaIntegrityCheck::Table)
        .to_owned()
}

/// Whether a row of `sqlite_master` is the table `name`.
fn table_named(name: SimpleExpr) -> Condition {
    Cond::all()
        .add(Expr::col(SqliteMaster::Type).eq(literal("table")))
        .add(Expr::col(SqliteMaster::Name).eq(name))
}

/// Row `(count(*))`: 1 if the database holds a table `name`, else 0.
pub(crate) fn tables_named(name: &str) -> SelectStatement {
    Query::select()
        .expr(Func::count(Expr::col(Asterisk)))
        .from(SqliteMaster::Table)
        .cond_where(table_named(Expr::val(name)))
        .to_owned()
}

/// Row `(count(*))`: how many rows `table` holds.
pub(crate) fn rows_in(table: impl Iden + 'static) -> SelectStatement {
    Query::select()
        .expr(Func::count(Expr::col(Asterisk)))
        .from(table)
        .to_owned()
}

/// Row `(count(*))`: how many entries the database's schema holds.
pub(crate) fn schema_entries() -> SelectStatement {
    Query::select()
        .expr(Func::count(Expr::col(Asterisk)))
        .from(SqliteMaster::Table)
        .to_owned()
}

/// Rows `(kind, name, text)` of what angzarr's migrations made
/// ([`TABLES`], [`RULES`]), and of nothing that a host keeps beside it: each
/// table (`table`) by each of its columns, and each index (`index`) and trigger
/// (`trigger`) with the text that made it.
pub(crate) fn schema_found() -> SelectStatement {
    let columns = Alias::new("columns");
    let of_table = Func::cust(Alias::new("pragma_table_info"))
        .arg(Expr::col((SqliteMaster::Table, SqliteMaster::Name)));
    let rules = Query::select()
        .columns([SqliteMaster::Type, SqliteMaster::Name, SqliteMaster::Sql])
        .from(SqliteMaster::Table)
        .cond_where(Expr::col(SqliteMaster::Type).is_in(["index", "trigger"]))
        .cond_where(Expr::col(SqliteMaster::Name).is_in(RULES))
        .to_owned();
    let ours = TABLES.map(|(table, _)| table);
    Query::select()
        .column((SqliteMaster::Table, SqliteMaster::Type))
        .column((SqliteMaster::Table, SqliteMaster::Name))
        .column((columns.clone(), Alias::new("name")))
        .from(SqliteMaster::Table)
        .from_function(of_table, columns)
        .cond_where(Expr::col((SqliteMaster::Table, SqliteMaster::Type)).eq(literal("table")))
        .cond_where(Expr::col((SqliteMaster::Table, SqliteMaster::Name)).is_in(ours))
        .union(UnionType::All, rules)
        .to_owned()
}

/// Row `(done)`: whether the backfill `name` has run.
pub(crate) fn backfill_done(name: &str) -> SelectStatement {
    Query::select()
        .column(Backfills::Done)
        .from(Backfills::Table)
        .cond_where(Expr::col(Backfills::Name).eq(name))
        .to_owned()
}

/// Mark the backfill `name` done.
pub(crate) fn backfill_ran(name: &str) -> UpdateStatement {
    Query::update()
        .table(Backfills::Table)
        .value(Backfills::Done, literal(1))
        .cond_where(Expr::col(Backfills::Name).eq(name))
        .to_owned()
}

/// The stamp of a store that holds nothing: the wire package `current`.
pub(crate) fn insert_stamp(current: i64) -> Result<InsertStatement, StoreError> {
    Ok(Query::insert()
        .into_table(WireStamp::Table)
        .columns([WireStamp::Id, WireStamp::Oldest, WireStamp::Newest])
        .values([literal(1), current.into(), current.into()])
        .map_err(unavailable)?
        .to_owned())
}

/// Row `(oldest, newest)`: the store's stamp; its newest NULL where the stamp
/// took it from a damaged row. Its columns are named as [`format()`]'s are.
pub(crate) fn wire_stamp() -> SelectStatement {
    Query::select()
        .column((WireStamp::Table, WireStamp::Oldest))
        .expr(numbered(Expr::col((WireStamp::Table, WireStamp::Newest))))
        .from(WireStamp::Table)
        .to_owned()
}

/// Row `(newest)`: the newest wire package that a row of `table` was written by,
/// NULL where none says so.
pub(crate) fn newest_wire(table: impl Iden + 'static, wire: impl Iden) -> SelectStatement {
    Query::select()
        .expr(Func::max(numbered(Expr::col(wire))))
        .from(table)
        .to_owned()
}

/// `column` where it is an integer, else NULL.
fn numbered(column: SimpleExpr) -> SimpleExpr {
    let kind = Func::cust(Alias::new("typeof")).arg(column.clone());
    CaseStatement::new()
        .case(Expr::expr(kind).eq(literal("integer")), column)
        .into()
}

/// Row `(version, newest)`: the store's highest migration, and the newest wire
/// package its rows were written by; each NULL where there is none, or where
/// the stamp took it from a damaged row. Each column is named with its table:
/// SQLite reads a bare quoted name of no column as a text.
pub(crate) fn format() -> SelectStatement {
    let highest = |column: SimpleExpr, table: TableRef| {
        let select = Query::select()
            .expr(Func::max(column))
            .from(table)
            .to_owned();
        SimpleExpr::SubQuery(None, Box::new(select.into()))
    };
    Query::select()
        .expr(highest(
            Expr::col((SqlxMigrations::Table, SqlxMigrations::Version)),
            SqlxMigrations::Table.into_table_ref(),
        ))
        .expr(highest(
            numbered(Expr::col((WireStamp::Table, WireStamp::Newest))),
            WireStamp::Table.into_table_ref(),
        ))
        .to_owned()
}

/// Rows `(domain, edition, root, sequence, page, wire)` of every page
/// another wire package than `wire` wrote.
pub(crate) fn pages_not_of(wire: i64) -> SelectStatement {
    Query::select()
        .columns(Events::KEY)
        .columns([Events::Sequence, Events::Page, Events::Wire])
        .from(Events::Table)
        .cond_where(Expr::col(Events::Wire).ne(wire))
        .to_owned()
}

/// Rewrite the page at `sequence` of the stream `key` as `page`, written
/// by the wire package `wire`.
pub(crate) fn rewrite_page(
    key: StoredKey,
    sequence: i64,
    page: Vec<u8>,
    wire: i64,
) -> UpdateStatement {
    Query::update()
        .table(Events::Table)
        .value(Events::Page, page)
        .value(Events::Wire, wire)
        .cond_where(keyed::<Events>(key))
        .cond_where(Expr::col(Events::Sequence).eq(sequence))
        .to_owned()
}

/// Rows `(domain, edition, root, reactor, snapshot, wire)` of every
/// snapshot of `T` another wire package than `wire` wrote.
pub(crate) fn snapshots_not_of<T: KeepsSnapshots>(wire: i64) -> SelectStatement {
    export_snapshots::<T>()
        .cond_where(Expr::col(T::WIRE).ne(wire))
        .to_owned()
}

/// Rewrite the snapshot of `T` at `key` as `snapshot`, written by the wire
/// package `wire`.
pub(crate) fn rewrite_snapshot<T: KeepsSnapshots>(
    key: SnapshotKey,
    snapshot: Vec<u8>,
    wire: i64,
) -> UpdateStatement {
    Query::update()
        .table(T::TABLE)
        .value(T::SNAPSHOT, snapshot)
        .value(T::WIRE, wire)
        .cond_where(snapshot_at::<T>(key))
        .to_owned()
}

/// Raise the stamp's oldest to `wire`, and its newest with it where that
/// is below.
pub(crate) fn raise_stamp(wire: i64) -> UpdateStatement {
    Query::update()
        .table(WireStamp::Table)
        .value(WireStamp::Oldest, wire)
        .value(
            WireStamp::Newest,
            Func::greatest([Expr::col(WireStamp::Newest), Expr::val(wire)]),
        )
        .to_owned()
}

/// Row `(name)` once sqlx has made its ledger, `_sqlx_migrations`.
pub(crate) fn ledger_made() -> SelectStatement {
    Query::select()
        .column(SqliteMaster::Name)
        .from(SqliteMaster::Table)
        .cond_where(table_named(literal("_sqlx_migrations")))
        .to_owned()
}

/// Rows `(version, description, installed_on, success, checksum,
/// execution_time)`: sqlx's ledger, in version order. Its columns are named as
/// [`format()`]'s are.
pub(crate) fn ledger() -> SelectStatement {
    let columns = [
        SqlxMigrations::Version,
        SqlxMigrations::Description,
        SqlxMigrations::InstalledOn,
        SqlxMigrations::Success,
        SqlxMigrations::Checksum,
        SqlxMigrations::ExecutionTime,
    ];
    Query::select()
        .columns(columns.map(|column| (SqlxMigrations::Table, column)))
        .from(SqlxMigrations::Table)
        .order_by((SqlxMigrations::Table, SqlxMigrations::Version), Order::Asc)
        .to_owned()
}

/// The columns a page's metadata fills: its correlation id and instant.
pub(crate) fn meta_columns(page: &EventPage) -> (Option<Vec<u8>>, Option<i64>) {
    let meta = page.meta.as_ref();
    (
        meta.and_then(|m| m.correlation_id.as_ref())
            .map(|id| id.value.to_vec()),
        meta.and_then(|m| m.recorded_at.as_ref())
            .map(|at| instant_column(at.nearest())),
    )
}

#[cfg(feature = "purge")]
fn event_of<D: Dialect>(cover: &Cover) -> Condition {
    keyed::<Events>(cover_key::<D>(cover))
}

/// `pages`, as the rows they are stored as: one statement.
pub(crate) fn insert_pages<D: Dialect>(
    cover: &Cover,
    pages: &[EventPage],
) -> Result<InsertStatement, StoreError> {
    let mut insert = Query::insert()
        .into_table(Events::Table)
        .columns([
            Events::Domain,
            Events::Edition,
            Events::Root,
            Events::Sequence,
            Events::CommandId,
            Events::Page,
            Events::CorrelationId,
            Events::RecordedAt,
            Events::Wire,
        ])
        .to_owned();
    for page in pages {
        let command_id = page
            .meta
            .as_ref()
            .and_then(|m| m.causation.as_ref())
            .and_then(Causation::input_id)
            .map(|id| id.value.to_vec());
        let (correlation_id, recorded_at) = meta_columns(page);
        insert
            .values([
                cover.aggregate.clone().into(),
                D::edition(cover).into(),
                root(cover).into(),
                sequence_column(page.plain_sequence()).into(),
                command_id.into(),
                page.encode_to_vec().into(),
                correlation_id.into(),
                recorded_at.into(),
                i64::from(WireVersion::CURRENT.0).into(),
            ])
            .map_err(unavailable)?;
    }
    Ok(insert)
}

/// Row `(snapshot, wire)`: the snapshot of `T` at `key`.
pub(crate) fn snapshot_of<T: KeepsSnapshots>(key: SnapshotKey) -> SelectStatement {
    Query::select()
        .column(T::SNAPSHOT)
        .column(T::WIRE)
        .from(T::TABLE)
        .cond_where(snapshot_at::<T>(key))
        .to_owned()
}

/// Row `(state, wire, version)`: the reactor's state at `key`.
pub(crate) fn reactor_state(key: SnapshotKey) -> SelectStatement {
    snapshot_of::<ReactorStates>(key)
        .column(ReactorStates::Version)
        .to_owned()
}

#[cfg(feature = "purge")]
/// Delete the stream's own events `from <= sequence < to`, and with them
/// the command ids recorded in their rows.
pub(crate) fn delete_events_between<D: Dialect>(
    cover: &Cover,
    from: u64,
    to: u64,
) -> DeleteStatement {
    Query::delete()
        .from_table(Events::Table)
        .cond_where(event_of::<D>(cover))
        .and_where(Expr::col(Events::Sequence).gte(sequence_column(from)))
        .and_where(Expr::col(Events::Sequence).lt(sequence_column(to)))
        .to_owned()
}

/// Rows `(sequence, page, wire)` of the stream's own whose page holds the
/// bytes of the tombstone's type URL, the latest first: candidates for its
/// tombstones, which the caller decodes to be sure.
pub(crate) fn tombstone_candidates(stream: StreamRef<'_>) -> SelectStatement {
    let marker = tombstone::StreamDeleted::type_url().into_bytes();
    Query::select()
        .columns([Events::Sequence, Events::Page, Events::Wire])
        .from(Events::Table)
        .cond_where(keyed::<Events>(stream_key(stream)))
        .cond_where(
            Expr::expr(
                Func::cust(Alias::new("instr"))
                    .arg(Expr::col(Events::Page))
                    .arg(marker),
            )
            .gt(literal(0)),
        )
        .order_by(Events::Sequence, Order::Desc)
        .to_owned()
}

#[cfg(feature = "purge")]
/// Delete every snapshot of `T` on `stream`: its own, or each reactor's.
pub(crate) fn delete_snapshots_of<T: KeepsSnapshots>(stream: StreamRef<'_>) -> DeleteStatement {
    Query::delete()
        .from_table(T::TABLE)
        .cond_where(keyed::<T>(stream_key(stream)))
        .to_owned()
}

/// Delete the state the reactor `key` names keeps on the stream it names.
pub(crate) fn delete_reactor_state(key: PositionKey<'_>) -> DeleteStatement {
    Query::delete()
        .from_table(ReactorStates::Table)
        .cond_where(snapshot_at::<ReactorStates>(reactor_key(key)))
        .to_owned()
}

/// Delete every stream's snapshot, and no reactor's state: a snapshot can
/// be made again from its stream's events.
pub(crate) fn delete_snapshots() -> DeleteStatement {
    Query::delete().from_table(Snapshots::Table).to_owned()
}

/// Keep `snapshot` in `T` at `key`, replacing the one before; where `T`
/// counts a row's writes, at version 1, or one past the one replaced.
pub(crate) fn upsert_snapshot<T: KeepsSnapshots>(
    ((aggregate, edition, root), reactor): SnapshotKey,
    snapshot: &Snapshot,
) -> Result<InsertStatement, StoreError> {
    let mut key: Vec<T> = T::KEY.to_vec();
    let mut values: Vec<SimpleExpr> = vec![aggregate.into(), edition.into(), root.into()];
    if let Some(column) = T::REACTOR {
        key.push(column);
        values.push(reactor.into());
    }
    values.push(snapshot.encode_to_vec().into());
    values.push(i64::from(WireVersion::CURRENT.0).into());
    let mut columns = key.clone();
    columns.extend([T::SNAPSHOT, T::WIRE]);
    let mut replace = OnConflict::columns(key);
    replace.update_columns([T::SNAPSHOT, T::WIRE]);
    if let Some(column) = T::VERSION {
        columns.push(column);
        values.push(literal(1));
        let stored = Expr::col((T::TABLE, column));
        replace.value(column, stored.add(literal(1)));
    }
    Ok(Query::insert()
        .into_table(T::TABLE)
        .columns(columns)
        .values(values)
        .map_err(unavailable)?
        .on_conflict(replace)
        .to_owned())
}

#[cfg(test)]
#[path = "statements.test.rs"]
mod tests;

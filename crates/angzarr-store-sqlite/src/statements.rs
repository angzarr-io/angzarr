//! Every statement the store runs, built with sea-query from the schema's
//! identifiers (`schema`), a pragma SQLite reads as a table among them
//! (`data_version`, `integrity_check`), but for these, run as written
//! where they are used: the pragmas `journal_mode`, `secure_delete` and
//! `busy_timeout` (settings), `wal_checkpoint` (an action) and
//! `schema_version` (read for the file's header alone, see
//! `connect::opened`), the transaction's `BEGIN` verb, the backup's
//! `VACUUM INTO` and the migrations' DDL, whose text sqlx's ledger
//! checksums. The reads of one stream share one condition, [`view`], over
//! one common table expression, [`chain`]: the stream as read in its
//! edition.

use angzarr_ports::angzarr_proto::v1::event_meta::Causation;
use angzarr_ports::angzarr_proto::v1::{
    event_page, meta_event, Cover, EventPage, MetaEvent, Snapshot,
};
#[cfg(feature = "purge")]
use angzarr_ports::tombstone;
use angzarr_ports::{
    DeadLetter, DeadLetterKey, FeedPark, KeptLetter, LetterId, Mark, OutboxEntry, Position,
    PositionKey, Replay, ReplayOutcome, StoreError, StreamRef, Suspension, Uuid, Waiting,
    WireVersion,
};
use prost::Message;
#[cfg(feature = "purge")]
use prost::Name;
use prost_types::Timestamp;
use sea_query::{
    Alias, Asterisk, CommonTableExpression, Cond, Condition, DeleteStatement, Expr, ExprTrait,
    Func, Iden, InsertStatement, OnConflict, Order, Query, SelectStatement, SimpleExpr,
    SqliteQueryBuilder, UnionType, UpdateStatement, Value, WithClause,
};
use sea_query_sqlx::{SqlxBinder, SqlxValues};
use sqlx::{AssertSqlSafe, SqlSafeStr, SqlStr};

use crate::error::unavailable;
use crate::rows;
use crate::schema::{
    Backfills, BulkLoad, Chain, Changes, DeadLetterReplays, DeadLetters, Events, Feed, FeedCursors,
    FeedParkMarks, KeepsSnapshots, Keyed, Outbox, ParkMarks, Positions, PragmaDataVersion,
    PragmaIntegrityCheck, ReactorStates, RuntimeState, Snapshots, SqliteMaster, SqlxMigrations,
    StoreIdentity, WireStamp,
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
/// parameter: its constants (main's `''`, which the partial index
/// `events_of_editions` is defined by; the chain's unbounded `upto`) are
/// the same on every run.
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
pub(crate) fn instant_column(at: &Timestamp) -> i64 {
    let nanos = i128::from(at.seconds) * 1_000_000_000 + i128::from(at.nanos);
    i64::try_from(nanos).unwrap_or(if nanos < 0 { i64::MIN } else { i64::MAX })
}

/// The timeline of `stream` as read in its edition, as the table `chain
/// (edition, upto)`: the edition, read below no bound, then each ancestor
/// back to main, each read below the least fork of the editions after it
/// (decision 14.142). An edition's fork is its first own row; its
/// `parent` names the edition before it (NULL: main). An edition stream
/// with no row of its own goes straight to main, unbounded: it reads as
/// main's. Main ends the chain.
fn chain(stream: StreamRef<'_>) -> WithClause {
    let (aggregate, edition, root) = stream_key(stream);
    let (layer, row) = (Alias::new("c"), Alias::new("f"));
    let of_layer = || {
        Cond::all()
            .add(Expr::col((row.clone(), Events::Domain)).eq(aggregate.clone()))
            .add(Expr::col((row.clone(), Events::Root)).eq(root.clone()))
            .add(Expr::col((row.clone(), Events::Edition)).equals((layer.clone(), Chain::Edition)))
    };
    let parent = Query::select()
        .column((row.clone(), Events::Parent))
        .from_as(Events::Table, row.clone())
        .cond_where(of_layer())
        .order_by((row.clone(), Events::Sequence), Order::Asc)
        .limit(1)
        .to_owned();
    let fork = Query::select()
        .expr(Func::min(Expr::col((row.clone(), Events::Sequence))))
        .from_as(Events::Table, row.clone())
        .cond_where(of_layer())
        .to_owned();
    let upto = || Expr::col((layer.clone(), Chain::Upto));
    let ancestor = Query::select()
        .expr(Func::coalesce([scalar(parent), literal("")]))
        .expr(Func::least([
            upto(),
            Func::coalesce([scalar(fork), upto()]).into(),
        ]))
        .from_as(Chain::Table, layer.clone())
        .cond_where(Expr::col((layer.clone(), Chain::Edition)).ne(literal("")))
        .to_owned();
    let timeline = Query::select()
        .expr(Expr::val(edition))
        .expr(literal(i64::MAX))
        .union(UnionType::All, ancestor)
        .to_owned();
    let table = CommonTableExpression::new()
        .query(timeline)
        .columns([Chain::Edition, Chain::Upto])
        .table_name(Chain::Table)
        .to_owned();
    WithClause::new().recursive(true).cte(table).to_owned()
}

/// The rows of `stream` as read in its edition, over [`chain`]: each
/// layer's rows below its bound. `edition IN (SELECT ..)` is there so
/// SQLite searches the key (domain, edition, root) for the stream's rows,
/// not the domain's every row.
fn view(stream: StreamRef<'_>) -> Condition {
    let (aggregate, _, root) = stream_key(stream);
    let editions = Query::select()
        .column(Chain::Edition)
        .from(Chain::Table)
        .to_owned();
    let bound = Query::select()
        .column(Chain::Upto)
        .from(Chain::Table)
        .cond_where(
            Expr::col((Chain::Table, Chain::Edition)).equals((Events::Table, Events::Edition)),
        )
        .to_owned();
    Cond::all()
        .add(Expr::col(Events::Domain).eq(aggregate))
        .add(Expr::col(Events::Root).eq(root))
        .add(Expr::col(Events::Edition).in_subquery(editions))
        .add(Expr::col(Events::Sequence).lt(scalar(bound)))
}

/// Rows `(sequence, page, wire)` of `stream` as read in its edition that
/// `condition` holds of, over [`chain`]; ordered by the caller.
fn timeline(stream: StreamRef<'_>, condition: Condition) -> SelectStatement {
    Query::select()
        .columns([Events::Sequence, Events::Page, Events::Wire])
        .from(Events::Table)
        .cond_where(view(stream))
        .cond_where(condition)
        .to_owned()
}

/// `select` reading [`chain`] of `stream`.
fn in_edition(stream: StreamRef<'_>, select: &mut SelectStatement) -> SelectStatement {
    select.with_cte(chain(stream)).to_owned()
}

/// Rows `(sequence, page, wire)`: the stream's last page, as read in its edition.
pub(crate) fn last(stream: StreamRef<'_>) -> SelectStatement {
    in_edition(
        stream,
        timeline(stream, Cond::all())
            .order_by(Events::Sequence, Order::Desc)
            .limit(1),
    )
}

/// Rows `(sequence, page, wire)` with `from <= sequence < to`, in order.
pub(crate) fn pages(stream: StreamRef<'_>, from: u64, to: u64) -> SelectStatement {
    let range = Cond::all()
        .add(Expr::col(Events::Sequence).gte(sequence_column(from)))
        .add(Expr::col(Events::Sequence).lt(sequence_column(to)));
    in_edition(
        stream,
        timeline(stream, range).order_by(Events::Sequence, Order::Asc),
    )
}

/// Rows `(sequence, page, wire)` with `from <= sequence`, and the stream's
/// last page whether or not it is in that range (once more if it is: the
/// caller drops the repeat), in one statement: the pages from `from` to
/// the end and the head are one moment, with no transaction round trips.
/// Each member searches the stream's key, as [`pages`] and [`last`] do.
pub(crate) fn pages_and_last(stream: StreamRef<'_>, from: u64) -> SelectStatement {
    let rows = |part: &mut SelectStatement, name: &str| {
        Query::select()
            .columns([Events::Sequence, Events::Page, Events::Wire])
            .from_subquery(part.to_owned(), Alias::new(name))
            .to_owned()
    };
    let after = Cond::all().add(Expr::col(Events::Sequence).gte(sequence_column(from)));
    let mut both = rows(
        timeline(stream, after).order_by(Events::Sequence, Order::Asc),
        "pages",
    );
    let last = rows(
        timeline(stream, Cond::all())
            .order_by(Events::Sequence, Order::Desc)
            .limit(1),
        "head",
    );
    in_edition(stream, both.union(UnionType::All, last))
}

/// Rows `(sequence, page, wire)` the command `command_id` caused: the
/// dedup lookup.
pub(crate) fn of_command(stream: StreamRef<'_>, command_id: Uuid) -> SelectStatement {
    let caused = Cond::all().add(Expr::col(Events::CommandId).eq(command_id.as_bytes().to_vec()));
    in_edition(
        stream,
        timeline(stream, caused).order_by(Events::Sequence, Order::Asc),
    )
}

/// Rows `(sequence, page, wire)` of the correlation `correlation_id`.
pub(crate) fn of_correlation(stream: StreamRef<'_>, correlation_id: Uuid) -> SelectStatement {
    let correlated =
        Cond::all().add(Expr::col(Events::CorrelationId).eq(correlation_id.as_bytes().to_vec()));
    in_edition(
        stream,
        timeline(stream, correlated).order_by(Events::Sequence, Order::Asc),
    )
}

/// Rows `(sequence, page, wire)` recorded at or before `until`.
pub(crate) fn until(stream: StreamRef<'_>, until: &Timestamp) -> SelectStatement {
    let before = Cond::all().add(Expr::col(Events::RecordedAt).lte(instant_column(until)));
    in_edition(
        stream,
        timeline(stream, before).order_by(Events::Sequence, Order::Asc),
    )
}

/// Rows `(sequence, page, wire)`: the stream's own last two rows in its
/// edition, the latest first: what says it has ended.
pub(crate) fn own_last_two(stream: StreamRef<'_>) -> SelectStatement {
    Query::select()
        .columns([Events::Sequence, Events::Page, Events::Wire])
        .from(Events::Table)
        .cond_where(keyed::<Events>(stream_key(stream)))
        .order_by(Events::Sequence, Order::Desc)
        .limit(2)
        .to_owned()
}

/// Row `(MIN(sequence))`: the stream's own first sequence in its edition,
/// NULL while it has no row of its own there.
pub(crate) fn own_first(stream: StreamRef<'_>) -> SelectStatement {
    Query::select()
        .expr(Func::min(Expr::col(Events::Sequence)))
        .from(Events::Table)
        .cond_where(keyed::<Events>(stream_key(stream)))
        .to_owned()
}

/// Whether a row is an edition's, not main's: the condition of the partial
/// index `events_of_editions`, which holds exactly those rows, so it stays
/// in a statement for the planner to use the index.
fn of_editions() -> SimpleExpr {
    Expr::col(Events::Edition).ne(literal(""))
}

/// Rows `(edition, domain, root, fork)` of every edition stream holding a
/// row of its own, `fork` its first, the sequence of its fork: by edition
/// name, then stream, as `ListEditions` gives them.
pub(crate) fn list_editions() -> SelectStatement {
    let stream = [Events::Edition, Events::Domain, Events::Root];
    Query::select()
        .columns(stream)
        .expr(Func::min(Expr::col(Events::Sequence)))
        .from(Events::Table)
        .cond_where(of_editions())
        .group_by_columns(stream)
        .order_by_columns(ascending(stream))
        .to_owned()
}

/// Row `(1)` while some stream holds a row of edition `name`, a fork of
/// it: the edition exists.
pub(crate) fn edition_exists(name: &str) -> SelectStatement {
    Query::select()
        .expr(literal(1))
        .from(Events::Table)
        .cond_where(Expr::col(Events::Edition).eq(name))
        .cond_where(of_editions())
        .limit(1)
        .to_owned()
}

/// Rows `(domain, root)` of every stream forked in edition `name`, by
/// stream: what `EndEdition` ends.
pub(crate) fn edition_streams(name: &str) -> SelectStatement {
    Query::select()
        .distinct()
        .columns([Events::Domain, Events::Root])
        .from(Events::Table)
        .cond_where(Expr::col(Events::Edition).eq(name))
        .cond_where(of_editions())
        .order_by_columns(ascending([Events::Domain, Events::Root]))
        .to_owned()
}

/// Rows `(edition, root)` of `aggregate`'s streams holding a row of their
/// own, main first (`''` sorts first), then by edition, each by root.
pub(crate) fn covers(aggregate: &str) -> SelectStatement {
    Query::select()
        .distinct()
        .columns([Events::Edition, Events::Root])
        .from(Events::Table)
        .cond_where(Expr::col(Events::Domain).eq(aggregate))
        .order_by_columns(ascending([Events::Edition, Events::Root]))
        .to_owned()
}

/// Row `(domain, edition, root, next_sequence)` of the first stream after
/// `after` (from the first when `None`), of `aggregate` when there is one,
/// in the key's order: by aggregate, then main first, then edition and
/// root. One seek of the key for the stream and one for its last sequence
/// (SQLite's min/max optimization over the key's prefix), so listing every
/// stream with its head, one such row at a time, costs per stream and never
/// per event (decision 14.166). A stream's head is its own rows' (an
/// edition stream holds its fork's row and every one after it).
pub(crate) fn stream_after(aggregate: Option<&str>, after: Option<&StoredKey>) -> SelectStatement {
    let listed = Alias::new("s");
    let at = |column: Events| Expr::col((listed.clone(), column));
    let last = Query::select()
        .expr(Func::max(Expr::col((Events::Table, Events::Sequence))))
        .from(Events::Table)
        .cond_where(
            Cond::all()
                .add(
                    Expr::col((Events::Table, Events::Domain))
                        .equals((listed.clone(), Events::Domain)),
                )
                .add(
                    Expr::col((Events::Table, Events::Edition))
                        .equals((listed.clone(), Events::Edition)),
                )
                .add(
                    Expr::col((Events::Table, Events::Root)).equals((listed.clone(), Events::Root)),
                ),
        )
        .to_owned();
    let mut select = Query::select();
    select
        .expr(at(Events::Domain))
        .expr(at(Events::Edition))
        .expr(at(Events::Root))
        .expr(scalar(last).add(1))
        .from_as(Events::Table, listed.clone());
    if let Some(aggregate) = aggregate {
        select.and_where(at(Events::Domain).eq(aggregate));
    }
    if let Some((domain, edition, root)) = after {
        let key = Expr::tuple([at(Events::Domain), at(Events::Edition), at(Events::Root)]);
        let past = Expr::tuple([
            Expr::val(domain.clone()),
            Expr::val(edition.clone()),
            Expr::val(root.clone()),
        ]);
        select.and_where(key.gt(past));
    }
    select
        .order_by((listed.clone(), Events::Domain), Order::Asc)
        .order_by((listed.clone(), Events::Edition), Order::Asc)
        .order_by((listed, Events::Root), Order::Asc)
        .limit(1)
        .to_owned()
}

/// Rows `(domain, root)` with a row of correlation `correlation_id` in any
/// edition, of `aggregate` when there is one: the candidates a correlation
/// read reads each through its timeline ([`of_correlation`]). Any edition,
/// since a stream read in an edition reads its ancestors' rows below its
/// fork (decision 14.142): a correlated row in a parent edition is the
/// edition's too, and the timeline's read drops what is not.
pub(crate) fn correlated_streams(correlation_id: Uuid, aggregate: Option<&str>) -> SelectStatement {
    let aggregate = aggregate.map(str::to_string);
    Query::select()
        .distinct()
        .columns([Events::Domain, Events::Root])
        .from(Events::Table)
        .cond_where(Expr::col(Events::CorrelationId).eq(correlation_id.as_bytes().to_vec()))
        .cond_where(
            Cond::any()
                .add(Expr::val(aggregate.clone()).is_null())
                .add(Expr::col(Events::Domain).eq(aggregate)),
        )
        .order_by_columns(ascending([Events::Domain, Events::Root]))
        .to_owned()
}

/// The columns a position is written in: its stream, its handler, where
/// it stands.
const POSITION: [Positions; 7] = [
    Positions::Domain,
    Positions::Edition,
    Positions::Root,
    Positions::Handler,
    Positions::Next,
    Positions::Waiting,
    Positions::Target,
];

/// A position itself, of [`POSITION`], as it is read.
const STANDS: [Positions; 3] = [Positions::Next, Positions::Waiting, Positions::Target];

/// Whether a `positions` row is `key`'s: its handler's, on its stream.
fn position_of(key: PositionKey<'_>) -> Condition {
    keyed::<Positions>(stream_key(key.stream)).add(Expr::col(Positions::Handler).eq(key.handler))
}

/// Row `(next, waiting, target)`: a handler's position on a stream.
pub(crate) fn position(key: PositionKey<'_>) -> SelectStatement {
    Query::select()
        .columns(STANDS)
        .from(Positions::Table)
        .cond_where(position_of(key))
        .to_owned()
}

/// Whether a position says anything one never written does not: above 0, or
/// waiting.
fn says_anything() -> Condition {
    Cond::any()
        .add(Expr::col(Positions::Next).gt(literal(0)))
        .add(Expr::col(Positions::Waiting).is_not_null())
}

/// Rows `(domain, edition, root, next, waiting, target)`: the streams `handler`
/// waits on, in stream order.
pub(crate) fn waiting(handler: &str) -> SelectStatement {
    Query::select()
        .columns(Positions::KEY)
        .columns(STANDS)
        .from(Positions::Table)
        .cond_where(Expr::col(Positions::Handler).eq(handler))
        .cond_where(Expr::col(Positions::Waiting).is_not_null())
        .order_by_columns(ascending(Positions::KEY))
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

/// `waiting` as its two columns hold it: its code ([`Waiting::code`]) and
/// the target it names ([`Waiting::target`]), NULL for none.
fn waiting_columns(waiting: Option<&Waiting>) -> [Option<String>; 2] {
    // As it is read: a failure with no code is none, and names no target.
    let kept = waiting.map(|waiting| Waiting::of(waiting.code(), waiting.target()));
    let target = kept.as_ref().and_then(Waiting::target);
    [
        kept.as_ref().map(|kept| kept.code().to_string()),
        target.map(str::to_string),
    ]
}

/// Move `owner`'s position on `mark`'s stream to `mark.next`, with what it
/// says of the owner's wait there, only if it
/// stands at `mark.expected` (no row standing at 0): one row changed when
/// it moved, none when the position is elsewhere (another instance moved
/// it).
pub(crate) fn put_position(owner: &str, mark: &Mark<'_>) -> Result<InsertStatement, StoreError> {
    let (aggregate, edition, root) = stream_key(mark.stream);
    let key = PositionKey {
        handler: owner,
        stream: mark.stream,
    };
    let stored = Query::select()
        .column(Positions::Next)
        .from(Positions::Table)
        .cond_where(position_of(key))
        .to_owned();
    let standing = Func::coalesce([scalar(stored), literal(0)]);
    let [waiting, target] = waiting_columns(mark.waiting.as_ref());
    let moved = Query::select()
        .exprs([
            Expr::val(aggregate),
            Expr::val(edition),
            Expr::val(root),
            Expr::val(owner),
            Expr::val(sequence_column(mark.next)),
            Expr::val(waiting),
            Expr::val(target),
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
            .update_columns(STANDS)
            .to_owned(),
        )
        .to_owned())
}

/// `count` as a statement's `LIMIT`, saturating at SQL's 64-bit signed
/// integer.
fn limit(count: usize) -> u64 {
    i64::try_from(count).unwrap_or(i64::MAX).unsigned_abs()
}

/// Keep `entry`, unless its id is pending already, as the `place`th of
/// its write, under `at`: the stream its write appended to and the
/// sequence there, or no stream (an empty domain) at 0.
pub(crate) fn put_outbox(
    entry: &OutboxEntry,
    at: Option<(StreamRef<'_>, u64)>,
    place: usize,
) -> Result<InsertStatement, StoreError> {
    let ((aggregate, edition, root), sequence) = match at {
        Some((stream, sequence)) => (stream_key(stream), sequence),
        None => ((String::new(), String::new(), Vec::new()), 0),
    };
    Ok(Query::insert()
        .into_table(Outbox::Table)
        .columns([
            Outbox::Id,
            Outbox::Origin,
            Outbox::Message,
            Outbox::Edition,
            Outbox::Domain,
            Outbox::StreamEdition,
            Outbox::Root,
            Outbox::Sequence,
            Outbox::Place,
            Outbox::Trigger,
        ])
        .values([
            entry.id.as_bytes().to_vec().into(),
            entry.origin.clone().into(),
            entry.message.encode_to_vec().into(),
            entry.edition.clone().into(),
            aggregate.into(),
            edition.into(),
            root.into(),
            sequence_column(sequence).into(),
            i64::try_from(place).unwrap_or(i64::MAX).into(),
            entry.trigger.encode_to_vec().into(),
        ])
        .map_err(unavailable)?
        .on_conflict(OnConflict::column(Outbox::Id).do_nothing().to_owned())
        .to_owned())
}

/// Rows `(id, origin, message, edition, trigger)`: up to `count` pending entries,
/// each stream's in its order (its sequence, then the place in the
/// write), so a limit takes each stream's oldest first. The order across
/// streams is the index's, which promises nothing.
pub(crate) fn pending(count: usize) -> SelectStatement {
    let order = [
        Outbox::Domain,
        Outbox::StreamEdition,
        Outbox::Root,
        Outbox::Sequence,
        Outbox::Place,
    ];
    Query::select()
        .columns([
            Outbox::Id,
            Outbox::Origin,
            Outbox::Message,
            Outbox::Edition,
            Outbox::Trigger,
        ])
        .from(Outbox::Table)
        .order_by_columns(ascending(order))
        .limit(limit(count))
        .to_owned()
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

/// Rows `(domain, edition, root, handler, next, waiting, target)`: every
/// position above 0 or waiting, by stream and handler.
pub(crate) fn export_positions() -> SelectStatement {
    Query::select()
        .columns(Positions::KEY)
        .column(Positions::Handler)
        .columns(STANDS)
        .from(Positions::Table)
        .cond_where(says_anything())
        .order_by_columns(ascending(Positions::KEY))
        .order_by(Positions::Handler, Order::Asc)
        .to_owned()
}

/// The columns a whole letter is read from: `(domain, edition, root,
/// at_kind, at, component, letter, id)`.
fn letter_columns() -> SelectStatement {
    let place = [DeadLetters::AtKind, DeadLetters::At, DeadLetters::Component];
    Query::select()
        .columns(DeadLetters::KEY)
        .columns(place)
        .column(DeadLetters::Letter)
        .column(DeadLetters::Id)
        .from(DeadLetters::Table)
        .to_owned()
}

/// Rows `(domain, edition, root, at_kind, at, component, letter, id)`:
/// every dead letter, by stream and then key (place, component): an
/// export's.
pub(crate) fn export_dead_letters() -> SelectStatement {
    let place = [DeadLetters::AtKind, DeadLetters::At, DeadLetters::Component];
    letter_columns()
        .order_by_columns(ascending(DeadLetters::KEY))
        .order_by_columns(ascending(place))
        .to_owned()
}

/// The outcomes of a replay that landed (decision 14.165), by name.
fn landed_outcomes() -> Vec<&'static str> {
    (ReplayOutcome::ALL.into_iter())
        .filter(|outcome| outcome.landed())
        .map(ReplayOutcome::name)
        .collect()
}

/// Rows `(domain, edition, root, at_kind, at, component, letter, id)`:
/// every letter no replay of has landed, what the letters are counted
/// from (decision 14.165).
pub(crate) fn unreplayed_letters() -> SelectStatement {
    let landed = Query::select()
        .expr(literal(1))
        .from(DeadLetterReplays::Table)
        .cond_where(
            Cond::all()
                .add(
                    Expr::col((DeadLetterReplays::Table, DeadLetterReplays::Letter))
                        .equals((DeadLetters::Table, DeadLetters::Id)),
                )
                .add(Expr::col(DeadLetterReplays::Outcome).is_in(landed_outcomes())),
        )
        .to_owned();
    letter_columns()
        .cond_where(Expr::exists(landed).not())
        .to_owned()
}

/// Row `(1)` when a replay of the letter of id `id` has landed (decision
/// 14.165), none when none has.
pub(crate) fn landed_replay(id: LetterId) -> SelectStatement {
    Query::select()
        .expr(literal(1))
        .from(DeadLetterReplays::Table)
        .cond_where(
            Cond::all()
                .add(Expr::col(DeadLetterReplays::Letter).eq(stored_id(id)))
                .add(Expr::col(DeadLetterReplays::Outcome).is_in(landed_outcomes())),
        )
        .limit(1)
        .to_owned()
}

/// Rows `(domain, edition, root, at_kind, at, component, letter, id)`:
/// the letters after `after` (from the first with none), at most `count`,
/// in id order: the store-wide listing.
pub(crate) fn kept_letters(after: Option<LetterId>, count: usize) -> SelectStatement {
    let after = after.map_or(0, |id| i64::try_from(id.0).unwrap_or(i64::MAX));
    letter_columns()
        .cond_where(Expr::col(DeadLetters::Id).gt(after))
        .order_by(DeadLetters::Id, Order::Asc)
        .limit(limit(count))
        .to_owned()
}

/// Rows `(domain, edition, root, at_kind, at, component, letter, id)`: the
/// letter of id `id`.
pub(crate) fn kept_letter(id: LetterId) -> SelectStatement {
    letter_columns()
        .cond_where(Expr::col(DeadLetters::Id).eq(stored_id(id)))
        .to_owned()
}

/// `id` as its column holds it.
fn stored_id(id: LetterId) -> i64 {
    i64::try_from(id.0).unwrap_or(i64::MAX)
}

/// Rows `(letter, n, replayed_at, outcome, outcome_at, why_kind, why,
/// warnings, preview, held_by)`: the replays of the letters of `ids`, each
/// letter's oldest first.
pub(crate) fn replays_of(ids: &[LetterId]) -> SelectStatement {
    let ids: Vec<i64> = ids.iter().map(|id| stored_id(*id)).collect();
    replay_rows()
        .and_where(Expr::col(DeadLetterReplays::Letter).is_in(ids))
        .to_owned()
}

/// Rows `(letter, n, replayed_at, outcome, outcome_at, why_kind, why,
/// warnings, preview, held_by)`: every replay, each letter's oldest first.
/// An export's.
pub(crate) fn export_replays() -> SelectStatement {
    replay_rows()
}

fn replay_rows() -> SelectStatement {
    Query::select()
        .columns([
            DeadLetterReplays::Letter,
            DeadLetterReplays::N,
            DeadLetterReplays::ReplayedAt,
            DeadLetterReplays::Outcome,
            DeadLetterReplays::OutcomeAt,
            DeadLetterReplays::WhyKind,
            DeadLetterReplays::Why,
            DeadLetterReplays::Warnings,
            DeadLetterReplays::Preview,
            DeadLetterReplays::HeldBy,
        ])
        .from(DeadLetterReplays::Table)
        .order_by(DeadLetterReplays::Letter, Order::Asc)
        .order_by(DeadLetterReplays::N, Order::Asc)
        .to_owned()
}

/// Record `replay` as the letter of id `id`'s replay at place `n`.
pub(crate) fn put_replay(
    id: LetterId,
    n: u64,
    replay: &Replay,
) -> Result<InsertStatement, StoreError> {
    let (why_kind, why) = rows::stored_why(replay.why.as_ref());
    Ok(Query::insert()
        .into_table(DeadLetterReplays::Table)
        .columns([
            DeadLetterReplays::Letter,
            DeadLetterReplays::N,
            DeadLetterReplays::ReplayedAt,
            DeadLetterReplays::Outcome,
            DeadLetterReplays::OutcomeAt,
            DeadLetterReplays::WhyKind,
            DeadLetterReplays::Why,
            DeadLetterReplays::Warnings,
            DeadLetterReplays::Preview,
            DeadLetterReplays::HeldBy,
        ])
        .values([
            stored_id(id).into(),
            i64::try_from(n).unwrap_or(i64::MAX).into(),
            replay.replayed_at.encode_to_vec().into(),
            replay.outcome.name().into(),
            replay.outcome_at.map(|at| at.encode_to_vec()).into(),
            why_kind.into(),
            why.into(),
            rows::stored_warnings(&replay.warnings).into(),
            replay.preview.as_ref().map(Message::encode_to_vec).into(),
            replay.held_by.map(stored_id).into(),
        ])
        .map_err(unavailable)?
        .to_owned())
}

/// Row `(n, outcome)`: the latest replay of the letter of id `id`, if it
/// has one.
pub(crate) fn latest_replay(id: LetterId) -> SelectStatement {
    Query::select()
        .columns([DeadLetterReplays::N, DeadLetterReplays::Outcome])
        .from(DeadLetterReplays::Table)
        .cond_where(Expr::col(DeadLetterReplays::Letter).eq(stored_id(id)))
        .order_by(DeadLetterReplays::N, Order::Desc)
        .limit(1)
        .to_owned()
}

/// Delete the letter of id `id`'s replay at place `n`.
pub(crate) fn remove_replay(id: LetterId, n: u64) -> DeleteStatement {
    Query::delete()
        .from_table(DeadLetterReplays::Table)
        .cond_where(Expr::col(DeadLetterReplays::Letter).eq(stored_id(id)))
        .cond_where(Expr::col(DeadLetterReplays::N).eq(i64::try_from(n).unwrap_or(i64::MAX)))
        .to_owned()
}

/// Put the letter of id `id`, `owner`'s, in `owner`'s park mark on
/// `stream`.
pub(crate) fn put_park(id: LetterId, owner: &str, stream: StreamRef<'_>) -> InsertStatement {
    let (aggregate, edition, root) = stream_key(stream);
    Query::insert()
        .into_table(ParkMarks::Table)
        .columns([
            ParkMarks::Letter,
            ParkMarks::Component,
            ParkMarks::Domain,
            ParkMarks::Edition,
            ParkMarks::Root,
        ])
        .values_panic([
            stored_id(id).into(),
            owner.into(),
            aggregate.into(),
            edition.into(),
            root.into(),
        ])
        .on_conflict(
            OnConflict::column(ParkMarks::Letter)
                .update_columns([ParkMarks::Domain, ParkMarks::Edition, ParkMarks::Root])
                .to_owned(),
        )
        .to_owned()
}

/// Take the letter of id `id` out of its park mark.
pub(crate) fn remove_park(id: LetterId) -> DeleteStatement {
    Query::delete()
        .from_table(ParkMarks::Table)
        .cond_where(Expr::col(ParkMarks::Letter).eq(stored_id(id)))
        .to_owned()
}

/// Put the letter of id `id`, `owner`'s, in `owner`'s park mark on
/// `park`'s feed, with where `owner` holds it and the position past the
/// letter's record.
pub(crate) fn put_feed_park(id: LetterId, owner: &str, park: &FeedPark<'_>) -> InsertStatement {
    Query::insert()
        .into_table(FeedParkMarks::Table)
        .columns([
            FeedParkMarks::Letter,
            FeedParkMarks::Component,
            FeedParkMarks::Feed,
            FeedParkMarks::Held,
            FeedParkMarks::Past,
        ])
        .values_panic([
            stored_id(id).into(),
            owner.into(),
            park.feed.into(),
            park.held.map(<[u8]>::to_vec).into(),
            park.past.map(<[u8]>::to_vec).into(),
        ])
        .on_conflict(
            OnConflict::column(FeedParkMarks::Letter)
                .update_columns([
                    FeedParkMarks::Feed,
                    FeedParkMarks::Held,
                    FeedParkMarks::Past,
                ])
                .to_owned(),
        )
        .to_owned()
}

/// Take the letter of id `id` out of its feed's park mark.
pub(crate) fn remove_feed_park(id: LetterId) -> DeleteStatement {
    Query::delete()
        .from_table(FeedParkMarks::Table)
        .cond_where(Expr::col(FeedParkMarks::Letter).eq(stored_id(id)))
        .to_owned()
}

/// Rows `(feed, held, past, letter)`: every feed park mark of `owner`'s,
/// by feed, each by id.
pub(crate) fn feed_park_marks(owner: &str) -> SelectStatement {
    Query::select()
        .columns([
            FeedParkMarks::Feed,
            FeedParkMarks::Held,
            FeedParkMarks::Past,
            FeedParkMarks::Letter,
        ])
        .from(FeedParkMarks::Table)
        .cond_where(Expr::col(FeedParkMarks::Component).eq(owner))
        .order_by(FeedParkMarks::Feed, Order::Asc)
        .order_by(FeedParkMarks::Letter, Order::Asc)
        .to_owned()
}

/// Row `(id)`: the letter kept under `key`.
pub(crate) fn letter_id(key: DeadLetterKey<'_>) -> SelectStatement {
    Query::select()
        .column(DeadLetters::Id)
        .from(DeadLetters::Table)
        .cond_where(letter_of(key))
        .to_owned()
}

/// Rows `(letter)`: `owner`'s park mark on `stream`, by id.
pub(crate) fn park_mark(owner: &str, stream: StreamRef<'_>) -> SelectStatement {
    Query::select()
        .column(ParkMarks::Letter)
        .from(ParkMarks::Table)
        .cond_where(Expr::col(ParkMarks::Component).eq(owner))
        .cond_where(keyed::<ParkMarks>(stream_key(stream)))
        .order_by(ParkMarks::Letter, Order::Asc)
        .to_owned()
}

/// Rows `(domain, edition, root, letter)`: every park mark of `owner`'s, by
/// stream, each by id.
pub(crate) fn park_marks(owner: &str) -> SelectStatement {
    park_rows()
        .cond_where(Expr::col(ParkMarks::Component).eq(owner))
        .to_owned()
}

/// Rows `(domain, edition, root, letter)`: the streams the letters of
/// `ids` park.
pub(crate) fn parks_of(ids: &[LetterId]) -> SelectStatement {
    let ids: Vec<i64> = ids.iter().map(|id| stored_id(*id)).collect();
    park_rows()
        .cond_where(Expr::col(ParkMarks::Letter).is_in(ids))
        .to_owned()
}

/// Rows `(domain, edition, root, letter)`: every park mark. An export's.
pub(crate) fn export_parks() -> SelectStatement {
    park_rows()
}

fn park_rows() -> SelectStatement {
    let [domain, edition, root] = ParkMarks::KEY;
    Query::select()
        .columns([domain, edition, root, ParkMarks::Letter])
        .from(ParkMarks::Table)
        .order_by_columns(ascending(ParkMarks::KEY))
        .order_by(ParkMarks::Letter, Order::Asc)
        .to_owned()
}

/// Whether a `dead_letters` row is the letter of id `id`.
pub(crate) fn letter(id: LetterId) -> Condition {
    Cond::all().add(Expr::col(DeadLetters::Id).eq(stored_id(id)))
}

/// Whether a `dead_letters` row is the letter of id `id`, and `owner`'s.
pub(crate) fn owned_letter(id: LetterId, owner: &str) -> Condition {
    letter(id).add(Expr::col(DeadLetters::Component).eq(owner))
}

/// One row if the store holds anything an import refuses to land over: an
/// event, a snapshot, a position above 0 or waiting, a reactor's state, a pending
/// outbox entry, a dead letter or any runtime state.
pub(crate) fn holds_any_row() -> SelectStatement {
    let one = || Query::select().expr(literal(1)).to_owned();
    let positions = one()
        .from(Positions::Table)
        .cond_where(says_anything())
        .to_owned();
    Query::select()
        .expr(literal(1))
        .cond_where(
            Cond::any()
                .add(Expr::exists(one().from(Events::Table).to_owned()))
                .add(Expr::exists(one().from(Snapshots::Table).to_owned()))
                .add(Expr::exists(positions))
                .add(Expr::exists(one().from(ReactorStates::Table).to_owned()))
                .add(Expr::exists(one().from(Outbox::Table).to_owned()))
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
    position: &Position,
) -> Result<InsertStatement, StoreError> {
    let (aggregate, edition, root) = stream_key(stream);
    let [waiting, target] = waiting_columns(position.waiting.as_ref());
    Ok(Query::insert()
        .into_table(Positions::Table)
        .columns(POSITION)
        .values([
            aggregate.into(),
            edition.into(),
            root.into(),
            handler.into(),
            sequence_column(position.next).into(),
            waiting.into(),
            target.into(),
        ])
        .map_err(unavailable)?
        .to_owned())
}

/// Clear one pending entry by its id, if its origin is `owner`.
pub(crate) fn clear(id: Uuid, owner: &str) -> DeleteStatement {
    Query::delete()
        .from_table(Outbox::Table)
        .cond_where(Expr::col(Outbox::Id).eq(id.as_bytes().to_vec()))
        .cond_where(Expr::col(Outbox::Origin).eq(owner))
        .to_owned()
}

/// Whether a `dead_letters` row is about `stream`.
pub(crate) fn letters_about(stream: StreamRef<'_>) -> Condition {
    keyed::<DeadLetters>(stream_key(stream))
}

/// Whether a `dead_letters` row is `key`'s: its stream's, at its place, of
/// its component.
pub(crate) fn letter_of(key: DeadLetterKey<'_>) -> Condition {
    let (kind, at) = rows::place(key.at);
    letters_about(key.stream)
        .add(Expr::col(DeadLetters::AtKind).eq(kind))
        .add(Expr::col(DeadLetters::At).eq(at))
        .add(Expr::col(DeadLetters::Component).eq(key.component))
}

/// Keep `letter`, unless a letter is kept under its key already: keep-first
/// (decision 14.162), the kept letter unchanged. A new one takes the next
/// id.
pub(crate) fn put_dead_letter(letter: &DeadLetter) -> Result<InsertStatement, StoreError> {
    insert_letter(letter, None)
}

/// Keep the imported `kept` under its own id.
pub(crate) fn import_dead_letter(kept: &KeptLetter) -> Result<InsertStatement, StoreError> {
    insert_letter(&kept.letter, Some(kept.id))
}

/// Keep `letter`, under `id` when given, else the next; keep-first.
fn insert_letter(letter: &DeadLetter, id: Option<LetterId>) -> Result<InsertStatement, StoreError> {
    let key = letter.key()?;
    let (aggregate, edition, root) = stream_key(key.stream);
    let (kind, at) = rows::place(key.at);
    let mut columns = vec![
        DeadLetters::Domain,
        DeadLetters::Edition,
        DeadLetters::Root,
        DeadLetters::AtKind,
        DeadLetters::At,
        DeadLetters::Component,
        DeadLetters::Letter,
    ];
    let mut values: Vec<SimpleExpr> = vec![
        aggregate.into(),
        edition.into(),
        root.into(),
        kind.into(),
        at.into(),
        key.component.into(),
        letter.letter.encode_to_vec().into(),
    ];
    if let Some(id) = id {
        columns.push(DeadLetters::Id);
        values.push(stored_id(id).into());
    }
    Ok(Query::insert()
        .into_table(DeadLetters::Table)
        .columns(columns)
        .values(values)
        .map_err(unavailable)?
        .on_conflict(
            OnConflict::columns([
                DeadLetters::Domain,
                DeadLetters::Edition,
                DeadLetters::Root,
                DeadLetters::AtKind,
                DeadLetters::At,
                DeadLetters::Component,
            ])
            .do_nothing()
            .to_owned(),
        )
        .to_owned())
}

/// Rows `(at_kind, at, letter)` of `dead_letters` under `condition`.
fn letters(condition: Condition) -> SelectStatement {
    Query::select()
        .columns([DeadLetters::AtKind, DeadLetters::At, DeadLetters::Letter])
        .from(DeadLetters::Table)
        .cond_where(condition)
        .to_owned()
}

/// Rows `(at_kind, at, letter)`: `stream`'s dead letters, in key order
/// (place, then component).
pub(crate) fn dead_letters_of(stream: StreamRef<'_>) -> SelectStatement {
    let order = [DeadLetters::AtKind, DeadLetters::At, DeadLetters::Component];
    letters(keyed::<DeadLetters>(stream_key(stream)))
        .order_by_columns(ascending(order))
        .to_owned()
}

/// Rows `(at_kind, at, letter)`: the dead letter of `key`.
pub(crate) fn dead_letter(key: DeadLetterKey<'_>) -> SelectStatement {
    letters(letter_of(key))
}

/// Rows `(edition, root)` of `aggregate`'s streams a dead letter is
/// about, main first, then by edition, each by root.
pub(crate) fn dead_lettered(aggregate: &str) -> SelectStatement {
    Query::select()
        .distinct()
        .columns([DeadLetters::Edition, DeadLetters::Root])
        .from(DeadLetters::Table)
        .cond_where(Expr::col(DeadLetters::Domain).eq(aggregate))
        .order_by_columns(ascending([DeadLetters::Edition, DeadLetters::Root]))
        .to_owned()
}

/// Delete every dead letter `letters` is true of.
pub(crate) fn delete_letters(letters: Condition) -> DeleteStatement {
    Query::delete()
        .from_table(DeadLetters::Table)
        .cond_where(letters)
        .to_owned()
}

/// Rows `(domain, edition, root)`: each stream the dead letters `letters`
/// is true of park, once.
pub(crate) fn parked_by(letters: Condition) -> SelectStatement {
    let ids = Query::select()
        .column(DeadLetters::Id)
        .from(DeadLetters::Table)
        .cond_where(letters)
        .to_owned();
    Query::select()
        .distinct()
        .columns(ParkMarks::KEY)
        .from(ParkMarks::Table)
        .cond_where(Expr::col(ParkMarks::Letter).in_subquery(ids))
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
/// and root (its bytes), `''` and `x''` for the whole aggregate, and its
/// component (`''` for every handler).
fn suspension_row(suspension: &Suspension) -> (String, String, Vec<u8>, String) {
    let (edition, root) = (suspension.stream())
        .map(|stream| {
            let edition = stream.edition.unwrap_or_default().to_string();
            (edition, stream.root.as_bytes().to_vec())
        })
        .unwrap_or_default();
    let component = suspension.component.clone().unwrap_or_default();
    (suspension.aggregate.clone(), edition, root, component)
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

/// Keep `suspension`, unless it is kept already: the row kept unchanged.
pub(crate) fn put_suspension(suspension: &Suspension) -> Result<InsertStatement, StoreError> {
    let (aggregate, edition, root, component) = suspension_row(suspension);
    Ok(Query::insert()
        .into_table(RuntimeState::Table)
        .columns(RUNTIME_STATE)
        .values([
            SUSPENSION.into(),
            aggregate.into(),
            edition.into(),
            root.into(),
            component.into(),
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

/// Rows `(domain, edition, root, component)` of the suspensions under `condition`,
/// in their order.
fn suspension_rows(condition: Condition) -> SelectStatement {
    let columns = [
        RuntimeState::Domain,
        RuntimeState::Edition,
        RuntimeState::Root,
        RuntimeState::Component,
    ];
    Query::select()
        .columns(columns)
        .from(RuntimeState::Table)
        .cond_where(condition)
        .order_by_columns(ascending(columns))
        .to_owned()
}

/// Rows `(domain, edition, root, component)`: `component`'s suspensions and every
/// handler's, in their order.
pub(crate) fn suspensions_of(component: &str) -> SelectStatement {
    suspension_rows(suspensions().add(Expr::col(RuntimeState::Component).is_in([component, ""])))
}

/// Rows `(domain, edition, root, component)`: every suspension, in their order. An
/// export's.
pub(crate) fn export_suspensions() -> SelectStatement {
    suspension_rows(suspensions())
}

/// One row if a suspension holds `component` on `stream`: its component's
/// or every handler's, of the stream itself or of its whole aggregate.
pub(crate) fn suspended(component: &str, stream: StreamRef<'_>) -> SelectStatement {
    let itself = Cond::all()
        .add(Expr::col(RuntimeState::Edition).eq(stream.edition.unwrap_or_default()))
        .add(Expr::col(RuntimeState::Root).eq(stream.root.as_bytes().to_vec()));
    let aggregate = Expr::col(RuntimeState::Root).eq(Vec::<u8>::new());
    Query::select()
        .expr(literal(1))
        .from(RuntimeState::Table)
        .cond_where(
            suspensions()
                .add(Expr::col(RuntimeState::Component).is_in([component, ""]))
                .add(Expr::col(RuntimeState::Domain).eq(stream.aggregate))
                .add(Cond::any().add(itself).add(aggregate)),
        )
        .limit(1)
        .to_owned()
}

/// The sequence of the feed's last change, NULL while it has none.
fn last_change() -> SelectStatement {
    Query::select()
        .expr(Func::max(Expr::col(Changes::Seq)))
        .from(Changes::Table)
        .to_owned()
}

/// Row `(identity, head)`: the feed's identity and the sequence of its
/// last change (0 if none).
pub(crate) fn feed() -> SelectStatement {
    Query::select()
        .column(Feed::Identity)
        .expr(Func::coalesce([scalar(last_change()), literal(0)]))
        .from(Feed::Table)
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

/// Rows `(seq, domain, edition, root, purged)` of the changes after `at`,
/// at most `count`, in the order they landed.
pub(crate) fn changes_after(at: u64, count: usize) -> SelectStatement {
    Query::select()
        .columns([
            Changes::Seq,
            Changes::Domain,
            Changes::Edition,
            Changes::Root,
            Changes::Purged,
        ])
        .from(Changes::Table)
        .cond_where(Expr::col(Changes::Seq).gt(at as i64))
        .order_by(Changes::Seq, Order::Asc)
        .limit(limit(count))
        .to_owned()
}

/// A change: `stream` was written to, or purged.
pub(crate) fn touch(stream: StreamRef<'_>, purged: bool) -> Result<InsertStatement, StoreError> {
    let (aggregate, edition, root) = stream_key(stream);
    Ok(Query::insert()
        .into_table(Changes::Table)
        .columns([
            Changes::Domain,
            Changes::Edition,
            Changes::Root,
            Changes::Purged,
        ])
        .values([
            aggregate.into(),
            edition.into(),
            root.into(),
            i64::from(purged).into(),
        ])
        .map_err(unavailable)?
        .to_owned())
}

/// Row `(cursor)` of the cursor kept under `key`, if one is.
pub(crate) fn feed_cursor(key: &str) -> SelectStatement {
    Query::select()
        .column(FeedCursors::Cursor)
        .from(FeedCursors::Table)
        .cond_where(Expr::col(FeedCursors::Key).eq(key))
        .to_owned()
}

/// Keep `cursor` under `key`, in place of the last.
pub(crate) fn keep_feed_cursor(key: &str, cursor: &[u8]) -> Result<InsertStatement, StoreError> {
    Ok(Query::insert()
        .into_table(FeedCursors::Table)
        .columns([FeedCursors::Key, FeedCursors::Cursor])
        .values([key.into(), cursor.to_vec().into()])
        .map_err(unavailable)?
        .on_conflict(
            OnConflict::column(FeedCursors::Key)
                .update_column(FeedCursors::Cursor)
                .to_owned(),
        )
        .to_owned())
}

/// How many changes the feed keeps.
pub(crate) const CHANGES_KEPT: i64 = 65_536;

/// Forget the changes before the last [`CHANGES_KEPT`].
pub(crate) fn trim() -> DeleteStatement {
    let kept_from = scalar(last_change()).sub(literal(CHANGES_KEPT));
    Query::delete()
        .from_table(Changes::Table)
        .cond_where(Expr::col(Changes::Seq).lte(kept_from))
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

/// Row `(done)`: whether the backfill `name` has run.
pub(crate) fn backfill_done(name: &str) -> SelectStatement {
    Query::select()
        .column(Backfills::Done)
        .from(Backfills::Table)
        .cond_where(Expr::col(Backfills::Name).eq(name))
        .to_owned()
}

/// Rows `(domain, edition, root, sequence, page)` with no meta columns.
pub(crate) fn unfilled() -> SelectStatement {
    Query::select()
        .columns(Events::KEY)
        .columns([Events::Sequence, Events::Page])
        .from(Events::Table)
        .cond_where(Expr::col(Events::RecordedAt).is_null())
        .to_owned()
}

/// Fill the meta columns of the event at `sequence` of stream `key` from
/// its `page`.
pub(crate) fn fill(key: StoredKey, sequence: i64, page: &EventPage) -> UpdateStatement {
    let (correlation_id, recorded_at) = meta_columns(page);
    Query::update()
        .table(Events::Table)
        .value(Events::CorrelationId, correlation_id)
        .value(Events::RecordedAt, recorded_at)
        .cond_where(keyed::<Events>(key))
        .cond_where(Expr::col(Events::Sequence).eq(sequence))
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

/// The backfill of the events' correlation and time columns.
pub(crate) const EVENTS_META_BACKFILL: &str = "events-meta-columns";

/// Rows `(domain, edition, root, sequence, page)`: every page, by stream
/// and sequence.
pub(crate) fn stored_pages() -> SelectStatement {
    Query::select()
        .columns(Events::KEY)
        .columns([Events::Sequence, Events::Page])
        .from(Events::Table)
        .order_by_columns(ascending(Events::KEY))
        .order_by(Events::Sequence, Order::Asc)
        .to_owned()
}

/// Rows `(domain, edition, root, reactor, snapshot)`: every snapshot of
/// `T`, by stream; no wire version, which a store being surveyed may have
/// no column for.
pub(crate) fn stored_snapshots<T: KeepsSnapshots>() -> SelectStatement {
    snapshot_columns::<T>()
}

/// Mark every page as written by the wire package `wire`.
pub(crate) fn stamp_pages(wire: i64) -> UpdateStatement {
    Query::update()
        .table(Events::Table)
        .value(Events::Wire, wire)
        .to_owned()
}

/// Mark every snapshot as written by the wire package `wire`.
pub(crate) fn stamp_snapshots(wire: i64) -> UpdateStatement {
    Query::update()
        .table(Snapshots::Table)
        .value(Snapshots::Wire, wire)
        .to_owned()
}

/// Mark the page at `sequence` of the stream `key` as `wire`'s.
pub(crate) fn stamp_page(wire: i64, key: StoredKey, sequence: i64) -> UpdateStatement {
    stamp_pages(wire)
        .cond_where(keyed::<Events>(key))
        .cond_where(Expr::col(Events::Sequence).eq(sequence))
        .to_owned()
}

/// Mark the snapshot of the stream `key` as `wire`'s.
pub(crate) fn stamp_snapshot(wire: i64, key: StoredKey) -> UpdateStatement {
    stamp_snapshots(wire)
        .cond_where(keyed::<Snapshots>(key))
        .to_owned()
}

/// The store's stamp: the oldest and newest wire packages its rows were
/// written by.
pub(crate) fn insert_stamp(oldest: i64, newest: i64) -> Result<InsertStatement, StoreError> {
    Ok(Query::insert()
        .into_table(WireStamp::Table)
        .columns([WireStamp::Id, WireStamp::Oldest, WireStamp::Newest])
        .values([literal(1), oldest.into(), newest.into()])
        .map_err(unavailable)?
        .to_owned())
}

/// Row `(oldest, newest)`: the store's stamp.
pub(crate) fn wire_stamp() -> SelectStatement {
    Query::select()
        .columns([WireStamp::Oldest, WireStamp::Newest])
        .from(WireStamp::Table)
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
/// execution_time)`: sqlx's ledger, in version order.
pub(crate) fn ledger() -> SelectStatement {
    Query::select()
        .columns([
            SqlxMigrations::Version,
            SqlxMigrations::Description,
            SqlxMigrations::InstalledOn,
            SqlxMigrations::Success,
            SqlxMigrations::Checksum,
            SqlxMigrations::ExecutionTime,
        ])
        .from(SqlxMigrations::Table)
        .order_by(SqlxMigrations::Version, Order::Asc)
        .to_owned()
}

/// The columns a page's metadata fills: its correlation id and instant.
fn meta_columns(page: &EventPage) -> (Option<Vec<u8>>, Option<i64>) {
    let meta = page.meta.as_ref();
    (
        meta.and_then(|m| m.correlation_id.as_ref())
            .map(|id| id.value.to_vec()),
        meta.and_then(|m| m.recorded_at.as_ref())
            .map(instant_column),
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
            Events::Parent,
        ])
        .to_owned();
    for page in pages {
        let command_id = page
            .meta
            .as_ref()
            .and_then(|m| m.causation.as_ref())
            .and_then(|causation| match causation {
                Causation::Command(cause) => cause.command_id.as_ref(),
                Causation::Fact(cause) => cause.fact_id.as_ref(),
                // A process manager's event: no input id (decision 14.136).
                Causation::Event(_) => None,
            })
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
                parent(page).into(),
            ])
            .map_err(unavailable)?;
    }
    Ok(insert)
}

/// The edition a fork page names as its parent (`EditionCreated.parent`,
/// decision 14.142): `None` for main, and for a page that is no fork.
pub(crate) fn parent(page: &EventPage) -> Option<String> {
    match &page.body {
        Some(event_page::Body::MetaEvent(MetaEvent {
            kind: Some(meta_event::Kind::Created(created)),
        })) => created.parent.clone(),
        _ => None,
    }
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

#[cfg(feature = "purge")]
/// Rows `(sequence, page, wire)` of the stream's own whose page holds the
/// bytes of the tombstone's type URL, the latest first: candidates for its
/// tombstones, which the caller decodes to be sure.
pub(crate) fn tombstone_candidates(stream: StreamRef<'_>) -> SelectStatement {
    let marker = tombstone::StreamClosed::type_url().into_bytes();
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

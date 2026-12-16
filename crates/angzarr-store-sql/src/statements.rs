//! The statements every SQL backend runs, built with sea-query from the
//! schema's identifiers ([`crate::schema`]) and rendered by each backend
//! with its own builder. The reads of one stream share one condition,
//! `view`, over one common table expression, `chain`: the stream as
//! read in its edition. A statement sea-query could fail to build answers
//! the backend's error ([`Dialect::unbuildable`]).

use angzarr_ports::angzarr_proto::v1::event_meta::Causation;
use angzarr_ports::angzarr_proto::v1::{
    event_page, meta_event, Cover, EventPage, MetaEvent, Snapshot,
};
use angzarr_ports::{
    DeadLetter, DeadLetterKey, KeptLetter, LetterId, OutboxEntry, PositionKey, Replay,
    ReplayOutcome, StoreError, StreamRef, Suspension, Uuid, WireVersion,
};
use prost::Message;
use prost_types::Timestamp;
use sea_query::{
    Alias, Asterisk, CommonTableExpression, Cond, Condition, DeleteStatement, Expr, Func, Iden,
    InsertStatement, OnConflict, Order, Query, SelectStatement, SimpleExpr, UnionType,
    UpdateStatement, Value, WithClause,
};

use crate::rows;
use crate::schema::{
    BulkLoad, Chain, DeadLetterReplays, DeadLetters, Events, Keyed, Outbox, Positions,
    RuntimeState, Snapshots, SqlxMigrations, WireStamp,
};
use crate::Dialect;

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

/// `cover`'s key as its rows hold it.
fn cover_key<D: Dialect>(cover: &Cover) -> StoredKey {
    (cover.aggregate.clone(), D::edition(cover), root(cover))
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
/// parameter: its constants (main's `''`, which the partial index
/// `events_of_editions` is defined by; the chain's unbounded `upto`) are
/// the same on every run.
pub fn literal(value: impl Into<Value>) -> SimpleExpr {
    SimpleExpr::Constant(value.into())
}

/// `columns`, each to order by, ascending.
pub fn ascending<T, const N: usize>(columns: [T; N]) -> [(T, Order); N] {
    columns.map(|column| (column, Order::Asc))
}

/// `select` as a scalar subquery, `(SELECT ..)`.
pub fn scalar(select: SelectStatement) -> SimpleExpr {
    SimpleExpr::SubQuery(None, Box::new(select.into_sub_query_statement()))
}

/// The root's bytes: the key column every statement matches on.
pub fn root(cover: &Cover) -> Vec<u8> {
    cover
        .root
        .as_ref()
        .map(|r| r.value.to_vec())
        .unwrap_or_default()
}

/// A sequence as SQL's 64-bit signed integer. Sequences count events in one
/// stream, so they never reach the sign bit.
pub fn sequence_column(sequence: u64) -> i64 {
    i64::try_from(sequence).unwrap_or(i64::MAX)
}

/// An instant as the `recorded_at` column keeps it: nanoseconds since the
/// epoch, saturating at the column's range.
pub fn instant_column(at: &Timestamp) -> i64 {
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
            upto().into(),
            Func::coalesce([scalar(fork), upto().into()]).into(),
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

/// The rows of `stream` as read in its edition, over `chain`: each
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
/// `condition` holds of, over `chain`; ordered by the caller.
fn timeline(stream: StreamRef<'_>, condition: Condition) -> SelectStatement {
    Query::select()
        .columns([Events::Sequence, Events::Page, Events::Wire])
        .from(Events::Table)
        .cond_where(view(stream))
        .cond_where(condition)
        .to_owned()
}

/// `select` reading `chain` of `stream`.
fn in_edition(stream: StreamRef<'_>, select: &mut SelectStatement) -> SelectStatement {
    select.with_cte(chain(stream)).to_owned()
}

/// Rows `(sequence, page, wire)`: the stream's last page, as read in its edition.
pub fn last(stream: StreamRef<'_>) -> SelectStatement {
    in_edition(
        stream,
        timeline(stream, Cond::all())
            .order_by(Events::Sequence, Order::Desc)
            .limit(1),
    )
}

/// Rows `(sequence, page, wire)` with `from <= sequence < to`, in order.
pub fn pages(stream: StreamRef<'_>, from: u64, to: u64) -> SelectStatement {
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
pub fn pages_and_last(stream: StreamRef<'_>, from: u64) -> SelectStatement {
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
pub fn of_command(stream: StreamRef<'_>, command_id: Uuid) -> SelectStatement {
    let caused = Cond::all().add(Expr::col(Events::CommandId).eq(command_id.as_bytes().to_vec()));
    in_edition(
        stream,
        timeline(stream, caused).order_by(Events::Sequence, Order::Asc),
    )
}

/// Rows `(sequence, page, wire)` of the correlation `correlation_id`.
pub fn of_correlation(stream: StreamRef<'_>, correlation_id: Uuid) -> SelectStatement {
    let correlated =
        Cond::all().add(Expr::col(Events::CorrelationId).eq(correlation_id.as_bytes().to_vec()));
    in_edition(
        stream,
        timeline(stream, correlated).order_by(Events::Sequence, Order::Asc),
    )
}

/// Rows `(sequence, page, wire)` recorded at or before `until`.
pub fn until(stream: StreamRef<'_>, until: &Timestamp) -> SelectStatement {
    let before = Cond::all().add(Expr::col(Events::RecordedAt).lte(instant_column(until)));
    in_edition(
        stream,
        timeline(stream, before).order_by(Events::Sequence, Order::Asc),
    )
}

/// Rows `(sequence, page, wire)`: the stream's own last two rows in its
/// edition, the latest first: what says it has ended.
pub fn own_last_two(stream: StreamRef<'_>) -> SelectStatement {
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
pub fn own_first(stream: StreamRef<'_>) -> SelectStatement {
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
pub fn list_editions() -> SelectStatement {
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
pub fn edition_exists(name: &str) -> SelectStatement {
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
pub fn edition_streams(name: &str) -> SelectStatement {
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
pub fn covers(aggregate: &str) -> SelectStatement {
    Query::select()
        .distinct()
        .columns([Events::Edition, Events::Root])
        .from(Events::Table)
        .cond_where(Expr::col(Events::Domain).eq(aggregate))
        .order_by_columns(ascending([Events::Edition, Events::Root]))
        .to_owned()
}

/// Rows `(domain, root)` with a row of correlation `correlation_id` in any
/// edition, of `aggregate` when there is one: the candidates a correlation
/// read reads each through its timeline ([`of_correlation`]). Any edition,
/// since a stream read in an edition reads its ancestors' rows below its
/// fork (decision 14.142): a correlated row in a parent edition is the
/// edition's too, and the timeline's read drops what is not.
pub fn correlated_streams(correlation_id: Uuid, aggregate: Option<&str>) -> SelectStatement {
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
pub const POSITION: [Positions; 5] = [
    Positions::Domain,
    Positions::Edition,
    Positions::Root,
    Positions::Handler,
    Positions::Next,
];

/// Whether a `positions` row is `key`'s: its handler's, on its stream.
pub fn position_of(key: PositionKey<'_>) -> Condition {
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

/// `count` as a statement's `LIMIT`, saturating at SQL's 64-bit signed
/// integer.
pub fn limit(count: usize) -> u64 {
    i64::try_from(count).unwrap_or(i64::MAX).unsigned_abs()
}

/// Keep `entry`, unless its id is pending already, as the `place`th of
/// its write, under `at`: the stream its write appended to and the
/// sequence there, or no stream (an empty domain) at 0.
pub fn put_outbox<D: Dialect>(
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
        .map_err(D::unbuildable)?
        .on_conflict(OnConflict::column(Outbox::Id).do_nothing().to_owned())
        .to_owned())
}

/// Rows `(id, origin, message, edition, trigger)`: up to `count` pending entries,
/// each stream's in its order (its sequence, then the place in the
/// write), so a limit takes each stream's oldest first. The order across
/// streams is the index's, which promises nothing.
pub fn pending(count: usize) -> SelectStatement {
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
pub fn export_pages() -> SelectStatement {
    Query::select()
        .columns(Events::KEY)
        .columns([Events::Sequence, Events::Page, Events::Wire])
        .from(Events::Table)
        .order_by_columns(ascending(Events::KEY))
        .order_by(Events::Sequence, Order::Asc)
        .to_owned()
}

/// Rows `(domain, edition, root, snapshot, wire)`: every stored snapshot.
pub fn export_snapshots() -> SelectStatement {
    Query::select()
        .columns(Snapshots::KEY)
        .columns([Snapshots::Snapshot, Snapshots::Wire])
        .from(Snapshots::Table)
        .order_by_columns(ascending(Snapshots::KEY))
        .to_owned()
}

/// Rows `(domain, edition, root, handler, next)`: every position above 0,
/// by stream and handler.
pub fn export_positions() -> SelectStatement {
    Query::select()
        .columns(Positions::KEY)
        .columns([Positions::Handler, Positions::Next])
        .from(Positions::Table)
        .cond_where(Expr::col(Positions::Next).gt(literal(0)))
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
pub fn export_dead_letters() -> SelectStatement {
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
pub fn unreplayed_letters() -> SelectStatement {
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

/// Rows `(domain, edition, root, at_kind, at, component, letter, id)`:
/// the letters after `after` (from the first with none), at most `count`,
/// in id order: the store-wide listing.
pub fn kept_letters(after: Option<LetterId>, count: usize) -> SelectStatement {
    let after = after.map_or(0, |id| i64::try_from(id.0).unwrap_or(i64::MAX));
    letter_columns()
        .cond_where(Expr::col(DeadLetters::Id).gt(after))
        .order_by(DeadLetters::Id, Order::Asc)
        .limit(limit(count))
        .to_owned()
}

/// Rows `(domain, edition, root, at_kind, at, component, letter, id)`: the
/// letter of id `id`.
pub fn kept_letter(id: LetterId) -> SelectStatement {
    letter_columns()
        .cond_where(Expr::col(DeadLetters::Id).eq(stored_id(id)))
        .to_owned()
}

/// `id` as its column holds it.
fn stored_id(id: LetterId) -> i64 {
    i64::try_from(id.0).unwrap_or(i64::MAX)
}

/// Rows `(letter, n, replayed_at, outcome, outcome_at, why_kind, why)`:
/// the replays of the letters of `ids`, each letter's oldest first.
pub fn replays_of(ids: &[LetterId]) -> SelectStatement {
    let ids: Vec<i64> = ids.iter().map(|id| stored_id(*id)).collect();
    replay_rows()
        .and_where(Expr::col(DeadLetterReplays::Letter).is_in(ids))
        .to_owned()
}

/// Rows `(letter, n, replayed_at, outcome, outcome_at, why_kind, why)`:
/// every replay, each letter's oldest first. An export's.
pub fn export_replays() -> SelectStatement {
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
        ])
        .from(DeadLetterReplays::Table)
        .order_by(DeadLetterReplays::Letter, Order::Asc)
        .order_by(DeadLetterReplays::N, Order::Asc)
        .to_owned()
}

/// Record `replay` as the letter of id `id`'s replay at place `n`.
pub fn put_replay<D: Dialect>(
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
        ])
        .values([
            stored_id(id).into(),
            i64::try_from(n).unwrap_or(i64::MAX).into(),
            replay.replayed_at.encode_to_vec().into(),
            replay.outcome.name().into(),
            replay.outcome_at.map(|at| at.encode_to_vec()).into(),
            why_kind.into(),
            why.into(),
        ])
        .map_err(D::unbuildable)?
        .to_owned())
}

/// Row `(count(*))`: how many replays the letter of id `id` has, the place
/// its next takes.
pub fn replays_counted(id: LetterId) -> SelectStatement {
    Query::select()
        .expr(Func::count(Expr::col(Asterisk)))
        .from(DeadLetterReplays::Table)
        .cond_where(Expr::col(DeadLetterReplays::Letter).eq(stored_id(id)))
        .to_owned()
}

/// Delete `owner`'s letter of id `id`; another's is left.
pub fn remove_letter_by_id(id: LetterId, owner: &str) -> DeleteStatement {
    Query::delete()
        .from_table(DeadLetters::Table)
        .cond_where(Expr::col(DeadLetters::Id).eq(stored_id(id)))
        .cond_where(Expr::col(DeadLetters::Component).eq(owner))
        .to_owned()
}

/// One row if the store holds anything an import refuses to land over: an
/// event, a snapshot, a position above 0, a pending outbox entry, a dead
/// letter or any runtime state.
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
                .add(Expr::exists(one().from(Outbox::Table).to_owned()))
                .add(Expr::exists(one().from(DeadLetters::Table).to_owned()))
                .add(Expr::exists(one().from(RuntimeState::Table).to_owned())),
        )
        .to_owned()
}

/// Mark the import's transaction as a bulk load: migration 0011's trigger
/// lets its rows through, their shape checked before any is inserted.
pub fn bulk_load_begin<D: Dialect>() -> Result<InsertStatement, StoreError> {
    Ok(Query::insert()
        .into_table(BulkLoad::Table)
        .columns([BulkLoad::Id])
        .values([literal(1)])
        .map_err(D::unbuildable)?
        .to_owned())
}

/// The import's mark, removed before it commits.
pub fn bulk_load_end() -> DeleteStatement {
    Query::delete().from_table(BulkLoad::Table).to_owned()
}

/// An imported position, into a store with none.
pub fn import_position<D: Dialect>(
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
        .map_err(D::unbuildable)?
        .to_owned())
}

/// Clear one pending entry by its id, if its origin is `owner`.
pub fn clear(id: Uuid, owner: &str) -> DeleteStatement {
    Query::delete()
        .from_table(Outbox::Table)
        .cond_where(Expr::col(Outbox::Id).eq(id.as_bytes().to_vec()))
        .cond_where(Expr::col(Outbox::Origin).eq(owner))
        .to_owned()
}

/// Whether a `dead_letters` row is `key`'s: its stream's, at its place, of
/// its component.
fn letter_of(key: DeadLetterKey<'_>) -> Condition {
    let (kind, at) = rows::place(key.at);
    keyed::<DeadLetters>(stream_key(key.stream))
        .add(Expr::col(DeadLetters::AtKind).eq(kind))
        .add(Expr::col(DeadLetters::At).eq(at))
        .add(Expr::col(DeadLetters::Component).eq(key.component))
}

/// Keep `letter`, unless a letter is kept under its key already: keep-first
/// (decision 14.162), the kept letter unchanged. A new one takes the next
/// id.
pub fn put_dead_letter<D: Dialect>(letter: &DeadLetter) -> Result<InsertStatement, StoreError> {
    insert_letter::<D>(letter, None)
}

/// Keep the imported `kept` under its own id.
pub fn import_dead_letter<D: Dialect>(kept: &KeptLetter) -> Result<InsertStatement, StoreError> {
    insert_letter::<D>(&kept.letter, Some(kept.id))
}

/// Keep `letter`, under `id` when given, else the next; keep-first.
fn insert_letter<D: Dialect>(
    letter: &DeadLetter,
    id: Option<LetterId>,
) -> Result<InsertStatement, StoreError> {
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
        .map_err(D::unbuildable)?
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
pub fn dead_letters_of(stream: StreamRef<'_>) -> SelectStatement {
    let order = [DeadLetters::AtKind, DeadLetters::At, DeadLetters::Component];
    letters(keyed::<DeadLetters>(stream_key(stream)))
        .order_by_columns(ascending(order))
        .to_owned()
}

/// Rows `(at_kind, at, letter)`: the dead letter of `key`.
pub fn dead_letter(key: DeadLetterKey<'_>) -> SelectStatement {
    letters(letter_of(key))
}

/// Rows `(edition, root)` of `aggregate`'s streams a dead letter is
/// about, main first, then by edition, each by root.
pub fn dead_lettered(aggregate: &str) -> SelectStatement {
    Query::select()
        .distinct()
        .columns([DeadLetters::Edition, DeadLetters::Root])
        .from(DeadLetters::Table)
        .cond_where(Expr::col(DeadLetters::Domain).eq(aggregate))
        .order_by_columns(ascending([DeadLetters::Edition, DeadLetters::Root]))
        .to_owned()
}

/// Delete the dead letter of `key`.
pub fn remove_dead_letter(key: DeadLetterKey<'_>) -> DeleteStatement {
    Query::delete()
        .from_table(DeadLetters::Table)
        .cond_where(letter_of(key))
        .to_owned()
}

/// Delete every dead letter about `stream`.
pub fn delete_dead_letters(stream: StreamRef<'_>) -> DeleteStatement {
    Query::delete()
        .from_table(DeadLetters::Table)
        .cond_where(keyed::<DeadLetters>(stream_key(stream)))
        .to_owned()
}

/// A suspension's kind, as `runtime_state` keeps it.
const SUSPENSION: &str = "suspension";

/// The columns of a `runtime_state` row, its key whole.
const RUNTIME_STATE: [RuntimeState; 4] = [
    RuntimeState::Kind,
    RuntimeState::Domain,
    RuntimeState::Root,
    RuntimeState::Component,
];

/// `suspension`'s row: its aggregate, its root's bytes (`x''` for every
/// root), its component (`''` for every handler).
fn suspension_row(suspension: &Suspension) -> (String, Vec<u8>, String) {
    (
        suspension.aggregate.clone(),
        (suspension.root.as_ref())
            .map(|root| root.as_bytes().to_vec())
            .unwrap_or_default(),
        suspension.component.clone().unwrap_or_default(),
    )
}

/// Whether a `runtime_state` row is a suspension.
fn suspensions() -> Condition {
    Cond::all().add(Expr::col(RuntimeState::Kind).eq(SUSPENSION))
}

/// Whether a `runtime_state` row is `suspension`'s.
fn suspension_of(suspension: &Suspension) -> Condition {
    let (aggregate, root, component) = suspension_row(suspension);
    suspensions()
        .add(Expr::col(RuntimeState::Domain).eq(aggregate))
        .add(Expr::col(RuntimeState::Root).eq(root))
        .add(Expr::col(RuntimeState::Component).eq(component))
}

/// Keep `suspension`, unless it is kept already: the row kept unchanged.
pub fn put_suspension<D: Dialect>(suspension: &Suspension) -> Result<InsertStatement, StoreError> {
    let (aggregate, root, component) = suspension_row(suspension);
    Ok(Query::insert()
        .into_table(RuntimeState::Table)
        .columns(RUNTIME_STATE)
        .values([
            SUSPENSION.into(),
            aggregate.into(),
            root.into(),
            component.into(),
        ])
        .map_err(D::unbuildable)?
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

/// Rows `(domain, root, component)` of the suspensions under `condition`,
/// in their order.
fn suspension_rows(condition: Condition) -> SelectStatement {
    let columns = [
        RuntimeState::Domain,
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

/// Rows `(domain, root, component)`: `component`'s suspensions and every
/// handler's, in their order.
pub fn suspensions_of(component: &str) -> SelectStatement {
    suspension_rows(suspensions().add(Expr::col(RuntimeState::Component).is_in([component, ""])))
}

/// Rows `(domain, root, component)`: every suspension, in their order. An
/// export's.
pub fn export_suspensions() -> SelectStatement {
    suspension_rows(suspensions())
}

/// One row if a suspension holds `component` on `stream`: its component's
/// or every handler's, of its aggregate, at its root or every root, in
/// whatever edition the stream is.
pub fn suspended(component: &str, stream: StreamRef<'_>) -> SelectStatement {
    let root = stream.root.as_bytes().to_vec();
    Query::select()
        .expr(literal(1))
        .from(RuntimeState::Table)
        .cond_where(
            suspensions()
                .add(Expr::col(RuntimeState::Component).is_in([component, ""]))
                .add(Expr::col(RuntimeState::Domain).eq(stream.aggregate))
                .add(Expr::col(RuntimeState::Root).is_in([root, Vec::new()])),
        )
        .limit(1)
        .to_owned()
}

/// Row `(count(*))`: how many rows `table` holds.
pub fn rows_in(table: impl Iden + 'static) -> SelectStatement {
    Query::select()
        .expr(Func::count(Expr::col(Asterisk)))
        .from(table)
        .to_owned()
}

/// Rows `(domain, edition, root, sequence, page)`: every page, by stream
/// and sequence.
pub fn stored_pages() -> SelectStatement {
    Query::select()
        .columns(Events::KEY)
        .columns([Events::Sequence, Events::Page])
        .from(Events::Table)
        .order_by_columns(ascending(Events::KEY))
        .order_by(Events::Sequence, Order::Asc)
        .to_owned()
}

/// Rows `(domain, edition, root, snapshot)`: every snapshot, by stream.
pub fn stored_snapshots() -> SelectStatement {
    Query::select()
        .columns(Snapshots::KEY)
        .column(Snapshots::Snapshot)
        .from(Snapshots::Table)
        .order_by_columns(ascending(Snapshots::KEY))
        .to_owned()
}

/// Mark every page as written by the wire package `wire`.
pub fn stamp_pages(wire: i64) -> UpdateStatement {
    Query::update()
        .table(Events::Table)
        .value(Events::Wire, wire)
        .to_owned()
}

/// Mark every snapshot as written by the wire package `wire`.
pub fn stamp_snapshots(wire: i64) -> UpdateStatement {
    Query::update()
        .table(Snapshots::Table)
        .value(Snapshots::Wire, wire)
        .to_owned()
}

/// Mark the page at `sequence` of the stream `key` as `wire`'s.
pub fn stamp_page(wire: i64, key: StoredKey, sequence: i64) -> UpdateStatement {
    stamp_pages(wire)
        .cond_where(keyed::<Events>(key))
        .cond_where(Expr::col(Events::Sequence).eq(sequence))
        .to_owned()
}

/// Mark the snapshot of the stream `key` as `wire`'s.
pub fn stamp_snapshot(wire: i64, key: StoredKey) -> UpdateStatement {
    stamp_snapshots(wire)
        .cond_where(keyed::<Snapshots>(key))
        .to_owned()
}

/// The store's stamp: the oldest and newest wire packages its rows were
/// written by.
pub fn insert_stamp<D: Dialect>(oldest: i64, newest: i64) -> Result<InsertStatement, StoreError> {
    Ok(Query::insert()
        .into_table(WireStamp::Table)
        .columns([WireStamp::Id, WireStamp::Oldest, WireStamp::Newest])
        .values([literal(1), oldest.into(), newest.into()])
        .map_err(D::unbuildable)?
        .to_owned())
}

/// Row `(oldest, newest)`: the store's stamp.
pub fn wire_stamp() -> SelectStatement {
    Query::select()
        .columns([WireStamp::Oldest, WireStamp::Newest])
        .from(WireStamp::Table)
        .to_owned()
}

/// Rows `(domain, edition, root, sequence, page, wire)` of every page
/// another wire package than `wire` wrote.
pub fn pages_not_of(wire: i64) -> SelectStatement {
    Query::select()
        .columns(Events::KEY)
        .columns([Events::Sequence, Events::Page, Events::Wire])
        .from(Events::Table)
        .cond_where(Expr::col(Events::Wire).ne(wire))
        .to_owned()
}

/// Rewrite the page at `sequence` of the stream `key` as `page`, written
/// by the wire package `wire`.
pub fn rewrite_page(key: StoredKey, sequence: i64, page: Vec<u8>, wire: i64) -> UpdateStatement {
    Query::update()
        .table(Events::Table)
        .value(Events::Page, page)
        .value(Events::Wire, wire)
        .cond_where(keyed::<Events>(key))
        .cond_where(Expr::col(Events::Sequence).eq(sequence))
        .to_owned()
}

/// Rows `(domain, edition, root, snapshot, wire)` of every snapshot
/// another wire package than `wire` wrote.
pub fn snapshots_not_of(wire: i64) -> SelectStatement {
    Query::select()
        .columns(Snapshots::KEY)
        .columns([Snapshots::Snapshot, Snapshots::Wire])
        .from(Snapshots::Table)
        .cond_where(Expr::col(Snapshots::Wire).ne(wire))
        .to_owned()
}

/// Rewrite the snapshot of the stream `key` as `snapshot`, written by the
/// wire package `wire`.
pub fn rewrite_snapshot(key: StoredKey, snapshot: Vec<u8>, wire: i64) -> UpdateStatement {
    Query::update()
        .table(Snapshots::Table)
        .value(Snapshots::Snapshot, snapshot)
        .value(Snapshots::Wire, wire)
        .cond_where(keyed::<Snapshots>(key))
        .to_owned()
}

/// Raise the stamp's oldest to `wire`, and its newest with it where that
/// is below.
pub fn raise_stamp(wire: i64) -> UpdateStatement {
    Query::update()
        .table(WireStamp::Table)
        .value(WireStamp::Oldest, wire)
        .value(
            WireStamp::Newest,
            Func::greatest([Expr::col(WireStamp::Newest).into(), Expr::val(wire).into()]),
        )
        .to_owned()
}

/// Rows `(version, description, installed_on, success, checksum,
/// execution_time)`: sqlx's ledger, in version order.
pub fn ledger() -> SelectStatement {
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
pub fn meta_columns(page: &EventPage) -> (Option<Vec<u8>>, Option<i64>) {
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

fn snapshot_of_stream<D: Dialect>(cover: &Cover) -> Condition {
    keyed::<Snapshots>(cover_key::<D>(cover))
}

/// `pages`, as the rows they are stored as: one statement.
pub fn insert_pages<D: Dialect>(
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
            .map_err(D::unbuildable)?;
    }
    Ok(insert)
}

/// The edition a fork page names as its parent (`EditionCreated.parent`,
/// decision 14.142): `None` for main, and for a page that is no fork.
pub fn parent(page: &EventPage) -> Option<String> {
    match &page.body {
        Some(event_page::Body::MetaEvent(MetaEvent {
            kind: Some(meta_event::Kind::Created(created)),
        })) => created.parent.clone(),
        _ => None,
    }
}

/// Row `(snapshot)`: the stream's newest snapshot.
pub fn snapshot_of<D: Dialect>(cover: &Cover) -> SelectStatement {
    Query::select()
        .column(Snapshots::Snapshot)
        .column(Snapshots::Wire)
        .from(Snapshots::Table)
        .cond_where(snapshot_of_stream::<D>(cover))
        .to_owned()
}

#[cfg(feature = "purge")]
/// Delete the stream's own events `from <= sequence < to`, and with them
/// the command ids recorded in their rows.
pub fn delete_events_between<D: Dialect>(cover: &Cover, from: u64, to: u64) -> DeleteStatement {
    Query::delete()
        .from_table(Events::Table)
        .cond_where(event_of::<D>(cover))
        .and_where(Expr::col(Events::Sequence).gte(sequence_column(from)))
        .and_where(Expr::col(Events::Sequence).lt(sequence_column(to)))
        .to_owned()
}

#[cfg(feature = "purge")]
/// Delete the stream's snapshot.
pub fn delete_snapshot<D: Dialect>(cover: &Cover) -> DeleteStatement {
    Query::delete()
        .from_table(Snapshots::Table)
        .cond_where(snapshot_of_stream::<D>(cover))
        .to_owned()
}

/// Delete every stream's snapshot.
pub fn delete_snapshots() -> DeleteStatement {
    Query::delete().from_table(Snapshots::Table).to_owned()
}

/// Keep `snapshot` as the stream's newest, replacing the one before.
pub fn upsert_snapshot<D: Dialect>(
    cover: &Cover,
    snapshot: &Snapshot,
) -> Result<InsertStatement, StoreError> {
    Ok(Query::insert()
        .into_table(Snapshots::Table)
        .columns([
            Snapshots::Domain,
            Snapshots::Edition,
            Snapshots::Root,
            Snapshots::Snapshot,
            Snapshots::Wire,
        ])
        .values([
            cover.aggregate.clone().into(),
            D::edition(cover).into(),
            root(cover).into(),
            snapshot.encode_to_vec().into(),
            i64::from(WireVersion::CURRENT.0).into(),
        ])
        .map_err(D::unbuildable)?
        .on_conflict(
            OnConflict::columns([Snapshots::Domain, Snapshots::Edition, Snapshots::Root])
                .update_columns([Snapshots::Snapshot, Snapshots::Wire])
                .to_owned(),
        )
        .to_owned())
}

#[cfg(test)]
#[path = "statements.test.rs"]
mod tests;

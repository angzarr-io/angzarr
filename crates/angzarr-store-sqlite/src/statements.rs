//! Every statement the store runs, built with sea-query: the SQL stores'
//! shared ones (angzarr-store-sql's `statements`, re-exported here) and
//! SQLite's own, below. SQLite's own: its forms of the dialect's hooks (a
//! handler's conditional position write, the next stream of a listing),
//! its change feed, its catalog and its pragmas read as tables
//! (`data_version`, `integrity_check`), the backfills its older
//! migrations need, and the search for a stream's tombstones (`instr`).
//! Run as written where they are used: the pragmas `journal_mode` (a
//! setting) and `schema_version` (read for the file's header alone, see
//! `connect::opened`), the transaction's `BEGIN` verb, the backup's
//! `VACUUM INTO` and the migrations' DDL, whose text sqlx's ledger
//! checksums.

use angzarr_ports::angzarr_proto::v1::EventPage;
#[cfg(feature = "purge")]
use angzarr_ports::tombstone;
use angzarr_ports::{Mark, PositionKey, StoreError, StreamRef};
#[cfg(feature = "purge")]
use prost::Name;
use sea_query::{
    Alias, Asterisk, Cond, Condition, DeleteStatement, Expr, Func, InsertStatement, OnConflict,
    Order, Query, SelectStatement, SimpleExpr, UpdateStatement,
};
use sea_query_binder::{SqlxBinder, SqlxValues};

use angzarr_store_sql::Dialect;

use crate::error::unavailable;
use crate::schema::{
    Backfills, Changes, Events, Feed, Keyed, Positions, PragmaDataVersion, PragmaIntegrityCheck,
    SqliteMaster,
};
use crate::sqlite::SqliteDialect;

pub(crate) use angzarr_store_sql::statements::*;

/// `statement` as SQLite's text and the values it binds, in order.
pub(crate) fn sqlite(statement: &impl SqlxBinder) -> (String, SqlxValues) {
    statement.build_sqlx(<SqliteDialect as Dialect>::Builder::default())
}

/// Rows `(domain, edition, root, next_sequence)` of up to `count` streams
/// after `after` (from the first when `None`), of `aggregate` when there is
/// one, in the key's order: by aggregate, then main first, then edition and
/// root. For each, one seek of the key for the stream and one for its last
/// sequence (SQLite's min/max optimization over the key's prefix), so
/// listing every stream with its head, a row at a time, costs per stream
/// and never per event (decision 14.166). A stream's head is its own rows'
/// (an edition stream holds its fork's row and every one after it).
pub(crate) fn streams_after(
    aggregate: Option<&str>,
    after: Option<&StoredKey>,
    count: u64,
) -> SelectStatement {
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
        let key = Expr::tuple([
            at(Events::Domain).into(),
            at(Events::Edition).into(),
            at(Events::Root).into(),
        ]);
        let past = Expr::tuple([
            Expr::val(domain.clone()).into(),
            Expr::val(edition.clone()).into(),
            Expr::val(root.clone()).into(),
        ]);
        select.and_where(key.gt(past));
    }
    select
        .order_by((listed.clone(), Events::Domain), Order::Asc)
        .order_by((listed.clone(), Events::Edition), Order::Asc)
        .order_by((listed, Events::Root), Order::Asc)
        .limit(count)
        .to_owned()
}

/// Move `owner`'s position on `mark`'s stream to `mark.next`, only if it
/// stands at `mark.expected` (no row standing at 0): one row changed when
/// it moved, none when the position is elsewhere (another instance moved
/// it).
pub(crate) fn put_position(owner: &str, mark: Mark<'_>) -> Result<InsertStatement, StoreError> {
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
        .cond_where(table_named(Expr::val(name).into()))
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

/// Row `(name)` once sqlx has made its ledger, `_sqlx_migrations`.
pub(crate) fn ledger_made() -> SelectStatement {
    Query::select()
        .column(SqliteMaster::Name)
        .from(SqliteMaster::Table)
        .cond_where(table_named(literal("_sqlx_migrations")))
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

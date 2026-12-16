//! Every statement the store runs, built with sea-query: the SQL stores'
//! shared ones (angzarr-store-sql's `statements`, re-exported here) and
//! Postgres's own, below. Postgres's own: its forms of the dialect's hooks
//! (a handler's conditional position write, the streams of a listing from
//! their heads), a stream's head locked before a write checks it, the
//! search for a stream's tombstones by their flag, the change feed read
//! below the oldest running transaction, the commit log a change token is
//! read from, and its catalog and ledger. Run as written where they are
//! used: the transactions' `BEGIN`, and the migrations' DDL, whose text
//! sqlx's ledger checksums.

use angzarr_ports::{Mark, PositionKey, StoreError, StreamRef};
use angzarr_store_sql::Dialect;
use sea_query::{
    Asterisk, Cond, DeleteStatement, Expr, Func, InsertStatement, LockType, OnConflict, Order,
    Query, SelectStatement, SimpleExpr, UpdateStatement,
};
use sea_query_binder::{SqlxBinder, SqlxValues};

use crate::error::unavailable;
use crate::schema::{
    Changes, CommitEpoch, Commits, Feed, PgTables, Positions, SqlxMigrations, StreamHeads,
};
#[cfg(feature = "purge")]
use crate::schema::{Events, EventsTombstone};
use crate::store::PostgresDialect;

pub(crate) use angzarr_store_sql::statements::*;

/// `statement` as Postgres's text and the values it binds, in order.
pub(crate) fn postgres(statement: &impl SqlxBinder) -> (String, SqlxValues) {
    statement.build_sqlx(<PostgresDialect as Dialect>::Builder::default())
}

/// Whether a row of `stream_heads` is the stream `key`'s.
fn head_of((aggregate, edition, root): StoredKey) -> Cond {
    Cond::all()
        .add(Expr::col(StreamHeads::Domain).eq(aggregate))
        .add(Expr::col(StreamHeads::Edition).eq(edition))
        .add(Expr::col(StreamHeads::Root).eq(root))
}

/// Move `owner`'s position on `mark`'s stream to `mark.next` only over the
/// position at `mark.expected` (no row standing at 0), in one statement:
/// the row proposed only where the position the statement's snapshot
/// reads is the one expected, and, on the row already there, updated only
/// if it still stands there. Postgres decides the update on the row's
/// latest version, under its lock: a second writer marking from the same
/// position waits for the first, then finds the row moved and changes
/// nothing; one inserting where the first did waits on its key, then does
/// the same. One row changed when it moved, none when it stands elsewhere.
pub(crate) fn put_position(owner: &str, mark: Mark<'_>) -> Result<InsertStatement, StoreError> {
    let (aggregate, edition, root) = stream_key(mark.stream);
    let key = PositionKey {
        handler: owner,
        stream: mark.stream,
    };
    let expected = sequence_column(mark.expected);
    let standing = Func::coalesce([scalar(position(key)), literal(0)]);
    let moved = Query::select()
        .exprs([
            Expr::val(aggregate),
            Expr::val(edition),
            Expr::val(root),
            Expr::val(owner),
            Expr::val(sequence_column(mark.next)),
        ])
        .cond_where(Expr::expr(standing).eq(expected))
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
            .action_and_where(Expr::col((Positions::Table, Positions::Next)).eq(expected))
            .to_owned(),
        )
        .to_owned())
}

/// Rows `(domain, edition, root, next_sequence)` of up to `count` streams
/// with a row of their own after `after`, of `aggregate` when there is
/// one, in the key's order (the columns are `COLLATE "C"`: bytewise), from
/// their heads: one range of `stream_heads`' key, never a read of events.
pub(crate) fn streams_after(
    aggregate: Option<&str>,
    after: Option<&StoredKey>,
    count: u64,
) -> SelectStatement {
    let key = [StreamHeads::Domain, StreamHeads::Edition, StreamHeads::Root];
    let mut select = Query::select();
    select
        .columns(key)
        .column(StreamHeads::NextSequence)
        .from(StreamHeads::Table)
        .and_where(Expr::col(StreamHeads::NextSequence).gt(literal(0)));
    if let Some(aggregate) = aggregate {
        select.and_where(Expr::col(StreamHeads::Domain).eq(aggregate));
    }
    if let Some((domain, edition, root)) = after {
        let at = Expr::tuple(key.map(|column| Expr::col(column).into()));
        let past = Expr::tuple([
            Expr::val(domain.clone()).into(),
            Expr::val(edition.clone()).into(),
            Expr::val(root.clone()).into(),
        ]);
        select.and_where(at.gt(past));
    }
    select
        .order_by_columns(ascending(key))
        .limit(count)
        .to_owned()
}

/// Make `stream`'s head row if it has none, at 0, holding no event: a row
/// to lock. A writer making it where another is waits on the other's key,
/// then does nothing. Rolled back with a refused write; a write that lands
/// moves it past 0 (the trigger), so none is ever committed at 0.
pub(crate) fn head_row(stream: StreamRef<'_>) -> Result<InsertStatement, StoreError> {
    let (aggregate, edition, root) = stream_key(stream);
    Ok(Query::insert()
        .into_table(StreamHeads::Table)
        .columns([
            StreamHeads::Domain,
            StreamHeads::Edition,
            StreamHeads::Root,
            StreamHeads::NextSequence,
        ])
        .values([aggregate.into(), edition.into(), root.into(), literal(0)])
        .map_err(unavailable)?
        .on_conflict(
            OnConflict::columns([StreamHeads::Domain, StreamHeads::Edition, StreamHeads::Root])
                .do_nothing()
                .to_owned(),
        )
        .to_owned())
}

/// Row `(next_sequence)` of `stream`'s head, locked until the transaction
/// ends: a writer to the stream waits here for the one before it to commit
/// or roll back, then reads what it left. So the head a write checks its
/// expected sequence against cannot move before it commits.
pub(crate) fn lock_head(stream: StreamRef<'_>) -> SelectStatement {
    Query::select()
        .column(StreamHeads::NextSequence)
        .from(StreamHeads::Table)
        .cond_where(head_of(stream_key(stream)))
        .lock(LockType::Update)
        .to_owned()
}

#[cfg(feature = "purge")]
/// Rows `(sequence, page, wire)` of the stream's own flagged as maybe its
/// tombstones (the column `tombstone`: the page holds the tombstone's type
/// URL), the latest first: candidates, which the caller decodes to be sure.
pub(crate) fn tombstone_candidates(stream: StreamRef<'_>) -> SelectStatement {
    Query::select()
        .columns([Events::Sequence, Events::Page, Events::Wire])
        .from(Events::Table)
        .cond_where(keyed::<Events>(stream_key(stream)))
        .and_where(Expr::col(EventsTombstone::Tombstone).into())
        .order_by(Events::Sequence, Order::Desc)
        .to_owned()
}

/// The full id of the oldest transaction still running (or the next to
/// begin, if none is), as of the statement's snapshot: every transaction
/// below it has ended, so no change below it is still to come.
fn oldest_running() -> SimpleExpr {
    Expr::cust("pg_snapshot_xmin(pg_current_snapshot())::text::bigint")
}

/// A change: `stream` was written to, or purged, in this transaction (its
/// full id the column's default). Answers its row's `seq`.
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
        .values([aggregate.into(), edition.into(), root.into(), purged.into()])
        .map_err(unavailable)?
        .returning_col(Changes::Seq)
        .to_owned())
}

/// Row `(identity, floor_tx, floor_seq)`: the feed's identity and the last
/// change it forgot.
pub(crate) fn feed() -> SelectStatement {
    Query::select()
        .columns([Feed::Identity, Feed::FloorTx, Feed::FloorSeq])
        .from(Feed::Table)
        .to_owned()
}

/// The changes below the oldest running transaction: final, none still to
/// come before them.
fn settled() -> SelectStatement {
    Query::select()
        .columns([Changes::Tx, Changes::Seq])
        .from(Changes::Table)
        .and_where(Expr::col(Changes::Tx).lt(oldest_running()))
        .to_owned()
}

/// Row `(tx, seq)` of the last settled change, none while there is none.
pub(crate) fn last_settled() -> SelectStatement {
    settled()
        .order_by(Changes::Tx, Order::Desc)
        .order_by(Changes::Seq, Order::Desc)
        .limit(1)
        .to_owned()
}

/// Rows `(tx, seq, domain, edition, root, purged)` of up to `count`
/// settled changes after `(tx, seq)`, in their order.
pub(crate) fn changes_after(tx: i64, seq: i64, count: u64) -> SelectStatement {
    let at = Expr::tuple([
        Expr::col(Changes::Tx).into(),
        Expr::col(Changes::Seq).into(),
    ]);
    let after = Expr::tuple([Expr::val(tx).into(), Expr::val(seq).into()]);
    settled()
        .columns([
            Changes::Domain,
            Changes::Edition,
            Changes::Root,
            Changes::Purged,
        ])
        .and_where(at.gt(after))
        .order_by(Changes::Tx, Order::Asc)
        .order_by(Changes::Seq, Order::Asc)
        .limit(count)
        .to_owned()
}

/// Row `(tx, seq)` of the settled change `kept` below the last: the newest
/// a trim forgets, none while the feed holds no more than `kept` past it.
pub(crate) fn trim_boundary(kept: u64) -> SelectStatement {
    settled()
        .order_by(Changes::Tx, Order::Desc)
        .order_by(Changes::Seq, Order::Desc)
        .offset(kept)
        .limit(1)
        .to_owned()
}

/// Forget the changes through `(tx, seq)`.
pub(crate) fn forget_changes(tx: i64, seq: i64) -> DeleteStatement {
    let at = Expr::tuple([
        Expr::col(Changes::Tx).into(),
        Expr::col(Changes::Seq).into(),
    ]);
    let through = Expr::tuple([Expr::val(tx).into(), Expr::val(seq).into()]);
    Query::delete()
        .from_table(Changes::Table)
        .cond_where(at.lte(through))
        .to_owned()
}

/// Raise the feed's floor, the last change it forgot, to `(tx, seq)`
/// where it is below.
pub(crate) fn raise_floor(tx: i64, seq: i64) -> UpdateStatement {
    let floor = Expr::tuple([
        Expr::col(Feed::FloorTx).into(),
        Expr::col(Feed::FloorSeq).into(),
    ]);
    let to = Expr::tuple([Expr::val(tx).into(), Expr::val(seq).into()]);
    Query::update()
        .table(Feed::Table)
        .value(Feed::FloorTx, tx)
        .value(Feed::FloorSeq, seq)
        .and_where(floor.lt(to))
        .to_owned()
}

/// A commit, logged: answers its row's `seq`.
pub(crate) fn log_commit() -> InsertStatement {
    Query::insert()
        .into_table(Commits::Table)
        .or_default_values()
        .returning_col(Commits::Seq)
        .to_owned()
}

/// Forget the logged commits through `seq`.
pub(crate) fn forget_commits(seq: i64) -> DeleteStatement {
    Query::delete()
        .from_table(Commits::Table)
        .and_where(Expr::col(Commits::Seq).lte(seq))
        .to_owned()
}

/// Raise the commit log's trim epoch by one.
pub(crate) fn raise_epoch() -> UpdateStatement {
    Query::update()
        .table(CommitEpoch::Table)
        .value(CommitEpoch::Epoch, Expr::col(CommitEpoch::Epoch).add(1))
        .to_owned()
}

/// Row `(count(*), epoch)`: the commit log's rows and its trim epoch, one
/// snapshot's: what a change token is made of.
pub(crate) fn change_token() -> SelectStatement {
    let epoch = Query::select()
        .column(CommitEpoch::Epoch)
        .from(CommitEpoch::Table)
        .to_owned();
    Query::select()
        .expr(Func::count(Expr::col(Asterisk)))
        .expr(scalar(epoch))
        .from(Commits::Table)
        .to_owned()
}

/// Row `(made)`: whether sqlx has made its ledger, `_sqlx_migrations`, in
/// the current schema. Read from the catalog's rows, never its name cache:
/// a migrator that waited on another's lock reads the table the other
/// committed (the catalog's first read in a transaction takes in what
/// others committed to it), where a name looked up before the wait could
/// still answer that there is none.
pub(crate) fn ledger_made() -> SelectStatement {
    let ledger = Query::select()
        .expr(literal(1))
        .from((PgTables::Schema, PgTables::Table))
        .and_where(Expr::col(PgTables::Schemaname).eq(Expr::cust("current_schema()")))
        .and_where(Expr::col(PgTables::Tablename).eq("_sqlx_migrations"))
        .to_owned();
    Query::select().expr(Expr::exists(ledger)).to_owned()
}

/// Rows `(version, description, installed_on, success, checksum,
/// execution_time)`: sqlx's ledger, in version order, its install time in
/// microseconds since the epoch.
pub(crate) fn ledger() -> SelectStatement {
    Query::select()
        .columns([SqlxMigrations::Version, SqlxMigrations::Description])
        .expr(Expr::cust(
            "(extract(epoch from installed_on) * 1000000)::bigint",
        ))
        .columns([
            SqlxMigrations::Success,
            SqlxMigrations::Checksum,
            SqlxMigrations::ExecutionTime,
        ])
        .from(SqlxMigrations::Table)
        .order_by(SqlxMigrations::Version, Order::Asc)
        .to_owned()
}

/// The key of the advisory lock migrators take turns under: the ASCII
/// bytes of "angzarrp".
pub(crate) const MIGRATION_LOCK: i64 = 0x616e_677a_6172_7270;

/// Wait for, and take until the transaction ends, the migrators' lock.
pub(crate) fn migration_lock() -> SelectStatement {
    Query::select()
        .expr(Func::cust("pg_advisory_xact_lock").arg(MIGRATION_LOCK))
        .to_owned()
}

/// Move the letters' id past every id held: an import lands its letters
/// under their own ids, and a letter kept after it takes one above them.
pub(crate) fn letter_ids_past_held() -> SelectStatement {
    let held = Query::select()
        .expr(Func::coalesce([
            Func::max(Expr::col(crate::schema::DeadLetters::Id)).into(),
            literal(0),
        ]))
        .from(crate::schema::DeadLetters::Table)
        .to_owned();
    Query::select()
        .expr(
            Func::cust("setval")
                .arg(
                    Func::cust("pg_get_serial_sequence")
                        .arg("dead_letters")
                        .arg("id"),
                )
                .arg(scalar(held).add(1))
                .arg(false),
        )
        .to_owned()
}

#[cfg(test)]
#[path = "statements.test.rs"]
mod tests;

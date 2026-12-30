//! What a store whose database others can open is held to, whatever they do to its
//! rows: a stream keeps no hole, whoever inserts; damage is told as damage, and
//! where it is; a delete that fails takes nothing with it; and a delete and a write
//! under way at one time land one after the other.
//!
//! A check reaches the rows past the store by a fixture ([`RowsFixture`]) that knows
//! the database. The tables and columns are named as every SQL store names them
//! (angzarr-store-sql). A store whose rows nobody else can reach
//! ([`MemoryStore`](crate::memory::MemoryStore)) runs the races alone
//! ([`RaceFixture`]).

use std::future::Future;

use prost::Message;

#[cfg(feature = "delete")]
use super::{
    append, command, conflict, covers, deleting, main_stream, page, put_snapshot, snapshot,
};
#[cfg(not(feature = "delete"))]
use super::{append, main_stream, page};
use super::{at, edition_stream, fails, put_failure};
use crate::error::{Arg, Cause, StoreError};
use crate::runtime_store::{RuntimeStore, Suspended, Suspension};
#[cfg(feature = "delete")]
use crate::send::MaybeSend;
use crate::store::{DeadLetterStore, EventStore, Import, ImportRow, Store};
#[cfg(feature = "delete")]
use crate::store::{Delete, ListStreams, SnapshotStore};
use crate::stream::StreamRef;
use crate::tombstone;

/// A value put into a stored row in place of the store's own.
#[derive(Clone, Copy, PartialEq, Debug)]
pub enum Value {
    Bytes(&'static [u8]),
    Text(&'static str),
    Number(i64),
}

/// Stores, and a way to their rows past them, as whoever opens the database has.
pub trait RowsFixture {
    type Store: Store;
    /// Where a store's rows are, as the fixture reaches them.
    type Location;

    /// A new, empty store, and where its rows are.
    fn store(&self) -> impl Future<Output = (Self::Location, Self::Store)>;

    /// Insert `events` of `stream`, each its sequence and its page's bytes, by one
    /// statement and in the order given: whether the database took them.
    fn insert(
        &self,
        at: &Self::Location,
        stream: StreamRef<'_>,
        events: &[(u64, Vec<u8>)],
    ) -> impl Future<Output = bool>;

    /// Take away the event at `sequence` of every stream.
    fn remove(&self, at: &Self::Location, sequence: u64) -> impl Future<Output = ()>;

    /// Put `value` in `column` of every row of `table`: whether the database took it,
    /// as one whose columns have types or checks need not.
    fn damage(
        &self,
        at: &Self::Location,
        table: &str,
        column: &str,
        value: Value,
    ) -> impl Future<Output = bool>;

    /// From now on the database refuses to delete a snapshot.
    fn keep_snapshots(&self, at: &Self::Location) -> impl Future<Output = ()>;
}

/// Whether the database at `at` took the events `sequences` of `stream`.
async fn takes<F: RowsFixture>(
    rows: &F,
    at: &F::Location,
    stream: StreamRef<'_>,
    sequences: &[u64],
) -> bool {
    let events: Vec<_> = (sequences.iter())
        .map(|sequence| (*sequence, page(*sequence, 1).encode_to_vec()))
        .collect();
    rows.insert(at, stream, &events).await
}

/// The sequences that `stream` holds, as `store` reads it.
async fn held<S: Store>(store: &S, stream: StreamRef<'_>) -> Vec<u64> {
    let read = store.read(stream, 0, None).await.expect("reads");
    (read.pages.iter())
        .map(|page| page.plain_sequence())
        .collect()
}

/// Why: a gap is a lost event to every reader that counts on a stream's sequences
/// running on (a projector's position, a replay's head). A row skipping a sequence is
/// refused by the database, whoever writes it.
pub async fn a_row_skipping_a_sequence_is_refused<F: RowsFixture>(rows: F) {
    let (at, store) = rows.store().await;
    let s = main_stream("tasks", 1);
    assert!(takes(&rows, &at, s, &[0, 1]).await, "a stream from 0");
    assert!(!takes(&rows, &at, s, &[3]).await, "a gap after 1");
    assert!(takes(&rows, &at, s, &[2]).await, "the next");
    assert_eq!(held(&store, s).await, [0, 1, 2]);
}

/// Why: rows of one write landing out of order would let a reader see a later event
/// before the one it follows. A statement putting a stream's rows out of order is
/// refused whole: nothing of it lands.
pub async fn rows_out_of_order_are_refused_whole<F: RowsFixture>(rows: F) {
    let (at, store) = rows.store().await;
    let s = main_stream("tasks", 1);
    assert!(takes(&rows, &at, s, &[0]).await);
    assert!(!takes(&rows, &at, s, &[2, 1]).await, "2 before 1");
    assert_eq!(held(&store, s).await, [0], "nothing of it landed");
}

/// Why: a row put back into a hole below the head (left by a delete) would rewrite
/// history a reader has already passed. Only the head grows.
pub async fn a_row_into_a_hole_below_the_head_is_refused<F: RowsFixture>(rows: F) {
    let (at, store) = rows.store().await;
    let s = main_stream("tasks", 1);
    assert!(takes(&rows, &at, s, &[0, 1, 2, 3]).await);
    rows.remove(&at, 1).await;
    assert!(!takes(&rows, &at, s, &[1]).await, "into the hole at 1");
    assert!(takes(&rows, &at, s, &[4]).await, "at the head");
    assert_eq!(held(&store, s).await, [0, 2, 3, 4]);
}

/// Why: a stream begins at 0; a first row anywhere else is a stream whose earlier
/// events never were.
pub async fn a_first_row_anywhere_but_zero_is_refused<F: RowsFixture>(rows: F) {
    let (at, store) = rows.store().await;
    let s = main_stream("tasks", 1);
    assert!(!takes(&rows, &at, s, &[1]).await, "a first row at 1");
    assert!(takes(&rows, &at, s, &[0]).await);
    assert_eq!(held(&store, s).await, [0]);
}

/// Why: an edition's stream runs on by its own rows, not by main's of the same root.
pub async fn an_editions_stream_runs_on_by_its_own_rows<F: RowsFixture>(rows: F) {
    let (at, store) = rows.store().await;
    let edition = edition_stream("tasks", 1, "x");
    assert!(takes(&rows, &at, main_stream("tasks", 1), &[0, 1, 2]).await);
    assert!(takes(&rows, &at, edition, &[0, 1]).await, "its own from 0");
    assert!(!takes(&rows, &at, edition, &[3]).await, "a gap");
    assert_eq!(held(&store, edition).await, [0, 1]);
}

/// Why: an import's rows go past the rule, since what a delete left does not begin at
/// 0. Were it still so after an import, one that landed or one refused halfway, any
/// later writer could leave a hole.
pub async fn a_gap_is_refused_after_an_import<F>(rows: F)
where
    F: RowsFixture<Store: Import>,
{
    let (at, store) = rows.store().await;
    let s = main_stream("tasks", 1);
    let deleted = |sequences: &[u64]| -> Vec<ImportRow> {
        (sequences.iter())
            .map(|at| ImportRow::Page {
                stream: s.to_cover(),
                page: Box::new(tombstone::page(*at, Default::default())),
            })
            .collect()
    };
    store.import(&deleted(&[3, 4])).await.expect("lands");
    let again = store.import(&deleted(&[0])).await;
    assert_eq!(again, Err(StoreError::ImportTargetNotEmpty));
    assert!(!takes(&rows, &at, s, &[6]).await, "a gap after 4");
    assert_eq!(held(&store, s).await, [3, 4]);
}

/// Why: an event that does not decode is told as one, naming it, for an operator to
/// find; no other stream is worse for it.
pub async fn a_damaged_event_is_unreadable_and_named<F: RowsFixture>(rows: F) {
    let (at, store) = rows.store().await;
    let (s, other) = (main_stream("tasks", 1), main_stream("tasks", 2));
    append(&store, s, 0, &[page(0, 1)]).await.expect("lands");
    let damaged = rows.damage(&at, "events", "page", Value::Bytes(b"\xff"));
    assert!(damaged.await, "bytes for bytes");
    append(&store, other, 0, &[page(0, 1)])
        .await
        .expect("lands beside it");
    let read = store.read(s, 0, None).await;
    let Err(StoreError::Unreadable {
        stream, sequence, ..
    }) = &read
    else {
        panic!("unreadable: {read:?}");
    };
    assert_eq!((&**stream, *sequence), (&s.to_cover(), 0));
    assert_eq!(held(&store, other).await, [0]);
}

/// What a store with one dead letter, on [`stopped`], answers for it once `value` is
/// in `column` of its row; none where the database does not take it.
async fn read_damaged<F>(rows: &F, column: &str, value: Value) -> Option<StoreError>
where
    F: RowsFixture<Store: DeadLetterStore>,
{
    let (at, store) = rows.store().await;
    let failure = fails(stopped(), 0, 1, 1);
    let put = put_failure(&store, "wallet", &failure).await;
    put.expect("kept");
    if !rows.damage(&at, "dead_letters", column, value).await {
        return None;
    }
    let listed = store.letters(None, None, None, 9).await;
    Some(listed.expect_err(column))
}

/// The stream that `wallet` has stopped on.
fn stopped() -> StreamRef<'static> {
    main_stream("tasks", 1)
}

/// The column that `cause` says is damaged.
fn damaged_column(cause: &Cause) -> Option<&str> {
    (cause.args.iter()).find_map(|(name, arg)| match arg {
        Arg::Str(column) if *name == "column" => Some(column.as_str()),
        _ => None,
    })
}

/// A stored letter that does not decode is the port's `DeadLetterUnreadable`, naming
/// its stream and the column: never an empty answer, nor one with a value made up for
/// the damaged one, which an operator would act on, nor a store that is away, which he
/// would wait for.
pub async fn an_undecodable_dead_letter_is_unreadable<F>(rows: F)
where
    F: RowsFixture<Store: DeadLetterStore>,
{
    use Value::{Bytes, Number, Text};
    let mut taken = 0;
    for (column, value) in [
        ("event", Bytes(b"\xff")),
        // An event without a sequence.
        ("event", Bytes(b"")),
        ("event", Number(7)),
        ("first_at", Bytes(b"\xff")),
        ("latest_at", Text("now")),
        ("latest_why", Bytes(b"\xff")),
        ("handler", Bytes(b"\xff")),
        ("handler_kind", Number(0)),
        ("handler_kind", Number(99)),
        ("handler_kind", Number(1 << 40)),
        ("handler_kind", Text("policy")),
        ("first_why_kind", Text("refusal")),
        ("latest_why_kind", Text("refusal")),
        ("latest_why_kind", Bytes(b"\xff")),
        ("failures", Number(1 << 32)),
        ("id", Number(-1)),
    ] {
        let Some(refused) = read_damaged(&rows, column, value).await else {
            continue;
        };
        taken += 1;
        let StoreError::DeadLetterUnreadable { stream, reason } = &refused else {
            panic!("{column} {value:?}: {refused:?}");
        };
        assert_eq!(**stream, stopped().to_cover(), "{column} {value:?}");
        assert_eq!(damaged_column(reason), Some(column), "{value:?}");
    }
    assert!(taken > 0, "a database that takes none of these has no case");
}

/// Why: where the damage is in what names its stream, there is no stream to name; it
/// is damage all the same, not a store that is away.
pub async fn a_dead_letter_whose_streams_name_is_damaged_is_damage<F>(rows: F)
where
    F: RowsFixture<Store: DeadLetterStore>,
{
    let mut taken = 0;
    for (column, value) in [
        ("domain", Value::Bytes(b"\xff")),
        ("edition", Value::Bytes(b"\xff")),
        ("root", Value::Number(7)),
        ("root", Value::Bytes(b"\x07")),
    ] {
        let Some(refused) = read_damaged(&rows, column, value).await else {
            continue;
        };
        taken += 1;
        let StoreError::Damaged { cause } = &refused else {
            panic!("{column} {value:?}: {refused:?}");
        };
        match value {
            // Of the right type and the wrong length.
            Value::Bytes(root) if column == "root" => {
                let length = ("length", Arg::Uint(root.len() as u64));
                assert_eq!(cause.args, [length], "{refused:?}");
            }
            _ => assert_eq!(damaged_column(cause), Some(column), "{value:?}"),
        }
    }
    assert!(taken > 0, "a database that takes none of these has no case");
}

/// Why: a root that is neither none nor sixteen bytes is damage, and so is an edition
/// of the whole aggregate, which no suspension holds: neither is a suspension of some
/// other scope, so each is refused as the store's other stored roots are, never read
/// as the whole aggregate.
pub async fn a_stored_scope_that_is_no_suspensions_is_refused<F>(rows: F)
where
    F: RowsFixture<Store: RuntimeStore>,
{
    for (stream, root) in [
        (main_stream("order", 1), &b"\x01\x02"[..]),
        (edition_stream("order", 1, "what-if"), b""),
    ] {
        let (at, store) = rows.store().await;
        suspended(&store, &Suspension::of_stream(stream, "summary")).await;
        let damaged = rows.damage(&at, "runtime_state", "root", Value::Bytes(root));
        assert!(damaged.await, "bytes for bytes");
        let read = store.suspensions("summary").await;
        let Err(StoreError::Damaged { cause }) = &read else {
            panic!("{root:?}: {read:?}");
        };
        let length = ("length", Arg::Uint(root.len() as u64));
        assert_eq!(cause.args, [length], "{read:?}");
    }
}

/// Why: when a suspension began is told to an operator; one that does not decode is
/// damage, never told as the epoch.
pub async fn a_stored_instant_that_does_not_decode_is_refused<F>(rows: F)
where
    F: RowsFixture<Store: RuntimeStore>,
{
    let (at, store) = rows.store().await;
    suspended(&store, &Suspension::of_handler("summary")).await;
    let damaged = rows.damage(&at, "runtime_state", "since", Value::Bytes(b"\xff"));
    assert!(damaged.await, "bytes for bytes");
    let read = store.suspensions("summary").await;
    assert!(matches!(read, Err(StoreError::Damaged { .. })), "{read:?}");
}

/// `suspension` put in place.
async fn suspended<S: RuntimeStore>(store: &S, suspension: &Suspension) {
    let suspended = Suspended {
        suspension: suspension.clone(),
        since: at(7),
    };
    store.suspend(&suspended).await.expect("put in place");
}

/// Why (C-1220): the listing reads no event, so an event that is damaged keeps no
/// reader from seeing which streams there are, its own among them; and one whose only
/// event it is is told from a deleted one all the same.
#[cfg(feature = "delete")]
pub async fn a_damaged_event_keeps_no_stream_out_of_the_listing<F>(rows: F)
where
    F: RowsFixture<Store: ListStreams + Delete>,
{
    let (at, store) = rows.store().await;
    for (root, events) in [(1, 1), (2, 1), (3, 2), (4, 2)] {
        let pages: Vec<_> = (0..events).map(|at| page(at, 1)).collect();
        let written = append(&store, main_stream("tasks", root), 0, &pages).await;
        written.expect("lands");
    }
    let deleted = store
        .delete(main_stream("tasks", 4), 2, &deleting(), &[])
        .await;
    deleted.expect("deleted");
    let damaged = rows.damage(&at, "events", "page", Value::Bytes(b"\xff"));
    assert!(damaged.await, "bytes for bytes");
    let listed = [(1, 1), (2, 1), (3, 2)];
    let listed = listed.map(|(root, head)| (main_stream("tasks", root).to_cover(), head));
    assert_eq!(store.list_streams(None).await, Ok(listed.to_vec()));
}

/// Why: a delete takes rows of several kinds, and one that the database refuses must
/// not leave a stream with some of them gone. The database here refuses the snapshot,
/// whatever the delete has taken before it.
#[cfg(feature = "delete")]
pub async fn a_delete_that_fails_part_way_deletes_nothing<F>(rows: F)
where
    F: RowsFixture<Store: Delete>,
{
    let (at, store) = rows.store().await;
    let s = main_stream("tasks", 1);
    let written = [page(0, 1), page(1, 2)];
    append(&store, s, 0, &written).await.expect("lands");
    let kept = put_snapshot(&store, s, &snapshot(1, "v1")).await;
    kept.expect("kept");
    rows.keep_snapshots(&at).await;
    let deleted = store.delete(s, 2, &deleting(), &[]).await;
    assert!(deleted.is_err(), "{deleted:?}");
    let read = store.read(s, 0, None).await.expect("reads");
    assert_eq!(read.pages, written);
    let found = store.find_command(s, command(2)).await;
    assert_eq!(found, Ok(vec![page(1, 2)]), "its command ids");
    let snapshot = Ok(Some(snapshot(1, "v1")));
    assert_eq!(store.read_snapshot(s).await, snapshot);
    assert_eq!(store.covers("tasks").await, Ok(covers(&[s])));
}

/// One store and two calls to it, the second made while the first is under way.
#[cfg(feature = "delete")]
pub trait RaceFixture {
    type Store: Store + Delete + 'static;

    /// A handle on the fixture's one store.
    fn store(&self) -> impl Future<Output = Self::Store>;

    /// What `first` and `second` answer, each on a handle of its own: `first` has done
    /// its work and not committed it when `second` begins, where the store lets two be
    /// under way at once; else one after the other.
    fn race<A, B, FA, FB>(
        &self,
        first: impl FnOnce(Self::Store) -> FA,
        second: impl FnOnce(Self::Store) -> FB,
    ) -> impl Future<Output = (A, B)>
    where
        A: MaybeSend + 'static,
        B: MaybeSend + 'static,
        FA: Future<Output = A> + MaybeSend + 'static,
        FB: Future<Output = B> + MaybeSend + 'static;
}

/// Why (14.43): a delete cannot land inside a write. Issued while one is under way, at
/// the head its caller read before it, the delete finds the stream grown and is
/// refused, deleting nothing: the head is checked in the delete's own step, not before.
#[cfg(feature = "delete")]
pub async fn a_delete_racing_an_append_is_refused<F: RaceFixture>(races: F) {
    let store = races.store().await;
    let s = main_stream("tasks", 1);
    append(&store, s, 0, &[page(0, 1)]).await.expect("lands");
    let (appended, deleted) = races
        .race(
            move |store| async move { append(&store, s, 1, &[page(1, 2)]).await },
            move |store| async move { store.delete(s, 1, &deleting(), &[]).await },
        )
        .await;
    assert_eq!(appended, Ok(2));
    assert_eq!(deleted, Err(conflict(s, 1, 2)), "its read is stale");
    let read = store.read(s, 0, None).await.expect("reads");
    assert_eq!(read.pages, [page(0, 1), page(1, 2)], "nothing deleted");
    let again = store.delete(s, 2, &deleting(), &[]).await;
    assert_eq!(again, Ok(2), "read again, deleted");
}

/// Why: a write cannot land inside a delete, nor on what the delete has closed. Issued
/// while one is under way, at the head its caller read before it, the write is refused
/// by the head the delete left; decided again there, it lands after the tombstone.
#[cfg(feature = "delete")]
pub async fn an_append_racing_a_delete_lands_after_its_tombstone<F: RaceFixture>(races: F) {
    let store = races.store().await;
    let s = main_stream("tasks", 1);
    let before = [page(0, 1), page(1, 1)];
    append(&store, s, 0, &before).await.expect("lands");
    let (deleted, appended) = races
        .race(
            move |store| async move { store.delete(s, 2, &deleting(), &[]).await },
            move |store| async move { append(&store, s, 2, &[page(2, 2)]).await },
        )
        .await;
    assert_eq!(deleted, Ok(2));
    assert_eq!(appended, Err(conflict(s, 2, 3)));
    let again = append(&store, s, 3, &[page(3, 2)]).await;
    assert_eq!(again, Ok(4), "decided again");
    let read = store.read(s, 0, None).await.expect("reads");
    assert_eq!(read.pages, [tombstone::page(2, deleting()), page(3, 2)]);
}

//! The conformance suite: what every backend must do, as checks a backend's
//! own tests run, one test per check: the base ports' sections, and one for each
//! opt-in capability.
//!
//! **Shape.**
//! - Each check is a `pub async fn` taking a fresh, EMPTY store (or, in a
//!   pair section, two handles `(a, b)` on one fresh store) and panicking,
//!   naming what failed. Pages are opaque to a store: the checks write their own.
//! - The checks are generic over the one trait set, so they run on any
//!   backend under the caller's runtime.
//! - [`store_contract!`](crate::store_contract) stamps one test per check of
//!   a section.
//! - Every check is proven able to fail: `tests/it/meta.rs` runs it on a store
//!   broken on purpose and requires it to catch the bug.
//!
//! **Sections** (a backend runs those whose capabilities it has).
//!
//! | Section | Needs | Takes |
//! |---|---|---|
//! | `base` | [`Store`] | a store |
//! | `callers_time` (a reactor's start is over by [`Start::now`]: a store with no clock of its own) | [`Store`] | a store |
//! | `delete` | [`Delete`] | a store |
//! | `delete_not_enabled` | [`Delete`], a store built without its `delete` feature | a store |
//! | `shared_handles` | [`Store`] | two handles |
//! | `shared_handles_read` | [`ReadStore`] | two handles |
//! | `shared_handles_read_delete` | [`ReadStore`], [`Delete`] | two handles |
//! | `shared_handles_watch` | [`Watch`] | two handles |
//! | `shared_handles_notify` | [`CommitNotify`] | two handles |
//! | `read_one_handle` | [`ReadStore`] | a store |
//! | `read_one_handle_delete` | [`ReadStore`], [`Delete`] | a store |
//! | `watch` (one handle's token moves when it commits) | [`Watch`] | a store |
//! | `notify` (a commit wakes a wait armed before it) | [`CommitNotify`] | a store |
//! | `follow` (a commit is handed over as the streams it wrote) | [`CommitNotify`] | a store |
//! | `follow_delete` | [`CommitNotify`], [`Delete`] | a store |
//! | `follow_letters` | [`CommitNotify`], [`DeadLetterStore`] | a store |
//! | `follow_import` | [`CommitNotify`], [`Import`] | a store |
//! | `until_time` | [`ReadUntilTime`] | a store |
//! | `list_streams` | [`ListStreams`] | a store |
//! | `list_streams_delete` | [`ListStreams`], [`Delete`] | a store |
//! | `processed` | [`Processed`] | a store |
//! | `processed_delete` | [`Processed`], [`Delete`] | a store |
//! | `dead_letters` | [`DeadLetterStore`] | a store |
//! | `dead_letters_watch` | [`DeadLetterStore`], [`Watch`] | a store |
//! | `dead_letters_delete` | [`DeadLetterStore`], [`Delete`] | a store |
//! | `buffer` (an ingester's facts) | [`Buffer`](crate::buffer::Buffer), [`DeadLetterStore`] | a store |
//! | `shared_handles_buffer` | [`Buffer`](crate::buffer::Buffer) | two handles |
//! | `buffer_export_import` | [`Buffer`](crate::buffer::Buffer), [`Import`], [`Export`] | a store |
//! | `export` | [`Export`] | a store |
//! | `export_delete` | [`Export`], [`Delete`] | a store |
//! | `shared_handles_export` | [`Export`] | two handles |
//! | `export_dead_letters` | [`Export`], [`DeadLetterStore`] | a store |
//! | `export_every_kind` | [`Export`], [`DeadLetterStore`] | a store |
//! | `import` | [`Import`] | a store |
//! | `import_watch` | [`Import`], [`Watch`] | a store |
//! | `export_import` | [`Import`], [`Export`], [`DeadLetterStore`] | a store |
//! | `rows` (a stream keeps no hole, whoever inserts, and a damaged event is told) | [`Store`], a database that others can open | a [`RowsFixture`] |
//! | `rows_import` | [`Import`], the same | a [`RowsFixture`] |
//! | `rows_dead_letters` | [`DeadLetterStore`], the same | a [`RowsFixture`] |
//! | `rows_suspensions` | [`RuntimeStore`](crate::RuntimeStore), the same | a [`RowsFixture`] |
//! | `rows_delete` | [`Delete`], the same | a [`RowsFixture`] |
//! | `rows_list_streams_delete` | [`ListStreams`], [`Delete`], the same | a [`RowsFixture`] |
//! | `races_delete` (a delete and a write under way at one time) | [`Delete`] | a [`RaceFixture`] |
//! | `migrations` | [`Migrations`] | an opened store |
//! | `backup` | [`Migrations`], [`Backup`] | a [`BackupFixture`] |
//! | `migrate_on_open` | [`Migrations`] | an [`OpenFixture`] |
//! | `migrate_to` | [`Migrations`], a build whose top migrations are reversible above one that is not | an [`OpenFixture`] |
//! | `migrate_on_open_backup` | [`Migrations`], [`Backup`] | an [`OpenBackupFixture`] |
//!
//!
//! **The shared-handles capability.** Every section that takes two handles
//! `(a, b)` is the capability's: a commit through one handle must be seen
//! through the other (a race on one stream is decided between them, a
//! change token moves when the other commits, a read unit begun on one
//! keeps its moment while the other writes). A store whose handles are
//! copies of one in-process object, or whose handles otherwise share
//! nothing, cannot pass them honestly and is otherwise a valid store: it
//! runs the `base` section and the one-handle sections, and leaves the
//! `shared_handles*` sections out, which says exactly what it provides. A
//! store whose handles reach one durable store from several handles or
//! processes runs them all. The capability's checks are listed in
//! [`SHARED_HANDLES`].
//!
//! **What a store with one handle is held to.** The same properties on ONE
//! handle (or clones of it) are not the capability: `read_one_handle` and
//! `read_one_handle_delete` check that a read unit keeps its moment (its
//! reads, heads and snapshots, a stream deleted after it began) while the same handle commits afterwards; `watch`
//! checks that a handle's change token moves when that handle commits. They
//! need the opt-in traits ([`ReadStore`], [`Delete`], [`Watch`]), so they are
//! sections beside the bare base form, not in it (a store without those
//! traits runs the base).
//!
//! The export's single-moment check is the capability's too
//! (`shared_handles_export`): it reads through one handle while a write
//! lands through the other, and holds the export to a moment only if that
//! write is seen through the first. The other `export*` sections take one
//! store and are not the capability.
//!
//! The capability is a choice of section at the call site, not a runtime
//! flag.
//!
//! Every open migrates (the owner's ruling): reading and writing both
//! run what is pending before they serve, and refuse a store newer than
//! the build, dirty, or changed, untouched. Opening is the adapter's, and
//! a store at another build's level is one only the adapter can make, so
//! the last two sections take a fixture: it makes such stores at places of
//! its own, opens them as the adapter does (a backend runs the section
//! once per open), and reads a ledger without opening. A backend with no
//! schema (`MemoryStore`) runs `migrations` and `backup` alone.

use std::future::Future;
use std::num::NonZeroU32;
use std::ops::Range;
use std::sync::Arc;

use crate::time::{SignedDuration, Timestamp, WireTime};
use angzarr_proto::ids::external_fact_id;
use angzarr_proto::uuid::Uuid;
use angzarr_proto::v1::event_meta::Causation;
use angzarr_proto::v1::{command_cause, fact_cause};
use angzarr_proto::v1::{
    event_page, ClientCause, CommandCause, ComponentKind, Cover, Diagnostic, DiagnosticList,
    EventMeta, EventPage, EventRef, FactCause, FactOrigin, RequestCause, Sequence, Snapshot,
};
use angzarr_proto::Any;
use prost::Message;

use crate::error::StoreError;
use crate::migrate::{latest, AppliedMigration, Backup, Migration, MigrationStatus, Migrations};
use crate::notify::{CommitNotify, Follower, Touched};
use crate::runtime_store::Suspended;
use crate::store::Delete;
use crate::store::{
    Append, Begun, DeadLetterStore, EventStore, Export, ExportRow, FailedEvent, Import, ImportRow,
    Imported, Letter, LetterFailure, LetterId, ListStreams, Mark, PositionStore, Processed,
    ReadStore, ReadUnit, ReadUntilTime, SeenFact, Start, Started, Store, Watch, Write, Written,
};
use crate::stream::{PositionKey, StreamRef};
#[cfg(feature = "delete")]
use crate::tombstone;
use crate::trace::{brought, TraceContext};

#[path = "buffer_contract.rs"]
mod buffer;
pub use buffer::*;
#[path = "outbox_contract.rs"]
mod outbox;
#[path = "runtime_store_contract.rs"]
pub mod runtime_store;
pub use outbox::*;
#[path = "rows_contract.rs"]
mod rows;
pub use rows::*;

// ------------------------------------------------------------- the fixtures

/// The instant `page(sequence, _)` records.
pub fn at(sequence: u64) -> Timestamp {
    Timestamp::constant(sequence as i64, 0)
}

/// Command `n`'s id (and correlation `n`'s).
pub fn command(n: u8) -> Uuid {
    Uuid::from_bytes([n; 16])
}

/// `aggregate`'s stream `n` on the main timeline.
pub fn main_stream(aggregate: &'static str, n: u8) -> StreamRef<'static> {
    StreamRef::main(aggregate, Uuid::from_bytes([n; 16]))
}

/// `aggregate`'s stream `n` in `edition`.
pub fn edition_stream(aggregate: &'static str, n: u8, edition: &'static str) -> StreamRef<'static> {
    StreamRef::in_edition(aggregate, edition, Uuid::from_bytes([n; 16]))
}

/// An event's cause when command `id` produced it.
fn by_command(id: Uuid) -> Causation {
    Causation::Command(CommandCause {
        command_id: Some(id.into()),
        provenance: Some(command_cause::Provenance::Client(ClientCause {})),
    })
}

/// An event's cause when the fact `id` from `external_id` produced it.
fn by_fact(id: Uuid, external_id: &str, description: &str) -> Causation {
    Causation::Fact(FactCause {
        fact_id: Some(id.into()),
        provenance: Some(fact_cause::Provenance::External(FactOrigin {
            external_id: external_id.to_string(),
            description: description.to_string(),
        })),
    })
}

/// The event at `sequence`, produced by command `n`.
pub fn page(sequence: u64, n: u8) -> EventPage {
    stamped(sequence, by_command(command(n)), 0xC0)
}

/// The event at `sequence`, produced by command `n`, in correlation `c`.
pub fn correlated(sequence: u64, n: u8, c: u8) -> EventPage {
    stamped(sequence, by_command(command(n)), c)
}

/// What a delete by a person's request `0xDE` stamps on the tombstone it leaves.
pub fn deleting() -> EventMeta {
    EventMeta {
        causation: Some(Causation::Request(RequestCause {
            request_id: Some(command(0xDE).into()),
        })),
        correlation_id: Some(command(0xC0).into()),
        recorded_at: Some(WireTime::of(at(0xDE))),
        program_version: String::new(),
    }
}

/// A snapshot after event `sequence`, under `program_version`.
pub fn snapshot(sequence: u64, program_version: &str) -> Snapshot {
    Snapshot {
        sequence: Some(Sequence::at(sequence)),
        state: Some(Any {
            type_url: "/angzarr.contract.v1.State".to_string(),
            value: sequence.to_be_bytes().to_vec().into(),
        }),
        program_version: program_version.to_string(),
        serialization: None,
    }
}

/// The id a fact with `external_id` deduplicates under: its derived
/// fact id (`angzarr_proto::ids::external_fact_id`).
pub fn fact_id(external_id: &str) -> Uuid {
    Uuid::try_from(&external_fact_id(external_id)).expect("a derived id is 16 bytes")
}

/// The event at `sequence` produced by the fact `external_id`: caused by
/// the fact's id, its origin copied (decision 14.102).
pub fn fact_page(sequence: u64, external_id: &str) -> EventPage {
    stamped(
        sequence,
        by_fact(fact_id(external_id), external_id, "contract"),
        0xC0,
    )
}

/// The event at `sequence` recording a refusal fact (14.31): its id IS
/// the refused command's `command_id` (no derivation), the origin its
/// destination derives naming that id's canonical text, addressed to the
/// exact stream of the policy's triggering event.
pub fn refusal_page(sequence: u64, refused: Uuid) -> EventPage {
    let mut page = stamped(
        sequence,
        by_fact(refused, &refused.to_string(), "refusal"),
        0xC0,
    );
    page.body = Some(event_page::Body::Event(Any {
        type_url: "/angzarr.contract.v1.RefusalFact".to_string(),
        value: Default::default(),
    }));
    page
}

fn stamped(sequence: u64, causation: Causation, correlation: u8) -> EventPage {
    EventPage {
        body: Some(event_page::Body::Event(Any {
            type_url: "/angzarr.contract.v1.Page".to_string(),
            value: sequence.to_be_bytes().to_vec().into(),
        })),
        meta: Some(EventMeta {
            causation: Some(causation),
            correlation_id: Some(command(correlation).into()),
            recorded_at: Some(WireTime::of(at(sequence))),
            program_version: "v1".to_string(),
        }),
        sequence: Some(Sequence::at(sequence)),
        serialization: None,
    }
}

fn covers(streams: &[StreamRef<'_>]) -> Vec<Cover> {
    streams.iter().map(StreamRef::to_cover).collect()
}

fn conflict(stream: StreamRef<'_>, expected: u64, actual: u64) -> StoreError {
    StoreError::conflict(stream, expected, actual)
}

fn key<'a>(handler: &'a str, stream: StreamRef<'a>) -> PositionKey<'a> {
    PositionKey { handler, stream }
}

/// Write `pages` to `stream` at `expected`, and nothing else: the stream's
/// new length.
pub async fn append<S: EventStore>(
    store: &S,
    stream: StreamRef<'_>,
    expected: u64,
    pages: &[EventPage],
) -> Result<u64, StoreError> {
    let written = (store.write(Write::append(stream.aggregate, stream, expected, pages))).await?;
    Ok(written
        .next_sequence
        .expect("a write to a stream answers its length"))
}

/// Move `key`'s position to `next` from where it stands, and nothing else
/// (a projector's step): its handler's write, conditional on the position
/// it reads first.
pub async fn put<S: Store>(store: &S, key: PositionKey<'_>, next: u64) -> Result<(), StoreError> {
    let expected = next_of(store, key).await?;
    let marks = [mark(key, expected, next)];
    (store.write(Write::marks(key.handler, &marks)).await).map(|_| ())
}

/// [`append`], the write carrying `snapshot` of the stream.
async fn append_with<S: EventStore>(
    store: &S,
    stream: StreamRef<'_>,
    expected: u64,
    pages: &[EventPage],
    snapshot: &Snapshot,
) -> Result<Written, StoreError> {
    let events = Append {
        stream,
        expected,
        pages,
        snapshot: Some(snapshot),
        hearers: &[],
    };
    let write = Write {
        events: Some(events),
        ..Write::by(stream.aggregate)
    };
    store.write(write).await
}

/// `snapshot` kept for `stream` with no event of its own: an append of no
/// page at the stream's head carrying it. How a test puts a snapshot where
/// it needs one, a store having no write of a snapshot alone.
pub async fn put_snapshot<S: EventStore>(
    store: &S,
    stream: StreamRef<'_>,
    snapshot: &Snapshot,
) -> Result<(), StoreError> {
    let head = store.head(stream).await?.next_sequence;
    let written = append_with(store, stream, head, &[], snapshot).await;
    written.map(drop)
}

/// Where `key`'s handler is on its stream.
async fn next_of<S: PositionStore>(store: &S, key: PositionKey<'_>) -> Result<u64, StoreError> {
    store.position(key).await
}

/// Whether a compensation is noted where `key`'s handler stands, which is where its
/// position says.
async fn noted<S: PositionStore>(store: &S, key: PositionKey<'_>) -> Result<bool, StoreError> {
    let standing = store.standing(key).await?;
    assert_eq!(standing.position, store.position(key).await?);
    Ok(standing.compensates)
}

/// `key`'s handler's mark on its stream, from `expected` to `next`.
pub fn mark(key: PositionKey<'_>, expected: u64, next: u64) -> Mark<'_> {
    Mark {
        stream: key.stream,
        expected,
        next,
    }
}

/// Why an event failed, `n` of its why and its instant.
pub fn cause(n: u8) -> LetterFailure {
    let args = [("n".to_string(), n.to_string())];
    LetterFailure {
        at: at(u64::from(n)),
        reasons: DiagnosticList {
            items: vec![Diagnostic::with_text_args("shop-refused", args)],
        },
    }
}

/// A failure of some handler on the event at `position` of `stream`, in
/// these tests' own form.
#[derive(Clone, Debug)]
pub struct Fails {
    pub stream: StreamRef<'static>,
    pub position: u64,
    pub event: EventPage,
    pub failure: LetterFailure,
    /// [`FailedEvent::counts`].
    pub counts: Option<NonZeroU32>,
    /// [`FailedEvent::behind`].
    pub behind: bool,
}

/// A failure on the event at `position` of `stream`, for [`cause`] `n`.
pub fn fails(stream: StreamRef<'static>, position: u64, n: u8) -> Fails {
    Fails {
        stream,
        position,
        event: page(position, 1),
        failure: cause(n),
        counts: None,
        behind: false,
    }
}

impl Fails {
    /// It, counting towards suspending its handler at `limit` streams.
    pub fn counting(self, limit: u32) -> Fails {
        Fails {
            counts: Some(NonZeroU32::new(limit).expect("a limit")),
            ..self
        }
    }

    /// It, of a handler that goes on past the event.
    pub fn behind(self) -> Fails {
        Fails {
            behind: true,
            ..self
        }
    }

    /// It, as a write says it.
    pub fn failed(&self) -> FailedEvent<'_> {
        FailedEvent {
            stream: self.stream,
            position: self.position,
            behind: self.behind,
            handler_kind: ComponentKind::Projector,
            event: &self.event,
            failure: &self.failure,
            counts: self.counts,
        }
    }

    /// The dead letter it leaves of `handler`'s, under `id`.
    pub fn letter(&self, handler: &str, id: u64) -> Letter {
        Letter {
            id: LetterId(id),
            handler: handler.to_string(),
            handler_kind: ComponentKind::Projector,
            stream: self.stream.to_cover(),
            event: self.event.clone(),
            behind: self.behind,
            failure: self.failure.clone(),
            counts: self.counts.is_some(),
            again: None,
        }
    }
}

/// `handler`'s write of `fails` and nothing else.
pub async fn put_failure<S: EventStore>(
    store: &S,
    handler: &str,
    fails: &Fails,
) -> Result<Written, StoreError> {
    let write = Write {
        failure: Some(fails.failed()),
        ..Write::by(handler)
    };
    store.write(write).await
}

/// Every dead letter the store keeps.
pub async fn every_letter<S: DeadLetterStore>(store: &S) -> Vec<Letter> {
    let listed = store.letters(None, None, None, usize::MAX).await;
    listed.expect("the letters are listed")
}

/// The event at `sequence` of `stream`, as a reference.
pub fn event_ref(stream: StreamRef<'_>, sequence: u64) -> EventRef {
    EventRef {
        stream: Some(stream.to_cover()),
        sequence: Some(Sequence::at(sequence)),
    }
}

// --------------------------------------------------------- base: appends

pub async fn append_checks_the_expected_length_and_continuity<S: Store>(store: S) {
    let s = main_stream("account", 1);
    assert_eq!(append(&store, s, 0, &[page(0, 1), page(1, 1)]).await, Ok(2));
    assert_eq!(
        append(&store, s, 1, &[page(1, 2)]).await,
        Err(conflict(s, 1, 2)),
        "a stream not at expected"
    );
    assert_eq!(
        append(&store, s, 2, &[page(3, 2)]).await,
        Err(StoreError::discontinuous(s.to_cover(), 2, 3)),
        "a page that does not run on"
    );
    assert_eq!(append(&store, s, 2, &[page(2, 2)]).await, Ok(3));
    assert_eq!(
        store.read(s, 0, None).await.unwrap().pages,
        [page(0, 1), page(1, 1), page(2, 2)],
        "nothing refused landed, and every page as written"
    );
}

/// Why: one database keeps a NUL character in a text and another refuses it, so an
/// application would run over one store and not over the next. Every store refuses a
/// stream so named, for good, and nothing is written.
pub async fn a_stream_with_a_nul_in_its_name_is_refused<S: Store>(store: S) {
    for stream in [
        main_stream("a\0b", 1),
        edition_stream("account", 1, "what\0if"),
    ] {
        let refused = append(&store, stream, 0, &[page(0, 1)]).await;
        assert_eq!(refused, Err(StoreError::malformed_stream(stream)));
        let key = PositionKey {
            handler: "summary",
            stream,
        };
        let marks = [mark(key, 0, 1)];
        let refused = store.write(Write::marks(key.handler, &marks)).await;
        assert_eq!(refused, Err(StoreError::malformed_stream(stream)), "a mark");
    }
    let aggregates = store.covers("account").await;
    assert_eq!(aggregates, Ok(Vec::new()), "nothing written");
}

/// Core's rule, "the first page must be the head", is `expected =
/// pages[0].sequence`: a writer whose stamped pages are stale is refused,
/// as a conflict, not a gap.
pub async fn append_refuses_a_stale_first_sequence<S: Store>(store: S) {
    let s = main_stream("account", 1);
    let stale = [page(0, 2), page(1, 2)];
    append(&store, s, 0, &[page(0, 1)]).await.unwrap();
    assert_eq!(
        append(&store, s, stale[0].plain_sequence(), &stale).await,
        Err(conflict(s, 0, 1))
    );
    let fresh = [page(1, 2), page(2, 2)];
    assert_eq!(
        append(&store, s, fresh[0].plain_sequence(), &fresh).await,
        Ok(3)
    );
}

pub async fn an_empty_append_checks_and_creates_nothing<S: Store>(store: S) {
    let s = main_stream("account", 1);
    assert_eq!(append(&store, s, 0, &[]).await, Ok(0));
    assert_eq!(store.covers("account").await, Ok(vec![]), "no stream made");
    assert_eq!(append(&store, s, 1, &[]).await, Err(conflict(s, 1, 0)));
    let k = key("h", main_stream("order", 1));
    let positions = [mark(k, 0, 1)];
    let with_position = Write {
        events: Some(Append {
            stream: s,
            expected: 0,
            pages: &[],
            snapshot: None,
            hearers: &[],
        }),
        marks: &positions,
        ..Write::by(k.handler)
    };
    assert_eq!(
        store.write(with_position).await,
        Ok(Written {
            next_sequence: Some(0),
            ..Written::default()
        }),
        "an empty append beside a position"
    );
    assert_eq!(next_of(&store, k).await, Ok(1));
    assert_eq!(store.covers("account").await, Ok(vec![]));
}

/// Why: a runtime tests a store it may be losing writes on, again and
/// again, for as long as its medium refuses them. A test write that left
/// anything (an event, a stream, a position, a snapshot, another identity)
/// would be a write no one made, one more at each test; and one a sound
/// store refused would keep its runtime's handlers paused for good.
pub async fn a_probe_lands_and_leaves_the_store_as_it_was<S: Store>(store: S) {
    let s = main_stream("account", 1);
    let k = key("h", s);
    let first = snapshot(0, "1");
    let marks = [mark(k, 0, 1)];
    let held = Write {
        events: Some(Append {
            stream: s,
            expected: 0,
            pages: &[page(0, 1)],
            snapshot: Some(&first),
            hearers: &[],
        }),
        marks: &marks,
        ..Write::by(k.handler)
    };
    store.write(held).await.unwrap();
    let identity = store.identity().await.unwrap();
    for _ in 0..3 {
        assert_eq!(store.probe().await, Ok(()), "a sound store lands it");
    }
    assert_eq!(store.read(s, 0, None).await.unwrap().pages, [page(0, 1)]);
    assert_eq!(store.covers("account").await, Ok(vec![s.to_cover()]));
    assert_eq!(store.position(k).await, Ok(1));
    assert_eq!(store.read_snapshot(s).await, Ok(Some(first)));
    assert_eq!(store.identity().await.unwrap(), identity, "its identity");
    assert_eq!(
        append(&store, s, 1, &[page(1, 2)]).await,
        Ok(2),
        "the next write goes on from where the last left the stream"
    );
}

// ----------------------------------------------------------- base: reads

pub async fn read_is_bounded_by_from_and_to<S: Store>(store: S) {
    let s = main_stream("account", 1);
    let pages: Vec<_> = (0..5).map(|n| page(n, 1)).collect();
    append(&store, s, 0, &pages).await.unwrap();
    let mid = store.read(s, 1, Some(3)).await.unwrap();
    assert_eq!(mid.pages, pages[1..3], "from inclusive, to exclusive");
    assert_eq!(mid.last_recorded_at, Some(at(4)));
    assert_eq!(store.read(s, 3, None).await.unwrap().pages, pages[3..]);
    assert_eq!(store.read(s, 2, Some(2)).await.unwrap().pages, []);
    assert_eq!(
        store.read(s, 4, Some(99)).await.unwrap().pages,
        pages[4..],
        "a `to` past the end stops at the end"
    );
}

/// "No such stream" is an empty slice.
pub async fn a_read_of_no_such_stream_is_empty<S: Store>(store: S) {
    let slice = store
        .read(main_stream("account", 1), 0, None)
        .await
        .unwrap();
    assert_eq!(slice.pages, []);
    assert_eq!(slice.last_recorded_at, None);
}

pub async fn a_read_past_the_end_is_empty_but_for_the_last_events_time<S: Store>(store: S) {
    let s = main_stream("account", 1);
    append(&store, s, 0, &[page(0, 1), page(1, 1)])
        .await
        .unwrap();
    let slice = store.read(s, 7, None).await.unwrap();
    assert_eq!(slice.pages, []);
    assert_eq!(slice.last_recorded_at, Some(at(1)));
}

pub async fn head_is_the_next_sequence_and_the_last_recorded_at<S: Store>(store: S) {
    let s = main_stream("account", 1);
    let head = store.head(s).await.unwrap();
    assert_eq!((head.next_sequence, head.last_recorded_at), (0, None));
    append(&store, s, 0, &[page(0, 1), page(1, 1)])
        .await
        .unwrap();
    let head = store.head(s).await.unwrap();
    assert_eq!(
        (head.next_sequence, head.last_recorded_at),
        (2, Some(at(1)))
    );
    assert_eq!(
        head,
        crate::Head::of(&store.read(s, 0, None).await.unwrap()),
        "an overridden head agrees with a read"
    );
}

// --------------------------------------------------------- base: streams

pub async fn a_stream_is_aggregate_edition_and_root<S: Store>(store: S) {
    let (main1, ledger1, main2) = (
        main_stream("account", 1),
        main_stream("ledger", 1),
        main_stream("account", 2),
    );
    let what_if = edition_stream("account", 1, "what-if");
    append(&store, main1, 0, &[page(0, 0)]).await.unwrap();
    append(&store, ledger1, 0, &[page(0, 1)]).await.unwrap();
    append(&store, main2, 0, &[page(0, 3)]).await.unwrap();
    assert_eq!(
        store.read(what_if, 0, None).await,
        Ok(crate::stream::Slice::default()),
        "main's events are none of an edition's stream"
    );
    append(&store, what_if, 0, &[page(0, 2), page(1, 2)])
        .await
        .unwrap();
    for (s, pages) in [
        (main1, vec![page(0, 0)]),
        (ledger1, vec![page(0, 1)]),
        (main2, vec![page(0, 3)]),
        (what_if, vec![page(0, 2), page(1, 2)]),
    ] {
        assert_eq!(
            store.read(s, 0, None).await.unwrap().pages,
            pages,
            "{s:?} holds its own pages"
        );
    }
    assert_eq!(
        store.covers("account").await,
        Ok(covers(&[main1, main2, what_if]))
    );
    assert_eq!(store.covers("ledger").await, Ok(covers(&[ledger1])));
    assert_eq!(store.covers("nowhere").await, Ok(vec![]));
}

pub async fn covers_orders_main_first_then_by_edition_and_root<S: Store>(store: S) {
    append(&store, edition_stream("account", 1, "b"), 0, &[page(0, 1)])
        .await
        .unwrap();
    append(&store, main_stream("account", 2), 0, &[page(0, 1)])
        .await
        .unwrap();
    append(&store, edition_stream("account", 2, "a"), 0, &[page(0, 1)])
        .await
        .unwrap();
    append(&store, main_stream("account", 1), 0, &[page(0, 1)])
        .await
        .unwrap();
    append(&store, edition_stream("account", 1, "a"), 0, &[page(0, 1)])
        .await
        .unwrap();
    assert_eq!(
        store.covers("account").await,
        Ok(covers(&[
            main_stream("account", 1),
            main_stream("account", 2),
            edition_stream("account", 1, "a"),
            edition_stream("account", 2, "a"),
            edition_stream("account", 1, "b"),
        ]))
    );
}

// ----------------------------------------------------------- base: dedup

pub async fn find_command_finds_a_refusal_fact_on_the_trigger_stream_by_the_refused_id<S>(store: S)
where
    S: Store,
{
    let refused = command(0x42);
    let source = edition_stream("order", 1, "what-if");
    let target = main_stream("wallet", 2);
    append(&store, main_stream("order", 1), 0, &[page(0, 1)])
        .await
        .unwrap();
    append(&store, target, 0, &[page(0, 3)]).await.unwrap();
    append(&store, source, 0, &[page(0, 1)]).await.unwrap();
    append(
        &store,
        source,
        1,
        &[refusal_page(1, refused), refusal_page(2, refused)],
    )
    .await
    .unwrap();
    assert_eq!(
        store.find_command(source, refused).await,
        Ok(vec![refusal_page(1, refused), refusal_page(2, refused)]),
        "the refusal, retried under the refused command's id: found, whole"
    );
    assert_eq!(
        store.find_command(main_stream("order", 1), refused).await,
        Ok(vec![]),
        "main's stream of the same root is another stream"
    );
    assert_eq!(
        store.find_command(target, refused).await,
        Ok(vec![]),
        "the refusing target never applied it"
    );
}

pub async fn find_command_finds_a_commands_events_on_its_stream<S: Store>(store: S) {
    let s = main_stream("account", 1);
    append(&store, s, 0, &[page(0, 1), page(1, 2), page(2, 2)])
        .await
        .unwrap();
    assert_eq!(
        store.find_command(s, command(2)).await,
        Ok(vec![page(1, 2), page(2, 2)]),
        "every event of the command, in order: the index is not unique"
    );
    assert_eq!(store.find_command(s, command(3)).await, Ok(vec![]));
    assert_eq!(
        store
            .find_command(main_stream("account", 2), command(2))
            .await,
        Ok(vec![]),
        "per stream"
    );
}

/// A fact's events carry `causation.command_id` = the fact's derived command id
/// (`fact_command_id(external_id)`), so `find_command` is the fact lookup
/// too: a fact retried under the same id finds the first delivery's events.
pub async fn find_command_finds_a_retried_facts_events_by_its_id<S: Store>(store: S) {
    let s = main_stream("shipping", 1);
    append(
        &store,
        s,
        0,
        &[
            fact_page(0, "order-7-paid"),
            fact_page(1, "order-7-paid"),
            page(2, 9),
            fact_page(3, "order-8-paid"),
        ],
    )
    .await
    .unwrap();
    assert_eq!(
        store.find_command(s, fact_id("order-7-paid")).await,
        Ok(vec![
            fact_page(0, "order-7-paid"),
            fact_page(1, "order-7-paid")
        ]),
        "the retried fact's events, whole, its origin included"
    );
    assert_eq!(
        store.find_command(s, fact_id("order-8-paid")).await,
        Ok(vec![fact_page(3, "order-8-paid")])
    );
    assert_eq!(
        store.find_command(s, fact_id("order-9-paid")).await,
        Ok(vec![]),
        "a fact never delivered"
    );
    assert_eq!(
        store
            .find_command(main_stream("shipping", 2), fact_id("order-7-paid"))
            .await,
        Ok(vec![]),
        "per stream"
    );
}

// ------------------------------------------------------- base: the write

/// One step's write lands its events and its positions together.
pub async fn a_write_lands_its_events_and_positions_together<S: Store>(store: S) {
    let s = main_stream("ledger", 1);
    let (k1, k2) = (
        key("order-ledger", main_stream("order", 1)),
        key("order-ledger", main_stream("order", 2)),
    );
    let positions = [mark(k1, 0, 1), mark(k2, 0, 4)];
    assert_eq!(
        store
            .write(Write {
                marks: &positions,
                ..Write::append("order-ledger", s, 0, &[page(0, 1), page(1, 1)])
            })
            .await,
        Ok(Written {
            next_sequence: Some(2),
            ..Written::default()
        })
    );
    assert_eq!(
        store.read(s, 0, None).await.unwrap().pages,
        [page(0, 1), page(1, 1)]
    );
    assert_eq!(next_of(&store, k1).await, Ok(1));
    assert_eq!(next_of(&store, k2).await, Ok(4));
}

/// A write refused for its stream lands nothing: no event, and none of its
/// positions (spec 5.6: the output and its checkpoint, or neither).
pub async fn a_refused_write_lands_nothing<S: Store>(store: S) {
    let s = main_stream("ledger", 1);
    let k = key("order-ledger", main_stream("order", 1));
    append(&store, s, 0, &[page(0, 1)]).await.unwrap();
    let positions = [mark(k, 0, 1)];
    assert_eq!(
        store
            .write(Write {
                marks: &positions,
                ..Write::append(k.handler, s, 0, &[page(0, 2)])
            })
            .await,
        Err(conflict(s, 0, 1)),
        "a conflict"
    );
    assert_eq!(next_of(&store, k).await, Ok(0), "its position did not land");
    assert_eq!(
        store
            .write(Write {
                marks: &positions,
                ..Write::append(k.handler, s, 1, &[page(2, 2)])
            })
            .await,
        Err(StoreError::discontinuous(s, 1, 2)),
        "a gap"
    );
    assert_eq!(next_of(&store, k).await, Ok(0), "nor here");
    assert_eq!(store.read(s, 0, None).await.unwrap().pages, [page(0, 1)]);
}

/// A step that writes no stream (a policy's, a projector's): its positions
/// alone, at once. It lands no event.
pub async fn a_position_only_write_is_a_step_with_no_stream<S: Store>(store: S) {
    let (k1, k2) = (
        key("order-wallet", main_stream("order", 1)),
        key("order-wallet", main_stream("order", 2)),
    );
    let positions = [mark(k1, 0, 3), mark(k2, 0, 5)];
    assert_eq!(
        store.write(Write::marks("order-wallet", &positions)).await,
        Ok(Written {
            next_sequence: None,
            ..Written::default()
        })
    );
    assert_eq!(next_of(&store, k1).await, Ok(3));
    assert_eq!(next_of(&store, k2).await, Ok(5));
    assert_eq!(store.covers("order").await, Ok(vec![]), "no stream made");
}

// ------------------------------------------------------- base: snapshots

/// The store keeps what was written last and judges nothing.
pub async fn a_store_keeps_the_newest_snapshot_per_stream<S: Store>(store: S) {
    let s = main_stream("account", 1);
    assert_eq!(store.read_snapshot(s).await, Ok(None));
    put_snapshot(&store, s, &snapshot(1, "v1")).await.unwrap();
    put_snapshot(&store, s, &snapshot(4, "v1")).await.unwrap();
    assert_eq!(store.read_snapshot(s).await, Ok(Some(snapshot(4, "v1"))));
    put_snapshot(&store, s, &snapshot(2, "v0")).await.unwrap();
    assert_eq!(
        store.read_snapshot(s).await,
        Ok(Some(snapshot(2, "v0"))),
        "last written, not highest sequence: the caller judges"
    );
    assert_eq!(
        store.read_snapshot(main_stream("account", 2)).await,
        Ok(None)
    );
    assert_eq!(
        store.head(s).await.map(|h| h.next_sequence),
        Ok(0),
        "a snapshot is no event"
    );
}

/// Why: a snapshot written by a call of its own can be lost between the
/// events' commit and it. One carried in the write is readable once the
/// write lands, replaces the one kept, and a later write carrying none
/// leaves it.
pub async fn a_writes_snapshot_lands_with_its_events<S: Store>(store: S) {
    let s = main_stream("account", 1);
    append_with(&store, s, 0, &[page(0, 1), page(1, 1)], &snapshot(1, "v1"))
        .await
        .unwrap();
    assert_eq!(
        pages_read(&store, s).await,
        [page(0, 1), page(1, 1)],
        "its events landed"
    );
    assert_eq!(
        store.read_snapshot(s).await,
        Ok(Some(snapshot(1, "v1"))),
        "the snapshot the write carried is readable once it lands"
    );
    append_with(&store, s, 2, &[page(2, 2)], &snapshot(2, "v1"))
        .await
        .unwrap();
    assert_eq!(
        store.read_snapshot(s).await,
        Ok(Some(snapshot(2, "v1"))),
        "the next write's replaces it"
    );
    append(&store, s, 3, &[page(3, 3)]).await.unwrap();
    assert_eq!(
        store.read_snapshot(s).await,
        Ok(Some(snapshot(2, "v1"))),
        "a write carrying none leaves the one kept"
    );
}

/// Why: a snapshot that outlives its refused write is of events the stream
/// does not hold, and a load would start from it. Whatever refuses the
/// write (its stream not at the expected length, a position moved), the
/// snapshot of the last write that landed stays.
pub async fn a_refused_write_leaves_the_earlier_snapshot<S: Store>(store: S) {
    let s = main_stream("ledger", 1);
    let k = key("order-ledger", main_stream("order", 1));
    let (kept, refused) = (snapshot(0, "v1"), snapshot(1, "v1"));
    append_with(&store, s, 0, &[page(0, 1)], &kept)
        .await
        .unwrap();
    assert_eq!(
        store.read_snapshot(s).await,
        Ok(Some(kept.clone())),
        "the earlier write's snapshot is kept"
    );
    assert_eq!(
        append_with(&store, s, 0, &[page(0, 2)], &refused).await,
        Err(conflict(s, 0, 1))
    );
    assert_eq!(
        store.read_snapshot(s).await,
        Ok(Some(kept.clone())),
        "a conflict leaves it"
    );
    put(&store, k, 1).await.unwrap();
    let marks = [mark(k, 0, 1)];
    assert_eq!(
        store
            .write(Write {
                marks: &marks,
                events: Some(Append {
                    stream: s,
                    expected: 1,
                    pages: &[page(1, 2)],
                    snapshot: Some(&refused),
                    hearers: &[],
                }),
                ..Write::by(k.handler)
            })
            .await,
        Err(StoreError::position_moved(k.handler, k.stream, 0, 1))
    );
    assert_eq!(
        store.read_snapshot(s).await,
        Ok(Some(kept)),
        "a moved position leaves it"
    );
    assert_eq!(pages_read(&store, s).await, [page(0, 1)], "nothing landed");
}

// ------------------------------------------------------- base: positions

pub async fn a_position_is_zero_until_put_then_the_last_put<S: Store>(store: S) {
    let k = key("ledger-projector", main_stream("account", 1));
    assert_eq!(next_of(&store, k).await, Ok(0));
    put(&store, k, 3).await.unwrap();
    assert_eq!(next_of(&store, k).await, Ok(3));
    put(&store, k, 1).await.unwrap();
    assert_eq!(
        next_of(&store, k).await,
        Ok(1),
        "a reset may lower it: monotonicity is the dispatcher's"
    );
}

pub async fn positions_are_per_handler_and_per_stream<S: Store>(store: S) {
    let s = main_stream("account", 1);
    put(&store, key("a", s), 5).await.unwrap();
    assert_eq!(next_of(&store, key("b", s)).await, Ok(0), "another handler");
    assert_eq!(
        next_of(&store, key("a", main_stream("account", 2))).await,
        Ok(0),
        "another root"
    );
    assert_eq!(
        next_of(&store, key("a", main_stream("ledger", 1))).await,
        Ok(0),
        "another aggregate"
    );
    assert_eq!(
        next_of(&store, key("a", edition_stream("account", 1, "what-if"))).await,
        Ok(0),
        "another edition"
    );
    assert_eq!(next_of(&store, key("a", s)).await, Ok(5));
}

/// A mark lands only over the position it expects (position-tracker
/// ruling 6: every position write is conditional on the previous mark), so
/// a stale or duplicate instance of a handler never moves a position it
/// did not read. A refused mark lands nothing of its write: not its events,
/// not its other marks.
pub async fn a_mark_lands_only_over_the_position_it_expects<S: Store>(store: S) {
    let own = main_stream("policy-fulfilment", 1);
    let (k, other) = (
        key("policy-fulfilment", main_stream("order", 1)),
        key("policy-fulfilment", main_stream("order", 2)),
    );
    put(&store, k, 3).await.unwrap();
    let stale = [mark(other, 0, 1), mark(k, 2, 4)];
    assert_eq!(
        store
            .write(Write {
                marks: &stale,
                ..Write::append(k.handler, own, 0, &[page(0, 1)])
            })
            .await,
        Err(StoreError::position_moved(k.handler, k.stream, 2, 3)),
        "a mark expecting 2 over 3"
    );
    assert_eq!(next_of(&store, k).await, Ok(3), "its mark did not land");
    assert_eq!(next_of(&store, other).await, Ok(0), "nor its other mark");
    assert_eq!(
        store.head(own).await.unwrap().next_sequence,
        0,
        "nor its events"
    );
    let unread = [mark(k, 0, 9)];
    assert_eq!(
        store.write(Write::marks(k.handler, &unread)).await,
        Err(StoreError::position_moved(k.handler, k.stream, 0, 3)),
        "a mark expecting no position over one"
    );
    let current = [mark(k, 3, 4)];
    store
        .write(Write::marks(k.handler, &current))
        .await
        .unwrap();
    assert_eq!(next_of(&store, k).await, Ok(4), "over the one it read");
    let reset = [mark(k, 4, 0)];
    store.write(Write::marks(k.handler, &reset)).await.unwrap();
    assert_eq!(next_of(&store, k).await, Ok(0), "a reset is a mark too");
}

// ------------------------------------------------- base: a reactor's start

/// How long a start holds that the suite's own time never sees over: a store may go
/// by its own clock, so no check waits for one to be.
const HOLDS: SignedDuration = SignedDuration::from_hours(1);

/// A start of `key`'s handler at `position`, begun and held for [`HOLDS`].
fn begins(key: PositionKey<'_>, position: u64) -> Start<'_> {
    Start {
        key,
        position,
        started: None,
        now: at(1),
        holds: HOLDS,
    }
}

/// What `store` answers `start`: the start, or none where another's or none is there.
async fn begun<S: Store>(store: &S, start: Start<'_>) -> Result<Option<Started>, StoreError> {
    store.start(start).await.map(Begun::here)
}

/// How long the start that refuses `start` holds yet, as `store` says it.
async fn left<S: Store>(store: &S, start: Start<'_>) -> SignedDuration {
    match store.start(start).await.unwrap() {
        Begun::Elsewhere(left) => left,
        Begun::Here(started) => panic!("nothing refused it: {started:?}"),
    }
}

/// `start`, over at once.
fn over(start: Start<'_>) -> Start<'_> {
    Start {
        holds: SignedDuration::ZERO,
        ..start
    }
}

/// HANDLER-ACT-002: while one copy's start at an event holds, no other begins, and
/// one that asks again under its own name does not either. Once it is over, whether
/// its copy ended it or not, the next begins, and the one it replaced can neither go
/// on with its own nor end the other's.
pub async fn a_reactors_start_is_one_copys_until_it_is_over<S: Store>(store: S) {
    let begin = begins(key("reactor-bank", main_stream("order", 1)), 0);
    let first = begun(&store, begin).await.unwrap();
    let mine = Start {
        started: Some(first.expect("nobody is at work")),
        ..begin
    };
    assert_eq!(begun(&store, begin).await, Ok(None), "it holds");
    assert_eq!(begun(&store, mine).await, Ok(first), "its copy goes on");
    assert_eq!(begun(&store, over(mine)).await, Ok(first), "and ends it");
    assert_eq!(
        begun(&store, mine).await,
        Ok(first),
        "one that is over and that nobody replaced is still its copy's"
    );
    assert_eq!(begun(&store, over(mine)).await, Ok(first));
    let second = begun(&store, begin).await.unwrap();
    assert!(second.is_some_and(|second| Some(second) != first));
    assert_eq!(begun(&store, mine).await, Ok(None), "another replaced it");
    assert_eq!(begun(&store, over(mine)).await, Ok(None), "nor does it end");
    assert_eq!(begun(&store, begin).await, Ok(None), "the other's");
    for refused in [begin, mine] {
        let left = left(&store, refused).await;
        let told = left > SignedDuration::ZERO && left <= HOLDS;
        assert!(told, "how long whoever waits has to: {left:?}");
    }
}

/// A start is made only where the reactor stands: a copy that read its position before
/// another moved it never acts on an event that is done. The write that moves the
/// position ends the start, so that no other is needed for it; one that leaves the
/// position leaves the start.
pub async fn a_start_ends_as_its_reactors_position_moves<S: Store>(store: S) {
    let k = key("reactor-bank", main_stream("order", 1));
    put(&store, k, 3).await.unwrap();
    assert_eq!(begun(&store, begins(k, 2)).await, Ok(None), "done already");
    assert_eq!(begun(&store, begins(k, 4)).await, Ok(None), "not there yet");
    let none = left(&store, begins(k, 2)).await;
    assert_eq!(none, SignedDuration::ZERO, "nobody is at work");
    let started = begun(&store, begins(k, 3)).await.unwrap();
    assert!(started.is_some());
    let stays = [mark(k, 3, 3)];
    store.write(Write::marks(k.handler, &stays)).await.unwrap();
    assert_eq!(
        begun(&store, begins(k, 3)).await,
        Ok(None),
        "it holds still"
    );
    put(&store, k, 4).await.unwrap();
    for position in [3, 4] {
        let mine = Start {
            started,
            ..begins(k, position)
        };
        assert_eq!(begun(&store, mine).await, Ok(None), "ended, at {position}");
    }
    assert!(begun(&store, begins(k, 4)).await.unwrap().is_some());
}

/// A stream that a reactor has begun at and handled nothing of is one that it has no
/// position on: its first event is still to come. Each reactor, and each stream, has
/// starts of its own.
pub async fn a_start_is_no_position<S: Store>(store: S) {
    let k = key("reactor-bank", main_stream("order", 1));
    assert!(begun(&store, begins(k, 0)).await.unwrap().is_some());
    assert_eq!(next_of(&store, k).await, Ok(0));
    for other in [
        key("reactor-post", k.stream),
        key(k.handler, main_stream("order", 2)),
        key(k.handler, edition_stream("order", 1, "what-if")),
    ] {
        assert!(begun(&store, begins(other, 0)).await.unwrap().is_some());
    }
    let first = [mark(k, 0, 1)];
    store.write(Write::marks(k.handler, &first)).await.unwrap();
    assert_eq!(next_of(&store, k).await, Ok(1));
}

/// A store with no clock of its own has a start end when the caller's time is there,
/// not before: a copy that died at work is replaced, though nobody ended its start.
/// One that goes on with its own in time keeps it.
pub async fn a_start_is_over_by_its_callers_time<S: Store>(store: S) {
    let begin = begins(key("reactor-bank", main_stream("order", 1)), 0);
    let after = |seconds: i64| Start {
        now: Timestamp::constant(1 + seconds, 0),
        ..begin
    };
    let started = begun(&store, begin).await.unwrap();
    let mine = Start {
        started,
        ..after(3600)
    };
    assert_eq!(begun(&store, mine).await, Ok(started), "goes on");
    assert_eq!(begun(&store, after(3600)).await, Ok(None), "it holds anew");
    assert_eq!(
        begun(&store, after(7199)).await,
        Ok(None),
        "a second is left"
    );
    let second = left(&store, after(7199)).await;
    assert_eq!(second, SignedDuration::from_secs(1), "as it says");
    assert!(begun(&store, after(7200)).await.unwrap().is_some(), "over");
}

// ------------------------------------------- base: a compensation's note

/// Why (HANDLER-REFUSED-002): a handler elsewhere than its event's stream knows by the
/// note alone that a compensation may be out. Lost by anything but the write that says
/// the event is handled, its command is sent again and stands beside the compensation;
/// kept past that write, every later event is looked up in vain.
pub async fn a_compensation_is_noted_until_the_position_moves<S: Store>(store: S) {
    let k = key("policy-hold", main_stream("order", 1));
    for next in [1, 0] {
        let stands = next_of(&store, k).await.unwrap();
        assert_eq!(noted(&store, k).await, Ok(false));
        for _again in 0..2 {
            store.note_compensation(k, stands).await.unwrap();
            assert_eq!(noted(&store, k).await, Ok(true));
        }
        assert_eq!(next_of(&store, k).await, Ok(stands), "it moves nothing");
        let stays = [mark(k, stands, stands)];
        store.write(Write::marks(k.handler, &stays)).await.unwrap();
        assert!(begun(&store, begins(k, stands)).await.unwrap().is_some());
        assert_eq!(noted(&store, k).await, Ok(true), "it stays");
        assert_eq!(
            begun(&store, begins(k, stands)).await,
            Ok(None),
            "and so does a start"
        );
        put(&store, k, next).await.unwrap();
        assert_eq!(noted(&store, k).await, Ok(false), "to {next}");
    }
}

/// Why (HANDLER-REFUSED-002): a copy whose event another copy has handled meanwhile must
/// not compensate: the other's command may have been accepted. It learns that by its note
/// being refused. Each handler, and each stream, has notes of its own.
pub async fn a_compensation_is_noted_only_where_its_handler_stands<S: Store>(store: S) {
    let k = key("policy-hold", main_stream("order", 1));
    put(&store, k, 3).await.unwrap();
    for elsewhere in [0, 2, 4] {
        assert_eq!(
            store.note_compensation(k, elsewhere).await,
            Err(StoreError::position_moved(
                k.handler, k.stream, elsewhere, 3
            )),
        );
        assert_eq!(noted(&store, k).await, Ok(false));
    }
    store.note_compensation(k, 3).await.unwrap();
    for other in [
        key("policy-post", k.stream),
        key(k.handler, main_stream("order", 2)),
        key(k.handler, edition_stream("order", 1, "what-if")),
    ] {
        assert_eq!(noted(&store, other).await, Ok(false));
        assert!(store.note_compensation(other, 3).await.is_err());
        assert_eq!(next_of(&store, other).await, Ok(0));
    }
}

/// One thing wrong with a write, and what refuses it for that alone.
struct Wrong {
    part: Part,
    refused: StoreError,
}

/// The part of a write that is wrong.
#[derive(Clone, Debug)]
enum Part {
    Events(StreamRef<'static>, u64, Vec<EventPage>),
    Mark(Mark<'static>),
    Failure(Box<Fails>),
}

impl Part {
    /// Whether one write can hold both: it has one of each but the marks.
    fn fits(&self, other: &Part) -> bool {
        !matches!(
            (self, other),
            (Part::Events(..), Part::Events(..)) | (Part::Failure(..), Part::Failure(..))
        )
    }
}

/// The component whose writes [`wrongs`] are wrong in.
const WRONG_OWNER: &str = "wallet";

/// `parts` in one write of [`WRONG_OWNER`]'s, in their order: what it is
/// answered.
async fn write_of<S: Store>(store: &S, parts: &[&Part]) -> Result<Written, StoreError> {
    let mut marks = vec![];
    let (mut events, mut failure) = (None, None);
    for part in parts {
        match part {
            Part::Events(stream, expected, pages) => {
                events = Some(Append {
                    stream: *stream,
                    expected: *expected,
                    pages,
                    snapshot: None,
                    hearers: &[],
                });
            }
            Part::Mark(mark) => marks.push(*mark),
            Part::Failure(fails) => failure = Some(fails.failed()),
        }
    }
    let write = Write {
        events,
        marks: &marks,
        failure,
        ..Write::by(WRONG_OWNER)
    };
    store.write(write).await
}

/// The store [`wrongs`] are wrong about: (order, 1) two events long, and
/// one in `early`; the owner at 1 on (order, 1).
async fn store_to_be_wrong_about<S: Store>(store: &S) {
    let main = main_stream("order", 1);
    append(store, main, 0, &[page(0, 1), page(1, 1)])
        .await
        .unwrap();
    let what_if = edition_stream("order", 1, "early");
    append(store, what_if, 0, &[page(0, 1)]).await.unwrap();
    put(store, key(WRONG_OWNER, main), 1).await.unwrap();
}

/// Appends each wrong in more than one way (every one is also at a length
/// its stream does not have), refused for the first.
fn wrong_appends() -> Vec<Wrong> {
    let main = main_stream("order", 1);
    let what_if = edition_stream("order", 1, "early");
    let absent = edition_stream("order", 3, "early");
    let at_nine = |stream, pages, refused| Wrong {
        part: Part::Events(stream, 9, pages),
        refused,
    };
    vec![
        // A length before a gap.
        at_nine(main, vec![page(7, 1)], conflict(main, 9, 2)),
        at_nine(what_if, vec![page(7, 1)], conflict(what_if, 9, 1)),
        at_nine(absent, vec![], conflict(absent, 9, 0)),
    ]
}

/// Everything that can be wrong with a write to
/// [`store_to_be_wrong_about`] in a store keeping no
/// dead letters, in the order a store judges: the events, then its positions.
fn wrongs() -> Vec<Wrong> {
    let main = main_stream("order", 1);
    let mut wrongs = wrong_appends();
    wrongs.extend([Wrong {
        part: Part::Mark(mark(key(WRONG_OWNER, main), 5, 6)),
        refused: StoreError::position_moved(WRONG_OWNER, main, 5, 1),
    }]);
    wrongs
}

/// Each of `wrongs`, which are in the order a store judges, refused for
/// itself alone, and each two that fit one write refused for the first, the
/// second put before it wherever a write keeps an order. None of it lands.
async fn the_first_wrong_answers<S: Store>(store: &S, wrongs: &[Wrong]) {
    for (at, first) in wrongs.iter().enumerate() {
        assert_eq!(
            write_of(store, &[&first.part]).await,
            Err(first.refused.clone()),
            "alone: {:?}",
            first.part
        );
        let after = wrongs[at + 1..].iter();
        for second in after.filter(|second| first.part.fits(&second.part)) {
            assert_eq!(
                write_of(store, &[&second.part, &first.part]).await,
                Err(first.refused.clone()),
                "{:?} before {:?}",
                first.part,
                second.part
            );
        }
    }
    let k = key(WRONG_OWNER, main_stream("order", 1));
    assert_eq!(next_of(store, k).await, Ok(1), "no mark landed");
    assert_eq!(store.head(k.stream).await.unwrap().next_sequence, 2);
}

/// Why: what a write is refused with says what its caller does next: read
/// again and retry, or stop, its step done by another copy. A store that
/// judges in an order of its own sends one caller two ways, and a test on
/// one store proves nothing of another. Every pair of the things a base
/// store judges, wrong in one write, is refused for the same one.
pub async fn a_write_wrong_in_two_ways_is_refused_alike_by_every_store<S: Store>(store: S) {
    store_to_be_wrong_about(&store).await;
    the_first_wrong_answers(&store, &wrongs()).await;
}

/// Why: two marks of one stream in one write move it twice, in their order,
/// so the second expects where the first leaves it. A store that judges
/// each over the position it holds refuses the true pair, and lands the
/// pair whose second never saw the first.
pub async fn a_second_mark_on_a_stream_is_judged_over_the_first<S: Store>(store: S) {
    let k = key("wallet", main_stream("order", 1));
    let unseen = [mark(k, 0, 1), mark(k, 0, 2)];
    assert_eq!(
        store.write(Write::marks(k.handler, &unseen)).await,
        Err(StoreError::position_moved(k.handler, k.stream, 0, 1))
    );
    assert_eq!(next_of(&store, k).await, Ok(0), "neither landed");
    let in_turn = [mark(k, 0, 1), mark(k, 1, 2)];
    store
        .write(Write::marks(k.handler, &in_turn))
        .await
        .unwrap();
    assert_eq!(next_of(&store, k).await, Ok(2));
}

/// A write's marks are its owner's positions: the same stream marked by
/// two owners is two positions, each moved only by its own owner's write.
pub async fn a_writes_marks_are_its_owners_positions<S: Store>(store: S) {
    let s = main_stream("order", 1);
    let marks = [mark(key("order-ledger", s), 0, 2)];
    store
        .write(Write::marks("order-ledger", &marks))
        .await
        .unwrap();
    assert_eq!(next_of(&store, key("order-ledger", s)).await, Ok(2));
    assert_eq!(
        next_of(&store, key("order-wallet", s)).await,
        Ok(0),
        "another owner's position on the stream is untouched"
    );
    store
        .write(Write::marks("order-wallet", &marks))
        .await
        .unwrap();
    assert_eq!(next_of(&store, key("order-wallet", s)).await, Ok(2));
}

// ------------------------------------------------- base: writes in flight

/// Two writes in flight at once on ONE stream at one expected length, as
/// two steps that read the stream together take them: exactly one lands;
/// the other is a conflict, and nothing of it lands, not its position.
/// The writes are joined, each polled in turn, so a store that checks the
/// expected length and lands the write at a later await lets both past the
/// check, and both land.
pub async fn two_writes_in_flight_at_one_expected_length_land_one<S: Store>(store: S) {
    let s = main_stream("account", 1);
    let (ka, kb) = (
        key("first", main_stream("order", 1)),
        key("second", main_stream("order", 2)),
    );
    let (ma, mb) = ([mark(ka, 0, 1)], [mark(kb, 0, 1)]);
    let (pa, pb) = ([page(0, 1)], [page(0, 2)]);
    let (a, b) = futures_join(
        store.write(Write {
            marks: &ma,
            ..Write::append(ka.handler, s, 0, &pa)
        }),
        store.write(Write {
            marks: &mb,
            ..Write::append(kb.handler, s, 0, &pb)
        }),
    )
    .await;
    let (landed, lost, loser): (&[EventPage], _, _) = match (&a, &b) {
        (Ok(_), Err(_)) => (&pa, &b, kb),
        (Err(_), Ok(_)) => (&pb, &a, ka),
        _ => panic!("exactly one of two writes at one expected length lands: {a:?}, {b:?}"),
    };
    assert_eq!(*lost, Err(conflict(s, 0, 1)), "the other is a conflict");
    assert_eq!(
        store.read(s, 0, None).await.unwrap().pages,
        landed,
        "the stream holds the one that landed, densely"
    );
    assert_eq!(next_of(&store, loser).await, Ok(0), "nothing of the loser");
}

// ----------------------------------------- shared handles (two handles)
//
// The shared-handles capability's checks: `SHARED_HANDLES` lists them. The
// read-unit and change-token ones sit with their traits below.

/// Two writers race on ONE stream, both having read it at 0: the first
/// lands; the other is refused as a conflict, and nothing of its write
/// lands, not its position. No transaction was held open.
pub async fn two_writers_racing_on_one_stream_land_one<S: Store>((a, b): (S, S)) {
    let s = main_stream("account", 1);
    let k = key("h", main_stream("order", 1));
    assert_eq!(a.head(s).await.unwrap().next_sequence, 0);
    assert_eq!(b.head(s).await.unwrap().next_sequence, 0);
    append(&a, s, 0, &[page(0, 1)]).await.unwrap();
    let positions = [mark(k, 0, 1)];
    let refused = b
        .write(Write {
            marks: &positions,
            ..Write::append(k.handler, s, 0, &[page(0, 2)])
        })
        .await;
    assert_eq!(refused, Err(conflict(s, 0, 1)));
    assert_eq!(a.read(s, 0, None).await.unwrap().pages, [page(0, 1)]);
    assert_eq!(next_of(&a, k).await, Ok(0), "nothing of the loser");
}

/// Two instances of one handler race on ONE position, both having read
/// it at 0: the first mark lands; the other is refused and lands nothing
/// of its write (position-tracker ruling 6).
pub async fn two_instances_racing_on_one_position_land_one<S: Store>((a, b): (S, S)) {
    let k = key("ledger-projector", main_stream("account", 1));
    assert_eq!(next_of(&a, k).await, Ok(0));
    assert_eq!(next_of(&b, k).await, Ok(0));
    let first = [mark(k, 0, 2)];
    a.write(Write::marks(k.handler, &first)).await.unwrap();
    let second = [mark(k, 0, 1)];
    assert_eq!(
        b.write(Write::marks(k.handler, &second)).await,
        Err(StoreError::position_moved(k.handler, k.stream, 0, 2))
    );
    assert_eq!(next_of(&a, k).await, Ok(2));
    assert_eq!(next_of(&b, k).await, Ok(2));
}

/// Two copies of a reactor at one event, both having read that it stands there: one
/// begins, and the other is told that it did not.
pub async fn two_copies_beginning_at_one_event_begin_one<S: Store>((a, b): (S, S)) {
    let begin = begins(key("reactor-bank", main_stream("order", 1)), 0);
    let (first, second) = futures_join(begun(&a, begin), begun(&b, begin)).await;
    let begun = [first.unwrap(), second.unwrap()];
    assert_eq!(begun.iter().flatten().count(), 1, "{begun:?}");
}

/// Why (HANDLER-REFUSED-002): of two copies at one event, one notes that it compensates
/// as the other has handled it. Whichever is first, no note is left on the next event,
/// and a note that came too late is refused, so that its copy does not compensate.
pub async fn a_note_and_a_position_that_moves_come_one_after_the_other<S: Store>((a, b): (S, S)) {
    let k = key("policy-hold", main_stream("order", 1));
    let handled = [mark(k, 0, 1)];
    let handles = b.write(Write::marks(k.handler, &handled));
    let (first, moved) = futures_join(a.note_compensation(k, 0), handles).await;
    moved.unwrap();
    let late = StoreError::position_moved(k.handler, k.stream, 0, 1);
    assert!(first.is_ok() || first == Err(late.clone()), "{first:?}");
    assert_eq!(noted(&a, k).await, Ok(false));
    assert_eq!(a.note_compensation(k, 0).await, Err(late));
    b.note_compensation(k, 1).await.unwrap();
    assert_eq!(noted(&a, k).await, Ok(true));
}

/// Why (HANDLER-REFUSED-002): a copy that comes to its command late asks where its
/// handler stands, as another is done with the event and its note goes. It is told of the
/// note, or that the handler went on: never of neither, on which it would send a command
/// that is compensated.
pub async fn a_handler_stands_with_its_note_or_has_moved_on<S: Store>((a, b): (S, S)) {
    let k = key("policy-hold", main_stream("order", 1));
    for at in 0..20 {
        a.note_compensation(k, at).await.unwrap();
        let handled = [mark(k, at, at + 1)];
        let handles = b.write(Write::marks(k.handler, &handled));
        let (standing, moved) = futures_join(a.standing(k), handles).await;
        moved.unwrap();
        let standing = standing.unwrap();
        let stood = (standing.position, standing.compensates);
        assert!([(at, true), (at + 1, false)].contains(&stood), "{stood:?}");
    }
}

// ------------------------------------------------------------ delete (opt-in)

/// A store built without its `delete` feature does not enable a delete: the
/// port is visible and refuses. It answers [`StoreError::DeleteNotEnabled`]
/// at the stream's head, at a stale head and on a stream never written
/// alike, and removes nothing: the stream reads as it did, with no
/// tombstone, its snapshot and command ids stay, and no stream is made. The
/// code that deletes history is compiled only with the feature.
///
/// In every build of the suite: whether a store refuses is its own crate's
/// feature, which may be off where this crate's `delete` is on.
pub async fn a_delete_is_not_enabled_and_removes_nothing<S>(store: S)
where
    S: Store + Delete,
{
    let held = main_stream("account", 1);
    let never = main_stream("account", 2);
    append(&store, held, 0, &[page(0, 1), page(1, 2)])
        .await
        .unwrap();
    put_snapshot(&store, held, &snapshot(1, "v1"))
        .await
        .unwrap();
    for (stream, expected, what) in [
        (held, 2, "at its head"),
        (held, 1, "at a stale head"),
        (never, 0, "a stream never written"),
    ] {
        assert_eq!(
            store.delete(stream, expected, &deleting(), &[]).await,
            Err(StoreError::DeleteNotEnabled),
            "{what}"
        );
    }
    let read = store.read(held, 0, None).await.unwrap();
    assert_eq!(
        read.pages,
        [page(0, 1), page(1, 2)],
        "its events, and no tombstone"
    );
    assert_eq!(
        store.read_snapshot(held).await,
        Ok(Some(snapshot(1, "v1"))),
        "its snapshot"
    );
    assert_eq!(
        store.find_command(held, command(1)).await,
        Ok(vec![page(0, 1)]),
        "its command ids"
    );
    let unwritten = store.read(never, 0, None).await.unwrap();
    assert_eq!(unwritten.pages, [], "no stream made");
}

#[cfg(feature = "delete")]
/// `stream` as a delete leaves it with `closed` events removed: its events
/// gone but for ONE tombstone at the sequence the delete found as the head,
/// with the meta of the delete,
/// no snapshot, no command ids, and still listed.
async fn assert_closed<S: Store>(store: &S, stream: StreamRef<'_>, at: u64, what: &str) {
    let slice = store.read(stream, 0, None).await.unwrap();
    assert_eq!(
        slice.pages,
        [tombstone::page(at, deleting())],
        "{what}: read"
    );
    assert_eq!(
        store.read_snapshot(stream).await,
        Ok(None),
        "{what}: snapshot"
    );
    assert_eq!(
        store.find_command(stream, command(1)).await,
        Ok(vec![]),
        "{what}: command ids"
    );
    assert_eq!(
        store.find_command(stream, command(0xDE)).await,
        Ok(vec![tombstone::page(at, deleting())]),
        "{what}: the delete's own cause"
    );
    let listed = store.covers(stream.aggregate).await.unwrap();
    assert!(
        listed.contains(&stream.to_cover()),
        "{what}: covers {listed:?}"
    );
}

#[cfg(feature = "delete")]
/// A delete removes a stream's events, snapshot and command ids and keeps
/// the stream: it appends ONE tombstone ([`tombstone::StreamDeleted`]) at
/// the next sequence, so a deleted stream is listed and its last event is
/// the tombstone. A delete of what holds nothing after the tombstone
/// removes nothing and appends nothing.
pub async fn a_delete_deletes_a_streams_events_snapshot_and_command_ids<S>(store: S)
where
    S: Store + Delete,
{
    let deleted = main_stream("account", 1);
    let kept = main_stream("account", 2);
    for s in [deleted, kept] {
        append(&store, s, 0, &[page(0, 1), page(1, 2)])
            .await
            .unwrap();
        put_snapshot(&store, s, &snapshot(1, "v1")).await.unwrap();
    }
    assert_eq!(
        store.delete(deleted, 2, &deleting(), &[]).await,
        Ok(2),
        "its two events"
    );
    assert_closed(&store, deleted, 2, "deleted").await;
    assert_eq!(store.covers("account").await, Ok(covers(&[deleted, kept])));
    assert_eq!(
        store.read(kept, 0, None).await.unwrap().pages,
        [page(0, 1), page(1, 2)],
        "another stream untouched"
    );
    assert_eq!(store.read_snapshot(kept).await, Ok(Some(snapshot(1, "v1"))));
    assert_eq!(
        store.delete(deleted, 3, &deleting(), &[]).await,
        Ok(0),
        "nothing after the tombstone"
    );
    assert_closed(&store, deleted, 2, "deleted again").await;
    assert_eq!(
        store
            .delete(main_stream("account", 3), 0, &deleting(), &[])
            .await,
        Ok(0),
        "no stream"
    );
    assert_eq!(
        store.covers("account").await,
        Ok(covers(&[deleted, kept])),
        "no stream made by a delete of none"
    );
}

#[cfg(feature = "delete")]
/// A delete never touches the positions on its stream: they are its
/// drivers' record of what their handlers processed, and the tombstone,
/// at the sequence a position stands at, is the next thing they read.
pub async fn a_delete_keeps_the_streams_positions<S>(store: S)
where
    S: Store + Delete,
{
    let s = main_stream("account", 1);
    let kept = main_stream("account", 2);
    append(&store, s, 0, &[page(0, 1)]).await.unwrap();
    put(&store, key("a", s), 1).await.unwrap();
    put(&store, key("b", s), 1).await.unwrap();
    put(&store, key("a", kept), 4).await.unwrap();
    store.delete(s, 1, &deleting(), &[]).await.unwrap();
    assert_eq!(next_of(&store, key("a", s)).await, Ok(1));
    assert_eq!(next_of(&store, key("b", s)).await, Ok(1));
    assert_eq!(
        store.read(s, 1, None).await.unwrap().pages,
        [tombstone::page(1, deleting())],
        "the tombstone is what a handler at its position reads next"
    );
    assert_eq!(
        next_of(&store, key("a", kept)).await,
        Ok(4),
        "another stream's kept"
    );
}

#[cfg(feature = "delete")]
pub async fn a_delete_deletes_a_snapshot_with_no_events<S>(store: S)
where
    S: Store + Delete,
{
    let s = main_stream("account", 1);
    put_snapshot(&store, s, &snapshot(4, "v1")).await.unwrap();
    assert_eq!(store.delete(s, 0, &deleting(), &[]).await, Ok(0));
    assert_eq!(store.read_snapshot(s).await, Ok(None));
    assert_eq!(
        store.read(s, 0, None).await.unwrap().pages,
        [],
        "no event removed, no tombstone"
    );
}

#[cfg(feature = "delete")]
/// Sequence numbers never restart: a write continues after the tombstone,
/// a writer that raced the delete is refused, and a reader across the delete
/// folds the tombstone, then the new events.
pub async fn a_deleted_stream_continues_after_its_tombstone<S>(store: S)
where
    S: Store + Delete,
{
    let s = main_stream("account", 1);
    append(&store, s, 0, &[page(0, 1), page(1, 1)])
        .await
        .unwrap();
    store.delete(s, 2, &deleting(), &[]).await.unwrap();
    assert_eq!(
        append(&store, s, 2, &[page(2, 2)]).await,
        Err(conflict(s, 2, 3)),
        "a stale writer that raced the delete"
    );
    assert_closed(&store, s, 2, "after the refused append").await;
    assert_eq!(
        append(&store, s, 3, &[page(3, 3)]).await,
        Ok(4),
        "continues after the tombstone"
    );
    let slice = store.read(s, 0, None).await.unwrap();
    assert_eq!(slice.pages, [tombstone::page(2, deleting()), page(3, 3)]);
    assert_eq!(slice.last_recorded_at, Some(at(3)));
    assert_eq!(
        store.read(s, 2, None).await.unwrap().pages,
        [tombstone::page(2, deleting()), page(3, 3)],
        "a reader at the old head folds the tombstone, then the new events"
    );
    assert_eq!(
        store.read(s, 3, None).await.unwrap().pages,
        [page(3, 3)],
        "one past it, only the new"
    );
    assert_eq!(
        store.find_command(s, command(1)).await,
        Ok(vec![]),
        "old ids forgotten"
    );
}

#[cfg(feature = "delete")]
/// A second delete removes the events written after the last tombstone and
/// appends a new tombstone after them; the old tombstone stays.
pub async fn a_second_delete_keeps_the_first_tombstone<S>(store: S)
where
    S: Store + Delete,
{
    let s = main_stream("account", 1);
    append(&store, s, 0, &[page(0, 1), page(1, 1)])
        .await
        .unwrap();
    store.delete(s, 2, &deleting(), &[]).await.unwrap();
    append(&store, s, 3, &[page(3, 2), page(4, 2)])
        .await
        .unwrap();
    assert_eq!(
        store.delete(s, 5, &deleting(), &[]).await,
        Ok(2),
        "the events after it"
    );
    let slice = store.read(s, 0, None).await.unwrap();
    assert_eq!(
        slice.pages,
        [
            tombstone::page(2, deleting()),
            tombstone::page(5, deleting())
        ],
        "both tombstones, nothing between"
    );
    assert_eq!(
        store.delete(s, 6, &deleting(), &[]).await,
        Ok(0),
        "nothing after the last"
    );
    assert_eq!(store.head(s).await.unwrap().next_sequence, 6);
    assert_eq!(
        append(&store, s, 6, &[page(6, 3)]).await,
        Ok(7),
        "continues after the second"
    );
}

// ------------------------------------------- delete's expected head (14.43)

#[cfg(feature = "delete")]
/// `s` whole as `delete_fixture` wrote it: nothing a refused delete touched.
async fn assert_undeleted<S: Store>(store: &S, s: StreamRef<'_>, what: &str) {
    let slice = store.read(s, 0, None).await.unwrap();
    assert_eq!(slice.pages, [page(0, 1), page(1, 2)], "{what}: its events");
    assert_eq!(
        store.read_snapshot(s).await,
        Ok(Some(snapshot(1, "v1"))),
        "{what}: its snapshot"
    );
    assert_eq!(
        store.find_command(s, command(2)).await,
        Ok(vec![page(1, 2)]),
        "{what}: its command ids"
    );
    assert_eq!(
        next_of(store, key("a", s)).await,
        Ok(2),
        "{what}: a position on it"
    );
    let listed = store.covers(s.aggregate).await.unwrap();
    assert!(listed.contains(&s.to_cover()), "{what}: covers {listed:?}");
}

#[cfg(feature = "delete")]
/// `s` with two events, a snapshot and a handler's position on it.
async fn delete_fixture<S: Store>(store: &S, s: StreamRef<'_>) {
    append(store, s, 0, &[page(0, 1), page(1, 2)])
        .await
        .unwrap();
    put_snapshot(store, s, &snapshot(1, "v1")).await.unwrap();
    put(store, key("a", s), 2).await.unwrap();
}

#[cfg(feature = "delete")]
/// 14.43: a delete at the head its caller read deletes the stream's events
/// and leaves its tombstone; the positions on it stay.
pub async fn a_delete_at_the_streams_head_removes_it<S>(store: S)
where
    S: Store + Delete,
{
    let s = main_stream("account", 1);
    delete_fixture(&store, s).await;
    let read = store.head(s).await.unwrap().next_sequence;
    assert_eq!(
        store.delete(s, read, &deleting(), &[]).await,
        Ok(2),
        "at the head it read"
    );
    assert_closed(&store, s, 2, "deleted at its head").await;
    assert_eq!(
        next_of(&store, key("a", s)).await,
        Ok(2),
        "its position kept"
    );
}

#[cfg(feature = "delete")]
/// 14.43: a delete at any head but the stream's is refused as a conflict
/// (re-read, decide again), and removes nothing. The race it closes: a
/// prune read the stream, then an event landed on it (the task re-created
/// under its id), then the prune's delete.
pub async fn a_delete_at_a_stale_head_is_a_conflict_and_removes_nothing<S>(store: S)
where
    S: Store + Delete,
{
    let s = main_stream("account", 1);
    delete_fixture(&store, s).await;
    assert_eq!(
        store.delete(s, 1, &deleting(), &[]).await,
        Err(conflict(s, 1, 2)),
        "below the head"
    );
    assert_undeleted(&store, s, "after a delete below the head").await;
    assert_eq!(
        store.delete(s, 3, &deleting(), &[]).await,
        Err(conflict(s, 3, 2)),
        "above the head"
    );
    assert_undeleted(&store, s, "after a delete above the head").await;
    assert_eq!(
        store.delete(s, 0, &deleting(), &[]).await,
        Err(conflict(s, 0, 2)),
        "at 0, as if absent"
    );
    assert_undeleted(&store, s, "after a delete at 0").await;

    let read = store.head(s).await.unwrap().next_sequence;
    append(&store, s, 2, &[page(2, 3)]).await.unwrap();
    assert_eq!(
        store.delete(s, read, &deleting(), &[]).await,
        Err(conflict(s, 2, 3)),
        "an event landed after the deleter read"
    );
    assert_eq!(
        store.read(s, 0, None).await.unwrap().pages,
        [page(0, 1), page(1, 2), page(2, 3)],
        "the late event kept with the rest"
    );
    assert_eq!(next_of(&store, key("a", s)).await, Ok(2), "its position");
}

#[cfg(feature = "delete")]
/// 14.43: an absent stream is at 0. A delete at 0 removes what it still
/// holds and answers 0; one at more is a conflict, which is how the second
/// of two racing deletes of one read learns the first got there.
pub async fn a_delete_of_an_absent_stream_is_at_zero<S>(store: S)
where
    S: Store + Delete,
{
    let absent = main_stream("account", 9);
    assert_eq!(
        store.delete(absent, 0, &deleting(), &[]).await,
        Ok(0),
        "never written"
    );
    assert_eq!(
        store.delete(absent, 2, &deleting(), &[]).await,
        Err(conflict(absent, 2, 0)),
        "never written, a head expected"
    );

    let s = main_stream("account", 1);
    delete_fixture(&store, s).await;
    let first = store.head(s).await.unwrap().next_sequence;
    let second = store.head(s).await.unwrap().next_sequence;
    assert_eq!(
        store.delete(s, first, &deleting(), &[]).await,
        Ok(2),
        "the first deleter"
    );
    assert_eq!(
        store.delete(s, second, &deleting(), &[]).await,
        Err(conflict(s, 2, 3)),
        "the second, racing on the same read"
    );
    assert_eq!(
        store.delete(s, 3, &deleting(), &[]).await,
        Ok(0),
        "re-read: nothing left"
    );
    assert_closed(&store, s, 2, "deleted once").await;
}

#[cfg(feature = "delete")]
/// 14.43: a delete never takes the positions on its stream, refused or
/// landed: every handler stays where it was.
pub async fn a_delete_never_takes_the_positions_on_its_stream<S>(store: S)
where
    S: Store + Delete,
{
    let s = main_stream("account", 1);
    let kept = main_stream("account", 2);
    delete_fixture(&store, s).await;
    put(&store, key("b", s), 1).await.unwrap();
    put(&store, key("a", kept), 4).await.unwrap();
    assert_eq!(
        store.delete(s, 1, &deleting(), &[]).await,
        Err(conflict(s, 1, 2))
    );
    assert_eq!(
        (
            next_of(&store, key("a", s)).await,
            next_of(&store, key("b", s)).await
        ),
        (Ok(2), Ok(1)),
        "a refused delete keeps them"
    );
    assert_eq!(store.delete(s, 2, &deleting(), &[]).await, Ok(2));
    assert_eq!(
        (
            next_of(&store, key("a", s)).await,
            next_of(&store, key("b", s)).await
        ),
        (Ok(2), Ok(1)),
        "a delete that lands keeps them"
    );
    assert_eq!(
        next_of(&store, key("a", kept)).await,
        Ok(4),
        "another stream's kept"
    );
}

#[cfg(feature = "delete")]
/// Why: main and an edition may hold the same root. A delete of one is
/// guarded by its own head and takes none of the other's events.
pub async fn a_delete_is_of_one_editions_stream<S>(store: S)
where
    S: Store + Delete,
{
    let main = main_stream("account", 1);
    let what_if = edition_stream("account", 1, "what-if");
    let mains = [page(0, 1), page(1, 1)];
    append(&store, main, 0, &mains).await.unwrap();
    append(&store, what_if, 0, &[page(0, 2)]).await.unwrap();
    assert_eq!(
        store.delete(what_if, 2, &deleting(), &[]).await,
        Err(conflict(what_if, 2, 1)),
        "main's head is not its own"
    );
    assert_eq!(store.delete(what_if, 1, &deleting(), &[]).await, Ok(1));
    assert_eq!(store.read(main, 0, None).await.unwrap().pages, mains);
}

/// Why: a position, and what is waited on beside it, is a handler's record
/// of a stream, which another store may hold: the stream's edition need not
/// be one this store has. Refused, a handler of another store's edition
/// could never move, nor say that it is stopped. It is kept in a write of
/// its own and beside the events of a step, is listed with the rest, and is
/// no event of the stream.
pub async fn a_position_needs_no_edition_the_store_holds<S: Store>(store: S) {
    let afar = |n| key("table-player", edition_stream("table", n, "afar"));
    let own = main_stream("player", 1);
    let marks = [mark(afar(1), 0, 2)];
    let pages = [page(0, 1)];
    let step = Write {
        marks: &marks,
        ..Write::append("table-player", own, 0, &pages)
    };
    assert_eq!(
        store.write(step).await.map(|w| w.next_sequence),
        Ok(Some(1))
    );
    assert_eq!(store.position(afar(1)).await, Ok(2), "with a step");
    put(&store, afar(2), 1).await.unwrap();
    assert_eq!(store.position(afar(2)).await, Ok(1), "alone");
    assert_eq!(store.covers("table").await, Ok(vec![]), "no event");
}

// --------------------------------------------------- read units (opt-in)

async fn a_read_unit_sees_the_store_as_it_began_between<S>(reader: &S, writer: &S)
where
    S: Store + ReadStore,
{
    let early = main_stream("account", 1);
    let late = main_stream("account", 2);
    append(writer, early, 0, &[page(0, 1)]).await.unwrap();
    let mut reads = reader.begin_read().await.unwrap();
    append(writer, early, 1, &[page(1, 2)]).await.unwrap();
    append(writer, late, 0, &[page(0, 2)]).await.unwrap();
    assert_eq!(
        reads.covers("account").await,
        Ok(covers(&[early])),
        "covers as the unit began"
    );
    append(writer, early, 2, &[page(2, 3)]).await.unwrap();
    let slice = reads.read(early, 0, None).await.unwrap();
    assert_eq!(slice.pages, [page(0, 1)], "pages as the unit began");
    assert_eq!(slice.last_recorded_at, Some(at(0)));
    assert_eq!(
        reads.read(late, 0, None).await.unwrap().pages,
        [],
        "begun after"
    );
    drop(reads);
    let mut later = reader.begin_read().await.unwrap();
    assert_eq!(later.covers("account").await, Ok(covers(&[early, late])));
    assert_eq!(later.read(early, 0, None).await.unwrap().pages.len(), 3);
}

pub async fn a_read_unit_sees_the_store_as_it_began<S>((reader, writer): (S, S))
where
    S: Store + ReadStore,
{
    a_read_unit_sees_the_store_as_it_began_between(&reader, &writer).await;
}

pub async fn a_read_unit_sees_the_store_as_it_began_through_one_handle<S>(store: S)
where
    S: Store + ReadStore,
{
    a_read_unit_sees_the_store_as_it_began_between(&store, &store).await;
}

#[cfg(feature = "delete")]
async fn a_read_unit_keeps_a_stream_deleted_after_it_began_between<S>(reader: &S, writer: &S)
where
    S: Store + ReadStore + Delete,
{
    let deleted = main_stream("account", 1);
    let kept = main_stream("account", 2);
    append(writer, deleted, 0, &[page(0, 1), page(1, 2)])
        .await
        .unwrap();
    append(writer, kept, 0, &[page(0, 3)]).await.unwrap();
    let mut reads = reader.begin_read().await.unwrap();
    let listed = reads.covers("account").await.unwrap();
    assert_eq!(listed, covers(&[deleted, kept]));
    assert_eq!(writer.delete(deleted, 2, &deleting(), &[]).await, Ok(2));
    let slice = reads.read(deleted, 0, None).await.unwrap();
    assert_eq!(slice.pages, [page(0, 1), page(1, 2)], "whole, as it began");
    assert_eq!(reads.covers("account").await, Ok(listed), "listed still");
    drop(reads);
    let mut later = reader.begin_read().await.unwrap();
    assert_eq!(later.covers("account").await, Ok(covers(&[deleted, kept])));
    assert_eq!(
        later.read(deleted, 0, None).await.unwrap().pages,
        [tombstone::page(2, deleting())],
        "a later unit reads its tombstone"
    );
}

#[cfg(feature = "delete")]
pub async fn a_read_unit_keeps_a_stream_deleted_after_it_began<S>((reader, writer): (S, S))
where
    S: Store + ReadStore + Delete,
{
    a_read_unit_keeps_a_stream_deleted_after_it_began_between(&reader, &writer).await;
}

#[cfg(feature = "delete")]
pub async fn a_read_unit_keeps_a_stream_deleted_after_it_began_through_one_handle<S>(store: S)
where
    S: Store + ReadStore + Delete,
{
    a_read_unit_keeps_a_stream_deleted_after_it_began_between(&store, &store).await;
}

/// A read unit's head and snapshot are its moment's, like its reads: a
/// write or snapshot landing after it began is not seen through it.
async fn a_read_unit_heads_and_snapshots_as_it_began_between<S>(reader: &S, writer: &S)
where
    S: Store + ReadStore,
{
    let s = main_stream("account", 1);
    append(writer, s, 0, &[page(0, 1)]).await.unwrap();
    put_snapshot(writer, s, &snapshot(0, "v1")).await.unwrap();
    let mut reads = reader.begin_read().await.unwrap();
    append(writer, s, 1, &[page(1, 2)]).await.unwrap();
    put_snapshot(writer, s, &snapshot(1, "v1")).await.unwrap();
    let head = reads.head(s).await.unwrap();
    assert_eq!(
        (head.next_sequence, head.last_recorded_at),
        (1, Some(at(0))),
        "the head as the unit began"
    );
    assert_eq!(
        reads.read_snapshot(s).await,
        Ok(Some(snapshot(0, "v1"))),
        "the snapshot as the unit began"
    );
    assert_eq!(
        reads.read_snapshot(main_stream("account", 2)).await,
        Ok(None)
    );
    drop(reads);
    let mut later = reader.begin_read().await.unwrap();
    assert_eq!(later.head(s).await.unwrap().next_sequence, 2);
    assert_eq!(later.read_snapshot(s).await, Ok(Some(snapshot(1, "v1"))));
}

pub async fn a_read_unit_heads_and_snapshots_as_it_began<S>((reader, writer): (S, S))
where
    S: Store + ReadStore,
{
    a_read_unit_heads_and_snapshots_as_it_began_between(&reader, &writer).await;
}

pub async fn a_read_unit_heads_and_snapshots_as_it_began_through_one_handle<S>(store: S)
where
    S: Store + ReadStore,
{
    a_read_unit_heads_and_snapshots_as_it_began_between(&store, &store).await;
}

#[cfg(feature = "delete")]
/// A stream deleted after a read unit began keeps, through the unit, its
/// head and its snapshot as well as its pages.
async fn a_read_unit_keeps_the_head_and_snapshot_of_a_stream_deleted_after_it_began_between<S>(
    reader: &S,
    writer: &S,
) where
    S: Store + ReadStore + Delete,
{
    let s = main_stream("account", 1);
    append(writer, s, 0, &[page(0, 1), page(1, 2)])
        .await
        .unwrap();
    put_snapshot(writer, s, &snapshot(1, "v1")).await.unwrap();
    let mut reads = reader.begin_read().await.unwrap();
    assert_eq!(writer.delete(s, 2, &deleting(), &[]).await, Ok(2));
    let head = reads.head(s).await.unwrap();
    assert_eq!(
        (head.next_sequence, head.last_recorded_at),
        (2, Some(at(1)))
    );
    assert_eq!(reads.read_snapshot(s).await, Ok(Some(snapshot(1, "v1"))));
    drop(reads);
    let mut later = reader.begin_read().await.unwrap();
    assert_eq!(later.head(s).await.unwrap().next_sequence, 3);
    assert_eq!(later.read_snapshot(s).await, Ok(None));
}

#[cfg(feature = "delete")]
pub async fn a_read_unit_keeps_the_head_and_snapshot_of_a_stream_deleted_after_it_began<S>(
    (reader, writer): (S, S),
) where
    S: Store + ReadStore + Delete,
{
    a_read_unit_keeps_the_head_and_snapshot_of_a_stream_deleted_after_it_began_between(
        &reader, &writer,
    )
    .await;
}

#[cfg(feature = "delete")]
pub async fn a_read_unit_keeps_the_head_and_snapshot_of_a_stream_deleted_after_it_began_through_one_handle<
    S,
>(
    store: S,
) where
    S: Store + ReadStore + Delete,
{
    a_read_unit_keeps_the_head_and_snapshot_of_a_stream_deleted_after_it_began_between(
        &store, &store,
    )
    .await;
}

/// Why: main and an edition may hold the same root. A read unit reads each
/// alone: its events, its head and its snapshot.
pub async fn a_read_unit_reads_a_stream_by_its_whole_key<S>(store: S)
where
    S: Store + ReadStore,
{
    let main = main_stream("account", 1);
    let what_if = edition_stream("account", 1, "what-if");
    append(&store, main, 0, &[page(0, 1), page(1, 1)])
        .await
        .unwrap();
    put_snapshot(&store, main, &snapshot(1, "v1"))
        .await
        .unwrap();
    {
        let mut reads = store.begin_read().await.unwrap();
        assert_eq!(reads.read(what_if, 0, None).await.unwrap().pages, []);
        assert_eq!(reads.head(what_if).await.unwrap().next_sequence, 0);
        assert_eq!(reads.read_snapshot(what_if).await, Ok(None));
    }
    append(&store, what_if, 0, &[page(0, 5)]).await.unwrap();
    put_snapshot(&store, what_if, &snapshot(0, "v2"))
        .await
        .unwrap();
    let mut reads = store.begin_read().await.unwrap();
    assert_eq!(
        reads.read(what_if, 0, None).await.unwrap().pages,
        [page(0, 5)]
    );
    let its_own = Ok(Some(snapshot(0, "v2")));
    assert_eq!(reads.read_snapshot(what_if).await, its_own);
    assert_eq!(reads.read_snapshot(main).await, Ok(Some(snapshot(1, "v1"))));
    let both = covers(&[main, what_if]);
    assert_eq!(reads.covers("account").await, Ok(both));
}

// --------------------------------------------------------- watch (opt-in)

/// `store`'s token now, asked twice: nothing committed in between.
async fn steady<S: Watch>(store: &S, what: &str) -> crate::store::ChangeToken {
    let token = store.change_token().await.unwrap();
    assert_eq!(
        store.change_token().await,
        Ok(token),
        "the token holds with nothing committed, after {what}"
    );
    token
}

pub async fn a_change_token_changes_when_its_own_store_commits<S>(store: S)
where
    S: Store + Watch,
{
    let first = main_stream("account", 1);
    let empty = steady(&store, "nothing").await;
    append(&store, first, 0, &[page(0, 1)]).await.unwrap();
    let appended = steady(&store, "an append").await;
    assert_ne!(appended, empty, "an append");
    store.read(first, 0, None).await.unwrap();
    store.covers("account").await.unwrap();
    store.find_command(first, command(1)).await.unwrap();
    store.read_snapshot(first).await.unwrap();
    assert_eq!(
        store.change_token().await,
        Ok(appended),
        "reads commit nothing"
    );
    put(&store, key("h", first), 1).await.unwrap();
    let committed = steady(&store, "a position-only write").await;
    assert_ne!(committed, appended, "a position-only write is a commit");
}

pub async fn a_change_token_changes_when_another_handle_commits<S>((watcher, writer): (S, S))
where
    S: Store + Watch,
{
    let s = main_stream("account", 1);
    let empty = steady(&watcher, "nothing").await;
    append(&writer, s, 0, &[page(0, 1)]).await.unwrap();
    let created = steady(&watcher, "a stream created").await;
    assert_ne!(created, empty, "another handle's append");
    put(&writer, key("h", s), 1).await.unwrap();
    let grown = steady(&watcher, "a position-only write").await;
    assert_ne!(grown, created, "another handle's position-only write");
}

// -------------------------------------------------------- notify (opt-in)

/// Whether `wait` has resolved, polled once (no runtime needed: the checks
/// stay runtime-agnostic).
fn resolved(wait: &mut crate::CommitWait) -> bool {
    use std::task::{Context, Poll, Waker};
    let mut cx = Context::from_waker(Waker::noop());
    std::pin::Pin::new(wait).poll(&mut cx) == Poll::Ready(())
}

/// A wait armed before a commit resolves after it lands: an append, a
/// position-only write; one armed after a commit waits for the next; reads
/// and a refused write resolve nothing.
pub async fn a_commit_wakes_a_wait_armed_before_it<S>(store: S)
where
    S: Store + CommitNotify,
{
    let s = main_stream("account", 1);
    let mut first = store.next_commit();
    assert!(!resolved(&mut first), "nothing committed yet");
    store.read(s, 0, None).await.unwrap();
    store.head(s).await.unwrap();
    store.covers("account").await.unwrap();
    store.find_command(s, command(1)).await.unwrap();
    store.read_snapshot(s).await.unwrap();
    assert!(!resolved(&mut first), "reads commit nothing");
    append(&store, s, 0, &[page(0, 1)]).await.unwrap();
    assert!(
        resolved(&mut first),
        "an append wakes a wait armed before it"
    );
    let mut second = store.next_commit();
    assert!(
        !resolved(&mut second),
        "a wait armed after a commit waits for the next"
    );
    assert_eq!(
        append(&store, s, 0, &[page(0, 2)]).await,
        Err(conflict(s, 0, 1)),
        "a stale append is refused"
    );
    assert!(!resolved(&mut second), "a refused write commits nothing");
    put(&store, key("h", s), 1).await.unwrap();
    assert!(resolved(&mut second), "a position-only write is a commit");
}

/// A commit through one handle wakes a wait armed on the other: the
/// handles share one store's commits.
pub async fn a_commit_through_another_handle_wakes_a_wait<S>((watcher, writer): (S, S))
where
    S: Store + CommitNotify,
{
    let s = main_stream("account", 1);
    let mut wait = watcher.next_commit();
    assert!(!resolved(&mut wait), "nothing committed yet");
    append(&writer, s, 0, &[page(0, 1)]).await.unwrap();
    assert!(resolved(&mut wait), "another handle's append");
}

// -------------------------------------------------------- follow (opt-in)

/// What `follower` has to take now, of `what`. Polled once (no runtime needed):
/// a call that answered has told it.
fn handed(follower: &mut Follower, what: &str) -> Vec<Touched> {
    use std::task::{Context, Poll, Waker};
    let mut next = std::pin::pin!(follower.next());
    match next.as_mut().poll(&mut Context::from_waker(Waker::noop())) {
        Poll::Ready(handed) => {
            assert!(!handed.is_empty(), "{what}: woken with no stream");
            handed
        }
        Poll::Pending => Vec::new(),
    }
}

/// Require `follower` to have exactly the streams of `want` to take now, each
/// once, from the first event written to its head, with every event of it, in
/// any order; none to take if `want` is empty.
fn assert_handed(follower: &mut Follower, want: &[(StreamRef<'_>, Range<u64>)], what: &str) {
    let handed = handed(follower, what);
    let sequences = |pages: &[Arc<EventPage>]| -> Vec<u64> {
        pages.iter().map(|page| page.plain_sequence()).collect()
    };
    let handed: Vec<_> = (handed.iter())
        .map(|told| (&told.stream, told.from..told.head, sequences(&told.pages)))
        .collect();
    let want: Vec<_> = (want.iter())
        .map(|(stream, written)| (stream.to_cover(), written.clone()))
        .collect();
    let of = |(stream, written): &(Cover, Range<u64>)| {
        let events = written.clone().collect::<Vec<u64>>();
        handed.contains(&(stream, written.clone(), events))
    };
    let same = handed.len() == want.len() && want.iter().all(of);
    assert!(same, "{what}: handed {handed:?}, not {want:?}");
}

/// The next that `follower` is handed is the events of `s` that `store` has, as
/// they are stored: `what` was.
async fn assert_handed_as_stored<S: Store>(
    follower: &mut Follower,
    (store, s): (&S, StreamRef<'_>),
    what: &str,
) {
    let told = handed(follower, what);
    let pages = told.iter().flat_map(|told| &told.pages);
    let handed: Vec<EventPage> = pages.map(|page| EventPage::clone(page)).collect();
    assert_eq!(handed, pages_read(store, s).await, "{what}");
}

/// Why (BUS-FEED-004, ruling 442): a handler is given the event that its commit
/// brought, never the store's own copy of it. One that differs, in its bytes or
/// its metadata, would have a handler do now what a replay does not.
pub async fn what_a_follower_is_handed_is_what_is_stored<S>(store: S)
where
    S: Store + CommitNotify,
{
    let s = main_stream("account", 1);
    let mut follower = store.follow();
    append(&store, s, 0, &[page(0, 1), page(1, 2)])
        .await
        .unwrap();
    assert_handed_as_stored(&mut follower, (&store, s), "a commit").await;
}

/// Why (MANAGE-TRACE-002): an event stands at each of its handlers in the trace of the
/// command that recorded it, and that trace is nowhere but beside it: an event read
/// back from the store says nothing of one.
pub async fn a_commits_trace_comes_beside_its_events_and_is_not_stored<S>(store: S)
where
    S: Store + CommitNotify,
{
    let s = main_stream("account", 1);
    let trace = a_trace();
    let mut follower = store.follow();
    let pages = [page(0, 1), page(1, 2)];
    let write = Write {
        trace: Some(&trace),
        ..Write::append("billing", s, 0, &pages)
    };
    store.write(write).await.unwrap();
    append(&store, s, 2, &[page(2, 3)]).await.unwrap();
    let told = handed(&mut follower, "two commits, the first in a trace");
    let of = |sequence| told[0].causes.of(sequence);
    assert_eq!([of(0), of(1)], [Some(&trace); 2]);
    assert_eq!(of(2), None, "recorded in no trace");
    let stored = pages_read(&store, s).await;
    let bytes: Vec<Vec<u8>> = stored.iter().map(Message::encode_to_vec).collect();
    let says = |bytes: &Vec<u8>| bytes.windows(16).any(|at| at == b"0af7651916cd43dd");
    assert!(!bytes.iter().any(says), "a trace is in a stored event");
}

/// Why: a follower attaches, reads what is stored, then waits. A commit
/// between the attaching and its first wait must be there when it waits, or
/// that event is handled only when its stream is next written. What was
/// committed before it attached is its own read's to find.
pub async fn a_follower_misses_no_commit_after_it_attached<S>(store: S)
where
    S: Store + CommitNotify,
{
    let (before, after) = (main_stream("account", 1), main_stream("account", 2));
    append(&store, before, 0, &[page(0, 1)]).await.unwrap();
    let mut follower = store.follow();
    append(&store, after, 0, &[page(0, 1), page(1, 1)])
        .await
        .unwrap();
    assert_handed(&mut follower, &[(after, 0..2)], "a commit before it waits");
    append(&store, after, 2, &[page(2, 1)]).await.unwrap();
    assert_handed(&mut follower, &[(after, 2..3)], "the next commit");
    assert_handed(&mut follower, &[], "nothing since");
}

/// Why: a handler may be busy for minutes while others write. If a commit
/// waited for it, one slow handler would stop every command; if each commit
/// were kept for it, its memory would grow with the events. It costs one
/// entry for each stream behind, at the stream's latest head: an older one
/// would leave the newest event unread. It begins where the first of those
/// commits did: a later start would leave the earlier events unsent to one that
/// is sent what was written and nothing older.
pub async fn a_slow_follower_costs_one_entry_for_each_stream_behind<S>(store: S)
where
    S: Store + CommitNotify,
{
    let (busy, quiet) = (main_stream("account", 1), main_stream("account", 2));
    let mut follower = store.follow();
    for n in 0..20 {
        append(&store, busy, n, &[page(n, 1)]).await.unwrap();
    }
    append(&store, quiet, 0, &[page(0, 1)]).await.unwrap();
    assert_handed(
        &mut follower,
        &[(busy, 0..20), (quiet, 0..1)],
        "21 commits, none taken",
    );
}

/// Why: a refused write stored nothing. Told of it, a handler would look
/// for an event that does not exist, on every lost race.
pub async fn a_refused_write_is_handed_to_nobody<S>(store: S)
where
    S: Store + CommitNotify,
{
    let s = main_stream("account", 1);
    append(&store, s, 0, &[page(0, 1)]).await.unwrap();
    let mut follower = store.follow();
    let stale = append(&store, s, 0, &[page(0, 2)]).await;
    assert_eq!(stale, Err(conflict(s, 0, 1)), "a stale append is refused");
    assert_handed(&mut follower, &[], "a refused write");
}

/// Why: a handler saves its position after each event. Were that commit
/// handed over, every event handled would wake every handler again, each
/// saving again: the store would never be quiet.
pub async fn a_position_saved_is_handed_to_nobody<S>(store: S)
where
    S: Store + CommitNotify,
{
    let s = main_stream("account", 1);
    append(&store, s, 0, &[page(0, 1)]).await.unwrap();
    let mut follower = store.follow();
    put(&store, key("h", s), 1).await.unwrap();
    assert_handed(&mut follower, &[], "a position-only write");
}

/// Why: the store writes a delete's tombstone itself; no aggregate does.
/// Were only commands' writes handed over, every handler of a deleted stream
/// would go on holding what it was told to forget: a deleted stream may get
/// no other event. A delete that deleted nothing wrote nothing, and wakes
/// nobody.
pub async fn a_delete_is_handed_over<S>(store: S)
where
    S: Store + CommitNotify + Delete,
{
    let main = main_stream("account", 1);
    append(&store, main, 0, &[page(0, 1), page(1, 1)])
        .await
        .unwrap();
    let mut follower = store.follow();
    store.delete(main, 2, &deleting(), &[]).await.unwrap();
    assert_handed(
        &mut follower,
        &[(main, 2..3)],
        "a delete, past its tombstone",
    );
    assert_eq!(store.delete(main, 3, &deleting(), &[]).await, Ok(0));
    assert_handed(&mut follower, &[], "a delete that deleted no event");
}

/// Why (ruling 442): a delete's tombstone that is not the one stored is no delete
/// to the handler it comes to.
pub async fn a_deletes_tombstone_is_handed_as_it_is_stored<S>(store: S)
where
    S: Store + CommitNotify + Delete,
{
    let s = main_stream("account", 1);
    append(&store, s, 0, &[page(0, 1)]).await.unwrap();
    let mut follower = store.follow();
    store.delete(s, 1, &deleting(), &[]).await.unwrap();
    assert_handed_as_stored(&mut follower, (&store, s), "a delete").await;
}

/// Why (MANAGE-TRACE-001): a delete is an event of its stream as any other, and what
/// every handler makes of it follows from the request that asked for it.
pub async fn a_deletes_trace_comes_beside_its_tombstone<S>(store: S)
where
    S: Store + CommitNotify + Delete,
{
    let s = main_stream("account", 1);
    append(&store, s, 0, &[page(0, 1)]).await.unwrap();
    let mut follower = store.follow();
    let deleting = deleting();
    let delete = std::pin::pin!(store.delete(s, 1, &deleting, &[]));
    brought(Some(a_trace()), delete).await.unwrap();
    let told = handed(&mut follower, "a delete in a trace");
    assert_eq!(told[0].causes.of(1), Some(&a_trace()));
}

fn a_trace() -> Arc<TraceContext> {
    Arc::new(TraceContext {
        traceparent: "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01".to_string(),
        tracestate: String::new(),
    })
}

/// Why (ruling 423, C-1477): nothing tries a failed event by itself. Were its
/// dead letter handed over as a commit of the stream, the handler would be handed
/// the event again by its own failure, for ever.
pub async fn a_failure_is_handed_to_nobody<S>(store: S)
where
    S: Store + CommitNotify + DeadLetterStore,
{
    let s = main_stream("order", 1);
    append(&store, s, 0, &[page(0, 1)]).await.unwrap();
    let mut follower = store.follow();
    put_failure(&store, "summary", &fails(s, 0, 1))
        .await
        .unwrap();
    assert_handed(&mut follower, &[], "a failure");
}

/// Why: an import may land in a store that is already followed. Its streams
/// are commits like any other; not handed over, none of its events reaches a
/// handler until its stream is next written.
pub async fn every_stream_imported_is_handed_over<S>(store: S)
where
    S: Store + CommitNotify + Import,
{
    let (one, two) = (main_stream("account", 1), main_stream("ledger", 1));
    let mut rows = page_rows(one, &[page(0, 1), page(1, 1)]);
    rows.extend(page_rows(two, &[page(0, 1)]));
    let mut follower = store.follow();
    imported(&store, &rows, "two streams").await;
    assert_handed(&mut follower, &[(one, 0..2), (two, 0..1)], "an import");
}

// ------------------------------------------------------ core's reads (opt-in)

pub async fn read_until_time_is_the_prefix_recorded_by_then<S>(store: S)
where
    S: Store + ReadUntilTime,
{
    let s = main_stream("account", 1);
    let pages: Vec<_> = (0..5).map(|n| page(n, 1)).collect();
    append(&store, s, 0, &pages).await.unwrap();
    let then = store.read_until_time(s, at(2)).await.unwrap();
    assert_eq!(then.pages, pages[..3], "recorded at or before: inclusive");
    assert_eq!(store.read_until_time(s, at(9)).await.unwrap().pages, pages);
    let before = Timestamp::constant(-1, 0);
    assert_eq!(store.read_until_time(s, before).await.unwrap().pages, []);
    assert_eq!(
        store
            .read_until_time(main_stream("account", 2), at(9))
            .await
            .unwrap()
            .pages,
        []
    );
}

pub async fn list_streams_is_every_aggregates_covers_in_order<S>(store: S)
where
    S: Store + ListStreams,
{
    append(&store, main_stream("ledger", 1), 0, &[page(0, 1)])
        .await
        .unwrap();
    append(&store, edition_stream("account", 1, "a"), 0, &[page(0, 1)])
        .await
        .unwrap();
    for s in [main_stream("account", 2), main_stream("account", 1)] {
        append(&store, s, 0, &[page(0, 1)]).await.unwrap();
    }
    append(&store, main_stream("order", 1), 0, &[])
        .await
        .unwrap();
    let mut every = store.covers("account").await.unwrap();
    every.extend(store.covers("ledger").await.unwrap());
    assert_eq!(
        store.list_streams(None).await,
        Ok(heads_of(&store, &every).await)
    );
    assert_eq!(
        every,
        covers(&[
            main_stream("account", 1),
            main_stream("account", 2),
            edition_stream("account", 1, "a"),
            main_stream("ledger", 1),
        ])
    );
}

/// Each cover paired with its stream's head as [`EventStore::head`]
/// answers it: what `list_streams` answers.
async fn heads_of<S: Store>(store: &S, covers: &[Cover]) -> Vec<(Cover, u64)> {
    let mut heads = Vec::new();
    for cover in covers {
        let stream = StreamRef::try_from(cover).unwrap();
        heads.push((
            cover.clone(),
            store.head(stream).await.unwrap().next_sequence,
        ));
    }
    heads
}

/// Decision 14.166, `StreamHead`: each listed stream carries its head, the
/// sequence its next event takes, main's and an edition's alike, so a coordinator
/// tells how far behind a receiver is without reading a stream.
pub async fn list_streams_answers_each_streams_head<S>(store: S)
where
    S: Store + ListStreams,
{
    let (one, three) = (main_stream("account", 1), main_stream("account", 2));
    append(&store, one, 0, &[page(0, 1)]).await.unwrap();
    append(&store, three, 0, &[page(0, 1), page(1, 1), page(2, 1)])
        .await
        .unwrap();
    let what_if = edition_stream("account", 2, "a");
    append(&store, what_if, 0, &[page(0, 2), page(1, 2)])
        .await
        .unwrap();
    append(
        &store,
        main_stream("ledger", 1),
        0,
        &[page(0, 1), page(1, 1)],
    )
    .await
    .unwrap();
    assert_eq!(
        store.list_streams(Some("account")).await,
        Ok(vec![
            (one.to_cover(), 1),
            (three.to_cover(), 3),
            (what_if.to_cover(), 2),
        ]),
        "each stream's own head"
    );
    assert_eq!(
        store.list_streams(None).await,
        Ok(vec![
            (one.to_cover(), 1),
            (three.to_cover(), 3),
            (what_if.to_cover(), 2),
            (main_stream("ledger", 1).to_cover(), 2),
        ])
    );
}

/// Decision 14.128, `ListStreams`' aggregate filter: with an aggregate, exactly
/// that aggregate's covers (every edition's, in `covers`' order), never
/// another's; an aggregate holding no stream lists none.
pub async fn list_streams_for_an_aggregate_is_that_aggregates_covers<S>(store: S)
where
    S: Store + ListStreams,
{
    append(&store, main_stream("ledger", 1), 0, &[page(0, 1)])
        .await
        .unwrap();
    append(&store, edition_stream("account", 1, "a"), 0, &[page(0, 1)])
        .await
        .unwrap();
    for s in [main_stream("account", 2), main_stream("accounts", 1)] {
        append(&store, s, 0, &[page(0, 1)]).await.unwrap();
    }
    let account = covers(&[main_stream("account", 2), edition_stream("account", 1, "a")]);
    assert_eq!(
        store.list_streams(Some("account")).await,
        Ok(heads_of(&store, &account).await),
        "its own streams, of every edition, and not an aggregate it prefixes"
    );
    let ledger = covers(&[main_stream("ledger", 1)]);
    assert_eq!(
        store.list_streams(Some("ledger")).await,
        Ok(heads_of(&store, &ledger).await)
    );
    assert_eq!(store.list_streams(Some("order")).await, Ok(vec![]));
}

/// C-1220: a deleted stream is not listed, whether every aggregate's streams
/// are asked for or its own, and the streams around it are. The store holds it
/// still (`covers`), with the mark that the delete left. A stream written after
/// its tombstone is no deleted one, and one with two events is told from it.
#[cfg(feature = "delete")]
pub async fn list_streams_leaves_out_a_deleted_stream<S>(store: S)
where
    S: Store + ListStreams + Delete,
{
    let streams = [1, 2, 3, 4].map(|root| main_stream("account", root));
    let [before, deleted, after, written] = streams;
    for s in streams {
        append(&store, s, 0, &[page(0, 1), page(1, 1)])
            .await
            .unwrap();
    }
    for s in [deleted, written] {
        store.delete(s, 2, &deleting(), &[]).await.unwrap();
    }
    append(&store, written, 3, &[page(3, 1)]).await.unwrap();
    let listed = vec![
        (before.to_cover(), 2),
        (after.to_cover(), 2),
        (written.to_cover(), 4),
    ];
    assert_eq!(store.list_streams(None).await, Ok(listed.clone()));
    assert_eq!(store.list_streams(Some("account")).await, Ok(listed));
    assert_eq!(store.covers("account").await, Ok(covers(&streams)));
}

/// A handler's record, every stream it holds a position on above 0, in
/// `list_streams`' order, one of an edition the store holds nothing of
/// included; another handler's, and one put back to 0 (a stream forgotten),
/// are not among them.
pub async fn processed_is_a_handlers_record_in_stream_order<S>(store: S)
where
    S: Store + Processed,
{
    let streams = [
        main_stream("ledger", 1),
        edition_stream("account", 1, "a"),
        main_stream("account", 2),
        main_stream("account", 1),
    ];
    for (n, s) in (1..).zip(streams) {
        put(&store, key("h", s), n).await.unwrap();
    }
    put(&store, key("other", main_stream("order", 1)), 4)
        .await
        .unwrap();
    put(&store, key("h", main_stream("order", 1)), 4)
        .await
        .unwrap();
    put(&store, key("h", main_stream("order", 1)), 0)
        .await
        .unwrap();
    assert_eq!(
        store.processed("h").await,
        Ok(vec![
            (main_stream("account", 1).to_cover(), 4),
            (main_stream("account", 2).to_cover(), 3),
            (edition_stream("account", 1, "a").to_cover(), 2),
            (main_stream("ledger", 1).to_cover(), 1),
        ])
    );
    assert_eq!(store.processed("nobody").await, Ok(vec![]));
}

/// A reactor's record is of what it has handled, not of what a copy of it has begun:
/// a catch-up told of the stream would take it for one it has handled some of.
pub async fn processed_leaves_out_a_stream_only_begun_at<S>(store: S)
where
    S: Store + Processed,
{
    let begin = begins(key("reactor-bank", main_stream("order", 1)), 0);
    assert!(begun(&store, begin).await.unwrap().is_some());
    assert_eq!(store.processed("reactor-bank").await, Ok(vec![]));
}

/// A stream that a handler has compensated on, and handled nothing of, is not in its
/// record: its first event is still to be handled.
pub async fn processed_leaves_out_a_stream_only_noted_on<S>(store: S)
where
    S: Store + Processed,
{
    let k = key("policy-hold", main_stream("order", 1));
    store.note_compensation(k, 0).await.unwrap();
    assert_eq!(store.processed(k.handler).await, Ok(vec![]));
}

#[cfg(feature = "delete")]
/// A handler's record of a stream outlives the stream's delete (the stream
/// is kept, with its tombstone); forgotten (its position
/// put back to 0), it is out of the record.
pub async fn a_handlers_record_outlives_a_delete_until_forgotten<S>(store: S)
where
    S: Store + Delete + Processed,
{
    let s = main_stream("account", 1);
    append(&store, s, 0, &[page(0, 1), page(1, 1)])
        .await
        .unwrap();
    put(&store, key("h", s), 2).await.unwrap();
    store.delete(s, 2, &deleting(), &[]).await.unwrap();
    assert_eq!(store.processed("h").await, Ok(vec![(s.to_cover(), 2)]));
    let kept = store.covers("account").await.unwrap();
    assert_eq!(
        heads_of(&store, &kept).await,
        [(s.to_cover(), 3)],
        "the store holds it still, its head past the tombstone: a deleted \
         stream is destroyed, not gone"
    );
    put(&store, key("h", s), 0).await.unwrap();
    assert_eq!(store.processed("h").await, Ok(vec![]), "forgotten");
}

// ------------------------------------------------------- dead letters (opt-in)

/// Why (C-1477, C-0974): the event a handler failed on is its dead letter, and
/// its position stays there, so that the event is the next it is handed,
/// whatever hands it.
pub async fn a_failed_event_is_kept_where_its_handler_stays<S>(store: S)
where
    S: Store + DeadLetterStore,
{
    let k = key("summary", main_stream("order", 1));
    let at_first = fails(k.stream, 0, 1);
    put_failure(&store, k.handler, &at_first).await.unwrap();
    assert_eq!(store.position(k).await, Ok(0));
    let letters = every_letter(&store).await;
    let [letter] = &letters[..] else {
        panic!("one letter: {letters:?}");
    };
    assert_eq!(*letter, at_first.letter(k.handler, letter.id.0));

    let later = key("summary", main_stream("order", 2));
    put(&store, later, 4).await.unwrap();
    let at_four = fails(later.stream, 4, 5);
    put_failure(&store, k.handler, &at_four).await.unwrap();
    assert_eq!(store.position(later).await, Ok(4));
    assert_eq!(every_letter(&store).await.len(), 2);
}

/// The ids of the dead letters of `store` whose events are given again.
pub async fn given_again<S: DeadLetterStore>(store: &S) -> Vec<u64> {
    let given = store.letters_given_again(None, None, None, 100).await;
    let given = given.expect("the store answers");
    given.iter().map(|letter| letter.id.0).collect()
}

/// Why (C-1155, C-2633, C-2635): an event that is given again is no dead letter any more, and
/// is remembered all the same, or a crash before the try would lose it. Failing for good again
/// it leaves a new dead letter, with nothing of the old one, which rests whatever it failed on.
/// Who asks twice for one is told that it was given again before.
pub async fn an_event_given_again_that_fails_leaves_a_new_letter<S>(store: S)
where
    S: Store + DeadLetterStore,
{
    let s = main_stream("order", 1);
    let first = fails(s, 0, 1).counting(9);
    let written = put_failure(&store, "summary", &first).await.unwrap();
    assert!(written.dead_letter, "it is kept");
    let id = every_letter(&store).await[0].id;
    assert_eq!(store.give_again(LetterId(id.0 + 1), at(7)).await, Ok(false));
    for is_first in [true, false] {
        assert_eq!(store.give_again(id, at(7)).await, Ok(is_first));
        assert_eq!(every_letter(&store).await, []);
    }
    let given = store.letters_given_again(Some("summary"), Some(s), None, 9);
    let since = Letter {
        again: Some(at(7)),
        counts: false,
        ..first.letter("summary", id.0)
    };
    assert_eq!(given.await, Ok(vec![since]));

    let again = fails(s, 0, 5);
    let written = put_failure(&store, "summary", &again).await.unwrap();
    assert!(written.dead_letter, "a new one is kept");
    let letters = every_letter(&store).await;
    assert!(letters[0].id > id, "an id of its own: {letters:?}");
    assert_eq!(letters, [again.letter("summary", letters[0].id.0)]);
    assert_eq!(given_again(&store).await, []);
}

/// Why (C-2368, BUS-STUCK-003): two copies of a handler may both fail for good on one event.
/// The second leaves the first one's dead letter as it is, under the id that an operator may
/// have read, and is told so, or he would be alerted twice of one event.
pub async fn a_letter_that_rests_is_left_alone_by_another_copys_failure<S>(store: S)
where
    S: Store + DeadLetterStore,
{
    let s = main_stream("order", 1);
    let first = fails(s, 0, 1);
    put_failure(&store, "summary", &first).await.unwrap();
    let second = fails(s, 0, 5).counting(1);
    let written = put_failure(&store, "summary", &second).await.unwrap();
    assert!(!written.dead_letter && !written.suspended, "{written:?}");
    let letters = every_letter(&store).await;
    assert_eq!(letters, [first.letter("summary", letters[0].id.0)]);
}

/// A dead letter leaves the start of the reactor that it is of: an effect that gave no
/// answer may still be at work, so no copy acts at that event before the start is over.
pub async fn a_failed_event_leaves_its_reactors_start<S>(store: S)
where
    S: Store + DeadLetterStore,
{
    let stream = main_stream("order", 1);
    append(&store, stream, 0, &[page(0, 1)]).await.unwrap();
    let begin = begins(key("reactor-bank", stream), 0);
    let started = begun(&store, begin).await.unwrap();
    let failure = fails(stream, 0, 1);
    put_failure(&store, "reactor-bank", &failure).await.unwrap();
    assert_eq!(begun(&store, begin).await, Ok(None), "it holds");
    assert_eq!(begun(&store, Start { started, ..begin }).await, Ok(started));
    assert_eq!(every_letter(&store).await.len(), 1);
}

/// Why (C-2252, second row): the event of a compensated command is a dead letter for
/// another of its messages. Its handler still stands there, and whoever is given it again
/// has to know.
pub async fn a_failed_event_leaves_its_compensations_note<S>(store: S)
where
    S: Store + DeadLetterStore,
{
    let k = key("policy-hold", main_stream("order", 1));
    append(&store, k.stream, 0, &[page(0, 1)]).await.unwrap();
    store.note_compensation(k, 0).await.unwrap();
    let failure = fails(k.stream, 0, 1);
    put_failure(&store, k.handler, &failure).await.unwrap();
    assert_eq!(every_letter(&store).await.len(), 1);
    assert_eq!(noted(&store, k).await, Ok(true));
}

/// Why (C-1159, C-1477): a dead letter is there exactly as long as its event is
/// unhandled. The step that handles it takes the dead letter in the write that
/// says so, and so does a reset; a dead letter of another handler's, or of
/// another stream's, is of an event still unhandled. A mark that moves
/// nothing has handled nothing.
pub async fn a_position_moved_takes_its_letter_and_no_other<S>(store: S)
where
    S: Store + DeadLetterStore,
{
    let (s, elsewhere) = (main_stream("order", 1), main_stream("order", 2));
    for (from, to) in [(0, 1), (1, 0)] {
        for (handler, stream) in [("summary", s), ("wallet", s), ("summary", elsewhere)] {
            let position = store.position(key(handler, stream)).await.unwrap();
            put_failure(&store, handler, &fails(stream, position, 1))
                .await
                .unwrap();
        }
        let k = key("summary", s);
        let still = [mark(k, from, from)];
        store.write(Write::marks(k.handler, &still)).await.unwrap();
        assert_eq!(every_letter(&store).await.len(), 3, "nothing moved");
        // One whose event is given again goes with it just the same.
        if to > from {
            let letters = every_letter(&store).await;
            let own = letters
                .iter()
                .find(|one| one.handler == k.handler && one.stream == s.to_cover());
            assert_eq!(
                store.give_again(own.expect("its own").id, at(9)).await,
                Ok(true)
            );
        }
        put(&store, k, to).await.unwrap();
        assert_eq!(given_again(&store).await, []);
        let left = every_letter(&store).await;
        let of: Vec<_> = (left.iter())
            .map(|letter| (letter.handler.as_str(), letter.stream.clone()))
            .collect();
        let others = [("wallet", s.to_cover()), ("summary", elsewhere.to_cover())];
        assert_eq!(of, others, "from {from} to {to}");
    }
}

/// Why: of two copies of a handler one may handle the event the other is
/// failing on. Kept, the slower one's failure would be the dead letter of an event
/// that was handled, which nothing ever removes. It is refused, and nothing
/// lands with it.
pub async fn a_failure_where_its_handler_no_longer_stands_is_refused<S>(store: S)
where
    S: Store + DeadLetterStore,
{
    let k = key("summary", main_stream("order", 1));
    let other = key("summary", main_stream("order", 2));
    put(&store, k, 1).await.unwrap();
    for (position, stands) in [(0, 1), (2, 1)] {
        let slow = fails(k.stream, position, 1);
        let marks = [mark(other, 0, 1)];
        let write = Write {
            failure: Some(slow.failed()),
            ..Write::marks(k.handler, &marks)
        };
        assert_eq!(
            store.write(write).await,
            Err(StoreError::position_moved(
                k.handler, k.stream, position, stands
            ))
        );
        assert_eq!(every_letter(&store).await, []);
        assert_eq!(store.position(other).await, Ok(0), "nor its mark");
    }
}

/// Why: a write is all or nothing. A failure kept by a write that was refused
/// would be counted again by the write made in its place.
pub async fn a_write_refused_leaves_none_of_its_failure<S>(store: S)
where
    S: Store + DeadLetterStore,
{
    let k = key("summary", main_stream("order", 1));
    let failure = fails(k.stream, 0, 1);
    let events = [page(1, 1)];
    let gap = Write {
        failure: Some(failure.failed()),
        ..Write::append(k.handler, main_stream("order", 2), 1, &events)
    };
    let refused = store.write(gap).await;
    assert!(
        matches!(refused, Err(StoreError::Conflict { .. })),
        "{refused:?}"
    );
    assert_eq!(every_letter(&store).await, []);
}

/// Why: a step may move past pages its handler is not handed and then fail.
/// The two are one write, so the failure is judged where the write's own mark
/// leaves the handler, and the mark does not take the dead letter that comes with
/// it.
pub async fn a_failure_is_judged_where_its_writes_own_mark_leaves_its_handler<S>(store: S)
where
    S: Store + DeadLetterStore,
{
    let k = key("summary", main_stream("order", 1));
    let failure = fails(k.stream, 2, 1);
    let marks = [mark(k, 0, 2)];
    let write = Write {
        failure: Some(failure.failed()),
        ..Write::marks(k.handler, &marks)
    };
    store.write(write).await.unwrap();
    assert_eq!(store.position(k).await, Ok(2));
    let letters = every_letter(&store).await;
    assert_eq!(letters, [failure.letter(k.handler, letters[0].id.0)]);
}

/// `key`'s handler at the event of `fails` on its stream goes on to `next`, and leaves
/// the event as a dead letter behind it.
async fn goes_on<S: Store>(store: &S, key: PositionKey<'_>, fails: Fails, next: u64) {
    let marks = [mark(key, next_of(store, key).await.unwrap(), next)];
    let fails = fails.behind();
    let write = Write {
        failure: Some(fails.failed()),
        ..Write::marks(key.handler, &marks)
    };
    store.write(write).await.expect("it goes on");
}

/// What a dead letter is told by here: its id, its event's sequence, whether it is
/// behind its handler and whether it counts.
type Told = (u64, u64, bool, bool);

/// Every dead letter the store keeps.
async fn told<S: DeadLetterStore>(store: &S) -> Vec<Told> {
    let told = |one: &Letter| {
        let at = one.event.plain_sequence();
        (one.id.0, at, one.behind, one.counts)
    };
    every_letter(store).await.iter().map(told).collect()
}

/// Why (BUS-STUCK-008, C-2505): what an event had for a stream that is over is told by
/// its dead letter alone, since its handler goes on. So the dead letter stays wherever
/// the position moves, one for each event, beside the one that holds the handler up,
/// which goes as ever.
pub async fn letters_behind_a_handler_stay_wherever_it_moves<S>(store: S)
where
    S: Store + DeadLetterStore,
{
    let k = key("summary", main_stream("order", 1));
    goes_on(&store, k, fails(k.stream, 0, 1), 1).await;
    assert_eq!(store.position(k).await, Ok(1));
    let first = fails(k.stream, 0, 1).behind().letter(k.handler, 1);
    assert_eq!(every_letter(&store).await, [first]);
    goes_on(&store, k, fails(k.stream, 1, 3), 2).await;
    put(&store, k, 3).await.unwrap();
    let held = fails(k.stream, 3, 1).counting(9);
    put_failure(&store, k.handler, &held).await.unwrap();
    let behind = [(1, 0, true, false), (2, 1, true, false)];
    let [first, second] = behind;
    assert_eq!(told(&store).await, [first, second, (3, 3, false, true)]);
    for next in [4, 0, 1] {
        put(&store, k, next).await.unwrap();
        assert_eq!(told(&store).await, behind, "at {next}");
    }
}

/// Why (INGEST-STUCK-001): an ingester's fact that is thrown out is first gone past and then
/// given up, two writes. In between, its dead letter is there still, under the id that the
/// operator holds, and holds nothing up. So it is with an event that rests for one copy while
/// another meets a stream that is over. One whose event is given again and then meets such a
/// stream is a new dead letter, as after any other failure. A dead letter about
/// another event is no such one: it goes with the position.
pub async fn a_letter_that_held_its_handler_is_the_one_behind_it<S>(store: S)
where
    S: Store + DeadLetterStore,
{
    let k = key("summary", main_stream("order", 1));
    let held = fails(k.stream, 0, 1).counting(9);
    put_failure(&store, k.handler, &held).await.unwrap();
    goes_on(&store, k, fails(k.stream, 0, 5), 1).await;
    let now = Letter {
        counts: false,
        ..held.behind().letter(k.handler, 1)
    };
    assert_eq!(every_letter(&store).await, [now]);

    let given = fails(k.stream, 1, 1);
    put_failure(&store, k.handler, &given).await.unwrap();
    let id = every_letter(&store).await[1].id;
    assert_eq!(store.give_again(id, at(7)).await, Ok(true));
    goes_on(&store, k, fails(k.stream, 1, 5), 2).await;
    let left = told(&store).await;
    let new = left.last().expect("the new one").0;
    assert!(new > id.0, "an id of its own: {left:?}");
    let behind = [(1, 0, true, false), (new, 1, true, false)];
    assert_eq!(left, behind);

    let about_another = fails(k.stream, 2, 1);
    put_failure(&store, k.handler, &about_another)
        .await
        .unwrap();
    goes_on(&store, k, fails(k.stream, 3, 1), 4).await;
    let left = told(&store).await;
    let new = left.last().expect("the new one").0;
    let [first, second] = behind;
    assert_eq!(left, [first, second, (new, 3, true, false)]);
}

/// Why (C-2504, C-2626): an operator has such an event given again while its handler stands
/// elsewhere, at a dead letter of its own perhaps. That it fails again leaves a new dead
/// letter of that event, and moves neither the position nor the other one.
pub async fn a_failure_behind_replaces_its_own_letter_alone<S>(store: S)
where
    S: Store + DeadLetterStore,
{
    let k = key("summary", main_stream("order", 1));
    goes_on(&store, k, fails(k.stream, 0, 1), 2).await;
    put_failure(&store, k.handler, &fails(k.stream, 2, 1))
        .await
        .unwrap();
    assert_eq!(store.give_again(LetterId(1), at(7)).await, Ok(true));
    let again = fails(k.stream, 0, 5).behind();
    for is_new in [true, false] {
        let written = put_failure(&store, k.handler, &again).await.unwrap();
        assert_eq!(written.dead_letter, is_new, "the second is another copy's");
        let left = told(&store).await;
        let new = left.last().expect("the new one").0;
        assert_eq!(left, [(2, 2, false, false), (new, 0, true, false)]);
    }
    assert_eq!(every_letter(&store).await[1].failure, cause(5));
    assert_eq!(store.position(k).await, Ok(2));
}

/// Why (C-2504, C-1029): somebody throws the dead letter out, or another copy handles its
/// event, while the event is given again and fails. That is no dead letter of the event:
/// what an operator threw out, or was told is handled, would be there again under
/// another id.
pub async fn a_failure_behind_brings_no_letter_back<S>(store: S)
where
    S: Store + DeadLetterStore,
{
    let k = key("summary", main_stream("order", 1));
    goes_on(&store, k, fails(k.stream, 0, 1), 1).await;
    goes_on(&store, k, fails(k.stream, 1, 1), 2).await;
    assert_eq!(store.discard(LetterId(1), true).await, Ok(true));
    let again = fails(k.stream, 0, 5).behind();
    let refused = StoreError::position_moved(k.handler, k.stream, 0, 2);
    let answer = put_failure(&store, k.handler, &again).await;
    assert_eq!(answer, Err(refused));
    assert_eq!(told(&store).await, [(2, 1, true, false)]);
}

/// Why: a dead letter behind its handler says that the handler has gone on. One of an
/// event that the handler is yet to handle would say so of an event that comes again.
pub async fn a_failure_behind_that_its_handler_has_not_passed_is_refused<S>(store: S)
where
    S: Store + DeadLetterStore,
{
    let k = key("summary", main_stream("order", 1));
    put(&store, k, 1).await.unwrap();
    for position in [1, 2] {
        let fails = fails(k.stream, position, 1).behind();
        let refused = StoreError::position_moved(k.handler, k.stream, position, 1);
        let answer = put_failure(&store, k.handler, &fails).await;
        assert_eq!(answer, Err(refused));
    }
    assert_eq!(told(&store).await, []);
}

/// Why (MANAGE-DISCARD-001): an operator throws out one dead letter, by its id: no other
/// goes with it, the handler stays where it is, whichever kind it was, and whoever names
/// it again hears that there is none. Its id is no later one's.
pub async fn a_letter_is_thrown_out_by_its_id_and_nothing_with_it<S>(store: S)
where
    S: Store + DeadLetterStore,
{
    let (k, other) = (
        key("summary", main_stream("order", 1)),
        key("wallet", main_stream("order", 1)),
    );
    goes_on(&store, k, fails(k.stream, 0, 1), 1).await;
    for handler in [k.handler, other.handler] {
        let position = next_of(&store, key(handler, k.stream)).await.unwrap();
        put_failure(&store, handler, &fails(k.stream, position, 1))
            .await
            .unwrap();
    }
    let ids = || async { Vec::from_iter(told(&store).await.iter().map(|one| one.0)) };
    assert_eq!(ids().await, [1, 2, 3]);
    for (id, left) in [(2, vec![1, 3]), (1, vec![3])] {
        assert_eq!(store.discard(LetterId(id), true).await, Ok(true));
        assert_eq!(ids().await, left);
        assert_eq!(
            store.discard(LetterId(id), true).await,
            Ok(false),
            "gone already"
        );
        assert_eq!(ids().await, left);
    }
    assert_eq!(store.position(k).await, Ok(1));
    assert_eq!(store.discard(LetterId(3), true).await, Ok(true));
    put_failure(&store, k.handler, &fails(k.stream, 1, 1))
        .await
        .unwrap();
    assert_eq!(ids().await, [4]);
}

/// Why: a person looks through the dead letters of the whole store, of one handler
/// or of one stream, a page at a time, and names one by its id. An id given
/// once is never another dead letter's, or a person's word on one would fall on
/// another.
pub async fn letters_are_listed_by_id_of_a_handler_and_of_a_stream<S>(store: S)
where
    S: Store + DeadLetterStore,
{
    let (s, edition) = (main_stream("order", 1), edition_stream("order", 1, "early"));
    let of = [("wallet", s), ("summary", edition), ("summary", s)];
    for (handler, stream) in of {
        put_failure(&store, handler, &fails(stream, 0, 1))
            .await
            .unwrap();
    }
    let ids: Vec<LetterId> = every_letter(&store).await.iter().map(|l| l.id).collect();
    assert!(ids.len() == 3 && ids.is_sorted(), "in id order: {ids:?}");
    for (handler, stream, after, limit, want) in [
        (Some("summary"), None, None, 9, vec![ids[1], ids[2]]),
        (None, Some(s), None, 9, vec![ids[0], ids[2]]),
        (Some("summary"), Some(s), None, 9, vec![ids[2]]),
        (None, Some(edition), None, 9, vec![ids[1]]),
        (None, None, None, 2, vec![ids[0], ids[1]]),
        (None, None, Some(ids[0]), 9, vec![ids[1], ids[2]]),
        (Some("summary"), None, Some(ids[1]), 1, vec![ids[2]]),
        (Some("ghost"), None, None, 9, vec![]),
        (None, None, None, 0, vec![]),
    ] {
        let listed = store.letters(handler, stream, after, limit).await.unwrap();
        let listed: Vec<LetterId> = listed.iter().map(|letter| letter.id).collect();
        assert_eq!(listed, want, "{handler:?} {stream:?} {after:?} {limit}");
    }
    let k = key("summary", s);
    put(&store, k, 1).await.unwrap();
    put_failure(&store, k.handler, &fails(s, 1, 1))
        .await
        .unwrap();
    let last = every_letter(&store).await.last().unwrap().id;
    assert!(
        last > ids[2],
        "a new one, after the last was gone: {last:?}"
    );
}

/// Why: as every store judges a write wrong in two ways alike, a failure is
/// judged last, and in the same place by each.
pub async fn a_write_wrong_in_its_failure_and_another_way_is_refused_alike_by_every_store<S>(
    store: S,
) where
    S: Store + DeadLetterStore,
{
    store_to_be_wrong_about(&store).await;
    let main = main_stream("order", 1);
    let mut wrongs = wrongs();
    wrongs.push(Wrong {
        part: Part::Failure(Box::new(fails(main, 5, 1))),
        refused: StoreError::position_moved(WRONG_OWNER, main, 5, 1),
    });
    the_first_wrong_answers(&store, &wrongs).await;
    assert_eq!(every_letter(&store).await, []);
}

#[cfg(feature = "delete")]
/// Why (C-1811, C-1347): a delete removes what a stream held, and a dead letter
/// holds an event of it whole. A refused delete removes nothing.
pub async fn a_delete_takes_the_letters_on_its_stream<S>(store: S)
where
    S: Store + Delete + DeadLetterStore,
{
    let (s, kept) = (main_stream("order", 1), main_stream("order", 2));
    append(&store, s, 0, &[page(0, 1)]).await.unwrap();
    for (handler, stream) in [("wallet", s), ("summary", s), ("summary", kept)] {
        put_failure(&store, handler, &fails(stream, 0, 1))
            .await
            .unwrap();
    }
    assert_eq!(
        store.delete(s, 0, &deleting(), &[]).await,
        Err(conflict(s, 0, 1))
    );
    assert_eq!(every_letter(&store).await.len(), 3, "a refused delete");
    store.delete(s, 1, &deleting(), &[]).await.unwrap();
    let left = every_letter(&store).await;
    let on: Vec<_> = left.iter().map(|letter| &letter.stream).collect();
    assert_eq!(on, [&kept.to_cover()]);
}

#[cfg(feature = "delete")]
/// Why (C-1811): the event of a dead letter behind its handler is the stream's as any
/// other is: a delete takes both kinds, and a try of it that fails after the delete brings
/// no byte of it back.
pub async fn a_delete_takes_the_letters_behind_a_handler_too<S>(store: S)
where
    S: Store + Delete + DeadLetterStore,
{
    let k = key("summary", main_stream("order", 1));
    let pages = [page(0, 1), page(1, 1), page(2, 1)];
    append(&store, k.stream, 0, &pages).await.unwrap();
    for at in [0, 1] {
        goes_on(&store, k, fails(k.stream, at, 1), at + 1).await;
    }
    put_failure(&store, k.handler, &fails(k.stream, 2, 1))
        .await
        .unwrap();
    assert_eq!(told(&store).await.len(), 3);
    store.delete(k.stream, 3, &deleting(), &[]).await.unwrap();
    assert_eq!(told(&store).await, []);
    let again = fails(k.stream, 0, 1).behind();
    let refused = put_failure(&store, k.handler, &again).await;
    let moved = StoreError::position_moved(k.handler, k.stream, 0, 3);
    assert_eq!(refused, Err(moved));
    assert_eq!(told(&store).await, []);
}

#[cfg(feature = "delete")]
/// Why (C-0881): a handler that failed on the delete itself has not erased its
/// copies, and the dead letter that says so is the only trace of it: a deleted stream
/// has no next event. A stream deleted again changes nothing, that dead letter among
/// it, nor what was kept beside it.
pub async fn a_delete_of_a_deleted_stream_keeps_the_letter_about_the_delete<S>(store: S)
where
    S: Store + Delete + DeadLetterStore,
{
    let k = key("summary", main_stream("order", 1));
    append(&store, k.stream, 0, &[page(0, 1)]).await.unwrap();
    store.delete(k.stream, 1, &deleting(), &[]).await.unwrap();
    put(&store, k, 1).await.unwrap();
    let on_the_delete = Fails {
        event: tombstone::page(1, deleting()),
        ..fails(k.stream, 1, 1)
    };
    let failed = put_failure(&store, k.handler, &on_the_delete).await;
    failed.expect("a letter about the delete");
    let state = snapshot(1, "v1");
    put_snapshot(&store, k.stream, &state).await.unwrap();
    let letters = every_letter(&store).await;
    assert_eq!(letters.len(), 1);

    assert_eq!(store.delete(k.stream, 2, &deleting(), &[]).await, Ok(0));
    assert_eq!(every_letter(&store).await, letters);
    let kept = Ok(Some(state));
    assert_eq!(store.read_snapshot(k.stream).await, kept);
    let pages = store.read(k.stream, 0, None).await.unwrap().pages;
    assert_eq!(pages, [tombstone::page(1, deleting())]);
}

#[cfg(feature = "delete")]
/// Why (C-1811, C-1347): a delete may come while a handler is trying the event
/// it deletes. The failure written after it would bring the event's bytes
/// back, in a dead letter no later delete has a reason to look for. The handler is
/// told that the stream moved, and finds the tombstone. A tombstone it fails
/// on is itself no deleted event, whatever a later delete removed.
pub async fn a_failure_on_an_event_deleted_meanwhile_is_refused<S>(store: S)
where
    S: Store + Delete + DeadLetterStore,
{
    let k = key("summary", main_stream("order", 1));
    append(&store, k.stream, 0, &[page(0, 1), page(1, 1)])
        .await
        .unwrap();
    store.delete(k.stream, 2, &deleting(), &[]).await.unwrap();
    assert_eq!(
        put_failure(&store, k.handler, &fails(k.stream, 0, 1)).await,
        Err(StoreError::position_moved(k.handler, k.stream, 0, 2))
    );
    assert_eq!(every_letter(&store).await, []);

    put(&store, k, 2).await.unwrap();
    let on_tombstone = Fails {
        event: tombstone::page(2, deleting()),
        ..fails(k.stream, 2, 1)
    };
    append(&store, k.stream, 3, &[page(3, 1)]).await.unwrap();
    store.delete(k.stream, 4, &deleting(), &[]).await.unwrap();
    put_failure(&store, k.handler, &on_tombstone).await.unwrap();
    assert_eq!(
        every_letter(&store).await[0].event,
        tombstone::page(2, deleting())
    );
    put(&store, k, 5).await.unwrap();
    append(&store, k.stream, 5, &[page(5, 1)]).await.unwrap();
    put_failure(&store, k.handler, &fails(k.stream, 5, 1))
        .await
        .expect("an event after the latest tombstone");
}

/// Every change to the letters kept is a commit: one kept, one given again
/// and one that goes each change the change token, to a token not seen
/// before.
pub async fn a_letter_kept_given_again_and_gone_change_the_change_token<S>(store: S)
where
    S: Store + DeadLetterStore + Watch,
{
    let k = key("wallet", main_stream("order", 1));
    let mut seen = vec![steady(&store, "nothing").await];
    put_failure(&store, k.handler, &fails(k.stream, 0, 1))
        .await
        .unwrap();
    seen.push(steady(&store, "a letter").await);
    let id = every_letter(&store).await[0].id;
    assert_eq!(store.give_again(id, at(7)).await, Ok(true));
    seen.push(steady(&store, "its event given again").await);
    put(&store, k, 1).await.unwrap();
    seen.push(steady(&store, "its event handled").await);
    put_failure(&store, k.handler, &fails(k.stream, 1, 1))
        .await
        .unwrap();
    seen.push(steady(&store, "another").await);
    let id = every_letter(&store).await[0].id;
    assert_eq!(store.discard(id, true).await, Ok(true));
    seen.push(steady(&store, "thrown out").await);
    for (i, token) in seen.iter().enumerate() {
        assert!(
            !seen[..i].contains(token),
            "change {i} gave a token seen before: {seen:?}"
        );
    }
}

// -------------------------------------------------------------- migrations

/// What every store a fixture of the migrations sections makes holds: one
/// stream and its events, written by whichever build made the store.
pub fn migration_content() -> (StreamRef<'static>, Vec<EventPage>) {
    (main_stream("migrated", 1), vec![page(0, 1), page(1, 2)])
}

/// That `store` holds [`migration_content`], as written, and nothing more
/// on its stream.
async fn holds_the_content<S: Store>(store: &S, what: &str) {
    let (stream, pages) = migration_content();
    let read = store.read(stream, 0, None).await;
    assert_eq!(
        read.map(|slice| slice.pages),
        Ok(pages),
        "{what}: the stream's events, as written"
    );
}

/// `store`'s ledger, which must be answered.
async fn ledger_of<M: Migrations>(store: &M, what: &str) -> Vec<AppliedMigration> {
    match store.applied().await {
        Ok(ledger) => ledger,
        Err(e) => panic!("{what}: the ledger is not answered: {e}"),
    }
}

/// That `ledger` is exactly `build`, each row a success: one row per
/// migration, in order, its version, description and checksum.
fn is_the_build(ledger: &[AppliedMigration], build: &[Migration], what: &str) {
    let rows: Vec<(u64, &str, &[u8], bool)> = ledger
        .iter()
        .map(|r| {
            (
                r.version,
                r.description.as_str(),
                r.checksum.as_slice(),
                r.success,
            )
        })
        .collect();
    let wanted: Vec<(u64, &str, &[u8], bool)> = build
        .iter()
        .map(|m| {
            (
                m.version,
                m.description.as_str(),
                m.checksum.as_slice(),
                true,
            )
        })
        .collect();
    assert_eq!(
        rows, wanted,
        "{what}: the ledger is the build's set, each a success"
    );
}

/// The highest version of `versions`, 0 if none.
fn highest(versions: impl Iterator<Item = u64>) -> u64 {
    versions.max().unwrap_or(0)
}

/// An opened store is current: its ledger is the build's set, every row a
/// success, every line of its info applied, and it validates.
pub async fn an_opened_store_is_current_its_ledger_the_builds_set<S>(store: S)
where
    S: Store + Migrations,
{
    let build = store.migrations();
    let ledger = ledger_of(&store, "an opened store").await;
    is_the_build(&ledger, &build, "an opened store");
    let info = store.info().await.expect("info is answered");
    let lines: Vec<(u64, MigrationStatus)> = info.iter().map(|i| (i.version, i.status)).collect();
    let wanted: Vec<(u64, MigrationStatus)> = build
        .iter()
        .map(|m| (m.version, MigrationStatus::Applied))
        .collect();
    assert_eq!(lines, wanted, "every line of its info applied");
    assert_eq!(store.validate().await, Ok(()), "it validates");
}

/// A run on a current store applies nothing and changes no row.
pub async fn a_run_on_a_current_store_applies_nothing<S>(store: S)
where
    S: Store + Migrations,
{
    let before = ledger_of(&store, "an opened store").await;
    assert_eq!(store.run().await, Ok(vec![]), "nothing to apply");
    assert_eq!(
        ledger_of(&store, "after the run").await,
        before,
        "no row changed"
    );
}

/// A run or an undo to the build's latest changes nothing on an opened
/// store, and a target neither 0 nor in the build is refused, nothing
/// changed.
pub async fn a_run_or_undo_to_the_latest_changes_nothing_and_an_unknown_target_is_refused<S>(
    store: S,
) where
    S: Store + Migrations,
{
    let top = latest(&store.migrations());
    let before = ledger_of(&store, "an opened store").await;
    assert_eq!(store.run_to(top).await, Ok(vec![]), "a run to the latest");
    assert_eq!(
        store.undo_to(top).await,
        Ok(vec![]),
        "an undo to the latest"
    );
    let unknown = StoreError::MigrationUnknown { version: top + 1 };
    assert_eq!(
        store.run_to(top + 1).await,
        Err(unknown.clone()),
        "a run beyond the build"
    );
    assert_eq!(
        store.undo_to(top + 1).await,
        Err(unknown),
        "an undo beyond the build"
    );
    assert_eq!(
        ledger_of(&store, "after them").await,
        before,
        "no row changed"
    );
}

/// What a backend gives the `backup` section: opened stores holding
/// [`migration_content`], backup targets, and the open of a backup.
pub trait BackupFixture {
    type Store: Store + Migrations + Backup<Target = Self::Target>;
    /// Where a backup is written, as the adapter names it.
    type Target;

    /// A store, opened, holding [`migration_content`].
    fn store(&self) -> impl Future<Output = Self::Store>;

    /// A target nothing is at.
    fn vacant(&self) -> Self::Target;

    /// A target something is already at: something that is no backup.
    fn occupied(&self) -> impl Future<Output = Self::Target>;

    /// Whether what [`occupied`](BackupFixture::occupied) put at `target` is
    /// there as it was.
    fn occupied_intact(&self, target: &Self::Target) -> impl Future<Output = bool>;

    /// The backup at `target`, opened as any store is.
    fn open_backup(
        &self,
        target: &Self::Target,
    ) -> impl Future<Output = Result<Self::Store, StoreError>>;
}

/// A backup is the store as it stood, ledger and events, and a copy apart
/// from it: what the store is written after does not reach the backup,
/// and the store is left as it was.
pub async fn a_backup_is_the_store_as_it_stood<F: BackupFixture>(fixture: F) {
    let store = fixture.store().await;
    let ledger = ledger_of(&store, "the store").await;
    let target = fixture.vacant();
    assert_eq!(
        store.backup(&target).await,
        Ok(()),
        "a backup to a vacant target"
    );
    let (stream, _) = migration_content();
    append(&store, stream, 2, &[page(2, 3)])
        .await
        .expect("the store takes a write after its backup");
    assert_eq!(
        ledger_of(&store, "the store, backed up").await,
        ledger,
        "the store's ledger is left as it was"
    );
    let copy = match fixture.open_backup(&target).await {
        Ok(copy) => copy,
        Err(e) => panic!("the backup does not open: {e}"),
    };
    assert_eq!(
        ledger_of(&copy, "the backup").await,
        ledger,
        "the backup's ledger is the store's"
    );
    holds_the_content(&copy, "the backup, the store written after it").await;
}

/// A backup never overwrites: something already at its target, a backup
/// or anything else, refuses it and is left as it was.
pub async fn a_backup_never_overwrites<F: BackupFixture>(fixture: F) {
    let store = fixture.store().await;
    let occupied = fixture.occupied().await;
    let refused = store.backup(&occupied).await;
    assert!(
        matches!(refused, Err(StoreError::BackupExists { .. })),
        "a backup over something already there: {refused:?}"
    );
    assert!(
        fixture.occupied_intact(&occupied).await,
        "what was there is left as it was"
    );
    let target = fixture.vacant();
    assert_eq!(store.backup(&target).await, Ok(()), "the first backup");
    let again = store.backup(&target).await;
    assert!(
        matches!(again, Err(StoreError::BackupExists { .. })),
        "a second backup to one target: {again:?}"
    );
    match fixture.open_backup(&target).await {
        Ok(copy) => holds_the_content(&copy, "the first backup, kept").await,
        Err(e) => panic!("the first backup does not open: {e}"),
    }
}

/// What a backend with a schema gives the `migrate_on_open` section:
/// stores other builds made, at places of its own, each holding
/// [`migration_content`]; one of its opens (a backend runs the section
/// once per open: reading and writing both migrate); and its ledger at a
/// place, read without opening the store there.
pub trait OpenFixture {
    /// Where a store is, as the adapter names it.
    type Location;
    type Store: Store + Migrations;

    /// The build's migration set.
    fn build(&self) -> Vec<Migration>;

    /// A store an older build made: at least one of the build's
    /// migrations not yet applied, those applied unchanged.
    fn older(&self) -> impl Future<Output = Self::Location>;

    /// A store a newer build migrated: a successful row beyond the build's
    /// highest in its ledger.
    fn newer(&self) -> impl Future<Output = Self::Location>;

    /// A store a migration failed in part way: its row not a success.
    fn failed(&self) -> impl Future<Output = Self::Location>;

    /// A store whose applied migration's checksum is not the build's.
    fn changed(&self) -> impl Future<Output = Self::Location>;

    /// The store at `at`, opened by the adapter's open under test.
    fn open(&self, at: &Self::Location) -> impl Future<Output = Result<Self::Store, StoreError>>;

    /// The ledger of the store at `at`, read without opening it (so
    /// migrating nothing), in version order.
    fn ledger(&self, at: &Self::Location) -> impl Future<Output = Vec<AppliedMigration>>;
}

/// Opening an older store runs what is pending first: the rows it had are
/// kept as they were, one success is added per pending migration, its
/// events are kept, and it opens current.
pub async fn opening_an_older_store_runs_what_is_pending_and_keeps_its_events<F: OpenFixture>(
    fixture: F,
) {
    let build = fixture.build();
    let at = fixture.older().await;
    let before = fixture.ledger(&at).await;
    assert!(
        before.len() < build.len(),
        "the fixture's older store has a migration pending"
    );
    let store = match fixture.open(&at).await {
        Ok(store) => store,
        Err(e) => panic!("an older store does not open: {e}"),
    };
    let after = ledger_of(&store, "the opened store").await;
    is_the_build(&after, &build, "the opened store");
    for row in &before {
        assert!(
            after.contains(row),
            "the row of version {} is kept as it was",
            row.version
        );
    }
    holds_the_content(&store, "the opened store").await;
    assert_eq!(
        fixture.ledger(&at).await,
        after,
        "the migration is the store's own, read without opening it"
    );
}

/// Two opens of one older store at once each open it current, and each
/// pending migration is applied once: the migrators take turns under the
/// store's lock.
pub async fn opening_an_older_store_twice_at_once_applies_each_migration_once<F>(fixture: F)
where
    F: OpenFixture,
{
    let build = fixture.build();
    let at = fixture.older().await;
    let (a, b) = futures_join(fixture.open(&at), fixture.open(&at)).await;
    for (opened, which) in [(&a, "the first open"), (&b, "the second open")] {
        if let Err(e) = opened {
            panic!("{which} of an older store fails: {e}");
        }
    }
    is_the_build(&fixture.ledger(&at).await, &build, "after both opens");
}

/// A newer store is refused at open, naming its highest version and the
/// build's, and is left untouched.
pub async fn a_newer_store_is_refused_at_open_untouched<F: OpenFixture>(fixture: F) {
    let build = fixture.build();
    let at = fixture.newer().await;
    let before = fixture.ledger(&at).await;
    let refusal = StoreError::NewerThanBuild {
        applied: highest(before.iter().map(|r| r.version)),
        build: highest(build.iter().map(|m| m.version)),
    };
    let opened = fixture.open(&at).await.map(drop);
    assert_eq!(opened, Err(refusal), "a newer store at open");
    assert_eq!(fixture.ledger(&at).await, before, "left untouched");
}

/// A store a migration failed in is refused at open, naming the version,
/// and is left untouched.
pub async fn a_store_a_migration_failed_in_is_refused_at_open_untouched<F: OpenFixture>(
    fixture: F,
) {
    let at = fixture.failed().await;
    let before = fixture.ledger(&at).await;
    let failed = before
        .iter()
        .find(|r| !r.success)
        .map(|r| r.version)
        .expect("the fixture's failed store has a row not a success");
    let opened = fixture.open(&at).await.map(drop);
    assert_eq!(
        opened,
        Err(StoreError::MigrationFailed { version: failed }),
        "a dirty store at open"
    );
    assert_eq!(fixture.ledger(&at).await, before, "left untouched");
}

/// A store with an applied migration changed since is refused at open,
/// naming the version and the build's name for it, and is left untouched.
pub async fn a_store_with_a_changed_migration_is_refused_at_open_untouched<F: OpenFixture>(
    fixture: F,
) {
    let build = fixture.build();
    let at = fixture.changed().await;
    let before = fixture.ledger(&at).await;
    let changed = before
        .iter()
        .find_map(|r| {
            build
                .iter()
                .find(|m| m.version == r.version && m.checksum != r.checksum)
        })
        .expect("the fixture's changed store has a row whose checksum is not the build's");
    let opened = fixture.open(&at).await.map(drop);
    assert_eq!(
        opened,
        Err(StoreError::MigrationChanged {
            version: changed.version,
            name: changed.description.clone(),
        }),
        "a changed store at open"
    );
    assert_eq!(fixture.ledger(&at).await, before, "left untouched");
}

/// What a backend with [`Backup`] adds for the `migrate_on_open_backup`
/// section (ruling M7): the backups taken of the store at
/// a place, before its schema was changed.
pub trait OpenBackupFixture: OpenFixture {
    /// The backups taken of the store at `at`, oldest first.
    fn backups(&self, at: &Self::Location) -> impl Future<Output = Vec<Self::Location>>;
}

/// Opening a store with migrations pending backs it up first, as it stood: the backup's ledger is the store's before the
/// open, and it holds the store's events.
pub async fn opening_a_store_with_migrations_pending_backs_it_up_first<F>(fixture: F)
where
    F: OpenBackupFixture,
{
    let at = fixture.older().await;
    let before = fixture.ledger(&at).await;
    if let Err(e) = fixture.open(&at).await {
        panic!("an older store does not open: {e}");
    }
    let backups = fixture.backups(&at).await;
    assert_eq!(backups.len(), 1, "one backup, taken by the open");
    assert_eq!(
        fixture.ledger(&backups[0]).await,
        before,
        "the backup is the store before the open"
    );
}

/// An open with nothing pending, and one refused, take no backup.
pub async fn an_open_with_nothing_pending_or_refused_takes_no_backup<F>(fixture: F)
where
    F: OpenBackupFixture,
{
    let at = fixture.older().await;
    drop(fixture.open(&at).await.expect("an older store opens"));
    drop(fixture.open(&at).await.expect("and opens again, current"));
    assert_eq!(
        fixture.backups(&at).await.len(),
        1,
        "the second open, nothing pending, took none"
    );
    let newer = fixture.newer().await;
    assert!(
        fixture.open(&newer).await.is_err(),
        "a newer store is refused"
    );
    assert_eq!(
        fixture.backups(&newer).await.len(),
        0,
        "the refused open took none"
    );
}

/// An undo that reverts something backs the store up first, as it stood;
/// one refused takes none.
pub async fn an_undo_backs_the_store_up_first<F>(fixture: F)
where
    F: OpenBackupFixture,
{
    let build = fixture.build();
    let (below, _) = reversible_tail(&build);
    let at = fixture.older().await;
    let store = fixture.open(&at).await.expect("an older store opens");
    let taken = fixture.backups(&at).await.len();
    let before = fixture.ledger(&at).await;
    assert!(
        store.undo_to(0).await.is_err(),
        "an undo past the irreversible"
    );
    assert_eq!(
        fixture.backups(&at).await.len(),
        taken,
        "a refused undo takes no backup"
    );
    store
        .undo_to(below)
        .await
        .expect("an undo of the reversible tail");
    let backups = fixture.backups(&at).await;
    assert_eq!(backups.len(), taken + 1, "the undo took one backup");
    assert_eq!(
        fixture.ledger(&backups[taken]).await,
        before,
        "the backup is the store before the undo"
    );
}

/// The build's reversible tail, the longest run of migrations at its top
/// with downs, as (the version just below it, its versions ascending). The
/// `migrate_to` sections need one, below an irreversible migration.
fn reversible_tail(build: &[Migration]) -> (u64, Vec<u64>) {
    let mut tail: Vec<u64> = build
        .iter()
        .rev()
        .take_while(|m| m.reversible)
        .map(|m| m.version)
        .collect();
    tail.reverse();
    let below = build
        .iter()
        .rev()
        .find(|m| !m.reversible)
        .map(|m| m.version);
    match (tail.is_empty(), below) {
        (false, Some(below)) => (below, tail),
        _ => panic!(
            "the fixture's build needs reversible migrations at its top, \
             above one that is not"
        ),
    }
}

/// `ledger`'s versions, in its order.
fn versions(ledger: &[AppliedMigration]) -> Vec<u64> {
    ledger.iter().map(|r| r.version).collect()
}

/// An undo to a target reverts every migration applied above it, highest
/// first, through its down: the ledger drops their rows and keeps the
/// rest as they were, and every event is kept.
pub async fn undoing_to_a_target_reverts_what_is_above_it_highest_first<F: OpenFixture>(
    fixture: F,
) {
    let build = fixture.build();
    let (below, tail) = reversible_tail(&build);
    let at = fixture.older().await;
    let store = fixture.open(&at).await.expect("an older store opens");
    let before = ledger_of(&store, "the opened store").await;
    let undone = store
        .undo_to(below)
        .await
        .expect("an undo of the reversible tail");
    let mut highest_first = tail.clone();
    highest_first.reverse();
    assert_eq!(versions(&undone), highest_first, "reverted highest first");
    let kept: Vec<AppliedMigration> = before
        .iter()
        .filter(|r| r.version <= below)
        .cloned()
        .collect();
    assert_eq!(
        ledger_of(&store, "after the undo").await,
        kept,
        "the undone rows dropped, the rest as they were"
    );
    holds_the_content(&store, "after the undo").await;
}

/// A run to a target applies only what is pending at or below it; a run
/// to the latest then applies the rest.
pub async fn running_to_a_target_applies_only_what_is_at_or_below_it<F: OpenFixture>(fixture: F) {
    let build = fixture.build();
    let (below, tail) = reversible_tail(&build);
    let at = fixture.older().await;
    let store = fixture.open(&at).await.expect("an older store opens");
    store
        .undo_to(below)
        .await
        .expect("an undo of the reversible tail");
    assert_eq!(
        store.run_to(below).await,
        Ok(vec![]),
        "nothing pending at or below the target"
    );
    let first = tail[0];
    let applied = store
        .run_to(first)
        .await
        .expect("a run to the tail's first");
    assert_eq!(versions(&applied), [first], "only what is at or below it");
    let rest = store.run().await.expect("a run to the latest");
    assert_eq!(versions(&rest), tail[1..], "then the rest");
    is_the_build(&ledger_of(&store, "run").await, &build, "run to the latest");
    holds_the_content(&store, "run again").await;
}

/// An undo past a migration with no down is refused, naming it, and
/// changes nothing, not even the reversible migrations above it.
pub async fn undoing_past_an_irreversible_migration_is_refused_and_changes_nothing<F>(fixture: F)
where
    F: OpenFixture,
{
    let build = fixture.build();
    let (below, _) = reversible_tail(&build);
    let at = fixture.older().await;
    let store = fixture.open(&at).await.expect("an older store opens");
    let before = ledger_of(&store, "the opened store").await;
    assert_eq!(
        store.undo_to(0).await,
        Err(StoreError::MigrationIrreversible { version: below }),
        "an undo past the highest irreversible"
    );
    assert_eq!(
        ledger_of(&store, "after the refusal").await,
        before,
        "nothing changed"
    );
}

/// Both futures run to their ends, polled in turn on the caller's task:
/// the suite takes no runtime of its own.
async fn futures_join<A: Future, B: Future>(a: A, b: B) -> (A::Output, B::Output) {
    let mut a = std::pin::pin!(a);
    let mut b = std::pin::pin!(b);
    let mut ra = None;
    let mut rb = None;
    std::future::poll_fn(|cx| {
        if ra.is_none() {
            if let std::task::Poll::Ready(v) = a.as_mut().poll(cx) {
                ra = Some(v);
            }
        }
        if rb.is_none() {
            if let std::task::Poll::Ready(v) = b.as_mut().poll(cx) {
                rb = Some(v);
            }
        }
        if ra.is_some() && rb.is_some() {
            std::task::Poll::Ready(())
        } else {
            std::task::Poll::Pending
        }
    })
    .await;
    (
        ra.expect("polled to its end"),
        rb.expect("polled to its end"),
    )
}

// ------------------------------------------------------------ export (opt-in)

/// An exported row, its stored bytes decoded: what the export checks
/// compare. A page's decoded sequence must be the one the store keeps it
/// at, and a dead letter's event the one the dead letter holds.
#[derive(Clone, PartialEq, Debug)]
enum Exported {
    Page(Cover, Box<EventPage>),
    Snapshot(Cover, Snapshot),
    Position(Cover, String, u64),
    DeadLetter(Box<Letter>),
    Outbox(Cover, String, u64),
    Feed(Cover, u64, Option<Vec<u8>>),
    Fact(Cover, Box<EventPage>),
    SeenFact(SeenFact),
    Suspension(Suspended),
}

/// An exported row's stored snapshot, which must decode.
fn decoded_snapshot(stored: &[u8]) -> Snapshot {
    Snapshot::decode(stored).unwrap_or_else(|e| panic!("an exported snapshot does not decode: {e}"))
}

/// An exported row's stored page, which must decode and be the one at `sequence`.
fn decoded_page(stored: &[u8], sequence: u64) -> Box<EventPage> {
    let page = EventPage::decode(stored)
        .unwrap_or_else(|e| panic!("an exported page does not decode: {e}"));
    assert_eq!(
        page.plain_sequence(),
        sequence,
        "a page is exported at the sequence it holds"
    );
    Box::new(page)
}

/// `rows`, decoded, panicking on a row that does not decode or does not
/// agree with its own key.
fn exported(rows: Vec<ExportRow>) -> Vec<Exported> {
    rows.into_iter()
        .map(|row| match row {
            ExportRow::Page {
                stream,
                sequence,
                stored,
            } => Exported::Page(stream, decoded_page(&stored, sequence)),
            ExportRow::Snapshot { stream, stored } => {
                Exported::Snapshot(stream, decoded_snapshot(&stored))
            }
            ExportRow::Position {
                stream,
                handler,
                next,
            } => Exported::Position(stream, handler, next),
            ExportRow::DeadLetter { letter, stored } => {
                let event = EventPage::decode(stored.as_slice())
                    .unwrap_or_else(|e| panic!("a dead letter's event does not decode: {e}"));
                assert_eq!(event, letter.event, "a letter is exported with its event");
                Exported::DeadLetter(letter)
            }
            ExportRow::Outbox {
                stream,
                hearer,
                sequence,
            } => Exported::Outbox(stream, hearer, sequence),
            ExportRow::Feed {
                stream,
                next,
                place,
            } => Exported::Feed(stream, next, place),
            ExportRow::Fact {
                stream,
                sequence,
                stored,
            } => Exported::Fact(stream, decoded_page(&stored, sequence)),
            ExportRow::SeenFact(seen) => Exported::SeenFact(seen),
            ExportRow::Suspension(suspended) => Exported::Suspension(suspended),
        })
        .collect()
}

/// The store's export, decoded, which must be answered.
async fn export_of<S: Export>(store: &S, what: &str) -> Vec<Exported> {
    match store.export().await {
        Ok(rows) => exported(rows),
        Err(e) => panic!("{what}: the export is not answered: {e}"),
    }
}

/// `stream`'s pages, as exported rows.
fn pages_of(stream: StreamRef<'_>, pages: &[EventPage]) -> Vec<Exported> {
    pages
        .iter()
        .map(|p| Exported::Page(stream.to_cover(), Box::new(p.clone())))
        .collect()
}

/// P1: every kind of row a store keeps is exported, each once: a stream's
/// pages, its snapshot, the position on it and the dead letter on it, in
/// the port's order.
pub async fn export_yields_every_row_kind_once<S>(store: S)
where
    S: Store + Export + DeadLetterStore,
{
    let s = main_stream("account", 1);
    let pages = [page(0, 1), page(1, 2)];
    let positions = [mark(key("h", s), 0, 2)];
    let failure = fails(s, 2, 4).counting(9);
    store
        .write(Write {
            marks: &positions,
            failure: Some(failure.failed()),
            ..Write::append("h", s, 0, &pages)
        })
        .await
        .unwrap();
    put_snapshot(&store, s, &snapshot(1, "v1")).await.unwrap();
    let id = every_letter(&store).await[0].id.0;
    let mut want = pages_of(s, &pages);
    want.extend([
        Exported::Snapshot(s.to_cover(), snapshot(1, "v1")),
        Exported::Position(s.to_cover(), "h".to_string(), 2),
        Exported::DeadLetter(Box::new(failure.letter("h", id))),
    ]);
    assert_eq!(
        export_of(&store, "a store of every kind").await,
        want,
        "pages, then the snapshot, the position and the letter: each once"
    );
}

/// P2: one stream at a time, in `StreamRef`'s order (aggregate, main first,
/// then each edition, then root), whatever order they were written in;
/// within a stream, its pages by sequence.
pub async fn export_orders_a_streams_pages_by_sequence_and_streams_as_list_streams<S>(store: S)
where
    S: Store + Export,
{
    let (ledger, account2, account1) = (
        main_stream("ledger", 1),
        main_stream("account", 2),
        main_stream("account", 1),
    );
    let what_if = edition_stream("account", 1, "a");
    append(&store, ledger, 0, &[page(0, 1)]).await.unwrap();
    append(&store, account2, 0, &[page(0, 2)]).await.unwrap();
    append(&store, account1, 0, &[page(0, 3)]).await.unwrap();
    append(&store, account1, 1, &[page(1, 4), page(2, 5)])
        .await
        .unwrap();
    append(&store, what_if, 0, &[page(0, 6)]).await.unwrap();
    let mut want = pages_of(account1, &[page(0, 3), page(1, 4), page(2, 5)]);
    want.extend(pages_of(account2, &[page(0, 2)]));
    want.extend(pages_of(what_if, &[page(0, 6)]));
    want.extend(pages_of(ledger, &[page(0, 1)]));
    assert_eq!(export_of(&store, "four streams").await, want);
}

/// P3: an edition stream's export is its own rows alone, and none of
/// main's of its root.
pub async fn export_of_an_edition_stream_holds_only_its_own_rows<S>(store: S)
where
    S: Store + Export,
{
    let main = main_stream("account", 1);
    let what_if = edition_stream("account", 1, "x");
    let mains = [page(0, 1), page(1, 2), page(2, 3)];
    append(&store, main, 0, &mains).await.unwrap();
    let own = [page(0, 4), page(1, 4)];
    append(&store, what_if, 0, &own).await.unwrap();
    let mut want = pages_of(main, &mains);
    want.extend(pages_of(what_if, &own));
    assert_eq!(
        export_of(&store, "one root in main and in an edition").await,
        want,
        "each stream's pages under it"
    );
}

/// P4: every position above 0 is exported, a handler's no one lists
/// included, on a stream with no event too; by stream, then handler. A
/// position put back to 0 is none.
pub async fn export_includes_positions_of_a_handler_no_one_names<S>(store: S)
where
    S: Store + Export,
{
    let (account, order) = (main_stream("account", 1), main_stream("order", 9));
    append(&store, account, 0, &[page(0, 1)]).await.unwrap();
    put(&store, key("ghost", order), 5).await.unwrap();
    put(&store, key("ghost", account), 1).await.unwrap();
    put(&store, key("alpha", order), 2).await.unwrap();
    put(&store, key("forgotten", order), 3).await.unwrap();
    put(&store, key("forgotten", order), 0).await.unwrap();
    let mut want = pages_of(account, &[page(0, 1)]);
    want.extend([
        Exported::Position(account.to_cover(), "ghost".to_string(), 1),
        Exported::Position(order.to_cover(), "alpha".to_string(), 2),
        Exported::Position(order.to_cover(), "ghost".to_string(), 5),
    ]);
    assert_eq!(export_of(&store, "positions").await, want);
}

/// A start is of a copy at work, which nobody is when a store is moved: one with
/// nothing but a start exports nothing.
pub async fn export_leaves_out_a_reactors_start<S>(store: S)
where
    S: Store + Export,
{
    let begin = begins(key("reactor-bank", main_stream("order", 1)), 0);
    assert!(begun(&store, begin).await.unwrap().is_some());
    assert_eq!(export_of(&store, "a start").await, []);
}

/// A compensation's note is no row of an export: what an export holds, and so what a
/// store that is moved keeps, is the spec's list, which has none.
pub async fn export_leaves_out_a_compensations_note<S>(store: S)
where
    S: Store + Export,
{
    let k = key("policy-hold", main_stream("order", 1));
    store.note_compensation(k, 0).await.unwrap();
    assert_eq!(export_of(&store, "a note").await, []);
}

/// P5: a dead letter on a stream holding no event, in an aggregate holding
/// none, is exported; a stream's dead letters by handler.
pub async fn export_includes_dead_letters_on_a_stream_with_no_events<S>(store: S)
where
    S: Store + Export + DeadLetterStore,
{
    let failure = fails(main_stream("elsewhere", 1), 0, 1);
    for handler in ["wallet", "summary"] {
        put_failure(&store, handler, &failure).await.unwrap();
    }
    let mut want = every_letter(&store).await;
    want.reverse();
    let want: Vec<_> = (want.into_iter())
        .map(|letter| Exported::DeadLetter(Box::new(letter)))
        .collect();
    assert_eq!(export_of(&store, "letters alone").await, want);
}

/// Poll `first` once, then run `between` to its end, then `first` to its
/// end: forcing `between` into the middle of `first` wherever `first`
/// yields on its first poll. The suite takes no runtime of its own.
async fn interleaved<A: Future, B: Future>(first: A, between: B) -> (A::Output, B::Output) {
    let mut first = std::pin::pin!(first);
    let mut early = None;
    let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
    if let std::task::Poll::Ready(v) = first.as_mut().poll(&mut cx) {
        early = Some(v);
    }
    let middle = between.await;
    let done = match early {
        Some(v) => v,
        None => first.await,
    };
    (done, middle)
}

/// P6: an export is one moment: a write landing while it reads (forced
/// into its first yield) is wholly in it or wholly out of it, never half.
pub async fn export_is_one_moment_while_a_writer_writes<S>((reader, writer): (S, S))
where
    S: Store + Export,
{
    let (s, t) = (main_stream("account", 1), main_stream("ledger", 1));
    append(&reader, s, 0, &[page(0, 1)]).await.unwrap();
    let before = export_of(&reader, "before the write").await;
    let pages = [page(1, 2)];
    let positions = [mark(key("h", t), 0, 1)];
    let write = writer.write(Write {
        marks: &positions,
        ..Write::append("h", s, 1, &pages)
    });
    let (during, written) = interleaved(reader.export(), write).await;
    written.unwrap();
    let during = exported(during.expect("the export during the write is answered"));
    let after = export_of(&reader, "after the write").await;
    assert_ne!(before, after, "the write changed the store");
    assert!(
        during == before || during == after,
        "an export is one moment, the write wholly in or out of it: {during:?}"
    );
}

// ------------------------------------------------------------------ import

/// `pages` of `stream` as import rows.
fn page_rows(stream: StreamRef<'_>, pages: &[EventPage]) -> Vec<ImportRow> {
    pages
        .iter()
        .map(|page| ImportRow::Page {
            stream: stream.to_cover(),
            page: Box::new(page.clone()),
        })
        .collect()
}

/// The store's import of `rows`, which must land.
async fn imported<S: Import>(store: &S, rows: &[ImportRow], what: &str) -> Imported {
    match store.import(rows).await {
        Ok(imported) => imported,
        Err(e) => panic!("{what}: the import is refused: {e}"),
    }
}

/// `stream`'s pages from 0, as the store reads them.
async fn pages_read<S: Store>(store: &S, stream: StreamRef<'_>) -> Vec<EventPage> {
    store.read(stream, 0, None).await.unwrap().pages
}

/// I1: an import lands only into an empty store: into one holding a row,
/// a second import included, it is refused and lands nothing.
pub async fn an_import_into_a_store_holding_a_row_is_refused_and_lands_nothing<S>(store: S)
where
    S: Store + Import,
{
    let (first, second) = (main_stream("account", 1), main_stream("account", 2));
    imported(
        &store,
        &page_rows(first, &[page(0, 1)]),
        "into an empty store",
    )
    .await;
    assert_eq!(
        store.import(&page_rows(second, &[page(0, 2)])).await,
        Err(StoreError::ImportTargetNotEmpty),
        "an import into a store holding a row is refused"
    );
    assert_eq!(pages_read(&store, second).await, [], "nothing of it landed");
    assert_eq!(
        pages_read(&store, first).await,
        [page(0, 1)],
        "and nothing moved"
    );
}

/// The import of one page into `store`, which holds one row of `what`
/// and no event: refused, landing nothing.
async fn refused_over<S: Store + Import>(store: &S, what: &str) {
    let s = main_stream("ledger", 9);
    assert_eq!(
        store.import(&page_rows(s, &[page(0, 1)])).await,
        Err(StoreError::ImportTargetNotEmpty),
        "an import into a store holding {what} is refused"
    );
    assert_eq!(pages_read(store, s).await, [], "nothing of it landed");
}

/// I1b: a snapshot alone makes a store not empty.
pub async fn an_import_into_a_store_holding_only_a_snapshot_is_refused<S>(store: S)
where
    S: Store + Import,
{
    let s = main_stream("account", 1);
    put_snapshot(&store, s, &snapshot(0, "v1")).await.unwrap();
    refused_over(&store, "a snapshot").await;
}

/// I1c: a position alone makes a store not empty.
pub async fn an_import_into_a_store_holding_only_a_position_is_refused<S>(store: S)
where
    S: Store + Import,
{
    put(&store, key("h", main_stream("account", 1)), 1)
        .await
        .unwrap();
    refused_over(&store, "a position").await;
}

/// I1e: a dead letter alone makes a store not empty.
pub async fn an_import_into_a_store_holding_only_a_dead_letter_is_refused<S>(store: S)
where
    S: Store + Import,
{
    let s = main_stream("refused", 1);
    put_failure(&store, "h", &fails(s, 0, 1)).await.unwrap();
    refused_over(&store, "a dead letter").await;
}

/// I1f: an import is one file into an empty store: a second snapshot of
/// a stream, position or dead letter of a handler on it is a bad
/// file, refused naming the row, and nothing lands.
pub async fn an_import_refuses_a_second_row_of_one_key<S>(store: S)
where
    S: Store + Import,
{
    let s = main_stream("account", 1);
    let pages = page_rows(s, &[page(0, 1), page(1, 2)]);
    let snapshot = |n| ImportRow::Snapshot {
        stream: s.to_cover(),
        snapshot: snapshot(n, "v1"),
    };
    let position = |next| ImportRow::Position {
        stream: s.to_cover(),
        handler: "h".to_string(),
        next,
    };
    let letter = |id| ImportRow::DeadLetter(Box::new(fails(s, 1, 1).letter("h", id)));
    for (twice, kind, place) in [
        ([snapshot(0), snapshot(1)], "snapshot", ""),
        ([position(1), position(2)], "position", "h"),
        ([letter(1), letter(2)], "dead-letter", "h"),
    ] {
        let mut rows = pages.clone();
        rows.extend(twice);
        assert_eq!(
            store.import(&rows).await,
            Err(StoreError::import_duplicate_row(s, kind, place)),
            "a second {kind}"
        );
        assert_eq!(pages_read(&store, s).await, [], "nothing landed");
    }
}

/// I1g: a snapshot at or past its stream's head as imported holds events
/// the file does not: refused.
pub async fn an_import_refuses_a_snapshot_past_its_streams_head<S>(store: S)
where
    S: Store + Import,
{
    let s = main_stream("account", 1);
    let mut rows = page_rows(s, &[page(0, 1), page(1, 2)]);
    rows.push(ImportRow::Snapshot {
        stream: s.to_cover(),
        snapshot: snapshot(2, "v1"),
    });
    assert_eq!(
        store.import(&rows).await,
        Err(StoreError::ImportSnapshotPastHead {
            stream: Box::new(s.to_cover()),
            sequence: 2,
            head: 2,
        })
    );
    assert_eq!(
        store.read_snapshot(s).await.unwrap(),
        None,
        "nothing landed"
    );
}

/// I2: an import lands whole or not at all: a stream with a hole refuses
/// the whole import, its other streams included.
pub async fn an_import_lands_whole_or_not_at_all<S>(store: S)
where
    S: Store + Import,
{
    let (whole, holed) = (main_stream("account", 1), main_stream("ledger", 1));
    let mut rows = page_rows(whole, &[page(0, 1), page(1, 2)]);
    rows.extend(page_rows(holed, &[page(0, 3), page(2, 4)]));
    assert_eq!(
        store.import(&rows).await,
        Err(StoreError::discontinuous(holed, 1, 2)),
        "a hole is refused"
    );
    assert_eq!(
        pages_read(&store, whole).await,
        [],
        "no stream of it landed"
    );
    assert_eq!(pages_read(&store, holed).await, []);
    imported(
        &store,
        &page_rows(whole, &[page(0, 1)]),
        "the store is still empty",
    )
    .await;
}

/// I3: each page lands at its own sequence with its own meta (cause,
/// correlation, instant, program version), never restamped, and is found by its
/// command as a written one is.
pub async fn an_import_keeps_each_pages_sequence_and_meta<S>(store: S)
where
    S: Store + Import,
{
    let s = main_stream("account", 1);
    let pages = [correlated(0, 1, 7), page(1, 2), fact_page(2, "pi_1")];
    let counted = imported(&store, &page_rows(s, &pages), "three pages").await;
    assert_eq!(
        counted,
        Imported {
            streams: 1,
            pages: 3,
            ..Imported::default()
        }
    );
    assert_eq!(pages_read(&store, s).await, pages, "each page as given");
    assert_eq!(store.head(s).await.unwrap().last_recorded_at, Some(at(2)));
    assert_eq!(
        store.find_command(s, command(2)).await.unwrap(),
        [page(1, 2)],
        "found by its command"
    );
}

/// I4: a deleted stream lands as deletes leave it: one from its
/// tombstone, one with an earlier tombstone and the hole between; a later write continues after the tombstone.
pub async fn an_import_takes_a_deleted_stream_as_deletes_leave_it<S>(store: S)
where
    S: Store + Import,
{
    let main = main_stream("account", 1);
    let what_if = edition_stream("account", 1, "x");
    let mains = [crate::tombstone::page(5, deleting()), page(6, 1)];
    let own = [
        crate::tombstone::page(3, deleting()),
        crate::tombstone::page(9, deleting()),
    ];
    let mut rows = page_rows(main, &mains);
    rows.extend(page_rows(what_if, &own));
    imported(&store, &rows, "deleted streams").await;
    assert_eq!(pages_read(&store, main).await, mains);
    assert_eq!(store.head(main).await.unwrap().next_sequence, 7);
    assert_eq!(pages_read(&store, what_if).await, own);
    assert_eq!(store.head(what_if).await.unwrap().next_sequence, 10);
    assert_eq!(
        append(&store, main, 7, &[page(7, 2)]).await,
        Ok(8),
        "a write continues after the tombstone"
    );
}

/// I5: the delete's allowance is a hole below the latest tombstone, never
/// one above it.
pub async fn an_import_refuses_a_hole_above_the_latest_tombstone<S>(store: S)
where
    S: Store + Import,
{
    let s = main_stream("account", 1);
    let rows = page_rows(s, &[crate::tombstone::page(5, deleting()), page(7, 1)]);
    assert_eq!(
        store.import(&rows).await,
        Err(StoreError::discontinuous(s, 6, 7))
    );
    assert_eq!(pages_read(&store, s).await, []);
}

/// I8: an imported position reads back, and its handler moves it from
/// there with an ordinary conditional mark.
pub async fn an_imported_position_reads_back_and_a_handler_resumes_from_it<S>(store: S)
where
    S: Store + Import,
{
    let s = main_stream("account", 1);
    let mut rows = page_rows(s, &[page(0, 1), page(1, 2), page(2, 3)]);
    rows.push(ImportRow::Position {
        stream: s.to_cover(),
        handler: "h".to_string(),
        next: 2,
    });
    imported(&store, &rows, "a position").await;
    assert_eq!(next_of(&store, key("h", s)).await.unwrap(), 2);
    let marks = [mark(key("h", s), 2, 3)];
    store
        .write(Write::marks("h", &marks))
        .await
        .expect("the handler resumes from the imported position");
    assert_eq!(next_of(&store, key("h", s)).await.unwrap(), 3);
}

/// I9: an imported snapshot reads back as the stream's.
pub async fn an_imported_snapshot_reads_back<S>(store: S)
where
    S: Store + Import,
{
    let s = main_stream("account", 1);
    let mut rows = page_rows(s, &[page(0, 1), page(1, 2)]);
    rows.push(ImportRow::Snapshot {
        stream: s.to_cover(),
        snapshot: snapshot(1, "v1"),
    });
    imported(&store, &rows, "a snapshot").await;
    assert_eq!(
        store.read_snapshot(s).await.unwrap(),
        Some(snapshot(1, "v1"))
    );
}

/// Why: a store moved keeps its dead letters and their ids, by which an operator
/// holds them: an imported dead letter reads back and is exported as it was, and
/// one kept after the import is given an id above every imported one.
pub async fn an_import_keeps_each_letters_id_and_new_ids_are_above_them<S>(store: S)
where
    S: Store + Import + Export + DeadLetterStore,
{
    let (s, other) = (main_stream("order", 1), main_stream("order", 2));
    let first = fails(s, 0, 1).counting(9).letter("summary", 5);
    let second = fails(other, 0, 5).letter("summary", 9);
    let rows = [&second, &first].map(|letter| ImportRow::DeadLetter(Box::new(letter.clone())));
    let landed = imported(&store, &rows, "two letters").await;
    assert_eq!(landed.dead_letters, 2);
    let both = [first, second];
    assert_eq!(every_letter(&store).await, both);
    let exported = both.map(|letter| Exported::DeadLetter(Box::new(letter)));
    assert_eq!(export_of(&store, "two letters").await, exported);
    put_failure(&store, "wallet", &fails(s, 0, 1))
        .await
        .unwrap();
    let letters = every_letter(&store).await;
    assert!(letters[2].id > LetterId(9), "above every imported id");
}

/// Why: a store moved goes on where it was: a dead letter behind its handler still holds
/// nothing up there, and is found by its event when that fails again. A handler has one of
/// an event at most, and one that holds it up; a file that has two is no store's.
pub async fn imported_letters_behind_a_handler_are_behind_it<S>(store: S)
where
    S: Store + Import + Export + DeadLetterStore,
{
    let s = main_stream("order", 1);
    let behind = |at, id| fails(s, at, 1).behind().letter("summary", id);
    let held = |id| fails(s, 2, 1).letter("summary", id);
    let row = |letter: &Letter| ImportRow::DeadLetter(Box::new(letter.clone()));
    for twice in [held(8), behind(1, 8)] {
        let rows = [behind(1, 3), held(4), twice].map(|one| row(&one));
        let refused = store.import(&rows).await;
        let refused_as = matches!(refused, Err(StoreError::ImportDuplicateRow { .. }));
        assert!(refused_as, "{refused:?}");
    }
    let letters = [held(4), behind(1, 5), behind(0, 7)];
    let mut rows = letters.each_ref().map(row).to_vec();
    rows.push(ImportRow::Position {
        stream: s.to_cover(),
        handler: "summary".to_string(),
        next: 2,
    });
    imported(&store, &rows, "three letters").await;
    assert_eq!(every_letter(&store).await, letters);
    let exported = export_of(&store, "three letters").await;
    let exported = (exported.into_iter()).filter(|row| matches!(row, Exported::DeadLetter(_)));
    let as_kept = letters.map(|letter| Exported::DeadLetter(Box::new(letter)));
    assert_eq!(Vec::from_iter(exported), as_kept);
    let again = fails(s, 0, 1).behind();
    put_failure(&store, "summary", &again).await.unwrap();
    put(&store, key("summary", s), 3).await.unwrap();
    let left = [(5, 1, true, false), (7, 0, true, false)];
    assert_eq!(told(&store).await, left);
}

/// Why (C-2633): a store moved goes on where it was: an event that was given again there is
/// here too, and is on nobody's list.
pub async fn an_imported_letters_event_is_given_again_still<S>(store: S)
where
    S: Store + Import + Export + DeadLetterStore,
{
    let rests = fails(main_stream("order", 1), 0, 1).letter("summary", 3);
    let given = Letter {
        again: Some(at(7)),
        ..fails(main_stream("order", 2), 0, 1).letter("summary", 5)
    };
    let letters = [rests.clone(), given];
    let rows = (letters.clone()).map(|letter| ImportRow::DeadLetter(Box::new(letter)));
    imported(&store, &rows, "two letters").await;
    assert_eq!(every_letter(&store).await, [rests]);
    assert_eq!(given_again(&store).await, [5]);
    let exported = letters.map(|letter| Exported::DeadLetter(Box::new(letter)));
    assert_eq!(export_of(&store, "two letters").await, exported);
}

/// I11: watchers see an import: the change token moves.
pub async fn an_import_moves_the_change_token<S>(store: S)
where
    S: Store + Import + Watch,
{
    let before = steady(&store, "before the import").await;
    imported(
        &store,
        &page_rows(main_stream("account", 1), &[page(0, 1)]),
        "a page",
    )
    .await;
    assert_ne!(
        store.change_token().await.unwrap(),
        before,
        "an import is a commit"
    );
}

/// Why: a store's own export must be one it takes back. A handler's
/// position on a stream of another store's edition
/// crosses in a file that holds no event of that edition.
pub async fn records_of_an_edition_not_held_cross_an_export_and_an_import<S>(store: S)
where
    S: Store + Import + Export,
{
    let at = edition_stream("order", 1, "afar");
    let rows = [ImportRow::Position {
        stream: at.to_cover(),
        handler: "h".to_string(),
        next: 3,
    }];
    imported(&store, &rows, "records of no edition held").await;
    let h = "h".to_string();
    assert_eq!(
        export_of(&store, "the imported store").await,
        vec![Exported::Position(at.to_cover(), h.clone(), 3),]
    );
}

/// I12: the round trip: an export of an imported store is the rows
/// imported, each kind, in the export's order.
pub async fn export_of_an_import_is_its_rows<S>(store: S)
where
    S: Store + Import + Export + DeadLetterStore,
{
    let main = main_stream("account", 1);
    let what_if = edition_stream("account", 1, "x");
    let mains = [page(0, 1), page(1, 2)];
    let own = [page(0, 3), page(1, 3)];
    let letter = fails(main, 2, 4).letter("p", 7);
    let mut rows = page_rows(main, &mains);
    rows.push(ImportRow::Snapshot {
        stream: main.to_cover(),
        snapshot: snapshot(1, "v1"),
    });
    rows.push(ImportRow::Position {
        stream: main.to_cover(),
        handler: "p".to_string(),
        next: 2,
    });
    rows.push(ImportRow::DeadLetter(Box::new(letter.clone())));
    rows.extend(page_rows(what_if, &own));
    imported(&store, &rows, "every kind").await;
    let mut want = pages_of(main, &mains);
    want.extend([
        Exported::Snapshot(main.to_cover(), snapshot(1, "v1")),
        Exported::Position(main.to_cover(), "p".to_string(), 2),
        Exported::DeadLetter(Box::new(letter)),
    ]);
    want.extend(pages_of(what_if, &own));
    assert_eq!(export_of(&store, "the imported store").await, want);
}

// ------------------------------------------------------------------- macro

/// The checks of the shared-handles capability, by name: every check that
/// takes two handles `(a, b)` and needs a commit through one to be seen
/// through the other. [`store_contract!`](crate::store_contract)'s
/// `shared_handles*` sections run exactly these; `tests/it/meta.rs` requires
/// the list and the sections to agree and each check to fail on handles
/// that share nothing. The same properties on one handle are NOT here: the
/// `read_one_handle*` sections and `watch` hold them.
pub const SHARED_HANDLES: &[&str] = &[
    "two_writers_racing_on_one_stream_land_one",
    "two_instances_racing_on_one_position_land_one",
    "two_copies_beginning_at_one_event_begin_one",
    "a_note_and_a_position_that_moves_come_one_after_the_other",
    "a_handler_stands_with_its_note_or_has_moved_on",
    "a_change_token_changes_when_another_handle_commits",
    "a_commit_through_another_handle_wakes_a_wait",
    "a_read_unit_sees_the_store_as_it_began",
    "a_read_unit_heads_and_snapshots_as_it_began",
    #[cfg(feature = "delete")]
    "a_read_unit_keeps_a_stream_deleted_after_it_began",
    #[cfg(feature = "delete")]
    "a_read_unit_keeps_the_head_and_snapshot_of_a_stream_deleted_after_it_began",
    "export_is_one_moment_while_a_writer_writes",
    "two_copies_handing_in_at_one_place_land_one",
    "two_copies_handing_in_of_no_feed_land_both",
    "two_copies_handing_in_one_fact_take_it_in_once",
];

/// One test per check of a section, under the caller's test attribute (its
/// runtime), each on a fresh store (or pair) from the last argument: an
/// expression evaluated once per test, inside its `async fn`, so it may
/// `.await`. `store_contract!(<section>, #[tokio::test], $fresh)` runs a
/// section: `base`, which every store runs, or any other (see the
/// module's table). The `shared_handles*` sections are the capability a
/// single-process store leaves out (the module's header). Several
/// attributes may be given, as `#[tokio::test] #[ignore = "..."]`. Tests
/// are named after their checks, so a backend runs each section in a
/// module of its own.
#[macro_export]
macro_rules! store_contract {
    (base, $(#[$t:meta])+, $f:expr) => {
        $crate::store_contract!(@each [$(#[$t])+], $f;
            append_checks_the_expected_length_and_continuity,
            append_refuses_a_stale_first_sequence,
            a_stream_with_a_nul_in_its_name_is_refused,
            an_empty_append_checks_and_creates_nothing,
            a_probe_lands_and_leaves_the_store_as_it_was,
            read_is_bounded_by_from_and_to,
            a_read_of_no_such_stream_is_empty,
            a_read_past_the_end_is_empty_but_for_the_last_events_time,
            head_is_the_next_sequence_and_the_last_recorded_at,
            a_stream_is_aggregate_edition_and_root,
            covers_orders_main_first_then_by_edition_and_root,
            a_position_needs_no_edition_the_store_holds,
            find_command_finds_a_commands_events_on_its_stream,
            find_command_finds_a_retried_facts_events_by_its_id,
            find_command_finds_a_refusal_fact_on_the_trigger_stream_by_the_refused_id,
            a_store_keeps_the_newest_snapshot_per_stream,
            a_writes_snapshot_lands_with_its_events,
            a_refused_write_leaves_the_earlier_snapshot,
            a_position_is_zero_until_put_then_the_last_put,
            positions_are_per_handler_and_per_stream,
            a_mark_lands_only_over_the_position_it_expects,
            a_second_mark_on_a_stream_is_judged_over_the_first,
            a_write_wrong_in_two_ways_is_refused_alike_by_every_store,
            a_writes_marks_are_its_owners_positions,
            a_reactors_start_is_one_copys_until_it_is_over,
            a_start_ends_as_its_reactors_position_moves,
            a_start_is_no_position,
            a_compensation_is_noted_until_the_position_moves,
            a_compensation_is_noted_only_where_its_handler_stands,
            a_write_lands_its_events_and_positions_together,
            a_refused_write_lands_nothing,
            a_position_only_write_is_a_step_with_no_stream,
            two_writes_in_flight_at_one_expected_length_land_one,
            a_write_that_is_refused_leaves_no_entry,
            a_write_at_a_stale_length_leaves_no_entry,
            the_end_of_a_stream_has_an_entry,
            an_entry_is_of_one_edition,
            an_entry_is_of_one_hearer_to_the_letter,
            every_position_and_every_run_of_a_write_takes_its_entries,
            a_position_takes_its_own_hearers_entries_and_no_others,
            an_entry_goes_in_its_hearers_write_or_not_at_all,
            a_hearer_that_left_keeps_what_it_had_and_gets_no_more,
            an_entry_taken_goes_alone_and_moves_no_position,
            a_write_answers_what_waits_lowest_first,
            a_write_answers_a_page_for_each_hearer,
            what_waits_is_read_page_by_page,
            open_streams_come_page_by_page_each_once,
            the_backlog_counts_each_hearers_entries_and_says_the_oldest,
            an_event_without_a_time_counts_and_has_no_age,
        );
    };
    (callers_time, $(#[$t:meta])+, $f:expr) => {
        $crate::store_contract!(@each [$(#[$t])+], $f;
            a_start_is_over_by_its_callers_time,
        );
    };
    (shared_handles, $(#[$t:meta])+, $f:expr) => {
        $crate::store_contract!(@each [$(#[$t])+], $f;
            two_writers_racing_on_one_stream_land_one,
            two_instances_racing_on_one_position_land_one,
            two_copies_beginning_at_one_event_begin_one,
            a_note_and_a_position_that_moves_come_one_after_the_other,
            a_handler_stands_with_its_note_or_has_moved_on,
        );
    };
    (shared_handles_read, $(#[$t:meta])+, $f:expr) => {
        $crate::store_contract!(@each [$(#[$t])+], $f;
            a_read_unit_sees_the_store_as_it_began,
            a_read_unit_heads_and_snapshots_as_it_began,
        );
    };
    (shared_handles_read_delete, $(#[$t:meta])+, $f:expr) => {
        $crate::store_contract!(@each [$(#[$t])+], $f;
            a_read_unit_keeps_a_stream_deleted_after_it_began,
            a_read_unit_keeps_the_head_and_snapshot_of_a_stream_deleted_after_it_began,
        );
    };
    (shared_handles_watch, $(#[$t:meta])+, $f:expr) => {
        $crate::store_contract!(@each [$(#[$t])+], $f;
            a_change_token_changes_when_another_handle_commits,
        );
    };
    (shared_handles_notify, $(#[$t:meta])+, $f:expr) => {
        $crate::store_contract!(@each [$(#[$t])+], $f;
            a_commit_through_another_handle_wakes_a_wait,
        );
    };
    (delete_not_enabled, $(#[$t:meta])+, $f:expr) => {
        $crate::store_contract!(@each [$(#[$t])+], $f;
            a_delete_is_not_enabled_and_removes_nothing,
        );
    };
    (delete, $(#[$t:meta])+, $f:expr) => {
        $crate::store_contract!(@each [$(#[$t])+], $f;
            a_delete_deletes_a_streams_events_snapshot_and_command_ids,
            a_delete_keeps_the_streams_positions,
            a_delete_deletes_a_snapshot_with_no_events,
            a_deleted_stream_continues_after_its_tombstone,
            a_second_delete_keeps_the_first_tombstone,
            a_delete_at_the_streams_head_removes_it,
            a_delete_at_a_stale_head_is_a_conflict_and_removes_nothing,
            a_delete_of_an_absent_stream_is_at_zero,
            a_delete_never_takes_the_positions_on_its_stream,
            a_delete_is_of_one_editions_stream,
        );
    };
    (read_one_handle, $(#[$t:meta])+, $f:expr) => {
        $crate::store_contract!(@each [$(#[$t])+], $f;
            a_read_unit_sees_the_store_as_it_began_through_one_handle,
            a_read_unit_heads_and_snapshots_as_it_began_through_one_handle,
            a_read_unit_reads_a_stream_by_its_whole_key,
        );
    };
    (read_one_handle_delete, $(#[$t:meta])+, $f:expr) => {
        $crate::store_contract!(@each [$(#[$t])+], $f;
            a_read_unit_keeps_a_stream_deleted_after_it_began_through_one_handle,
            a_read_unit_keeps_the_head_and_snapshot_of_a_stream_deleted_after_it_began_through_one_handle,
        );
    };
    (watch, $(#[$t:meta])+, $f:expr) => {
        $crate::store_contract!(@each [$(#[$t])+], $f;
            a_change_token_changes_when_its_own_store_commits,
        );
    };
    (notify, $(#[$t:meta])+, $f:expr) => {
        $crate::store_contract!(@each [$(#[$t])+], $f;
            a_commit_wakes_a_wait_armed_before_it,
        );
    };
    (follow, $(#[$t:meta])+, $f:expr) => {
        $crate::store_contract!(@each [$(#[$t])+], $f;
            a_follower_misses_no_commit_after_it_attached,
            what_a_follower_is_handed_is_what_is_stored,
            a_commits_trace_comes_beside_its_events_and_is_not_stored,
            a_slow_follower_costs_one_entry_for_each_stream_behind,
            a_refused_write_is_handed_to_nobody,
            a_position_saved_is_handed_to_nobody,
        );
    };
    (follow_delete, $(#[$t:meta])+, $f:expr) => {
        $crate::store_contract!(@each [$(#[$t])+], $f;
            a_delete_is_handed_over,
            a_deletes_tombstone_is_handed_as_it_is_stored,
            a_deletes_trace_comes_beside_its_tombstone,
        );
    };
    (follow_letters, $(#[$t:meta])+, $f:expr) => {
        $crate::store_contract!(@each [$(#[$t])+], $f;
            a_failure_is_handed_to_nobody,
        );
    };
    (follow_import, $(#[$t:meta])+, $f:expr) => {
        $crate::store_contract!(@each [$(#[$t])+], $f;
            every_stream_imported_is_handed_over,
        );
    };
    (until_time, $(#[$t:meta])+, $f:expr) => {
        $crate::store_contract!(@each [$(#[$t])+], $f;
            read_until_time_is_the_prefix_recorded_by_then,
        );
    };
    (list_streams, $(#[$t:meta])+, $f:expr) => {
        $crate::store_contract!(@each [$(#[$t])+], $f;
            list_streams_is_every_aggregates_covers_in_order,
            list_streams_for_an_aggregate_is_that_aggregates_covers,
            list_streams_answers_each_streams_head,
        );
    };
    (list_streams_delete, $(#[$t:meta])+, $f:expr) => {
        $crate::store_contract!(@each [$(#[$t])+], $f;
            list_streams_leaves_out_a_deleted_stream,
        );
    };
    (processed, $(#[$t:meta])+, $f:expr) => {
        $crate::store_contract!(@each [$(#[$t])+], $f;
            processed_is_a_handlers_record_in_stream_order,
            processed_leaves_out_a_stream_only_begun_at,
            processed_leaves_out_a_stream_only_noted_on,
        );
    };
    (processed_delete, $(#[$t:meta])+, $f:expr) => {
        $crate::store_contract!(@each [$(#[$t])+], $f;
            a_handlers_record_outlives_a_delete_until_forgotten,
        );
    };
    (dead_letters, $(#[$t:meta])+, $f:expr) => {
        $crate::store_contract!(@each [$(#[$t])+], $f;
            a_failed_event_is_kept_where_its_handler_stays,
            an_event_given_again_that_fails_leaves_a_new_letter,
            a_letter_that_rests_is_left_alone_by_another_copys_failure,
            a_position_moved_takes_its_letter_and_no_other,
            a_failed_event_leaves_its_reactors_start,
            a_failed_event_leaves_its_compensations_note,
            a_failure_where_its_handler_no_longer_stands_is_refused,
            a_write_refused_leaves_none_of_its_failure,
            a_failure_is_judged_where_its_writes_own_mark_leaves_its_handler,
            letters_are_listed_by_id_of_a_handler_and_of_a_stream,
            letters_behind_a_handler_stay_wherever_it_moves,
            a_letter_that_held_its_handler_is_the_one_behind_it,
            a_failure_behind_replaces_its_own_letter_alone,
            a_failure_behind_brings_no_letter_back,
            a_failure_behind_that_its_handler_has_not_passed_is_refused,
            a_letter_is_thrown_out_by_its_id_and_nothing_with_it,
            a_write_wrong_in_its_failure_and_another_way_is_refused_alike_by_every_store,
            a_dead_letter_takes_its_own_entry_and_none_behind_it,
            the_backlog_has_an_event_waiting_or_dead_and_never_both,
            a_mended_event_and_the_next_that_fails_leave_the_entries_behind_them,
            a_write_answers_of_its_own_stream_alone_and_no_dead_letter,
        );
    };
    (buffer, $(#[$t:meta])+, $f:expr) => {
        $crate::store_contract!(@each [$(#[$t])+], $f;
            facts_land_with_their_feeds_place_numbered_on,
            a_feed_that_stands_elsewhere_takes_nothing_and_says_where,
            a_feeds_place_moves_with_no_fact,
            facts_of_no_feed_are_numbered_by_their_lines,
            a_fact_in_the_buffer_is_no_event,
            a_fact_sent_goes_in_the_write_of_the_position,
            a_write_takes_from_the_buffer_only_where_it_says_so,
            a_fact_refused_is_in_its_dead_letter_alone_and_is_read_there,
            a_fact_left_behind_is_read_at_its_place,
            a_fact_that_is_known_is_confirmed_and_not_taken_in_again,
            a_feed_that_moved_learns_nothing,
            what_is_known_goes_once_it_is_old,
            a_fact_whose_dead_letter_is_thrown_out_is_new_again,
            an_ingesters_open_lines_come_page_by_page,
            the_buffers_backlog_is_each_ingesters_facts_and_the_oldest,
        );
    };
    (shared_handles_buffer, $(#[$t:meta])+, $f:expr) => {
        $crate::store_contract!(@each [$(#[$t])+], $f;
            two_copies_handing_in_at_one_place_land_one,
            two_copies_handing_in_of_no_feed_land_both,
            two_copies_handing_in_one_fact_take_it_in_once,
        );
    };
    (buffer_export_import, $(#[$t:meta])+, $f:expr) => {
        $crate::store_contract!(@each [$(#[$t])+], $f;
            an_export_has_the_facts_that_wait_and_where_the_feeds_stand,
            an_imported_buffer_goes_on_where_it_was,
            an_import_refuses_a_fact_twice_or_that_its_line_never_had,
            an_import_into_a_store_holding_only_a_feed_is_refused,
        );
    };
    (dead_letters_watch, $(#[$t:meta])+, $f:expr) => {
        $crate::store_contract!(@each [$(#[$t])+], $f;
            a_letter_kept_given_again_and_gone_change_the_change_token,
        );
    };
    (dead_letters_delete, $(#[$t:meta])+, $f:expr) => {
        $crate::store_contract!(@each [$(#[$t])+], $f;
            a_delete_takes_the_letters_on_its_stream,
            a_delete_takes_the_letters_behind_a_handler_too,
            a_delete_of_a_deleted_stream_keeps_the_letter_about_the_delete,
            a_failure_on_an_event_deleted_meanwhile_is_refused,
        );
    };
    (export, $(#[$t:meta])+, $f:expr) => {
        $crate::store_contract!(@each [$(#[$t])+], $f;
            export_orders_a_streams_pages_by_sequence_and_streams_as_list_streams,
            export_of_an_edition_stream_holds_only_its_own_rows,
            export_includes_positions_of_a_handler_no_one_names,
            export_leaves_out_a_reactors_start,
            export_leaves_out_a_compensations_note,
            an_event_saved_has_an_entry_for_each_who_has_to_hear_of_it,
            an_event_waits_for_those_alone_who_follow_its_aggregate,
        );
    };
    (export_delete, $(#[$t:meta])+, $f:expr) => {
        $crate::store_contract!(@each [$(#[$t])+], $f;
            a_delete_takes_every_entry_of_its_events_and_the_tombstone_has_its_own,
        );
    };
    (shared_handles_export, $(#[$t:meta])+, $f:expr) => {
        $crate::store_contract!(@each [$(#[$t])+], $f;
            export_is_one_moment_while_a_writer_writes,
        );
    };
    (export_dead_letters, $(#[$t:meta])+, $f:expr) => {
        $crate::store_contract!(@each [$(#[$t])+], $f;
            export_includes_dead_letters_on_a_stream_with_no_events,
        );
    };
    (export_every_kind, $(#[$t:meta])+, $f:expr) => {
        $crate::store_contract!(@each [$(#[$t])+], $f;
            export_yields_every_row_kind_once,
            a_stream_is_open_for_no_hearer_that_has_its_event_as_a_dead_letter,
            a_dead_letter_of_a_suspended_handler_keeps_no_entry,
        );
    };
    (import, $(#[$t:meta])+, $f:expr) => {
        $crate::store_contract!(@each [$(#[$t])+], $f;
            an_import_into_a_store_holding_a_row_is_refused_and_lands_nothing,
            an_import_into_a_store_holding_only_a_snapshot_is_refused,
            an_import_into_a_store_holding_only_a_position_is_refused,
            an_import_into_a_store_holding_only_a_dead_letter_is_refused,
            an_import_refuses_a_second_row_of_one_key,
            an_import_refuses_a_snapshot_past_its_streams_head,
            an_import_lands_whole_or_not_at_all,
            an_import_keeps_each_pages_sequence_and_meta,
            an_import_takes_a_deleted_stream_as_deletes_leave_it,
            an_import_refuses_a_hole_above_the_latest_tombstone,
            an_imported_position_reads_back_and_a_handler_resumes_from_it,
            an_imported_snapshot_reads_back,
        );
    };
    (import_watch, $(#[$t:meta])+, $f:expr) => {
        $crate::store_contract!(@each [$(#[$t])+], $f;
            an_import_moves_the_change_token,
        );
    };
    (export_import, $(#[$t:meta])+, $f:expr) => {
        $crate::store_contract!(@each [$(#[$t])+], $f;
            export_of_an_import_is_its_rows,
            records_of_an_edition_not_held_cross_an_export_and_an_import,
            an_import_keeps_each_letters_id_and_new_ids_are_above_them,
            an_imported_letters_event_is_given_again_still,
            imported_letters_behind_a_handler_are_behind_it,
            an_import_lands_the_entries_it_is_given_and_makes_none,
            an_import_refuses_an_entry_twice_or_without_its_event,
        );
    };
    (rows, $(#[$t:meta])+, $f:expr) => {
        $crate::store_contract!(@each [$(#[$t])+], $f;
            a_row_skipping_a_sequence_is_refused,
            rows_out_of_order_are_refused_whole,
            a_row_into_a_hole_below_the_head_is_refused,
            a_first_row_anywhere_but_zero_is_refused,
            an_editions_stream_runs_on_by_its_own_rows,
            a_damaged_event_is_unreadable_and_named,
        );
    };
    (rows_import, $(#[$t:meta])+, $f:expr) => {
        $crate::store_contract!(@each [$(#[$t])+], $f;
            a_gap_is_refused_after_an_import,
        );
    };
    (rows_dead_letters, $(#[$t:meta])+, $f:expr) => {
        $crate::store_contract!(@each [$(#[$t])+], $f;
            an_undecodable_dead_letter_is_unreadable,
            a_dead_letter_whose_streams_name_is_damaged_is_damage,
        );
    };
    (rows_suspensions, $(#[$t:meta])+, $f:expr) => {
        $crate::store_contract!(@each [$(#[$t])+], $f;
            a_stored_scope_that_is_no_suspensions_is_refused,
            a_stored_instant_that_does_not_decode_is_refused,
        );
    };
    (rows_delete, $(#[$t:meta])+, $f:expr) => {
        $crate::store_contract!(@each [$(#[$t])+], $f;
            a_delete_that_fails_part_way_deletes_nothing,
        );
    };
    (rows_list_streams_delete, $(#[$t:meta])+, $f:expr) => {
        $crate::store_contract!(@each [$(#[$t])+], $f;
            a_damaged_event_keeps_no_stream_out_of_the_listing,
        );
    };
    (races_delete, $(#[$t:meta])+, $f:expr) => {
        $crate::store_contract!(@each [$(#[$t])+], $f;
            a_delete_racing_an_append_is_refused,
            an_append_racing_a_delete_lands_after_its_tombstone,
        );
    };
    (migrations, $(#[$t:meta])+, $f:expr) => {
        $crate::store_contract!(@each [$(#[$t])+], $f;
            an_opened_store_is_current_its_ledger_the_builds_set,
            a_run_on_a_current_store_applies_nothing,
            a_run_or_undo_to_the_latest_changes_nothing_and_an_unknown_target_is_refused,
        );
    };
    (migrate_to, $(#[$t:meta])+, $f:expr) => {
        $crate::store_contract!(@each [$(#[$t])+], $f;
            undoing_to_a_target_reverts_what_is_above_it_highest_first,
            running_to_a_target_applies_only_what_is_at_or_below_it,
            undoing_past_an_irreversible_migration_is_refused_and_changes_nothing,
        );
    };
    (backup, $(#[$t:meta])+, $f:expr) => {
        $crate::store_contract!(@each [$(#[$t])+], $f;
            a_backup_is_the_store_as_it_stood,
            a_backup_never_overwrites,
        );
    };
    (migrate_on_open, $(#[$t:meta])+, $f:expr) => {
        $crate::store_contract!(@each [$(#[$t])+], $f;
            opening_an_older_store_runs_what_is_pending_and_keeps_its_events,
            opening_an_older_store_twice_at_once_applies_each_migration_once,
            a_newer_store_is_refused_at_open_untouched,
            a_store_a_migration_failed_in_is_refused_at_open_untouched,
            a_store_with_a_changed_migration_is_refused_at_open_untouched,
        );
    };
    (migrate_on_open_backup, $(#[$t:meta])+, $f:expr) => {
        $crate::store_contract!(@each [$(#[$t])+], $f;
            opening_a_store_with_migrations_pending_backs_it_up_first,
            an_open_with_nothing_pending_or_refused_takes_no_backup,
            an_undo_backs_the_store_up_first,
        );
    };
    (@each [$($a:tt)*], $f:expr; $check:ident, $($rest:ident,)*) => {
        $($a)*
        async fn $check() {
            $crate::contract::$check($f).await;
        }
        $crate::store_contract!(@each [$($a)*], $f; $($rest,)*);
    };
    (@each [$($a:tt)*], $f:expr;) => {};
}

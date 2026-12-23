//! The conformance suite: what every backend must do, as checks a backend's
//! own tests run, one test per check. annals' store contract moved here and
//! reshaped to the shared ports, joined by core's cases and the opt-in
//! capabilities' sections.
//!
//! **Shape.**
//! - Each check is a `pub async fn` taking a fresh, EMPTY store (or, in a
//!   pair section, two handles `(a, b)` on one fresh store) and panicking,
//!   naming what failed. Pages are opaque to a store (but for a fork's
//!   `EditionCreated`, a framework meta-event): the checks write their own.
//! - The checks are generic over the one trait set, so they run on any
//!   backend under the caller's runtime.
//! - [`store_contract!`](crate::store_contract) stamps one test per check of
//!   a section.
//! - Every check is proven able to fail: `tests/it/meta.rs` runs it on a store
//!   broken on purpose and requires it to catch the bug.
//!
//! **Sections** (a backend runs those whose capabilities it has).
//!
//! Editions are per-stream forks (14.32), each forked explicitly (14.107):
//! the base section holds every store to the fork rule (an unforked stream
//! reads as main's, any other input to it is refused, a forked stream reads
//! main below its fork, main is never written, a position on a stream of an
//! edition no stream is forked in is refused); `editions` adds the
//! administration (listing, ending by enumeration: decision 14.129) and the
//! what-if scenario.
//!
//! | Section | Needs | Takes |
//! |---|---|---|
//! | `base` | [`Store`] | a store |
//! | `purge` | [`Purge`] | a store |
//! | `purge_not_enabled` | [`Purge`], a store built without its `purge` feature | a store |
//! | `editions` | [`Editions`] | a store |
//! | `editions_purge` | [`Editions`], [`Purge`] | a store |
//! | `shared_handles` | [`Store`] | two handles |
//! | `shared_handles_read` | [`ReadStore`] | two handles |
//! | `shared_handles_read_purge` | [`ReadStore`], [`Purge`] | two handles |
//! | `shared_handles_watch` | [`Watch`] | two handles |
//! | `shared_handles_notify` | [`CommitNotify`] | two handles |
//! | `read_one_handle` | [`ReadStore`] | a store |
//! | `read_one_handle_purge` | [`ReadStore`], [`Purge`] | a store |
//! | `read_forks` | [`ReadStore`] | a store |
//! | `watch` (one handle's token moves when it commits) | [`Watch`] | a store |
//! | `notify` (a commit wakes a wait armed before it) | [`CommitNotify`] | a store |
//! | `follow` (a commit is handed over as the streams it wrote) | [`CommitNotify`] | a store |
//! | `follow_editions` | [`CommitNotify`], [`Editions`] | a store |
//! | `follow_purge` | [`CommitNotify`], [`Editions`], [`Purge`] | a store |
//! | `follow_letters` | [`CommitNotify`], [`DeadLetterStore`] | a store |
//! | `follow_import` | [`CommitNotify`], [`Import`] | a store |
//! | `until_time` | [`ReadUntilTime`] | a store |
//! | `correlation` | [`ReadByCorrelation`] | a store |
//! | `list_streams` | [`ListStreams`] | a store |
//! | `processed` | [`Processed`] | a store |
//! | `processed_purge` | [`Processed`], [`Purge`], [`ListStreams`] | a store |
//! | `outbox` | [`Outbox`] | a store |
//! | `outbox_watch` | [`Outbox`], [`Watch`] | a store |
//! | `dead_letters` | [`DeadLetterStore`] | a store |
//! | `dead_letters_watch` | [`DeadLetterStore`], [`Watch`] | a store |
//! | `dead_letters_purge` | [`DeadLetterStore`], [`Purge`] | a store |
//! | `export` | [`Export`] | a store |
//! | `shared_handles_export` | [`Export`] | two handles |
//! | `export_dead_letters` | [`Export`], [`DeadLetterStore`] | a store |
//! | `export_every_kind` | [`Export`], [`DeadLetterStore`], [`Outbox`] | a store |
//! | `import` | [`Import`] | a store |
//! | `import_dead_letters` | [`Import`], [`DeadLetterStore`] | a store |
//! | `import_watch` | [`Import`], [`Watch`] | a store |
//! | `import_keeps_no_runtime_state` | [`Import`], a store keeping no [`RuntimeStore`](crate::RuntimeStore) | a store |
//! | `export_import` | [`Import`], [`Export`], [`DeadLetterStore`] | a store |
//! | `migrations` | [`Migrations`] | an opened store |
//! | `backup` | [`Migrations`], [`Backup`] | a [`BackupFixture`] |
//! | `backup_changes` | [`Migrations`], [`Backup`], [`Changes`] | a [`BackupFixture`] |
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
//! `read_one_handle_purge` check that a read unit keeps its moment (its
//! reads, heads and snapshots, the unknown-edition refusal, a stream purged
//! after it began) while the same handle commits afterwards; `watch`
//! checks that a handle's change token moves when that handle commits. They
//! need the opt-in traits ([`ReadStore`], [`Purge`], [`Watch`]), so they are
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
//! Every open migrates (the owner, 2026-10-31): reading and writing both
//! run what is pending before they serve, and refuse a store newer than
//! the build, dirty, or changed, untouched. Opening is the adapter's, and
//! a store at another build's level is one only the adapter can make, so
//! the last two sections take a fixture: it makes such stores at places of
//! its own, opens them as the adapter does (a backend runs the section
//! once per open), and reads a ledger without opening. A backend with no
//! schema (`MemoryStore`) runs `migrations` and `backup` alone.

use std::future::Future;
use std::ops::Range;

use angzarr_proto::ids::external_fact_id;
use angzarr_proto::uuid::Uuid;
use angzarr_proto::v1::event_meta::Causation;
use angzarr_proto::v1::{command_cause, fact_cause};
use angzarr_proto::v1::{
    event_page, meta_event, AngzarrDeadLetter, ClientCause, CommandCause, ComponentKind, Cover,
    EditionCreated, EditionSummary, EventBook, EventMeta, EventPage, EventRef, FactCause,
    FactOrigin, MetaEvent, Sequence, Snapshot,
};
use angzarr_proto::Any;
use prost::Message;
use prost_types::Timestamp;

use crate::changes::{Changed, Changes};
use crate::error::StoreError;
use crate::migrate::{latest, AppliedMigration, Backup, Migration, MigrationStatus, Migrations};
use crate::notify::{CommitNotify, Follower, Touched};
use crate::readiness::{LetterCount, LetterCounts};
use crate::runtime_store::Suspension;
use crate::store::Purge;
use crate::store::{
    Append, DeadLetter, DeadLetterAt, DeadLetterKey, DeadLetterStore, Editions, EventStore, Export,
    ExportRow, FeedPark, FeedParkMark, Import, ImportRow, Imported, KeptLetter, LetterId,
    ListStreams, Mark, Outbox, OutboxEntry, Park, ParkMark, Position, PositionStore, Processed,
    ReactorState, ReadByCorrelation, ReadStore, ReadUnit, ReadUntilTime, Replay, ReplayOutcome,
    ReplayWarning, StateWrite, Store, Unlanded, Waiting, Watch, Write, Written, NO_ORIGIN,
};
use crate::stream::{PositionKey, StreamRef};
#[cfg(feature = "purge")]
use crate::tombstone;

#[path = "changes_contract.rs"]
pub mod changes;

#[path = "cursors_contract.rs"]
pub mod cursors;

#[path = "runtime_store_contract.rs"]
pub mod runtime_store;

// ------------------------------------------------------------- the fixtures

/// The instant `page(sequence, _)` records.
pub fn at(sequence: u64) -> Timestamp {
    Timestamp {
        seconds: sequence as i64,
        nanos: 0,
    }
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

/// A snapshot after event `sequence`, under `rules`.
pub fn snapshot(sequence: u64, rules: &str) -> Snapshot {
    Snapshot {
        sequence: Some(Sequence::at(sequence)),
        state: Some(Any {
            type_url: "/angzarr.contract.v1.State".to_string(),
            value: sequence.to_be_bytes().to_vec().into(),
        }),
        rules_version: rules.to_string(),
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

/// Outbox entry `n` from `origin`, its message `body`, written past the
/// event at sequence `n` of the `source` stream `n`: a store gives its
/// trigger back as written (decision 14.160).
pub fn entry(n: u8, origin: &str, body: u8) -> OutboxEntry {
    OutboxEntry {
        id: command(n),
        origin: origin.to_string(),
        message: Any {
            type_url: "/angzarr.contract.v1.Message".to_string(),
            value: vec![body; 3].into(),
        },
        edition: None,
        trigger: event_ref(main_stream("source", n), u64::from(n)),
    }
}

/// Outbox entry `n` written by edition `edition`'s processing.
pub fn entry_in(n: u8, origin: &str, body: u8, edition: &str) -> OutboxEntry {
    OutboxEntry {
        edition: Some(edition.to_string()),
        ..entry(n, origin, body)
    }
}

/// Write outbox `entries` alone (a policy step with no position to move):
/// one write per run of entries of one origin, its owner.
pub async fn put_outbox<S: EventStore>(store: &S, entries: &[OutboxEntry]) {
    for run in entries.chunk_by(|a, b| a.origin == b.origin) {
        store
            .write(Write {
                outbox: run,
                ..Write::by(&run[0].origin)
            })
            .await
            .unwrap();
    }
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
            recorded_at: Some(at(sequence)),
            rules_version: "v1".to_string(),
        }),
        sequence: Some(Sequence::at(sequence)),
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

/// A stream's fork into its edition at `sequence`, its fork sequence
/// (decision 14.86): the meta-event `EditionCreated` of a stream forked
/// from main (its parent unset; decision 14.142), as ForkStream appends it;
/// the page's cover names the edition.
pub fn created_page(sequence: u64) -> EventPage {
    let mut page = stamped(sequence, by_command(command(0xF0)), 0xC0);
    page.body = Some(event_page::Body::MetaEvent(MetaEvent {
        kind: Some(meta_event::Kind::Created(EditionCreated { parent: None })),
    }));
    page
}

/// A stream's fork into its edition at `sequence` from edition `parent`
/// (decision 14.142): the `EditionCreated` naming its parent, as ForkStream
/// appends it.
pub fn created_from(sequence: u64, parent: &str) -> EventPage {
    let mut page = created_page(sequence);
    page.body = Some(event_page::Body::MetaEvent(MetaEvent {
        kind: Some(meta_event::Kind::Created(EditionCreated {
            parent: Some(parent.to_string()),
        })),
    }));
    page
}

/// What `EndEdition` stamps each stream's `EditionEnded` with: the meta of
/// one administrative write (decision 14.129).
pub fn ended_meta() -> EventMeta {
    let mut page = stamped(0xE0, by_command(command(0xE0)), 0xE0);
    page.meta.take().expect("stamped pages carry meta")
}

/// A stream's end in its edition at `sequence`: the meta-event
/// `EditionEnded`, stamped [`ended_meta`], as `EndEdition` appends it.
pub fn ended_page(sequence: u64) -> EventPage {
    crate::store::edition_ended(sequence, &ended_meta())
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

/// A reactor's step on `key`'s stream: its position moved to `next` from
/// where it stands, with `state`, in one write.
async fn put_state<S: Store>(
    store: &S,
    key: PositionKey<'_>,
    next: u64,
    state: &Snapshot,
) -> Result<Written, StoreError> {
    let marks = [mark(key, next_of(store, key).await?, next)];
    let expected = version_of(store, key).await;
    let write = Write {
        reactor_state: Some(StateWrite {
            stream: key.stream,
            expected,
            state,
        }),
        ..Write::marks(key.handler, &marks)
    };
    store.write(write).await
}

/// `key`'s reactor's state alone, its version apart.
async fn state_of<S: Store>(
    store: &S,
    key: PositionKey<'_>,
) -> Result<Option<Snapshot>, StoreError> {
    Ok(store.read_reactor_state(key).await?.state)
}

/// The version `key`'s reactor's state is at.
async fn version_of<S: Store>(store: &S, key: PositionKey<'_>) -> u64 {
    store.read_reactor_state(key).await.unwrap().version
}

/// A refusal's answer of `key`'s reactor: `state` over the version it
/// `read`, and no position moved.
async fn answer<S: Store>(
    store: &S,
    key: PositionKey<'_>,
    read: &ReactorState,
    state: &Snapshot,
) -> Result<Written, StoreError> {
    let write = Write {
        reactor_state: Some(StateWrite {
            stream: key.stream,
            expected: read.version,
            state,
        }),
        ..Write::by(key.handler)
    };
    store.write(write).await
}

/// The refusal of a write of `key`'s reactor's state over the version it
/// `read`, the store holding it as `now`.
fn state_moved(
    key: PositionKey<'_>,
    read: &ReactorState,
    now: &ReactorState,
) -> Result<Written, StoreError> {
    let (read, now) = (read.version, now.version);
    Err(StoreError::reactor_state_moved(
        key.handler,
        key.stream,
        read,
        now,
    ))
}

/// Where `key`'s handler is on its stream.
async fn next_of<S: PositionStore>(store: &S, key: PositionKey<'_>) -> Result<u64, StoreError> {
    Ok(store.position(key).await?.next)
}

/// The position at `next` of a handler that waits on nothing there.
fn stands(next: u64) -> Position {
    Position {
        next,
        waiting: None,
    }
}

/// `key`'s handler's mark on its stream, from `expected` to `next`, the
/// handler waiting on nothing there.
pub fn mark(key: PositionKey<'_>, expected: u64, next: u64) -> Mark<'_> {
    Mark {
        stream: key.stream,
        expected,
        next,
        waiting: None,
    }
}

/// The code a failed handler's mark holds in these checks.
const CODE: &str = "shop-refused";

/// Stopped by the failure of code [`CODE`].
fn failed() -> Option<Waiting> {
    Some(Waiting::Failed(CODE.to_string()))
}

/// Stopped by the failure of code [`CODE`] of the aggregate `kitchen`.
fn awaits_target() -> Waiting {
    Waiting::Target {
        code: CODE.to_string(),
        target: "kitchen".to_string(),
    }
}

/// The position at `next` of a handler waiting there as `waiting` says.
fn waits(next: u64, waiting: Waiting) -> Position {
    Position {
        next,
        waiting: Some(waiting),
    }
}

/// `key`'s handler's write of one mark and nothing else, from `expected` to
/// `next`, leaving it waiting as `waiting` says.
async fn put_waiting<S: EventStore>(
    store: &S,
    key: PositionKey<'_>,
    (expected, next): (u64, u64),
    waiting: Option<Waiting>,
) -> Result<(), StoreError> {
    let marks = [Mark {
        waiting,
        ..mark(key, expected, next)
    }];
    (store.write(Write::marks(key.handler, &marks)).await).map(drop)
}

/// The event at `sequence` of `stream`, as a reference.
pub fn event_ref(stream: StreamRef<'_>, sequence: u64) -> EventRef {
    EventRef {
        stream: Some(stream.to_cover()),
        sequence: Some(Sequence::at(sequence)),
    }
}

/// Fork edition stream `stream` at its current head (main's, while it is
/// unforked), as ForkStream does. Returns the fork sequence.
pub async fn fork<S: Store>(store: &S, stream: StreamRef<'_>) -> u64 {
    assert!(stream.edition.is_some(), "an edition stream");
    let at = store.head(stream).await.unwrap().next_sequence;
    append(store, stream, at, &[created_page(at)])
        .await
        .unwrap();
    at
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
        }),
        marks: &positions,
        ..Write::by(k.handler)
    };
    assert_eq!(
        store.write(with_position).await,
        Ok(Written {
            next_sequence: Some(0)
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
/// store refused would keep its runtime drained for good.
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
    assert_eq!(store.position(k).await, Ok(stands(1)));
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
    assert_eq!(mid.next_sequence, 5, "the stream's end, not the range's");
    assert_eq!(mid.last_recorded_at, Some(at(4)));
    assert_eq!(store.read(s, 3, None).await.unwrap().pages, pages[3..]);
    assert_eq!(store.read(s, 2, Some(2)).await.unwrap().pages, []);
    assert_eq!(
        store.read(s, 4, Some(99)).await.unwrap().pages,
        pages[4..],
        "a `to` past the end stops at the end"
    );
}

/// "No such stream" is an empty slice at 0.
pub async fn a_read_of_no_such_stream_is_empty_at_zero<S: Store>(store: S) {
    let slice = store
        .read(main_stream("account", 1), 0, None)
        .await
        .unwrap();
    assert_eq!(slice.pages, []);
    assert_eq!(slice.next_sequence, 0);
    assert_eq!(slice.last_recorded_at, None);
}

pub async fn a_read_past_the_end_is_empty_but_knows_the_end<S: Store>(store: S) {
    let s = main_stream("account", 1);
    append(&store, s, 0, &[page(0, 1), page(1, 1)])
        .await
        .unwrap();
    let slice = store.read(s, 7, None).await.unwrap();
    assert_eq!(slice.pages, []);
    assert_eq!(slice.next_sequence, 2);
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
        store.read(s, 0, None).await.unwrap().head(),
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
    let fork1 = edition_stream("account", 1, "what-if");
    append(&store, main1, 0, &[page(0, 0)]).await.unwrap();
    append(&store, ledger1, 0, &[page(0, 1)]).await.unwrap();
    append(&store, main2, 0, &[page(0, 3)]).await.unwrap();
    append(&store, fork1, 1, &[created_page(1), page(2, 2)])
        .await
        .unwrap();
    for (s, pages) in [
        (main1, vec![page(0, 0)]),
        (ledger1, vec![page(0, 1)]),
        (main2, vec![page(0, 3)]),
        (fork1, vec![page(0, 0), created_page(1), page(2, 2)]),
    ] {
        assert_eq!(
            store.read(s, 0, None).await.unwrap().pages,
            pages,
            "{s:?} holds its own pages (an edition's, below main's history)"
        );
    }
    assert_eq!(
        store.covers("account").await,
        Ok(covers(&[main1, main2, fork1]))
    );
    assert_eq!(store.covers("ledger").await, Ok(covers(&[ledger1])));
    assert_eq!(store.covers("nowhere").await, Ok(vec![]));
}

pub async fn covers_orders_main_first_then_by_edition_and_root<S: Store>(store: S) {
    fork(&store, edition_stream("account", 1, "b")).await;
    append(&store, main_stream("account", 2), 0, &[page(0, 1)])
        .await
        .unwrap();
    fork(&store, edition_stream("account", 2, "a")).await;
    append(&store, main_stream("account", 1), 0, &[page(0, 1)])
        .await
        .unwrap();
    fork(&store, edition_stream("account", 1, "a")).await;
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
    fork(&store, source).await;
    append(
        &store,
        source,
        2,
        &[refusal_page(2, refused), refusal_page(3, refused)],
    )
    .await
    .unwrap();
    assert_eq!(
        store.find_command(source, refused).await,
        Ok(vec![refusal_page(2, refused), refusal_page(3, refused)]),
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

/// A process manager is an aggregate that takes facts only, and deduplicates
/// by the fact's id (14.31: facts in, no triggers). A fact's events
/// carry `causation.command_id` = the fact's derived command id
/// (`fact_command_id(external_id)`), so `find_command` is the fact lookup
/// too: a fact retried under the same id finds the first delivery's events.
pub async fn find_command_finds_a_retried_facts_events_by_its_id<S: Store>(store: S) {
    let pm = main_stream("shipping", 1);
    append(
        &store,
        pm,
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
        store.find_command(pm, fact_id("order-7-paid")).await,
        Ok(vec![
            fact_page(0, "order-7-paid"),
            fact_page(1, "order-7-paid")
        ]),
        "the retried fact's events, whole, its origin included"
    );
    assert_eq!(
        store.find_command(pm, fact_id("order-8-paid")).await,
        Ok(vec![fact_page(3, "order-8-paid")])
    );
    assert_eq!(
        store.find_command(pm, fact_id("order-9-paid")).await,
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

// ------------------------------------------------- base: editions' forks

/// 14.32: an edition stream with no event of its own reads as main's
/// stream, is not listed, and has no snapshot of main's (snapshots never
/// fall through).
pub async fn an_unforked_edition_stream_reads_as_main<S: Store>(store: S) {
    let main = main_stream("account", 1);
    let e = edition_stream("account", 1, "what-if");
    append(&store, main, 0, &[page(0, 1), page(1, 1)])
        .await
        .unwrap();
    put_snapshot(&store, main, &snapshot(1, "v1"))
        .await
        .unwrap();
    let slice = store.read(e, 0, None).await.unwrap();
    assert_eq!(slice.pages, [page(0, 1), page(1, 1)], "main's version");
    assert_eq!(slice.next_sequence, 2);
    assert_eq!(store.head(e).await.unwrap().next_sequence, 2);
    assert_eq!(
        store.find_command(e, command(1)).await,
        Ok(vec![page(0, 1), page(1, 1)])
    );
    assert_eq!(
        store.covers("account").await,
        Ok(covers(&[main])),
        "not listed"
    );
    assert_eq!(
        store.read_snapshot(e).await,
        Ok(None),
        "no snapshot of main's"
    );
}

/// 14.32: an edition stream's first own event is its fork. Any other input
/// to an unforked stream is refused `EditionNotForked` and writes nothing
/// (decision 14.107: nothing propagates, every stream is forked); a second
/// fork is `EditionAlreadyForked`; main is never forked into; a fork above
/// main's head is a conflict.
pub async fn an_edition_stream_takes_only_a_fork_as_its_first_own_event<S: Store>(store: S) {
    let main = main_stream("account", 1);
    let e = edition_stream("account", 1, "what-if");
    append(&store, main, 0, &[page(0, 1)]).await.unwrap();
    assert_eq!(
        append(&store, e, 1, &[page(1, 2)]).await,
        Err(StoreError::edition_not_forked(e)),
        "input to an unforked stream"
    );
    assert_eq!(
        store.covers("account").await,
        Ok(covers(&[main])),
        "nothing written"
    );
    assert_eq!(store.read(e, 0, None).await.unwrap().pages, [page(0, 1)]);
    assert_eq!(
        append(&store, main, 1, &[created_page(1)]).await,
        Err(StoreError::EditionNameRequired),
        "main is never forked into"
    );
    assert_eq!(append(&store, e, 1, &[created_page(1)]).await, Ok(2));
    assert_eq!(
        append(&store, e, 2, &[created_page(2)]).await,
        Err(StoreError::edition_already_forked(e)),
        "forked already"
    );
    let above = edition_stream("account", 1, "other");
    assert_eq!(
        append(&store, above, 5, &[created_page(5)]).await,
        Err(conflict(above, 5, 1)),
        "a fork above main's head"
    );
    assert_eq!(
        store.read(main, 0, None).await.unwrap().pages,
        [page(0, 1)],
        "main untouched"
    );
}

/// 14.32's read rule: a forked stream reads main's events below its own
/// fork sequence, then its own, numbered on; main's later events never
/// reach it, and every read, lookup and unit sees the same history.
pub async fn a_forked_stream_reads_main_below_its_fork_then_its_own<S: Store>(store: S) {
    let main = main_stream("account", 1);
    let e = edition_stream("account", 1, "what-if");
    append(&store, main, 0, &[page(0, 1), page(1, 1)])
        .await
        .unwrap();
    put_snapshot(&store, main, &snapshot(1, "v1"))
        .await
        .unwrap();
    assert_eq!(fork(&store, e).await, 2, "at main's head");
    append(&store, main, 2, &[page(2, 3)]).await.unwrap();
    let history = store.read(e, 0, None).await.unwrap();
    assert_eq!(history.pages, [page(0, 1), page(1, 1), created_page(2)]);
    assert_eq!(history.next_sequence, 3);
    assert_eq!(append(&store, e, 3, &[page(3, 5)]).await, Ok(4));
    assert_eq!(
        store.read(e, 0, None).await.unwrap().pages,
        [page(0, 1), page(1, 1), created_page(2), page(3, 5)]
    );
    assert_eq!(
        store.read(main, 0, None).await.unwrap().pages,
        [page(0, 1), page(1, 1), page(2, 3)],
        "main untouched"
    );
    assert_eq!(
        store.find_command(e, command(1)).await,
        Ok(vec![page(0, 1), page(1, 1)]),
        "dedup sees its history"
    );
    assert_eq!(
        store.find_command(e, command(3)).await,
        Ok(vec![]),
        "not main's later"
    );
    assert_eq!(store.covers("account").await, Ok(covers(&[main, e])));
    assert_eq!(
        store.read_snapshot(e).await,
        Ok(None),
        "snapshots never fall through"
    );
    assert_eq!(
        store.read(e, 0, Some(2)).await.unwrap().pages,
        [page(0, 1), page(1, 1)],
        "a bounded read sees the same history"
    );
}

/// 14.36: a fork is where it says. A fork stated below main's head
/// lands at its stated sequence, never moved to the head: the stream reads
/// main's events below it, then its own, numbered on from it.
pub async fn a_fork_below_mains_head_lands_at_its_stated_sequence<S: Store>(store: S) {
    let main = main_stream("account", 1);
    let e = edition_stream("account", 1, "what-if");
    let mains = [page(0, 1), page(1, 2), page(2, 3), page(3, 4), page(4, 5)];
    append(&store, main, 0, &mains).await.unwrap();
    assert_eq!(
        append(&store, e, 3, &[created_page(3)]).await,
        Ok(4),
        "a fork stated at 3, below main's head of 5, is taken there"
    );
    let history = store.read(e, 0, None).await.unwrap();
    assert_eq!(
        history.pages,
        [page(0, 1), page(1, 2), page(2, 3), created_page(3)],
        "main's events below the stated fork, then the fork"
    );
    assert_eq!(history.next_sequence, 4);
    assert_eq!(store.head(e).await.unwrap().next_sequence, 4);
    assert_eq!(
        append(&store, e, 4, &[page(4, 9)]).await,
        Ok(5),
        "the edition's own events number on from the fork"
    );
    assert_eq!(
        store.find_command(e, command(4)).await,
        Ok(vec![]),
        "main's events at or after the fork are not the edition's"
    );
    assert_eq!(
        store.read(main, 0, None).await.unwrap().pages,
        mains,
        "main untouched"
    );
}

/// 14.36: a fork stated above main's head is a conflict, and writes
/// nothing; at the head it is taken.
pub async fn a_fork_above_mains_head_is_a_conflict<S: Store>(store: S) {
    let main = main_stream("account", 1);
    let e = edition_stream("account", 1, "what-if");
    append(&store, main, 0, &[page(0, 1), page(1, 1)])
        .await
        .unwrap();
    assert_eq!(
        append(&store, e, 3, &[created_page(3)]).await,
        Err(conflict(e, 3, 2)),
        "a fork stated at 3, above main's head of 2"
    );
    assert_eq!(
        store.covers("account").await,
        Ok(covers(&[main])),
        "nothing written"
    );
    assert_eq!(
        store.read(e, 0, None).await.unwrap().pages,
        [page(0, 1), page(1, 1)],
        "still main's version"
    );
    assert_eq!(
        append(&store, e, 2, &[created_page(2)]).await,
        Ok(3),
        "at main's head it is taken"
    );
}

/// Decision 14.142 (the owner's ruling R4 addendum): a stream forked
/// from an edition reads its parent's timeline below its fork point, then
/// its own; the parent's timeline is read the same way, so the stream
/// reads its ancestors' history up to each fork point, walked back to
/// main. Neither main's nor the parent's later events reach it, dedup sees
/// what it reads, and a fork below its parent's own fork reads main alone
/// below it.
pub async fn a_stream_forked_from_an_edition_reads_through_its_ancestors<S: Store>(store: S) {
    let main = main_stream("account", 1);
    let what_if = edition_stream("account", 1, "what-if");
    let deeper = edition_stream("account", 1, "deeper");
    let early = edition_stream("account", 1, "early");
    let mains = [page(0, 1), page(1, 1), page(2, 1)];
    append(&store, main, 0, &mains).await.unwrap();
    assert_eq!(fork(&store, what_if).await, 3);
    append(&store, what_if, 4, &[page(4, 2)]).await.unwrap();
    assert_eq!(
        append(&store, deeper, 5, &[created_from(5, "what-if")]).await,
        Ok(6),
        "forked at its parent's head, above main's"
    );
    append(&store, deeper, 6, &[page(6, 3)]).await.unwrap();
    append(&store, main, 3, &[page(3, 4)]).await.unwrap();
    append(&store, what_if, 5, &[page(5, 5)]).await.unwrap();
    let timeline = [
        page(0, 1),
        page(1, 1),
        page(2, 1),
        created_page(3),
        page(4, 2),
        created_from(5, "what-if"),
        page(6, 3),
    ];
    let history = store.read(deeper, 0, None).await.unwrap();
    assert_eq!(history.pages, timeline);
    assert_eq!(history.next_sequence, 7);
    assert_eq!(store.head(deeper).await.unwrap().next_sequence, 7);
    assert_eq!(
        store.read(deeper, 2, Some(6)).await.unwrap().pages,
        timeline[2..6],
        "a bounded read walks the same timeline"
    );
    dedup_walks_the_ancestors(&store, deeper).await;
    assert_eq!(
        append(&store, early, 2, &[created_from(2, "what-if")]).await,
        Ok(3),
        "forked below its parent's own fork"
    );
    assert_eq!(
        store.read(early, 0, None).await.unwrap().pages,
        [page(0, 1), page(1, 1), created_from(2, "what-if")]
    );
}

/// [`a_stream_forked_from_an_edition_reads_through_its_ancestors`]'s
/// dedup: `deeper` finds its parent's event, never its parent's or main's
/// later ones.
async fn dedup_walks_the_ancestors<S: Store>(store: &S, deeper: StreamRef<'_>) {
    assert_eq!(
        store.find_command(deeper, command(2)).await,
        Ok(vec![page(4, 2)]),
        "dedup sees its parent's events"
    );
    assert_eq!(
        store.find_command(deeper, command(5)).await,
        Ok(vec![]),
        "not its parent's later"
    );
    assert_eq!(
        store.find_command(deeper, command(4)).await,
        Ok(vec![]),
        "nor main's later"
    );
}

/// Decision 14.142: a stream is forked from a parent that holds it. A fork
/// naming a parent edition the stream has no fork in is refused
/// `EditionNotForked`, naming the parent's stream, and writes nothing; one
/// naming its own edition is refused alike (it holds no fork yet); one
/// above the parent's head is a conflict at the parent's head; one at the
/// parent's head lands, above main's.
pub async fn a_fork_from_an_edition_needs_the_parent_to_hold_the_stream<S: Store>(store: S) {
    let main = main_stream("account", 1);
    let what_if = edition_stream("account", 1, "what-if");
    let deeper = edition_stream("account", 1, "deeper");
    append(&store, main, 0, &[page(0, 1)]).await.unwrap();
    assert_eq!(
        append(&store, deeper, 0, &[created_from(0, "what-if")]).await,
        Err(StoreError::edition_not_forked(what_if)),
        "a parent with no fork of the stream"
    );
    assert_eq!(
        append(&store, deeper, 0, &[created_from(0, "deeper")]).await,
        Err(StoreError::edition_not_forked(deeper)),
        "its own edition as its parent"
    );
    assert_eq!(
        store.covers("account").await,
        Ok(covers(&[main])),
        "nothing written"
    );
    assert_eq!(fork(&store, what_if).await, 1);
    append(&store, what_if, 2, &[page(2, 2)]).await.unwrap();
    assert_eq!(
        append(&store, deeper, 4, &[created_from(4, "what-if")]).await,
        Err(conflict(deeper, 4, 3)),
        "above the parent's head"
    );
    assert_eq!(
        append(&store, deeper, 3, &[created_from(3, "what-if")]).await,
        Ok(4),
        "at the parent's head"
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
            next_sequence: Some(2)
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
            next_sequence: None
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

// -------------------------------------------------- base: a reactor's state

/// Why: a reactor's state is no snapshot of the stream it reacts to. One
/// taken for the other hands an aggregate a reactor's state as its own, or
/// a reactor an aggregate's.
pub async fn a_reactors_state_and_its_source_streams_snapshot_never_meet<S: Store>(store: S) {
    let s = main_stream("order", 1);
    let k = key("order-mailer", s);
    let (own, state) = (snapshot(0, "order"), snapshot(0, "mailer"));
    put_state(&store, k, 1, &state).await.unwrap();
    assert_eq!(
        state_of(&store, k).await,
        Ok(Some(state.clone())),
        "the state is kept"
    );
    assert_eq!(
        store.read_snapshot(s).await,
        Ok(None),
        "and is no snapshot of its source"
    );
    append_with(&store, s, 0, &[page(0, 1)], &own)
        .await
        .unwrap();
    assert_eq!(
        state_of(&store, k).await,
        Ok(Some(state)),
        "the stream's own snapshot leaves the state"
    );
    let next = snapshot(1, "mailer");
    put_state(&store, k, 2, &next).await.unwrap();
    assert_eq!(state_of(&store, k).await, Ok(Some(next)));
    assert_eq!(
        store.read_snapshot(s).await,
        Ok(Some(own)),
        "a later state leaves the stream's own snapshot"
    );
}

/// Why: two reactors on one stream each fold their own state; one kept by
/// stream alone hands the second the first's.
pub async fn two_reactors_on_one_stream_keep_their_own_state<S: Store>(store: S) {
    let s = main_stream("order", 1);
    let (mailer, biller) = (key("order-mailer", s), key("order-biller", s));
    let (mails, bills) = (snapshot(0, "mailer"), snapshot(0, "biller"));
    put_state(&store, mailer, 1, &mails).await.unwrap();
    assert_eq!(
        state_of(&store, biller).await,
        Ok(None),
        "the other reactor wrote none yet"
    );
    put_state(&store, biller, 1, &bills).await.unwrap();
    assert_eq!(state_of(&store, mailer).await, Ok(Some(mails)));
    assert_eq!(state_of(&store, biller).await, Ok(Some(bills)));
}

/// Why: a reactor's state is of what it did on one stream. Another root's,
/// or main's read in an edition, is of effects this stream never had; as a
/// position, it never falls through to main.
pub async fn a_reactors_state_is_per_stream_and_edition<S: Store>(store: S) {
    let (first, second) = (main_stream("order", 1), main_stream("order", 2));
    let forked = edition_stream("order", 1, "what-if");
    let of = |s| key("order-mailer", s);
    append(&store, first, 0, &[page(0, 1)]).await.unwrap();
    fork(&store, forked).await;
    let states = [snapshot(0, "a"), snapshot(0, "b"), snapshot(0, "c")];
    put_state(&store, of(first), 1, &states[0]).await.unwrap();
    assert_eq!(
        state_of(&store, of(second)).await,
        Ok(None),
        "another root's is its own"
    );
    assert_eq!(
        state_of(&store, of(forked)).await,
        Ok(None),
        "main's never shows in an edition"
    );
    put_state(&store, of(second), 1, &states[1]).await.unwrap();
    put_state(&store, of(forked), 1, &states[2]).await.unwrap();
    for (s, state) in [first, second, forked].into_iter().zip(states) {
        assert_eq!(state_of(&store, of(s)).await, Ok(Some(state)), "{s:?}");
    }
}

/// Why (spec 14.181): a reactor answers a refusal of its command with a
/// step that marks no stream, its position being past the trigger already.
/// Its state is the answer's all the same: a store landing a state only
/// beside a mark loses it. The position stays where it is.
pub async fn a_reactors_state_lands_with_no_mark<S: Store>(store: S) {
    let k = key("order-mailer", main_stream("order", 1));
    put_state(&store, k, 1, &snapshot(0, "one")).await.unwrap();
    let next = snapshot(0, "two");
    let alone = Write {
        reactor_state: Some(StateWrite {
            stream: k.stream,
            expected: version_of(&store, k).await,
            state: &next,
        }),
        ..Write::by(k.handler)
    };
    assert_eq!(store.write(alone).await, Ok(Written::default()));
    assert_eq!(state_of(&store, k).await, Ok(Some(next)));
    assert_eq!(next_of(&store, k).await, Ok(1), "its position untouched");
}

/// Why: a reactor's state is its own record of a stream, which another
/// store may hold: the stream's edition need not be one this store has. It
/// is kept there, and is no event of it: what the store has of the edition
/// is as it was.
pub async fn a_reactors_state_needs_no_edition_the_store_holds<S: Store>(store: S) {
    let k = key("order-mailer", edition_stream("order", 1, "afar"));
    let state = snapshot(0, "v1");
    let write = Write {
        reactor_state: Some(StateWrite {
            stream: k.stream,
            expected: 0,
            state: &state,
        }),
        ..Write::by(k.handler)
    };
    assert_eq!(store.write(write).await, Ok(Written::default()));
    assert_eq!(state_of(&store, k).await, Ok(Some(state)));
    a_fork_is_its_first_event(&store, k.stream).await;
}

/// Why: a reactor's state is of what it did below its position. A position
/// forgotten ([`Mark::next`] 0) hands it the stream from the start again: a
/// state left behind counts all of it already. It goes with the position,
/// and nothing else does: another reactor's stays, and so does its own on
/// another stream.
pub async fn a_forgotten_position_takes_its_reactors_state_with_it<S: Store>(store: S) {
    let (s, other) = (main_stream("order", 1), main_stream("order", 2));
    let (mailer, biller) = (key("order-mailer", s), key("order-biller", s));
    let elsewhere = key("order-mailer", other);
    let state = snapshot(0, "v1");
    for k in [mailer, biller, elsewhere] {
        put_state(&store, k, 1, &state).await.unwrap();
    }
    put(&store, mailer, 0).await.unwrap();
    assert_eq!(next_of(&store, mailer).await, Ok(0));
    assert_eq!(
        state_of(&store, mailer).await,
        Ok(None),
        "it starts again, from nothing"
    );
    for k in [biller, elsewhere] {
        assert_eq!(state_of(&store, k).await, Ok(Some(state.clone())), "{k:?}");
    }
}

/// Why: the condition is for a race; a reactor alone never meets it. Each
/// of its writes lands over what it read: the first, over none, the next,
/// and one after its position, and with it its state, was forgotten. Its
/// writes are counted from 1, and from 1 again after that: a removed state
/// leaves nothing behind, its count neither.
pub async fn a_reactor_alone_writes_its_state_time_after_time<S: Store>(store: S) {
    let k = key("order-mailer", main_stream("order", 1));
    for (version, rules) in (1..).zip(["one", "two", "three"]) {
        let read = store.read_reactor_state(k).await.unwrap();
        let next = snapshot(0, rules);
        assert_eq!(
            answer(&store, k, &read, &next).await,
            Ok(Written::default())
        );
        let state = Some(next);
        assert_eq!(
            store.read_reactor_state(k).await,
            Ok(ReactorState { version, state })
        );
    }
    put(&store, k, 0).await.unwrap();
    let read = store.read_reactor_state(k).await.unwrap();
    assert_eq!(read, ReactorState::default(), "forgotten, its count too");
    let anew = snapshot(0, "anew");
    assert_eq!(
        answer(&store, k, &read, &anew).await,
        Ok(Written::default())
    );
    let (version, state) = (1, Some(anew));
    assert_eq!(
        store.read_reactor_state(k).await,
        Ok(ReactorState { version, state })
    );
}

/// Why: two live copies of a reactor each answer a refusal of another
/// command, both from one read of its state. Neither moves a position, so
/// only the state's version tells them apart: without it the second write
/// silently drops what the first recorded. The second is refused, and lands
/// once made again on the state the first left.
pub async fn two_writers_of_one_state_land_the_first_alone<S: Store>(store: S) {
    let k = key("order-mailer", main_stream("order", 1));
    put_state(&store, k, 1, &snapshot(0, "asked"))
        .await
        .unwrap();
    let read = store.read_reactor_state(k).await.unwrap();
    let (first, second) = (snapshot(0, "first"), snapshot(0, "second"));
    answer(&store, k, &read, &first).await.unwrap();
    let now = store.read_reactor_state(k).await.unwrap();
    assert_eq!(
        answer(&store, k, &read, &second).await,
        state_moved(k, &read, &now),
        "the second write is of a state no longer kept"
    );
    assert_eq!(
        state_of(&store, k).await,
        Ok(Some(first)),
        "the first's stays"
    );
    answer(&store, k, &now, &second).await.unwrap();
    assert_eq!(state_of(&store, k).await, Ok(Some(second)), "made again");
}

/// Why: a reactor's first state has nothing to replace, and two copies that
/// both read none race for it all the same. A write that expects none is
/// refused where one is kept, else the first record is lost.
pub async fn two_first_states_of_a_reactor_land_the_first_alone<S: Store>(store: S) {
    let k = key("order-mailer", main_stream("order", 1));
    let none = store.read_reactor_state(k).await.unwrap();
    assert_eq!(none, ReactorState::default(), "none was ever written");
    let (first, second) = (snapshot(0, "first"), snapshot(0, "second"));
    answer(&store, k, &none, &first).await.unwrap();
    let now = store.read_reactor_state(k).await.unwrap();
    assert_eq!(
        answer(&store, k, &none, &second).await,
        state_moved(k, &none, &now),
        "one is kept where it read none"
    );
    assert_eq!(
        state_of(&store, k).await,
        Ok(Some(first)),
        "the first's stays"
    );
}

/// Why: a reset ([`Mark::next`] 0) hands the reactor its stream from the
/// start, on no state. An answer still in flight, made on the state from
/// before, would put that state back, and the reactor would count what it
/// is handed again twice.
pub async fn a_state_read_before_a_reset_is_not_put_back_after_it<S: Store>(store: S) {
    let k = key("order-mailer", main_stream("order", 1));
    put_state(&store, k, 1, &snapshot(0, "before"))
        .await
        .unwrap();
    let read = store.read_reactor_state(k).await.unwrap();
    put(&store, k, 0).await.unwrap();
    let now = store.read_reactor_state(k).await.unwrap();
    assert_eq!(
        answer(&store, k, &read, &snapshot(0, "late")).await,
        state_moved(k, &read, &now),
        "the state it read was removed"
    );
    assert_eq!(state_of(&store, k).await, Ok(None), "still none");
}

/// Why: a write may put its position back to the start and carry the state
/// to start from. Judged after the reset, a write made on the current state
/// would be refused, and one that expects none would land over a state it
/// never read.
pub async fn a_state_in_the_write_that_resets_replaces_the_one_before<S: Store>(store: S) {
    let k = key("order-mailer", main_stream("order", 1));
    let before = snapshot(0, "before");
    put_state(&store, k, 1, &before).await.unwrap();
    let read = store.read_reactor_state(k).await.unwrap();
    let anew = snapshot(0, "anew");
    let marks = [mark(k, 1, 0)];
    let reset = |expected| Write {
        reactor_state: Some(StateWrite {
            stream: k.stream,
            expected,
            state: &anew,
        }),
        ..Write::marks(k.handler, &marks)
    };
    assert_eq!(
        store.write(reset(0)).await,
        state_moved(k, &ReactorState::default(), &read),
        "one is kept where it expects none"
    );
    assert_eq!(next_of(&store, k).await, Ok(1), "no reset either");
    assert_eq!(state_of(&store, k).await, Ok(Some(before)));
    store.write(reset(read.version)).await.unwrap();
    assert_eq!(next_of(&store, k).await, Ok(0));
    assert_eq!(state_of(&store, k).await, Ok(Some(anew)));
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
    let own = main_stream("pmg-fulfilment", 1);
    let (k, other) = (
        key("pmg-fulfilment", main_stream("order", 1)),
        key("pmg-fulfilment", main_stream("order", 2)),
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

/// One thing wrong with a write, and what refuses it for that alone.
struct Wrong {
    part: Part,
    refused: StoreError,
}

/// The part of a write that is wrong.
#[derive(Clone, Debug)]
enum Part {
    Entry(OutboxEntry),
    Claim(Uuid),
    Events(StreamRef<'static>, u64, Vec<EventPage>),
    Mark(Mark<'static>),
    State(StreamRef<'static>, u64),
    Letter(Box<DeadLetter>),
}

impl Part {
    /// Whether one write can hold both: it has one append and one state.
    fn fits(&self, other: &Part) -> bool {
        !matches!(
            (self, other),
            (Part::Events(..), Part::Events(..)) | (Part::State(..), Part::State(..))
        )
    }
}

/// The component whose writes [`wrongs`] are wrong in.
const WRONG_OWNER: &str = "wallet";

/// `parts` in one write of [`WRONG_OWNER`]'s, in their order: what it is
/// answered.
async fn write_of<S: Store>(store: &S, parts: &[&Part]) -> Result<Written, StoreError> {
    let state = snapshot(9, "late");
    let (mut outbox, mut claimed, mut marks, mut letters) = (vec![], vec![], vec![], vec![]);
    let (mut events, mut reactor_state) = (None, None);
    for part in parts {
        match part {
            Part::Entry(entry) => outbox.push(entry.clone()),
            Part::Claim(id) => claimed.push(*id),
            Part::Events(stream, expected, pages) => {
                events = Some(Append {
                    stream: *stream,
                    expected: *expected,
                    pages,
                    snapshot: None,
                });
            }
            Part::Mark(mark) => marks.push(mark.clone()),
            Part::State(stream, expected) => {
                reactor_state = Some(StateWrite {
                    stream: *stream,
                    expected: *expected,
                    state: &state,
                });
            }
            Part::Letter(letter) => letters.push(DeadLetter::clone(letter)),
        }
    }
    let write = Write {
        events,
        marks: &marks,
        outbox: &outbox,
        claimed: &claimed,
        dead_letters: &letters,
        reactor_state,
        ..Write::by(WRONG_OWNER)
    };
    store.write(write).await
}

/// The store [`wrongs`] are wrong about: (order, 1) two events long, forked
/// in `early` and one event past its fork; (order, 2) ended in `early`; the
/// owner at 1 on (order, 1), its state there at its first version.
async fn store_to_be_wrong_about<S: Store>(store: &S) {
    let main = main_stream("order", 1);
    append(store, main, 0, &[page(0, 1), page(1, 1)])
        .await
        .unwrap();
    let forked = edition_stream("order", 1, "early");
    append(store, forked, 2, &[created_page(2)]).await.unwrap();
    let ended = edition_stream("order", 2, "early");
    append(store, ended, 0, &[created_page(0), ended_page(1)])
        .await
        .unwrap();
    put_state(store, key(WRONG_OWNER, main), 1, &snapshot(0, "kept"))
        .await
        .unwrap();
}

/// Appends each wrong in more than one way (every one is also at a length
/// its stream does not have), refused for the first.
fn wrong_appends() -> Vec<Wrong> {
    let main = main_stream("order", 1);
    let forked = edition_stream("order", 1, "early");
    let ended = edition_stream("order", 2, "early");
    let unforked = edition_stream("order", 3, "early");
    let at_nine = |stream, pages, refused| Wrong {
        part: Part::Events(stream, 9, pages),
        refused,
    };
    vec![
        // A fork before a length, on main.
        at_nine(main, vec![created_page(7)], StoreError::EditionNameRequired),
        // A length before a gap.
        at_nine(main, vec![page(7, 1)], conflict(main, 9, 2)),
        at_nine(forked, vec![page(7, 1)], conflict(forked, 9, 3)),
        at_nine(unforked, vec![], conflict(unforked, 9, 0)),
        at_nine(unforked, vec![created_page(7)], conflict(unforked, 9, 0)),
        // A second fork before a length, an end and the first fork's own
        // place.
        at_nine(
            forked,
            vec![created_page(7)],
            StoreError::edition_already_forked(forked),
        ),
        at_nine(
            ended,
            vec![created_page(7)],
            StoreError::edition_already_forked(ended),
        ),
        at_nine(
            unforked,
            vec![page(7, 1), created_page(8)],
            StoreError::edition_already_forked(unforked),
        ),
        // An end, no fork and a parent with none, each before a length.
        at_nine(ended, vec![page(7, 1)], StoreError::edition_ended(ended)),
        at_nine(
            unforked,
            vec![page(7, 1)],
            StoreError::edition_not_forked(unforked),
        ),
        at_nine(
            unforked,
            vec![created_from(7, "late")],
            StoreError::edition_not_forked(edition_stream("order", 3, "late")),
        ),
    ]
}

/// Everything that can be wrong with a write to
/// [`store_to_be_wrong_about`] in a store keeping neither an outbox nor
/// letters, in the order a store judges: the events, its positions, its
/// state's version.
fn wrongs() -> Vec<Wrong> {
    let main = main_stream("order", 1);
    let mut wrongs = wrong_appends();
    wrongs.extend([
        Wrong {
            part: Part::Mark(mark(key(WRONG_OWNER, main), 5, 6)),
            refused: StoreError::position_moved(WRONG_OWNER, main, 5, 1),
        },
        Wrong {
            part: Part::State(main, 5),
            refused: StoreError::reactor_state_moved(WRONG_OWNER, main, 5, 1),
        },
    ]);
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
    assert_eq!(version_of(store, k).await, 1, "nor a state");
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

// --------------------------------------------- base: a handler that waits

/// Why: a handler that stops on a stream must be found again by a start
/// that reads the store and nothing else, whatever fed it and whatever the
/// cause, so what stopped it is saved beside its position by the write that
/// says so, the position unmoved. Each write's mark is the last word: work
/// still owed replaces the failure, and a step that owes nothing ends the
/// wait. Another handler on the stream, and the same one elsewhere, wait on
/// nothing. An empty code reads as unfinished, in every store alike.
///
/// A failure of another aggregate's names it (ruling 89), or an operator
/// looks for the fault in a handler with none: until the handler's next
/// word there, and only where it was named.
pub async fn a_mark_says_its_root_waits_beside_its_position<S: Store>(store: S) {
    let s = main_stream("order", 1);
    let k = key("order-ledger", s);
    assert_eq!(store.position(k).await, Ok(Position::default()));
    put(&store, k, 5).await.unwrap();
    assert_eq!(store.position(k).await, Ok(stands(5)));
    put_waiting(&store, k, (5, 5), failed()).await.unwrap();
    let stopped = waits(5, Waiting::Failed(CODE.to_string()));
    assert_eq!(store.position(k).await, Ok(stopped));
    let elsewhere = key("order-ledger", main_stream("order", 2));
    for other in [key("order-wallet", s), elsewhere] {
        assert_eq!(store.position(other).await, Ok(Position::default()));
    }
    let nameless = Waiting::Target {
        code: CODE.to_string(),
        target: String::new(),
    };
    for (says, kept) in [
        (awaits_target(), awaits_target()),
        (nameless, Waiting::Failed(CODE.to_string())),
        (awaits_target(), awaits_target()),
    ] {
        put_waiting(&store, k, (5, 5), Some(says)).await.unwrap();
        assert_eq!(store.position(k).await, Ok(waits(5, kept)));
    }
    let owed = Some(Waiting::Unfinished);
    put_waiting(&store, k, (5, 5), owed).await.unwrap();
    assert_eq!(store.position(k).await, Ok(waits(5, Waiting::Unfinished)));
    put_waiting(&store, k, (5, 6), None).await.unwrap();
    assert_eq!(store.position(k).await, Ok(stands(6)), "nothing owed");
    let empty = Some(Waiting::Failed(String::new()));
    put_waiting(&store, k, (6, 6), empty).await.unwrap();
    assert_eq!(store.position(k).await, Ok(waits(6, Waiting::Unfinished)));
}

/// Why: two copies of a handler read a stream at 5; one handles its events
/// and moves on, and the other, slower, fails at 5. Its failure is of the
/// past: marked, a stream that moved would be held as failed with nothing
/// wrong on it. The mark is conditional on the position it failed at, as
/// every mark is, and lands nothing where the stream moved.
pub async fn a_slow_copy_cannot_mark_a_root_that_moved<S: Store>(store: S) {
    let k = key("order-ledger", main_stream("order", 1));
    put(&store, k, 5).await.unwrap();
    put(&store, k, 7).await.unwrap();
    assert_eq!(
        put_waiting(&store, k, (5, 5), failed()).await,
        Err(StoreError::position_moved(k.handler, k.stream, 5, 7))
    );
    assert_eq!(
        store.position(k).await,
        Ok(stands(7)),
        "it waits on nothing"
    );
    assert_eq!(store.waiting(k.handler).await, Ok(vec![]));
}

/// Why: a stream owing many events is handled a book at a time, and a crash
/// after the first book must leave the rest found by the next start. The
/// step that moved and did not reach the end says work is still owed, and
/// that lands with the move; only the step that reached the end clears it.
/// A reset owes everything, and says so in the same way.
pub async fn a_mark_outlives_a_first_book_that_did_not_reach_the_end<S: Store>(store: S) {
    let k = key("order-ledger", main_stream("order", 1));
    put(&store, k, 5).await.unwrap();
    put_waiting(&store, k, (5, 5), failed()).await.unwrap();
    let owed = || Some(Waiting::Unfinished);
    put_waiting(&store, k, (5, 105), owed()).await.unwrap();
    let after = waits(105, Waiting::Unfinished);
    assert_eq!(store.position(k).await, Ok(after), "one book of two");
    put_waiting(&store, k, (105, 0), owed()).await.unwrap();
    let reset = waits(0, Waiting::Unfinished);
    assert_eq!(store.position(k).await, Ok(reset), "a reset");
    put_waiting(&store, k, (0, 130), None).await.unwrap();
    assert_eq!(store.position(k).await, Ok(stands(130)), "the end");
}

/// Why: a start carries on with the streams its handler waits on, so it
/// needs every one of them and no other: one stopped at its first event
/// included (its position is 0, and nothing else in the store says it was
/// ever met), another handler's left out, and one that waits on nothing
/// left out, or a start's work is every stream ever handled. In stream
/// order, main before its editions.
pub async fn the_streams_a_handler_waits_on_are_listed_in_stream_order<S: Store>(store: S) {
    let (first, second) = (main_stream("account", 1), main_stream("order", 1));
    let handled = main_stream("order", 2);
    let of = |s| key("order-ledger", s);
    put(&store, of(handled), 4).await.unwrap();
    put(&store, of(second), 3).await.unwrap();
    let owed = Some(Waiting::Unfinished);
    put_waiting(&store, of(second), (3, 3), failed())
        .await
        .unwrap();
    put_waiting(&store, of(first), (0, 0), owed).await.unwrap();
    let another = key("order-wallet", handled);
    put_waiting(&store, another, (0, 2), failed())
        .await
        .unwrap();
    let stopped = Waiting::Failed(CODE.to_string());
    assert_eq!(
        store.waiting("order-ledger").await,
        Ok(vec![
            (first.to_cover(), waits(0, Waiting::Unfinished), vec![]),
            (second.to_cover(), waits(3, stopped), vec![]),
        ])
    );
}

/// Why: a reactor's state goes with a position put back to 0, since
/// it is what the events it will handle again left behind. A reactor that
/// fails at a stream's first event is at 0 and goes nowhere, so its mark
/// forgets nothing: its state from a refusal's answer is the only copy. A
/// reset from above 0 takes the state though the reactor still waits.
pub async fn a_failure_at_the_first_event_keeps_the_reactors_state<S: Store>(store: S) {
    let k = key("order-mailer", main_stream("order", 1));
    let state = snapshot(0, "v1");
    answer(&store, k, &ReactorState::default(), &state)
        .await
        .unwrap();
    put_waiting(&store, k, (0, 0), failed()).await.unwrap();
    assert_eq!(state_of(&store, k).await, Ok(Some(state)), "it failed at 0");
    put_waiting(&store, k, (0, 2), None).await.unwrap();
    let owed = Some(Waiting::Unfinished);
    put_waiting(&store, k, (2, 0), owed).await.unwrap();
    assert_eq!(state_of(&store, k).await, Ok(None), "a reset forgets");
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

// ------------------------------------------------------------ purge (opt-in)

/// A store built without its `purge` feature does not enable a purge: the
/// port is visible and refuses. It answers [`StoreError::PurgeNotEnabled`]
/// at the stream's head, at a stale head and on a stream never written
/// alike, and removes nothing: the stream reads as it did, with no
/// tombstone, its snapshot and command ids stay, and no stream is made. The
/// code that deletes history is compiled only with the feature.
///
/// In every build of the suite: whether a store refuses is its own crate's
/// feature, which may be off where this crate's `purge` is on.
pub async fn a_purge_is_not_enabled_and_removes_nothing<S>(store: S)
where
    S: Store + Purge,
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
            store.purge(stream, expected).await,
            Err(StoreError::PurgeNotEnabled),
            "{what}"
        );
    }
    let read = store.read(held, 0, None).await.unwrap();
    assert_eq!(
        (read.next_sequence, read.pages),
        (2, vec![page(0, 1), page(1, 2)]),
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
    assert_eq!(
        (unwritten.next_sequence, unwritten.pages),
        (0, vec![]),
        "no stream made"
    );
}

#[cfg(feature = "purge")]
/// `stream` as a purge leaves it with `closed` events removed: its events
/// gone but for ONE tombstone at the sequence the purge found as the head,
/// no snapshot, no command ids, and still listed.
async fn assert_closed<S: Store>(store: &S, stream: StreamRef<'_>, at: u64, what: &str) {
    let slice = store.read(stream, 0, None).await.unwrap();
    assert_eq!(
        (slice.next_sequence, slice.pages),
        (at + 1, vec![tombstone::page(at)]),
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
    let listed = store.covers(stream.aggregate).await.unwrap();
    assert!(
        listed.contains(&stream.to_cover()),
        "{what}: covers {listed:?}"
    );
}

#[cfg(feature = "purge")]
/// A purge deletes a stream's events, snapshot and command ids and keeps
/// the stream: it appends ONE tombstone ([`tombstone::StreamClosed`]) at
/// the next sequence, so a purged stream is listed and its last event is
/// the tombstone. A purge of what holds nothing after the tombstone
/// removes nothing and appends nothing.
pub async fn a_purge_deletes_a_streams_events_snapshot_and_command_ids<S>(store: S)
where
    S: Store + Purge,
{
    let purged = main_stream("account", 1);
    let kept = main_stream("account", 2);
    for s in [purged, kept] {
        append(&store, s, 0, &[page(0, 1), page(1, 2)])
            .await
            .unwrap();
        put_snapshot(&store, s, &snapshot(1, "v1")).await.unwrap();
    }
    assert_eq!(store.purge(purged, 2).await, Ok(2), "its two events");
    assert_closed(&store, purged, 2, "purged").await;
    assert_eq!(store.covers("account").await, Ok(covers(&[purged, kept])));
    assert_eq!(
        store.read(kept, 0, None).await.unwrap().pages,
        [page(0, 1), page(1, 2)],
        "another stream untouched"
    );
    assert_eq!(store.read_snapshot(kept).await, Ok(Some(snapshot(1, "v1"))));
    assert_eq!(
        store.purge(purged, 3).await,
        Ok(0),
        "nothing after the tombstone"
    );
    assert_closed(&store, purged, 2, "purged again").await;
    assert_eq!(
        store.purge(main_stream("account", 3), 0).await,
        Ok(0),
        "no stream"
    );
    assert_eq!(
        store.covers("account").await,
        Ok(covers(&[purged, kept])),
        "no stream made by a purge of none"
    );
}

#[cfg(feature = "purge")]
/// A purge never touches the positions on its stream: they are its
/// drivers' record of what their handlers processed, and the tombstone,
/// at the sequence a position stands at, is the next thing they read.
pub async fn a_purge_keeps_the_streams_positions<S>(store: S)
where
    S: Store + Purge,
{
    let s = main_stream("account", 1);
    let kept = main_stream("account", 2);
    append(&store, s, 0, &[page(0, 1)]).await.unwrap();
    put(&store, key("a", s), 1).await.unwrap();
    put(&store, key("b", s), 1).await.unwrap();
    put(&store, key("a", kept), 4).await.unwrap();
    store.purge(s, 1).await.unwrap();
    assert_eq!(next_of(&store, key("a", s)).await, Ok(1));
    assert_eq!(next_of(&store, key("b", s)).await, Ok(1));
    assert_eq!(
        store.read(s, 1, None).await.unwrap().pages,
        [tombstone::page(1)],
        "the tombstone is what a handler at its position reads next"
    );
    assert_eq!(
        next_of(&store, key("a", kept)).await,
        Ok(4),
        "another stream's kept"
    );
}

#[cfg(feature = "purge")]
/// Why (spec 14.181): a reactor's state is made of its source stream's
/// events, so a purge that leaves it leaves what it was asked to destroy.
/// Every reactor's state on the purged stream goes, main's or an edition's,
/// a stream's with no event included; another root's and another edition's
/// stay, and so do the reactors' positions, which are never purged.
pub async fn a_purge_removes_every_reactors_state_of_its_stream<S>(store: S)
where
    S: Store + Purge,
{
    let (s, kept) = (main_stream("order", 1), main_stream("order", 2));
    let e = edition_stream("order", 1, "what-if");
    let eventless = main_stream("order", 3);
    append(&store, s, 0, &[page(0, 1)]).await.unwrap();
    fork(&store, e).await;
    let state = snapshot(0, "v1");
    let reactors = ["order-mailer", "order-biller"];
    let of = |s: StreamRef<'static>| reactors.map(|reactor| key(reactor, s));
    for k in [s, kept, e, eventless].into_iter().flat_map(of) {
        put_state(&store, k, 1, &state).await.unwrap();
    }
    store.purge(s, 1).await.unwrap();
    for k in of(s) {
        assert_eq!(state_of(&store, k).await, Ok(None), "{k:?}");
        assert_eq!(next_of(&store, k).await, Ok(1), "its position stays: {k:?}");
    }
    let left = || Ok(Some(state.clone()));
    for k in [kept, e, eventless].into_iter().flat_map(of) {
        assert_eq!(state_of(&store, k).await, left(), "{k:?}");
    }
    let head = store.head(e).await.unwrap().next_sequence;
    store.purge(e, head).await.unwrap();
    store.purge(eventless, 0).await.unwrap();
    for k in [e, eventless].into_iter().flat_map(of) {
        assert_eq!(state_of(&store, k).await, Ok(None), "{k:?}");
    }
    for k in of(kept) {
        assert_eq!(state_of(&store, k).await, left(), "{k:?}");
    }
}

#[cfg(feature = "purge")]
/// Why: a purge destroys what a reactor's state was made of. An answer
/// still in flight, made on the state from before, would keep in the store
/// what the purge was asked to destroy.
pub async fn a_state_read_before_a_purge_is_not_put_back_after_it<S>(store: S)
where
    S: Store + Purge,
{
    let s = main_stream("order", 1);
    let k = key("order-mailer", s);
    append(&store, s, 0, &[page(0, 1)]).await.unwrap();
    put_state(&store, k, 1, &snapshot(0, "before"))
        .await
        .unwrap();
    let read = store.read_reactor_state(k).await.unwrap();
    store.purge(s, 1).await.unwrap();
    let now = store.read_reactor_state(k).await.unwrap();
    assert_eq!(
        answer(&store, k, &read, &snapshot(0, "late")).await,
        state_moved(k, &read, &now),
        "the state it read was purged"
    );
    assert_eq!(state_of(&store, k).await, Ok(None), "nothing came back");
}

#[cfg(feature = "purge")]
pub async fn a_purge_deletes_a_snapshot_with_no_events<S>(store: S)
where
    S: Store + Purge,
{
    let s = main_stream("account", 1);
    put_snapshot(&store, s, &snapshot(4, "v1")).await.unwrap();
    assert_eq!(store.purge(s, 0).await, Ok(0));
    assert_eq!(store.read_snapshot(s).await, Ok(None));
    assert_eq!(
        store.read(s, 0, None).await.unwrap().next_sequence,
        0,
        "no event removed, no tombstone"
    );
}

#[cfg(feature = "purge")]
/// Sequence numbers never restart: a write continues after the tombstone,
/// a writer that raced the purge is refused, and a reader across the purge
/// folds the tombstone, then the new events.
pub async fn a_purged_stream_continues_after_its_tombstone<S>(store: S)
where
    S: Store + Purge,
{
    let s = main_stream("account", 1);
    append(&store, s, 0, &[page(0, 1), page(1, 1)])
        .await
        .unwrap();
    store.purge(s, 2).await.unwrap();
    assert_eq!(
        append(&store, s, 2, &[page(2, 2)]).await,
        Err(conflict(s, 2, 3)),
        "a stale writer that raced the purge"
    );
    assert_closed(&store, s, 2, "after the refused append").await;
    assert_eq!(
        append(&store, s, 3, &[page(3, 3)]).await,
        Ok(4),
        "continues after the tombstone"
    );
    let slice = store.read(s, 0, None).await.unwrap();
    assert_eq!(slice.pages, [tombstone::page(2), page(3, 3)]);
    assert_eq!(slice.next_sequence, 4);
    assert_eq!(slice.last_recorded_at, Some(at(3)));
    assert_eq!(
        store.read(s, 2, None).await.unwrap().pages,
        [tombstone::page(2), page(3, 3)],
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

#[cfg(feature = "purge")]
/// A second purge removes the events written after the last tombstone and
/// appends a new tombstone after them; the old tombstone stays.
pub async fn a_second_purge_keeps_the_first_tombstone<S>(store: S)
where
    S: Store + Purge,
{
    let s = main_stream("account", 1);
    append(&store, s, 0, &[page(0, 1), page(1, 1)])
        .await
        .unwrap();
    store.purge(s, 2).await.unwrap();
    append(&store, s, 3, &[page(3, 2), page(4, 2)])
        .await
        .unwrap();
    assert_eq!(store.purge(s, 5).await, Ok(2), "the events after it");
    let slice = store.read(s, 0, None).await.unwrap();
    assert_eq!(
        (slice.next_sequence, slice.pages),
        (6, vec![tombstone::page(2), tombstone::page(5)]),
        "both tombstones, nothing between"
    );
    assert_eq!(store.purge(s, 6).await, Ok(0), "nothing after the last");
    assert_eq!(store.head(s).await.unwrap().next_sequence, 6);
    assert_eq!(
        append(&store, s, 6, &[page(6, 3)]).await,
        Ok(7),
        "continues after the second"
    );
}

// ------------------------------------------- purge's expected head (14.43)

#[cfg(feature = "purge")]
/// `s` whole as `purge_fixture` wrote it: nothing a refused purge touched.
async fn assert_unpurged<S: Store>(store: &S, s: StreamRef<'_>, what: &str) {
    let slice = store.read(s, 0, None).await.unwrap();
    assert_eq!(
        (slice.next_sequence, slice.pages),
        (2, vec![page(0, 1), page(1, 2)]),
        "{what}: its events"
    );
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

#[cfg(feature = "purge")]
/// `s` with two events, a snapshot and a handler's position on it.
async fn purge_fixture<S: Store>(store: &S, s: StreamRef<'_>) {
    append(store, s, 0, &[page(0, 1), page(1, 2)])
        .await
        .unwrap();
    put_snapshot(store, s, &snapshot(1, "v1")).await.unwrap();
    put(store, key("a", s), 2).await.unwrap();
}

#[cfg(feature = "purge")]
/// 14.43: a purge at the head its caller read deletes the stream's events
/// and leaves its tombstone; the positions on it stay.
pub async fn a_purge_at_the_streams_head_removes_it<S>(store: S)
where
    S: Store + Purge,
{
    let s = main_stream("account", 1);
    purge_fixture(&store, s).await;
    let read = store.read(s, 0, None).await.unwrap().next_sequence;
    assert_eq!(store.purge(s, read).await, Ok(2), "at the head it read");
    assert_closed(&store, s, 2, "purged at its head").await;
    assert_eq!(
        next_of(&store, key("a", s)).await,
        Ok(2),
        "its position kept"
    );
}

#[cfg(feature = "purge")]
/// 14.43: a purge at any head but the stream's is refused as a conflict
/// (re-read, decide again), and removes nothing. The race it closes: a
/// prune read the stream, then an event landed on it (the task re-created
/// under its id), then the prune's purge.
pub async fn a_purge_at_a_stale_head_is_a_conflict_and_removes_nothing<S>(store: S)
where
    S: Store + Purge,
{
    let s = main_stream("account", 1);
    purge_fixture(&store, s).await;
    assert_eq!(
        store.purge(s, 1).await,
        Err(conflict(s, 1, 2)),
        "below the head"
    );
    assert_unpurged(&store, s, "after a purge below the head").await;
    assert_eq!(
        store.purge(s, 3).await,
        Err(conflict(s, 3, 2)),
        "above the head"
    );
    assert_unpurged(&store, s, "after a purge above the head").await;
    assert_eq!(
        store.purge(s, 0).await,
        Err(conflict(s, 0, 2)),
        "at 0, as if absent"
    );
    assert_unpurged(&store, s, "after a purge at 0").await;

    let read = store.read(s, 0, None).await.unwrap().next_sequence;
    append(&store, s, 2, &[page(2, 3)]).await.unwrap();
    assert_eq!(
        store.purge(s, read).await,
        Err(conflict(s, 2, 3)),
        "an event landed after the purger read"
    );
    assert_eq!(
        store.read(s, 0, None).await.unwrap().pages,
        [page(0, 1), page(1, 2), page(2, 3)],
        "the late event kept with the rest"
    );
    assert_eq!(next_of(&store, key("a", s)).await, Ok(2), "its position");
}

#[cfg(feature = "purge")]
/// 14.43: an absent stream is at 0. A purge at 0 removes what it still
/// holds and answers 0; one at more is a conflict, which is how the second
/// of two racing purges of one read learns the first got there.
pub async fn a_purge_of_an_absent_stream_is_at_zero<S>(store: S)
where
    S: Store + Purge,
{
    let absent = main_stream("account", 9);
    assert_eq!(store.purge(absent, 0).await, Ok(0), "never written");
    assert_eq!(
        store.purge(absent, 2).await,
        Err(conflict(absent, 2, 0)),
        "never written, a head expected"
    );

    let s = main_stream("account", 1);
    purge_fixture(&store, s).await;
    let first = store.read(s, 0, None).await.unwrap().next_sequence;
    let second = store.read(s, 0, None).await.unwrap().next_sequence;
    assert_eq!(store.purge(s, first).await, Ok(2), "the first purger");
    assert_eq!(
        store.purge(s, second).await,
        Err(conflict(s, 2, 3)),
        "the second, racing on the same read"
    );
    assert_eq!(store.purge(s, 3).await, Ok(0), "re-read: nothing left");
    assert_closed(&store, s, 2, "purged once").await;
}

#[cfg(feature = "purge")]
/// 14.43: a purge never takes the positions on its stream, refused or
/// landed: every handler stays where it was.
pub async fn a_purge_never_takes_the_positions_on_its_stream<S>(store: S)
where
    S: Store + Purge,
{
    let s = main_stream("account", 1);
    let kept = main_stream("account", 2);
    purge_fixture(&store, s).await;
    put(&store, key("b", s), 1).await.unwrap();
    put(&store, key("a", kept), 4).await.unwrap();
    assert_eq!(store.purge(s, 1).await, Err(conflict(s, 1, 2)));
    assert_eq!(
        (
            next_of(&store, key("a", s)).await,
            next_of(&store, key("b", s)).await
        ),
        (Ok(2), Ok(1)),
        "a refused purge keeps them"
    );
    assert_eq!(store.purge(s, 2).await, Ok(2));
    assert_eq!(
        (
            next_of(&store, key("a", s)).await,
            next_of(&store, key("b", s)).await
        ),
        (Ok(2), Ok(1)),
        "a purge that lands keeps them"
    );
    assert_eq!(
        next_of(&store, key("a", kept)).await,
        Ok(4),
        "another stream's kept"
    );
}

#[cfg(feature = "purge")]
/// 14.43, editions: an edition stream's purge is guarded by its head as
/// read (main's events below its fork, then its own), not main's head nor
/// its own row count. It deletes only the stream's own EVENTS (never
/// main's, and never its fork, which keeps the edition) and appends a
/// tombstone on the edition at its next sequence, as a main stream's: what
/// a reader of the edition then sees is main's events below the fork (they
/// are main's, untouched), the fork, and the tombstone, which closes the
/// edition's own history (a fold restarts from its default state there);
/// the edition's own events written after it continue past it.
pub async fn a_purge_of_a_forked_stream_is_guarded_by_its_head_as_read<S>(store: S)
where
    S: Store + Purge,
{
    let main = main_stream("account", 1);
    let e = edition_stream("account", 1, "what-if");
    append(&store, main, 0, &[page(0, 1), page(1, 1)])
        .await
        .unwrap();
    assert_eq!(fork(&store, e).await, 2, "at main's head");
    append(&store, e, 3, &[page(3, 5)]).await.unwrap();
    append(&store, main, 2, &[page(2, 3)]).await.unwrap();
    assert_eq!(
        store.purge(e, 3).await,
        Err(conflict(e, 3, 4)),
        "main's head"
    );
    assert_eq!(
        store.purge(e, 2).await,
        Err(conflict(e, 2, 4)),
        "its own row count"
    );
    assert_eq!(
        store.read(e, 0, None).await.unwrap().next_sequence,
        4,
        "refused: the fork kept"
    );
    assert_eq!(store.purge(e, 4).await, Ok(1), "its one own event");
    assert_eq!(
        store.read(main, 0, None).await.unwrap().pages,
        [page(0, 1), page(1, 1), page(2, 3)],
        "main untouched"
    );
    let closed = store.read(e, 0, None).await.unwrap();
    assert_eq!(
        (closed.next_sequence, closed.pages),
        (
            5,
            vec![page(0, 1), page(1, 1), created_page(2), tombstone::page(4)]
        ),
        "main below the fork, the fork, the edition's tombstone"
    );
}

#[cfg(feature = "purge")]
/// An edition's tombstone is a main stream's: a repeat purge with nothing
/// after it is a no-op, the edition's writes continue past it, and a second
/// purge keeps the first tombstone.
pub async fn an_edition_purge_continues_and_repeats_like_a_mains<S>(store: S)
where
    S: Store + Purge,
{
    let main = main_stream("account", 1);
    let e = edition_stream("account", 1, "what-if");
    append(&store, main, 0, &[page(0, 1), page(1, 1)])
        .await
        .unwrap();
    assert_eq!(fork(&store, e).await, 2);
    append(&store, e, 3, &[page(3, 5)]).await.unwrap();
    assert_eq!(store.purge(e, 4).await, Ok(1));
    assert_eq!(
        store.purge(e, 5).await,
        Ok(0),
        "nothing after the tombstone"
    );
    assert_eq!(
        append(&store, e, 5, &[page(5, 6)]).await,
        Ok(6),
        "continues after the tombstone"
    );
    assert_eq!(store.purge(e, 6).await, Ok(1), "the events after it");
    let twice = store.read(e, 0, None).await.unwrap();
    assert_eq!(
        twice
            .pages
            .iter()
            .map(EventPage::plain_sequence)
            .collect::<Vec<_>>(),
        [0, 1, 2, 4, 6],
        "both tombstones, the fork, main's below it"
    );
}

#[cfg(feature = "purge")]
/// An edition stream with no row of its own reads as main's: a purge of it
/// at main's head removes nothing and appends nothing (a tombstone is its
/// own row, and the first own row of an edition is its fork).
pub async fn a_purge_of_an_unforked_edition_stream_removes_nothing<S>(store: S)
where
    S: Store + Purge,
{
    let main = main_stream("account", 1);
    let other = edition_stream("account", 2, "what-if");
    let e = edition_stream("account", 1, "what-if");
    append(&store, main, 0, &[page(0, 1)]).await.unwrap();
    assert_eq!(fork(&store, other).await, 0, "the edition exists");
    assert_eq!(store.purge(e, 1).await, Ok(0));
    assert_eq!(
        store.read(e, 0, None).await.unwrap().pages,
        [page(0, 1)],
        "still main's"
    );
    assert_eq!(store.read(main, 0, None).await.unwrap().pages, [page(0, 1)]);
}

/// Decision 14.144 (the owner's ruling R6): an ended stream is purged as
/// any stream is, its `EditionEnded` no bar. Its own events after its fork
/// are deleted and a tombstone follows them; its fork and its end stay, so
/// the stream is still ended and takes no event after the purge either.
#[cfg(feature = "purge")]
pub async fn an_ended_stream_is_purged_and_stays_ended<S>(store: S)
where
    S: Store + Editions + Purge,
{
    let e = edition_stream("account", 1, "what-if");
    let own = forked_with_rows(&store, e).await;
    store.end_edition("what-if", &ended_meta()).await.unwrap();
    let head = store.head(e).await.unwrap().next_sequence;
    assert_eq!(head, own + 2, "its own event, then its end");
    assert_eq!(store.purge(e, head).await, Ok(1), "its own event alone");
    let pages = store.read(e, 0, None).await.unwrap().pages;
    let last = pages.last().expect("a tombstone");
    assert!(tombstone::is(last), "ends with a tombstone: {pages:?}");
    assert_eq!(last.plain_sequence(), head);
    assert_eq!(
        pages.iter().filter(|p| crate::is_fork(p)).count(),
        1,
        "its fork stays"
    );
    assert_eq!(
        pages.iter().filter(|p| crate::is_ended(p)).count(),
        1,
        "its end stays"
    );
    assert!(
        pages.iter().all(|p| p.plain_sequence() != own),
        "its event is gone"
    );
    assert_eq!(
        append(&store, e, head + 1, &[page(head + 1, 9)]).await,
        Err(StoreError::edition_ended(e)),
        "still ended"
    );
    assert_eq!(
        store.purge(e, head + 1).await,
        Ok(0),
        "a repeat purge removes nothing"
    );
}

// --------------------------------------------------------- editions (opt-in)

/// `ListEditions`: derived from the fork events on each call, one summary
/// per edition, by name, listing every stream's fork (decision 14.107: no
/// origin to tell apart; the stream count is the list's length).
pub async fn list_editions_derives_each_edition_from_its_fork_events<S>(store: S)
where
    S: Store + Editions,
{
    assert_eq!(store.list_editions().await, Ok(vec![]));
    append(&store, main_stream("order", 1), 0, &[page(0, 1)])
        .await
        .unwrap();
    let (w1, w2) = (
        edition_stream("order", 1, "what-if"),
        edition_stream("wallet", 2, "what-if"),
    );
    fork(&store, w1).await;
    append(&store, w1, 2, &[page(2, 4)]).await.unwrap();
    fork(&store, w2).await;
    let b = edition_stream("wallet", 2, "b-test");
    fork(&store, b).await;
    let summary = |name: &str, forks: Vec<EventRef>| EditionSummary {
        name: name.to_string(),
        forks,
    };
    assert_eq!(
        store.list_editions().await,
        Ok(vec![
            summary("b-test", vec![event_ref(b, 0)]),
            summary("what-if", vec![event_ref(w1, 1), event_ref(w2, 0)]),
        ])
    );
}

/// A stream's rows, to compare: its pages, its snapshot and the position
/// `k` on it.
async fn rows<S: Store>(
    store: &S,
    stream: StreamRef<'_>,
    k: PositionKey<'_>,
) -> (crate::stream::Slice, Option<Snapshot>, u64) {
    (
        store.read(stream, 0, None).await.unwrap(),
        store.read_snapshot(stream).await.unwrap(),
        next_of(store, k).await.unwrap(),
    )
}

/// `s`'s rows are `want`, as [`rows`] reads them with `k`.
async fn assert_rows<S: Store>(
    store: &S,
    s: StreamRef<'_>,
    k: PositionKey<'_>,
    want: &(crate::stream::Slice, Option<Snapshot>, u64),
    what: &str,
) {
    assert_eq!(&rows(store, s, k).await, want, "{what}");
}

/// Give `s` a row of each kind at `at`: event `n`, a snapshot at it with
/// `rules`, and handler `h`'s position past it.
async fn rows_at<S: Store>(store: &S, s: StreamRef<'_>, at: u64, n: u8, rules: &str) {
    append(store, s, at, &[page(at, n)]).await.unwrap();
    put_snapshot(store, s, &snapshot(at, rules)).await.unwrap();
    put(store, key("h", s), at + 1).await.unwrap();
}

/// Fork edition stream `s` at its head, then give it a row of each kind
/// of its own ([`rows_at`]) after the fork. Returns their sequence.
async fn forked_with_rows<S: Store>(store: &S, s: StreamRef<'_>) -> u64 {
    let at = fork(store, s).await + 1;
    rows_at(store, s, at, 2, "v2").await;
    at
}

/// The names of the editions the store lists.
async fn edition_names<S: Editions>(store: &S) -> Vec<String> {
    let listed = store.list_editions().await.unwrap();
    listed.into_iter().map(|s| s.name).collect()
}

/// Decision 14.129, ending by enumeration: `EndEdition` appends one
/// `EditionEnded`, stamped as asked, at the head of every stream forked in
/// the edition, and removes nothing: each stream keeps its rows (events,
/// snapshot, positions) and reads its history then its end; the edition
/// stays listed; main and other editions are untouched.
pub async fn ending_an_edition_appends_an_edition_ended_to_each_forked_stream<S>(store: S)
where
    S: Store + Editions,
{
    let main = main_stream("account", 1);
    let (e, other, kept) = (
        edition_stream("account", 1, "what-if"),
        edition_stream("ledger", 1, "what-if"),
        edition_stream("account", 1, "keep"),
    );
    rows_at(&store, main, 0, 1, "v1").await;
    let own = forked_with_rows(&store, e).await;
    fork(&store, other).await;
    forked_with_rows(&store, kept).await;
    let mains = rows(&store, main, key("h", main)).await;
    let kepts = rows(&store, kept, key("h", kept)).await;
    let before = rows(&store, e, key("h", e)).await;
    assert_eq!(
        store.end_edition("what-if", &ended_meta()).await,
        Ok(2),
        "both of its streams ended"
    );
    let (ended, snapshotted, position) = rows(&store, e, key("h", e)).await;
    let mut history = before.0.pages.clone();
    history.push(ended_page(own + 1));
    assert_eq!(ended.pages, history, "its history, then its end");
    assert_eq!(ended.next_sequence, own + 2);
    assert_eq!(
        (snapshotted, position),
        (before.1, before.2),
        "nothing of it removed"
    );
    assert_eq!(
        store.read(other, 0, None).await.unwrap().pages,
        [created_page(0), ended_page(1)],
        "a stream with no event of its own past its fork ends too"
    );
    assert_eq!(edition_names(&store).await, ["keep", "what-if"]);
    assert_rows(&store, main, key("h", main), &mains, "main untouched").await;
    assert_rows(&store, kept, key("h", kept), &kepts, "another untouched").await;
}

/// Decision 14.129 and ruling Q5 (2026-12-09): ending is idempotent per
/// stream. A stream already ended is left as it is, so ending again writes
/// nothing; a stream forked into the edition after it ended is ended by
/// the next call, alone.
pub async fn ending_an_edition_again_ends_only_what_has_not_ended<S>(store: S)
where
    S: Store + Editions,
{
    let (first, late) = (
        edition_stream("player", 1, "what-if"),
        edition_stream("table", 1, "what-if"),
    );
    fork(&store, first).await;
    assert_eq!(store.end_edition("what-if", &ended_meta()).await, Ok(1));
    let ended = store.read(first, 0, None).await.unwrap();
    assert_eq!(
        store.end_edition("what-if", &ended_meta()).await,
        Ok(0),
        "every stream ended already"
    );
    assert_eq!(
        store.read(first, 0, None).await.unwrap(),
        ended,
        "nothing written again"
    );
    fork(&store, late).await;
    assert_eq!(store.end_edition("what-if", &ended_meta()).await, Ok(1));
    assert_eq!(
        store.read(late, 0, None).await.unwrap().pages,
        [created_page(0), ended_page(1)]
    );
    assert_eq!(store.read(first, 0, None).await.unwrap(), ended);
}

/// Edition-meta-events.md §5: main is unnamed and can never be ended, and
/// an edition no stream is forked in is unknown. Both are refused, writing
/// nothing.
/// Why: ending an edition deletes nothing: its streams read on, their
/// handlers' positions stay, and a reactor moves past the `EditionEnded` it
/// is handed. A state gone from under a position that stayed would leave
/// the reactor going on from nothing.
pub async fn ending_an_edition_keeps_its_reactors_positions_and_states<S>(store: S)
where
    S: Store + Editions,
{
    let e = edition_stream("order", 1, "what-if");
    fork(&store, e).await;
    let k = key("order-mailer", e);
    let state = snapshot(0, "v1");
    put_state(&store, k, 1, &state).await.unwrap();
    store.end_edition("what-if", &ended_meta()).await.unwrap();
    assert_eq!(next_of(&store, k).await, Ok(1), "where it was");
    assert_eq!(
        state_of(&store, k).await,
        Ok(Some(state)),
        "with the state it had there"
    );
}

pub async fn ending_needs_an_edition_that_exists<S>(store: S)
where
    S: Store + Editions,
{
    let main = main_stream("account", 1);
    append(&store, main, 0, &[page(0, 1)]).await.unwrap();
    assert_eq!(
        store.end_edition("", &ended_meta()).await,
        Err(StoreError::EditionNameRequired)
    );
    assert_eq!(
        store.end_edition("what-if", &ended_meta()).await,
        Err(StoreError::EditionNotFound {
            name: "what-if".to_string(),
        })
    );
    assert_eq!(store.list_editions().await, Ok(vec![]), "nothing created");
    assert_eq!(
        store.read(main, 0, None).await.unwrap().pages,
        [page(0, 1)],
        "main untouched"
    );
}

/// Decision 14.129: an ended stream's last event is its `EditionEnded`.
/// A later write of events to it is refused `EditionEnded`, landing
/// nothing of the write; a write of marks on it lands (a handler moves
/// past the `EditionEnded` it was handed). Another edition's version of
/// the stream, and main's, are written as before.
pub async fn an_ended_stream_takes_no_more_events<S>(store: S)
where
    S: Store + Editions,
{
    let main = main_stream("account", 1);
    let (e, other) = (
        edition_stream("account", 1, "what-if"),
        edition_stream("account", 1, "other"),
    );
    fork(&store, e).await;
    fork(&store, other).await;
    store.end_edition("what-if", &ended_meta()).await.unwrap();
    let ended = store.read(e, 0, None).await.unwrap();
    let positions = [mark(key("projector", e), 0, 2)];
    let pages = [page(2, 2)];
    assert_eq!(
        store
            .write(Write {
                marks: &positions,
                ..Write::append("account", e, 2, &pages)
            })
            .await,
        Err(StoreError::edition_ended(e)),
        "an event after its end"
    );
    assert_eq!(store.read(e, 0, None).await.unwrap(), ended);
    assert_eq!(next_of(&store, key("projector", e)).await, Ok(0));
    assert_eq!(
        store.write(Write::marks("projector", &positions)).await,
        Ok(Written::default()),
        "a handler moves past the end"
    );
    assert_eq!(next_of(&store, key("projector", e)).await, Ok(2));
    assert_eq!(append(&store, other, 1, &[page(1, 3)]).await, Ok(2));
    assert_eq!(append(&store, main, 0, &[page(0, 4)]).await, Ok(1));
}

/// `stream`, of an edition the store holds nothing of, is as if the handlers
/// kept no record on it: an event that is no fork is refused, then a fork
/// lands as its first.
async fn a_fork_is_its_first_event<S: Store>(store: &S, stream: StreamRef<'_>) {
    assert_eq!(
        append(store, stream, 0, &[page(0, 1)]).await,
        Err(StoreError::edition_not_forked(stream)),
        "a record forks nothing"
    );
    assert_eq!(append(store, stream, 0, &[created_page(0)]).await, Ok(1));
}

/// Why: a position, and what is waited on beside it, is a handler's record
/// of a stream, which another store may hold: the stream's edition need not
/// be one this store has. Refused, a handler of another store's edition
/// could never move, nor say that it is stopped. It is kept in a write of
/// its own and beside the events of a step, and is listed with the rest;
/// only a fork makes an edition all the same (decision 14.107), so what the
/// store has of it is as it was.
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
    assert_eq!(store.position(afar(1)).await, Ok(stands(2)), "with a step");
    put_waiting(&store, afar(2), (0, 0), failed())
        .await
        .unwrap();
    let stopped = waits(0, Waiting::Failed(CODE.to_string()));
    assert_eq!(
        store.waiting("table-player").await,
        Ok(vec![(afar(2).stream.to_cover(), stopped, vec![])]),
        "alone, and listed"
    );
    a_fork_is_its_first_event(&store, afar(1).stream).await;
    assert_eq!(store.position(afar(1)).await, Ok(stands(2)), "still there");
}

/// One step on `s`, as a command handler and a projector take it: event
/// `n` at its head with `k`'s position past it, in one write; then a
/// snapshot at the event.
async fn step_at_head<S: Store>(store: &S, s: StreamRef<'_>, k: PositionKey<'_>, n: u8) {
    let at = store.head(s).await.unwrap().next_sequence;
    let pages = [page(at, 10 + n)];
    let positions = [mark(k, next_of(store, k).await.unwrap(), at + 1)];
    store
        .write(Write {
            marks: &positions,
            ..Write::append(k.handler, s, at, &pages)
        })
        .await
        .unwrap();
    put_snapshot(store, s, &snapshot(at, "v1")).await.unwrap();
}

/// The reference what-if (the owner's use: games and AI experimentation):
/// fork a stream into an edition, run several steps there, read both
/// timelines, end the edition (by enumeration), and main is byte-for-byte
/// as main alone made it.
pub async fn a_what_if_edition_runs_beside_main_and_leaves_main_untouched<S>(store: S)
where
    S: Store + Editions,
{
    let main = main_stream("game", 1);
    let e = edition_stream("game", 1, "what-if");
    let projector = |s| key("score", s);
    append(&store, main, 0, &[page(0, 1), page(1, 2), page(2, 3)])
        .await
        .unwrap();
    put_snapshot(&store, main, &snapshot(2, "v1"))
        .await
        .unwrap();
    put(&store, projector(main), 3).await.unwrap();
    let before = rows(&store, main, projector(main)).await;
    fork(&store, e).await;
    for n in 0..3u8 {
        step_at_head(&store, e, projector(e), n).await;
    }
    assert_rows(
        &store,
        main,
        projector(main),
        &before,
        "the edition's steps never touch main",
    )
    .await;
    append(&store, main, 3, &[page(3, 4)]).await.unwrap();
    let (timeline, snapshotted, position) = rows(&store, e, projector(e)).await;
    assert_eq!(
        timeline.pages,
        [
            page(0, 1),
            page(1, 2),
            page(2, 3),
            created_page(3),
            page(4, 10),
            page(5, 11),
            page(6, 12),
        ],
        "the edition's timeline: main's history, its fork, its own steps"
    );
    assert_eq!(snapshotted, Some(snapshot(6, "v1")));
    assert_eq!(position, 7);
    let main_alone = rows(&store, main, projector(main)).await;
    assert_eq!(main_alone.0.pages.len(), 4, "main's timeline: its own four");
    store.end_edition("what-if", &ended_meta()).await.unwrap();
    assert_rows(
        &store,
        main,
        projector(main),
        &main_alone,
        "the end never touches main",
    )
    .await;
    assert_eq!(edition_names(&store).await, ["what-if"]);
    let ended = store.read(e, 0, None).await.unwrap().pages;
    assert_eq!(ended.len(), 8, "its timeline, then its end");
    assert_eq!(ended[..7], timeline.pages[..]);
    assert_eq!(ended[7], ended_page(7));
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
    assert_eq!(slice.next_sequence, 1);
    assert_eq!(slice.last_recorded_at, Some(at(0)));
    assert_eq!(
        reads.read(late, 0, None).await.unwrap().next_sequence,
        0,
        "begun after"
    );
    drop(reads);
    let mut later = reader.begin_read().await.unwrap();
    assert_eq!(later.covers("account").await, Ok(covers(&[early, late])));
    assert_eq!(later.read(early, 0, None).await.unwrap().next_sequence, 3);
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

#[cfg(feature = "purge")]
async fn a_read_unit_keeps_a_stream_purged_after_it_began_between<S>(reader: &S, writer: &S)
where
    S: Store + ReadStore + Purge,
{
    let purged = main_stream("account", 1);
    let kept = main_stream("account", 2);
    append(writer, purged, 0, &[page(0, 1), page(1, 2)])
        .await
        .unwrap();
    append(writer, kept, 0, &[page(0, 3)]).await.unwrap();
    let mut reads = reader.begin_read().await.unwrap();
    let listed = reads.covers("account").await.unwrap();
    assert_eq!(listed, covers(&[purged, kept]));
    assert_eq!(writer.purge(purged, 2).await, Ok(2));
    let slice = reads.read(purged, 0, None).await.unwrap();
    assert_eq!(slice.pages, [page(0, 1), page(1, 2)], "whole, as it began");
    assert_eq!(reads.covers("account").await, Ok(listed), "listed still");
    drop(reads);
    let mut later = reader.begin_read().await.unwrap();
    assert_eq!(later.covers("account").await, Ok(covers(&[purged, kept])));
    assert_eq!(
        later.read(purged, 0, None).await.unwrap().pages,
        [tombstone::page(2)],
        "a later unit reads its tombstone"
    );
}

#[cfg(feature = "purge")]
pub async fn a_read_unit_keeps_a_stream_purged_after_it_began<S>((reader, writer): (S, S))
where
    S: Store + ReadStore + Purge,
{
    a_read_unit_keeps_a_stream_purged_after_it_began_between(&reader, &writer).await;
}

#[cfg(feature = "purge")]
pub async fn a_read_unit_keeps_a_stream_purged_after_it_began_through_one_handle<S>(store: S)
where
    S: Store + ReadStore + Purge,
{
    a_read_unit_keeps_a_stream_purged_after_it_began_between(&store, &store).await;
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

#[cfg(feature = "purge")]
/// A stream purged after a read unit began keeps, through the unit, its
/// head and its snapshot as well as its pages.
async fn a_read_unit_keeps_the_head_and_snapshot_of_a_stream_purged_after_it_began_between<S>(
    reader: &S,
    writer: &S,
) where
    S: Store + ReadStore + Purge,
{
    let s = main_stream("account", 1);
    append(writer, s, 0, &[page(0, 1), page(1, 2)])
        .await
        .unwrap();
    put_snapshot(writer, s, &snapshot(1, "v1")).await.unwrap();
    let mut reads = reader.begin_read().await.unwrap();
    assert_eq!(writer.purge(s, 2).await, Ok(2));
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

#[cfg(feature = "purge")]
pub async fn a_read_unit_keeps_the_head_and_snapshot_of_a_stream_purged_after_it_began<S>(
    (reader, writer): (S, S),
) where
    S: Store + ReadStore + Purge,
{
    a_read_unit_keeps_the_head_and_snapshot_of_a_stream_purged_after_it_began_between(
        &reader, &writer,
    )
    .await;
}

#[cfg(feature = "purge")]
pub async fn a_read_unit_keeps_the_head_and_snapshot_of_a_stream_purged_after_it_began_through_one_handle<
    S,
>(
    store: S,
) where
    S: Store + ReadStore + Purge,
{
    a_read_unit_keeps_the_head_and_snapshot_of_a_stream_purged_after_it_began_between(
        &store, &store,
    )
    .await;
}

/// 14.32: a read unit refuses a stream in an edition that does not exist
/// (no fork event of it anywhere), in its reads, head and snapshot; once
/// the edition exists, an unforked stream of it reads as main's.
async fn a_read_unit_refuses_an_unknown_edition_and_reads_an_unforked_stream_as_main_between<S>(
    reader: &S,
    writer: &S,
) where
    S: Store + ReadStore,
{
    let main = main_stream("account", 1);
    let e = edition_stream("account", 1, "what-if");
    append(writer, main, 0, &[page(0, 1)]).await.unwrap();
    put_snapshot(writer, main, &snapshot(0, "v1"))
        .await
        .unwrap();
    let unknown = || StoreError::unknown_edition(e);
    let mut reads = reader.begin_read().await.unwrap();
    assert_eq!(reads.read(e, 0, None).await, Err(unknown()));
    assert_eq!(reads.head(e).await, Err(unknown()), "its head");
    assert_eq!(reads.read_snapshot(e).await, Err(unknown()), "its snapshot");
    assert_eq!(reads.covers("account").await, Ok(covers(&[main])));
    drop(reads);
    fork(writer, edition_stream("account", 2, "what-if")).await;
    let mut reads = reader.begin_read().await.unwrap();
    assert_eq!(
        reads.read(e, 0, None).await.unwrap().pages,
        [page(0, 1)],
        "a known edition's unforked stream: main's version"
    );
    assert_eq!(reads.head(e).await.unwrap().next_sequence, 1);
    assert_eq!(
        reads.read_snapshot(e).await,
        Ok(None),
        "no snapshot of main's"
    );
}

pub async fn a_read_unit_refuses_an_unknown_edition_and_reads_an_unforked_stream_as_main<S>(
    (reader, writer): (S, S),
) where
    S: Store + ReadStore,
{
    a_read_unit_refuses_an_unknown_edition_and_reads_an_unforked_stream_as_main_between(
        &reader, &writer,
    )
    .await;
}

pub async fn a_read_unit_refuses_an_unknown_edition_and_reads_an_unforked_stream_as_main_through_one_handle<
    S,
>(
    store: S,
) where
    S: Store + ReadStore,
{
    a_read_unit_refuses_an_unknown_edition_and_reads_an_unforked_stream_as_main_between(
        &store, &store,
    )
    .await;
}

/// A read unit reads a forked stream as the store does: main below its
/// fork, then its own; its own snapshot only.
pub async fn a_read_unit_reads_a_forked_stream_through_to_main<S>(store: S)
where
    S: Store + ReadStore,
{
    let main = main_stream("account", 1);
    let e = edition_stream("account", 1, "what-if");
    append(&store, main, 0, &[page(0, 1), page(1, 1)])
        .await
        .unwrap();
    put_snapshot(&store, main, &snapshot(1, "v1"))
        .await
        .unwrap();
    fork(&store, e).await;
    append(&store, main, 2, &[page(2, 3)]).await.unwrap();
    {
        let mut reads = store.begin_read().await.unwrap();
        assert_eq!(
            reads.read(e, 0, None).await.unwrap().pages,
            [page(0, 1), page(1, 1), created_page(2)]
        );
        let head = reads.head(e).await.unwrap();
        assert_eq!(head.next_sequence, 3);
        assert_eq!(
            reads.read_snapshot(e).await,
            Ok(None),
            "main's is not the edition's"
        );
    }
    append(&store, e, 3, &[page(3, 5)]).await.unwrap();
    put_snapshot(&store, e, &snapshot(3, "v2")).await.unwrap();
    let mut reads = store.begin_read().await.unwrap();
    assert_eq!(reads.head(e).await.unwrap().next_sequence, 4);
    assert_eq!(reads.read_snapshot(e).await, Ok(Some(snapshot(3, "v2"))));
    assert_eq!(reads.read_snapshot(main).await, Ok(Some(snapshot(1, "v1"))));
    assert_eq!(reads.covers("account").await, Ok(covers(&[main, e])));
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

/// Require `follower` to have exactly the streams of `want` to take now,
/// each once, from the first event written to its head, in any order; none to
/// take if `want` is empty. Polled once (no runtime needed): a call that answered has told it.
fn assert_handed(follower: &mut Follower, want: &[(StreamRef<'_>, Range<u64>)], what: &str) {
    use std::task::{Context, Poll, Waker};
    let mut next = std::pin::pin!(follower.next());
    let handed = match next.as_mut().poll(&mut Context::from_waker(Waker::noop())) {
        Poll::Ready(handed) => {
            assert!(!handed.is_empty(), "{what}: woken with no stream");
            handed
        }
        Poll::Pending => Vec::new(),
    };
    let want: Vec<Touched> = (want.iter())
        .map(|(stream, written)| Touched {
            stream: stream.to_cover(),
            from: written.start,
            head: written.end,
        })
        .collect();
    let same = handed.len() == want.len() && want.iter().all(|t| handed.contains(t));
    assert!(same, "{what}: handed {handed:?}, not {want:?}");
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

/// Why: ending an edition writes one event to each of its streams, in one
/// commit. A hand-over naming one of them, or none, leaves the handlers of
/// the others following an edition that has ended: an ended stream gets no
/// later event to put that right.
pub async fn every_stream_an_ended_edition_wrote_is_handed_over<S>(store: S)
where
    S: Store + CommitNotify + Editions,
{
    let (one, two) = (
        edition_stream("account", 1, "what-if"),
        edition_stream("ledger", 1, "what-if"),
    );
    fork(&store, one).await;
    fork(&store, two).await;
    let mut follower = store.follow();
    store.end_edition("what-if", &ended_meta()).await.unwrap();
    assert_handed(
        &mut follower,
        &[(one, 1..2), (two, 1..2)],
        "both streams ended",
    );
    store.end_edition("what-if", &ended_meta()).await.unwrap();
    assert_handed(&mut follower, &[], "ended already: nothing written");
}

/// Why: the store writes a purge's tombstone and an edition's end itself;
/// no aggregate does. Were only commands' writes handed over, every handler
/// of a purged stream would go on holding what it was told to forget: a
/// purged stream may get no other event.
pub async fn a_purge_and_an_edition_ended_are_handed_over<S>(store: S)
where
    S: Store + CommitNotify + Editions + Purge,
{
    let (main, forked) = (
        main_stream("account", 1),
        edition_stream("account", 2, "what-if"),
    );
    append(&store, main, 0, &[page(0, 1), page(1, 1)])
        .await
        .unwrap();
    fork(&store, forked).await;
    let mut follower = store.follow();
    store.purge(main, 2).await.unwrap();
    assert_handed(
        &mut follower,
        &[(main, 2..3)],
        "a purge, past its tombstone",
    );
    store.end_edition("what-if", &ended_meta()).await.unwrap();
    assert_handed(&mut follower, &[(forked, 1..2)], "an edition ended");
}

/// Why: a parked stream's events wait for its letter, and no event need
/// come after them: once the letter goes, nothing but this hand-over starts
/// them. However it goes: removed by id or by key, drained, or replayed and
/// landed. A replay that failed leaves it parked. No event was written, and
/// the hand-over says so: a subscriber of what commits is sent nothing.
pub async fn a_stream_no_longer_parked_is_handed_over<S>(store: S)
where
    S: Store + CommitNotify + DeadLetterStore,
{
    let s = main_stream("order", 1);
    let pages: Vec<_> = (0..4).map(|n| page(n, 1)).collect();
    append(&store, s, 0, &pages).await.unwrap();
    let letters = [0, 1, 2, 3].map(|n| dead_letter(s, DeadLetterAt::Sequence(n), "summary", 1));
    park_by(&store, "summary", s, &letters).await;
    let ids = ids_of(&every_kept(&store).await);
    let mut follower = store.follow();
    let by_id = Write {
        removed_letters: &ids[..1],
        ..Write::by("summary")
    };
    store.write(by_id).await.unwrap();
    assert_handed(&mut follower, &[(s, 4..4)], "removed by id");
    let by_key = [letters[1].key().unwrap()];
    store.remove_dead_letters(&by_key).await.unwrap();
    assert_handed(&mut follower, &[(s, 4..4)], "removed by key");
    let at = Timestamp::default();
    let failed = Replay::decided(at, ReplayOutcome::Failed);
    store.record_replay(ids[2], &failed).await.unwrap();
    assert_handed(&mut follower, &[], "a replay that failed");
    let applied = Replay::decided(at, ReplayOutcome::Applied);
    store.record_replay(ids[2], &applied).await.unwrap();
    assert_handed(&mut follower, &[(s, 4..4)], "a replay that landed");
    store.drain_dead_letters(s).await.unwrap();
    assert_handed(&mut follower, &[(s, 4..4)], "drained");
}

/// Why: a follower told of a stream reads where its handler stands to know
/// whether to take it up; a start finds it by that mark alone. Were the two
/// apart, a stream let go would be left for the next start (marked and told
/// to nobody), or lost by a crash before it is handled on (told and not
/// marked). So a letter's leaving does both, by every way it leaves, to the
/// stream it parked, which need not be the one it is about.
pub async fn a_released_stream_is_left_unfinished_and_handed_over<S>(store: S)
where
    S: Store + CommitNotify + DeadLetterStore,
{
    let parked = key("summary", main_stream("order", 1));
    append(&store, parked.stream, 0, &[page(0, 1), page(1, 1)])
        .await
        .unwrap();
    put(&store, parked, 1).await.unwrap();
    let about = main_stream("account", 1);
    for (n, way) in (0..).zip(["by id", "by key", "replayed", "drained"]) {
        let letter = dead_letter(about, DeadLetterAt::Sequence(n), parked.handler, 1);
        park_marked(&store, parked, 1, &[letter]).await;
        let id = store
            .park_mark(parked.handler, parked.stream)
            .await
            .unwrap()[0];
        let mut follower = store.follow();
        leaves(&store, &kept_of(&store, id).await, way).await;
        assert_handed(&mut follower, &[(parked.stream, 2..2)], way);
        let at = store.position(parked).await;
        assert_eq!(at, Ok(waits(1, Waiting::Unfinished)), "{way}");
    }
}

/// `kept` out of its park mark by `way`.
async fn leaves<S: EventStore + DeadLetterStore>(store: &S, kept: &KeptLetter, way: &str) {
    let about = kept.letter.key().unwrap();
    match way {
        "by id" => {
            let removal = Write {
                removed_letters: &[kept.id],
                ..Write::by(about.component)
            };
            store.write(removal).await.map(drop).unwrap();
        }
        "by key" => store.remove_dead_letters(&[about]).await.map(drop).unwrap(),
        "replayed" => {
            let applied = Replay::decided(Timestamp::default(), ReplayOutcome::Applied);
            store
                .record_replay(kept.id, &applied)
                .await
                .map(drop)
                .unwrap();
        }
        _ => (store.drain_dead_letters(about.stream).await)
            .map(drop)
            .unwrap(),
    }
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
    let then = store.read_until_time(s, &at(2)).await.unwrap();
    assert_eq!(then.pages, pages[..3], "recorded at or before: inclusive");
    assert_eq!(then.next_sequence, 5, "the stream's end, as read");
    assert_eq!(store.read_until_time(s, &at(9)).await.unwrap().pages, pages);
    let before = Timestamp {
        seconds: -1,
        nanos: 0,
    };
    assert_eq!(store.read_until_time(s, &before).await.unwrap().pages, []);
    assert_eq!(
        store
            .read_until_time(main_stream("account", 2), &at(9))
            .await
            .unwrap()
            .next_sequence,
        0
    );
}

pub async fn read_by_correlation_gives_one_book_per_stream<S>(store: S)
where
    S: Store + ReadByCorrelation,
{
    let (a1, a2, l1) = (
        main_stream("account", 1),
        main_stream("account", 2),
        main_stream("ledger", 1),
    );
    let (fork1, fork3) = (
        edition_stream("account", 1, "what-if"),
        edition_stream("account", 3, "what-if"),
    );
    append(
        &store,
        a1,
        0,
        &[
            correlated(0, 1, 7),
            correlated(1, 2, 8),
            correlated(2, 3, 7),
        ],
    )
    .await
    .unwrap();
    append(&store, a2, 0, &[correlated(0, 4, 8)]).await.unwrap();
    append(&store, l1, 0, &[correlated(0, 5, 7)]).await.unwrap();
    fork(&store, fork1).await;
    append(&store, fork1, 4, &[correlated(4, 9, 7)])
        .await
        .unwrap();
    fork(&store, fork3).await;
    append(&store, fork3, 1, &[correlated(1, 6, 7)])
        .await
        .unwrap();
    let book = |s: StreamRef<'_>, pages: Vec<EventPage>, next| EventBook {
        cover: Some(s.to_cover()),
        pages,
        next_sequence: Some(Sequence::at(next)),
        ..EventBook::default()
    };
    assert_eq!(
        store.read_by_correlation(None, None, command(7)).await,
        Ok(vec![
            book(a1, vec![correlated(0, 1, 7), correlated(2, 3, 7)], 3),
            book(l1, vec![correlated(0, 5, 7)], 1),
        ]),
        "every aggregate, main only, its pages only, in stream order"
    );
    assert_eq!(
        store
            .read_by_correlation(Some("ledger"), None, command(7))
            .await,
        Ok(vec![book(l1, vec![correlated(0, 5, 7)], 1)])
    );
    let ledger_in_what_if = edition_stream("ledger", 1, "what-if");
    assert_eq!(
        store
            .read_by_correlation(None, Some("what-if"), command(7))
            .await,
        Ok(vec![
            book(
                fork1,
                vec![
                    correlated(0, 1, 7),
                    correlated(2, 3, 7),
                    correlated(4, 9, 7)
                ],
                5
            ),
            book(fork3, vec![correlated(1, 6, 7)], 2),
            book(ledger_in_what_if, vec![correlated(0, 5, 7)], 1),
        ]),
        "the edition's timeline: each stream as `read` reads it in the edition, \
         its created streams with their history, an uncreated one as main's"
    );
    assert_eq!(
        store.read_by_correlation(None, None, command(9)).await,
        Ok(vec![])
    );
}

/// Decision 14.142: a correlation read in an edition forked from an
/// edition reads each stream as the edition reads it, so a correlated event
/// that lies in the parent edition's rows, below the stream's own fork,
/// is the edition's too; the parent's correlated event above the fork is
/// not, nor is anything in an edition the stream was never forked from.
pub async fn read_by_correlation_walks_an_editions_ancestors<S>(store: S)
where
    S: Store + ReadByCorrelation,
{
    let main = main_stream("account", 1);
    let what_if = edition_stream("account", 1, "what-if");
    let deeper = edition_stream("account", 1, "deeper");
    let other = edition_stream("account", 1, "other");
    append(&store, main, 0, &[correlated(0, 1, 8)])
        .await
        .unwrap();
    assert_eq!(fork(&store, what_if).await, 1);
    append(&store, what_if, 2, &[correlated(2, 2, 7)])
        .await
        .unwrap();
    append(&store, deeper, 3, &[created_from(3, "what-if")])
        .await
        .unwrap();
    append(&store, what_if, 3, &[correlated(3, 3, 7)])
        .await
        .unwrap();
    assert_eq!(fork(&store, other).await, 1);
    append(&store, other, 2, &[correlated(2, 4, 7)])
        .await
        .unwrap();
    assert_eq!(
        store
            .read_by_correlation(None, Some("deeper"), command(7))
            .await,
        Ok(vec![EventBook {
            cover: Some(deeper.to_cover()),
            pages: vec![correlated(2, 2, 7)],
            next_sequence: Some(Sequence::at(4)),
            ..EventBook::default()
        }]),
        "the parent's correlated event below the fork, never its later one \
         nor another edition's"
    );
}

pub async fn list_streams_is_every_aggregates_covers_in_order<S>(store: S)
where
    S: Store + ListStreams,
{
    append(&store, main_stream("ledger", 1), 0, &[page(0, 1)])
        .await
        .unwrap();
    fork(&store, edition_stream("account", 1, "a")).await;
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
/// sequence its next event takes, main's and an edition's alike (an
/// edition stream's counting from the timeline it reads), so a coordinator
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
    let forked = edition_stream("account", 2, "a");
    let at = fork(&store, forked).await;
    append(&store, forked, at + 1, &[page(at + 1, 2)])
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
            (forked.to_cover(), 5),
        ]),
        "each stream's own head: the edition's past its fork at 3"
    );
    assert_eq!(
        store.list_streams(None).await,
        Ok(vec![
            (one.to_cover(), 1),
            (three.to_cover(), 3),
            (forked.to_cover(), 5),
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
    fork(&store, edition_stream("account", 1, "a")).await;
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

#[cfg(feature = "purge")]
/// A handler's record of a stream outlives the stream's purge (the stream
/// is kept, with its tombstone, and stays listed); forgotten (its position
/// put back to 0), it is out of the record.
pub async fn a_handlers_record_outlives_a_purge_until_forgotten<S>(store: S)
where
    S: Store + Purge + Processed + ListStreams,
{
    let s = main_stream("account", 1);
    append(&store, s, 0, &[page(0, 1), page(1, 1)])
        .await
        .unwrap();
    put(&store, key("h", s), 2).await.unwrap();
    store.purge(s, 2).await.unwrap();
    assert_eq!(store.processed("h").await, Ok(vec![(s.to_cover(), 2)]));
    assert_eq!(
        store.list_streams(None).await,
        Ok(vec![(s.to_cover(), 3)]),
        "the store lists it still, its head past the tombstone: a purged \
         stream is destroyed, not gone"
    );
    put(&store, key("h", s), 0).await.unwrap();
    assert_eq!(store.processed("h").await, Ok(vec![]), "forgotten");
}

// ------------------------------------------------------------ outbox (opt-in)

/// A store that keeps an outbox offers it ([`EventStore::outbox`]): a
/// process manager's coordinator, holding the store as a plain
/// [`Store`], finds it there, and refuses to run a process manager over a
/// store that offers none (decision 14.118). Offered, it is the store's
/// own: an entry written with a step is pending through it.
pub async fn a_store_keeping_an_outbox_offers_it<S>(store: S)
where
    S: Store + Outbox,
{
    let entries = [entry(1, "order-fulfilment", 1)];
    put_outbox(&store, &entries).await;
    let offered = store.outbox().expect("a store keeping an outbox offers it");
    assert_eq!(offered.pending(10).await.unwrap(), entries);
}

/// A write clears the entries it names and adds its own, in that order, all
/// of it or none: an entry of the id it clears is added again, and a
/// refused write clears nothing.
pub async fn a_write_clears_outbox_entries_with_its_own<S>(store: S)
where
    S: Store + Outbox,
{
    let first = [
        entry(1, "order-fulfilment", 1),
        entry(2, "order-fulfilment", 2),
    ];
    let write = Write {
        outbox: &first,
        ..Write::by("order-fulfilment")
    };
    store.write(write).await.unwrap();
    let again = [entry(1, "order-fulfilment", 9)];
    let cleared = [command(1), command(2)];
    let own = main_stream("order-fulfilment", 1);
    let stale = [page(3, 1)];
    let third = [entry(3, "order-fulfilment", 3)];
    let refused = Write {
        outbox: &third,
        cleared: &cleared,
        ..Write::append("order-fulfilment", own, 3, &stale)
    };
    assert!(store.write(refused).await.is_err(), "refused");
    assert_eq!(
        store.pending(10).await,
        Ok(first.to_vec()),
        "refused: nothing cleared, nothing added"
    );
    let write = Write {
        outbox: &again,
        cleared: &cleared,
        ..Write::by("order-fulfilment")
    };
    store.write(write).await.unwrap();
    assert_eq!(
        store.pending(10).await,
        Ok(again.to_vec()),
        "cleared, then its own added"
    );
}

/// 5.6: the outbox lands with the step's events and positions, in one
/// write, or none of it does. An entry is no event.
pub async fn an_outbox_entry_lands_with_its_write_or_not_at_all<S>(store: S)
where
    S: Store + Outbox,
{
    let own = main_stream("order-fulfilment", 1);
    let k = key("order-fulfilment", main_stream("order", 1));
    append(&store, own, 0, &[page(0, 1)]).await.unwrap();
    let entries = [
        entry(1, "order-fulfilment", 1),
        entry(2, "order-fulfilment", 2),
    ];
    let positions = [mark(k, 0, 1)];
    assert_eq!(
        store
            .write(Write {
                marks: &positions,
                outbox: &entries,
                ..Write::append(k.handler, own, 0, &[page(0, 2)])
            })
            .await,
        Err(conflict(own, 0, 1)),
        "a conflict"
    );
    assert_eq!(store.pending(10).await, Ok(vec![]), "refused: no entry");
    assert_eq!(next_of(&store, k).await, Ok(0));
    store
        .write(Write {
            marks: &positions,
            outbox: &entries,
            ..Write::append(k.handler, own, 1, &[page(1, 2)])
        })
        .await
        .unwrap();
    assert_eq!(store.pending(10).await, Ok(entries.to_vec()));
    assert_eq!(next_of(&store, k).await, Ok(1), "with its checkpoint");
    assert_eq!(
        store.head(own).await.unwrap().next_sequence,
        2,
        "and its events"
    );
    // A policy's step: a position and its commands, no stream.
    let policy_positions = [mark(key("order-wallet", main_stream("order", 1)), 0, 2)];
    let commands = [entry(3, "order-wallet", 3)];
    store
        .write(Write {
            marks: &policy_positions,
            outbox: &commands,
            ..Write::by("order-wallet")
        })
        .await
        .unwrap();
    assert_eq!(store.pending(10).await.unwrap().len(), 3);
    assert_eq!(
        store.covers("order-wallet").await,
        Ok(vec![]),
        "an entry is no event"
    );
}

/// Why: a reactor whose state lands apart from its position runs an effect
/// again on state that already counts it, or never counts it. Its state,
/// its position and its outputs are one write: all of them land, or, the
/// position moved or the entry it claims gone, none of them.
pub async fn a_reactors_state_lands_with_its_position_and_outbox_or_not_at_all<S>(store: S)
where
    S: Store + Outbox,
{
    let k = key("order-mailer", main_stream("order", 1));
    let sent = [entry(1, k.handler, 1), entry(2, k.handler, 2)];
    let states = [snapshot(0, "v1"), snapshot(1, "v1")];
    let (first, second) = ([mark(k, 0, 1)], [mark(k, 1, 2)]);
    let step = |marks, (at, read): (usize, u64), claimed| Write {
        outbox: &sent[at..=at],
        claimed,
        reactor_state: Some(StateWrite {
            stream: k.stream,
            expected: read,
            state: &states[at],
        }),
        ..Write::marks(k.handler, marks)
    };
    store.write(step(&first, (0, 0), &[])).await.unwrap();
    assert_eq!(next_of(&store, k).await, Ok(1));
    assert_eq!(store.pending(9).await, Ok(vec![sent[0].clone()]));
    assert_eq!(
        state_of(&store, k).await,
        Ok(Some(states[0].clone())),
        "the state landed with the position and the outbox entry"
    );
    let gone = [command(9)];
    let now = version_of(&store, k).await;
    // A second copy of the first step read the state before it, too: its
    // position answers, which is what says its step is done.
    let refusals = [
        (
            step(&first, (1, 0), &[]),
            StoreError::position_moved(k.handler, k.stream, 0, 1),
        ),
        (
            step(&second, (1, now), &gone),
            StoreError::NotPending {
                owner: k.handler.into(),
                id: gone[0],
            },
        ),
    ];
    for (write, refused) in refusals {
        assert_eq!(store.write(write).await, Err(refused.clone()));
        assert_eq!(next_of(&store, k).await, Ok(1), "{refused:?}");
        assert_eq!(
            store.pending(9).await,
            Ok(vec![sent[0].clone()]),
            "{refused:?}"
        );
        assert_eq!(
            state_of(&store, k).await,
            Ok(Some(states[0].clone())),
            "refused, the earlier state stays: {refused:?}"
        );
    }
    store.write(step(&second, (1, now), &[])).await.unwrap();
    assert_eq!(
        state_of(&store, k).await,
        Ok(Some(states[1].clone())),
        "the next answer's replaces it"
    );
}

/// Why: a write redone on the state as it is now lands its other rows then.
/// One refused for its state that left any of them behind lands them twice,
/// or moves the position past a step whose state was never kept. Its marks
/// are true and its claim is pending, so its state alone refuses it.
pub async fn a_stale_state_refuses_everything_in_its_write<S>(store: S)
where
    S: Store + Outbox,
{
    let own = main_stream("order-mailer", 9);
    let k = key("order-mailer", main_stream("order", 1));
    put_state(&store, k, 1, &snapshot(0, "asked"))
        .await
        .unwrap();
    let kept = [entry(1, k.handler, 1), entry(2, k.handler, 2)];
    put_outbox(&store, &kept).await;
    let read = store.read_reactor_state(k).await.unwrap();
    let first = snapshot(0, "first");
    answer(&store, k, &read, &first).await.unwrap();
    let now = store.read_reactor_state(k).await.unwrap();
    let (stale, marks, sent) = (
        snapshot(1, "stale"),
        [mark(k, 1, 2)],
        [entry(3, k.handler, 3)],
    );
    let (cleared, claimed) = ([kept[0].id], [kept[1].id]);
    let pages = [page(0, 1)];
    let write = Write {
        marks: &marks,
        outbox: &sent,
        cleared: &cleared,
        claimed: &claimed,
        reactor_state: Some(StateWrite {
            stream: k.stream,
            expected: read.version,
            state: &stale,
        }),
        ..Write::append(k.handler, own, 0, &pages)
    };
    assert_eq!(store.write(write).await, state_moved(k, &read, &now));
    assert_eq!(state_of(&store, k).await, Ok(Some(first)), "its state");
    assert_eq!(pages_read(&store, own).await, [], "its events");
    assert_eq!(next_of(&store, k).await, Ok(1), "its mark");
    assert_eq!(
        store.pending(9).await,
        Ok(kept.to_vec()),
        "its outbox entries"
    );
}

/// Why (spec 14.181, decision 14.168): a refusal is answered once, by the
/// write that claims the refused command's entry. The state of that answer
/// lands with the claim and marks no stream; a second answer, the entry
/// gone, leaves the state of the first.
pub async fn a_refusals_answer_lands_its_state_with_its_entry_claimed<S>(store: S)
where
    S: Store + Outbox,
{
    let k = key("order-mailer", main_stream("order", 1));
    let sent = [entry(1, k.handler, 1)];
    let (asked, answered, again) = (snapshot(0, "a"), snapshot(0, "b"), snapshot(0, "c"));
    let first = [mark(k, 0, 1)];
    let step = Write {
        outbox: &sent,
        reactor_state: Some(StateWrite {
            stream: k.stream,
            expected: 0,
            state: &asked,
        }),
        ..Write::marks(k.handler, &first)
    };
    store.write(step).await.unwrap();
    let refused = [sent[0].id];
    let answer = |state, expected| Write {
        claimed: &refused,
        reactor_state: Some(StateWrite {
            stream: k.stream,
            expected,
            state,
        }),
        ..Write::by(k.handler)
    };
    store
        .write(answer(&answered, version_of(&store, k).await))
        .await
        .unwrap();
    assert_eq!(store.pending(9).await, Ok(vec![]), "the entry claimed");
    assert_eq!(next_of(&store, k).await, Ok(1), "no position moved");
    assert_eq!(
        state_of(&store, k).await,
        Ok(Some(answered.clone())),
        "the answer's state"
    );
    assert_eq!(
        store
            .write(answer(&again, version_of(&store, k).await))
            .await,
        Err(StoreError::NotPending {
            owner: k.handler.into(),
            id: refused[0],
        })
    );
    assert_eq!(
        state_of(&store, k).await,
        Ok(Some(answered)),
        "a refusal answered already lands no second state"
    );
}

/// A write holds one component's rows only (position-tracker ruling 1): an
/// outbox entry another component wrote is refused, and nothing of the
/// write lands.
pub async fn a_write_holding_another_components_entry_is_refused<S>(store: S)
where
    S: Store + Outbox,
{
    let k = key("order-wallet", main_stream("order", 1));
    let marks = [mark(k, 0, 1)];
    let entries = [entry(1, "order-wallet", 1), entry(2, "order-ledger", 2)];
    assert_eq!(
        store
            .write(Write {
                marks: &marks,
                outbox: &entries,
                ..Write::by(k.handler)
            })
            .await,
        Err(StoreError::foreign_row(
            "order-wallet",
            "outbox",
            "order-ledger"
        ))
    );
    assert_eq!(store.pending(10).await, Ok(vec![]), "no entry landed");
    assert_eq!(next_of(&store, k).await, Ok(0), "nor its mark");
}

/// A write clears its owner's entries only: an id pending as another
/// component's entry is left pending.
pub async fn a_write_clears_only_its_owners_entries<S>(store: S)
where
    S: Store + Outbox,
{
    let (ours, theirs) = (entry(1, "order-wallet", 1), entry(2, "order-ledger", 2));
    put_outbox(&store, &[ours.clone(), theirs.clone()]).await;
    let cleared = [ours.id, theirs.id];
    store
        .write(Write {
            cleared: &cleared,
            ..Write::by("order-wallet")
        })
        .await
        .unwrap();
    assert_eq!(store.pending(10).await, Ok(vec![theirs]));
}

/// Decision 14.168 (event-receivers.md §4): a write that claims its
/// owner's outbox entry clears it, and lands only while the entry is
/// pending as its owner's: a second write claiming it is refused
/// [`StoreError::NotPending`] and lands nothing, its letter and its own
/// entries included, and so is a claim of another component's entry.
/// Guards a refusal recorded twice, once by each relay that raced to it.
pub async fn a_claimed_entry_is_cleared_and_the_write_lands_only_while_it_is_pending<S>(store: S)
where
    S: Store + Outbox,
{
    let (ours, theirs) = (entry(1, "order-wallet", 1), entry(2, "order-ledger", 2));
    put_outbox(&store, &[ours.clone(), theirs.clone()]).await;
    let answered = [entry(3, "order-wallet", 3)];
    let claim = [ours.id];
    let claiming = || Write {
        outbox: &answered,
        claimed: &claim,
        ..Write::by("order-wallet")
    };
    store.write(claiming()).await.unwrap();
    let left = store.pending(10).await.unwrap();
    assert!(
        same_entries(&left, &[&theirs, &answered[0]]),
        "claimed and cleared, the answer added: {left:?}"
    );
    store
        .clear("order-wallet", &[answered[0].id])
        .await
        .unwrap();
    assert_eq!(
        store.write(claiming()).await,
        Err(StoreError::NotPending {
            owner: "order-wallet".into(),
            id: ours.id,
        }),
        "claimed again: refused"
    );
    assert_eq!(
        store.pending(10).await,
        Ok(vec![theirs.clone()]),
        "nothing landed"
    );
    let foreign = [theirs.id];
    let claimed = Write {
        claimed: &foreign,
        ..Write::by("order-wallet")
    };
    assert!(
        matches!(
            store.write(claimed).await,
            Err(StoreError::NotPending { .. })
        ),
        "not its owner's"
    );
    assert_eq!(store.pending(10).await, Ok(vec![theirs]), "left pending");
}

/// Why: as [`a_write_wrong_in_two_ways_is_refused_alike_by_every_store`],
/// for what a store keeping an outbox judges before all of that: another
/// component's row, then the entry the write claims. A refusal answered
/// twice is `NotPending` whatever else its late copy has wrong, which is
/// what says it was answered.
pub async fn a_write_wrong_in_its_claim_and_another_way_is_refused_alike_by_every_store<S>(store: S)
where
    S: Store + Outbox,
{
    store_to_be_wrong_about(&store).await;
    let mut wrong = vec![
        Wrong {
            part: Part::Entry(entry(1, "ledger", 1)),
            refused: StoreError::foreign_row(WRONG_OWNER, "outbox", "ledger"),
        },
        Wrong {
            part: Part::Claim(command(9)),
            refused: StoreError::NotPending {
                owner: WRONG_OWNER.into(),
                id: command(9),
            },
        },
    ];
    wrong.extend(wrongs());
    the_first_wrong_answers(&store, &wrong).await;
    assert_eq!(store.pending(9).await, Ok(vec![]), "nor an entry");
}

/// Why: a claim is for one answer. A write that claims an entry twice finds
/// it gone the second time, as a second write would.
pub async fn an_entry_claimed_twice_by_one_write_refuses_it<S>(store: S)
where
    S: Store + Outbox,
{
    let kept = [entry(1, "wallet", 1)];
    put_outbox(&store, &kept).await;
    let twice = [kept[0].id, kept[0].id];
    let write = Write {
        claimed: &twice,
        ..Write::by("wallet")
    };
    assert_eq!(
        store.write(write).await,
        Err(StoreError::NotPending {
            owner: "wallet".into(),
            id: kept[0].id,
        })
    );
    assert_eq!(store.pending(9).await, Ok(kept.to_vec()), "still pending");
}

/// Write `entries` with one page appended to `stream` at `expected`: the
/// step of a component whose output beyond its stream is `entries`.
async fn put_outbox_on<S: EventStore>(
    store: &S,
    stream: StreamRef<'_>,
    expected: u64,
    entries: &[OutboxEntry],
) {
    let pages = [page(expected, 1)];
    store
        .write(Write {
            outbox: entries,
            ..Write::append(stream.aggregate, stream, expected, &pages)
        })
        .await
        .unwrap();
}

/// The entries of `pending` written by `origin`, in the order answered.
fn of_origin(pending: &[OutboxEntry], origin: &str) -> Vec<OutboxEntry> {
    pending
        .iter()
        .filter(|e| e.origin == origin)
        .cloned()
        .collect()
}

/// Whether `got` holds exactly `want`'s entries, in any order.
fn same_entries(got: &[OutboxEntry], want: &[&OutboxEntry]) -> bool {
    got.len() == want.len() && want.iter().all(|w| got.contains(w))
}

/// Ruled 2026-10-31: delivery is at least once, in order WITHIN a stream,
/// by the stream's own event sequence and then the entries' order in their
/// write, and in NO order across streams: nothing here compares one
/// stream's entries with another's. A limit takes each stream's oldest
/// first: it never answers a later entry of a stream without the earlier.
/// Each stream's writer here is its own origin, so an origin's entries are
/// its stream's.
pub async fn the_outbox_drains_each_stream_in_order_and_clears<S>(store: S)
where
    S: Store + Outbox,
{
    let (a, b) = (main_stream("a", 1), main_stream("b", 1));
    let (e3, e1, e5, e2) = (
        entry(3, "a", 1),
        entry(1, "a", 1),
        entry(5, "b", 1),
        entry(2, "a", 1),
    );
    put_outbox_on(&store, a, 0, &[e3.clone(), e1.clone()]).await;
    put_outbox_on(&store, b, 0, std::slice::from_ref(&e5)).await;
    put_outbox_on(&store, a, 1, std::slice::from_ref(&e2)).await;
    let a_order = [e3.clone(), e1.clone(), e2.clone()];
    let all = store.pending(10).await.unwrap();
    assert!(
        same_entries(&all, &[&e3, &e1, &e5, &e2]),
        "every entry pending, once: {all:?}"
    );
    assert_eq!(
        of_origin(&all, "a"),
        a_order.to_vec(),
        "a stream's by its sequence, then entry order; never by id"
    );
    let two = store.pending(2).await.unwrap();
    assert_eq!(two.len(), 2, "a limit: {two:?}");
    let a_taken = of_origin(&two, "a");
    assert_eq!(
        a_taken,
        a_order[..a_taken.len()].to_vec(),
        "a limit takes a stream's oldest first"
    );
    assert_eq!(store.clear("a", &[e3.id, e1.id]).await, Ok(2));
    let left = store.pending(10).await.unwrap();
    assert!(same_entries(&left, &[&e5, &e2]), "cleared: {left:?}");
    assert_eq!(
        store.clear("a", &[e1.id]).await,
        Ok(0),
        "cleared twice: no error"
    );
    assert_eq!(
        store.clear("a", &[e2.id, e5.id]).await,
        Ok(1),
        "a clear is its owner's: b's entry stays"
    );
    assert_eq!(store.clear("b", &[e5.id]).await, Ok(1));
    assert_eq!(store.pending(10).await, Ok(vec![]));
}

/// At least once: an entry stays pending, verbatim, until cleared.
pub async fn a_pending_entry_is_redelivered_until_cleared<S>(store: S)
where
    S: Store + Outbox,
{
    put_outbox(&store, &[entry(1, "a", 9)]).await;
    assert_eq!(store.pending(10).await, Ok(vec![entry(1, "a", 9)]));
    assert_eq!(
        store.pending(10).await,
        Ok(vec![entry(1, "a", 9)]),
        "read again, uncleared: delivered again, byte for byte"
    );
}

/// An id is the receiver's dedup key: put again while pending, the first
/// message is kept, verbatim.
pub async fn an_entry_put_again_while_pending_keeps_its_first_message<S>(store: S)
where
    S: Store + Outbox,
{
    put_outbox(&store, &[entry(1, "a", 1), entry(1, "a", 2)]).await;
    put_outbox(&store, &[entry(1, "a", 3)]).await;
    assert_eq!(store.pending(10).await, Ok(vec![entry(1, "a", 1)]));
}

/// O2: once cleared, an id is free: put again, it is a new pending entry,
/// with its new message. Dedup across a clear is the receiver's.
pub async fn a_cleared_id_put_again_is_a_new_pending_entry<S>(store: S)
where
    S: Store + Outbox,
{
    put_outbox(&store, &[entry(1, "a", 1)]).await;
    assert_eq!(store.clear("a", &[command(1)]).await, Ok(1));
    put_outbox(&store, &[entry(1, "a", 2)]).await;
    assert_eq!(
        store.pending(10).await,
        Ok(vec![entry(1, "a", 2)]),
        "a new entry, its new message"
    );
}

/// E2: an entry keeps the edition whose processing wrote it.
pub async fn an_outbox_entry_keeps_its_edition<S>(store: S)
where
    S: Store + Outbox,
{
    put_outbox(&store, &[entry(1, "a", 1), entry_in(2, "a", 2, "what-if")]).await;
    assert_eq!(
        store.pending(10).await,
        Ok(vec![entry(1, "a", 1), entry_in(2, "a", 2, "what-if")])
    );
}

/// O6: an outbox write is a commit, so it changes the change token: a
/// relay waits on the token instead of polling `pending`.
pub async fn an_outbox_write_changes_the_change_token<S>(store: S)
where
    S: Store + Outbox + Watch,
{
    let before = steady(&store, "nothing").await;
    put_outbox(&store, &[entry(1, "a", 1)]).await;
    let after = steady(&store, "an outbox write").await;
    assert_ne!(
        after, before,
        "an outbox write, with no event, changes the token"
    );
}

// ------------------------------------------------------- dead letters (opt-in)

/// Dead letter `body` from `component` about `stream` at `at`: a whole
/// `AngzarrDeadLetter` (its payload the stream's one page, its why a
/// reason, a retry count), so a store that keeps less than all of it is
/// caught.
pub fn dead_letter(
    stream: StreamRef<'_>,
    at: DeadLetterAt,
    component: &str,
    body: u8,
) -> DeadLetter {
    use angzarr_proto::v1::angzarr_dead_letter::{Payload, Why};
    use angzarr_proto::v1::Diagnostic;
    let reason = Diagnostic::with_text_args(
        "ANGZARR_REASON_UNHANDLED_HANDLER_ERROR",
        [("body".to_string(), body.to_string())],
    );
    DeadLetter {
        stream: stream.to_cover(),
        at,
        letter: AngzarrDeadLetter {
            payload: Some(Payload::RejectedEvents(EventBook {
                cover: Some(stream.to_cover()),
                pages: vec![page(0, body)],
                ..EventBook::default()
            })),
            why: Some(Why::Reason(reason)),
            retry_count: u32::from(body),
            source_component: component.to_string(),
            source_component_kind: ComponentKind::Policy.into(),
            occurred_at: Some(Timestamp {
                seconds: i64::from(body),
                nanos: 0,
            }),
        },
    }
}

/// Write `letters` alone: a step that gave up and keeps its position. One
/// write per run of letters of one component, its owner.
pub async fn put_dead_letters<S: EventStore>(store: &S, letters: &[DeadLetter]) {
    let component = |l: &DeadLetter| l.letter.source_component.clone();
    for run in letters.chunk_by(|a, b| component(a) == component(b)) {
        store
            .write(Write {
                dead_letters: run,
                ..Write::by(&run[0].letter.source_component)
            })
            .await
            .unwrap();
    }
}

/// A write holds one component's rows only (position-tracker ruling 1): a
/// dead letter of another component is refused, and nothing of the write
/// lands.
pub async fn a_write_holding_another_components_letter_is_refused<S>(store: S)
where
    S: Store + DeadLetterStore,
{
    let source = main_stream("order", 1);
    let k = key("order-wallet", source);
    let marks = [mark(k, 0, 1)];
    let letters = [dead_letter(
        source,
        DeadLetterAt::Sequence(0),
        "order-ledger",
        1,
    )];
    assert_eq!(
        store
            .write(Write {
                marks: &marks,
                dead_letters: &letters,
                ..Write::by(k.handler)
            })
            .await,
        Err(StoreError::foreign_row(
            "order-wallet",
            "dead-letter",
            "order-ledger"
        ))
    );
    assert_eq!(store.dead_letters(source).await, Ok(vec![]), "no letter");
    assert_eq!(next_of(&store, k).await, Ok(0), "nor its mark");
}

fn keys(letters: &[DeadLetter]) -> Vec<DeadLetterKey<'_>> {
    letters.iter().map(|l| l.key().unwrap()).collect()
}

/// A letter of `component` about `stream` holding a command `sender` sent
/// (`produced` provenance), which `component`, its destination, could not
/// take: the sender's letter, whatever its `source_component`.
pub fn sent_letter(
    stream: StreamRef<'_>,
    at: DeadLetterAt,
    component: &str,
    sender: &str,
) -> DeadLetter {
    use angzarr_proto::v1::angzarr_dead_letter::Payload;
    use angzarr_proto::v1::{command_page, CommandBook, CommandPage, Produced};
    let mut letter = dead_letter(stream, at, component, 1);
    letter.letter.source_component_kind = ComponentKind::Aggregate.into();
    letter.letter.payload = Some(Payload::RejectedCommand(CommandBook {
        cover: Some(stream.to_cover()),
        page: Some(CommandPage {
            provenance: Some(command_page::Provenance::Produced(Produced {
                component: sender.to_string(),
                ..Produced::default()
            })),
            ..CommandPage::default()
        }),
    }));
    letter
}

/// Why: a handler's readiness counts its unreplayed letters from what the
/// store keeps, never from a counter beside it (decision 14.159): every
/// letter kept, on every stream and edition, counts once, a receiver's
/// against its `source_component` and a sent command's against its sender,
/// never against the aggregate that could not take it.
pub async fn letter_counts_tally_every_kept_letter_by_receiver_and_sender<S>(store: S)
where
    S: Store + DeadLetterStore,
{
    assert_eq!(
        store.letter_counts().await,
        Ok(LetterCounts::default()),
        "none kept"
    );
    let (a, b) = (main_stream("order", 1), main_stream("order", 2));
    let e = edition_stream("order", 1, "what-if");
    put_dead_letters(
        &store,
        &[
            dead_letter(a, DeadLetterAt::Sequence(1), "summary", 1),
            dead_letter(a, DeadLetterAt::Sequence(2), "summary", 2),
            dead_letter(b, DeadLetterAt::Sequence(0), "summary", 3),
        ],
    )
    .await;
    put_dead_letters(
        &store,
        &[dead_letter(e, DeadLetterAt::Sequence(1), "summary", 4)],
    )
    .await;
    put_dead_letters(
        &store,
        &[dead_letter(a, DeadLetterAt::Sequence(1), "auditor", 5)],
    )
    .await;
    let sent = sent_letter(b, DeadLetterAt::Command(command(1)), "order", "to-order");
    put_dead_letters(&store, &[sent]).await;
    let counts = store.letter_counts().await.unwrap();
    let receiver = |n| LetterCount {
        unreplayed_letters: n,
        undelivered_outputs: 0,
    };
    assert_eq!(
        counts.of("summary"),
        receiver(4),
        "every stream and edition"
    );
    assert_eq!(counts.of("auditor"), receiver(1), "each component its own");
    let sender = LetterCount {
        unreplayed_letters: 0,
        undelivered_outputs: 1,
    };
    assert_eq!(counts.of("to-order"), sender, "the sender's");
    assert_eq!(
        counts.of("order"),
        LetterCount::default(),
        "never the destination's"
    );
}

/// `summary`'s letters as receiver, as `store` counts them.
async fn summary_letters<S: DeadLetterStore>(store: &S) -> u64 {
    let counts = store.letter_counts().await.unwrap();
    counts.of("summary").unreplayed_letters
}

/// Why: a letter stops counting once it is gone (deleted or drained), so
/// a handler whose letters are all removed reports no DEGRADED: a count
/// that kept a removed letter would leave it degraded for good, and one
/// that counted a letter raised again under its key twice would never
/// clear.
pub async fn a_letter_removed_drained_or_raised_again_counts_as_kept<S>(store: S)
where
    S: Store + DeadLetterStore,
{
    let (a, b) = (main_stream("order", 1), main_stream("order", 2));
    let kept = [
        dead_letter(a, DeadLetterAt::Sequence(1), "summary", 1),
        dead_letter(a, DeadLetterAt::Sequence(2), "summary", 2),
        dead_letter(b, DeadLetterAt::Sequence(0), "summary", 3),
    ];
    put_dead_letters(&store, &kept).await;
    put_dead_letters(
        &store,
        &[dead_letter(a, DeadLetterAt::Sequence(1), "summary", 9)],
    )
    .await;
    assert_eq!(
        summary_letters(&store).await,
        3,
        "a letter raised again under its key is not counted again"
    );
    let removed = store.remove_dead_letters(&[kept[0].key().unwrap()]).await;
    assert_eq!(removed, Ok(1));
    assert_eq!(
        summary_letters(&store).await,
        2,
        "a removed letter no longer counts"
    );
    store.drain_dead_letters(b).await.unwrap();
    assert_eq!(
        summary_letters(&store).await,
        1,
        "a drained letter no longer counts"
    );
    store
        .remove_dead_letters(&[kept[1].key().unwrap()])
        .await
        .unwrap();
    assert_eq!(
        store.letter_counts().await,
        Ok(LetterCounts::default()),
        "all gone"
    );
}

/// A letter about no stream, as an outbox entry that does not decode and
/// has no trigger on record is kept (decision 14.160): at the no-origin
/// place ([`NO_ORIGIN`]), at the entry's id, under its producer.
pub fn no_origin_letter(entry: Uuid, producer: &str) -> DeadLetter {
    use angzarr_proto::v1::angzarr_dead_letter::Payload;
    use angzarr_proto::v1::UndecodablePayload;
    let mut letter = dead_letter(NO_ORIGIN, DeadLetterAt::Command(entry), producer, 1);
    letter.letter.payload = Some(Payload::Undecodable(UndecodablePayload {
        payload: Some(Any {
            type_url: "/nowhere.Undecodable".to_string(),
            value: vec![0xff].into(),
        }),
        origin: Some(EventRef::default()),
        component: producer.to_string(),
    }));
    letter
}

/// The ids of `kept`, in its order.
fn ids_of(kept: &[KeptLetter]) -> Vec<LetterId> {
    kept.iter().map(|kept| kept.id).collect()
}

/// Every letter `store` keeps, listed store-wide, each answered.
async fn every_kept<S: DeadLetterStore>(store: &S) -> Vec<KeptLetter> {
    store.kept_letters(None, usize::MAX).await.unwrap()
}

/// Why: the DLQ admin addresses a letter by its id and lists the letters of
/// the whole store (`ListDeadLetters`, decision 14.162; ctxloom's ask), not
/// one stream's: every letter kept, on every aggregate, edition and the
/// no-origin place, is listed once, in id order, the ids growing in the
/// order the letters were kept; a page after an id takes the letters after
/// it; and each letter is read back by its id, an id with none answering
/// none.
pub async fn kept_letters_are_listed_store_wide_in_id_order_and_read_by_id<S>(store: S)
where
    S: Store + DeadLetterStore,
{
    let (a, b) = (main_stream("order", 1), main_stream("wallet", 2));
    let e = edition_stream("order", 1, "what-if");
    let letters = [
        dead_letter(b, DeadLetterAt::Sequence(3), "summary", 1),
        dead_letter(a, DeadLetterAt::Sequence(1), "summary", 2),
        dead_letter(e, DeadLetterAt::Sequence(2), "summary", 3),
        no_origin_letter(command(4), "summary"),
    ];
    for letter in &letters {
        put_dead_letters(&store, std::slice::from_ref(letter)).await;
    }
    let kept = every_kept(&store).await;
    let listed: Vec<&DeadLetter> = kept.iter().map(|kept| &kept.letter).collect();
    assert_eq!(
        listed,
        letters.iter().collect::<Vec<_>>(),
        "in the order kept"
    );
    let ids = ids_of(&kept);
    assert!(ids.windows(2).all(|w| w[0] < w[1]), "ids grow: {ids:?}");
    assert!(
        kept.iter().all(|kept| kept.replays.is_empty()),
        "no replay yet"
    );
    let page = store.kept_letters(Some(ids[0]), 2).await.unwrap();
    assert_eq!(ids_of(&page), ids[1..3], "a page after the first");
    let rest = store.kept_letters(Some(ids[2]), 10).await.unwrap();
    assert_eq!(ids_of(&rest), ids[3..], "the last page");
    for kept in &kept {
        assert_eq!(store.kept_letter(kept.id).await, Ok(Some(kept.clone())));
    }
    let unknown = LetterId(ids[3].0 + 1000);
    assert_eq!(store.kept_letter(unknown).await, Ok(None), "no such id");
    assert_eq!(
        store.dead_letters(NO_ORIGIN).await,
        Ok(vec![letters[3].clone()]),
        "the no-origin letter is read at its place"
    );
}

/// Why: a letter's id follows its failure's identity (keep-first, decision
/// 14.162): the same failure raised again is the same letter under the same
/// id, never a second one, and a letter kept anew after its removal is a new
/// one, never given the removed one's id, so an operator's id never comes to
/// name another letter.
pub async fn a_letter_raised_again_keeps_its_id_and_a_removed_ones_is_never_given_again<S>(store: S)
where
    S: Store + DeadLetterStore,
{
    let s = main_stream("order", 1);
    let first = dead_letter(s, DeadLetterAt::Sequence(1), "summary", 1);
    let other = dead_letter(s, DeadLetterAt::Sequence(2), "summary", 2);
    put_dead_letters(&store, &[first.clone(), other.clone()]).await;
    let ids = ids_of(&every_kept(&store).await);
    let raised = dead_letter(s, DeadLetterAt::Sequence(1), "summary", 9);
    put_dead_letters(&store, std::slice::from_ref(&raised)).await;
    assert_eq!(ids_of(&every_kept(&store).await), ids, "the same letters");
    store.remove_dead_letters(&keys(&[first])).await.unwrap();
    put_dead_letters(&store, std::slice::from_ref(&raised)).await;
    let kept = every_kept(&store).await;
    assert_eq!(kept.len(), 2, "kept anew: {kept:?}");
    let anew = (kept.iter()).find(|kept| kept.letter == raised).unwrap();
    assert!(
        anew.id > ids[1],
        "a new id, above every id given: {:?} after {ids:?}",
        anew.id
    );
}

/// Why: the DLQ admin's delete moves the handler's position past the
/// letter's event and removes the letter in one write (decision 14.163), so
/// a crash never leaves the event handed again with its letter gone, nor
/// the letter kept with the position past it. A write removes its owner's
/// letters by id with its marks, all or nothing, and never another
/// component's.
pub async fn a_write_removes_its_owners_letters_by_id_with_its_marks_or_not_at_all<S>(store: S)
where
    S: Store + DeadLetterStore,
{
    let s = main_stream("order", 1);
    append(&store, s, 0, &[page(0, 1), page(1, 2)])
        .await
        .unwrap();
    let k = key("summary", s);
    put_dead_letters(
        &store,
        &[dead_letter(s, DeadLetterAt::Sequence(0), "summary", 1)],
    )
    .await;
    put_dead_letters(
        &store,
        &[dead_letter(s, DeadLetterAt::Sequence(0), "auditor", 2)],
    )
    .await;
    let ids = ids_of(&every_kept(&store).await);
    let stale = [mark(k, 5, 1)];
    let refused = store
        .write(Write {
            marks: &stale,
            removed_letters: &ids,
            ..Write::by("summary")
        })
        .await;
    assert!(refused.is_err(), "a stale mark refuses the write");
    assert_eq!(every_kept(&store).await.len(), 2, "nothing removed");
    let marks = [mark(k, 0, 1)];
    store
        .write(Write {
            marks: &marks,
            removed_letters: &ids,
            ..Write::by("summary")
        })
        .await
        .unwrap();
    assert_eq!(next_of(&store, k).await, Ok(1), "the mark lands");
    let left = every_kept(&store).await;
    assert_eq!(ids_of(&left), ids[1..], "only the owner's letter removed");
    assert_eq!(left[0].letter.letter.source_component, "auditor");
}

/// Why: a replay is recorded beside its letter, which never changes
/// (`dlq-admin.md` §2, keep-first), and a letter whose replay landed no
/// longer counts against its component (decision 14.165): its readiness is
/// judged by the letters still unreplayed. A failed replay changes no
/// count. A replay of an id with no letter records nothing.
pub async fn a_landed_replay_is_recorded_beside_its_letter_and_stops_it_counting<S>(store: S)
where
    S: Store + DeadLetterStore,
{
    use angzarr_proto::v1::angzarr_dead_letter::Why;
    use angzarr_proto::v1::Diagnostic;
    let s = main_stream("order", 1);
    let letter = dead_letter(s, DeadLetterAt::Sequence(1), "summary", 1);
    put_dead_letters(&store, std::slice::from_ref(&letter)).await;
    let id = every_kept(&store).await[0].id;
    let at = |seconds| Timestamp { seconds, nanos: 0 };
    let failed = Replay {
        replayed_at: at(10),
        outcome: ReplayOutcome::Failed,
        outcome_at: Some(at(11)),
        why: Some(Why::Reason(Diagnostic::with_text_args(
            "ANGZARR_REASON_HANDLER_UNAVAILABLE",
            [("component".to_string(), "summary".to_string())],
        ))),
        held_by: None,
        preview: None,
        warnings: Vec::new(),
    };
    assert_eq!(store.record_replay(id, &failed).await, Ok(true));
    assert_eq!(summary_letters(&store).await, 1, "a failed replay counts");
    let applied = Replay {
        replayed_at: at(20),
        outcome: ReplayOutcome::Applied,
        outcome_at: Some(at(21)),
        why: None,
        held_by: None,
        preview: None,
        warnings: Vec::new(),
    };
    assert_eq!(store.record_replay(id, &applied).await, Ok(true));
    assert_eq!(
        store.kept_letter(id).await,
        Ok(Some(KeptLetter {
            id,
            letter: letter.clone(),
            replays: vec![failed, applied.clone()],
            parks: None,
        })),
        "each replay beside the letter, oldest first, the letter unchanged"
    );
    assert_eq!(summary_letters(&store).await, 0, "a landed replay stops it");
    assert_eq!(
        store.record_replay(LetterId(id.0 + 1000), &applied).await,
        Ok(false),
        "no such letter"
    );
}

/// Why (decisions 14.168 and 14.172): a replay asked and a readiness read
/// settling the letter each read it unreplayed, then record their
/// replay. Recorded unless a replay of it landed, one commit, the second
/// writer is told it landed and records nothing, so a letter lands once.
/// A replay that did not land (FAILED) leaves the letter open to the
/// next; a letter not kept is answered as such.
pub async fn an_unlanded_replay_is_recorded_only_while_no_replay_of_its_letter_landed<S>(store: S)
where
    S: Store + DeadLetterStore,
{
    let s = main_stream("order", 1);
    let letter = dead_letter(s, DeadLetterAt::Sequence(1), "summary", 1);
    put_dead_letters(&store, std::slice::from_ref(&letter)).await;
    let id = every_kept(&store).await[0].id;
    let at = |seconds| Timestamp { seconds, nanos: 0 };
    let failed = Replay::decided(at(10), ReplayOutcome::Failed);
    let applied = Replay::decided(at(20), ReplayOutcome::Applied);
    let again = Replay::decided(at(30), ReplayOutcome::Applied);
    let unlanded = |replay| store.record_unlanded_replay(id, replay);
    assert_eq!(
        unlanded(&failed).await,
        Ok(Unlanded::Recorded),
        "none landed"
    );
    assert_eq!(
        unlanded(&applied).await,
        Ok(Unlanded::Recorded),
        "a FAILED one did not land"
    );
    assert_eq!(unlanded(&again).await, Ok(Unlanded::Landed), "one landed");
    assert_eq!(
        kept_of(&store, id).await.replays,
        vec![failed, applied],
        "the second landing recorded nothing"
    );
    assert_eq!(
        store
            .record_unlanded_replay(LetterId(id.0 + 1000), &again)
            .await,
        Ok(Unlanded::NoLetter),
        "no such letter"
    );
}

/// `store`'s letter of `id`, which must be kept.
async fn kept_of<S: DeadLetterStore>(store: &S, id: LetterId) -> KeptLetter {
    store.kept_letter(id).await.unwrap().unwrap()
}

/// A write of `owner`'s keeping `letters` and parking `stream` by each.
async fn park_by<S: EventStore>(
    store: &S,
    owner: &str,
    stream: StreamRef<'_>,
    letters: &[DeadLetter],
) {
    let parks: Vec<Park<'_>> = (0..letters.len())
        .map(|letter| Park { stream, letter })
        .collect();
    store
        .write(Write {
            dead_letters: letters,
            parks: &parks,
            ..Write::by(owner)
        })
        .await
        .unwrap();
}

/// Why: PARK is state the coordinator writes at the failure, the letter and
/// the park mark in one write (decision 14.168, event-receivers.md §5),
/// never inferred from what a letter holds: a write's park adds its letter
/// to its owner's mark on the stream, and a second letter parking the same
/// stream is added beside it. A mark is its owner's alone: another
/// component's on the same stream is empty, and a letter written with no
/// park parks nothing. A letter raised again under a key already kept
/// parks by the letter kept (keep-first).
pub async fn a_park_lands_its_letter_in_its_owners_mark_with_its_write<S>(store: S)
where
    S: Store + DeadLetterStore,
{
    let s = main_stream("order", 1);
    let other = main_stream("order", 2);
    let first = dead_letter(s, DeadLetterAt::Sequence(1), "summary", 1);
    put_dead_letters(
        &store,
        &[dead_letter(other, DeadLetterAt::Sequence(1), "summary", 1)],
    )
    .await;
    park_by(&store, "summary", s, std::slice::from_ref(&first)).await;
    let ids = ids_of(&every_kept(&store).await);
    let (unparked, parked) = (ids[0], ids[1]);
    assert_eq!(store.park_mark("summary", s).await, Ok(vec![parked]));
    assert_eq!(
        store.park_mark("summary", other).await,
        Ok(vec![]),
        "no park"
    );
    assert_eq!(store.park_mark("auditor", s).await, Ok(vec![]), "owner's");
    assert_eq!(kept_of(&store, parked).await.parks, Some(s.to_cover()));
    assert_eq!(kept_of(&store, unparked).await.parks, None);
    let second = dead_letter(s, DeadLetterAt::Sequence(2), "summary", 2);
    park_by(&store, "summary", s, &[first.clone(), second]).await;
    let kept = ids_of(&every_kept(&store).await);
    assert_eq!(kept.len(), 3, "the first kept once: {kept:?}");
    let both = vec![parked, kept[2]];
    assert_eq!(store.park_mark("summary", s).await, Ok(both.clone()));
    assert_eq!(
        store.park_marks("summary").await,
        Ok(vec![ParkMark {
            stream: s.to_cover(),
            letters: both,
        }]),
        "every stream parked, with its mark"
    );
    assert_eq!(store.park_marks("auditor").await, Ok(vec![]));
}

/// An ingester's letter about a record of its feed: at the no-origin place
/// by the record's fact id (`n`), as an ingester's fact that names no
/// stream is kept.
fn feed_letter(owner: &str, n: u8) -> DeadLetter {
    dead_letter(NO_ORIGIN, DeadLetterAt::Command(command(n)), owner, n)
}

/// A write of `owner`'s keeping `letters` and parking `feed` by each, held
/// at `held`, the failing record's position `past`.
async fn feed_park_by<S: EventStore>(
    store: &S,
    owner: &str,
    (feed, held, past): (&str, Option<&[u8]>, Option<&[u8]>),
    letters: &[DeadLetter],
) {
    let parks: Vec<FeedPark<'_>> = (0..letters.len())
        .map(|letter| FeedPark {
            feed,
            held,
            past,
            letter,
        })
        .collect();
    store
        .write(Write {
            dead_letters: letters,
            feed_parks: &parks,
            ..Write::by(owner)
        })
        .await
        .unwrap();
}

/// Why: an ingester's PARK is state the coordinator writes at the failure,
/// the letter and the feed's park mark in one write (decision 14.173), so
/// a restart holds the feed where it was parked and a delete of the
/// letter can move the ingester past its record: the mark holds the
/// letter, where the ingester holds the feed and the position past the
/// record, each the feed's bytes exactly (or none). A mark is its owner's
/// alone and parks no stream; a letter written with no feed park parks no
/// feed; a letter raised again under a key already kept parks by the
/// letter kept (keep-first), once; marks are listed by feed.
pub async fn a_feed_park_lands_its_letter_in_its_owners_feed_mark_with_its_write<S>(store: S)
where
    S: Store + DeadLetterStore,
{
    let owner = "ingester-payments";
    put_dead_letters(&store, &[feed_letter(owner, 1)]).await;
    let first = feed_letter(owner, 2);
    let (held, past): (&[u8], &[u8]) = (&[0, 7], &[0, 8]);
    let at = ("payments-1", Some(held), Some(past));
    feed_park_by(&store, owner, at, std::slice::from_ref(&first)).await;
    let ids = ids_of(&every_kept(&store).await);
    let (unparked, parked) = (ids[0], ids[1]);
    let marked = FeedParkMark {
        feed: "payments-1".to_string(),
        held: Some(held.to_vec()),
        past: Some(past.to_vec()),
        letters: vec![parked],
    };
    assert_eq!(store.feed_park_marks(owner).await, Ok(vec![marked.clone()]));
    assert_eq!(
        store.feed_park_marks("auditor").await,
        Ok(vec![]),
        "owner's"
    );
    assert_eq!(store.park_marks(owner).await, Ok(vec![]), "no stream");
    assert_eq!(kept_of(&store, parked).await.parks, None);
    assert_eq!(kept_of(&store, unparked).await.parks, None);
    feed_park_by(&store, owner, at, std::slice::from_ref(&first)).await;
    let unread = ("payments-0", None, None);
    feed_park_by(&store, owner, unread, &[feed_letter(owner, 3)]).await;
    let kept = ids_of(&every_kept(&store).await);
    assert_eq!(kept.len(), 3, "the first kept once: {kept:?}");
    let never_read = FeedParkMark {
        feed: "payments-0".to_string(),
        held: None,
        past: None,
        letters: vec![kept[2]],
    };
    assert_eq!(
        store.feed_park_marks(owner).await,
        Ok(vec![never_read, marked]),
        "every feed parked, by feed, each letter once"
    );
}

/// Why: a feed's mark empties when its letter is let go of, which is what
/// lets its ingester read the feed again (decision 14.173): a FAILED
/// replay leaves the feed parked; an applied one, a removal by id, a
/// removal by key and a drain each take their letter out, in the same
/// commit, and the mark is gone with its last letter.
pub async fn a_landed_replay_or_a_removal_takes_its_letter_out_of_its_feed_mark<S>(store: S)
where
    S: Store + DeadLetterStore,
{
    let owner = "ingester-payments";
    let letters = [1, 2, 3, 4].map(|n| feed_letter(owner, n));
    let at = ("payments-1", None, Some(&[1_u8][..]));
    feed_park_by(&store, owner, at, &letters).await;
    let ids = ids_of(&every_kept(&store).await);
    let mark = async || match store.feed_park_marks(owner).await.unwrap().as_slice() {
        [] => Vec::new(),
        [mark] => mark.letters.clone(),
        more => panic!("one feed parked, not {more:?}"),
    };
    let at = Timestamp::default();
    let failed = Replay::decided(at, ReplayOutcome::Failed);
    assert_eq!(store.record_replay(ids[0], &failed).await, Ok(true));
    assert_eq!(mark().await, ids, "failed");
    let applied = Replay::decided(at, ReplayOutcome::Applied);
    assert_eq!(store.record_replay(ids[0], &applied).await, Ok(true));
    assert_eq!(mark().await, ids[1..].to_vec(), "applied");
    let removing = [ids[1]];
    let by_id = Write {
        removed_letters: &removing,
        ..Write::by(owner)
    };
    store.write(by_id).await.unwrap();
    assert_eq!(mark().await, ids[2..].to_vec(), "removed by id");
    let by_key = [letters[2].key().unwrap()];
    store.remove_dead_letters(&by_key).await.unwrap();
    assert_eq!(mark().await, ids[3..].to_vec(), "removed by key");
    store.drain_dead_letters(NO_ORIGIN).await.unwrap();
    assert_eq!(store.feed_park_marks(owner).await, Ok(vec![]), "drained");
}

/// A write of `owner`'s parking `key`'s stream by `letters` and saying so
/// in its mark, as a park does: one write.
async fn park_marked<S: EventStore>(
    store: &S,
    key: PositionKey<'_>,
    at: u64,
    letters: &[DeadLetter],
) {
    let parks: Vec<Park<'_>> = (0..letters.len())
        .map(|letter| Park {
            stream: key.stream,
            letter,
        })
        .collect();
    let marks = [Mark {
        waiting: Some(Waiting::Failed("dead-lettered".to_string())),
        ..mark(key, at, at)
    }];
    let write = Write {
        dead_letters: letters,
        parks: &parks,
        ..Write::marks(key.handler, &marks)
    };
    store.write(write).await.unwrap();
}

/// Why: an operator told that a stream waits for a person needs the letters
/// to act on, and a start that carries on with the rest must not touch it.
/// Both come of one answer, so no two reads can disagree: each stream
/// waited on with the letters parking it for that handler, by id, and none
/// where no letter does.
pub async fn a_stream_waited_on_names_the_letters_that_park_it<S>(store: S)
where
    S: Store + DeadLetterStore,
{
    let (parked, stuck) = (main_stream("order", 1), main_stream("order", 2));
    let of = |s| key("summary", s);
    let letter = |n, by| dead_letter(parked, DeadLetterAt::Sequence(n), by, 1);
    put(&store, of(parked), 1).await.unwrap();
    park_marked(
        &store,
        of(parked),
        1,
        &[letter(1, "summary"), letter(2, "summary")],
    )
    .await;
    park_by(&store, "auditor", parked, &[letter(3, "auditor")]).await;
    put_waiting(&store, of(stuck), (0, 0), failed())
        .await
        .unwrap();
    let ids = ids_of(&every_kept(&store).await);
    let dead_lettered = Waiting::Failed("dead-lettered".to_string());
    let stopped = Waiting::Failed(CODE.to_string());
    assert_eq!(
        store.waiting("summary").await,
        Ok(vec![
            (
                parked.to_cover(),
                waits(1, dead_lettered),
                ids[..2].to_vec()
            ),
            (stuck.to_cover(), waits(0, stopped), vec![]),
        ])
    );
}

/// `k`'s stream parked by two letters at position 1, each let go in turn by
/// `leaves`: with one left it is parked as it was, with none unfinished.
async fn released_by_its_last_letter<S>(
    store: &S,
    k: PositionKey<'_>,
    leaves: impl AsyncFn(KeptLetter),
) where
    S: Store + DeadLetterStore,
{
    let letters = [1, 2].map(|n| dead_letter(k.stream, DeadLetterAt::Sequence(n), k.handler, 1));
    put(store, k, 1).await.unwrap();
    park_marked(store, k, 1, &letters).await;
    let parked = Waiting::Failed("dead-lettered".to_string());
    for (left, waiting) in [(1, parked), (0, Waiting::Unfinished)] {
        let parking = store.park_mark(k.handler, k.stream).await.unwrap();
        leaves(kept_of(store, parking[0]).await).await;
        let at = store.position(k).await;
        assert_eq!(at, Ok(waits(1, waiting)), "{left} left: {parking:?}");
    }
}

/// Why: the letter that parked a stream lands or is removed, and the
/// process dies before the stream is handled on: with the letter gone and
/// nothing beside the position, no start would find it again. So the store
/// itself leaves the stream unfinished in the commit that takes the last
/// letter, by every way a letter leaves: a landed replay, a removal by id,
/// a removal by key and a drain. A failed replay and a letter that leaves
/// others behind change nothing. A stream parked with no position of its
/// own to stand beside is left waiting at 0, and one that waited for a
/// target too waits for none.
pub async fn a_crash_after_the_last_letter_leaves_does_not_lose_the_root<S>(store: S)
where
    S: Store + DeadLetterStore,
{
    let owner = "summary";
    let roots = [1, 2, 3, 4, 5].map(|n| main_stream("order", n));
    released_by_its_last_letter(&store, key(owner, roots[0]), async |letter| {
        for outcome in [ReplayOutcome::Failed, ReplayOutcome::Applied] {
            let before = store.position(key(owner, roots[0])).await.unwrap();
            assert_ne!(before.waiting, Some(Waiting::Unfinished), "a failed replay");
            let replay = Replay::decided(Timestamp::default(), outcome);
            assert_eq!(store.record_replay(letter.id, &replay).await, Ok(true));
        }
    })
    .await;
    released_by_its_last_letter(&store, key(owner, roots[1]), async |letter| {
        let removal = Write {
            removed_letters: &[letter.id],
            ..Write::by(owner)
        };
        store.write(removal).await.unwrap();
    })
    .await;
    released_by_its_last_letter(&store, key(owner, roots[2]), async |letter| {
        let by_key = [letter.letter.key().unwrap()];
        store.remove_dead_letters(&by_key).await.unwrap();
    })
    .await;
    let target = Some(awaits_target());
    let targeted = key(owner, roots[4]);
    put_waiting(&store, targeted, (0, 0), target).await.unwrap();
    for root in [roots[3], roots[4]] {
        let letter = dead_letter(root, DeadLetterAt::Sequence(0), owner, 1);
        park_by(&store, owner, root, &[letter]).await;
        store.drain_dead_letters(root).await.unwrap();
        let drained = store.position(key(owner, root)).await;
        assert_eq!(drained, Ok(waits(0, Waiting::Unfinished)), "a drain");
    }
    let waiting = store.waiting(owner).await.unwrap();
    let found: Vec<Cover> = waiting.into_iter().map(|(stream, ..)| stream).collect();
    assert_eq!(found, covers(&roots), "a start finds every one");
}

/// `freed` and `held`, two handlers' streams or one handler's two, each
/// parked by a letter of its own; `freed`'s letter removed: `freed` is left
/// unfinished, and `held` parked as it was.
async fn released_alone<S>(store: &S, freed: PositionKey<'_>, held: PositionKey<'_>)
where
    S: Store + DeadLetterStore,
{
    for k in [freed, held] {
        put(store, k, 1).await.unwrap();
        let letter = dead_letter(k.stream, DeadLetterAt::Sequence(1), k.handler, 1);
        park_marked(store, k, 1, &[letter]).await;
    }
    let letter = store.park_mark(freed.handler, freed.stream).await.unwrap();
    let removal = Write {
        removed_letters: &letter,
        ..Write::by(freed.handler)
    };
    store.write(removal).await.unwrap();
    let left = store.position(freed).await;
    assert_eq!(left, Ok(waits(1, Waiting::Unfinished)), "its last letter");
    let parked = Waiting::Failed("dead-lettered".to_string());
    assert_eq!(
        store.position(held).await,
        Ok(waits(1, parked)),
        "the other"
    );
}

/// Why: two handlers can be parked on one stream, each by its own letter.
/// The one whose letter goes has nothing left to wait for a person on. Were
/// the other's letter counted as its own, it would stay marked as parked
/// with no letter to act on, and never be handled on.
pub async fn a_handler_is_released_whoever_else_is_parked_on_its_stream<S>(store: S)
where
    S: Store + DeadLetterStore,
{
    let s = main_stream("order", 1);
    released_alone(&store, key("summary", s), key("mailer", s)).await;
}

/// Why: a handler can be parked on a root in main and in an edition, or on
/// two aggregates' streams of one root: two streams with a letter each.
/// Were one's letter counted as the other's, the stream let go would never
/// be handled on. Main and an edition each way about: main let go while the
/// edition is parked, and the edition while main is.
pub async fn a_stream_is_released_whatever_parks_its_root_elsewhere<S>(store: S)
where
    S: Store + DeadLetterStore,
{
    for n in [1, 2] {
        let main = main_stream("order", n);
        let forked = edition_stream("order", n, "what-if");
        let (freed, held) = if n == 1 {
            (main, forked)
        } else {
            (forked, main)
        };
        released_alone(&store, key("summary", freed), key("summary", held)).await;
    }
    let (freed, held) = (main_stream("order", 3), main_stream("payment", 3));
    released_alone(&store, key("summary", freed), key("summary", held)).await;
}

/// Why: a handler parked on another store's stream is let go as any other,
/// and what is left beside its position is all that a start finds it by. The
/// stream's edition need not be one this store has, at the park or at the
/// release, with a position there before or none.
pub async fn a_released_park_needs_no_edition_the_store_holds<S>(store: S)
where
    S: Store + DeadLetterStore,
{
    let afar = |n| key("summary", edition_stream("order", n, "afar"));
    released_by_its_last_letter(&store, afar(1), async |letter| {
        let by_key = [letter.letter.key().unwrap()];
        store.remove_dead_letters(&by_key).await.unwrap();
    })
    .await;
    let letter = dead_letter(afar(2).stream, DeadLetterAt::Sequence(0), "summary", 1);
    park_by(&store, "summary", afar(2).stream, &[letter]).await;
    store.drain_dead_letters(afar(2).stream).await.unwrap();
    let unfinished = |n| waits(n, Waiting::Unfinished);
    assert_eq!(
        store.waiting("summary").await,
        Ok(vec![
            (afar(1).stream.to_cover(), unfinished(1), vec![]),
            (afar(2).stream.to_cover(), unfinished(0), vec![]),
        ])
    );
}

/// Why: a write that removes the last letter and moves the handler on to
/// the end owes nothing, and must be able to say so: its mark is the last
/// word on its own stream, whatever the letter's going would have left.
pub async fn a_removing_writes_own_mark_is_the_last_word<S>(store: S)
where
    S: Store + DeadLetterStore,
{
    let k = key("summary", main_stream("order", 1));
    let letter = dead_letter(k.stream, DeadLetterAt::Sequence(0), k.handler, 1);
    park_marked(&store, k, 0, &[letter]).await;
    let removing = ids_of(&every_kept(&store).await);
    let marks = [mark(k, 0, 1)];
    let write = Write {
        removed_letters: &removing,
        ..Write::marks(k.handler, &marks)
    };
    store.write(write).await.unwrap();
    assert_eq!(store.position(k).await, Ok(stands(1)));
    assert_eq!(store.waiting(k.handler).await, Ok(vec![]));
}

/// Why: positions outlive a purge, so a mark that quoted the event, or an
/// error message that did, would keep what the purge was asked to remove.
/// What a store says of a stream waited on is the failure's code alone, as
/// written, whatever the letter written with it holds.
pub async fn a_mark_holds_no_content_of_the_event<S>(store: S)
where
    S: Store + DeadLetterStore,
{
    let k = key("summary", main_stream("order", 1));
    let mut letter = dead_letter(k.stream, DeadLetterAt::Sequence(0), k.handler, 1);
    let reason = angzarr_proto::v1::Diagnostic::with_text_args(
        "shop-card-refused",
        [("card".to_string(), "4929 1111 2222 3333".to_string())],
    );
    letter.letter.why = Some(angzarr_proto::v1::angzarr_dead_letter::Why::Reason(reason));
    park_marked(&store, k, 0, &[letter]).await;
    let code_alone = waits(0, Waiting::Failed("dead-lettered".to_string()));
    assert_eq!(store.position(k).await, Ok(code_alone.clone()));
    let listed = store.waiting(k.handler).await.unwrap();
    assert_eq!(listed[0].1, code_alone);
}

/// Why: an empty mark releases its stream (event-receivers.md §5), and a
/// letter leaves the mark when a replay of it lands (APPLIED or
/// DUPLICATE) or when it is deleted: a FAILED replay leaves the stream
/// parked; an applied one, a removal by id, a removal by key and a drain
/// each take their letter out, in the same commit, and the mark empties
/// when its last letter goes.
pub async fn a_landed_replay_or_a_removal_takes_its_letter_out_of_its_mark<S>(store: S)
where
    S: Store + DeadLetterStore,
{
    let s = main_stream("order", 1);
    let letter = |n| dead_letter(s, DeadLetterAt::Sequence(n), "summary", 1);
    let letters = [letter(1), letter(2), letter(3), letter(4)];
    park_by(&store, "summary", s, &letters).await;
    let ids = ids_of(&every_kept(&store).await);
    let at = Timestamp::default();
    let failed = Replay::decided(at, ReplayOutcome::Failed);
    assert_eq!(store.record_replay(ids[0], &failed).await, Ok(true));
    assert_eq!(
        store.park_mark("summary", s).await,
        Ok(ids.clone()),
        "failed"
    );
    let applied = Replay::decided(at, ReplayOutcome::Applied);
    assert_eq!(store.record_replay(ids[0], &applied).await, Ok(true));
    assert_eq!(store.park_mark("summary", s).await, Ok(ids[1..].to_vec()));
    let removing = [ids[1]];
    let by_id = Write {
        removed_letters: &removing,
        ..Write::by("summary")
    };
    store.write(by_id).await.unwrap();
    assert_eq!(store.park_mark("summary", s).await, Ok(ids[2..].to_vec()));
    let by_key = [letters[2].key().unwrap()];
    store.remove_dead_letters(&by_key).await.unwrap();
    assert_eq!(store.park_mark("summary", s).await, Ok(ids[3..].to_vec()));
    store.drain_dead_letters(s).await.unwrap();
    assert_eq!(store.park_mark("summary", s).await, Ok(vec![]), "drained");
    assert_eq!(store.park_marks("summary").await, Ok(vec![]), "released");
}

/// Why: a resequenced replay HELD by a park is recorded PENDING, with the
/// letter that holds it, and decided when the stream is released
/// (decision 14.168): its decision replaces the pending record, so a
/// letter shows one record per replay, never a pending one beside its
/// outcome. A replay's warnings and preview are kept as given. A replay
/// after a decided one is added after it.
pub async fn a_held_replay_is_decided_in_place_with_its_warnings_and_preview<S>(store: S)
where
    S: Store + DeadLetterStore,
{
    let s = main_stream("order", 1);
    put_dead_letters(
        &store,
        &[
            dead_letter(s, DeadLetterAt::Sequence(1), "summary", 1),
            dead_letter(s, DeadLetterAt::Sequence(2), "summary", 2),
        ],
    )
    .await;
    let ids = ids_of(&every_kept(&store).await);
    let at = Timestamp {
        seconds: 5,
        nanos: 0,
    };
    let held = Replay {
        warnings: vec![ReplayWarning::Resequenced],
        held_by: Some(ids[0]),
        ..Replay::decided(at, ReplayOutcome::Pending)
    };
    assert_eq!(store.record_replay(ids[1], &held).await, Ok(true));
    assert_eq!(kept_of(&store, ids[1]).await.replays, vec![held]);
    let decided = Replay {
        warnings: vec![ReplayWarning::Resequenced],
        preview: Some(Any {
            type_url: "/summary.Preview".to_string(),
            value: vec![1, 2].into(),
        }),
        ..Replay::decided(at, ReplayOutcome::Applied)
    };
    assert_eq!(store.record_replay(ids[1], &decided).await, Ok(true));
    assert_eq!(
        kept_of(&store, ids[1]).await.replays,
        vec![decided.clone()],
        "the decision in the pending record's place, as given"
    );
    let again = Replay::decided(at, ReplayOutcome::Duplicate);
    assert_eq!(store.record_replay(ids[1], &again).await, Ok(true));
    assert_eq!(kept_of(&store, ids[1]).await.replays, vec![decided, again]);
}

/// Q5 (owner, 2026-10-31): a dead letter lands in the same atomic write
/// as the position its step moved past, or not at all.
pub async fn a_dead_letter_lands_with_its_write_or_not_at_all<S>(store: S)
where
    S: Store + DeadLetterStore,
{
    let source = main_stream("order", 1);
    let own = main_stream("order-wallet", 1);
    append(&store, source, 0, &[page(0, 1)]).await.unwrap();
    append(&store, own, 0, &[page(0, 1)]).await.unwrap();
    let k = key("order-wallet", source);
    let positions = [mark(k, 0, 1)];
    let letters = [dead_letter(
        source,
        DeadLetterAt::Sequence(0),
        "order-wallet",
        1,
    )];
    assert_eq!(
        store
            .write(Write {
                marks: &positions,
                dead_letters: &letters,
                ..Write::append(k.handler, own, 0, &[page(0, 2)])
            })
            .await,
        Err(conflict(own, 0, 1)),
        "a conflict"
    );
    assert_eq!(
        store.dead_letters(source).await,
        Ok(vec![]),
        "refused: no letter"
    );
    assert_eq!(next_of(&store, k).await, Ok(0));
    store
        .write(Write {
            marks: &positions,
            dead_letters: &letters,
            ..Write::by(k.handler)
        })
        .await
        .unwrap();
    assert_eq!(
        store.dead_letters(source).await,
        Ok(letters.to_vec()),
        "kept whole, with the position moved past"
    );
    assert_eq!(next_of(&store, k).await, Ok(1));
    assert_eq!(
        store.covers("order-wallet").await,
        Ok(vec![own.to_cover()]),
        "a letter is no event"
    );
}

/// A step that gives up and moves no position writes its letters alone.
pub async fn a_dead_letter_alone_is_a_write<S>(store: S)
where
    S: Store + DeadLetterStore,
{
    let s = main_stream("order", 1);
    let letters = [dead_letter(
        s,
        DeadLetterAt::Command(command(4)),
        "order",
        1,
    )];
    put_dead_letters(&store, &letters).await;
    assert_eq!(store.dead_letters(s).await, Ok(letters.to_vec()));
    assert_eq!(store.head(s).await.unwrap().next_sequence, 0, "no event");
}

/// A store that keeps dead letters offers their reads
/// ([`EventStore::letter_reads`]): a runtime holding the store as a plain
/// [`Store`] reads there the letter at a handler's position, which parks
/// that stream (decision 14.163). Offered, they are the store's own: a
/// letter written with a step is read through them, by key and by
/// aggregate.
pub async fn a_store_keeping_dead_letters_offers_their_reads<S>(store: S)
where
    S: Store + DeadLetterStore,
{
    let s = main_stream("order", 1);
    let letters = [dead_letter(s, DeadLetterAt::Sequence(3), "summary", 1)];
    put_dead_letters(&store, &letters).await;
    let reads = (store.letter_reads()).expect("a store keeping dead letters offers their reads");
    let key = DeadLetterKey {
        stream: s,
        at: DeadLetterAt::Sequence(3),
        component: "summary",
    };
    assert_eq!(reads.letter_at(key).await, Ok(Some(letters[0].clone())));
    let elsewhere = DeadLetterKey {
        at: DeadLetterAt::Sequence(4),
        ..key
    };
    assert_eq!(reads.letter_at(elsewhere).await, Ok(None));
    assert_eq!(
        reads.lettered_streams("order").await,
        Ok(vec![s.to_cover()])
    );
}

/// Ordering is per stream only (the owner's rule): a stream's letters are
/// read in key order (its events' by sequence, then its commands' by id;
/// one place's by component), never another stream's, and an edition
/// stream's are its own, never main's.
pub async fn dead_letters_are_read_per_stream_in_key_order<S>(store: S)
where
    S: Store + DeadLetterStore,
{
    let (a, b, e) = (
        main_stream("order", 1),
        main_stream("order", 2),
        edition_stream("order", 1, "what-if"),
    );
    let a_letters = [
        dead_letter(a, DeadLetterAt::Sequence(7), "zeta", 1),
        dead_letter(a, DeadLetterAt::Command(command(1)), "alpha", 2),
        dead_letter(a, DeadLetterAt::Sequence(2), "beta", 3),
        dead_letter(a, DeadLetterAt::Sequence(7), "alpha", 4),
    ];
    put_dead_letters(&store, &a_letters).await;
    put_dead_letters(
        &store,
        &[dead_letter(b, DeadLetterAt::Sequence(0), "alpha", 5)],
    )
    .await;
    put_dead_letters(
        &store,
        &[dead_letter(e, DeadLetterAt::Sequence(1), "alpha", 6)],
    )
    .await;
    let order = |n: &[usize]| n.iter().map(|i| a_letters[*i].clone()).collect::<Vec<_>>();
    assert_eq!(
        store.dead_letters(a).await,
        Ok(order(&[2, 3, 0, 1])),
        "sequences ascending, a place's by component, then the commands"
    );
    assert_eq!(
        store.dead_letters(b).await,
        Ok(vec![dead_letter(b, DeadLetterAt::Sequence(0), "alpha", 5)])
    );
    assert_eq!(
        store.dead_letters(e).await,
        Ok(vec![dead_letter(e, DeadLetterAt::Sequence(1), "alpha", 6)]),
        "an edition stream's own"
    );
    assert_eq!(
        store.dead_letters(main_stream("order", 3)).await,
        Ok(vec![]),
        "a stream with none"
    );
}

/// A letter is read by its key: stream, place and component, each.
pub async fn a_dead_letter_is_read_by_its_key<S>(store: S)
where
    S: Store + DeadLetterStore,
{
    let (a, b) = (main_stream("order", 1), main_stream("order", 2));
    let letter = dead_letter(a, DeadLetterAt::Sequence(3), "wallet", 1);
    put_dead_letters(&store, std::slice::from_ref(&letter)).await;
    let key = letter.key().unwrap();
    assert_eq!(store.dead_letter(key).await, Ok(Some(letter.clone())));
    for other in [
        DeadLetterKey { stream: b, ..key },
        DeadLetterKey {
            at: DeadLetterAt::Sequence(4),
            ..key
        },
        DeadLetterKey {
            at: DeadLetterAt::Command(command(3)),
            ..key
        },
        DeadLetterKey {
            component: "ledger",
            ..key
        },
    ] {
        assert_eq!(store.dead_letter(other).await, Ok(None), "{other:?}");
    }
}

/// Keep-first (decision 14.162, A4): a letter raised again under a key
/// already kept leaves the kept letter unchanged (its payload, why,
/// retry_count and occurred_at) and adds no entry, so a re-raise with no
/// replay behind it (a trigger held and run again) changes nothing. A
/// removed letter frees its key: the next one under it is kept.
pub async fn a_dead_letter_written_again_leaves_the_one_kept<S>(store: S)
where
    S: Store + DeadLetterStore,
{
    let s = main_stream("order", 1);
    let first = dead_letter(s, DeadLetterAt::Sequence(3), "wallet", 1);
    let again = dead_letter(s, DeadLetterAt::Sequence(3), "wallet", 2);
    put_dead_letters(&store, std::slice::from_ref(&first)).await;
    put_dead_letters(&store, std::slice::from_ref(&again)).await;
    assert_eq!(store.dead_letters(s).await, Ok(vec![first.clone()]));
    let removed = store.remove_dead_letters(&[first.key().unwrap()]).await;
    assert_eq!(removed, Ok(1));
    put_dead_letters(&store, std::slice::from_ref(&again)).await;
    assert_eq!(
        store.dead_letters(s).await,
        Ok(vec![again]),
        "its key freed"
    );
}

/// Removing by key answers how many it removed; a key with none is no
/// error.
pub async fn dead_letters_are_removed_by_key<S>(store: S)
where
    S: Store + DeadLetterStore,
{
    let (a, b) = (main_stream("order", 1), main_stream("order", 2));
    let letters = [
        dead_letter(a, DeadLetterAt::Sequence(0), "wallet", 1),
        dead_letter(a, DeadLetterAt::Sequence(1), "wallet", 2),
        dead_letter(b, DeadLetterAt::Sequence(0), "wallet", 3),
    ];
    put_dead_letters(&store, &letters).await;
    let all = keys(&letters);
    assert_eq!(store.remove_dead_letters(&[all[0], all[2]]).await, Ok(2));
    assert_eq!(store.dead_letters(a).await, Ok(vec![letters[1].clone()]));
    assert_eq!(store.dead_letters(b).await, Ok(vec![]));
    assert_eq!(
        store.remove_dead_letters(&[all[0]]).await,
        Ok(0),
        "removed twice: no error"
    );
}

/// A drain takes a stream's letters, in key order, at once, and leaves
/// every other stream's.
pub async fn a_drain_takes_one_streams_dead_letters<S>(store: S)
where
    S: Store + DeadLetterStore,
{
    let (a, b) = (main_stream("order", 1), main_stream("order", 2));
    let a_letters = [
        dead_letter(a, DeadLetterAt::Sequence(5), "wallet", 1),
        dead_letter(a, DeadLetterAt::Sequence(1), "wallet", 2),
    ];
    let b_letter = dead_letter(b, DeadLetterAt::Sequence(0), "wallet", 3);
    put_dead_letters(&store, &a_letters).await;
    put_dead_letters(&store, std::slice::from_ref(&b_letter)).await;
    assert_eq!(
        store.drain_dead_letters(a).await,
        Ok(vec![a_letters[1].clone(), a_letters[0].clone()])
    );
    assert_eq!(store.dead_letters(a).await, Ok(vec![]), "drained");
    assert_eq!(store.drain_dead_letters(a).await, Ok(vec![]), "once");
    assert_eq!(store.dead_letters(b).await, Ok(vec![b_letter]), "kept");
}

/// The streams of an aggregate holding letters, in StreamRef's order, each
/// once: how an operator finds them, with no order across their letters.
pub async fn dead_lettered_lists_an_aggregates_streams_holding_letters<S>(store: S)
where
    S: Store + DeadLetterStore,
{
    let (a, b, e) = (
        main_stream("order", 1),
        main_stream("order", 2),
        edition_stream("order", 1, "what-if"),
    );
    put_dead_letters(&store, &[dead_letter(b, DeadLetterAt::Sequence(0), "w", 1)]).await;
    put_dead_letters(&store, &[dead_letter(e, DeadLetterAt::Sequence(0), "w", 2)]).await;
    put_dead_letters(
        &store,
        &[
            dead_letter(a, DeadLetterAt::Sequence(0), "w", 3),
            dead_letter(a, DeadLetterAt::Sequence(1), "w", 4),
        ],
    )
    .await;
    put_dead_letters(
        &store,
        &[dead_letter(
            main_stream("ledger", 1),
            DeadLetterAt::Sequence(0),
            "w",
            5,
        )],
    )
    .await;
    assert_eq!(store.dead_lettered("order").await, Ok(covers(&[a, b, e])));
    let drained = store.drain_dead_letters(b).await.unwrap();
    assert_eq!(drained.len(), 1);
    assert_eq!(
        store.dead_lettered("order").await,
        Ok(covers(&[a, e])),
        "a drained stream holds none"
    );
    assert_eq!(store.dead_lettered("nothing").await, Ok(vec![]));
}

/// A letter about a malformed stream refuses its write, and the write
/// lands nothing.
pub async fn a_dead_letter_on_a_malformed_stream_refuses_its_write<S>(store: S)
where
    S: Store + DeadLetterStore,
{
    let s = main_stream("order", 1);
    let k = key("wallet", s);
    let positions = [mark(k, 0, 1)];
    let mut letter = dead_letter(s, DeadLetterAt::Sequence(0), "wallet", 1);
    letter.stream.edition = Some(String::new());
    let refused = store
        .write(Write {
            marks: &positions,
            dead_letters: std::slice::from_ref(&letter),
            ..Write::by(k.handler)
        })
        .await;
    assert_eq!(
        refused,
        Err(StoreError::malformed_stream(letter.stream.clone()))
    );
    assert_eq!(next_of(&store, k).await, Ok(0), "nothing landed");
}

/// Why: as [`a_write_wrong_in_two_ways_is_refused_alike_by_every_store`],
/// for the letters a store keeping them judges: another component's before
/// anything, one about no stream after everything, since a step another
/// copy did whole is refused for its position, whatever its letter says.
pub async fn a_write_wrong_in_its_letter_and_another_way_is_refused_alike_by_every_store<S>(
    store: S,
) where
    S: Store + DeadLetterStore,
{
    store_to_be_wrong_about(&store).await;
    let about = |component| {
        let stream = main_stream("order", 1);
        dead_letter(stream, DeadLetterAt::Sequence(0), component, 1)
    };
    let mut malformed = about(WRONG_OWNER);
    malformed.stream.edition = Some(String::new());
    let mut wrong = vec![Wrong {
        part: Part::Letter(Box::new(about("ledger"))),
        refused: StoreError::foreign_row(WRONG_OWNER, "dead-letter", "ledger"),
    }];
    wrong.extend(wrongs());
    wrong.push(Wrong {
        refused: StoreError::malformed_stream(malformed.stream.clone()),
        part: Part::Letter(Box::new(malformed)),
    });
    the_first_wrong_answers(&store, &wrong).await;
    let kept = store.kept_letters(None, 9).await;
    assert_eq!(kept, Ok(vec![]), "nor a letter");
}

#[cfg(feature = "purge")]
/// A purge of a stream removes the letters about it, and only when it
/// lands: a refused purge keeps them.
pub async fn a_purge_removes_the_dead_letters_about_its_stream<S>(store: S)
where
    S: Store + Purge + DeadLetterStore,
{
    let (s, kept) = (main_stream("order", 1), main_stream("order", 2));
    append(&store, s, 0, &[page(0, 1)]).await.unwrap();
    let letter = dead_letter(s, DeadLetterAt::Sequence(0), "wallet", 1);
    let other = dead_letter(kept, DeadLetterAt::Sequence(0), "wallet", 2);
    put_dead_letters(&store, &[letter.clone(), other.clone()]).await;
    assert_eq!(store.purge(s, 0).await, Err(conflict(s, 0, 1)));
    assert_eq!(
        store.dead_letters(s).await,
        Ok(vec![letter]),
        "a refused purge removes none"
    );
    store.purge(s, 1).await.unwrap();
    assert_eq!(store.dead_letters(s).await, Ok(vec![]), "purged");
    assert_eq!(
        store.dead_letters(kept).await,
        Ok(vec![other]),
        "another's kept"
    );
}

#[cfg(feature = "purge")]
/// Why: a purge takes the letters about its stream and keeps the positions
/// on it, so a handler parked there is let go with nothing said beside its
/// position unless the purge says it: the stream is left unfinished, at the
/// position it stood at. A refused purge changes nothing.
pub async fn a_purge_leaves_a_parked_stream_unfinished<S>(store: S)
where
    S: Store + Purge + DeadLetterStore,
{
    let k = key("summary", main_stream("order", 1));
    append(&store, k.stream, 0, &[page(0, 1)]).await.unwrap();
    put(&store, k, 1).await.unwrap();
    let letter = dead_letter(k.stream, DeadLetterAt::Sequence(1), k.handler, 1);
    park_marked(&store, k, 1, &[letter]).await;
    let parked = waits(1, Waiting::Failed("dead-lettered".to_string()));
    store.purge(k.stream, 0).await.unwrap_err();
    assert_eq!(store.position(k).await, Ok(parked), "a refused purge");
    store.purge(k.stream, 1).await.unwrap();
    assert_eq!(store.position(k).await, Ok(waits(1, Waiting::Unfinished)));
}

/// Every change to the letters kept is a commit: a write of letters
/// alone, a drain, a removal, a replay recorded and a removal by id each
/// change the change token, to a token not seen before.
pub async fn dead_letters_written_drained_and_removed_change_the_change_token<S>(store: S)
where
    S: Store + DeadLetterStore + Watch,
{
    let s = main_stream("order", 1);
    let letter = |n| dead_letter(s, DeadLetterAt::Sequence(n), "wallet", 1);
    let mut seen = vec![steady(&store, "nothing").await];
    put_dead_letters(&store, &[letter(0)]).await;
    seen.push(steady(&store, "a write of letters").await);
    store.drain_dead_letters(s).await.unwrap();
    seen.push(steady(&store, "a drain").await);
    put_dead_letters(&store, &[letter(1)]).await;
    seen.push(steady(&store, "another write").await);
    store
        .remove_dead_letters(&[letter(1).key().unwrap()])
        .await
        .unwrap();
    seen.push(steady(&store, "a removal").await);
    put_dead_letters(&store, &[letter(2)]).await;
    seen.push(steady(&store, "a third write").await);
    let id = every_kept(&store).await[0].id;
    let replay = Replay {
        replayed_at: Timestamp::default(),
        outcome: ReplayOutcome::Applied,
        outcome_at: None,
        why: None,
        held_by: None,
        preview: None,
        warnings: Vec::new(),
    };
    store.record_replay(id, &replay).await.unwrap();
    seen.push(steady(&store, "a replay recorded").await);
    let removing = [id];
    store
        .write(Write {
            removed_letters: &removing,
            ..Write::by("wallet")
        })
        .await
        .unwrap();
    seen.push(steady(&store, "a removal by id").await);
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

/// A backup is a store of its own, its change feed too: a cursor of the
/// store it was taken from is not understood by it, however far each has
/// moved on since, so it is an overflow (the `changes` module's contract).
/// A follower that read the store and is handed a restore of the backup
/// then reads everything once, and never a part: told only what the copy
/// wrote past the store's position, it would miss what the copy wrote
/// before it and keep what the restore rolled back.
pub async fn a_backup_understands_no_cursor_of_the_store_it_was_taken_from<F>(fixture: F)
where
    F: BackupFixture,
    F::Store: Changes,
{
    let store = fixture.store().await;
    let target = fixture.vacant();
    assert_eq!(
        store.backup(&target).await,
        Ok(()),
        "a backup to a vacant target"
    );
    for n in 1..=2 {
        append(&store, main_stream("followed", n), 0, &[page(0, n)])
            .await
            .expect("the store takes writes after its backup");
    }
    let cursor = store.changes_cursor().await.expect("the store's cursor");
    let copy = match fixture.open_backup(&target).await {
        Ok(copy) => copy,
        Err(e) => panic!("the backup does not open: {e}"),
    };
    for n in 3..=5 {
        append(&copy, main_stream("followed", n), 0, &[page(0, n)])
            .await
            .expect("the backup takes writes");
    }
    match copy.changed_since(&cursor, 4096).await {
        Ok(Changed::Overflow { .. }) => {}
        other => panic!("the store's cursor, handed to its backup: {other:?}, not an overflow"),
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
/// section (the owner, 2026-10-31: M7): the backups taken of the store at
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
/// at, and a letter's component its letter's `source_component`.
#[derive(Clone, PartialEq, Debug)]
enum Exported {
    Page(Cover, Box<EventPage>),
    Snapshot(Cover, Snapshot),
    Position(Cover, String, Position),
    ReactorState(Cover, String, Snapshot),
    DeadLetter(Box<DeadLetter>),
    Suspension(Suspension),
    Outbox(OutboxEntry),
}

/// An exported row's stored snapshot, which must decode.
fn decoded_snapshot(stored: &[u8]) -> Snapshot {
    Snapshot::decode(stored).unwrap_or_else(|e| panic!("an exported snapshot does not decode: {e}"))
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
            } => {
                let page = EventPage::decode(stored.as_slice())
                    .unwrap_or_else(|e| panic!("an exported page does not decode: {e}"));
                assert_eq!(
                    page.plain_sequence(),
                    sequence,
                    "a page is exported at the sequence it holds"
                );
                Exported::Page(stream, Box::new(page))
            }
            ExportRow::Snapshot { stream, stored } => {
                Exported::Snapshot(stream, decoded_snapshot(&stored))
            }
            ExportRow::ReactorState {
                stream,
                reactor,
                stored,
            } => Exported::ReactorState(stream, reactor, decoded_snapshot(&stored)),
            ExportRow::Position {
                stream,
                handler,
                position,
            } => Exported::Position(stream, handler, position),
            ExportRow::DeadLetter {
                stream,
                at,
                component,
                stored,
                ..
            } => {
                let letter = AngzarrDeadLetter::decode(stored.as_slice())
                    .unwrap_or_else(|e| panic!("an exported dead letter does not decode: {e}"));
                assert_eq!(
                    component, letter.source_component,
                    "a dead letter is exported under its own component"
                );
                Exported::DeadLetter(Box::new(DeadLetter { stream, at, letter }))
            }
            ExportRow::Suspension(suspension) => Exported::Suspension(suspension),
            ExportRow::Outbox(entry) => Exported::Outbox(entry),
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
/// pages, its snapshot, the position on it, the dead letter about it, and
/// a pending outbox entry, in the port's order.
pub async fn export_yields_every_row_kind_once<S>(store: S)
where
    S: Store + Export + DeadLetterStore + Outbox,
{
    let s = main_stream("account", 1);
    let pages = [page(0, 1), page(1, 2)];
    let positions = [mark(key("h", s), 0, 2)];
    let outbox = [entry(1, "h", 1)];
    let letters = [dead_letter(s, DeadLetterAt::Sequence(1), "h", 4)];
    store
        .write(Write {
            marks: &positions,
            outbox: &outbox,
            dead_letters: &letters,
            ..Write::append("h", s, 0, &pages)
        })
        .await
        .unwrap();
    put_snapshot(&store, s, &snapshot(1, "v1")).await.unwrap();
    let mut want = pages_of(s, &pages);
    want.extend([
        Exported::Snapshot(s.to_cover(), snapshot(1, "v1")),
        Exported::Position(s.to_cover(), "h".to_string(), stands(2)),
        Exported::DeadLetter(Box::new(letters[0].clone())),
        Exported::Outbox(outbox[0].clone()),
    ]);
    assert_eq!(
        export_of(&store, "a store of every kind").await,
        want,
        "pages, then the snapshot, the position and the letter, then the outbox: each once"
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
    let forked = edition_stream("account", 1, "a");
    append(&store, ledger, 0, &[page(0, 1)]).await.unwrap();
    append(&store, account2, 0, &[page(0, 2)]).await.unwrap();
    append(&store, account1, 0, &[page(0, 3)]).await.unwrap();
    append(&store, account1, 1, &[page(1, 4), page(2, 5)])
        .await
        .unwrap();
    let at = fork(&store, forked).await;
    let mut want = pages_of(account1, &[page(0, 3), page(1, 4), page(2, 5)]);
    want.extend(pages_of(account2, &[page(0, 2)]));
    want.extend(pages_of(forked, &[created_page(at)]));
    want.extend(pages_of(ledger, &[page(0, 1)]));
    assert_eq!(export_of(&store, "four streams").await, want);
}

/// P3: an edition stream's export is its own rows alone, its fork on:
/// none of main's pages below its fork.
pub async fn export_of_an_edition_stream_holds_only_its_own_rows<S>(store: S)
where
    S: Store + Export,
{
    let main = main_stream("account", 1);
    let forked = edition_stream("account", 1, "x");
    let mains = [page(0, 1), page(1, 2), page(2, 3)];
    append(&store, main, 0, &mains).await.unwrap();
    let own = [created_page(1), page(2, 4)];
    append(&store, forked, 1, &own).await.unwrap();
    let mut want = pages_of(main, &mains);
    want.extend(pages_of(forked, &own));
    assert_eq!(
        export_of(&store, "a stream forked below main's head").await,
        want,
        "main's pages under main, the fork's own under the fork"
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
        Exported::Position(account.to_cover(), "ghost".to_string(), stands(1)),
        Exported::Position(order.to_cover(), "alpha".to_string(), stands(2)),
        Exported::Position(order.to_cover(), "ghost".to_string(), stands(5)),
    ]);
    assert_eq!(export_of(&store, "positions").await, want);
}

/// Why: a store carried to another build must not lose which streams its
/// handlers wait on, or a start there never carries on with them. Each
/// position is exported with what it says of the wait, the target it waits
/// for included, and one at 0 that waits: it is the only row that says its
/// handler ever met the stream.
pub async fn export_gives_what_a_handler_waits_on_with_its_position<S>(store: S)
where
    S: Store + Export,
{
    let (first, second) = (main_stream("order", 1), main_stream("order", 2));
    put(&store, key("h", second), 3).await.unwrap();
    let owed = Some(Waiting::Unfinished);
    put_waiting(&store, key("h", second), (3, 3), owed)
        .await
        .unwrap();
    let target = Some(awaits_target());
    put_waiting(&store, key("h", first), (0, 0), target)
        .await
        .unwrap();
    let position = |s: StreamRef<'_>, at| Exported::Position(s.to_cover(), "h".to_string(), at);
    assert_eq!(
        export_of(&store, "positions waited on").await,
        vec![
            position(first, waits(0, awaits_target())),
            position(second, waits(3, Waiting::Unfinished)),
        ]
    );
}

/// Why: a store carried to another build by its export must not lose what
/// its reactors keep: a reactor whose position is carried without its state
/// goes on from nothing. Two moments of a store that differ in a reactor's
/// state alone export differently.
pub async fn export_carries_a_reactors_state<S>(store: S)
where
    S: Store + Export,
{
    let k = key("order-mailer", main_stream("order", 1));
    put_state(&store, k, 1, &snapshot(0, "one")).await.unwrap();
    let before = export_of(&store, "a reactor's state").await;
    put_state(&store, k, 1, &snapshot(0, "two")).await.unwrap();
    assert_eq!(next_of(&store, k).await, Ok(1), "only the state changed");
    assert_ne!(
        export_of(&store, "a reactor's other state").await,
        before,
        "the reactor's state is in no exported row"
    );
}

/// Why: a carried state must land under its own reactor and stream. Each is
/// a row of its own, after its stream's positions and before its letters,
/// by reactor, a stream holding a state alone included, and none is given
/// as the stream's snapshot.
pub async fn export_gives_each_reactors_state_after_its_streams_positions<S>(store: S)
where
    S: Store + Export + DeadLetterStore,
{
    let (s, bare) = (main_stream("order", 1), main_stream("order", 2));
    append_with(&store, s, 0, &[page(0, 1)], &snapshot(0, "own"))
        .await
        .unwrap();
    let letters = [dead_letter(s, DeadLetterAt::Sequence(0), "a", 4)];
    put_dead_letters(&store, &letters).await;
    for reactor in ["b", "a"] {
        let state = snapshot(0, reactor);
        put_state(&store, key(reactor, s), 1, &state).await.unwrap();
    }
    let alone = snapshot(0, "alone");
    let write = Write {
        reactor_state: Some(StateWrite {
            stream: bare,
            expected: 0,
            state: &alone,
        }),
        ..Write::by("a")
    };
    store.write(write).await.unwrap();
    let state = |s: StreamRef<'_>, reactor: &str, state| {
        Exported::ReactorState(s.to_cover(), reactor.to_string(), state)
    };
    let mut want = pages_of(s, &[page(0, 1)]);
    want.extend([
        Exported::Snapshot(s.to_cover(), snapshot(0, "own")),
        Exported::Position(s.to_cover(), "a".to_string(), stands(1)),
        Exported::Position(s.to_cover(), "b".to_string(), stands(1)),
        state(s, "a", snapshot(0, "a")),
        state(s, "b", snapshot(0, "b")),
        Exported::DeadLetter(Box::new(letters[0].clone())),
        state(bare, "a", alone),
    ]);
    assert_eq!(export_of(&store, "reactors' states").await, want);
}

/// P5: a dead letter about a stream holding no event, in an aggregate holding
/// none, is exported; a stream's letters in key order.
pub async fn export_includes_dead_letters_about_a_stream_with_no_events<S>(store: S)
where
    S: Store + Export + DeadLetterStore,
{
    let refused = main_stream("refused", 1);
    let by_command = dead_letter(refused, DeadLetterAt::Command(command(7)), "c", 1);
    let second = dead_letter(refused, DeadLetterAt::Sequence(2), "b", 2);
    let first = dead_letter(refused, DeadLetterAt::Sequence(1), "z", 3);
    put_dead_letters(&store, &[by_command.clone(), second.clone(), first.clone()]).await;
    assert_eq!(
        export_of(&store, "letters alone").await,
        vec![
            Exported::DeadLetter(Box::new(first)),
            Exported::DeadLetter(Box::new(second)),
            Exported::DeadLetter(Box::new(by_command)),
        ]
    );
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

/// Why: an import never lands over what a store holds, and a handler that
/// waits on a stream at its first event is something held.
pub async fn an_import_into_a_store_holding_only_a_wait_at_0_is_refused<S>(store: S)
where
    S: Store + Import,
{
    let k = key("h", main_stream("account", 1));
    put_waiting(&store, k, (0, 0), failed()).await.unwrap();
    refused_over(&store, "a handler that waits").await;
}

/// I1d: a pending outbox entry alone makes a store not empty.
pub async fn an_import_into_a_store_holding_only_an_outbox_entry_is_refused<S>(store: S)
where
    S: Store + Import,
{
    put_outbox(&store, &[entry(1, "p", 1)]).await;
    refused_over(&store, "an outbox entry").await;
}

/// I1e: a dead letter alone makes a store not empty.
pub async fn an_import_into_a_store_holding_only_a_dead_letter_is_refused<S>(store: S)
where
    S: Store + Import,
{
    let s = main_stream("refused", 1);
    put_dead_letters(&store, &[dead_letter(s, DeadLetterAt::Sequence(0), "c", 1)]).await;
    refused_over(&store, "a dead letter").await;
}

/// Decision 14.165: a suspension is operational state an import must not
/// lose. A store that keeps none (its [`EventStore::runtime_store`] none)
/// refuses an import holding one, and lands nothing of it. A store that
/// keeps it runs `runtime_store_contract!`'s `import` arm instead.
pub async fn an_import_holding_a_suspension_into_a_store_keeping_none_is_refused<S>(store: S)
where
    S: Store + Import,
{
    assert!(
        store.runtime_store().is_none(),
        "this section is a store's that keeps no runtime state"
    );
    let s = main_stream("order", 1);
    let mut rows = page_rows(s, &[page(0, 1)]);
    rows.push(ImportRow::Suspension(
        Suspension::of_stream(s).for_component("summary"),
    ));
    assert_eq!(
        store.import(&rows).await,
        Err(StoreError::ImportUnkeptRow {
            kind: "suspension".to_string()
        }),
        "a suspension it cannot keep is refused"
    );
    assert_eq!(pages_read(&store, s).await, [], "nothing of it landed");
}

/// I1f: an import is one file into an empty store: a second snapshot of
/// a stream, position of a handler on it, or letter of one key is a bad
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
        position: stands(next),
    };
    let letter = |body| {
        let letter = dead_letter(s, DeadLetterAt::Sequence(1), "c", body);
        ImportRow::DeadLetter(Box::new(kept(letter, u64::from(body))))
    };
    for (twice, kind, place) in [
        ([snapshot(0), snapshot(1)], "snapshot", ""),
        ([position(1), position(2)], "position", "h"),
        ([letter(1), letter(2)], "dead-letter", "1:c"),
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
/// correlation, instant, rules), never restamped, and is found by its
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

/// I4: a purged stream lands as purges leave it: main's from its
/// tombstone, an ended edition stream's fork, end and tombstone with the
/// hole between; a later write continues after the tombstone.
pub async fn an_import_takes_a_purged_stream_as_purges_leave_it<S>(store: S)
where
    S: Store + Import,
{
    let main = main_stream("account", 1);
    let forked = edition_stream("account", 1, "x");
    let mains = [crate::tombstone::page(5), page(6, 1)];
    let own = [created_page(3), ended_page(8), crate::tombstone::page(9)];
    let mut rows = page_rows(main, &mains);
    rows.extend(page_rows(forked, &own));
    imported(&store, &rows, "purged streams").await;
    assert_eq!(pages_read(&store, main).await, mains);
    assert_eq!(store.head(main).await.unwrap().next_sequence, 7);
    assert_eq!(
        pages_read(&store, forked).await,
        own,
        "main's below the fork are gone"
    );
    assert_eq!(store.head(forked).await.unwrap().next_sequence, 10);
    assert_eq!(
        append(&store, main, 7, &[page(7, 2)]).await,
        Ok(8),
        "a write continues after the tombstone"
    );
}

/// I5: the purge's allowance is a hole below the latest tombstone, never
/// one above it.
pub async fn an_import_refuses_a_hole_above_the_latest_tombstone<S>(store: S)
where
    S: Store + Import,
{
    let s = main_stream("account", 1);
    let rows = page_rows(s, &[crate::tombstone::page(5), page(7, 1)]);
    assert_eq!(
        store.import(&rows).await,
        Err(StoreError::discontinuous(s, 6, 7))
    );
    assert_eq!(pages_read(&store, s).await, []);
}

/// I6: the store orders editions parent first: a stream forked from an
/// edition, given before its parent's rows, lands and reads through its
/// ancestors.
pub async fn an_import_lands_a_child_edition_before_its_parent_in_row_order<S>(store: S)
where
    S: Store + Import,
{
    let main = main_stream("account", 1);
    let (a, b) = (
        edition_stream("account", 1, "a"),
        edition_stream("account", 1, "b"),
    );
    let mut rows = page_rows(b, &[created_from(2, "a"), page(3, 3)]);
    rows.extend(page_rows(a, &[created_page(1), page(2, 2)]));
    rows.extend(page_rows(main, &[page(0, 0), page(1, 1)]));
    imported(&store, &rows, "a child edition first").await;
    assert_eq!(
        pages_read(&store, b).await,
        [
            page(0, 0),
            created_page(1),
            created_from(2, "a"),
            page(3, 3)
        ],
        "main's below a's fork, a's below b's, then b's own"
    );
}

/// I7: the edition rules hold on an import as on a write: an edition
/// stream with no fork, or an event after its end, is refused.
pub async fn an_import_refuses_an_unforked_edition_stream_or_an_event_after_its_end<S>(store: S)
where
    S: Store + Import,
{
    let main = main_stream("account", 1);
    let forked = edition_stream("account", 1, "x");
    let mut unforked = page_rows(main, &[page(0, 1)]);
    unforked.extend(page_rows(forked, &[page(1, 2)]));
    assert_eq!(
        store.import(&unforked).await,
        Err(StoreError::edition_not_forked(forked))
    );
    let mut after_end = page_rows(main, &[page(0, 1)]);
    after_end.extend(page_rows(
        forked,
        &[created_page(1), ended_page(2), page(3, 2)],
    ));
    assert_eq!(
        store.import(&after_end).await,
        Err(StoreError::edition_ended(forked))
    );
    assert_eq!(pages_read(&store, main).await, [], "nothing landed");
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
        position: stands(2),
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

/// Why: a handler moved by a file must be found waiting where it waited: an
/// imported position reads back and is listed with what it says of the
/// wait, one at 0 included and counted, and a position at 0 that waits on
/// nothing is none.
pub async fn an_imported_position_waits_as_it_did<S>(store: S)
where
    S: Store + Import,
{
    let roots = [1, 2, 3, 4].map(|n| main_stream("order", n));
    let positions = [
        waits(2, Waiting::Failed(CODE.to_string())),
        waits(1, awaits_target()),
        waits(0, Waiting::Unfinished),
        stands(0),
    ];
    let rows: Vec<ImportRow> = (roots.iter().zip(&positions))
        .map(|(s, position)| ImportRow::Position {
            stream: s.to_cover(),
            handler: "h".to_string(),
            position: position.clone(),
        })
        .collect();
    let landed = imported(&store, &rows, "positions waited on").await;
    assert_eq!(landed.positions, 3, "the last is no position");
    for (s, position) in roots.iter().zip(&positions) {
        assert_eq!(store.position(key("h", *s)).await, Ok(position.clone()));
    }
    let waiting = store.waiting("h").await.unwrap();
    assert_eq!(waiting.len(), 3, "all found by a start: {waiting:?}");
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

/// `state` as an import lands it: `reactor`'s on `stream`.
fn reactor_state(stream: StreamRef<'_>, reactor: &str, state: Snapshot) -> ImportRow {
    ImportRow::ReactorState {
        stream: stream.to_cover(),
        reactor: reactor.to_string(),
        state,
    }
}

/// Why: a reactor carried without its state goes on from nothing. An
/// imported state reads back as its reactor's on its stream, counted, and
/// as no other's nor the stream's snapshot. It is at version 1, as one
/// written once: at 0 a writer that read none would replace it.
pub async fn an_imported_reactor_state_reads_back<S>(store: S)
where
    S: Store + Import,
{
    let s = main_stream("order", 1);
    let state = snapshot(0, "v1");
    let mut rows = page_rows(s, &[page(0, 1)]);
    rows.push(reactor_state(s, "order-mailer", state.clone()));
    let landed = imported(&store, &rows, "a reactor's state").await;
    assert_eq!(landed.reactor_states, 1, "counted");
    let (mailer, biller) = (key("order-mailer", s), key("order-biller", s));
    let (version, state) = (1, Some(state));
    assert_eq!(
        store.read_reactor_state(mailer).await,
        Ok(ReactorState { version, state })
    );
    assert_eq!(state_of(&store, biller).await, Ok(None));
    assert_eq!(store.read_snapshot(s).await, Ok(None), "no snapshot");
}

/// Why: an import never lands over what a store holds; a reactor's state
/// alone is something held.
pub async fn an_import_into_a_store_holding_only_a_reactors_state_is_refused<S>(store: S)
where
    S: Store + Import,
{
    let state = snapshot(0, "v1");
    let write = Write {
        reactor_state: Some(StateWrite {
            stream: main_stream("order", 1),
            expected: 0,
            state: &state,
        }),
        ..Write::by("order-mailer")
    };
    store.write(write).await.unwrap();
    refused_over(&store, "a reactor's state").await;
}

/// Why: an import is one file into an empty store, so a second state of
/// one reactor on one stream is a bad file: landing either hides it.
pub async fn an_import_refuses_a_reactors_second_state<S>(store: S)
where
    S: Store + Import,
{
    let s = main_stream("order", 1);
    let state = |rules| reactor_state(s, "order-mailer", snapshot(0, rules));
    assert_eq!(
        store.import(&[state("one"), state("two")]).await,
        Err(StoreError::import_duplicate_row(
            s,
            "reactor-state",
            "order-mailer"
        ))
    );
    let k = key("order-mailer", s);
    assert_eq!(state_of(&store, k).await, Ok(None), "none landed");
}

/// Why: a store moved by its file keeps its reactors as they were: what an
/// export gives of a store holding imported states is what was imported.
pub async fn a_reactors_state_crosses_an_export_and_an_import<S>(store: S)
where
    S: Store + Import + Export,
{
    let s = main_stream("order", 1);
    let own = [page(0, 1)];
    let mut rows = page_rows(s, &own);
    let states = ["order-biller", "order-mailer"].map(|r| (r, snapshot(0, r)));
    for (reactor, state) in states.clone() {
        rows.push(reactor_state(s, reactor, state));
    }
    imported(&store, &rows, "two reactors' states").await;
    let mut want = pages_of(s, &own);
    want.extend(
        states.map(|(reactor, state)| {
            Exported::ReactorState(s.to_cover(), reactor.to_string(), state)
        }),
    );
    assert_eq!(export_of(&store, "the imported store").await, want);
}

/// I10: an imported dead letter reads back by its key and with its stream.
pub async fn an_imported_dead_letter_reads_back_by_key<S>(store: S)
where
    S: Store + Import + DeadLetterStore,
{
    let s = main_stream("refused", 1);
    let letter = dead_letter(s, DeadLetterAt::Command(command(7)), "c", 1);
    imported(
        &store,
        &[ImportRow::DeadLetter(Box::new(kept(letter.clone(), 1)))],
        "a letter alone",
    )
    .await;
    assert_eq!(
        store.dead_letter(letter.key().unwrap()).await.unwrap(),
        Some(letter.clone())
    );
    assert_eq!(store.dead_letters(s).await.unwrap(), [letter]);
}

/// `letter` as an import lands it: under id `id`, with no replay.
pub fn kept(letter: DeadLetter, id: u64) -> KeptLetter {
    KeptLetter {
        id: LetterId(id),
        letter,
        replays: Vec::new(),
        parks: None,
    }
}

/// Why: a store moved keeps its letters' ids, by which an operator holds
/// them, and their replays, the record of what was tried (decision 14.165:
/// replay records are operational state an export carries): an imported
/// letter is read back and exported under its own id with its replays, and
/// a letter kept after the import is given an id above every imported
/// one, never one of theirs. Each letter keeps the stream it parks (the
/// park mark) and each replay its warnings, preview and hold.
pub async fn an_import_keeps_each_letters_id_and_replays_and_new_ids_are_above_them<S>(store: S)
where
    S: Store + Import + Export + DeadLetterStore,
{
    let s = main_stream("order", 1);
    let replay = Replay {
        replayed_at: Timestamp {
            seconds: 7,
            nanos: 0,
        },
        outcome: ReplayOutcome::Duplicate,
        outcome_at: None,
        why: None,
        held_by: None,
        preview: None,
        warnings: Vec::new(),
    };
    let replay = Replay {
        warnings: vec![ReplayWarning::Resequenced],
        preview: Some(Any {
            type_url: "/summary.Preview".to_string(),
            value: vec![3].into(),
        }),
        held_by: Some(LetterId(9)),
        ..replay
    };
    let mut first = kept(dead_letter(s, DeadLetterAt::Sequence(1), "summary", 1), 5);
    first.replays.push(replay);
    first.parks = Some(s.to_cover());
    let second = kept(no_origin_letter(command(2), "summary"), 9);
    let rows = [
        ImportRow::DeadLetter(Box::new(first.clone())),
        ImportRow::DeadLetter(Box::new(second.clone())),
    ];
    imported(&store, &rows, "two letters").await;
    assert_eq!(
        store.kept_letter(LetterId(5)).await,
        Ok(Some(first.clone()))
    );
    assert_eq!(
        store.kept_letter(LetterId(9)).await,
        Ok(Some(second.clone()))
    );
    assert_eq!(store.park_mark("summary", s).await, Ok(vec![first.id]));
    type Exported = (LetterId, Vec<Replay>, Option<Cover>);
    let exported: Vec<Exported> = (store.export().await.unwrap().into_iter())
        .filter_map(|row| match row {
            ExportRow::DeadLetter {
                id, replays, parks, ..
            } => Some((id, replays, parks)),
            _ => None,
        })
        .collect();
    assert!(
        exported.contains(&(first.id, first.replays.clone(), first.parks.clone()))
            && exported.contains(&(second.id, Vec::new(), None)),
        "exported under their ids with their replays: {exported:?}"
    );
    put_dead_letters(
        &store,
        &[dead_letter(s, DeadLetterAt::Sequence(2), "summary", 3)],
    )
    .await;
    let ids = ids_of(&every_kept(&store).await);
    assert!(
        ids.len() == 3 && ids[2] > LetterId(9),
        "a new letter above every imported id: {ids:?}"
    );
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

/// Why: a store's own export must be one it takes back. What a handler
/// keeps of another store's edition (a position, one left unfinished with
/// nothing handled, as a release leaves it, and a reactor's state) crosses
/// in a file that holds no event of that edition.
pub async fn records_of_an_edition_not_held_cross_an_export_and_an_import<S>(store: S)
where
    S: Store + Import + Export,
{
    let (at, released) = (
        edition_stream("order", 1, "afar"),
        edition_stream("order", 2, "afar"),
    );
    let position = |s: StreamRef<'_>, position| ImportRow::Position {
        stream: s.to_cover(),
        handler: "h".to_string(),
        position,
    };
    let rows = [
        position(at, stands(3)),
        reactor_state(at, "h", snapshot(2, "v1")),
        position(released, waits(0, Waiting::Unfinished)),
    ];
    imported(&store, &rows, "records of no edition held").await;
    let h = "h".to_string();
    assert_eq!(
        export_of(&store, "the imported store").await,
        vec![
            Exported::Position(at.to_cover(), h.clone(), stands(3)),
            Exported::ReactorState(at.to_cover(), h.clone(), snapshot(2, "v1")),
            Exported::Position(released.to_cover(), h, waits(0, Waiting::Unfinished)),
        ]
    );
}

/// I12: the round trip: an export of an imported store is the rows
/// imported, each kind, in the export's order.
pub async fn export_of_an_import_is_its_rows<S>(store: S)
where
    S: Store + Import + Export + DeadLetterStore,
{
    let main = main_stream("account", 1);
    let forked = edition_stream("account", 1, "x");
    let mains = [page(0, 1), page(1, 2)];
    let own = [created_page(1), page(2, 3)];
    let letter = dead_letter(main, DeadLetterAt::Sequence(1), "p", 4);
    let mut rows = page_rows(main, &mains);
    rows.push(ImportRow::Snapshot {
        stream: main.to_cover(),
        snapshot: snapshot(1, "v1"),
    });
    rows.push(ImportRow::Position {
        stream: main.to_cover(),
        handler: "p".to_string(),
        position: waits(2, Waiting::Failed(CODE.to_string())),
    });
    rows.push(ImportRow::DeadLetter(Box::new(kept(letter.clone(), 1))));
    rows.extend(page_rows(forked, &own));
    imported(&store, &rows, "every kind").await;
    let mut want = pages_of(main, &mains);
    want.extend([
        Exported::Snapshot(main.to_cover(), snapshot(1, "v1")),
        Exported::Position(
            main.to_cover(),
            "p".to_string(),
            waits(2, Waiting::Failed(CODE.to_string())),
        ),
        Exported::DeadLetter(Box::new(letter)),
    ]);
    want.extend(pages_of(forked, &own));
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
    "a_change_token_changes_when_another_handle_commits",
    "a_commit_through_another_handle_wakes_a_wait",
    "a_read_unit_sees_the_store_as_it_began",
    "a_read_unit_heads_and_snapshots_as_it_began",
    "a_read_unit_refuses_an_unknown_edition_and_reads_an_unforked_stream_as_main",
    #[cfg(feature = "purge")]
    "a_read_unit_keeps_a_stream_purged_after_it_began",
    #[cfg(feature = "purge")]
    "a_read_unit_keeps_the_head_and_snapshot_of_a_stream_purged_after_it_began",
    "export_is_one_moment_while_a_writer_writes",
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
            an_empty_append_checks_and_creates_nothing,
            a_probe_lands_and_leaves_the_store_as_it_was,
            read_is_bounded_by_from_and_to,
            a_read_of_no_such_stream_is_empty_at_zero,
            a_read_past_the_end_is_empty_but_knows_the_end,
            head_is_the_next_sequence_and_the_last_recorded_at,
            a_stream_is_aggregate_edition_and_root,
            covers_orders_main_first_then_by_edition_and_root,
            an_unforked_edition_stream_reads_as_main,
            an_edition_stream_takes_only_a_fork_as_its_first_own_event,
            a_forked_stream_reads_main_below_its_fork_then_its_own,
            a_fork_below_mains_head_lands_at_its_stated_sequence,
            a_fork_above_mains_head_is_a_conflict,
            a_stream_forked_from_an_edition_reads_through_its_ancestors,
            a_fork_from_an_edition_needs_the_parent_to_hold_the_stream,
            a_position_needs_no_edition_the_store_holds,
            find_command_finds_a_commands_events_on_its_stream,
            find_command_finds_a_retried_facts_events_by_its_id,
            find_command_finds_a_refusal_fact_on_the_trigger_stream_by_the_refused_id,
            a_store_keeps_the_newest_snapshot_per_stream,
            a_writes_snapshot_lands_with_its_events,
            a_refused_write_leaves_the_earlier_snapshot,
            a_reactors_state_and_its_source_streams_snapshot_never_meet,
            two_reactors_on_one_stream_keep_their_own_state,
            a_reactors_state_is_per_stream_and_edition,
            a_reactors_state_lands_with_no_mark,
            a_reactors_state_needs_no_edition_the_store_holds,
            a_forgotten_position_takes_its_reactors_state_with_it,
            a_reactor_alone_writes_its_state_time_after_time,
            two_writers_of_one_state_land_the_first_alone,
            two_first_states_of_a_reactor_land_the_first_alone,
            a_state_read_before_a_reset_is_not_put_back_after_it,
            a_state_in_the_write_that_resets_replaces_the_one_before,
            a_position_is_zero_until_put_then_the_last_put,
            positions_are_per_handler_and_per_stream,
            a_mark_lands_only_over_the_position_it_expects,
            a_second_mark_on_a_stream_is_judged_over_the_first,
            a_write_wrong_in_two_ways_is_refused_alike_by_every_store,
            a_writes_marks_are_its_owners_positions,
            a_mark_says_its_root_waits_beside_its_position,
            a_slow_copy_cannot_mark_a_root_that_moved,
            a_mark_outlives_a_first_book_that_did_not_reach_the_end,
            the_streams_a_handler_waits_on_are_listed_in_stream_order,
            a_failure_at_the_first_event_keeps_the_reactors_state,
            a_write_lands_its_events_and_positions_together,
            a_refused_write_lands_nothing,
            a_position_only_write_is_a_step_with_no_stream,
            two_writes_in_flight_at_one_expected_length_land_one,
        );
    };
    (shared_handles, $(#[$t:meta])+, $f:expr) => {
        $crate::store_contract!(@each [$(#[$t])+], $f;
            two_writers_racing_on_one_stream_land_one,
            two_instances_racing_on_one_position_land_one,
        );
    };
    (shared_handles_read, $(#[$t:meta])+, $f:expr) => {
        $crate::store_contract!(@each [$(#[$t])+], $f;
            a_read_unit_sees_the_store_as_it_began,
            a_read_unit_heads_and_snapshots_as_it_began,
            a_read_unit_refuses_an_unknown_edition_and_reads_an_unforked_stream_as_main,
        );
    };
    (shared_handles_read_purge, $(#[$t:meta])+, $f:expr) => {
        $crate::store_contract!(@each [$(#[$t])+], $f;
            a_read_unit_keeps_a_stream_purged_after_it_began,
            a_read_unit_keeps_the_head_and_snapshot_of_a_stream_purged_after_it_began,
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
    (purge_not_enabled, $(#[$t:meta])+, $f:expr) => {
        $crate::store_contract!(@each [$(#[$t])+], $f;
            a_purge_is_not_enabled_and_removes_nothing,
        );
    };
    (purge, $(#[$t:meta])+, $f:expr) => {
        $crate::store_contract!(@each [$(#[$t])+], $f;
            a_purge_deletes_a_streams_events_snapshot_and_command_ids,
            a_purge_keeps_the_streams_positions,
            a_purge_deletes_a_snapshot_with_no_events,
            a_purge_removes_every_reactors_state_of_its_stream,
            a_state_read_before_a_purge_is_not_put_back_after_it,
            a_purged_stream_continues_after_its_tombstone,
            a_second_purge_keeps_the_first_tombstone,
            an_edition_purge_continues_and_repeats_like_a_mains,
            a_purge_of_an_unforked_edition_stream_removes_nothing,
            a_purge_at_the_streams_head_removes_it,
            a_purge_at_a_stale_head_is_a_conflict_and_removes_nothing,
            a_purge_of_an_absent_stream_is_at_zero,
            a_purge_never_takes_the_positions_on_its_stream,
            a_purge_of_a_forked_stream_is_guarded_by_its_head_as_read,
        );
    };
    (editions, $(#[$t:meta])+, $f:expr) => {
        $crate::store_contract!(@each [$(#[$t])+], $f;
            list_editions_derives_each_edition_from_its_fork_events,
            ending_an_edition_appends_an_edition_ended_to_each_forked_stream,
            ending_an_edition_again_ends_only_what_has_not_ended,
            ending_needs_an_edition_that_exists,
            ending_an_edition_keeps_its_reactors_positions_and_states,
            an_ended_stream_takes_no_more_events,
            a_what_if_edition_runs_beside_main_and_leaves_main_untouched,
        );
    };
    (editions_purge, $(#[$t:meta])+, $f:expr) => {
        $crate::store_contract!(@each [$(#[$t])+], $f;
            an_ended_stream_is_purged_and_stays_ended,
        );
    };
    (read_one_handle, $(#[$t:meta])+, $f:expr) => {
        $crate::store_contract!(@each [$(#[$t])+], $f;
            a_read_unit_sees_the_store_as_it_began_through_one_handle,
            a_read_unit_heads_and_snapshots_as_it_began_through_one_handle,
            a_read_unit_refuses_an_unknown_edition_and_reads_an_unforked_stream_as_main_through_one_handle,
        );
    };
    (read_one_handle_purge, $(#[$t:meta])+, $f:expr) => {
        $crate::store_contract!(@each [$(#[$t])+], $f;
            a_read_unit_keeps_a_stream_purged_after_it_began_through_one_handle,
            a_read_unit_keeps_the_head_and_snapshot_of_a_stream_purged_after_it_began_through_one_handle,
        );
    };
    (read_forks, $(#[$t:meta])+, $f:expr) => {
        $crate::store_contract!(@each [$(#[$t])+], $f;
            a_read_unit_reads_a_forked_stream_through_to_main,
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
            a_slow_follower_costs_one_entry_for_each_stream_behind,
            a_refused_write_is_handed_to_nobody,
            a_position_saved_is_handed_to_nobody,
        );
    };
    (follow_editions, $(#[$t:meta])+, $f:expr) => {
        $crate::store_contract!(@each [$(#[$t])+], $f;
            every_stream_an_ended_edition_wrote_is_handed_over,
        );
    };
    (follow_purge, $(#[$t:meta])+, $f:expr) => {
        $crate::store_contract!(@each [$(#[$t])+], $f;
            a_purge_and_an_edition_ended_are_handed_over,
        );
    };
    (follow_letters, $(#[$t:meta])+, $f:expr) => {
        $crate::store_contract!(@each [$(#[$t])+], $f;
            a_stream_no_longer_parked_is_handed_over,
            a_released_stream_is_left_unfinished_and_handed_over,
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
    (correlation, $(#[$t:meta])+, $f:expr) => {
        $crate::store_contract!(@each [$(#[$t])+], $f;
            read_by_correlation_gives_one_book_per_stream,
            read_by_correlation_walks_an_editions_ancestors,
        );
    };
    (list_streams, $(#[$t:meta])+, $f:expr) => {
        $crate::store_contract!(@each [$(#[$t])+], $f;
            list_streams_is_every_aggregates_covers_in_order,
            list_streams_for_an_aggregate_is_that_aggregates_covers,
            list_streams_answers_each_streams_head,
        );
    };
    (processed, $(#[$t:meta])+, $f:expr) => {
        $crate::store_contract!(@each [$(#[$t])+], $f;
            processed_is_a_handlers_record_in_stream_order,
        );
    };
    (processed_purge, $(#[$t:meta])+, $f:expr) => {
        $crate::store_contract!(@each [$(#[$t])+], $f;
            a_handlers_record_outlives_a_purge_until_forgotten,
        );
    };
    (outbox, $(#[$t:meta])+, $f:expr) => {
        $crate::store_contract!(@each [$(#[$t])+], $f;
            an_outbox_entry_lands_with_its_write_or_not_at_all,
            a_reactors_state_lands_with_its_position_and_outbox_or_not_at_all,
            a_refusals_answer_lands_its_state_with_its_entry_claimed,
            a_stale_state_refuses_everything_in_its_write,
            a_write_clears_outbox_entries_with_its_own,
            the_outbox_drains_each_stream_in_order_and_clears,
            a_pending_entry_is_redelivered_until_cleared,
            an_entry_put_again_while_pending_keeps_its_first_message,
            a_cleared_id_put_again_is_a_new_pending_entry,
            an_outbox_entry_keeps_its_edition,
            a_write_holding_another_components_entry_is_refused,
            a_write_clears_only_its_owners_entries,
            a_claimed_entry_is_cleared_and_the_write_lands_only_while_it_is_pending,
            an_entry_claimed_twice_by_one_write_refuses_it,
            a_write_wrong_in_its_claim_and_another_way_is_refused_alike_by_every_store,
            a_store_keeping_an_outbox_offers_it,
        );
    };
    (outbox_watch, $(#[$t:meta])+, $f:expr) => {
        $crate::store_contract!(@each [$(#[$t])+], $f;
            an_outbox_write_changes_the_change_token,
        );
    };
    (dead_letters, $(#[$t:meta])+, $f:expr) => {
        $crate::store_contract!(@each [$(#[$t])+], $f;
            a_dead_letter_lands_with_its_write_or_not_at_all,
            a_dead_letter_alone_is_a_write,
            dead_letters_are_read_per_stream_in_key_order,
            a_dead_letter_is_read_by_its_key,
            a_dead_letter_written_again_leaves_the_one_kept,
            dead_letters_are_removed_by_key,
            a_drain_takes_one_streams_dead_letters,
            dead_lettered_lists_an_aggregates_streams_holding_letters,
            a_dead_letter_on_a_malformed_stream_refuses_its_write,
            a_write_wrong_in_its_letter_and_another_way_is_refused_alike_by_every_store,
            a_write_holding_another_components_letter_is_refused,
            letter_counts_tally_every_kept_letter_by_receiver_and_sender,
            a_letter_removed_drained_or_raised_again_counts_as_kept,
            a_store_keeping_dead_letters_offers_their_reads,
            kept_letters_are_listed_store_wide_in_id_order_and_read_by_id,
            a_letter_raised_again_keeps_its_id_and_a_removed_ones_is_never_given_again,
            a_write_removes_its_owners_letters_by_id_with_its_marks_or_not_at_all,
            a_landed_replay_is_recorded_beside_its_letter_and_stops_it_counting,
            a_park_lands_its_letter_in_its_owners_mark_with_its_write,
            a_landed_replay_or_a_removal_takes_its_letter_out_of_its_mark,
            a_stream_waited_on_names_the_letters_that_park_it,
            a_crash_after_the_last_letter_leaves_does_not_lose_the_root,
            a_handler_is_released_whoever_else_is_parked_on_its_stream,
            a_stream_is_released_whatever_parks_its_root_elsewhere,
            a_released_park_needs_no_edition_the_store_holds,
            a_removing_writes_own_mark_is_the_last_word,
            a_mark_holds_no_content_of_the_event,
            a_feed_park_lands_its_letter_in_its_owners_feed_mark_with_its_write,
            a_landed_replay_or_a_removal_takes_its_letter_out_of_its_feed_mark,
            a_held_replay_is_decided_in_place_with_its_warnings_and_preview,
            an_unlanded_replay_is_recorded_only_while_no_replay_of_its_letter_landed,
        );
    };
    (dead_letters_watch, $(#[$t:meta])+, $f:expr) => {
        $crate::store_contract!(@each [$(#[$t])+], $f;
            dead_letters_written_drained_and_removed_change_the_change_token,
        );
    };
    (dead_letters_purge, $(#[$t:meta])+, $f:expr) => {
        $crate::store_contract!(@each [$(#[$t])+], $f;
            a_purge_removes_the_dead_letters_about_its_stream,
            a_purge_leaves_a_parked_stream_unfinished,
        );
    };
    (export, $(#[$t:meta])+, $f:expr) => {
        $crate::store_contract!(@each [$(#[$t])+], $f;
            export_orders_a_streams_pages_by_sequence_and_streams_as_list_streams,
            export_of_an_edition_stream_holds_only_its_own_rows,
            export_includes_positions_of_a_handler_no_one_names,
            export_carries_a_reactors_state,
            export_gives_what_a_handler_waits_on_with_its_position,
        );
    };
    (shared_handles_export, $(#[$t:meta])+, $f:expr) => {
        $crate::store_contract!(@each [$(#[$t])+], $f;
            export_is_one_moment_while_a_writer_writes,
        );
    };
    (export_dead_letters, $(#[$t:meta])+, $f:expr) => {
        $crate::store_contract!(@each [$(#[$t])+], $f;
            export_includes_dead_letters_about_a_stream_with_no_events,
            export_gives_each_reactors_state_after_its_streams_positions,
        );
    };
    (export_every_kind, $(#[$t:meta])+, $f:expr) => {
        $crate::store_contract!(@each [$(#[$t])+], $f;
            export_yields_every_row_kind_once,
        );
    };
    (import, $(#[$t:meta])+, $f:expr) => {
        $crate::store_contract!(@each [$(#[$t])+], $f;
            an_import_into_a_store_holding_a_row_is_refused_and_lands_nothing,
            an_import_into_a_store_holding_only_a_snapshot_is_refused,
            an_import_into_a_store_holding_only_a_position_is_refused,
            an_import_into_a_store_holding_only_a_wait_at_0_is_refused,
            an_import_into_a_store_holding_only_an_outbox_entry_is_refused,
            an_import_into_a_store_holding_only_a_dead_letter_is_refused,
            an_import_into_a_store_holding_only_a_reactors_state_is_refused,
            an_import_refuses_a_reactors_second_state,
            an_import_refuses_a_second_row_of_one_key,
            an_import_refuses_a_snapshot_past_its_streams_head,
            an_import_lands_whole_or_not_at_all,
            an_import_keeps_each_pages_sequence_and_meta,
            an_import_takes_a_purged_stream_as_purges_leave_it,
            an_import_refuses_a_hole_above_the_latest_tombstone,
            an_import_lands_a_child_edition_before_its_parent_in_row_order,
            an_import_refuses_an_unforked_edition_stream_or_an_event_after_its_end,
            an_imported_position_reads_back_and_a_handler_resumes_from_it,
            an_imported_position_waits_as_it_did,
            an_imported_snapshot_reads_back,
            an_imported_reactor_state_reads_back,
        );
    };
    (import_dead_letters, $(#[$t:meta])+, $f:expr) => {
        $crate::store_contract!(@each [$(#[$t])+], $f;
            an_imported_dead_letter_reads_back_by_key,
        );
    };
    (import_keeps_no_runtime_state, $(#[$t:meta])+, $f:expr) => {
        $crate::store_contract!(@each [$(#[$t])+], $f;
            an_import_holding_a_suspension_into_a_store_keeping_none_is_refused,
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
            a_reactors_state_crosses_an_export_and_an_import,
            records_of_an_edition_not_held_cross_an_export_and_an_import,
            an_import_keeps_each_letters_id_and_replays_and_new_ids_are_above_them,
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
    (backup_changes, $(#[$t:meta])+, $f:expr) => {
        $crate::store_contract!(@each [$(#[$t])+], $f;
            a_backup_understands_no_cursor_of_the_store_it_was_taken_from,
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

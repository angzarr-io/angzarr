//! A projector's position: every event reader records how far it is on
//! each stream and is handed every event at least once, a projector
//! handed an event at a time through the same reads and the same
//! conditional mark as a policy. A projector with no
//! position starts each stream at 0; one behind a commit is handed what it
//! missed first; a restart resumes each stream from its mark. A SIMPLE
//! call's named projector is handed the call's events the same way, its
//! mark moved past them.

use crate::angzarr_router::send::BoxFuture;
use crate::angzarr_router::Deadline;
use crate::Settings;
use std::sync::{Arc, Mutex};

use angzarr_ports::faulty::{Fault, FaultyStore};
use angzarr_ports::Uuid;
use angzarr_proto::v1::{Cover, Snapshot};

use crate::angzarr_router::cpb;
use crate::angzarr_router::error::{CodedError, RetryableStatus};
use crate::toys::prelude::*;
use crate::toys::{at, cover, letters, no_retries, nth, one_letter, registry, Account};
use crate::v1::{CommandBook, EventPage};
use crate::{Failure, Kernel, PositionKey, Registry, Slice, StoreError, StreamRef, Written};

/// The projector's name: its position's handler.
const SEEN: &str = "projector-account-seen";

/// A projector keeping the sequences of each book it is handed, one list
/// per book, failing the books that hold `fails_on`: a bug, or a
/// retryable one, every time or the first time alone.
#[derive(Clone, Default)]
struct Sequences {
    fails_on: Option<u64>,
    retryable: bool,
    /// Failures still to come: none means every time.
    failures_left: Arc<Mutex<Option<u32>>>,
    books: Arc<Mutex<Vec<Vec<u64>>>>,
}

impl Sequences {
    /// A projector failing every book that holds the event at `sequence`.
    fn failing_on(sequence: u64) -> Sequences {
        Sequences {
            fails_on: Some(sequence),
            ..Sequences::default()
        }
    }

    /// This projector, failing the first such book alone.
    fn once(self) -> Sequences {
        *self.failures_left.lock().unwrap() = Some(1);
        self
    }

    /// This projector, its failure a retryable bug.
    fn retryable(self) -> Sequences {
        Sequences {
            retryable: true,
            ..self
        }
    }

    /// Whether the book of `sequences` fails, counting it.
    fn fails(&self, sequences: &[u64]) -> bool {
        if !self
            .fails_on
            .is_some_and(|fails| sequences.contains(&fails))
        {
            return false;
        }
        let mut left = self.failures_left.lock().unwrap();
        match *left {
            Some(0) => false,
            Some(n) => {
                *left = Some(n - 1);
                true
            }
            None => true,
        }
    }

    /// The books handed, each as its events' sequences, in order.
    fn books(&self) -> Vec<Vec<u64>> {
        self.books.lock().unwrap().clone()
    }
}

impl crate::angzarr_router::cpb::ProjectorService for Sequences {
    fn project<'a>(
        &'a self,
        request: &'a cpb::EventCall,
        _deadline: Deadline,
    ) -> BoxFuture<'a, Result<cpb::ProjectResponse, CodedError>> {
        Box::pin(async move {
            let pages = [request.event.clone()];
            let sequences: Vec<u64> = pages.iter().map(EventPage::plain_sequence).collect();
            self.books.lock().unwrap().push(sequences.clone());
            match (self.fails(&sequences), self.retryable) {
                (false, _) => Ok(cpb::ProjectResponse::default()),
                (true, false) => Err(CodedError::bug("toy-view-down", [])),
                (true, true) => Err(CodedError::retryable_bug(
                    RetryableStatus::Unavailable,
                    "toy-view-down",
                    [],
                )),
            }
        })
    }
}

impl crate::toys::Named for Sequences {
    fn name(&self) -> &str {
        SEEN
    }
}

/// The toys' registry with `projector` registered over the account.
fn projecting(projector: &Sequences) -> Registry {
    let mut registry = registry();
    registry
        .handler_projector(&["account"], projector.clone())
        .unwrap();
    registry
}

/// `book` handled through `registry` over `store` at `seconds`, with no
/// retries (a projector's own failures are
/// `projector_failures.test.rs`'s). What the call answered, and the
/// failures the bus reported.
fn handled(
    store: &impl crate::toys::Fed,
    registry: &Arc<Registry>,
    book: CommandBook,
    seconds: i64,
) -> (
    Result<crate::Answer, Failure<std::convert::Infallible>>,
    Vec<angzarr_bus::Failed>,
) {
    let reports = crate::toys::Reports::new();
    let kernel = Kernel::new(Settings::new(registry.clone()).on_retryable(no_retries()));
    let answered = crate::testing::Attended::new(kernel)
        .told(reports.told())
        .handle::<Account, _>(store, book, at(seconds))
        .ready();
    (answered, reports.failed())
}

/// [`handled`], which must answer: the failures the bus reported.
#[track_caller]
fn stands(
    store: &impl crate::toys::Fed,
    registry: &Arc<Registry>,
    book: CommandBook,
    seconds: i64,
) -> Vec<angzarr_bus::Failed> {
    let (answered, reported) = handled(store, registry, book, seconds);
    assert!(answered.is_ok(), "the commit stands: {answered:?}");
    reported
}

/// [`handled`], which must answer and report no failure.
#[track_caller]
fn sound(store: &impl crate::toys::Fed, registry: &Arc<Registry>, book: CommandBook, seconds: i64) {
    let (answered, reported) = handled(store, registry, book, seconds);
    assert!(answered.is_ok(), "{answered:?}");
    assert!(reported.is_empty(), "{reported:?}");
}

/// Why: a projector registered after its source has history has no
/// position, so it starts each stream at 0: the stream's next event hands it the whole
/// history first, then the event, and marks it past, or a projection
/// added to a running system would never see what came before it.
#[test]
fn a_projector_registered_after_history_is_handed_it_with_the_next_event() {
    let store = MemoryStore::new();
    let without = Arc::new(registry());
    sound(&store, &without, nth(1), 1);
    sound(&store, &without, nth(2), 2);

    let seen = Sequences::default();
    let ours = Arc::new(projecting(&seen));

    sound(&store, &ours, nth(3), 3);
    assert_eq!(
        seen.books(),
        [vec![0], vec![1], vec![2]],
        "the history, from 0, an event at a time"
    );
    assert_eq!(position(&store, SEEN, &cover("account", 1)), 3);
}

/// Why: a restart is a new process holding nothing in memory: it must
/// resume each projector from its recorded mark, handing nothing below it
/// again.
#[test]
fn a_restart_resumes_each_projector_from_its_mark() {
    let store = MemoryStore::new();
    let first = Sequences::default();
    let before = Arc::new(projecting(&first));
    sound(&store, &before, nth(1), 1);
    sound(&store, &before, nth(2), 2);

    assert_eq!(first.books(), [vec![0], vec![1]], "each once");

    let restarted = Sequences::default();
    let after = Arc::new(projecting(&restarted));

    sound(&store, &after, nth(3), 3);
    assert_eq!(restarted.books(), [vec![2]], "from its mark");
    assert_eq!(position(&store, SEEN, &cover("account", 1)), 3);
}

/// Why: another writer (another process sharing the store, or a kernel
/// without the projector) commits to a stream the projector reads; the
/// projector must be handed that commit, before the next commit's own
/// events and in stream order, or its read model has a hole it never
/// learns of.
#[test]
fn a_projector_behind_a_gap_is_caught_up_before_the_commit() {
    let store = MemoryStore::new();
    let seen = Sequences::default();
    let ours = Arc::new(projecting(&seen));
    sound(&store, &ours, nth(1), 1);
    sound(&store, &Arc::new(registry()), nth(2), 2);
    sound(&store, &ours, nth(3), 3);
    assert_eq!(seen.books(), [vec![0], vec![1], vec![2]]);
    assert_eq!(position(&store, SEEN, &cover("account", 1)), 3);
}

/// What a [`Faulted`] store does at the projector's next position read.
enum AtSeen {
    /// The read fails: the store could not say.
    Fails,
    /// It fails, and every one after it.
    FailsOn,
    /// The next stream read after it fails: the events between its
    /// position and a commit cannot be read.
    GapFails,
    /// Just before it, another instance moves the position to this.
    MovedTo(u64),
    /// Just after it, this is done to the store: what goes wrong next.
    Then(Meanwhile),
}

/// What a test does to the store underneath a [`Faulted`] one.
type Meanwhile = Box<dyn FnOnce(&FaultyStore<MemoryStore>) + Send>;

/// A store over a [`FaultyStore`] of a [`MemoryStore`] that fails the
/// projector's ([`SEEN`]'s) next position read, or the stream read after
/// it, as a test says: a store failing between a commit and its
/// projection.
#[derive(Clone, Default)]
struct Faulted {
    inner: FaultyStore<MemoryStore>,
    at_seen: Arc<Mutex<Option<AtSeen>>>,
}

impl Faulted {
    /// The memory store underneath, for a test's reads.
    fn memory(&self) -> &MemoryStore {
        self.inner.inner()
    }

    /// What the projector's next position read meets.
    fn at_seen(&self, fault: AtSeen) {
        *self.at_seen.lock().unwrap() = Some(fault);
    }
}

/// A store failure, injected.
fn injected() -> StoreError {
    StoreError::transient(angzarr_ports::Cause::new(
        angzarr_ports::faulty::INJECTED,
        [],
    ))
}

impl EventStore for Faulted {
    async fn write(&self, write: Write<'_>) -> Result<Written, StoreError> {
        self.inner.write(write).await
    }

    async fn read(
        &self,
        stream: StreamRef<'_>,
        from: u64,
        to: Option<u64>,
    ) -> Result<Slice, StoreError> {
        self.inner.read(stream, from, to).await
    }

    async fn find_command(
        &self,
        stream: StreamRef<'_>,
        command_id: Uuid,
    ) -> Result<Vec<EventPage>, StoreError> {
        self.inner.find_command(stream, command_id).await
    }

    async fn probe(&self) -> Result<(), StoreError> {
        self.inner.probe().await
    }

    async fn covers(&self, aggregate: &str) -> Result<Vec<Cover>, StoreError> {
        self.inner.covers(aggregate).await
    }

    async fn open_streams(
        &self,
        hearer: &str,
        after: Option<StreamRef<'_>>,
        limit: usize,
    ) -> Result<Vec<(Cover, u64)>, StoreError> {
        self.inner.open_streams(hearer, after, limit).await
    }

    async fn waiting(
        &self,
        stream: StreamRef<'_>,
        hearer: &str,
        from: u64,
        limit: usize,
    ) -> Result<Vec<u64>, StoreError> {
        self.inner.waiting(stream, hearer, from, limit).await
    }

    async fn backlog(&self, hearers: &[&str]) -> Result<Vec<angzarr_ports::Backlog>, StoreError> {
        self.inner.backlog(hearers).await
    }
}

impl angzarr_ports::Delete for Faulted {
    async fn delete(
        &self,
        stream: StreamRef<'_>,
        expected: u64,
        meta: &crate::v1::EventMeta,
        hearers: &[angzarr_ports::Hearer<'_>],
    ) -> Result<u64, StoreError> {
        self.inner.delete(stream, expected, meta, hearers).await
    }
}

impl angzarr_ports::DeadLetterStore for Faulted {
    async fn letters(
        &self,
        handler: Option<&str>,
        stream: Option<StreamRef<'_>>,
        after: Option<crate::LetterId>,
        limit: usize,
    ) -> Result<Vec<crate::Letter>, StoreError> {
        self.inner.letters(handler, stream, after, limit).await
    }

    async fn letters_given_again(
        &self,
        handler: Option<&str>,
        stream: Option<StreamRef<'_>>,
        after: Option<crate::LetterId>,
        limit: usize,
    ) -> Result<Vec<crate::Letter>, StoreError> {
        (self
            .inner
            .letters_given_again(handler, stream, after, limit))
        .await
    }

    async fn give_again(
        &self,
        id: crate::LetterId,
        at: crate::Timestamp,
    ) -> Result<bool, StoreError> {
        self.inner.give_again(id, at).await
    }

    async fn discard(&self, id: crate::LetterId, forgets: bool) -> Result<bool, StoreError> {
        self.inner.discard(id, forgets).await
    }
}

impl angzarr_ports::buffer::Buffer for Faulted {
    async fn take_in(
        &self,
        taking: angzarr_ports::buffer::TakeIn<'_>,
        ids: angzarr_ports::buffer::Ids,
    ) -> Result<angzarr_ports::buffer::TakenIn, StoreError> {
        self.inner.take_in(taking, ids).await
    }

    async fn feed_place(&self, line: StreamRef<'_>) -> Result<Option<Vec<u8>>, StoreError> {
        self.inner.feed_place(line).await
    }

    async fn buffered_facts(
        &self,
        line: StreamRef<'_>,
        from: u64,
        to: Option<u64>,
    ) -> Result<angzarr_ports::buffer::LineFacts, StoreError> {
        self.inner.buffered_facts(line, from, to).await
    }

    async fn open_lines(
        &self,
        ingester: &str,
        after: Option<StreamRef<'_>>,
        limit: usize,
    ) -> Result<Vec<(Cover, u64)>, StoreError> {
        self.inner.open_lines(ingester, after, limit).await
    }

    async fn buffer_backlog(
        &self,
        ingesters: &[&str],
    ) -> Result<Vec<angzarr_ports::Backlog>, StoreError> {
        self.inner.buffer_backlog(ingesters).await
    }
}

impl SnapshotStore for Faulted {
    async fn read_snapshot(&self, stream: StreamRef<'_>) -> Result<Option<Snapshot>, StoreError> {
        self.inner.read_snapshot(stream).await
    }
}

impl angzarr_ports::Store for Faulted {
    fn runtime_store(&self) -> &impl angzarr_ports::RuntimeStore {
        self.inner.runtime_store()
    }
}

impl PositionStore for Faulted {
    async fn position(&self, key: PositionKey<'_>) -> Result<u64, StoreError> {
        let due = {
            let mut at_seen = self.at_seen.lock().unwrap();
            if key.handler == SEEN && matches!(*at_seen, Some(AtSeen::FailsOn)) {
                return Err(injected());
            }
            match key.handler == SEEN {
                true => at_seen.take(),
                false => None,
            }
        };
        match due {
            Some(AtSeen::Fails | AtSeen::FailsOn) => Err(injected()),
            Some(AtSeen::GapFails) => {
                self.inner.fail_read(1);
                self.inner.position(key).await
            }
            Some(AtSeen::MovedTo(next)) => {
                crate::testing::mark(self.memory(), SEEN, key.stream, next).await?;
                self.inner.position(key).await
            }
            Some(AtSeen::Then(then)) => {
                let held = self.inner.position(key).await;
                then(&self.inner);
                held
            }
            None => self.inner.position(key).await,
        }
    }

    async fn start(
        &self,
        start: angzarr_ports::Start<'_>,
    ) -> Result<angzarr_ports::Begun, StoreError> {
        self.inner.start(start).await
    }

    async fn note_compensation(
        &self,
        key: PositionKey<'_>,
        position: u64,
    ) -> Result<(), StoreError> {
        self.inner.note_compensation(key, position).await
    }

    async fn standing(&self, key: PositionKey<'_>) -> Result<angzarr_ports::Standing, StoreError> {
        self.inner.standing(key).await
    }
}

/// Its commits and what was processed are the store's underneath,
/// unfaulted.
impl crate::CommitNotify for Faulted {
    fn next_commit(&self) -> angzarr_ports::CommitWait {
        self.inner.next_commit()
    }

    fn follow(&self) -> angzarr_ports::Follower {
        self.inner.follow()
    }
}

impl angzarr_ports::Processed for Faulted {
    async fn processed(&self, handler: &str) -> Result<Vec<(Cover, u64)>, StoreError> {
        self.inner.processed(handler).await
    }
}

/// A projector at its mark 1 on account 1, with the account's event 1
/// committed by a writer without it: what a commit of event 2 finds.
fn behind_a_gap(seen: &Sequences) -> (Faulted, Arc<Registry>) {
    let store = Faulted::default();
    let ours = Arc::new(projecting(seen));
    sound(&store, &ours, nth(1), 1);
    sound(&store, &Arc::new(registry()), nth(2), 2);
    (store, ours)
}

/// Why: a projector is handed a stream's events in stream order. When the
/// store cannot say where the projector is , handing it the commit's book
/// could hand an event before the ones below it, or one it was already
/// handed; the book stays owed instead, and the stream's next commit hands
/// it, the events between first, from the mark.
#[test]
fn a_position_the_store_cannot_read_leaves_the_commit_owed_in_order() {
    let seen = Sequences::default();
    let (store, ours) = behind_a_gap(&seen);
    store.at_seen(AtSeen::Fails);
    let _reported = stands(&store, &ours, nth(3), 3);
    assert_eq!(seen.books(), [vec![0]], "nothing handed out of order");
    let stream = cover("account", 1);
    assert_eq!(position(store.memory(), SEEN, &stream), 1, "unmoved");

    sound(&store, &ours, nth(4), 4);
    assert_eq!(
        seen.books(),
        [vec![0], vec![1], vec![2], vec![3]],
        "in order"
    );
    assert_eq!(position(store.memory(), SEEN, &stream), 4);
}

/// Why: a projector behind a commit is handed the events between first,
/// in stream order. When the store cannot read them , handing the commit's book alone
/// would hand an event before the ones below it; the book
/// stays owed instead, and the stream's next commit hands it, the events
/// between first, from the mark.
#[test]
fn a_gap_the_store_cannot_read_leaves_the_commit_owed_in_order() {
    let seen = Sequences::default();
    let (store, ours) = behind_a_gap(&seen);
    store.at_seen(AtSeen::GapFails);
    let _reported = stands(&store, &ours, nth(3), 3);
    assert_eq!(seen.books(), [vec![0]], "nothing handed out of order");
    let stream = cover("account", 1);
    assert_eq!(position(store.memory(), SEEN, &stream), 1, "unmoved");

    sound(&store, &ours, nth(4), 4);
    assert_eq!(
        seen.books(),
        [vec![0], vec![1], vec![2], vec![3]],
        "in order"
    );
    assert_eq!(position(store.memory(), SEEN, &stream), 4);
}

/// Why: another instance sharing the store can hand a commit's book and
/// mark it before this one reads the mark; a mark at the book's end has
/// been handed the book, so it is not handed again. (A mark exactly at the
/// end, so a `>=` read as `>` hands it.)
#[test]
fn a_book_another_instance_handed_is_not_handed_again() {
    let store = Faulted::default();
    let seen = Sequences::default();
    let ours = Arc::new(projecting(&seen));
    sound(&store, &ours, nth(1), 1);
    store.at_seen(AtSeen::MovedTo(2));
    sound(&store, &ours, nth(2), 2);
    assert_eq!(seen.books(), [vec![0]], "event 1 was the other's to hand");
    assert_eq!(position(store.memory(), SEEN, &cover("account", 1)), 2);
}

/// Why: the mark never moves past an event a projector failed on: it is
/// handed again by the stream's next commit, before that commit's own.
#[test]
fn a_retryable_failure_leaves_the_book_owed() {
    let store = Faulted::default();
    let seen = Sequences::failing_on(0).retryable().once();
    let ours = Arc::new(projecting(&seen));
    let failure = stands(&store, &ours, nth(1), 1);
    assert!(
        failure.iter().any(|failed| failed.subscription == SEEN),
        "the projection's failure reported: {failure:?}"
    );
    one_letter(store.memory());
    let stream = cover("account", 1);
    assert_eq!(position(store.memory(), SEEN, &stream), 0, "unmoved");

    sound(&store, &ours, nth(2), 2);
    assert_eq!(letters(store.memory()), []);
    assert_eq!(seen.books(), [vec![0], vec![0], vec![1]], "handed again");
    assert_eq!(position(store.memory(), SEEN, &stream), 2);
}

/// Why: a letter the store refuses is not kept, and nothing is lost by it:
/// the event stays below the mark and is handed again, in stream order, with
/// the stream's next commit. Guards a mark past an event with no letter.
#[test]
fn a_refused_letter_leaves_the_event_to_be_handed_again() {
    let store = Faulted::default();
    let seen = Sequences::failing_on(0).once();
    let ours = Arc::new(projecting(&seen));
    store.at_seen(AtSeen::Then(Box::new(|faulty| {
        faulty.fail([Fault::Unavailable]);
    })));
    let failure = stands(&store, &ours, nth(1), 1);
    let refused: Vec<_> = (failure.iter())
        .map(|failed| {
            (
                failed.outcome,
                coded_diagnostic::Diagnostic::code(&failed.cause),
            )
        })
        .collect();
    assert_eq!(
        refused,
        [(
            angzarr_bus::Outcome::Held { alert: true },
            "ANGZARR_REASON_STORE_UNAVAILABLE"
        )],
        "the store's refusal holds the book"
    );
    assert_eq!(letters(store.memory()), [], "no letter without its mark");
    let stream = cover("account", 1);
    assert_eq!(position(store.memory(), SEEN, &stream), 0);

    sound(&store, &ours, nth(2), 2);
    assert_eq!(seen.books(), [vec![0], vec![0], vec![1]], "in order");
    assert_eq!(position(store.memory(), SEEN, &stream), 2);
}

/// `book` handled as a SIMPLE call through `registry` over `store` at
/// `seconds`, naming the projector [`SEEN`], with no retries.
fn synced(
    store: &impl crate::toys::Fed,
    registry: &Arc<Registry>,
    book: CommandBook,
    seconds: i64,
) -> Result<crate::HandledSync, Failure<std::convert::Infallible>> {
    let answer = crate::testing::Attended::new(Kernel::new(
        Settings::new(registry.clone()).on_retryable(no_retries()),
    ))
    .handle_sync(store, book, &[SEEN.to_string()], at(seconds))
    .ready()?;
    Ok(answer.accepted().expect("accepted"))
}

/// Why: a SIMPLE call hands its named projector the call's events, so it
/// records the projector's position past them;
/// the stream's next commit (the bus's redelivery, in-process) is then
/// below the mark and dropped, not handed a second time.
#[test]
fn a_projector_named_in_a_simple_call_is_handed_each_event_once() {
    let store = Faulted::default();
    let seen = Sequences::default();
    let ours = Arc::new(projecting(&seen));
    synced(&store, &ours, nth(1), 1).expect("the SIMPLE call");
    let stream = cover("account", 1);
    assert_eq!(position(store.memory(), SEEN, &stream), 1, "marked");

    sound(&store, &ours, nth(2), 2);
    assert_eq!(seen.books(), [vec![0], vec![1]], "each once");
    assert_eq!(position(store.memory(), SEEN, &stream), 2);
}

/// Why: a named projector behind the call's events (another writer's
/// commit between) is handed the events between first, in stream order,
/// as any other is, and the call is told that it handled its events.
#[test]
fn a_simple_call_catches_its_named_projector_up_from_its_mark_first() {
    let seen = Sequences::default();
    let (store, ours) = behind_a_gap(&seen);
    let answered = synced(&store, &ours, nth(3), 3).expect("the SIMPLE call");
    assert_eq!(seen.books(), [vec![0], vec![1], vec![2]], "in order");
    let stream = cover("account", 1);
    assert_eq!(position(store.memory(), SEEN, &stream), 3);
    let answered: Vec<_> = (answered.results.into_iter())
        .map(|result| (result.handler, result.outcome))
        .collect();
    let nothing_made =
        crate::v1::handler_result::Outcome::Answered(crate::v1::HandlerAnswer::default());
    assert_eq!(answered, [(SEEN.to_string(), Some(nothing_made))]);
}

/// Why: when the store cannot say where a named projector is, handing it
/// the call's events could hand them before the ones below its mark; they
/// stay owed instead, and that is what the call is told of the
/// projector: the caller resends, or the stream's next commit hands
/// them from the mark, in order.
#[test]
fn a_position_the_store_cannot_read_is_the_projectors_failure_its_events_owed() {
    let seen = Sequences::default();
    let (store, ours) = behind_a_gap(&seen);
    store.at_seen(AtSeen::Fails);
    let answered = synced(&store, &ours, nth(3), 3).expect("accepted");
    let why = crate::toys::why_failed(&answered.results[0]);
    assert_eq!(why["cause"], "ANGZARR_REASON_STORE_UNAVAILABLE");
    assert_eq!(seen.books(), [vec![0]], "nothing handed out of order");
    let stream = cover("account", 1);
    assert_eq!(position(store.memory(), SEEN, &stream), 1, "unmoved");

    sound(&store, &ours, nth(4), 4);
    assert_eq!(
        seen.books(),
        [vec![0], vec![1], vec![2], vec![3]],
        "in order"
    );
    assert_eq!(position(store.memory(), SEEN, &stream), 4);
}

/// A projector of the account, `DOWN`, failing every book it is handed: a
/// bug of its own.
struct Down;

const DOWN: &str = "projector-account-down";

impl crate::angzarr_router::cpb::ProjectorService for Down {
    fn project<'a>(
        &'a self,
        _: &'a cpb::EventCall,
        _deadline: Deadline,
    ) -> BoxFuture<'a, Result<cpb::ProjectResponse, CodedError>> {
        Box::pin(async move { Err(CodedError::bug("toy-view-down", [])) })
    }
}

impl crate::toys::Named for Down {
    fn name(&self) -> &str {
        DOWN
    }
}

/// Why (C-0677): each named projector says its own: here the first fails on its
/// own, and the store cannot say where the second is, which is handed nothing.
/// Guards one's failure lost behind the other's.
#[test]
fn a_projectors_own_failure_and_the_stores_are_each_told() {
    let store = Faulted::default();
    let seen = Sequences::default();
    let mut ours = registry();
    ours.handler_projector(&["account"], Down).unwrap();
    ours.handler_projector(&["account"], seen.clone()).unwrap();
    let ours = Arc::new(ours);
    store.at_seen(AtSeen::FailsOn);
    let named = [DOWN.to_string(), SEEN.to_string()];
    let kernel = crate::testing::Attended::new(Kernel::new(
        Settings::new(ours.clone()).on_retryable(no_retries()),
    ));
    let answered = kernel
        .handle_sync(&store, nth(1), &named, at(1))
        .ready()
        .unwrap()
        .accepted()
        .expect("accepted");
    let [down, unread] = &answered.results[..] else {
        panic!("one of each: {:?}", answered.results);
    };
    let own = crate::toys::why_failed(down);
    assert_eq!(own["cause.cause"], "toy-view-down");
    let stores = crate::toys::why_failed(unread);
    assert_eq!(stores["cause"], "ANGZARR_REASON_STORE_UNAVAILABLE");
    assert!(seen.books().is_empty(), "nothing handed");
}

/// Why: a named projector's mark the store refuses leaves the call's
/// events owed below it, so it has not applied them, which its caller is told; the
/// stream's next commit hands the events again, in order (at least once,
/// never a gap).
#[test]
fn a_refused_mark_in_a_simple_call_leaves_its_events_owed() {
    let store = Faulted::default();
    let seen = Sequences::default();
    let ours = Arc::new(projecting(&seen));
    sound(&store, &ours, nth(1), 1);
    store.at_seen(AtSeen::Then(Box::new(|faulty| {
        faulty.fail([Fault::Unavailable]);
    })));
    let answered = synced(&store, &ours, nth(2), 2).expect("accepted");
    crate::toys::why_failed(&answered.results[0]);
    let stream = cover("account", 1);
    assert_eq!(position(store.memory(), SEEN, &stream), 1, "unmoved");

    sound(&store, &ours, nth(3), 3);
    assert_eq!(seen.books(), [vec![0], vec![1], vec![1], vec![2]]);
    assert_eq!(position(store.memory(), SEEN, &stream), 3);
}

/// Why (BUS-STUCK-009): a named projector's failure is told to the caller, and its event's
/// dead letter is kept as any other's: its mark must not move past the events. The
/// caller's resend (a DUPLICATE) records nothing, so it is told of the same failure and has
/// nothing handed again; the stream's next event does.
#[test]
fn a_named_projectors_failure_moves_no_mark_and_its_resend_tries_nothing() {
    let store = Faulted::default();
    let seen = Sequences::failing_on(0).retryable().once();
    let ours = Arc::new(projecting(&seen));
    let answered = synced(&store, &ours, nth(1), 1).expect("accepted");
    crate::toys::why_failed(&answered.results[0]);
    let rests = one_letter(store.memory());
    let stream = cover("account", 1);
    assert_eq!(position(store.memory(), SEEN, &stream), 0, "unmoved");

    let resent = synced(&store, &ours, nth(1), 2).expect("the resend");
    assert_eq!(resent.results, answered.results);
    assert_eq!(letters(store.memory()), [rests]);
    assert_eq!(seen.books(), [[0]]);

    sound(&store, &ours, nth(2), 3);
    assert_eq!(letters(store.memory()), []);
    assert_eq!(position(store.memory(), SEEN, &stream), 2, "marked");
    assert_eq!(seen.books(), [[0], [0], [1]]);
}

/// Why (C-1716, BUS-STUCK-006): the store counts and suspends in its own write,
/// and the runtime then asks it before it hands anything on. A store over
/// another that did not pass on what it keeps would have the handler recorded as
/// suspended and handed every further event, and nobody told.
#[test]
fn a_store_over_another_holds_the_handler_that_the_one_underneath_suspended() {
    let store = Faulted::default();
    let seen = Sequences::failing_on(0);
    let settings = Settings::new(Arc::new(projecting(&seen)))
        .on_retryable(no_retries())
        .suspend_after(std::num::NonZeroU32::MIN);
    let kernel = crate::testing::Attended::new(Kernel::new(settings));
    for account in [1, 2] {
        use crate::toys::Edit as _;
        let open = crate::pack(&crate::toys::account::cmd::Open {});
        let book = crate::toys::command(cover("account", account), open).id(1);
        let handled = kernel.handle::<Account, _>(&store, book, at(1)).ready();
        handled.expect("the commit stands");
    }
    let kept = angzarr_ports::RuntimeStore::suspensions(store.memory(), SEEN);
    assert_eq!(kept.ready().expect("the store's").len(), 1, "by account 1");
    assert_eq!(seen.books(), [[0]], "nothing of account 2");
}

//! A projector's position: every event reader records how far it is on
//! each stream and is handed every event at least once, a projector the
//! bus hands an event at a time through the same reads and the same
//! conditional mark as a policy. A projector with no
//! position starts each stream at 0; one behind a commit is handed what it
//! missed first; a restart resumes each stream from its mark. A SIMPLE
//! call's named projector is handed the call's events the same way, its
//! mark moved past them.

use crate::angzarr_router::send::BoxFuture;
use crate::angzarr_router::Deadline;
use crate::Settings;
use std::sync::{Arc, Mutex};

use angzarr_ports::faulty::{At, Fault, FaultyStore};
use angzarr_ports::Uuid;
use angzarr_proto::v1::{Cover, Snapshot};

use crate::angzarr_router::cpb;
use crate::angzarr_router::error::{CodedError, RetryableStatus};
use crate::toys::prelude::*;
use crate::toys::{
    at, command, cover, ledger, ledger_root, no_retries, registry, Account, AccountCmd,
    AccountEvent, Edit as _, Ledger,
};
use crate::v1::{CommandBook, EventPage};
use crate::{
    DeadLetterStore, Failure, Kernel, KernelError, MemoryDeadLetters, Payload as _, Position,
    PositionKey, Registry, Slice, Store, StoreError, StreamRef, Written,
};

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
        request: &'a cpb::ProjectRequest,
        _deadline: Deadline,
    ) -> BoxFuture<'a, Result<cpb::ProjectResponse, CodedError>> {
        Box::pin(async move {
            let pages = request.events.clone().unwrap_or_default().pages;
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

/// `book` handled through `registry` over `store` at `seconds`, on a
/// served bus with no retries, under SKIP: a dead-lettered failure moves
/// the mark past (a projector's hold under PARK and HALT is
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
    let (log, reports) = (
        Arc::new(MemoryDeadLetters::new()),
        crate::toys::Reports::new(),
    );
    let kernel = Kernel::new(
        Settings::new(registry.clone())
            .log_with(log.clone())
            .on_retryable(no_retries())
            .on_handler_failure(crate::OnHandlerFailure::Skip),
    );
    let answered = crate::Driven::serving(kernel)
        .told(reports.told())
        .handle::<Account, _>(store, book, &at(seconds))
        .ready();
    (answered, reports.failed())
}

/// `book` handled through `registry` over `store` at `seconds` on a
/// driven bus (the sync configuration: nothing retried, held or moved
/// past in the call), which must answer: the failures the bus reported.
#[track_caller]
fn driven(
    store: &impl crate::toys::Fed,
    registry: &Arc<Registry>,
    book: CommandBook,
    seconds: i64,
) -> Vec<angzarr_bus::Failed> {
    let (log, reports) = (
        Arc::new(MemoryDeadLetters::new()),
        crate::toys::Reports::new(),
    );
    let kernel = crate::Driven::new(Kernel::new(
        Settings::new(registry.clone()).log_with(log.clone()),
    ));
    let answered = (kernel.told(reports.told()))
        .handle::<Account, _>(store, book, &at(seconds))
        .ready();
    assert!(answered.is_ok(), "the commit stands: {answered:?}");
    reports.failed()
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

/// `registry`'s resume over `store`, with no retries.
fn resumed(
    store: &MemoryStore,
    registry: &Arc<Registry>,
) -> Result<crate::Recorded, Failure<std::convert::Infallible>> {
    let log = Arc::new(MemoryDeadLetters::new());
    Kernel::new(
        Settings::new(registry.clone())
            .log_with(log.clone())
            .on_retryable(no_retries()),
    )
    .resume(store, &at(50))
    .ready()
}

/// Account 1's command `n`: its opening for 1, a deposit of `n` cents
/// after.
fn nth(n: u128) -> CommandBook {
    let payload = match n {
        1 => AccountCmd::Open,
        _ => AccountCmd::Deposit(n as i64),
    };
    command(cover("account", 1), payload.to_any()).id(n)
}

/// Why: a projector registered after its source has history has no
/// position, so it starts each stream at 0: a start hands it nothing
/// (decision 14.166), and the stream's next event hands it the whole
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
    resumed(&store, &ours).expect("resumed");
    assert!(seen.books().is_empty(), "a start hands nothing");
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
/// again, and within one process an event is handed once, not again by a
/// resume after the commit that handed it.
#[test]
fn a_restart_resumes_each_projector_from_its_mark() {
    let store = MemoryStore::new();
    let first = Sequences::default();
    let before = Arc::new(projecting(&first));
    sound(&store, &before, nth(1), 1);
    sound(&store, &before, nth(2), 2);
    resumed(&store, &before).expect("resumed");
    assert_eq!(first.books(), [vec![0], vec![1]], "each once");

    let restarted = Sequences::default();
    let after = Arc::new(projecting(&restarted));
    resumed(&store, &after).expect("resumed");
    assert!(restarted.books().is_empty(), "{:?}", restarted.books());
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

/// Why: under SKIP a projector's failure is dead-lettered and the stream
/// goes on: its mark moves past the failed book with the dead letter, so the event is
/// kept as a letter and never handed again (a mark only on success or
/// with a dead letter), and the failure is the bus's report, the call
/// answering its own commit (decision 14.171).
#[test]
fn a_failing_projectors_mark_moves_past_with_its_dead_letter() {
    let store = MemoryStore::new();
    let seen = Sequences::failing_on(0);
    let ours = Arc::new(projecting(&seen));
    let failure = stands(&store, &ours, nth(1), 1);
    assert!(
        failure.iter().any(|failed| failed.subscription == SEEN),
        "the projection's failure reported: {failure:?}"
    );
    let stream = cover("account", 1);
    let letters = store.dead_letters(sref(&stream)).ready().unwrap();
    assert_eq!(letters.len(), 1, "dead-lettered: {letters:?}");
    assert_eq!(position(&store, SEEN, &stream), 1, "past the letter");

    sound(&store, &ours, nth(2), 2);
    assert_eq!(seen.books(), [vec![0], vec![1]], "never handed again");
}

/// What a [`Faulted`] store does at the projector's next position read.
enum AtSeen {
    /// The read fails: the store could not say.
    Fails,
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
}

impl SnapshotStore for Faulted {
    async fn read_snapshot(&self, stream: StreamRef<'_>) -> Result<Option<Snapshot>, StoreError> {
        self.inner.read_snapshot(stream).await
    }

    async fn read_reactor_state(
        &self,
        key: PositionKey<'_>,
    ) -> Result<angzarr_ports::ReactorState, StoreError> {
        self.inner.read_reactor_state(key).await
    }
}

impl PositionStore for Faulted {
    async fn position(&self, key: PositionKey<'_>) -> Result<Position, StoreError> {
        let due = match key.handler == SEEN {
            true => self.at_seen.lock().unwrap().take(),
            false => None,
        };
        match due {
            Some(AtSeen::Fails) => Err(injected()),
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

    async fn waiting(
        &self,
        handler: &str,
    ) -> Result<Vec<(Cover, Position, Vec<crate::LetterId>)>, StoreError> {
        self.inner.waiting(handler).await
    }
}

/// The change feed, its cursors, the outbox and what was processed are
/// the store's underneath, unfaulted: a bus drives over them as over any
/// store.
impl angzarr_ports::Changes for Faulted {
    async fn changes_cursor(&self) -> Result<angzarr_ports::ChangeCursor, StoreError> {
        self.inner.changes_cursor().await
    }

    async fn changed_since(
        &self,
        since: &angzarr_ports::ChangeCursor,
        limit: usize,
    ) -> Result<angzarr_ports::Changed, StoreError> {
        self.inner.changed_since(since, limit).await
    }
}

impl angzarr_ports::FeedCursors for Faulted {
    async fn feed_cursor(
        &self,
        key: &str,
    ) -> Result<Option<angzarr_ports::ChangeCursor>, StoreError> {
        self.inner.feed_cursor(key).await
    }

    async fn keep_feed_cursor(
        &self,
        key: &str,
        cursor: &angzarr_ports::ChangeCursor,
    ) -> Result<(), StoreError> {
        self.inner.keep_feed_cursor(key, cursor).await
    }
}

impl angzarr_ports::Processed for Faulted {
    async fn processed(&self, handler: &str) -> Result<Vec<(Cover, u64)>, StoreError> {
        self.inner.processed(handler).await
    }
}

impl crate::Outbox for Faulted {
    async fn pending(&self, limit: usize) -> Result<Vec<angzarr_ports::OutboxEntry>, StoreError> {
        self.inner.pending(limit).await
    }

    async fn clear(&self, owner: &str, ids: &[Uuid]) -> Result<u64, StoreError> {
        self.inner.clear(owner, ids).await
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
/// store cannot say where the projector is (on a driven bus, which retries
/// nothing in the call), handing it the commit's book
/// could hand an event before the ones below it, or one it was already
/// handed; the book stays owed instead, and the stream's next commit hands
/// it, the events between first, from the mark.
#[test]
fn a_position_the_store_cannot_read_leaves_the_commit_owed_in_order() {
    let seen = Sequences::default();
    let (store, ours) = behind_a_gap(&seen);
    store.at_seen(AtSeen::Fails);
    let _reported = driven(&store, &ours, nth(3), 3);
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
/// in stream order. When the store cannot read them (on a driven bus,
/// which retries nothing in the call), handing the commit's book alone
/// would hand an event before the ones below it; the book
/// stays owed instead, and the stream's next commit hands it, the events
/// between first, from the mark.
#[test]
fn a_gap_the_store_cannot_read_leaves_the_commit_owed_in_order() {
    let seen = Sequences::default();
    let (store, ours) = behind_a_gap(&seen);
    store.at_seen(AtSeen::GapFails);
    let _reported = driven(&store, &ours, nth(3), 3);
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

/// Why: a projector at its mark, the commit's first event, has nothing
/// between to catch up on, so its book is handed with no read of the
/// stream: a read made anyway could fail and leave a book the projector is
/// ready for owed, its read model behind until the stream's next commit.
#[test]
fn a_projector_at_its_mark_is_handed_the_commit_without_a_read() {
    let store = Faulted::default();
    let seen = Sequences::default();
    let ours = Arc::new(projecting(&seen));
    sound(&store, &ours, nth(1), 1);
    store.at_seen(AtSeen::GapFails);
    let _reported = stands(&store, &ours, nth(2), 2);
    assert_eq!(seen.books(), [vec![0], vec![1]], "handed at once");
    let stream = cover("account", 1);
    assert_eq!(position(store.memory(), SEEN, &stream), 2);
}

/// Account 1's dead letters, as the store keeps them.
fn letters(store: &MemoryStore) -> usize {
    let stream = cover("account", 1);
    store.dead_letters(sref(&stream)).ready().unwrap().len()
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

/// Why: on a driven bus (the sync configuration, nothing retried in the
/// call), a retryable failure is not dead-lettered (as a step's is not),
/// so nothing keeps the event: the mark must not move past it, and the
/// book is handed again by the stream's next commit, before that commit's
/// own.
#[test]
fn a_retryable_failure_driven_leaves_the_book_owed() {
    let store = Faulted::default();
    let seen = Sequences::failing_on(0).retryable().once();
    let ours = Arc::new(projecting(&seen));
    let failure = driven(&store, &ours, nth(1), 1);
    assert!(
        failure.iter().any(|failed| failed.subscription == SEEN),
        "the projection's failure reported: {failure:?}"
    );
    assert_eq!(letters(store.memory()), 0, "not dead-lettered");
    let stream = cover("account", 1);
    assert_eq!(position(store.memory(), SEEN, &stream), 0, "unmoved");

    sound(&store, &ours, nth(2), 2);
    assert_eq!(seen.books(), [vec![0], vec![0], vec![1]], "handed again");
    assert_eq!(position(store.memory(), SEEN, &stream), 2);
}

/// Why: another instance can move the mark past a book between this
/// one's read and its mark: the mark is covered, which is no failure,
/// and the dead letter of the projector's failure is its own still, so
/// it is kept, in a write of its own.
#[test]
fn a_covered_mark_keeps_the_projectors_dead_letter() {
    let store = Faulted::default();
    let seen = Sequences::failing_on(0);
    let ours = Arc::new(projecting(&seen));
    store.at_seen(AtSeen::Then(Box::new(|faulty| {
        faulty.before(At::Write, |memory| {
            let stream = cover("account", 1);
            crate::testing::mark(memory, SEEN, sref(&stream), 1)
                .ready()
                .unwrap();
        });
    })));
    let failure = stands(&store, &ours, nth(1), 1);
    assert!(
        failure.iter().any(|failed| failed.subscription == SEEN),
        "the projection's failure reported: {failure:?}"
    );
    assert!(
        store.inner.ran(At::Write),
        "the other instance marked first"
    );
    assert_eq!(letters(store.memory()), 1, "the letter kept");
    assert_eq!(position(store.memory(), SEEN, &cover("account", 1)), 1);
}

/// Why: a projector's dead letter is kept in the write that moves its mark
/// past the book, so a write the store refuses keeps neither: the book
/// stays owed below the mark (at least once) and is handed again (here
/// at once, a served bus holding it for its retry), in stream order,
/// before the stream's next commit. Guards a mark past a book with no
/// letter keeping it, and a letter of a book its projector then took.
#[test]
fn a_refused_mark_keeps_no_letter_and_hands_the_book_again() {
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
            angzarr_bus::Outcome::Held,
            "angzarr-ports-store-unavailable"
        )],
        "the store's refusal holds the book"
    );
    assert_eq!(letters(store.memory()), 0, "no letter without its mark");
    assert_eq!(seen.books(), [vec![0], vec![0]], "handed again");
    let stream = cover("account", 1);
    assert_eq!(position(store.memory(), SEEN, &stream), 1);

    sound(&store, &ours, nth(2), 2);
    assert_eq!(seen.books(), [vec![0], vec![0], vec![1]], "in order");
    assert_eq!(position(store.memory(), SEEN, &stream), 2);
}

/// Account deposits, each booked into the ledger twice: one commit, two
/// ledger books.
struct Twice;

impl crate::Policy for Twice {
    type Sources = Account;
    fn on_event(
        &self,
        event: &crate::markup::Received<'_>,
        ctx: &crate::markup::PolicyContext,
    ) -> Result<Option<Vec<crate::angzarr_router::cpb::Output>>, crate::markup::Bug> {
        let event = event.any();
        let Ok(AccountEvent::Deposited(cents)) = AccountEvent::from_any(event) else {
            return Ok(None);
        };
        let record = ledger::Record {
            source_sequence: crate::toys::trigger_sequence(ctx),
            cents,
        };
        let commands = crate::markup::Commands::<Ledger>::none().send(ledger_root(), &record);
        Ok(Some(commands.send(ledger_root(), &record).into_outputs()))
    }
}

impl crate::toys::DeclaredPolicy for Twice {
    const NAME: &'static str = "twice";
    const SENDS: &'static [crate::markup::TypeName] =
        &[crate::markup::TypeName::of::<ledger::Record>()];
}

/// Why: under SKIP a projector's own failure leaves its stream flowing at
/// once (decision 14.163, C-1157): the book it fails on in a commit is
/// dead-lettered and passed, and the books after it on the same stream
/// are handed in that same call, in stream order, not left owed until the
/// stream's next commit.
#[test]
fn the_books_after_a_failed_one_in_a_commit_are_handed_under_skip() {
    let store = Faulted::default();
    let seen = Sequences::failing_on(0).once();
    let mut ours = registry();
    ours.declared_policy(Twice).unwrap();
    ours.handler_projector(&["ledger"], seen.clone()).unwrap();
    let ours = Arc::new(ours);
    sound(&store, &ours, nth(1), 1);
    let _failed = stands(&store, &ours, nth(2), 2);
    let ledger = Cover {
        aggregate: "ledger".to_string(),
        root: Some(ledger_root()),
        edition: None,
    };
    assert_eq!(seen.books(), [vec![0], vec![1]], "the second book handed");
    assert_eq!(
        position(store.memory(), SEEN, &ledger),
        2,
        "past the letter and the book after it"
    );

    sound(&store, &ours, nth(3), 3);
    assert_eq!(seen.books(), [vec![0], vec![1], vec![2], vec![3]]);
    assert_eq!(position(store.memory(), SEEN, &ledger), 4);
}

/// `book` handled as a SIMPLE call through `registry` over `store` at
/// `seconds`, naming the projector [`SEEN`], with no retries.
fn synced(
    store: &impl Store,
    registry: &Arc<Registry>,
    book: CommandBook,
    seconds: i64,
) -> Result<crate::HandledSync, Failure<std::convert::Infallible>> {
    let log = Arc::new(MemoryDeadLetters::new());
    let answer = Kernel::new(
        Settings::new(registry.clone())
            .log_with(log.clone())
            .on_retryable(no_retries()),
    )
    .handle_sync(store, book, &[SEEN.to_string()], &at(seconds))
    .ready()?;
    Ok(answer.accepted().expect("accepted"))
}

/// Why: a SIMPLE call hands its named projector the call's events, so it
/// records the projector's position past them, as an inline commit does;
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
/// as an inline one is; the call's projection is its answer to the call's
/// own events, not to the catch-up.
#[test]
fn a_simple_call_catches_its_named_projector_up_from_its_mark_first() {
    let seen = Sequences::default();
    let (store, ours) = behind_a_gap(&seen);
    let answered = synced(&store, &ours, nth(3), 3).expect("the SIMPLE call");
    assert_eq!(seen.books(), [vec![0], vec![1], vec![2]], "in order");
    let stream = cover("account", 1);
    assert_eq!(position(store.memory(), SEEN, &stream), 3);
    let next: Vec<_> = (answered.projections.iter())
        .map(|projection| projection.next_sequence)
        .collect();
    assert_eq!(next, [Some(crate::v1::Sequence::at(3))], "the call's own");
}

/// Why: when the store cannot say where a named projector is, handing it
/// the call's events could hand them before the ones below its mark; they
/// stay owed instead, as an inline projector's do, and the call, which
/// waits on that projector, fails as its failure would (its decision
/// committed): the caller resends, and the stream's next commit hands
/// them from the mark, in order.
#[test]
fn a_position_the_store_cannot_read_fails_a_simple_call_its_events_owed() {
    let seen = Sequences::default();
    let (store, ours) = behind_a_gap(&seen);
    store.at_seen(AtSeen::Fails);
    let failure = synced(&store, &ours, nth(3), 3).err().expect("failed");
    assert!(
        matches!(
            &failure,
            Failure::Kernel(KernelError::SyncProjectionFailed { projector, .. })
                if projector == SEEN
        ),
        "{failure:?}"
    );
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
        _: &'a cpb::ProjectRequest,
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

/// Why: of a SIMPLE call's named projectors' failures, a store failure is
/// the call's answer, whatever failed before it (owner's ruling "store
/// wins everywhere", 2026-12-12): here the first named projector fails on
/// its own, and the store cannot say where the second is. Guards the
/// store's failure lost behind the projector's own, the caller told its
/// view is down while the store is. The answer names the second, its cause
/// the store's, and it is handed nothing.
#[test]
fn a_store_failure_after_a_named_projectors_own_is_a_simple_calls_answer() {
    let store = Faulted::default();
    let seen = Sequences::default();
    let mut ours = registry();
    ours.handler_projector(&["account"], Down).unwrap();
    ours.handler_projector(&["account"], seen.clone()).unwrap();
    let ours = Arc::new(ours);
    store.at_seen(AtSeen::Fails);
    let named = [DOWN.to_string(), SEEN.to_string()];
    let kernel = Kernel::new(Settings::new(ours.clone()).on_retryable(no_retries()));
    let failure = kernel
        .handle_sync(&store, nth(1), &named, &at(1))
        .ready()
        .err();
    let Some(Failure::Kernel(KernelError::SyncProjectionFailed {
        projector, cause, ..
    })) = &failure
    else {
        panic!("a sync projection failure: {failure:?}");
    };
    assert_eq!(projector, SEEN, "the second's");
    let stored = coded_diagnostic::Report::of(&KernelError::Store(injected()));
    assert_eq!(cause, &stored, "the store's");
    assert!(seen.books().is_empty(), "nothing handed");
}

/// Why: a named projector's mark the store refuses leaves the call's
/// events owed below it, as an inline projector's refused mark does: the
/// projector answered, so the call does, and the stream's next commit
/// hands the events again, in order (at least once, never a gap).
#[test]
fn a_refused_mark_in_a_simple_call_leaves_its_events_owed() {
    let store = Faulted::default();
    let seen = Sequences::default();
    let ours = Arc::new(projecting(&seen));
    sound(&store, &ours, nth(1), 1);
    store.at_seen(AtSeen::Then(Box::new(|faulty| {
        faulty.fail([Fault::Unavailable]);
    })));
    synced(&store, &ours, nth(2), 2).expect("the projector answered");
    let stream = cover("account", 1);
    assert_eq!(position(store.memory(), SEEN, &stream), 1, "unmoved");

    sound(&store, &ours, nth(3), 3);
    assert_eq!(seen.books(), [vec![0], vec![1], vec![1], vec![2]]);
    assert_eq!(position(store.memory(), SEEN, &stream), 3);
}

/// Why: a named projector's failure is the caller's, never dead-lettered,
/// so nothing keeps the events: its mark must not move past them. The
/// caller's resend (a DUPLICATE) hands them again and marks them; the
/// stream's next commit then hands only its own.
#[test]
fn a_named_projectors_failure_moves_no_mark_and_its_resend_does() {
    let store = Faulted::default();
    let seen = Sequences::failing_on(0).once();
    let ours = Arc::new(projecting(&seen));
    synced(&store, &ours, nth(1), 1).err().expect("failed");
    assert_eq!(letters(store.memory()), 0, "not dead-lettered");
    let stream = cover("account", 1);
    assert_eq!(position(store.memory(), SEEN, &stream), 0, "unmoved");

    synced(&store, &ours, nth(1), 2).expect("the resend");
    assert_eq!(position(store.memory(), SEEN, &stream), 1, "marked");
    sound(&store, &ours, nth(2), 3);
    assert_eq!(seen.books(), [vec![0], vec![0], vec![1]]);
}

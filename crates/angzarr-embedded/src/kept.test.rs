//! A projector that keeps its own position (decision 14.172): the runtime
//! writes none for it, asks it wherever it needs one, and hands it from its
//! answer; its view changes once per event though a run is handed to it
//! again; one that cannot answer is handed nothing. A projector that keeps
//! none is tracked by the store as before.

use crate::Settings;
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

use angzarr_bus::Bus as _;
use angzarr_ports::StoreError;
use angzarr_router::cpb::ProjectorService;
use angzarr_router::send::BoxFuture;
use angzarr_router::Deadline;

use crate::angzarr_router::cpb;
use crate::angzarr_router::error::CodedError;
use crate::toys::prelude::*;
use crate::toys::{at, command, cover, no_retries, registry, seq, Account, AccountCmd, Edit as _};
use crate::v1::{CommandBook, Cover, EventPage};
use crate::Payload as _;
use crate::{Bus, Host, Kernel, KernelError, MemoryDeadLetters, Registry};

/// The self-positioned projector's name.
pub(crate) const VIEW: &str = "projector-account-view";

/// What a [`Viewed`] projector holds in its own database: its view (every
/// sequence it applied, per stream, in order) and its positions (the last
/// sequence applied, per stream), written together, as one transaction.
#[derive(Default)]
pub(crate) struct Db {
    view: BTreeMap<Vec<u8>, Vec<u64>>,
    positions: BTreeMap<Vec<u8>, (Cover, u64)>,
    /// A book whose events hold this sequence fails before it commits,
    /// once: a crash between being handed it and committing it.
    pub(crate) crash_before_commit: Option<u64>,
    /// Its database cannot be opened: every position query fails.
    closed: bool,
    /// Its business code is broken: every book fails, a bug, until mended.
    broken: bool,
    /// How many position queries it was asked.
    asked: usize,
    /// Every sequence it was handed, applied or ignored, in order.
    handed: Vec<u64>,
    /// The store identity its positions are of, stamped beside them
    /// (decision 14.172, for owner review).
    stamped: Option<Vec<u8>>,
    /// What each Clear asked it to clear: `None` for all, else the streams.
    cleared: Vec<Option<Vec<Vec<u8>>>>,
    /// A sequencing fault it answers every position ask and advance with
    /// (decision 14.172 as amended), instead of answering.
    pub(crate) fault: Option<CodedError>,
    /// Each Advance it was asked: the event moved past, and the position
    /// the runtime read.
    advanced: Vec<(u64, Option<u64>)>,
    /// A book holding this sequence fails, a bug, every time.
    pub(crate) fails_on: Option<u64>,
}

impl Db {
    /// Asked under `store`: a projector whose positions are of another
    /// store's history clears its view and positions first, then stamps
    /// the identity it was asked under.
    fn stamp(&mut self, store: Option<&crate::v1::Uuid>) {
        let Some(store) = store else {
            return;
        };
        let asked = store.value.to_vec();
        if self.stamped.as_ref().is_some_and(|held| *held != asked) {
            self.view.clear();
            self.positions.clear();
        }
        self.stamped = Some(asked);
    }
}

/// A projector keeping its own position in its own database ([`Db`]): it
/// commits its view and the book's last sequence at once, and ignores any
/// page at or below the position it holds.
#[derive(Clone, Default)]
pub(crate) struct Viewed {
    db: Arc<Mutex<Db>>,
}

/// A stream as the toy database keys it.
fn row(stream: &Cover) -> Vec<u8> {
    let root = stream
        .root
        .as_ref()
        .map(|r| r.value.to_vec())
        .unwrap_or_default();
    [stream.aggregate.as_bytes(), &[0], &root].concat()
}

impl Viewed {
    pub(crate) fn db(&self) -> std::sync::MutexGuard<'_, Db> {
        self.db.lock().unwrap()
    }

    /// The sequences its view applied on `stream`, in order.
    pub(crate) fn view(&self, stream: &Cover) -> Vec<u64> {
        self.db()
            .view
            .get(&row(stream))
            .cloned()
            .unwrap_or_default()
    }

    /// Every sequence it was handed, in order.
    pub(crate) fn handed(&self) -> Vec<u64> {
        self.db().handed.clone()
    }

    /// The last sequence it holds on `stream`.
    pub(crate) fn holds(&self, stream: &Cover) -> Option<u64> {
        self.db().positions.get(&row(stream)).map(|(_, at)| *at)
    }

    /// It already applied `sequences` of `stream` (a life before this one).
    pub(crate) fn applied(self, stream: &Cover, sequences: &[u64]) -> Viewed {
        {
            let mut db = self.db();
            db.view.insert(row(stream), sequences.to_vec());
            if let Some(last) = sequences.last() {
                db.positions.insert(row(stream), (stream.clone(), *last));
            }
        }
        self
    }
}

impl ProjectorService for Viewed {
    fn positions<'a>(
        &'a self,
        req: &'a cpb::PositionsRequest,
        _deadline: Deadline,
    ) -> BoxFuture<'a, Result<cpb::PositionsResponse, CodedError>> {
        let mut db = self.db();
        db.asked += 1;
        if let Some(fault) = db.fault.clone() {
            return Box::pin(std::future::ready(Err(fault)));
        }
        if db.closed {
            let failed = CodedError::retryable_bug(
                crate::angzarr_router::error::RetryableStatus::Unavailable,
                "toy-db-closed",
                [],
            );
            return Box::pin(std::future::ready(Err(failed)));
        }
        db.stamp(req.store.as_ref());
        let positions = (req.streams.iter())
            .filter_map(|stream| db.positions.get(&row(stream)))
            .map(|(stream, last)| cpb::StreamPosition {
                stream: Some(stream.clone()),
                sequence: Some(crate::v1::Sequence::at(*last)),
            })
            .collect();
        Box::pin(std::future::ready(Ok(cpb::PositionsResponse { positions })))
    }

    fn list_positions<'a>(
        &'a self,
        req: &'a cpb::ListPositionsRequest,
        _deadline: Deadline,
    ) -> BoxFuture<'a, Result<cpb::ListPositionsResponse, CodedError>> {
        let mut db = self.db();
        db.asked += 1;
        if let Some(fault) = db.fault.clone() {
            return Box::pin(std::future::ready(Err(fault)));
        }
        db.stamp(req.store.as_ref());
        let positions = (db.positions.values())
            .map(|(stream, last)| cpb::StreamPosition {
                stream: Some(stream.clone()),
                sequence: Some(crate::v1::Sequence::at(*last)),
            })
            .collect();
        let page = cpb::ListPositionsResponse {
            positions,
            next_page_token: String::new(),
        };
        Box::pin(std::future::ready(Ok(page)))
    }

    fn clear<'a>(
        &'a self,
        req: &'a cpb::ClearRequest,
        _deadline: Deadline,
    ) -> BoxFuture<'a, Result<cpb::ClearResponse, CodedError>> {
        let mut db = self.db();
        db.stamp(req.store.as_ref());
        if req.all {
            db.view.clear();
            db.positions.clear();
            db.cleared.push(None);
        } else {
            let rows: Vec<Vec<u8>> = req.streams.iter().map(row).collect();
            for at in &rows {
                db.view.remove(at);
                db.positions.remove(at);
            }
            db.cleared.push(Some(rows));
        }
        Box::pin(std::future::ready(Ok(cpb::ClearResponse {})))
    }

    /// As projectors.md §7 has it: at or past `past`, nothing changes; at
    /// `held`, `past` is recorded, the view unchanged; anywhere else,
    /// refused ANGZARR_REASON_POSITION_MOVED.
    fn advance<'a>(
        &'a self,
        req: &'a cpb::AdvanceRequest,
        _deadline: Deadline,
    ) -> BoxFuture<'a, Result<cpb::AdvanceResponse, CodedError>> {
        let mut db = self.db();
        db.stamp(req.store.as_ref());
        let stream = req.stream.clone().unwrap_or_default();
        let past = req.past.as_ref().map_or(0, |at| at.sequence);
        let held = req.held.as_ref().map(|at| at.sequence);
        db.advanced.push((past, held));
        if let Some(fault) = db.fault.clone() {
            return Box::pin(std::future::ready(Err(fault)));
        }
        let at = db.positions.get(&row(&stream)).map(|(_, at)| *at);
        let answer = if at.is_some_and(|at| at >= past) {
            Ok(cpb::AdvanceResponse {})
        } else if at == held {
            db.positions.insert(row(&stream), (stream, past));
            Ok(cpb::AdvanceResponse {})
        } else {
            let next = |at: Option<u64>| at.map_or(0, |at| at + 1);
            let moved = crate::angzarr_router::error::AngzarrReason::PositionMoved;
            Err(sequencing(moved, &stream, next(held), ("actual", next(at))))
        };
        Box::pin(std::future::ready(answer))
    }

    fn project<'a>(
        &'a self,
        request: &'a cpb::ProjectRequest,
        _deadline: Deadline,
    ) -> BoxFuture<'a, Result<cpb::ProjectResponse, CodedError>> {
        Box::pin(async move {
            let book = request.events.clone().unwrap_or_default();
            let stream = book.cover.clone().unwrap_or_default();
            let mut db = self.db();
            db.handed
                .extend(book.pages.iter().map(EventPage::plain_sequence));
            if db.broken {
                return Err(CodedError::bug("toy-view-down", []));
            }
            let held = db.positions.get(&row(&stream)).map(|(_, at)| *at);
            let fresh: Vec<&EventPage> = (book.pages.iter())
                .filter(|page| held.is_none_or(|held| page.plain_sequence() > held))
                .collect();
            let fails = |page: &&EventPage| Some(page.plain_sequence()) == db.fails_on;
            if fresh.iter().any(fails) {
                return Err(CodedError::bug("toy-view-refused", []));
            }
            if let Some(crash) = db.crash_before_commit {
                if fresh.iter().any(|page| page.plain_sequence() == crash) {
                    db.crash_before_commit = None;
                    return Err(CodedError::retryable_bug(
                        crate::angzarr_router::error::RetryableStatus::Unavailable,
                        "toy-crashed-before-commit",
                        [],
                    ));
                }
            }
            let Some(next) = book.next_sequence.as_ref().map(|n| n.sequence) else {
                return Ok(cpb::ProjectResponse::default());
            };
            // One transaction: the view and the position, together. A purge's
            // tombstone drops the stream's rows (decision 14.172, for owner
            // review: the tombstone is the notice).
            let view = db.view.entry(row(&stream)).or_default();
            for page in fresh {
                match angzarr_ports::tombstone::is(page) {
                    true => view.clear(),
                    false => view.push(page.plain_sequence()),
                }
            }
            let last = next.checked_sub(1).max(held);
            if let Some(last) = last {
                db.positions.insert(row(&stream), (stream.clone(), last));
            }
            Ok(cpb::ProjectResponse::default())
        })
    }
}

/// A sequencing fault `reason` a self-positioned projector answers about
/// `stream` (decision 14.172 as amended): FAILED_PRECONDITION, `expected`
/// and the other next sequence (`actual`, or `found`) its args.
fn sequencing(
    reason: crate::angzarr_router::error::AngzarrReason,
    stream: &Cover,
    expected: u64,
    (other, at): (&str, u64),
) -> CodedError {
    CodedError {
        errors: Vec::new(),
        key: reason.as_str_name().to_string(),
        args: [
            ("component".to_string(), VIEW.to_string()),
            ("stream".to_string(), crate::error::cover_text(stream)),
            ("expected".to_string(), expected.to_string()),
            (other.to_string(), at.to_string()),
        ]
        .into_iter()
        .collect(),
        code: crate::angzarr_router::error::Code::FailedPrecondition,
    }
}

impl crate::toys::Named for Viewed {
    fn name(&self) -> &str {
        VIEW
    }

    fn keeps_position(&self) -> bool {
        true
    }
}

/// A projector keeping no position of its own: the store tracks it.
#[derive(Clone)]
struct Plain;

impl crate::angzarr_router::cpb::ProjectorService for Plain {
    fn project<'a>(
        &'a self,
        _: &'a cpb::ProjectRequest,
        _deadline: Deadline,
    ) -> BoxFuture<'a, Result<cpb::ProjectResponse, CodedError>> {
        Box::pin(async move { Ok(cpb::ProjectResponse::default()) })
    }
}

impl crate::toys::Named for Plain {
    fn name(&self) -> &str {
        "projector-account-plain"
    }
}

/// The toys' registry with `projector` registered over the account.
pub(crate) fn viewing(projector: &Viewed) -> Registry {
    let mut registry = registry();
    registry
        .handler_projector(&["account"], projector.clone())
        .unwrap();
    registry
}

/// `book` handled through `registry` over `store` at `seconds`, on a
/// driven bus.
pub(crate) fn handled(
    store: &impl crate::toys::Fed,
    registry: &Arc<Registry>,
    book: CommandBook,
    seconds: i64,
) {
    let log = Arc::new(MemoryDeadLetters::new());
    let handled = crate::Driven::new(Kernel::new(
        Settings::new(registry.clone()).log_with(log.clone()),
    ))
    .handle::<Account, _>(store, book, &at(seconds))
    .ready();
    let _answered = handled;
}

/// Account 1's command `n`: its opening for 1, a deposit after.
pub(crate) fn nth(n: u128) -> CommandBook {
    let payload = match n {
        1 => AccountCmd::Open,
        _ => AccountCmd::Deposit(n as i64),
    };
    command(cover("account", 1), payload.to_any()).id(n)
}

/// Why: where a projector is on a stream is read once per hand, by the
/// bus deciding what to hand, and passed down with the item, and read back
/// once after it answers handled (decision 14.172 as amended: a mark its
/// commit did not move is reported); a third read in the dispatch adds a
/// database round trip per event per projector. Three calls on account 1,
/// each driven: three events handed, two asks each.
#[test]
fn a_driven_hand_asks_a_self_positioned_projector_where_it_is_once_and_reads_it_back() {
    let store = MemoryStore::new();
    let viewed = Viewed::default();
    let ours = Arc::new(viewing(&viewed));
    for n in 1..=3 {
        handled(&store, &ours, nth(n), n as i64);
    }
    assert_eq!(viewed.handed(), [0, 1, 2], "each event handed once");
    assert_eq!(viewed.db().asked, 6, "one ask per hand, one read back");
}

/// Why (decision 14.172): a projector that keeps its own position commits
/// it with its view; a second copy in the store would disagree with it
/// after any crash between the two commits, so none is written.
#[test]
fn a_self_positioned_projector_has_no_position_written_for_it() {
    let store = MemoryStore::new();
    let viewed = Viewed::default();
    let ours = Arc::new(viewing(&viewed));
    handled(&store, &ours, nth(1), 1);
    handled(&store, &ours, nth(2), 2);
    let stream = cover("account", 1);
    assert_eq!(viewed.view(&stream), [0, 1]);
    assert_eq!(viewed.holds(&stream), Some(1), "its own position");
    assert_eq!(position(&store, VIEW, &stream), 0, "none in the store");
}

/// Why (decision 14.172): an error from the projector means its position
/// did not move. A crash between being handed a book and committing it
/// leaves the book owed, so the stream's next event hands it again first,
/// and the view reflects each event once.
#[test]
fn a_book_whose_view_did_not_commit_is_handed_again_and_applied_once() {
    let store = MemoryStore::new();
    let viewed = Viewed::default();
    let ours = Arc::new(viewing(&viewed));
    handled(&store, &ours, nth(1), 1);
    viewed.db().crash_before_commit = Some(1);
    handled(&store, &ours, nth(2), 2);
    let stream = cover("account", 1);
    assert_eq!(
        viewed.holds(&stream),
        Some(0),
        "the crash committed nothing"
    );
    handled(&store, &ours, nth(3), 3);
    assert_eq!(viewed.view(&stream), [0, 1, 2], "each once, in order");
    assert_eq!(viewed.holds(&stream), Some(2));
    assert_eq!(position(&store, VIEW, &stream), 0, "none in the store");
}

/// Why (decision 14.172): the runtime keeps no position of its own for it,
/// so where to start is the projector's answer: a projector that already
/// applied part of a stream (its database outlives the process) is handed
/// only what follows, and a stream it never saw from its start.
#[test]
fn a_self_positioned_projector_is_handed_from_its_answered_position() {
    let store = MemoryStore::new();
    let without = Arc::new(registry());
    for n in 1..=3 {
        handled(&store, &without, nth(n), n as i64);
    }
    let stream = cover("account", 1);
    let viewed = Viewed::default().applied(&stream, &[0, 1]);
    let ours = Arc::new(viewing(&viewed));
    handled(&store, &ours, nth(4), 4);
    assert_eq!(viewed.handed(), [2, 3], "handed from its answer, 2");
    assert_eq!(viewed.view(&stream), [0, 1, 2, 3]);
    assert_eq!(position(&store, VIEW, &stream), 0, "none in the store");
}

/// Owner review (decision 14.172, the store's identity): a projector
/// holding positions of another store's history (here stamped with an
/// identity no store made), asked under this store's identity, clears its
/// view and positions and is handed the stream from 0. Guards a runtime
/// that asks without the identity, so that a projector carried across a
/// replaced store (a fresh one, an import) answers "applied to 40" of a
/// history that now holds other events, and silently skips them.
#[tokio::test]
async fn a_projector_of_another_stores_history_clears_itself_and_is_handed_all() {
    let store = angzarr_store_sqlite::SqliteStore::over(
        angzarr_store_sqlite::connect::in_memory(&Default::default())
            .await
            .unwrap(),
    );
    let without = Arc::new(registry());
    let kernel = crate::Driven::new(Kernel::new(Settings::new(without.clone())));
    for n in 1..=2 {
        let sampled = at(n as i64);
        (kernel.handle::<Account, _>(&store, nth(n), &sampled))
            .await
            .unwrap();
    }
    let stream = cover("account", 1);
    let viewed = Viewed::default().applied(&stream, &[0, 1, 2, 3, 4]);
    viewed.db().stamped = Some(vec![9; 16]);
    let ours = Arc::new(viewing(&viewed));
    let (kernel, sampled) = (
        crate::Driven::new(Kernel::new(Settings::new(ours.clone()))),
        at(3),
    );
    (kernel.handle::<Account, _>(&store, nth(3), &sampled))
        .await
        .unwrap();
    assert_eq!(
        viewed.view(&stream),
        [0, 1, 2],
        "cleared, then handed from 0"
    );
    let identity = store.identity().await.unwrap().unwrap();
    assert_eq!(viewed.db().stamped, Some(identity.as_bytes().to_vec()));
}

/// Owner review (decision 14.172, a purge's notice): a purge's tombstone
/// is handed to a self-positioned projector as any event is, from its
/// answered position, so it drops the stream's rows and records the
/// tombstone's sequence in one commit; nothing is written for it in the
/// store. Guards a purge that announces through angzarr's own position (a
/// projector keeping its own would be handed nothing, or the tombstone
/// with a position written for it), leaving the purged rows in its view.
#[cfg(feature = "purge")]
#[test]
fn a_purges_tombstone_drops_a_self_positioned_projectors_rows() {
    let store = MemoryStore::new();
    let stream = cover("account", 1);
    let viewed = Viewed::default();
    let ours = Arc::new(viewing(&viewed));
    for n in 1..=3 {
        handled(&store, &ours, nth(n), n as i64);
    }
    assert_eq!(viewed.view(&stream), [0, 1, 2]);
    let kernel = crate::Driven::new(Kernel::new(Settings::new(ours.clone())));
    let sampled = at(10);
    let purged = kernel.purge(&store, crate::toys::sref(&stream), 3, &sampled);
    assert_eq!(purged.ready().unwrap(), 3);
    assert!(viewed.view(&stream).is_empty(), "its rows dropped");
    assert_eq!(viewed.holds(&stream), Some(3), "the tombstone recorded");
    assert_eq!(position(&store, VIEW, &stream), 0, "none in the store");
}

/// Owner review (decision 14.172, a rebuild that clears): a catch-up from
/// the start tells a self-positioned projector to clear the stream, under
/// the store's identity, before anything is handed, then hands it from 0;
/// its view rebuilt whole. Guards a "replay from 0" that only redelivers:
/// the projector, ignoring what it holds, would change nothing.
#[test]
fn a_catch_up_from_the_start_clears_a_self_positioned_projector_first() {
    let store = MemoryStore::new();
    let stream = cover("account", 1);
    let viewed = Viewed::default();
    let ours = Arc::new(viewing(&viewed));
    for n in 1..=3 {
        handled(&store, &ours, nth(n), n as i64);
    }
    viewed.db().view.insert(row(&stream), vec![99]);
    let kernel = Kernel::new(Settings::new(ours.clone()));
    let scope = crate::toys::Scope::Stream(stream.clone());
    let caught = kernel
        .catch_up_from_start(&store, VIEW, scope, &at(30))
        .ready();
    let answered: Vec<_> = caught
        .unwrap()
        .iter()
        .map(|c| (c.from_position, c.position))
        .collect();
    assert_eq!(answered, [(None, seq(3))], "from 0 to the head");
    assert_eq!(
        viewed.db().cleared,
        [Some(vec![row(&stream)])],
        "the stream, cleared"
    );
    assert_eq!(viewed.view(&stream), [0, 1, 2], "rebuilt whole");
}

/// A catch-up from the start of a handler whose positions angzarr keeps is
/// refused INVALID_ARGUMENT, field `from_start`, nothing handed: angzarr
/// never moves its own positions back. Guards a rebuild that rewinds a
/// store-tracked handler and hands a policy its history twice.
#[test]
fn a_catch_up_from_the_start_of_a_tracked_handler_is_refused() {
    let store = MemoryStore::new();
    let mut ours = registry();
    ours.handler_projector(&["account"], Plain).unwrap();
    let ours = Arc::new(ours);
    handled(&store, &ours, nth(1), 1);
    let kernel = Kernel::new(Settings::new(ours.clone()));
    let scope = crate::toys::every_behind();
    let plain = "projector-account-plain";
    let refused = kernel
        .catch_up_from_start(&store, plain, scope, &at(30))
        .ready();
    let refused = refused.unwrap_err();
    assert_eq!(
        refused,
        crate::CatchUpError::RequestInvalid {
            field: "from_start"
        }
    );
    assert_eq!(
        position(&store, plain, &cover("account", 1)),
        1,
        "not moved back"
    );
}

/// A catch-up hands a self-positioned projector each behind stream from
/// the position it answers, finds it behind by asking it (the store holds
/// no position for it), and answers its position as it ended by asking it
/// again; nothing is written under its name. Guards a catch-up that reads
/// the store's position, which for this projector is always none, and so
/// hands it the stream from 0 and reports it at 0.
#[test]
fn a_catch_up_hands_a_self_positioned_projector_from_its_answer() {
    let store = MemoryStore::new();
    let without = Arc::new(registry());
    for n in 1..=3 {
        handled(&store, &without, nth(n), n as i64);
    }
    let stream = cover("account", 1);
    let viewed = Viewed::default().applied(&stream, &[0, 1]);
    let ours = Arc::new(viewing(&viewed));
    let kernel = Kernel::new(Settings::new(ours.clone()));
    let behind = kernel.behind_streams(&store, VIEW, None).ready().unwrap();
    let found: Vec<_> = behind
        .iter()
        .map(|b| (b.position, b.next_sequence))
        .collect();
    assert_eq!(found, [(seq(2), seq(3))], "behind by what it answers");
    let scope = crate::toys::every_behind();
    let caught = kernel
        .catch_up(&store, VIEW, scope, &at(30))
        .ready()
        .unwrap();
    let answered: Vec<_> = caught
        .iter()
        .map(|c| (c.from_position, c.position))
        .collect();
    assert_eq!(answered, [(seq(2), seq(3))]);
    assert_eq!(viewed.handed(), [2], "handed from its answer");
    assert_eq!(position(&store, VIEW, &stream), 0, "none in the store");
}

/// A catch-up of a self-positioned projector that cannot say where it is
/// is refused under ANGZARR_REASON_PROJECTOR_POSITION_UNANSWERED, its own
/// failure the cause, and hands nothing. Guards a catch-up that takes the
/// silence for "never seen" and hands every stream from 0.
#[test]
fn a_catch_up_of_a_projector_that_cannot_answer_is_refused() {
    let store = MemoryStore::new();
    handled(&store, &Arc::new(registry()), nth(1), 1);
    let viewed = Viewed::default();
    viewed.db().closed = true;
    let ours = Arc::new(viewing(&viewed));
    let kernel = Kernel::new(Settings::new(ours.clone()));
    let scope = crate::toys::Scope::Stream(cover("account", 1));
    let refused = kernel
        .catch_up(&store, VIEW, scope, &at(30))
        .ready()
        .unwrap_err();
    let code = coded_diagnostic::Diagnostic::code(&refused);
    assert_eq!(code, "ANGZARR_REASON_PROJECTOR_POSITION_UNANSWERED");
    assert!(viewed.handed().is_empty(), "nothing handed");
}

/// Why (decision 14.172): a projector that cannot say where it is (its
/// database will not open) is handed nothing: read as "never seen", it
/// would fold the stream from 0 over a view that already holds it. The
/// command's call is not its failure; once it answers, it is handed from
/// its answer.
#[test]
fn a_projector_that_cannot_answer_is_handed_nothing_until_it_does() {
    let store = MemoryStore::new();
    let stream = cover("account", 1);
    let viewed = Viewed::default();
    let ours = Arc::new(viewing(&viewed));
    handled(&store, &ours, nth(1), 1);
    viewed.db().closed = true;
    handled(&store, &ours, nth(2), 2);
    assert_eq!(viewed.view(&stream), [0], "nothing handed while closed");
    viewed.db().closed = false;
    handled(&store, &ours, nth(3), 3);
    assert_eq!(viewed.view(&stream), [0, 1, 2], "from its answer once open");
}

/// Why (decision 14.172 as amended): a sequencing fault a self-positioned
/// projector answers is the store's own fault of that kind, so the bus
/// handles it as it handles its own (a move at or past the mark covers a
/// record; any other leaves the stream owed, reported under its kind).
/// Read as a failure to list, it was a transient failure retried for
/// ever, its kind lost. A listing names its stream in the `stream` arg.
#[test]
fn a_sequencing_fault_a_projector_answers_is_the_stores_own_of_that_kind() {
    use crate::angzarr_router::error::AngzarrReason;
    use angzarr_bus::Positions as _;
    let stream = cover("account", 1);
    let cases = [
        (
            AngzarrReason::PositionMoved,
            ("actual", 5),
            StoreError::position_moved(VIEW, stream.clone(), 2, 5),
        ),
        (
            AngzarrReason::PositionDiscontinuous,
            ("found", 4),
            StoreError::discontinuous(stream.clone(), 2, 4),
        ),
        (
            AngzarrReason::PositionConflict,
            ("actual", 3),
            StoreError::conflict(stream.clone(), 2, 3),
        ),
    ];
    for (reason, other, own) in cases {
        let viewed = Viewed::default();
        viewed.db().fault = Some(sequencing(reason, &stream, 2, other));
        let kept = super::KeptPositions::of(crate::toys::held(viewed)).expect("it keeps its own");
        let asked = kept.mark(VIEW, &stream).ready();
        assert_eq!(asked, Err(own.clone()), "{reason:?}, asked of its stream");
        let listed = kept.marks(VIEW).ready();
        assert_eq!(listed, Err(own), "{reason:?}, in a listing");
    }
}

/// Why (decision 14.172 as amended): a catch-up's ask that meets a
/// sequencing fault answers the store's own fault of that kind, never
/// ANGZARR_REASON_PROJECTOR_POSITION_UNANSWERED: the projector answered,
/// and what it said is a fault in the sequence, not its silence.
#[test]
fn a_catch_up_ask_meeting_a_sequencing_fault_answers_it_as_the_stores_own() {
    let stream = cover("account", 1);
    let viewed = Viewed::default();
    let reason = crate::angzarr_router::error::AngzarrReason::PositionDiscontinuous;
    viewed.db().fault = Some(sequencing(reason, &stream, 2, ("found", 4)));
    let asked = super::next_of(VIEW, (&viewed, None), &stream).ready();
    let own = StoreError::discontinuous(stream, 2, 4);
    assert!(
        matches!(&asked, Err(KernelError::Store(error)) if *error == own),
        "{asked:?}"
    );
}

/// Why (decision 14.172): a projector's silence is a failure under its own
/// key, with the projector named and its own failure the cause, so an
/// operator can tell it from a store's.
#[test]
fn an_unanswered_position_is_coded_under_its_key() {
    let closed = Viewed::default();
    closed.db().closed = true;
    let asked = super::next_of(VIEW, (&closed, None), &cover("account", 1)).ready();
    let error = asked.expect_err("a closed database answers nothing");
    assert!(
        matches!(error, KernelError::PositionUnanswered { .. }),
        "{error:?}"
    );
    let coded = error.as_coded().expect("a spec key");
    assert_eq!(coded.key, "ANGZARR_REASON_PROJECTOR_POSITION_UNANSWERED");
    assert_eq!(coded.args.get("component").map(String::as_str), Some(VIEW));
    assert!(coded.args.contains_key("cause"), "{:?}", coded.args);
}

/// Why (decision 14.172, and the Captain's ruling that a projector past an
/// event is never handed it again): a resend of the same command, its
/// self-positioned projector named, asks the projector where it is and,
/// told it is past the command's events, hands it nothing: they are
/// viewed once.
#[test]
fn a_resend_hands_a_self_positioned_projector_past_the_book_nothing() {
    let store = MemoryStore::new();
    let viewed = Viewed::default();
    let ours = Arc::new(viewing(&viewed));
    handled(&store, &ours, nth(1), 1);
    let log = Arc::new(MemoryDeadLetters::new());
    let kernel = Kernel::new(
        Settings::new(ours.clone())
            .log_with(log.clone())
            .on_retryable(no_retries()),
    );
    for _ in 0..2 {
        let synced = kernel
            .handle_sync(&store, nth(2), &[VIEW.to_string()], &at(2))
            .ready();
        synced.expect("projected");
    }
    let stream = cover("account", 1);
    assert_eq!(viewed.view(&stream), [0, 1], "once");
}

/// Why (decision 14.172): on a bus, a serve reads a self-positioned
/// projector's marks from the projector, never the store, and writes none
/// after it answers.
#[tokio::test]
async fn a_bus_serves_a_self_positioned_projector_from_its_own_marks() {
    let registry = Arc::new(registry());
    let store = MemoryStore::new();
    for n in 1..=3 {
        handled(&store, &registry, nth(n), n as i64);
    }
    let stream = cover("account", 1);
    let viewed = Viewed::default().applied(&stream, &[0, 1]);
    let kernel = Kernel::new(Settings::new(registry.clone()).on_retryable(no_retries()));
    let every = std::time::Duration::from_secs(3600);
    let host = Host::new(
        &store,
        &kernel,
        &Never,
        every,
        angzarr_bus::Following::FullScan,
    );
    let mut bus = Bus::new(host.pushed_by(&store));
    let projector = crate::toys::held(viewed.clone());
    let credit = angzarr_bus::Credit::new(std::num::NonZeroUsize::new(1).unwrap());
    let scope = angzarr_bus::Scope::aggregate("account");
    (bus.subscribe(angzarr_bus::Subscription::projector(
        scope, credit, projector,
    )))
    .unwrap();
    let hub = bus.standing();
    let scope = angzarr_bus::Scope::aggregate("account");
    let subscriptions = vec![(VIEW, &scope)];
    let drained = angzarr_bus::contract::drain_to_heads(&store, &hub, &subscriptions);
    let (stop, mut watching) = drained.await.unwrap();
    let report = move |report: &angzarr_bus::Report<'_>| watching(report);
    bus.serve(stop, report).await.expect("served");
    assert_eq!(viewed.handed(), [2], "handed from its own mark, 2");
    assert_eq!(viewed.view(&stream), [0, 1, 2]);
    assert_eq!(position(&store, VIEW, &stream), 0, "none in the store");
}

/// Why (decision 14.172): the opt-in is the projector's alone; one that
/// keeps no position of its own is tracked by the store exactly as before.
#[test]
fn a_projector_keeping_no_position_of_its_own_is_tracked_by_the_store() {
    let store = MemoryStore::new();
    let mut ours = registry();
    ours.handler_projector(&["account"], Plain).unwrap();
    let ours = Arc::new(ours);
    handled(&store, &ours, nth(1), 1);
    handled(&store, &ours, nth(2), 2);
    assert_eq!(
        position(&store, "projector-account-plain", &cover("account", 1)),
        2
    );
}

/// A wait that never ends: the bus's poll never fires in these tests.
struct Never;

impl crate::Time for Never {
    fn now(&self) -> crate::angzarr_ports::UnixTime {
        crate::angzarr_ports::UnixTime::EPOCH
    }

    fn sleep(&self, _: std::time::Duration) -> crate::angzarr_ports::BoxFuture<'_, ()> {
        Box::pin(std::future::pending())
    }

    fn draw(&self) -> f64 {
        0.0
    }
}

/// Why (decisions 14.171 and 14.172): a registry's projector is fed by the
/// kernel's bus, driven after each call (an App with no bus) or served.
/// Either way a self-positioned projector is asked, and nothing is
/// written under its name: guards a bus that tracks the registry's
/// projector in the store because the handle it lends the bus hides the
/// projector's keeper.
#[tokio::test]
async fn a_self_positioned_registry_projector_keeps_its_own_position_driven_or_served() {
    for served in [false, true] {
        let store = MemoryStore::new();
        let viewed = Viewed::default();
        let ours = Arc::new(viewing(&viewed));
        let log = Arc::new(MemoryDeadLetters::new());
        let kernel = Kernel::new(
            Settings::new(ours.clone())
                .log_with(log.clone())
                .on_retryable(no_retries()),
        );
        let driven = match served {
            false => crate::Driven::new(kernel),
            true => crate::Driven::serving(kernel),
        };
        for n in 1..=2 {
            let answered = driven
                .handle::<Account, _>(&store, nth(n), &at(n as i64))
                .await;
            assert!(answered.is_ok(), "{answered:?}");
        }
        let stream = cover("account", 1);
        assert_eq!(viewed.view(&stream), [0, 1], "served: {served}");
        assert_eq!(viewed.holds(&stream), Some(1), "its own position");
        assert_eq!(position(&store, VIEW, &stream), 0, "none in the store");
    }
}

/// Why (decision 14.172 as amended): SKIP moves a handler past the event
/// it failed on. A self-positioned projector's position is its own, so
/// the runtime tells it so (Advance, from the position it read); recording
/// nothing, it was handed the failed event again at its next ask, the SKIP
/// undone and a second letter kept.
#[tokio::test]
async fn skip_advances_a_self_positioned_projector_past_the_event_it_failed_on() {
    let store = MemoryStore::new();
    let viewed = Viewed::default();
    viewed.db().fails_on = Some(1);
    let ours = Arc::new(viewing(&viewed));
    let log = Arc::new(MemoryDeadLetters::new());
    let kernel = Kernel::new(
        Settings::new(ours.clone())
            .log_with(log.clone())
            .on_retryable(no_retries())
            .on_handler_failure(crate::OnHandlerFailure::Skip),
    );
    let driven = crate::Driven::serving(kernel);
    for n in 1..=3 {
        let answered = driven
            .handle::<Account, _>(&store, nth(n), &at(n as i64))
            .await;
        assert!(answered.is_ok(), "{answered:?}");
    }
    let stream = cover("account", 1);
    assert_eq!(
        viewed.db().advanced,
        [(1, Some(0))],
        "told to move past 1 from 0, and past nothing it handled"
    );
    assert_eq!(viewed.handed(), [0, 1, 2], "1 handed once");
    assert_eq!(viewed.view(&stream), [0, 2], "1 passed, its view unchanged");
    assert_eq!(viewed.holds(&stream), Some(2));
    assert_eq!(position(&store, VIEW, &stream), 0, "none in the store");
}

/// Why (decision 14.172 as amended; dlq-admin.md): deleting the letter that
/// parks a stream moves the stream past the letter without handing its
/// events. A self-positioned projector's position is its own, so the
/// runtime tells it so (Advance) before the letter goes; writing no mark
/// for it, the release caught it up from its own answer, below the
/// letter, and handed the deleted event again.
#[test]
fn a_dead_letter_delete_advances_a_self_positioned_projector_past_its_letter() {
    let store = MemoryStore::new();
    let viewed = Viewed::default();
    let ours = Arc::new(viewing(&viewed));
    let log = Arc::new(MemoryDeadLetters::new());
    let memory: Arc<crate::RuntimeMemory> = Arc::default();
    let kernel = || {
        Kernel::new(
            Settings::new(ours.clone())
                .log_with(log.clone())
                .on_retryable(no_retries())
                .on_handler_failure(crate::OnHandlerFailure::Park),
        )
        .remember_in(Arc::clone(&memory))
    };
    handled(&store, &ours, nth(1), 1);
    viewed.db().fails_on = Some(1);
    let served = crate::Driven::serving(kernel());
    for n in 2..=3 {
        let _answered = (served.handle::<Account, _>(&store, nth(n), &at(n as i64))).ready();
    }
    let kept = (kernel().list_dead_letters(&store, None, usize::MAX))
        .ready()
        .unwrap();
    let [letter] = kept.as_slice() else {
        panic!("one letter parks it: {kept:?}");
    };
    let id = angzarr_ports::LetterId(letter.id as u64);
    let deleted = (kernel().delete_dead_letter(&store, id, &at(50))).ready();
    assert_eq!(deleted.expect("deleted"), crate::toys::removed());
    let stream = cover("account", 1);
    assert_eq!(
        viewed.db().advanced,
        [(1, Some(0))],
        "told to move past 1 from 0, and past nothing it handled"
    );
    assert_eq!(viewed.handed(), [0, 1, 2], "the deleted event never again");
    assert_eq!(viewed.view(&stream), [0, 2], "1 passed, its view unchanged");
    assert_eq!(viewed.holds(&stream), Some(2));
}

/// Why (decision 14.172): a projector declared to keep its position that
/// left out the call saying where it is never answers, however often it is
/// asked: its bug, naming the call to write, not an outage to wait out.
#[test]
fn a_position_call_left_out_is_a_fatal_bug_naming_the_call() {
    let asked = super::next_of(VIEW, (&Plain, None), &cover("account", 1)).ready();
    let error = asked.expect_err("it has no Positions");
    assert_eq!(error.recovery(), crate::Recovery::Bug, "{error}");
    let KernelError::Router(coded) = &error else {
        panic!("the projector's own error, not {error}");
    };
    assert_eq!(
        coded.args.get("cause.call").map(String::as_str),
        Some("io.angzarr.component.v1.ProjectorService/Positions"),
        "{coded}"
    );
}

/// A projector declared to keep its position that answers none of the calls
/// about it.
#[derive(Clone)]
struct Silent;

impl ProjectorService for Silent {
    fn project<'a>(
        &'a self,
        _: &'a cpb::ProjectRequest,
        _: Deadline,
    ) -> BoxFuture<'a, Result<cpb::ProjectResponse, CodedError>> {
        Box::pin(std::future::ready(Ok(cpb::ProjectResponse::default())))
    }
}

impl crate::toys::Named for Silent {
    fn name(&self) -> &str {
        VIEW
    }

    fn keeps_position(&self) -> bool {
        true
    }
}

/// Why (decision 14.172): an operator who lists, catches up or rebuilds a
/// projector without the call each needs is told that it is a bug and
/// which call to write, not to try again.
#[test]
fn an_operator_is_told_which_position_call_is_left_out() {
    let store = MemoryStore::new();
    handled(&store, &Arc::new(registry()), nth(1), 1);
    let mut silent = registry();
    silent.handler_projector(&["account"], Silent).unwrap();
    let kernel = Kernel::new(Settings::new(Arc::new(silent)));
    let stream = || crate::toys::Scope::Stream(cover("account", 1));
    let refused = [
        kernel.behind_streams(&store, VIEW, None).ready().err(),
        (kernel.catch_up(&store, VIEW, stream(), &at(30)))
            .ready()
            .err(),
        (kernel.catch_up_from_start(&store, VIEW, stream(), &at(30)))
            .ready()
            .err(),
    ];
    let missing = |call: &str| {
        Some(crate::CatchUpError::PositionCallMissing {
            cause: coded_diagnostic::Report::of(&super::PositionCallMissing {
                call: call.to_string(),
            }),
        })
    };
    let calls = [
        cpb::projector_service_calls::POSITIONS,
        cpb::projector_service_calls::POSITIONS,
        cpb::projector_service_calls::CLEAR,
    ];
    assert_eq!(refused, calls.map(missing));
    for error in refused.iter().flatten() {
        use crate::angzarr_router::error::Code::Internal;
        assert_eq!(error.status(), Internal);
    }
}

/// Why: a bus reads a self-positioned projector's marks through its
/// tracker, which answers a store's errors alone. One that cannot list them
/// because the call is left out says so in the error's cause, not that its
/// listing failed.
#[test]
fn a_tracker_names_the_position_call_left_out() {
    let call = cpb::projector_service_calls::LIST_POSITIONS;
    let faulted = super::faulted(VIEW, None, &CodedError::missing(call));
    let cause = angzarr_ports::Cause::new(
        "angzarr-embedded-position-call-missing",
        [("call", angzarr_ports::Arg::Str(call.to_string()))],
    );
    assert_eq!(faulted, StoreError::transient(cause));
}

/// Every path the runtime moves a self-positioned projector on, run with
/// the store's positions for it forbidden.
#[path = "kept_off.test.rs"]
mod off;

//! The dead-letter admin in process (dlq-admin.md): each call's answer,
//! and what a delete or a replay releases. A projector
//! failing on account 1 under PARK (or HALT) is the letter that holds its
//! handler.

use crate::angzarr_router::send::BoxFuture;
use crate::Settings;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering::SeqCst};
use std::sync::{Arc, Mutex};

use crate::angzarr_router::cpb;
use crate::angzarr_router::error::CodedError;
use crate::toys::prelude::*;
use crate::toys::{
    at, command, cover, ledger_root, no_retries, opened, registry, Account, AccountCmd,
    Declares as _, Edit as _,
};
use crate::v1::angzarr_dead_letter::Payload as Letter;
use crate::v1::{CommandBook, EventBook};
use crate::{
    DeadLetterStore, DlqAdminError, Kernel, MemoryDeadLetters, OnHandlerFailure, Payload as _,
    Registry, RuntimeMemory,
};
use angzarr_coordinator_base::WireDiagnosticExt as _;
use angzarr_ports::faulty::{At, Fault, FaultyStore};
use angzarr_ports::{DeadLetter, DeadLetterAt, KeptLetter, LetterId, ReplayOutcome};
use angzarr_proto_transport_distributed::v1::dead_letter_replay::Why as ReplayWhy;
use angzarr_proto_transport_distributed::v1::{
    DeadLetterReplay, ReplayDeadLetterResponse, ReplayOutcome as WireOutcome, StoredDeadLetter,
};

use super::*;

/// A projector, "summary", failing every book of the streams it is told
/// to with its bug, and keeping the sequences of the others it projects.
#[derive(Clone, Default)]
struct Fails {
    failing: Arc<Mutex<Vec<Cover>>>,
    seen: Arc<Mutex<Vec<(Cover, u64)>>>,
    /// The code of its bug: "toy-view-down" unless set.
    code: Arc<Mutex<Option<&'static str>>>,
}

impl Fails {
    fn on(stream: Cover) -> Fails {
        let fails = Fails::default();
        fails.failing.lock().unwrap().push(stream);
        fails
    }

    /// Fails with the bug `code` from now on.
    fn failing_with(&self, code: &'static str) {
        *self.code.lock().unwrap() = Some(code);
    }

    /// Fails nothing from now on: its business code fixed.
    fn mended(&self) {
        self.failing.lock().unwrap().clear();
    }

    /// The sequences of `stream` it projected, in order.
    fn seen_on(&self, stream: &Cover) -> Vec<u64> {
        (self.seen.lock().unwrap().iter())
            .filter(|(s, _)| s == stream)
            .map(|(_, at)| *at)
            .collect()
    }
}

impl crate::angzarr_router::cpb::ProjectorService for Fails {
    fn project<'a>(
        &'a self,
        request: &'a cpb::ProjectRequest,
        _deadline: Deadline,
    ) -> BoxFuture<'a, Result<cpb::ProjectResponse, CodedError>> {
        Box::pin(async move {
            let book = request.events.clone().unwrap_or_default();
            let stream = book.cover.clone().unwrap_or_default();
            if self.failing.lock().unwrap().contains(&stream) {
                let code = self.code.lock().unwrap().unwrap_or("toy-view-down");
                return Err(CodedError::bug(code, []));
            }
            let mut seen = self.seen.lock().unwrap();
            for page in &book.pages {
                seen.push((stream.clone(), page.plain_sequence()));
            }
            Ok(cpb::ProjectResponse::default())
        })
    }
}

impl crate::toys::Named for Fails {
    fn name(&self) -> &str {
        "summary"
    }
}

/// Account `n`'s deposit of `cents`, its command id `id`.
fn deposit(n: u128, cents: i64, id: u128) -> CommandBook {
    command(cover("account", n), AccountCmd::Deposit(cents).to_any()).id(id)
}

/// The registry with `projector` registered for the accounts.
fn with(projector: &Fails) -> Registry {
    let mut registry = registry();
    registry
        .handler_projector(&["account"], projector.clone())
        .unwrap();
    registry
}

/// What a scenario holds: the projector, the store, and the runtime's
/// memory its kernels share.
struct Parked {
    projector: Fails,
    registry: Arc<Registry>,
    store: MemoryStore,
    memory: Arc<RuntimeMemory>,
    log: Arc<MemoryDeadLetters>,
    setting: OnHandlerFailure,
}

impl Parked {
    /// Accounts 1 and 2 opened (sequences 0 and 1, before the projector
    /// is watched), each handed a deposit (sequence 2), then account 1 a
    /// second (sequence 3), the projector failing every book of account 1
    /// under `setting`: under PARK, account 1 parked at 0 by one letter.
    fn new(setting: OnHandlerFailure) -> Parked {
        let projector = Fails::on(cover("account", 1));
        let parked = Parked {
            registry: Arc::new(with(&projector)),
            projector,
            store: MemoryStore::new(),
            memory: Arc::default(),
            log: Arc::new(MemoryDeadLetters::new()),
            setting,
        };
        let plain = Arc::new(registry());
        opened(&parked.store, &plain, 1, 0);
        opened(&parked.store, &plain, 2, 0);
        let kernel = parked.kernel();
        for (n, cents, id, t) in [(1, 5, 3, 20), (2, 5, 3, 21), (1, 6, 4, 22)] {
            let _ =
                (kernel.handle::<Account, _>(&parked.store, deposit(n, cents, id), &at(t))).ready();
        }
        parked
    }

    /// A kernel as the application serving the
    /// projector runs it: its retries, setting and halts followed.
    fn kernel(&self) -> crate::testing::Attended {
        crate::testing::Attended::new(
            Kernel::new(
                Settings::new(self.registry.clone())
                    .log_with(self.log.clone())
                    .on_retryable(no_retries())
                    .on_handler_failure(self.setting),
            )
            .remember_in(Arc::clone(&self.memory)),
        )
    }

    /// Every letter the store keeps, as it keeps them.
    fn kept(&self) -> Vec<KeptLetter> {
        kept_in(&self.store)
    }

    /// The one letter kept: the projector's on account 1.
    fn letter(&self) -> KeptLetter {
        let kept = self.kept();
        let [letter] = kept.as_slice() else {
            panic!("one letter: {kept:?}");
        };
        letter.clone()
    }

    fn position(&self, n: u128) -> u64 {
        position(&self.store, "summary", &cover("account", n))
    }
}

/// dlq-admin.md, delete: a parked stream moves past its letter without
/// the event, and what waited behind it runs; deleting again is no entry,
/// never a failure (C-0804, C-1160's delete). Guards a delete that leaves
/// the stream parked, hands the deleted events, or fails the second call.
#[test]
fn a_delete_moves_the_parked_stream_past_its_letter_and_what_waited_runs() {
    let parked = Parked::new(OnHandlerFailure::Park);
    let letter = parked.letter();
    assert_eq!(parked.position(1), 0, "parked at the opening");
    parked.projector.mended();
    let deleted = (parked
        .kernel()
        .delete_dead_letter(&parked.store, letter.id, &at(30)))
    .ready()
    .unwrap();
    assert_eq!(deleted, crate::toys::removed());
    assert!(parked.kept().is_empty(), "the letter is gone");
    let past = letter_past(&letter);
    assert_eq!(
        parked.projector.seen_on(&cover("account", 1)),
        (past..4).collect::<Vec<_>>(),
        "the letter's events never handed; what waited behind them is"
    );
    assert_eq!(parked.position(1), 4);
    let again = (parked
        .kernel()
        .delete_dead_letter(&parked.store, letter.id, &at(31)))
    .ready()
    .unwrap();
    assert_eq!(again, crate::toys::no_entry());
}

/// A second letter of the projector's on account 1, keyed by a command id,
/// written into account 1's park mark beside the first: the stream parked
/// by two letters (decision 14.168: a mark is a set of letters).
fn second_park(parked: &Parked) -> LetterId {
    parking_beside(&parked.store, "summary", &parked.letter())
}

/// `first`, a letter of `owner`'s that parks its stream, kept once more under
/// a command id, parking the stream beside it: its id.
fn parking_beside(store: &MemoryStore, owner: &str, first: &KeptLetter) -> LetterId {
    let account = first.letter.stream.clone();
    let mut letter = first.letter.clone();
    letter.at = DeadLetterAt::Command(angzarr_ports::Uuid::from_bytes([9; 16]));
    let parks = [angzarr_ports::Park {
        stream: angzarr_ports::StreamRef::try_from(&account).unwrap(),
        letter: 0,
    }];
    let letters = [letter];
    let write = Write {
        dead_letters: &letters,
        parks: &parks,
        ..Write::by(owner)
    };
    EventStore::write(store, write).ready().unwrap();
    let mark = DeadLetterStore::park_mark(store, owner, sref(&account));
    let mark = mark.ready().unwrap();
    assert_eq!(mark.len(), 2, "parked by both: {mark:?}");
    *mark.last().unwrap()
}

/// Decision 14.168 (event-receivers.md §2): a stream is released when its
/// park mark empties, and not before. Deleting one of two letters parking
/// account 1 hands nothing, the stream still parked by the other; deleting
/// the other releases it, and what waited runs at once, in order. Guards a
/// release read from the deleted letter alone, which hands the stream's
/// events while another letter still parks it.
#[test]
fn a_stream_parked_by_two_letters_is_released_when_its_mark_empties() {
    let parked = Parked::new(OnHandlerFailure::Park);
    let first = parked.letter();
    let second = second_park(&parked);
    parked.projector.mended();
    let kernel = parked.kernel();
    let deleted = (kernel.delete_dead_letter(&parked.store, first.id, &at(30))).ready();
    assert_eq!(deleted.unwrap(), crate::toys::removed());
    assert!(
        parked.projector.seen_on(&cover("account", 1)).is_empty(),
        "still parked by the second letter: nothing handed"
    );
    let deleted = (kernel.delete_dead_letter(&parked.store, second, &at(31))).ready();
    assert_eq!(deleted.unwrap(), crate::toys::removed());
    let past = letter_past(&first);
    assert_eq!(
        parked.projector.seen_on(&cover("account", 1)),
        (past..4).collect::<Vec<_>>(),
        "released: what waited handed at once, in order"
    );
    assert_eq!(parked.position(1), 4);
}

/// `diagnostic`'s args, each by name, its value as text.
fn texts(diagnostic: &dyn Diagnostic) -> Vec<(String, String)> {
    use crate::v1::diagnostic_arg::Value;
    (diagnostic.to_wire().typed_args.into_iter())
        .map(|arg| {
            let value = match arg.value {
                Some(Value::Text(text)) => text,
                Some(Value::Uint(n)) => n.to_string(),
                Some(Value::Int(n)) => n.to_string(),
                Some(Value::Nested(nested)) => nested.code,
                Some(Value::List(list)) => format!("{:?}", list.items),
                None => String::new(),
            };
            (arg.name, value)
        })
        .collect()
}

/// Every letter `store` keeps, in id order, as it keeps them: what a
/// test reads beside the admin's answers.
fn kept_in(store: &MemoryStore) -> Vec<KeptLetter> {
    (DeadLetterStore::kept_letters(store, None, usize::MAX))
        .ready()
        .unwrap()
}

/// The replay a ReplayDeadLetter answered, as recorded.
fn answered(response: Result<ReplayDeadLetterResponse, DlqAdminError>) -> DeadLetterReplay {
    (response.unwrap().replay).expect("the replay recorded")
}

/// The events `letter` holds.
fn letter_events(letter: &KeptLetter) -> &EventBook {
    let Some(Letter::RejectedEvents(book)) = &letter.letter.letter.payload else {
        panic!("events: {letter:?}");
    };
    book
}

/// The position just past what `letter` holds.
fn letter_past(letter: &KeptLetter) -> u64 {
    crate::toys::letter_past(letter)
}

/// dlq-admin.md, replay (C-1159): a replay of the parked stream's letter
/// that lands is recorded APPLIED beside the letter, hands the letter's
/// events and those that waited, in order, and the letter stops counting
/// against the handler. Guards a replay that leaves the stream parked,
/// hands the events out of order, or is never recorded.
#[test]
fn a_replay_that_lands_hands_the_letter_and_what_waited_in_order() {
    let parked = Parked::new(OnHandlerFailure::Park);
    let letter = parked.letter();
    parked.projector.mended();
    let replayed = (parked
        .kernel()
        .replay_dead_letter(&parked.store, letter.id, &at(30)))
    .ready()
    .unwrap();
    let correlation = (letter_events(&letter).pages[0].meta.as_ref())
        .and_then(|meta| meta.correlation_id.clone());
    assert_eq!(replayed.correlation_id, correlation, "the letter's own");
    let replayed = replayed.replay.expect("the replay recorded");
    assert_eq!(replayed.outcome(), WireOutcome::Applied);
    assert_eq!(replayed.replayed_at, Some(at(30).now));
    assert_eq!(
        parked.projector.seen_on(&cover("account", 1)),
        [0, 1, 2, 3],
        "the letter's events, then what waited, in order"
    );
    assert_eq!(parked.position(1), 4);
    let kept = parked.letter();
    assert_eq!(kept.letter, letter.letter, "the letter is kept as it was");
    let got = parked
        .kernel()
        .dead_letter(&parked.store, letter.id)
        .ready();
    assert_eq!(got.unwrap().replays, [replayed], "as recorded");
    let counts = DeadLetterStore::letter_counts(&parked.store)
        .ready()
        .unwrap();
    assert_eq!(
        counts.of("summary").unreplayed_letters,
        0,
        "a landed replay stops counting"
    );
}

/// Decision 14.168 (event-receivers.md §4, C-1239): a letter a replay of
/// which landed is handled, so a second replay is recorded DUPLICATE beside
/// the first, hands nothing and releases nothing. Guards a second replay
/// handing the letter's events again (a projector applying them twice).
#[test]
fn a_second_replay_of_a_landed_letter_is_recorded_duplicate_and_hands_nothing() {
    let parked = Parked::new(OnHandlerFailure::Park);
    let letter = parked.letter();
    parked.projector.mended();
    let kernel = parked.kernel();
    let first = answered(
        kernel
            .replay_dead_letter(&parked.store, letter.id, &at(30))
            .ready(),
    );
    assert_eq!(first.outcome(), WireOutcome::Applied);
    let handed = parked.projector.seen_on(&cover("account", 1));
    let second = answered(
        kernel
            .replay_dead_letter(&parked.store, letter.id, &at(40))
            .ready(),
    );
    assert_eq!(second.outcome(), WireOutcome::Duplicate);
    assert_eq!(second.replayed_at, Some(at(40).now));
    assert_eq!(
        parked.projector.seen_on(&cover("account", 1)),
        handed,
        "nothing handed again"
    );
    let kept = parked.letter();
    let outcomes: Vec<_> = kept.replays.iter().map(|replay| replay.outcome).collect();
    assert_eq!(outcomes, [ReplayOutcome::Applied, ReplayOutcome::Duplicate]);
}

/// Decision 14.162 (A4), C-1155/C-1160: a replay that fails again is
/// recorded FAILED with the new failure as its why; the letter is kept as
/// it was first (keep-first), no other is kept, and the stream stays
/// parked. Guards a re-failure that rewrites the letter, keeps a second
/// one, or releases the stream.
#[test]
fn a_replay_that_fails_again_is_recorded_failed_and_the_letter_stays_as_kept() {
    let parked = Parked::new(OnHandlerFailure::Park);
    let letter = parked.letter();
    parked.projector.failing_with("toy-view-gone");
    let kernel = parked.kernel();
    let replay = &answered(
        kernel
            .replay_dead_letter(&parked.store, letter.id, &at(30))
            .ready(),
    );
    assert_eq!(replay.outcome(), WireOutcome::Failed);
    let cause = |why: &Option<ReplayWhy>| match why {
        Some(ReplayWhy::Reason(reason)) => texts(&reason.to_report()),
        other => panic!("a reason: {other:?}"),
    };
    let unhandled = |code: &str| vec![("cause".to_string(), code.to_string())];
    assert_eq!(
        cause(&replay.why),
        unhandled("toy-view-gone"),
        "the new failure"
    );
    let Some(Why::Reason(first)) = &letter.letter.letter.why else {
        panic!("a reason: {letter:?}");
    };
    assert_eq!(texts(&first.to_report()), unhandled("toy-view-down"));
    let kept = parked.letter();
    assert_eq!(kept.letter, letter.letter, "keep-first: unchanged");
    assert_eq!(kept.id, letter.id);
    assert_eq!(kept.replays.len(), 1);
    assert_eq!(parked.position(1), 0, "still parked");
    assert!(parked.projector.seen_on(&cover("account", 1)).is_empty());
}

/// Decisions 14.165 and 14.176, C-1162: under HALT a halt is lifted when
/// the last letter holding its handler is cleared, the halt gauge set to
/// 0 (decision 14.164: no probe shows a halt), and what the handler was
/// owed then runs, on every stream it is behind on. Guards a halt that
/// outlives its letters, a gauge left at 1 by its lift, or a lift that
/// leaves the events dropped under it unread.
#[test]
fn clearing_the_last_holding_letter_lifts_the_halt() {
    let parked = Parked::new(OnHandlerFailure::Halt);
    assert!(parked.kernel().halted("summary", 1), "halted by its letter");
    assert!(
        parked.projector.seen_on(&cover("account", 2)).is_empty(),
        "halted: account 2 waits"
    );
    let letter = parked.letter();
    parked.projector.mended();
    let recorder = Arc::new(angzarr_ports::metrics::Recorder::new());
    let deleting = crate::testing::Attended::new(
        Kernel::new(
            Settings::new(parked.registry.clone())
                .log_with(parked.log.clone())
                .on_retryable(no_retries())
                .on_handler_failure(parked.setting)
                .metrics(recorder.clone()),
        )
        .remember_in(Arc::clone(&parked.memory)),
    );
    let deleted = (deleting.delete_dead_letter(&parked.store, letter.id, &at(30)))
        .ready()
        .unwrap();
    assert_eq!(deleted, crate::toys::removed());
    assert!(!parked.kernel().halted("summary", 0));
    assert_eq!(recorder.halted("summary"), Some(false), "the gauge cleared");
    assert_eq!(
        parked.projector.seen_on(&cover("account", 2)),
        [0, 1, 2],
        "every stream it is behind on caught up, the halt lifted"
    );
}

/// C-1029: a get or a replay of an id with no letter is NOT_FOUND under
/// its key, naming the id, and nothing is replayed. Guards an empty
/// answer taken for a letter.
#[test]
fn a_get_or_replay_of_an_id_with_no_letter_is_not_found() {
    let parked = Parked::new(OnHandlerFailure::Park);
    let kernel = parked.kernel();
    let missing = LetterId(99);
    let got = kernel.dead_letter(&parked.store, missing).ready();
    assert_eq!(got, Err(DlqAdminError::NotFound { id: missing }));
    let replayed = kernel
        .replay_dead_letter(&parked.store, missing, &at(30))
        .ready();
    let Err(error) = replayed else {
        panic!("not found");
    };
    assert_eq!(error.code(), "ANGZARR_REASON_DEAD_LETTER_NOT_FOUND");
    assert_eq!(texts(&error), [("id".to_string(), "99".to_string())]);
    assert!(parked.letter().replays.is_empty(), "nothing replayed");
}

/// C-0802, decision 14.106 as amended 2026-12-18: GetDeadLetter and
/// ListDeadLetters answer the spec's StoredDeadLetter, naming the stream
/// the letter concerns (aggregate and root), the event it is about
/// (sequence) and the stream it parks, its payload the letter enveloped.
/// Guards an answer an operator must decode to tell which stream a letter
/// holds, or one that names a parked letter as parking nothing.
#[test]
fn a_parked_letter_is_answered_with_its_stream_its_sequence_and_its_park() {
    let parked = Parked::new(OnHandlerFailure::Park);
    let letter = parked.letter();
    let kernel = parked.kernel();
    let got = kernel
        .dead_letter(&parked.store, letter.id)
        .ready()
        .unwrap();
    let account = cover("account", 1);
    assert_eq!(got.id, letter.id.0 as i64);
    assert_eq!(got.aggregate, "account");
    assert_eq!(got.root, account.root, "the stream's root");
    assert_eq!(got.sequence, Some(0), "the event it is about");
    assert_eq!(got.parks, Some(account), "the stream it parks");
    assert_eq!(got.source_component, "summary");
    let envelope =
        <angzarr_proto_transport_distributed::v1::DeadLetterEnvelope as prost::Message>::decode(
            got.payload.clone(),
        );
    assert_eq!(envelope.unwrap().dead_letter, Some(letter.letter.letter));
    let listed = kernel.list_dead_letters(&parked.store, None, usize::MAX);
    assert_eq!(listed.ready().unwrap(), [got], "listed as got");
}

/// C-1153: a letter whose component is not running is replayed to
/// nowhere: the call succeeds, the replay recorded FAILED with
/// ANGZARR_REASON_DEAD_LETTER_RECEIVER_UNKNOWN naming the component and
/// its kind, and the letter is kept as it was. Guards a replay to no
/// receiver answered as a failure of the call, or as applied.
#[test]
fn a_letter_whose_component_is_not_running_is_replayed_failed_receiver_unknown() {
    let parked = Parked::new(OnHandlerFailure::Park);
    let letter = parked.letter();
    let bare = Arc::new(registry());
    let kernel = crate::testing::Attended::new(Kernel::new(Settings::new(bare.clone())));
    let replay = answered(
        kernel
            .replay_dead_letter(&parked.store, letter.id, &at(30))
            .ready(),
    );
    assert_eq!(replay.outcome(), WireOutcome::Failed);
    let Some(ReplayWhy::Reason(reason)) = &replay.why else {
        panic!("a reason: {replay:?}");
    };
    let report = reason.to_report();
    assert_eq!(report.code(), "ANGZARR_REASON_DEAD_LETTER_RECEIVER_UNKNOWN");
    assert_eq!(
        texts(&report),
        [
            ("component".to_string(), "summary".to_string()),
            (
                "component_kind".to_string(),
                "COMPONENT_KIND_PROJECTOR".to_string()
            ),
        ]
    );
    let kept = parked.letter();
    assert_eq!(kept.letter, letter.letter);
    let got = kernel.dead_letter(&parked.store, letter.id).ready();
    assert_eq!(got.unwrap().replays, [replay]);
    assert_eq!(parked.position(1), 0, "nothing delivered");
}

/// A letter of a deletion, kept on account 1's stream: its id.
fn deletion_letter(store: &MemoryStore) -> LetterId {
    let letter = DeadLetter {
        stream: cover("account", 1),
        at: DeadLetterAt::Command(angzarr_ports::Uuid::from_u128(5)),
        letter: AngzarrDeadLetter {
            source_component: "account".to_string(),
            payload: Some(Letter::RejectedDelete(Default::default())),
            ..AngzarrDeadLetter::default()
        },
    };
    let letters = [letter];
    let write = Write {
        dead_letters: &letters,
        ..Write::by("account")
    };
    EventStore::write(store, write).ready().unwrap();
    let kept = DeadLetterStore::kept_letters(store, None, usize::MAX);
    kept.ready().unwrap().last().unwrap().id
}

/// Nothing here deletes a stream, so a deletion's letter has nothing to be
/// replayed to: refused, naming what it holds, with no replay recorded,
/// and it can still be deleted. Guards a replay reported as landed though
/// nothing was deleted.
#[test]
fn a_deletions_letter_is_refused_replay_and_can_be_deleted() {
    let parked = Parked::new(OnHandlerFailure::Park);
    let id = deletion_letter(&parked.store);
    let kernel = parked.kernel();
    let replayed = (kernel.replay_dead_letter(&parked.store, id, &at(30))).ready();
    assert_eq!(
        replayed,
        Err(DlqAdminError::NotReplayable {
            id,
            payload: "rejected_delete".to_string()
        })
    );
    let kept = kernel.dead_letter(&parked.store, id).ready().unwrap();
    assert!(kept.replays.is_empty(), "no replay recorded");
    let deleted = (kernel.delete_dead_letter(&parked.store, id, &at(31))).ready();
    assert_eq!(deleted.unwrap(), crate::toys::removed());
}

/// C-1031: a store that fails to keep what a call changes fails it
/// UNAVAILABLE under the admin's own key, the store's error its cause,
/// and nothing is changed. Guards the event store's key reused, or a
/// failure answered as removed.
#[test]
fn a_store_that_fails_the_delete_answers_the_admins_unavailable_key() {
    let parked = Parked::new(OnHandlerFailure::Park);
    let letter = parked.letter();
    let faulty = FaultyStore::new(parked.store.clone());
    faulty.fail([Fault::Unavailable]);
    let deleted = (parked
        .kernel()
        .delete_dead_letter(&faulty, letter.id, &at(30)))
    .ready();
    let Err(error) = deleted else {
        panic!("unavailable");
    };
    assert_eq!(error.code(), "ANGZARR_REASON_DEAD_LETTER_STORE_UNAVAILABLE");
    assert_eq!(error.args()[0].0, "cause");
    assert_eq!(parked.letter(), letter, "nothing changed");
}

/// ListDeadLetters pages in id order: those after a given id, at most a
/// limit. Guards a page that repeats or skips a letter.
#[test]
fn the_letters_are_listed_in_id_order_a_page_at_a_time() {
    let parked = Parked::new(OnHandlerFailure::Park);
    let second = deletion_letter(&parked.store);
    let first = parked.kept()[0].id;
    let kernel = parked.kernel();
    let page = |after, limit| {
        let listed = kernel
            .list_dead_letters(&parked.store, after, limit)
            .ready();
        listed
            .unwrap()
            .iter()
            .map(|stored| LetterId(stored.id as u64))
            .collect::<Vec<_>>()
    };
    assert_eq!(page(None, 1), [first]);
    assert_eq!(page(Some(first), 1), [second]);
    assert!(page(Some(second), 1).is_empty());
}

/// A letter of command `book`, the aggregate "account" its receiver,
/// kept on its stream at its command id: its id.
fn command_letter(store: &MemoryStore, book: CommandBook) -> LetterId {
    let stream = book.cover.clone().unwrap();
    let id = book
        .page
        .as_ref()
        .and_then(|p| p.command_id.clone())
        .unwrap();
    let letter = DeadLetter {
        stream,
        at: DeadLetterAt::Command(angzarr_ports::Uuid::try_from(&id).unwrap()),
        letter: AngzarrDeadLetter {
            source_component: "account".to_string(),
            payload: Some(Letter::RejectedCommand(book)),
            ..AngzarrDeadLetter::default()
        },
    };
    let letters = [letter];
    let write = Write {
        dead_letters: &letters,
        ..Write::by("account")
    };
    EventStore::write(store, write).ready().unwrap();
    let kept = DeadLetterStore::kept_letters(store, None, usize::MAX)
        .ready()
        .unwrap();
    kept.last().unwrap().id
}

/// Why (decision 14.168): two replays asked of one letter are two writers,
/// each of which read it unreplayed. One lands between the other's read and
/// its record, forced by the store's interleaving at the replay record: the
/// other finds it landed and is recorded DUPLICATE, though its own delivery
/// was the one that applied, so the letter lands once.
#[test]
fn a_replay_landing_while_another_is_asked_leaves_the_other_a_duplicate() {
    let parked = Parked::new(OnHandlerFailure::Park);
    let id = command_letter(&parked.store, deposit(2, 7, 9));
    let faulty = FaultyStore::new(parked.store.clone());
    let other = parked.kernel();
    faulty.before(At::ReplayRecord, move |store: &MemoryStore| {
        let replayed = (other.replay_dead_letter(store, id, &at(30))).ready();
        assert!(replayed.is_ok(), "the other replay: {replayed:?}");
    });
    let replayed = (parked.kernel().replay_dead_letter(&faulty, id, &at(31))).ready();
    assert!(faulty.ran(At::ReplayRecord), "the other landed meanwhile");
    let replay = replayed.expect("replayed").replay.expect("recorded");
    assert_eq!(replay.outcome(), WireOutcome::Duplicate);
    assert_eq!(
        pages(&parked.store, &cover("account", 2)).len(),
        4,
        "recorded once"
    );
}

/// dlq-admin.md, a command's replay (C-1097's redrive): the command is
/// sent to its stream again, APPLIED once it lands, DUPLICATE when
/// replayed again, its id already there; each replay recorded, the
/// letter's correlation answered. Guards a redrive that records twice or
/// answers a duplicate as a failure.
#[test]
fn a_commands_replay_lands_once_and_again_is_a_duplicate() {
    let parked = Parked::new(OnHandlerFailure::Park);
    let mut book = deposit(2, 7, 9);
    book.page.as_mut().unwrap().correlation_id = Some(crate::v1::Uuid::from_bytes([9; 16]));
    let id = command_letter(&parked.store, book);
    let kernel = parked.kernel();
    let first = kernel
        .replay_dead_letter(&parked.store, id, &at(30))
        .ready();
    let first = first.unwrap();
    assert_eq!(
        first.replay.as_ref().unwrap().outcome(),
        WireOutcome::Applied
    );
    assert_eq!(
        first.correlation_id,
        Some(crate::v1::Uuid::from_bytes([9; 16])),
        "the letter's correlation"
    );
    let again = kernel
        .replay_dead_letter(&parked.store, id, &at(31))
        .ready();
    assert_eq!(
        again.unwrap().replay.unwrap().outcome(),
        WireOutcome::Duplicate
    );
    let kept = kernel.dead_letter(&parked.store, id).ready().unwrap();
    let outcomes: Vec<_> = kept.replays.iter().map(|r| r.outcome()).collect();
    assert_eq!(outcomes, [WireOutcome::Applied, WireOutcome::Duplicate]);
    assert_eq!(
        pages(&parked.store, &cover("account", 2)).len(),
        4,
        "recorded once"
    );
}

/// A replayed command its aggregate refuses is recorded FAILED, the typed
/// refusal its why (a business answer, no key). Guards a refusal recorded
/// as applied, or as a reason.
#[test]
fn a_commands_replay_its_aggregate_refuses_is_recorded_failed_with_the_refusal() {
    let parked = Parked::new(OnHandlerFailure::Park);
    let id = command_letter(&parked.store, deposit(9, 7, 9));
    let replayed = (parked
        .kernel()
        .replay_dead_letter(&parked.store, id, &at(30)))
    .ready();
    let replay = answered(replayed);
    assert_eq!(replay.outcome(), WireOutcome::Failed);
    assert!(
        matches!(replay.why, Some(ReplayWhy::Refusal(_))),
        "{replay:?}"
    );
}

/// A letter ahead of its handler's position, neither holding it nor
/// passed, is refused replay, nothing replayed and no replay recorded:
/// handing it now would hand it again when the handler reaches it. Guards
/// a replay that delivers events twice.
#[test]
fn a_letter_its_handler_has_not_reached_is_not_replayable_and_records_nothing() {
    let parked = Parked::new(OnHandlerFailure::Park);
    let stream = cover("account", 2);
    let ahead = parked.position(2) + 10;
    let page = EventPage {
        sequence: Some(crate::v1::Sequence::at(ahead)),
        ..pages(&parked.store, &stream)[2].clone()
    };
    let letter = DeadLetter {
        stream: stream.clone(),
        at: DeadLetterAt::Sequence(ahead),
        letter: AngzarrDeadLetter {
            source_component: "summary".to_string(),
            source_component_kind: ComponentKind::Projector as i32,
            payload: Some(Letter::RejectedEvents(EventBook {
                cover: Some(stream),
                pages: vec![page],
                ..EventBook::default()
            })),
            ..AngzarrDeadLetter::default()
        },
    };
    let letters = [letter];
    let write = Write {
        dead_letters: &letters,
        ..Write::by("summary")
    };
    EventStore::write(&parked.store, write).ready().unwrap();
    let id = parked.kept().last().unwrap().id;
    let kernel = parked.kernel();
    let replayed = kernel
        .replay_dead_letter(&parked.store, id, &at(30))
        .ready();
    assert_eq!(
        replayed.err(),
        Some(DlqAdminError::NotReplayable {
            id,
            payload: "rejected_events".to_string()
        })
    );
    let kept = kernel.dead_letter(&parked.store, id).ready();
    assert!(kept.unwrap().replays.is_empty(), "no replay recorded");
    assert_eq!(parked.projector.seen_on(&cover("account", 2)), [0, 1, 2]);
}

/// Ruling 239, a replay is always in order: a letter whose events its handler
/// was moved past is refused replay, nothing handed and no replay recorded,
/// for a projector and for a policy. Guards an older event handed to a read
/// model that keeps the newer, and a command sent for a trigger long passed.
#[test]
fn a_letter_its_handler_was_moved_past_is_not_replayable_and_records_nothing() {
    let parked = Parked::new(OnHandlerFailure::Park);
    crate::toys::moved_past(&parked.store, "summary", &parked.letter());
    parked.projector.mended();
    let letter = parked.letter();
    let refused = refused_replay(&parked.kernel(), &parked.store, letter.id);
    assert_eq!(refused, Some(events_not_replayable(letter.id)));
    assert!(parked.projector.seen_on(&cover("account", 1)).is_empty());

    let keeping = Keeping::new();
    keeping.keeper.failing.store(true, SeqCst);
    let failed = keeping.kernel();
    let _failed = (failed.handle::<Account, _>(&keeping.store, deposit(1, 5, 3), &at(20))).ready();
    keeping.keeper.failing.store(false, SeqCst);
    crate::toys::moved_past(&keeping.store, "keeper", &keeping.letter());
    let letter = keeping.letter();
    let reacts = keeping.keeper.reacts.load(SeqCst);
    let refused = refused_replay(&keeping.kernel(), &keeping.store, letter.id);
    assert_eq!(refused, Some(events_not_replayable(letter.id)));
    assert_eq!(keeping.keeper.reacts.load(SeqCst), reacts, "never reacted");
}

/// Why `kernel` refused a replay of letter `id`, which left no replay
/// beside it.
fn refused_replay(
    kernel: &crate::testing::Attended,
    store: &MemoryStore,
    id: LetterId,
) -> Option<DlqAdminError> {
    let refused = kernel.replay_dead_letter(store, id, &at(30)).ready().err();
    let kept = kernel.dead_letter(store, id).ready().unwrap();
    assert!(kept.replays.is_empty(), "no replay recorded: {kept:?}");
    refused
}

/// Letter `id`, of events, may not be replayed.
fn events_not_replayable(id: LetterId) -> DlqAdminError {
    DlqAdminError::NotReplayable {
        id,
        payload: "rejected_events".to_string(),
    }
}

/// What the cause of `book`'s first page is: its sequence.
fn first_page(book: &EventBook) -> crate::v1::Sequence {
    (book.pages.first())
        .and_then(|page| page.sequence)
        .unwrap_or_default()
}

/// A policy, "keeper", booking each deposit of the accounts into the
/// ledger, its `Record` of the deposit's cents; its refusal callback
/// answering the ledger's refusal with a `Record` of 0 cents, source
/// sequence [`TRANSLATED`]. Each fails while told to, with its bug.
#[derive(Clone, Default)]
struct Keeper {
    failing: Arc<AtomicBool>,
    translating_fails: Arc<AtomicBool>,
    /// How many times React was called.
    reacts: Arc<AtomicUsize>,
    /// How many times its refusal callback was called.
    translations: Arc<AtomicUsize>,
}

/// The source sequence of the `Record` keeper's refusal callback sends.
const TRANSLATED: u64 = 99;

impl crate::angzarr_router::cpb::PolicyService for Keeper {
    fn react<'a>(
        &'a self,
        request: &'a cpb::ReactRequest,
        _deadline: Deadline,
    ) -> BoxFuture<'a, Result<cpb::ReactResponse, CodedError>> {
        Box::pin(async move {
            self.reacts.fetch_add(1, SeqCst);
            if self.failing.load(SeqCst) {
                return Err(CodedError::bug("toy-keeper-down", []));
            }
            let book = request.events.clone().unwrap_or_default();
            let deposited = (book.pages.first())
                .and_then(crate::angzarr_router::page_event)
                .and_then(|event| crate::toys::AccountEvent::from_any(event).ok());
            let Some(crate::toys::AccountEvent::Deposited(cents)) = deposited else {
                return Ok(cpb::ReactResponse::default());
            };
            let record = crate::pack(&crate::toys::ledger::Record {
                source_sequence: first_page(&book).sequence,
                cents,
            });
            let output = crate::angzarr_router::policy::command(Some(ledger_root()), record);
            Ok(cpb::ReactResponse {
                outputs: crate::angzarr_router::caused_by(vec![output], first_page(&book)),
            })
        })
    }

    fn handle_refusal<'a>(
        &'a self,
        refused: &'a crate::angzarr_router::pb::RefusedCommand,
        _deadline: Deadline,
    ) -> BoxFuture<'a, Result<cpb::HandleRefusalResponse, CodedError>> {
        Box::pin(async move {
            self.translations.fetch_add(1, SeqCst);
            if self.translating_fails.load(SeqCst) {
                return Err(CodedError::bug("toy-keeper-translates-nothing", []));
            }
            let record = crate::pack(&crate::toys::ledger::Record {
                source_sequence: TRANSLATED,
                cents: 0,
            });
            let output = crate::angzarr_router::policy::command(Some(ledger_root()), record);
            let trigger = refused.trigger.clone().unwrap_or_default();
            Ok(cpb::HandleRefusalResponse {
                state: None,
                outputs: crate::angzarr_router::caused_by(vec![output], first_page(&trigger)),
            })
        })
    }
}

impl crate::toys::Named for Keeper {
    fn name(&self) -> &str {
        "keeper"
    }

    fn input_aggregates(&self) -> &[String] {
        crate::toys::sources!("account")
    }

    fn sends(&self) -> &[String] {
        crate::toys::sends!(crate::toys::ledger::Record)
    }
}

/// What a keeper scenario holds: the policy, its registry and store.
struct Keeping {
    keeper: Keeper,
    registry: Arc<Registry>,
    store: MemoryStore,
    log: Arc<MemoryDeadLetters>,
}

impl Keeping {
    /// Account 1 opened and the keeper caught up on it.
    fn new() -> Keeping {
        let keeper = Keeper::default();
        let mut registry = registry();
        registry.component_policy(keeper.clone()).unwrap();
        let registry = Arc::new(registry);
        let keeping = Keeping {
            keeper,
            registry,
            store: MemoryStore::new(),
            log: Arc::new(MemoryDeadLetters::new()),
        };
        opened(&keeping.store, &Arc::new(crate::toys::registry()), 1, 0);
        crate::toys::caught_up(&keeping.store, &keeping.registry, &cover("account", 1));
        keeping
    }

    /// A kernel, its handlers run beside each call.
    fn kernel(&self) -> crate::testing::Attended {
        crate::testing::Attended::new(Kernel::new(
            Settings::new(self.registry.clone())
                .log_with(self.log.clone())
                .on_retryable(no_retries()),
        ))
    }

    /// The one letter kept.
    fn letter(&self) -> KeptLetter {
        let kept = kept_in(&self.store);
        let [letter] = kept.as_slice() else {
            panic!("one letter: {kept:?}");
        };
        letter.clone()
    }

    /// The source sequences the ledger recorded, in order.
    fn recorded(&self) -> Vec<u64> {
        (pages(&self.store, &ledger_cover()).iter())
            .filter_map(crate::angzarr_router::page_event)
            .filter_map(|event| {
                <crate::toys::ledger::Recorded as prost::Message>::decode(&*event.value).ok()
            })
            .map(|recorded| recorded.source_sequence)
            .collect()
    }

    /// Letter `id` as GetDeadLetter answers it.
    fn got(&self, id: LetterId) -> StoredDeadLetter {
        (self.kernel().dead_letter(&self.store, id).ready()).unwrap()
    }

    fn replay(&self, id: LetterId, t: i64) -> DeadLetterReplay {
        answered(
            self.kernel()
                .replay_dead_letter(&self.store, id, &at(t))
                .ready(),
        )
    }
}

/// A refusal callback that failed leaves its trigger's events, and their
/// replay runs the whole step again: the policy reacts, its command is
/// refused again, the callback runs, and its answer is sent. The replay is
/// recorded APPLIED, its command booked once, a second replay recorded
/// DUPLICATE without running anything (decision 14.168), and no later run
/// calling the callback again. Guards a letter that parks its own stream
/// held by itself for good, or a replay that books the translation twice.
#[test]
fn a_failed_refusal_callbacks_letter_replays_the_whole_step_and_sends_its_answer_once() {
    let keeping = Keeping::new();
    keeping.keeper.translating_fails.store(true, SeqCst);
    let kernel = keeping.kernel();
    let refused = deposit(1, crate::toys::LEDGER_LIMIT + 1, 3);
    let _failed = (kernel.handle::<Account, _>(&keeping.store, refused, &at(20))).ready();
    let letter = keeping.letter();
    assert!(
        matches!(
            letter.letter.letter.payload,
            Some(Letter::RejectedEvents(_))
        ),
        "{letter:?}"
    );
    assert_eq!(keeping.keeper.translations.load(SeqCst), 1);
    let reacts = keeping.keeper.reacts.load(SeqCst);
    keeping.keeper.translating_fails.store(false, SeqCst);
    let first = keeping.replay(letter.id, 30);
    assert_eq!(first.outcome(), WireOutcome::Applied);
    assert_eq!(keeping.keeper.reacts.load(SeqCst), reacts + 1, "the step");
    assert_eq!(keeping.keeper.translations.load(SeqCst), 2, "run again");
    assert_eq!(keeping.recorded(), [TRANSLATED], "its answer booked");
    let again = keeping.replay(letter.id, 31);
    assert_eq!(again.outcome(), WireOutcome::Duplicate);
    assert_eq!(keeping.keeper.translations.load(SeqCst), 2, "not run again");
    assert_eq!(keeping.recorded(), [TRANSLATED], "never booked twice");
    let reacts = keeping.keeper.reacts.load(SeqCst);
    let kernel = keeping.kernel();
    (kernel.handle::<Account, _>(&keeping.store, deposit(1, 5, 4), &at(32)))
        .ready()
        .unwrap();
    assert_eq!(
        keeping.keeper.reacts.load(SeqCst),
        reacts + 1,
        "the new deposit alone"
    );
    assert_eq!(
        keeping.keeper.translations.load(SeqCst),
        2,
        "the callback not run again"
    );
    assert_eq!(keeping.got(letter.id).replays, [first, again]);
}

/// Ruling 239: of two letters that park one stream, each of a refusal
/// callback, only the first may be replayed; the second waits for it. Guards
/// the later one's answer sent ahead of the earlier's.
#[test]
fn a_second_letter_parking_a_stream_is_replayed_only_after_the_first() {
    let keeping = Keeping::new();
    keeping.keeper.translating_fails.store(true, SeqCst);
    let refused = deposit(1, crate::toys::LEDGER_LIMIT + 1, 3);
    let kernel = keeping.kernel();
    let _failed = (kernel.handle::<Account, _>(&keeping.store, refused, &at(20))).ready();
    keeping.keeper.translating_fails.store(false, SeqCst);
    let first = keeping.letter();
    let second = parking_beside(&keeping.store, "keeper", &first);
    let refused = refused_replay(&kernel, &keeping.store, second);
    assert_eq!(refused, Some(events_not_replayable(second)));
    for id in [first.id, second] {
        assert_eq!(keeping.replay(id, 31).outcome(), WireOutcome::Applied);
    }
}

/// The ledger's one stream.
fn ledger_cover() -> Cover {
    Cover {
        aggregate: "ledger".to_string(),
        root: Some(ledger_root()),
        edition: None,
    }
}

/// A letter that holds its handler (decision 14.163): under PARK a policy's
/// failed refusal callback parks the trigger's stream, its position past the
/// trigger with its outbox write (decision 14.118). A replay that fails again
/// is recorded FAILED, the callback's failure its why, the letter kept as it
/// was and the stream still parked; one that lands sends the callback's answer
/// and releases the stream, so no later run hands the trigger again. Guards a
/// held letter whose landed replay leaves its trigger to be reacted to again,
/// or whose failed replay releases the stream.
#[test]
fn a_failed_refusal_callbacks_letter_parks_its_stream_until_a_replay_lands() {
    let keeping = Keeping::new();
    keeping.keeper.translating_fails.store(true, SeqCst);
    let kernel = keeping.kernel();
    let refused = deposit(1, crate::toys::LEDGER_LIMIT + 1, 3);
    let _failed = (kernel.handle::<Account, _>(&keeping.store, refused, &at(20))).ready();
    let letter = keeping.letter();
    let account = cover("account", 1);
    let trigger = pages(&keeping.store, &account).len() as u64 - 1;
    let parked = || {
        let mark = DeadLetterStore::park_mark(&keeping.store, "keeper", sref(&account));
        !mark.ready().unwrap().is_empty()
    };
    assert!(parked(), "held");
    assert_eq!(position(&keeping.store, "keeper", &account), trigger + 1);
    let failed = keeping.replay(letter.id, 30);
    assert_eq!(failed.outcome(), WireOutcome::Failed);
    let Some(ReplayWhy::Reason(reason)) = &failed.why else {
        panic!("a reason: {failed:?}");
    };
    assert!(
        texts(&reason.to_report()).contains(&(
            "cause".to_string(),
            "toy-keeper-translates-nothing".to_string()
        )),
        "{reason:?}"
    );
    assert_eq!(keeping.letter().letter, letter.letter, "kept as it was");
    assert!(parked(), "still held");
    keeping.keeper.translating_fails.store(false, SeqCst);
    let landed = keeping.replay(letter.id, 31);
    assert_eq!(landed.outcome(), WireOutcome::Applied);
    assert_eq!(keeping.recorded(), [TRANSLATED], "its answer booked once");
    assert!(!parked(), "released");
    assert_eq!(
        position(&keeping.store, "keeper", &account),
        trigger + 1,
        "past the trigger"
    );
    let translations = keeping.keeper.translations.load(SeqCst);
    (kernel.handle::<Account, _>(&keeping.store, deposit(1, 5, 4), &at(32)))
        .ready()
        .unwrap();
    assert_eq!(
        keeping.keeper.translations.load(SeqCst),
        translations,
        "the trigger not reacted to again"
    );
    assert_eq!(keeping.recorded(), [TRANSLATED, trigger + 1]);
}

/// A letter of account 1's first two events (the opening), from
/// `component` of `kind` as their receiver, at sequence 0.
fn opening_letter(store: &MemoryStore, component: &str, kind: ComponentKind) -> DeadLetter {
    let account = cover("account", 1);
    DeadLetter {
        stream: account.clone(),
        at: DeadLetterAt::Sequence(0),
        letter: AngzarrDeadLetter {
            source_component: component.to_string(),
            source_component_kind: kind as i32,
            payload: Some(Letter::RejectedEvents(EventBook {
                cover: Some(account.clone()),
                pages: pages(store, &account)[..2].to_vec(),
                ..EventBook::default()
            })),
            ..AngzarrDeadLetter::default()
        },
    }
}

/// C-1153, decision 14.162: a letter is redelivered only to the component
/// it names running as the kind it records. One whose name another kind
/// of component now has (the component removed or renamed since) is
/// replayed to nowhere: the call succeeds, the replay FAILED
/// ANGZARR_REASON_DEAD_LETTER_RECEIVER_UNKNOWN naming the letter's
/// component and kind, and nothing is delivered: events of a projector
/// "keeper" with a policy "keeper" running, events of a projector
/// "account" with an aggregate "account", and events of a policy
/// "summary" with a projector "summary". Guards a letter handed to a
/// component that never failed on it, or refused as ahead of a position
/// that was never its handler's.
#[test]
fn a_letter_whose_component_runs_as_another_kind_is_replayed_failed_receiver_unknown() {
    let keeping = Keeping::new();
    let letters = [
        opening_letter(&keeping.store, "summary", ComponentKind::Policy),
        opening_letter(&keeping.store, "keeper", ComponentKind::Projector),
        opening_letter(&keeping.store, "account", ComponentKind::Projector),
    ];
    for letter in &letters {
        let write = Write {
            dead_letters: std::slice::from_ref(letter),
            ..Write::by(&letter.letter.source_component)
        };
        EventStore::write(&keeping.store, write).ready().unwrap();
    }
    let projector = Fails::default();
    let mut beside = registry();
    beside.component_policy(keeping.keeper.clone()).unwrap();
    beside
        .handler_projector(&["account"], projector.clone())
        .unwrap();
    let beside = Arc::new(beside);
    let kernel = crate::testing::Attended::new(Kernel::new(
        Settings::new(beside.clone()).on_retryable(no_retries()),
    ));
    let account = cover("account", 1);
    let keeper_at = position(&keeping.store, "keeper", &account);
    let kept = kept_in(&keeping.store);
    assert_eq!(kept.len(), 3, "{kept:?}");
    let (reacts, translations) = (
        keeping.keeper.reacts.load(SeqCst),
        keeping.keeper.translations.load(SeqCst),
    );
    for letter in &kept {
        let named = &letter.letter.letter;
        let replayed = kernel
            .replay_dead_letter(&keeping.store, letter.id, &at(30))
            .ready();
        let replay = match replayed {
            Ok(replayed) => replayed.replay.expect("the replay recorded"),
            Err(error) => panic!("{}: the call succeeds: {error:?}", named.source_component),
        };
        assert_eq!(replay.outcome(), WireOutcome::Failed, "{named:?}");
        let Some(ReplayWhy::Reason(reason)) = &replay.why else {
            panic!("a reason: {replay:?}");
        };
        let report = reason.to_report();
        assert_eq!(report.code(), "ANGZARR_REASON_DEAD_LETTER_RECEIVER_UNKNOWN");
        let kind = ComponentKind::try_from(named.source_component_kind).unwrap();
        assert_eq!(
            texts(&report),
            [
                ("component".to_string(), named.source_component.clone()),
                ("component_kind".to_string(), kind.as_str_name().to_string()),
            ]
        );
    }
    assert_eq!(keeping.keeper.reacts.load(SeqCst), reacts, "never reacted");
    assert_eq!(keeping.keeper.translations.load(SeqCst), translations);
    assert!(keeping.recorded().is_empty(), "nothing booked");
    assert!(projector.seen_on(&account).is_empty(), "nothing projected");
    assert_eq!(position(&keeping.store, "keeper", &account), keeper_at);
    assert_eq!(position(&keeping.store, "summary", &account), 0);
    assert_eq!(position(&keeping.store, "account", &account), 0);
}

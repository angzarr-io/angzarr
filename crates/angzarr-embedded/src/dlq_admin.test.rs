//! The dead-letter admin in process (dlq-admin.md): each call's answer,
//! and what a delete or a replay releases. An inline projector failing on
//! account 1 under PARK (or HALT) is the letter that holds its handler.

use std::sync::{Arc, Mutex};

use crate::angzarr_router::cpb;
use crate::angzarr_router::error::{CodedError, PayloadKind};
use crate::toys::prelude::*;
use crate::toys::{
    at, command, cover, no_retries, opened, registry, Account, AccountCmd, Edit as _,
};
use crate::v1::angzarr_dead_letter::Payload as Letter;
use crate::v1::{CommandBook, UndecodablePayload};
use crate::{
    DeadLetterStore, Deleted, DlqAdminError, Kernel, MemoryDeadLetters, OnHandlerFailure,
    Payload as _, Registry, RuntimeMemory,
};
use angzarr_ports::faulty::{Fault, FaultyStore};
use angzarr_ports::{DeadLetter, DeadLetterAt, KeptLetter, LetterId, ReplayOutcome, NO_ORIGIN};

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

impl crate::angzarr_router::router::ProjectorHandler for Fails {
    fn name(&self) -> &str {
        "summary"
    }

    async fn dispatch(
        &self,
        request: &cpb::ProjectRequest,
    ) -> Result<cpb::ProjectResponse, CodedError> {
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
    registry: Registry,
    store: MemoryStore,
    memory: Arc<RuntimeMemory>,
    log: MemoryDeadLetters,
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
            registry: with(&projector),
            projector,
            store: MemoryStore::new(),
            memory: Arc::default(),
            log: MemoryDeadLetters::new(),
            setting,
        };
        let plain = registry();
        opened(&parked.store, &plain, 1, 0);
        opened(&parked.store, &plain, 2, 0);
        let kernel = parked.kernel();
        for (n, cents, id, t) in [(1, 5, 3, 20), (2, 5, 3, 21), (1, 6, 4, 22)] {
            let _ =
                (kernel.handle::<Account, _>(&parked.store, deposit(n, cents, id), &at(t))).ready();
        }
        parked
    }

    fn kernel(&self) -> Kernel<'_> {
        Kernel::new(&self.registry)
            .log_with(&self.log)
            .on_retryable(no_retries())
            .on_handler_failure(self.setting)
            .remember_in(Arc::clone(&self.memory))
    }

    /// Every letter the store keeps.
    fn kept(&self) -> Vec<KeptLetter> {
        (self
            .kernel()
            .list_dead_letters(&self.store, None, usize::MAX))
        .ready()
        .unwrap()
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
    assert_eq!(deleted.answer, Deleted::Removed);
    assert!(matches!(deleted.resumed, Some(Ok(_))), "{deleted:?}");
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
    assert_eq!(again.answer, Deleted::NoEntry);
    assert!(again.resumed.is_none(), "nothing released");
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
                None => String::new(),
            };
            (arg.name, value)
        })
        .collect()
}

/// The position just past what `letter` holds.
fn letter_past(letter: &KeptLetter) -> u64 {
    let Some(Letter::RejectedEvents(book)) = &letter.letter.letter.payload else {
        panic!("events: {letter:?}");
    };
    book.pages.last().unwrap().plain_sequence() + 1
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
    assert_eq!(replayed.answer.replay.outcome, ReplayOutcome::Applied);
    assert_eq!(replayed.answer.replay.replayed_at, at(30).now);
    assert!(matches!(replayed.resumed, Some(Ok(_))), "{replayed:?}");
    assert_eq!(
        parked.projector.seen_on(&cover("account", 1)),
        [0, 1, 2, 3],
        "the letter's events, then what waited, in order"
    );
    assert_eq!(parked.position(1), 4);
    let kept = parked.letter();
    assert_eq!(kept.letter, letter.letter, "the letter is kept as it was");
    assert_eq!(kept.replays, std::slice::from_ref(&replayed.answer.replay));
    let counts = DeadLetterStore::letter_counts(&parked.store)
        .ready()
        .unwrap();
    assert_eq!(
        counts.of("summary").unreplayed_letters,
        0,
        "a landed replay stops counting"
    );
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
    let replayed = (parked
        .kernel()
        .replay_dead_letter(&parked.store, letter.id, &at(30)))
    .ready()
    .unwrap();
    let replay = &replayed.answer.replay;
    assert_eq!(replay.outcome, ReplayOutcome::Failed);
    let cause = |why: &Option<Why>| match why {
        Some(Why::Reason(reason)) => texts(&reason.to_report()),
        other => panic!("a reason: {other:?}"),
    };
    let unhandled = |code: &str| vec![("cause".to_string(), code.to_string())];
    assert_eq!(
        cause(&replay.why),
        unhandled("toy-view-gone"),
        "the new failure"
    );
    assert_eq!(cause(&letter.letter.letter.why), unhandled("toy-view-down"));
    assert!(replayed.resumed.is_none(), "nothing released");
    let kept = parked.letter();
    assert_eq!(kept.letter, letter.letter, "keep-first: unchanged");
    assert_eq!(kept.id, letter.id);
    assert_eq!(kept.replays.len(), 1);
    assert_eq!(parked.position(1), 0, "still parked");
    assert!(parked.projector.seen_on(&cover("account", 1)).is_empty());
}

/// Decision 14.165, C-1162: a halt is memory, lifted when the last letter
/// holding its handler is cleared, its waiters woken, and what the
/// handler was owed then runs. Guards a halt that outlives its letters,
/// or lifts silently, a host watching readiness never woken.
#[test]
fn clearing_the_last_holding_letter_lifts_the_halt_and_wakes_the_memory() {
    use std::future::Future as _;
    use std::task::{Context, Poll, Waker};
    let parked = Parked::new(OnHandlerFailure::Halt);
    assert!(parked.kernel().halted("summary", 1), "halted by its letter");
    assert!(
        parked.projector.seen_on(&cover("account", 2)).is_empty(),
        "halted: account 2 waits"
    );
    let letter = parked.letter();
    parked.projector.mended();
    let mut wait = std::pin::pin!(parked.memory.changed());
    let deleted = (parked
        .kernel()
        .delete_dead_letter(&parked.store, letter.id, &at(30)))
    .ready()
    .unwrap();
    assert_eq!(deleted.answer, Deleted::Removed);
    let mut cx = Context::from_waker(Waker::noop());
    assert_eq!(wait.as_mut().poll(&mut cx), Poll::Ready(()), "woken");
    assert!(!parked.kernel().halted("summary", 0));
    assert_eq!(parked.projector.seen_on(&cover("account", 2)), [0, 1, 2]);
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

/// C-1153: a letter whose component is not running is replayed to
/// nowhere: the call succeeds, the replay recorded FAILED with
/// ANGZARR_REASON_DEAD_LETTER_RECEIVER_UNKNOWN naming the component and
/// its kind, and the letter is kept as it was. Guards a replay to no
/// receiver answered as a failure of the call, or as applied.
#[test]
fn a_letter_whose_component_is_not_running_is_replayed_failed_receiver_unknown() {
    let parked = Parked::new(OnHandlerFailure::Park);
    let letter = parked.letter();
    let bare = registry();
    let kernel = Kernel::new(&bare);
    let replayed = (kernel.replay_dead_letter(&parked.store, letter.id, &at(30)))
        .ready()
        .unwrap();
    let replay = &replayed.answer.replay;
    assert_eq!(replay.outcome, ReplayOutcome::Failed);
    let Some(Why::Reason(reason)) = &replay.why else {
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
    assert_eq!(kept.replays, std::slice::from_ref(replay));
    assert_eq!(parked.position(1), 0, "nothing delivered");
}

/// A letter of an outbox entry that does not decode, of a command of type
/// `/inventory.v1.ReserveStock`, kept at the no-origin place.
fn undecodable_letter(store: &MemoryStore) -> LetterId {
    let reason = KernelError::Router(CodedError::undecodable(
        PayloadKind::Command,
        "/inventory.v1.ReserveStock",
        "inventory.v1.ReserveStock",
        "invalid wire type",
    ));
    let letter = DeadLetter {
        stream: NO_ORIGIN.to_cover(),
        at: DeadLetterAt::Command(angzarr_ports::Uuid::from_u128(5)),
        letter: AngzarrDeadLetter {
            source_component: "fulfilment".to_string(),
            payload: Some(Letter::Undecodable(UndecodablePayload {
                payload: Some(crate::Any {
                    type_url: "/inventory.v1.ReserveStock".to_string(),
                    value: vec![0xff].into(),
                }),
                origin: Some(Default::default()),
                component: "fulfilment".to_string(),
            })),
            why: Some(Why::Reason(reason.to_wire())),
            ..AngzarrDeadLetter::default()
        },
    };
    let letters = [letter];
    let write = Write {
        dead_letters: &letters,
        ..Write::by("fulfilment")
    };
    EventStore::write(store, write).ready().unwrap();
    let kept = DeadLetterStore::kept_letters(store, None, usize::MAX)
        .ready()
        .unwrap();
    kept.last().unwrap().id
}

/// C-1142, decision 14.160: an undecodable outbox entry has no message to
/// send, so its replay is refused DATA_LOSS under the key that
/// dead-lettered it, with its kind and type URL, and no replay is
/// recorded; it can still be read and deleted. Guards a replay recorded
/// for bytes that never decode, or a letter that cannot be cleared.
#[test]
fn an_undecodable_entrys_letter_is_refused_replay_and_can_be_read_and_deleted() {
    let parked = Parked::new(OnHandlerFailure::Park);
    let id = undecodable_letter(&parked.store);
    let kernel = parked.kernel();
    let Err(refused) = kernel
        .replay_dead_letter(&parked.store, id, &at(30))
        .ready()
    else {
        panic!("refused");
    };
    assert_eq!(refused.code(), "ANGZARR_REASON_PAYLOAD_UNDECODABLE");
    let args = texts(&refused);
    let arg = |name: &str| {
        (args.iter())
            .find(|(n, _)| n == name)
            .map(|(_, a)| a.as_str())
    };
    assert_eq!(arg("kind"), Some("command"));
    assert_eq!(arg("type_url"), Some("/inventory.v1.ReserveStock"));
    let kept = kernel.dead_letter(&parked.store, id).ready().unwrap();
    assert!(kept.replays.is_empty(), "no replay recorded");
    let deleted = kernel
        .delete_dead_letter(&parked.store, id, &at(31))
        .ready();
    assert_eq!(deleted.unwrap().answer, Deleted::Removed);
    assert_eq!(
        kernel.dead_letter(&parked.store, id).ready(),
        Err(DlqAdminError::NotFound { id })
    );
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
    let second = undecodable_letter(&parked.store);
    let first = parked.kept()[0].id;
    let kernel = parked.kernel();
    let page = |after, limit| {
        let listed = kernel
            .list_dead_letters(&parked.store, after, limit)
            .ready();
        listed
            .unwrap()
            .iter()
            .map(|kept| kept.id)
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
    let first = first.unwrap().answer;
    assert_eq!(first.replay.outcome, ReplayOutcome::Applied);
    assert_eq!(
        first.correlation_id,
        Some(crate::v1::Uuid::from_bytes([9; 16])),
        "the letter's correlation"
    );
    let again = kernel
        .replay_dead_letter(&parked.store, id, &at(31))
        .ready();
    assert_eq!(
        again.unwrap().answer.replay.outcome,
        ReplayOutcome::Duplicate
    );
    let kept = kernel.dead_letter(&parked.store, id).ready().unwrap();
    let outcomes: Vec<_> = kept.replays.iter().map(|r| r.outcome).collect();
    assert_eq!(outcomes, [ReplayOutcome::Applied, ReplayOutcome::Duplicate]);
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
    let replay = replayed.unwrap().answer.replay;
    assert_eq!(replay.outcome, ReplayOutcome::Failed);
    assert!(matches!(replay.why, Some(Why::Refusal(_))), "{replay:?}");
}

/// What this runtime cannot redeliver yet is refused, nothing replayed
/// and no replay recorded: a letter whose events its handler was moved
/// past (SKIP). Guards a replay recorded for events never handed.
#[test]
fn a_letter_holding_no_position_is_not_replayable_and_records_nothing() {
    let parked = Parked::new(OnHandlerFailure::Skip);
    let letter = parked.kept()[0].clone();
    let replayed = (parked
        .kernel()
        .replay_dead_letter(&parked.store, letter.id, &at(30)))
    .ready();
    let Err(refused) = replayed else {
        panic!("not replayable");
    };
    assert_eq!(
        refused,
        DlqAdminError::NotReplayable {
            id: letter.id,
            payload: "rejected_events".to_string()
        }
    );
    assert!(parked
        .kernel()
        .dead_letter(&parked.store, letter.id)
        .ready()
        .unwrap()
        .replays
        .is_empty());
}

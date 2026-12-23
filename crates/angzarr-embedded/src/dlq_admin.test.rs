//! The dead-letter admin in process (dlq-admin.md): each call's answer,
//! and what a delete or a replay releases. A projector a served bus hands
//! failing on account 1 under PARK (or HALT) is the letter that holds its
//! handler.

use crate::angzarr_router::send::BoxFuture;
use crate::Settings;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering::SeqCst};
use std::sync::{Arc, Mutex};

use crate::angzarr_router::cpb;
use crate::angzarr_router::error::{CodedError, PayloadKind};
use crate::toys::prelude::*;
use crate::toys::{
    at, command, cover, ledger_root, no_retries, opened, registry, Account, AccountCmd,
    Declares as _, Edit as _,
};
use crate::v1::angzarr_dead_letter::Payload as Letter;
use crate::v1::{CommandBook, EventBook, UndecodablePayload};
use crate::{
    DeadLetterStore, DlqAdminError, Kernel, MemoryDeadLetters, OnHandlerFailure, Payload as _,
    Registry, RuntimeMemory,
};
use angzarr_ports::faulty::{Fault, FaultyStore};
use angzarr_ports::{DeadLetter, DeadLetterAt, KeptLetter, LetterId, ReplayOutcome, NO_ORIGIN};
use angzarr_proto_transport_distributed::v1::dead_letter_replay::Why as ReplayWhy;
use angzarr_proto_transport_distributed::v1::{
    DeadLetterReplay, ReplayDeadLetterResponse, ReplayOutcome as WireOutcome,
    ReplayWarning as WireWarning, StoredDeadLetter,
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
    /// The sequences it was handed marked resequenced, in order.
    resequenced: Arc<Mutex<Vec<u64>>>,
    /// The preview it answers each book with, if any.
    preview: Arc<Mutex<Option<angzarr_proto::Any>>>,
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
                if request.resequenced {
                    self.resequenced.lock().unwrap().push(page.plain_sequence());
                }
            }
            Ok(cpb::ProjectResponse {
                preview: self.preview.lock().unwrap().clone(),
                ..cpb::ProjectResponse::default()
            })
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

/// [`with`], `projector` declaring accepts_resequenced (decision 14.168).
fn declaring(projector: &Fails) -> Registry {
    let mut registry = registry();
    let mut descriptor = crate::toys::projector_descriptor("summary", &["account"]);
    if let Some(crate::v1::component_descriptor::Kind::Projector(declared)) = &mut descriptor.kind {
        declared.accepts_resequenced = true;
    }
    registry
        .described_projector(descriptor, projector.clone())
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
        Parked::registered(setting, with)
    }

    /// [`Parked::new`], the projector declaring accepts_resequenced.
    fn declaring(setting: OnHandlerFailure) -> Parked {
        Parked::registered(setting, declaring)
    }

    /// [`Parked::new`], the projector registered by `register`.
    fn registered(setting: OnHandlerFailure, register: fn(&Fails) -> Registry) -> Parked {
        let projector = Fails::on(cover("account", 1));
        let parked = Parked {
            registry: Arc::new(register(&projector)),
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

    /// A kernel on a served bus, as the application serving the
    /// projector runs it: its retries, setting and halts followed.
    fn kernel(&self) -> crate::Driven<'_> {
        crate::Driven::serving(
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
    let account = cover("account", 1);
    let mut letter = parked.letter().letter;
    letter.at = DeadLetterAt::Command(angzarr_ports::Uuid::from_bytes([9; 16]));
    let parks = [angzarr_ports::Park {
        stream: angzarr_ports::StreamRef::try_from(&account).unwrap(),
        letter: 0,
    }];
    let letters = [letter];
    let write = Write {
        dead_letters: &letters,
        parks: &parks,
        ..Write::by("summary")
    };
    EventStore::write(&parked.store, write).ready().unwrap();
    let mark = DeadLetterStore::park_mark(&parked.store, "summary", sref(&account));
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

/// The warnings of a resequenced replay, as the spec's enum.
const RESEQUENCED: [i32; 1] = [WireWarning::Resequenced as i32];

/// The events `letter` holds.
fn letter_events(letter: &KeptLetter) -> &EventBook {
    let Some(Letter::RejectedEvents(book)) = &letter.letter.letter.payload else {
        panic!("events: {letter:?}");
    };
    book
}

/// The position just past what `letter` holds.
fn letter_past(letter: &KeptLetter) -> u64 {
    letter_events(letter).pages.last().unwrap().plain_sequence() + 1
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
    assert!(
        replayed.warnings.is_empty(),
        "at the position: not resequenced"
    );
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
    let deleting = crate::Driven::serving(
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
    let kernel = crate::Driven::new(Kernel::new(Settings::new(bare.clone())));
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
    assert_eq!(deleted.unwrap(), crate::toys::removed());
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
    let parked = Parked::new(OnHandlerFailure::Skip);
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

/// dlq-admin.md §4, event entries (decision 14.162): a letter whose
/// handler, a projector declaring accepts_resequenced, was moved past it
/// (SKIP) is re-delivered to that handler alone:
/// its events handed once, its position never rewound, and the replay
/// recorded APPLIED, the letter no longer counting. Guards a SKIP letter
/// refused replay, one replayed by rewinding the position (handing what
/// followed it twice), and one handed again by a later run.
#[test]
fn a_passed_letters_replay_hands_its_events_once_and_nothing_twice() {
    let parked = Parked::declaring(OnHandlerFailure::Skip);
    let letters = parked.kept();
    let letter = letters[0].clone();
    let Some(Letter::RejectedEvents(book)) = &letter.letter.letter.payload else {
        panic!("events: {letter:?}");
    };
    let handed: Vec<u64> = book.pages.iter().map(EventPage::plain_sequence).collect();
    let passed = parked.position(1);
    assert!(passed >= letter_past(&letter), "passed");
    parked.projector.mended();
    let kernel = parked.kernel();
    let replayed = answered(
        kernel
            .replay_dead_letter(&parked.store, letter.id, &at(30))
            .ready(),
    );
    assert_eq!(replayed.outcome(), WireOutcome::Applied);
    let below = |seen: Vec<u64>| seen.into_iter().filter(|n| *n < passed).collect::<Vec<_>>();
    assert_eq!(
        below(parked.projector.seen_on(&cover("account", 1))),
        handed,
        "the letter's events, once, and nothing else it was moved past"
    );
    let kernel = parked.kernel();
    (kernel.handle::<Account, _>(&parked.store, deposit(1, 7, 5), &at(31)))
        .ready()
        .unwrap();
    let seen = parked.projector.seen_on(&cover("account", 1));
    assert_eq!(below(seen.clone()), handed, "never handed twice");
    let head = pages(&parked.store, &cover("account", 1)).len() as u64;
    assert_eq!(
        seen[handed.len()..],
        (passed..head).collect::<Vec<_>>(),
        "what it owed and what is new, each once"
    );
    assert_eq!(parked.position(1), head);
    let kept = kernel
        .dead_letter(&parked.store, letter.id)
        .ready()
        .unwrap();
    assert_eq!(kept.replays, [replayed]);
    let counts = DeadLetterStore::letter_counts(&parked.store)
        .ready()
        .unwrap();
    assert_eq!(
        counts.of("summary").unreplayed_letters,
        letters.len() as u64 - 1,
        "the replayed letter stops counting"
    );
}

/// The SKIP letter of [`Parked`]'s projector on account 1, below its
/// position, and the projector mended: what a resequenced replay replays.
fn passed_letter(parked: &Parked) -> KeptLetter {
    let letter = parked.kept()[0].clone();
    assert!(parked.position(1) >= letter_past(&letter), "passed");
    parked.projector.mended();
    letter
}

/// Decision 14.168 (event-receivers.md §4.1; C-1245, C-1248): a projector
/// that does not declare accepts_resequenced is not handed a replay of a
/// letter below its position: the replay is recorded FAILED,
/// ANGZARR_REASON_REPLAY_NOT_RESEQUENCEABLE with the check "projector",
/// warned as resequenced, and the letter stays as it was. Guards a replay
/// handing an older event to a read model that keeps the newer, which
/// would ignore it or overwrite newer state with it.
#[test]
fn a_projector_not_declaring_accepts_resequenced_is_refused_a_resequenced_replay() {
    let parked = Parked::new(OnHandlerFailure::Skip);
    let letter = passed_letter(&parked);
    let kernel = parked.kernel();
    let replay = &answered(
        kernel
            .replay_dead_letter(&parked.store, letter.id, &at(30))
            .ready(),
    );
    assert_eq!(replay.outcome(), WireOutcome::Failed);
    assert_eq!(replay.warnings, RESEQUENCED);
    let Some(ReplayWhy::Reason(why)) = &replay.why else {
        panic!("a reason: {replay:?}");
    };
    assert_eq!(why.code, "ANGZARR_REASON_REPLAY_NOT_RESEQUENCEABLE");
    use crate::v1::diagnostic_arg::Value;
    let args: Vec<(String, String)> = (why.typed_args.iter())
        .filter_map(|arg| match &arg.value {
            Some(Value::Text(text)) => Some((arg.name.clone(), text.clone())),
            _ => None,
        })
        .collect();
    assert!(
        args.contains(&("check".to_string(), "projector".to_string())),
        "{args:?}"
    );
    assert!(
        args.contains(&("component".to_string(), "summary".to_string())),
        "{args:?}"
    );
    assert!(
        parked.projector.seen_on(&cover("account", 1)).is_empty(),
        "nothing handed"
    );
    let kept = DeadLetterStore::kept_letter(&parked.store, letter.id).ready();
    let kept = kept.unwrap().expect("kept");
    assert_eq!(kept.letter, letter.letter, "the letter as it was");
}

/// Decision 14.168 (event-receivers.md §4.1; C-1247, C-1248): a projector
/// declaring accepts_resequenced is handed a replay of a letter below its
/// position as its event alone, ProjectRequest.resequenced set; the
/// replay is recorded APPLIED, warned as resequenced, with the preview
/// the projector answered, and its position stays. Guards a resequenced
/// book handed unmarked (the projector cannot tell it from a new one), and
/// a preview the operator never sees.
#[test]
fn a_declaring_projectors_resequenced_replay_is_marked_and_its_preview_kept() {
    let parked = Parked::declaring(OnHandlerFailure::Skip);
    let letter = passed_letter(&parked);
    let preview = crate::pack(&crate::toys::ledger::Record {
        source_sequence: 7,
        cents: 3,
    });
    *parked.projector.preview.lock().unwrap() = Some(preview.clone());
    let passed = parked.position(1);
    let kernel = parked.kernel();
    let replay = &answered(
        kernel
            .replay_dead_letter(&parked.store, letter.id, &at(30))
            .ready(),
    );
    assert_eq!(replay.outcome(), WireOutcome::Applied);
    assert_eq!(replay.warnings, RESEQUENCED);
    assert_eq!(replay.preview, Some(preview));
    let Some(Letter::RejectedEvents(book)) = &letter.letter.letter.payload else {
        panic!("events: {letter:?}");
    };
    let lettered: Vec<u64> = book.pages.iter().map(EventPage::plain_sequence).collect();
    assert_eq!(
        *parked.projector.resequenced.lock().unwrap(),
        lettered,
        "the letter's events alone, marked resequenced"
    );
    assert_eq!(parked.position(1), passed, "the position stays");
    let kept = parked
        .kernel()
        .dead_letter(&parked.store, letter.id)
        .ready();
    assert_eq!(kept.unwrap().replays, std::slice::from_ref(replay));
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
    /// Its refusal callback answers nothing: the refusal accepted.
    accepting: Arc<AtomicBool>,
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
            if self.accepting.load(SeqCst) {
                return Ok(cpb::HandleRefusalResponse::default());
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
    setting: OnHandlerFailure,
}

impl Keeping {
    /// Account 1 opened and the keeper caught up on it, its failures
    /// moved past (SKIP).
    fn new() -> Keeping {
        Keeping::under(OnHandlerFailure::Skip)
    }

    /// [`Keeping::new`], its failures under `setting`.
    fn under(setting: OnHandlerFailure) -> Keeping {
        let keeper = Keeper::default();
        let mut registry = registry();
        registry.component_policy(keeper.clone()).unwrap();
        let registry = Arc::new(registry);
        let keeping = Keeping {
            keeper,
            registry,
            store: MemoryStore::new(),
            log: Arc::new(MemoryDeadLetters::new()),
            setting,
        };
        opened(&keeping.store, &Arc::new(crate::toys::registry()), 1, 0);
        crate::toys::caught_up(&keeping.store, &keeping.registry, &cover("account", 1));
        keeping
    }

    /// A kernel on a served bus: its retries and setting followed.
    fn kernel(&self) -> crate::Driven<'_> {
        crate::Driven::serving(Kernel::new(
            Settings::new(self.registry.clone())
                .log_with(self.log.clone())
                .on_retryable(no_retries())
                .on_handler_failure(self.setting),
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

/// dlq-admin.md §4, event entries: a policy that failed on an event and
/// was moved past it (SKIP) is handed the event again by its replay, its
/// command sent once; a second replay is recorded DUPLICATE and hands
/// nothing (decision 14.168), and the position stays past. Guards a
/// policy's SKIP letter refused replay, or a replay that books the deposit
/// twice.
#[test]
fn a_passed_policy_letters_replay_sends_its_command_once() {
    let keeping = Keeping::new();
    keeping.keeper.failing.store(true, SeqCst);
    let kernel = keeping.kernel();
    let _failed = (kernel.handle::<Account, _>(&keeping.store, deposit(1, 5, 3), &at(20))).ready();
    let letter = keeping.letter();
    let passed = position(&keeping.store, "keeper", &cover("account", 1));
    assert!(keeping.recorded().is_empty(), "nothing booked");
    keeping.keeper.failing.store(false, SeqCst);
    let first = keeping.replay(letter.id, 30);
    assert_eq!(first.outcome(), WireOutcome::Applied);
    assert_eq!(
        first.warnings, RESEQUENCED,
        "below the position: resequenced (C-1248)"
    );
    assert_eq!(keeping.recorded(), [2], "the deposit booked, once");
    let again = keeping.replay(letter.id, 31);
    assert_eq!(again.outcome(), WireOutcome::Duplicate);
    assert_eq!(keeping.recorded(), [2], "never booked twice");
    assert_eq!(
        position(&keeping.store, "keeper", &cover("account", 1)),
        passed,
        "the position where it was"
    );
    assert_eq!(keeping.got(letter.id).replays, [first, again]);
}

/// The keeper's SKIP letter of a deposit to `stream`, below its position,
/// the keeper failing on it and then mended.
fn skipped_deposit(keeping: &Keeping, stream: &Cover) -> KeptLetter {
    keeping.keeper.failing.store(true, SeqCst);
    let deposit = command(stream.clone(), AccountCmd::Deposit(5).to_any()).id(3);
    let kernel = keeping.kernel();
    let _failed = (kernel.handle::<Account, _>(&keeping.store, deposit, &at(20))).ready();
    keeping.keeper.failing.store(false, SeqCst);
    keeping.letter()
}

/// Decision 14.168 (event-receivers.md §4.1): a resequenced replay's
/// reattempt that fails is recorded FAILED, warned as resequenced, and
/// parks nothing and halts nothing, its position never at the event, even
/// under PARK. Guards a failed reattempt that parks a stream its handler
/// had moved past, stopping every later event of it.
#[test]
fn a_failed_resequenced_reattempt_parks_nothing() {
    let keeping = Keeping::new();
    let letter = skipped_deposit(&keeping, &cover("account", 1));
    let passed = position(&keeping.store, "keeper", &cover("account", 1));
    keeping.keeper.failing.store(true, SeqCst);
    let parking = Kernel::new(
        Settings::new(keeping.registry.clone())
            .log_with(keeping.log.clone())
            .on_retryable(no_retries())
            .on_handler_failure(OnHandlerFailure::Park),
    );
    let replayed = (parking.replay_dead_letter(&keeping.store, letter.id, &at(30))).ready();
    let replay = answered(replayed);
    assert_eq!(replay.outcome(), WireOutcome::Failed);
    assert_eq!(replay.warnings, RESEQUENCED);
    let marks = DeadLetterStore::park_marks(&keeping.store, "keeper").ready();
    assert!(marks.unwrap().is_empty(), "nothing parked");
    assert!(!parking.halted("keeper", 0), "nothing halted");
    assert_eq!(
        position(&keeping.store, "keeper", &cover("account", 1)),
        passed
    );
}

/// Account 1's deposit of `cents` (command id `id`) handled by `kernel`
/// over `keeping`'s store, the keeper failing on it when `fails`.
fn deposited(
    keeping: &Keeping,
    kernel: &crate::Driven<'_>,
    (cents, id, t): (i64, u128, i64),
    fails: bool,
) {
    keeping.keeper.failing.store(fails, SeqCst);
    let deposit = deposit(1, cents, id);
    let _handled = (kernel.handle::<Account, _>(&keeping.store, deposit, &at(t))).ready();
    keeping.keeper.failing.store(false, SeqCst);
}

/// `keeping`'s keeper under PARK.
fn parking(keeping: &Keeping) -> crate::Driven<'_> {
    crate::Driven::serving(Kernel::new(
        Settings::new(keeping.registry.clone())
            .log_with(keeping.log.clone())
            .on_retryable(no_retries())
            .on_handler_failure(OnHandlerFailure::Park),
    ))
}

/// Every letter `keeping`'s store keeps, in id order.
fn kept_all(keeping: &Keeping) -> Vec<KeptLetter> {
    kept_in(&keeping.store)
}

/// Decision 14.168 (event-receivers.md §4.2; C-1249): a resequenced
/// replay of a stream another letter parks is HELD, never failed: recorded
/// PENDING, warned, held_by the letter parking the stream, nothing handed;
/// asked again it answers that record and records nothing new. When the
/// parking letter's replay lands the stream is caught up first (the event
/// dropped while it was parked), and then the held replay runs and is
/// recorded APPLIED, held by no letter. Guards a reattempt run ahead of
/// the event that parks its stream, out of order a second time.
#[test]
fn a_resequenced_replay_of_a_parked_stream_is_held_and_runs_once_released() {
    let keeping = Keeping::new();
    let skipping = keeping.kernel();
    deposited(&keeping, &skipping, (5, 3, 20), true);
    let parking = parking(&keeping);
    deposited(&keeping, &parking, (6, 4, 21), true);
    deposited(&keeping, &parking, (7, 5, 22), false);
    let [first, second] = kept_all(&keeping).try_into().expect("two letters");
    assert!(keeping.recorded().is_empty(), "nothing booked yet");
    let reacts = keeping.keeper.reacts.load(SeqCst);

    let held = (parking.replay_dead_letter(&keeping.store, first.id, &at(30))).ready();
    let held = answered(held);
    assert_eq!(held.outcome(), WireOutcome::Pending);
    assert_eq!(
        held.held_by, second.id.0 as i64,
        "held by the parking letter"
    );
    assert_eq!(held.warnings, RESEQUENCED);
    assert_eq!(keeping.keeper.reacts.load(SeqCst), reacts, "nothing handed");
    let again = (parking.replay_dead_letter(&keeping.store, first.id, &at(31))).ready();
    assert_eq!(answered(again), held, "that record answered");
    let kept = parking
        .dead_letter(&keeping.store, first.id)
        .ready()
        .unwrap();
    assert_eq!(
        kept.replays,
        std::slice::from_ref(&held),
        "nothing new recorded"
    );

    let released = (parking.replay_dead_letter(&keeping.store, second.id, &at(32))).ready();
    assert_eq!(answered(released).outcome(), WireOutcome::Applied);
    assert_eq!(
        keeping.recorded(),
        [3, 4, 2],
        "the parking letter's event, the one dropped behind it, then the held one"
    );
    let ran = parking
        .dead_letter(&keeping.store, first.id)
        .ready()
        .unwrap();
    let [replay] = ran.replays.as_slice() else {
        panic!("decided in place: {ran:?}");
    };
    assert_eq!(replay.outcome(), WireOutcome::Applied);
    assert_eq!(replay.held_by, 0, "held by no letter");
    assert_eq!(
        replay.replayed_at, held.replayed_at,
        "asked for when it was"
    );
    assert_eq!(replay.warnings, RESEQUENCED);
}

/// Decision 14.168 (event-receivers.md §4.2; C-1250): the replays one park
/// holds run in the order they were asked for (replayed_at, then letter
/// id), whatever order their events came in, once the stream is released,
/// here by deleting the parking letter. Guards held replays run in letter
/// or event order, which is not the operator's.
#[test]
fn held_replays_run_in_the_order_they_were_asked_for() {
    let keeping = Keeping::new();
    let skipping = keeping.kernel();
    deposited(&keeping, &skipping, (5, 3, 20), true);
    deposited(&keeping, &skipping, (6, 4, 21), true);
    let parking = parking(&keeping);
    deposited(&keeping, &parking, (7, 5, 22), true);
    let [earlier, later, parked] = kept_all(&keeping).try_into().expect("three letters");
    for (letter, t) in [(&later, 30), (&earlier, 31)] {
        let held = (parking.replay_dead_letter(&keeping.store, letter.id, &at(t))).ready();
        assert_eq!(
            held.unwrap().replay.unwrap().outcome(),
            WireOutcome::Pending
        );
    }
    let deleted = (parking.delete_dead_letter(&keeping.store, parked.id, &at(32))).ready();
    assert_eq!(deleted.unwrap(), crate::toys::removed());
    assert_eq!(keeping.recorded(), [3, 2], "asked-for order");
    for letter in [&earlier, &later] {
        let ran = parking
            .dead_letter(&keeping.store, letter.id)
            .ready()
            .unwrap();
        let outcomes: Vec<_> = ran.replays.iter().map(|r| r.outcome()).collect();
        assert_eq!(outcomes, [WireOutcome::Applied], "{ran:?}");
    }
}

/// The reason code of `replay`'s why.
fn why_code(replay: &DeadLetterReplay) -> &str {
    match &replay.why {
        Some(ReplayWhy::Reason(why)) => &why.code,
        other => panic!("a reason: {other:?}"),
    }
}

/// Decision 14.168 (event-receivers.md §4.1; C-1246): a resequenced
/// replay is validated against the stream as it is now: one whose stream
/// was purged past the event is recorded FAILED
/// ANGZARR_REASON_REPLAY_NOT_RESEQUENCEABLE, check "purged", and nothing
/// is reacted to. Guards a reattempt of an event its stream no longer
/// holds, which would act on history the purge removed.
#[test]
fn a_resequenced_replay_of_a_purged_event_is_refused() {
    let keeping = Keeping::new();
    let account = cover("account", 1);
    let letter = skipped_deposit(&keeping, &account);
    let head = pages(&keeping.store, &account).len() as u64;
    (keeping.store.purge(sref(&account), head)).ready().unwrap();
    let letters = [letter.letter.clone()];
    let write = Write {
        dead_letters: &letters,
        ..Write::by("keeper")
    };
    EventStore::write(&keeping.store, write).ready().unwrap();
    let reacts = keeping.keeper.reacts.load(SeqCst);
    let replay = keeping.replay(keeping.letter().id, 30);
    assert_eq!(replay.outcome(), WireOutcome::Failed);
    assert_eq!(
        why_code(&replay),
        "ANGZARR_REASON_REPLAY_NOT_RESEQUENCEABLE"
    );
    let Some(ReplayWhy::Reason(why)) = &replay.why else {
        unreachable!()
    };
    let check = (why.typed_args.iter()).find(|arg| arg.name == "check");
    assert_eq!(
        check.and_then(|arg| arg.value.clone()),
        Some(crate::v1::diagnostic_arg::Value::Text("purged".to_string()))
    );
    assert_eq!(
        keeping.keeper.reacts.load(SeqCst),
        reacts,
        "nothing reacted to"
    );
}

/// Decision 14.168 (event-receivers.md §4.1; C-1246): a resequenced
/// replay of an event of an edition that has since ended is recorded
/// FAILED ANGZARR_REASON_EDITION_ENDED, and nothing is reacted to. Guards
/// a reattempt that acts on an edition closed to every new input.
#[test]
fn a_resequenced_replay_on_an_ended_edition_is_refused() {
    use angzarr_ports::Editions as _;
    let keeping = Keeping::new();
    let stream = crate::toys::cover_in("account", 1, "what-if");
    crate::toys::fork(&keeping.store, &stream);
    let letter = skipped_deposit(&keeping, &stream);
    (keeping
        .store
        .end_edition("what-if", &crate::v1::EventMeta::default()))
    .ready()
    .expect("ended");
    let reacts = keeping.keeper.reacts.load(SeqCst);
    let replay = keeping.replay(letter.id, 30);
    assert_eq!(replay.outcome(), WireOutcome::Failed);
    assert_eq!(why_code(&replay), "ANGZARR_REASON_EDITION_ENDED");
    let Some(ReplayWhy::Reason(why)) = &replay.why else {
        unreachable!("a reason, by its code");
    };
    // The key's args as the store's own refusal gives them: the stream
    // apart from its edition.
    assert_eq!(
        why.flat_args(),
        [
            ("edition".to_string(), "what-if".to_string()),
            (
                "stream".to_string(),
                "account/0a000000-0000-0000-0000-000000000001".to_string()
            ),
        ]
    );
    assert_eq!(
        keeping.keeper.reacts.load(SeqCst),
        reacts,
        "nothing reacted to"
    );
}

/// dlq-admin.md §4, refusal entries (decision 14.151): a refusal callback
/// that failed is run again by its letter's replay, handed the refused
/// command as it was, and its answer sent: the replay recorded APPLIED,
/// its command booked once, a second replay recorded DUPLICATE without
/// running the callback (decision 14.168), and no later run calling the
/// callback again. Guards a refusal letter refused replay, a replay that
/// re-sends the refused command in place of the callback, or one that
/// books the translation twice.
#[test]
fn a_refusal_letters_replay_runs_the_callback_again_and_sends_its_answer_once() {
    let keeping = Keeping::new();
    keeping.keeper.translating_fails.store(true, SeqCst);
    let kernel = keeping.kernel();
    let refused = deposit(1, crate::toys::LEDGER_LIMIT + 1, 3);
    let _failed = (kernel.handle::<Account, _>(&keeping.store, refused, &at(20))).ready();
    let letter = keeping.letter();
    assert!(
        matches!(
            letter.letter.letter.payload,
            Some(Letter::RejectedRefusal(_))
        ),
        "{letter:?}"
    );
    assert_eq!(keeping.keeper.translations.load(SeqCst), 1);
    keeping.keeper.translating_fails.store(false, SeqCst);
    let first = keeping.replay(letter.id, 30);
    assert_eq!(first.outcome(), WireOutcome::Applied);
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

/// The ledger's one stream.
fn ledger_cover() -> Cover {
    Cover {
        aggregate: "ledger".to_string(),
        root: Some(ledger_root()),
        edition: None,
    }
}

/// dlq-admin.md §4, a letter that holds its handler (decision 14.163):
/// under PARK a policy's failed refusal callback parks the trigger's
/// stream, its position past the trigger with its outbox write (decision
/// 14.118). A replay that fails again is recorded FAILED, the callback's
/// failure its why, the letter kept as it was and the stream still
/// parked; one that lands sends the callback's answer and releases the
/// stream, so no later run hands the trigger again. Guards a held refusal
/// letter whose landed replay leaves its trigger to be reacted to again,
/// or whose failed replay releases the stream.
#[test]
fn a_held_refusal_letters_replay_moves_the_position_past_its_trigger_once_it_lands() {
    let keeping = Keeping::under(OnHandlerFailure::Park);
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

/// Keeping's refusal letter (its callback failing on account 1's refused
/// deposit), deleted and kept again with `edit` made to it: the letter
/// the scenario replays.
fn refusal_letter_edited(keeping: &Keeping, edit: impl FnOnce(&mut DeadLetter)) -> LetterId {
    keeping.keeper.translating_fails.store(true, SeqCst);
    let kernel = keeping.kernel();
    let refused = deposit(1, crate::toys::LEDGER_LIMIT + 1, 3);
    let _failed = (kernel.handle::<Account, _>(&keeping.store, refused, &at(20))).ready();
    let kept = keeping.letter();
    let deleted = (kernel.delete_dead_letter(&keeping.store, kept.id, &at(21))).ready();
    assert_eq!(deleted.unwrap(), crate::toys::removed());
    keeping.keeper.translating_fails.store(false, SeqCst);
    let mut letter = kept.letter;
    edit(&mut letter);
    let owner = letter.letter.source_component.clone();
    let letters = [letter];
    let write = Write {
        dead_letters: &letters,
        ..Write::by(&owner)
    };
    EventStore::write(&keeping.store, write).ready().unwrap();
    keeping.letter().id
}

/// dlq-admin.md §4, refusal entries: a refusal letter whose RefusedCommand
/// carries no trigger (one imported from a runtime that kept none) is
/// handed to its callback again all the same, never refused as ahead of
/// its handler, and its answer checked as any is: one citing a cause is
/// FAILED, ANGZARR_REASON_CAUSE_NOT_IN_BOOK, there being no trigger to
/// cite; one answering nothing lands, APPLIED. Neither moves a position,
/// there being no trigger to move past. Guards a replay that takes the
/// missing trigger for an event at sequence 0 and moves its policy's
/// position past it.
#[test]
fn a_refusal_letter_with_no_trigger_runs_its_callback_and_moves_nothing() {
    let keeping = Keeping::new();
    let id = refusal_letter_edited(&keeping, |letter| {
        letter.stream = NO_ORIGIN.to_cover();
        let Some(Letter::RejectedRefusal(request)) = &mut letter.letter.payload else {
            panic!("a refusal letter: {letter:?}");
        };
        request.trigger = None;
    });
    let account = cover("account", 1);
    let passed = position(&keeping.store, "keeper", &account);
    let translations = keeping.keeper.translations.load(SeqCst);
    let cited = keeping.replay(id, 30);
    assert_eq!(cited.outcome(), WireOutcome::Failed, "{cited:?}");
    let Some(ReplayWhy::Reason(reason)) = &cited.why else {
        panic!("a reason: {cited:?}");
    };
    assert_eq!(reason.code, "ANGZARR_REASON_CAUSE_NOT_IN_BOOK");
    assert!(keeping.recorded().is_empty(), "nothing booked");
    keeping.keeper.accepting.store(true, SeqCst);
    let accepted = keeping.replay(id, 31);
    assert_eq!(accepted.outcome(), WireOutcome::Applied, "{accepted:?}");
    assert_eq!(
        keeping.keeper.translations.load(SeqCst),
        translations + 2,
        "run again, each replay"
    );
    assert_eq!(position(&keeping.store, "keeper", &account), passed);
    assert_eq!(
        position(&keeping.store, "keeper", &NO_ORIGIN.to_cover()),
        0,
        "no position moved where there was no trigger"
    );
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
/// "account" with an aggregate "account", and a refusal of a policy
/// "summary" with a projector "summary". Guards a letter handed to a
/// component that never failed on it, or refused as ahead of a position
/// that was never its handler's.
#[test]
fn a_letter_whose_component_runs_as_another_kind_is_replayed_failed_receiver_unknown() {
    let keeping = Keeping::new();
    refusal_letter_edited(&keeping, |letter| {
        letter.letter.source_component = "summary".to_string();
        letter.letter.source_component_kind = ComponentKind::Policy as i32;
    });
    let letters = [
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
    let kernel = crate::Driven::new(Kernel::new(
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

/// [`Fails`] keeping its own position (decision 14.172): it holds none
/// (it never commits a view while failing), so the runtime writes no
/// position for it, and its letters are the call's only write.
#[derive(Clone, Default)]
struct SelfPositioned(Fails);

impl crate::angzarr_router::cpb::ProjectorService for SelfPositioned {
    fn project<'a>(
        &'a self,
        request: &'a cpb::ProjectRequest,
        _deadline: Deadline,
    ) -> BoxFuture<'a, Result<cpb::ProjectResponse, CodedError>> {
        Box::pin(async move {
            crate::angzarr_router::cpb::ProjectorService::project(&self.0, request, Deadline::NONE)
                .await
        })
    }

    fn positions<'a>(
        &'a self,
        _: &'a cpb::PositionsRequest,
        _deadline: Deadline,
    ) -> BoxFuture<'a, Result<cpb::PositionsResponse, CodedError>> {
        Box::pin(std::future::ready(Ok(cpb::PositionsResponse::default())))
    }

    fn list_positions<'a>(
        &'a self,
        _: &'a cpb::ListPositionsRequest,
        _deadline: Deadline,
    ) -> BoxFuture<'a, Result<cpb::ListPositionsResponse, CodedError>> {
        Box::pin(std::future::ready(
            Ok(cpb::ListPositionsResponse::default()),
        ))
    }

    fn clear<'a>(
        &'a self,
        _: &'a cpb::ClearRequest,
        _deadline: Deadline,
    ) -> BoxFuture<'a, Result<cpb::ClearResponse, CodedError>> {
        Box::pin(std::future::ready(Ok(cpb::ClearResponse {})))
    }

    fn advance<'a>(
        &'a self,
        _: &'a cpb::AdvanceRequest,
        _deadline: Deadline,
    ) -> BoxFuture<'a, Result<cpb::AdvanceResponse, CodedError>> {
        Box::pin(std::future::ready(Ok(cpb::AdvanceResponse {})))
    }
}

impl crate::toys::Named for SelfPositioned {
    fn name(&self) -> &str {
        "summary"
    }

    fn keeps_position(&self) -> bool {
        true
    }
}

/// The registry with `projector` registered for the accounts, keeping its
/// own position.
fn self_positioned(projector: &Fails) -> Registry {
    let mut registry = registry();
    registry
        .handler_projector(&["account"], SelfPositioned(projector.clone()))
        .unwrap();
    registry
}

/// Why (silent-error audit F4): a self-positioned projector under SKIP
/// commits its own position, so the letter its failure raises is the one
/// record of the event it passed, and the runtime writes nothing else in
/// that call. A replay of its letter that fails again raises a letter
/// whose write the store refuses (here for good, a refusal no medium
/// condition marks); it was dropped with no word, and only the host's
/// dead-letter log, which by default keeps nothing, had it. The loss is
/// logged at error, naming the component, the stream and the store's
/// failure.
#[test]
fn a_letter_a_self_positioned_projectors_replay_cannot_keep_is_logged() {
    let parked = Parked::registered(OnHandlerFailure::Skip, self_positioned);
    let letter = parked.kept()[0].clone();
    parked.projector.failing_with("toy-view-gone");
    let faulty = FaultyStore::new(parked.store.clone());
    faulty.fail([Fault::Discontinuous]);
    let logged = crate::testing::Logged::new();
    let replayed = tracing::dispatcher::with_default(&logged.dispatch(), || {
        (parked
            .kernel()
            .replay_dead_letter(&faulty, letter.id, &at(30)))
        .ready()
    });

    let writes = faulty.writes();
    let refused = writes.first().expect("a write");
    assert!(
        !refused.landed && !refused.letters.is_empty(),
        "the refused write is the replay's letter: {writes:?} {replayed:?}"
    );
    let lost = logged.of(crate::log::LETTER);
    assert_eq!(lost.len(), 1, "{lost:?}");
    assert_eq!(lost[0].level.to_string(), "ERROR");
    assert_eq!(lost[0].field("component"), Some("summary"));
    assert!(
        lost[0]
            .field("stream")
            .is_some_and(|stream| stream.starts_with("account/")),
        "{lost:?}"
    );
    assert_eq!(
        lost[0].field("reason"),
        Some("angzarr-ports-store-discontinuous")
    );
}

/// Why (silent-error audit F4, the catch-up's site): a catch-up writes
/// its call's letters after its drive and discards that write's answer
/// (`Kernel::caught_up_on`). It drops nothing: the drive keeps every
/// letter its steps raise (a refused letter write holds the item, which
/// is handed again and lettered again), and the call's own letters are
/// never handed a step, so that write has none to keep. A self-positioned
/// projector failing on account 1 under SKIP, caught up over a store that
/// refuses the first letter write: each of the stream's events is
/// lettered and kept, the refused one on its retry, and no letter is
/// written twice once kept.
#[test]
fn a_catch_ups_own_letter_write_has_no_letter_to_lose() {
    let parked = Parked::registered(OnHandlerFailure::Skip, self_positioned);
    let faulty = FaultyStore::new(parked.store.clone());
    faulty.fail([Fault::Discontinuous]);
    let scope = crate::toys::Scope::Stream(cover("account", 1));
    let caught = (parked.kernel().catch_up(&faulty, "summary", scope, &at(30))).ready();

    let writes = faulty.writes();
    let lettered = |landed: bool| -> Vec<DeadLetterAt> {
        (writes.iter())
            .filter(|write| write.landed == landed)
            .flat_map(|write| write.letters.iter().map(|(_, at, _)| *at))
            .collect()
    };
    let places: Vec<DeadLetterAt> = (0..4).map(DeadLetterAt::Sequence).collect();
    assert_eq!(
        lettered(false),
        places[..1],
        "the first refused: {writes:?}"
    );
    assert_eq!(lettered(true), places, "each kept once: {writes:?}");
    let caught = caught.expect("caught up");
    assert_eq!(caught[0].dead_lettered, 4, "{caught:?}");
    let kept: Vec<DeadLetterAt> = (parked.kept().into_iter())
        .filter(|kept| kept.letter.stream == cover("account", 1))
        .map(|kept| kept.letter.at)
        .collect();
    assert_eq!(kept, places, "every letter kept in the store");
}

//! What an operator asks of the dead letters: which he is shown, what putting
//! one back has its handler do, and what he is told. The clock is tokio's,
//! stopped: it moves only when every task waits.

use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

use angzarr_ports::faulty::{At, Fault, FaultyStore};
use angzarr_ports::memory::MemoryStore;
use angzarr_ports::EventStore as _;
use angzarr_proto::google::rpc::Code;
use angzarr_proto::v1::dead_letter_failure::Why;
use angzarr_proto::v1::DeadLetterFailure;
use angzarr_proto_transport_distributed::v1::replayed_dead_letter::Outcome;
use angzarr_proto_transport_distributed::v1::{
    catch_up_request::Scope, DiscardDeadLetterRequest, Handled, ListDeadLettersRequest,
    ReplayedDeadLetter,
};

use super::{list_dead_letters, Which};
use crate::event_handler::tests::{account, bug, Scripted, World, PROJECTOR};
use crate::event_handlers::tests::{busy, open_second};
use crate::testing::Logged;
use crate::v1::Cover;
use crate::{CodedError, DeadLetterStore, Letter, Store};

const HOUR: Duration = Duration::from_secs(3600);

/// What putting `which` of `store`'s letters back came to, one by one.
async fn put_back<S: Store + DeadLetterStore>(
    world: &World,
    store: &S,
    which: impl Into<Option<Which>>,
) -> Result<Vec<ReplayedDeadLetter>, CodedError> {
    let mut asked = world.kernel.put_back(store, which.into()).await?;
    let mut told = Vec::new();
    while let Some(one) = asked.next().await {
        told.push(one?);
    }
    Ok(told)
}

fn id_of(letter: &Letter) -> i64 {
    i64::try_from(letter.id.0).expect("an id")
}

fn handled(letter: &Letter) -> ReplayedDeadLetter {
    ReplayedDeadLetter {
        id: id_of(letter),
        outcome: Some(Outcome::Handled(Handled {})),
    }
}

/// The key of why `told`, one letter, failed again.
#[track_caller]
fn failed_again(told: &[ReplayedDeadLetter]) -> &angzarr_proto::v1::Diagnostic {
    let [one] = told else {
        panic!("one: {told:?}");
    };
    let Some(Outcome::FailedAgain(DeadLetterFailure {
        why: Some(Why::Reasons(reasons)),
        ..
    })) = &one.outcome
    else {
        panic!("failed again: {one:?}");
    };
    let [why] = &reasons.items[..] else {
        panic!("one reason: {reasons:?}");
    };
    why
}

/// A view that failed on the account's first event, two more recorded since:
/// its letter kept, and its handlers stopped. The two were not saved for it, so that
/// what it is handed is by the call that a test makes, and not by the start.
async fn failed_once(then: impl IntoIterator<Item = CodedError>) -> (Scripted, World, Letter) {
    let view = Scripted::failing(std::iter::once(bug()).chain(then));
    let world = World::projecting(&view);
    let handlers = world.running().await;
    world.commit(1).await;
    handlers.quiet().await;
    drop(handlers);
    for n in [2, 3] {
        world.commit(n).await;
    }
    world.was_without(PROJECTOR).await;
    view.0.lock().unwrap().handed.clear();
    let letter = crate::toys::one_letter(&*world.store);
    (view, world, letter)
}

/// The one line of the log for each act of `logged`: what was asked for, and
/// what it came to.
fn acts(logged: &Logged) -> Vec<(String, String)> {
    acts_named(logged, crate::log::PUT_BACK)
}

/// [`acts`], each of them `act`.
fn acts_named(logged: &Logged, act: &str) -> Vec<(String, String)> {
    let lines = logged.of(crate::log::ACTS).into_iter().map(|line| {
        assert_eq!(line.field(crate::log::ACT), Some(act));
        let field = |name| line.field(name).unwrap_or_default().to_string();
        (field(crate::log::ASKED), field(crate::log::OUTCOME))
    });
    lines.collect()
}

// ----------------------------------------------------------- putting back

/// Why (C-1159, C-1900, MANAGE-REPLAY-001, ruling 587): only the dead letter held
/// the stream, and with it goes the last sign that anything waits. Were what the
/// stream recorded since left to its next event, a quiet stream would stay behind
/// and nobody would see it. Each comes once and in order, whichever way the dead
/// letter was named.
#[tokio::test(start_paused = true)]
async fn what_waits_behind_a_dead_letter_follows_once_it_is_handled() {
    let by_id = |letter: &Letter| Which::Id(id_of(letter));
    let by_handler = |_: &Letter| Which::Handler(PROJECTOR.to_string());
    let by_stream = |_: &Letter| Which::Stream(account());
    for which in [by_id, by_handler, by_stream] as [fn(&Letter) -> Which; 3] {
        let (view, world, letter) = failed_once([]).await;
        let handlers = world.running().await;
        let told = put_back(&world, &*world.store, which(&letter)).await;
        assert_eq!(told, Ok(vec![handled(&letter)]));
        handlers.quiet().await;
        assert_eq!(view.handed(), [0, 1, 2]);
        assert_eq!((world.position(PROJECTOR), world.letters()), (3, vec![]));

        world.commit(4).await;
        handlers.quiet().await;
        assert_eq!(view.handed(), [0, 1, 2, 3], "nothing twice");
    }
}

/// Why (MANAGE-REPLAY-001, ruling 587): a stream can be a thousand events behind.
/// The operator asked about one, and hears of it as soon as it is handled; so the
/// next dead letter has its turn too.
#[tokio::test(start_paused = true)]
async fn the_answer_does_not_wait_for_what_follows_the_dead_letter() {
    let (view, world, letter) = failed_once([]).await;
    let handlers = world.running().await;
    let gate = busy(&view);
    // For the dead letter's event alone.
    gate.notify_one();
    let told = put_back(&world, &*world.store, Which::Id(id_of(&letter))).await;
    assert_eq!(told, Ok(vec![handled(&letter)]));
    // The clock moves once every task waits: the handler is at the one after it.
    tokio::time::sleep(HOUR).await;
    assert_eq!((view.handed(), world.position(PROJECTOR)), (vec![0, 1], 1));
    view.0.lock().unwrap().busy = None;
    gate.notify_one();
    handlers.quiet().await;
    assert_eq!(
        (view.handed(), world.position(PROJECTOR)),
        (vec![0, 1, 2], 3)
    );
}

/// Why (ruling 587): the stream's next event has the failed one given again ahead of
/// it, so an operator who comes after it has nothing left to do. Given once more,
/// the event would be handled twice.
#[tokio::test(start_paused = true)]
async fn a_dead_letter_that_the_next_event_cleared_is_not_there_to_put_back() {
    let (view, world, letter) = failed_once([]).await;
    let handlers = world.running().await;
    let named_before = Some(Which::Id(id_of(&letter)));
    let mut named_before = (world.kernel.put_back(&*world.store, named_before).await).expect("it");
    world.commit(4).await;
    handlers.quiet().await;
    assert_eq!((view.handed(), world.letters()), (vec![0, 1, 2, 3], vec![]));

    let gone = put_back(&world, &*world.store, Which::Id(id_of(&letter))).await;
    let gone = gone.expect_err("it has left");
    assert_eq!(gone.key, "ANGZARR_REASON_DEAD_LETTER_NOT_FOUND");
    for which in [
        Which::Handler(PROJECTOR.to_string()),
        Which::Stream(account()),
    ] {
        assert_eq!(put_back(&world, &*world.store, which).await, Ok(vec![]));
    }
    let told = named_before.next().await;
    assert_eq!(told, Some(Ok(handled(&letter))), "by the next event");
    handlers.quiet().await;
    assert_eq!(view.handed(), [0, 1, 2, 3], "nothing twice");
}

/// The view caught up on the account.
async fn caught_up(world: &World) {
    let stream = Scope::Stream(account());
    let caught = (world.kernel).catch_up(&*world.store, PROJECTOR, stream);
    let mut caught = caught.await.expect("answered");
    while let Some(one) = caught.next().await {
        one.expect("caught up");
    }
}

/// Why (C-1155): an operator who put a letter back to see whether a repair
/// helped needs the newest reason, and the first beside it. A second letter for
/// the one event would be two failures to look into where there is one.
#[tokio::test(start_paused = true)]
async fn a_letter_that_fails_again_is_the_same_and_says_why_now() {
    let closed = CodedError::new(Code::Internal, "TOY_LEDGER_CLOSED", []);
    let (view, world, before) = failed_once([closed]).await;
    let _handlers = world.running().await;
    let told = put_back(&world, &*world.store, Which::Id(id_of(&before))).await;
    let told = told.expect("answered");
    assert_eq!(failed_again(&told).code, "TOY_LEDGER_CLOSED");
    assert_eq!(view.handed(), [0], "no further");
    let after = crate::toys::one_letter(&*world.store);
    assert_eq!((after.id, after.failures), (before.id, 2));
    assert_eq!(after.first, before.first);
    assert_ne!(after.latest, before.latest);
}

/// Why (C-1159, C-1160): an event recorded while the letter's is given again waits
/// behind it. If that fails once more, the later one is not given either: it is one
/// failure more of the same letter, and the stream's next event brings them all.
#[tokio::test(start_paused = true)]
async fn an_event_that_came_beside_a_letter_that_fails_again_is_not_given() {
    let (view, world, before) = failed_once([bug()]).await;
    let handlers = world.running().await;
    let gate = busy(&view);
    let call = put_back(&world, &*world.store, Which::Id(id_of(&before)));
    let told = beside(&world, &view, call, || gate.notify_one()).await;
    failed_again(&told.expect("answered"));
    handlers.quiet().await;
    assert_eq!(view.handed(), [0], "no later one");
    let after = crate::toys::one_letter(&*world.store);
    assert_eq!((after.id, after.failures), (before.id, 2));

    world.commit(5).await;
    handlers.quiet().await;
    assert_eq!(view.handed(), [0, 0, 1, 2, 3, 4]);
    assert_eq!(world.letters(), []);
}

/// `call`, the account's fourth event recorded once `view` is at the letter's,
/// and let go on by `goes_on`.
async fn beside<T>(
    world: &World,
    view: &Scripted,
    call: impl Future<Output = T>,
    goes_on: impl FnOnce(),
) -> T {
    let beside = async {
        // The clock moves once every task waits: the handler is at the event.
        tokio::time::sleep(HOUR).await;
        assert_eq!(view.handed(), [0], "in the middle of it");
        world.commit(4).await;
        // The event is told of before the handler goes on.
        tokio::time::sleep(HOUR).await;
        view.0.lock().unwrap().busy = None;
        goes_on();
    };
    tokio::join!(call, beside).0
}

/// Why (MANAGE-REPLAY-001): the letter that was asked for is told as handled
/// though the handler fails on what waited behind it, which is a letter of its own.
/// Told as failed again, an operator would mend what is mended.
#[tokio::test(start_paused = true)]
async fn a_letter_handled_is_told_so_though_a_later_event_fails() {
    let (view, world, letter) = failed_once([]).await;
    let handlers = world.running().await;
    let gate = busy(&view);
    let call = put_back(&world, &*world.store, Which::Id(id_of(&letter)));
    let told = beside(&world, &view, call, || {
        view.0.lock().unwrap().failures.push_back(bug());
        gate.notify_one();
    });
    assert_eq!(told.await, Ok(vec![handled(&letter)]));
    handlers.quiet().await;
    let next = crate::toys::one_letter(&*world.store);
    assert_eq!(next.event.plain_sequence(), 1);
    assert_ne!(next.id, letter.id);
}

/// Why (MANAGE-REPLAY-001): the stream's next event is recorded while its
/// letter is being put back. Both ask for the stream: a turn for each would
/// hand the event twice, or the later one first.
#[tokio::test(start_paused = true)]
async fn a_letter_put_back_beside_the_next_event_hands_each_once_in_order() {
    let (view, world, letter) = failed_once([]).await;
    let handlers = world.running().await;
    let gate = busy(&view);
    let call = put_back(&world, &*world.store, Which::Id(id_of(&letter)));
    let told = beside(&world, &view, call, || gate.notify_one()).await;
    assert_eq!(told, Ok(vec![handled(&letter)]));
    handlers.quiet().await;
    assert_eq!(view.handed(), [0, 1, 2, 3]);
}

/// Why (C-1159, C-1903, ruling 587): an operator can leave in the middle. The event in
/// hand is handled all the same, or it would be done and not saved, and what waits
/// behind it follows: with the dead letter gone nothing else would show it. No further
/// dead letter is put back, and the log says that this one was not waited for.
#[tokio::test(start_paused = true)]
async fn the_stream_goes_on_though_the_operator_leaves() {
    let (view, world, letter) = failed_once([]).await;
    let handlers = world.running().await;
    let gate = busy(&view);
    let logged = Logged::new();
    let leaves = put_back(&world, &*world.store, Which::Id(id_of(&letter)));
    let left = async { tokio::time::timeout(HOUR, leaves).await };
    let left = logged.during(left).await;
    assert!(left.is_err(), "it is at the event");
    view.0.lock().unwrap().busy = None;
    gate.notify_one();
    handlers.quiet().await;
    assert_eq!(view.handed(), [0, 1, 2]);
    assert_eq!(world.position(PROJECTOR), 3);
    assert_eq!(world.letters(), []);
    let said = format!("dead letter {}", letter.id.0);
    assert_eq!(acts(&logged), [(said, "not_done: 1".to_string())]);
}

/// Why (MANAGE-REPLAY-001): one letter's event is handled and what the next letter's
/// needs is away. The operator has to hear of both: asked for again, the first is not
/// found, and nobody could tell him that it was handled.
#[tokio::test(start_paused = true)]
async fn a_letter_handled_is_told_so_before_what_is_away_for_the_next_letter() {
    let (_, world, first) = failed_once([bug()]).await;
    let handlers = world.running().await;
    // Something is recorded, so the start did not wait for its look (`toys::looked`).
    handlers.quiet().await;
    open_second(&world).await;
    handlers.quiet().await;
    drop(handlers);
    let letters = world.letters();
    let second = letters.iter().find(|letter| letter.id != first.id);
    let second = second.expect("of the second stream").clone();

    let store = Arc::new(FaultyStore::new(Arc::clone(&world.store)));
    let _handlers = world.running_over(&store).await;
    let logged = Logged::new();
    let call = async {
        let which = Some(Which::Handler(PROJECTOR.to_string()));
        let mut asked = world.kernel.put_back(&*world.store, which).await;
        let asked = asked.as_mut().expect("answered");
        let gone = angzarr_ports::Cause::new("toy-disk-gone", []);
        let lost = crate::StoreError::Lost { cause: gone };
        let faults = std::iter::repeat_n(Fault::Error(lost), 2);
        store.fail([Fault::Sound].into_iter().chain(faults));
        assert_eq!(asked.next().await, Some(Ok(handled(&first))));
        let ended = asked.next().await.expect("why").expect_err("away");
        assert_eq!(ended.key, "ANGZARR_REASON_STORE_LOST");
        assert!(asked.next().await.is_none(), "it has ended");
    };
    logged.during(call).await;
    let [(_, outcome)] = &acts(&logged)[..] else {
        panic!("one line");
    };
    let expected = "ANGZARR_REASON_STORE_LOST, handled: 1, not_done: 1";
    assert_eq!(outcome, expected);
    assert_eq!(world.letters(), [second], "as it was");
}

/// Why: a letter that its stream's next event, or another operator, took off
/// between the listing and its turn is handled, which is what was wanted. Told
/// that it does not exist, or handed again, either is wrong.
#[tokio::test(start_paused = true)]
async fn a_letter_handled_since_the_call_began_is_told_as_handled() {
    let (view, world, letter) = failed_once([]).await;
    let handlers = world.running().await;
    let which = Some(Which::Id(id_of(&letter)));
    let mut first = world.kernel.put_back(&*world.store, which).await;
    let first = first.as_mut().expect("answered");
    let second = put_back(&world, &*world.store, Which::Stream(account())).await;
    assert_eq!(second, Ok(vec![handled(&letter)]));
    let one = first.next().await.expect("one");
    assert_eq!(one, Ok(handled(&letter)));
    assert!(first.next().await.is_none());
    handlers.quiet().await;
    assert_eq!(view.handed(), [0, 1, 2], "nothing twice");
}

/// Why (MANAGE-REPLAY-001): the same where what the stream's next event needs is
/// away. That is no news of the letter: it was handled, it is gone, and the
/// operator could ask nobody again what became of it.
#[tokio::test(start_paused = true)]
async fn a_letter_handled_meanwhile_is_told_so_though_the_next_event_is_held() {
    let (view, world, letter) = failed_once([]).await;
    let store = Arc::new(FaultyStore::new(Arc::clone(&world.store)));
    let _handlers = world.running_over(&store).await;
    let which = Some(Which::Id(id_of(&letter)));
    let mut waits = world.kernel.put_back(&*world.store, which).await;
    let waits = waits.as_mut().expect("answered");
    let gone = angzarr_ports::Cause::new("toy-disk-gone", []);
    let lost = crate::StoreError::Lost { cause: gone };
    let faults = std::iter::repeat_n(Fault::Error(lost), 9);
    store.fail([Fault::Sound].into_iter().chain(faults));
    world.commit(4).await;
    // The clock moves once every task waits: the stream is held.
    tokio::time::sleep(Duration::from_millis(1)).await;
    assert_eq!(view.handed(), [0, 1], "at the next one");
    assert_eq!(waits.next().await, Some(Ok(handled(&letter))));
}

/// Why (MANAGE-BACKFILL-001, ruling 455): a catch-up asks for one event after the
/// other, over a letter as over any. It ends with its caller, or with what the
/// next event needs being away, and what is done stays done: the rest is the
/// stream's next event's, or the next catch-up's.
#[tokio::test(start_paused = true)]
async fn a_catch_up_that_clears_a_letter_ends_with_its_caller() {
    for leaves in [true, false] {
        let (view, world, _) = failed_once([]).await;
        let store = Arc::new(FaultyStore::new(Arc::clone(&world.store)));
        let handlers = world.running_over(&store).await;
        let gate = busy(&view);
        let stream = Scope::Stream(account());
        let caught = (world.kernel).catch_up(&*store, PROJECTOR, stream).await;
        let mut caught = caught.expect("answered");
        // The clock moves once every task waits: the handler is at its event.
        let waited = tokio::time::timeout(HOUR, caught.next()).await;
        assert!(waited.is_err(), "it is at the letter's");
        view.0.lock().unwrap().busy = None;
        if leaves {
            drop(caught);
            gate.notify_one();
        } else {
            let gone = angzarr_ports::Cause::new("toy-disk-gone", []);
            let lost = crate::StoreError::Lost { cause: gone };
            store.fail([Fault::Sound, Fault::Error(lost)]);
            gate.notify_one();
            let ended = caught.next().await.expect("why").expect_err("away");
            let key = coded_diagnostic::Diagnostic::code(&ended);
            assert_eq!(key, "ANGZARR_REASON_STORE_LOST");
            assert_eq!(world.position(PROJECTOR), 1, "what is done stays done");
            assert_eq!(view.handed(), [0, 1], "it ended at the next one");
            assert!(caught.next().await.is_none(), "it has ended");
        }
        handlers.quiet().await;
        assert_eq!(world.letters(), []);
        if leaves {
            assert_eq!((view.handed(), world.position(PROJECTOR)), (vec![0], 1));
        }
        caught_up(&world).await;
        assert_eq!(world.position(PROJECTOR), 3, "leaves: {leaves}");
    }
}

/// Why (C-1153): a handler renamed or removed leaves its letters. Answered as
/// handled, or taken off, its event is lost with nobody told.
#[tokio::test(start_paused = true)]
async fn a_letter_whose_handler_does_not_run_is_left_as_it_is() {
    let (view, mut world, letter) = failed_once([]).await;
    let without = World::new(crate::toys::registry(), |settings| settings);
    world.kernel = without.kernel;
    let _handlers = world.running().await;
    let told = put_back(&world, &*world.store, Which::Stream(account())).await;
    let told = told.expect("answered");
    let why = failed_again(&told);
    let expected = CodedError::spec(
        angzarr_proto::v1::AngzarrReason::DeadLetterReceiverUnknown,
        [
            ("component", PROJECTOR),
            ("component_kind", "COMPONENT_KIND_PROJECTOR"),
        ]
        .map(|(name, value)| (name.to_string(), value.to_string())),
    );
    assert_eq!(*why, expected.diagnostic());
    assert_eq!(view.handed(), [0; 0]);
    assert_eq!(world.letters(), [letter]);
}

/// Why: a host may keep the call past its handlers' stop. That says nothing of
/// any letter: "failed again, receiver unknown" would send the operator to look
/// for a handler that was removed.
#[tokio::test(start_paused = true)]
async fn a_put_back_after_the_handlers_stopped_ends_and_blames_no_letter() {
    let (_, world, letter) = failed_once([]).await;
    let handlers = world.running().await;
    let which = Some(Which::Handler(PROJECTOR.to_string()));
    let asked = world.kernel.put_back(&*world.store, which).await;
    let mut asked = asked.expect("answered");
    handlers.shutdown(Duration::ZERO).await;
    let ended = asked.next().await.expect("why").expect_err("stopped");
    let whose = angzarr_proto::unreachable::Logic::Component(PROJECTOR).args();
    let reason = angzarr_proto::v1::AngzarrReason::ComponentStopped;
    assert_eq!(ended, CodedError::spec(reason, whose));
    assert!(asked.next().await.is_none(), "it has ended");
    assert_eq!(world.letters(), [letter]);
}

/// Why (dead-letters.md, section 7: "the same dead letter counts it"): the
/// stream's next event can have the failed one handled, and fail itself, between
/// the put-back's turn and its look at the letters. The letter that stands there
/// then is of the other event: its reason, told of this one, sends the operator
/// after what is mended.
#[tokio::test(start_paused = true)]
async fn a_letter_that_another_took_the_place_of_is_not_told_with_its_reason() {
    let (_, world, letter) = failed_once([bug()]).await;
    let _handlers = world.running().await;
    let store = FaultyStore::new(Arc::clone(&world.store));
    let which = Some(Which::Id(id_of(&letter)));
    let mut asked = world.kernel.put_back(&store, which).await;
    let asked = asked.as_mut().expect("answered");
    store.before(At::Letters, |store| {
        passed(store, 0, 1);
        failed_on(store, 1);
    });
    let told = asked.next().await.expect("one");
    assert!(store.ran(At::Letters));
    assert_eq!(told, Ok(handled(&letter)));
}

/// Another turn of the handler gives the account's event `sequence` up.
fn failed_on(store: &MemoryStore, sequence: u64) {
    let root = crate::StreamRef::try_from(&account())
        .expect("a stream")
        .root;
    let stream = crate::StreamRef::main("account", root);
    let failure = angzarr_ports::contract::fails(stream, sequence, 1, 7);
    let failed = angzarr_ports::contract::put_failure(store, PROJECTOR, &failure);
    crate::testing::block_on_ready(failed).expect("its letter kept");
}

/// Another copy of the handler goes from `expected` to `next` on the account.
fn passed(store: &MemoryStore, expected: u64, next: u64) {
    let cover = account();
    let marks = [angzarr_ports::Mark {
        stream: crate::StreamRef::try_from(&cover).expect("a stream"),
        expected,
        next,
    }];
    let write = store.write(angzarr_ports::Write::marks(PROJECTOR, &marks));
    crate::testing::block_on_ready(write).expect("written");
}

/// Why (C-1029, C-1030, C-1903): a mistyped number must not look like success,
/// a request that names nothing must not mean every letter, and each is in the
/// log for who asks later.
#[tokio::test(start_paused = true)]
async fn a_call_that_names_no_letter_changes_nothing_and_says_so() {
    let (view, world, letter) = failed_once([]).await;
    let _handlers = world.running().await;
    let nameless = Cover {
        aggregate: String::new(),
        ..account()
    };
    let trial = Cover {
        edition: Some("what-if".to_string()),
        ..account()
    };
    let invalid = "ANGZARR_REASON_DEAD_LETTER_QUERY_INVALID";
    let missing = "ANGZARR_REASON_DEAD_LETTER_NOT_FOUND";
    let cases = [
        (None, Code::InvalidArgument, invalid, ("field", "which")),
        (
            Some(Which::Handler(String::new())),
            Code::InvalidArgument,
            invalid,
            ("field", "which"),
        ),
        (
            Some(Which::Stream(nameless)),
            Code::InvalidArgument,
            invalid,
            ("field", "stream"),
        ),
        (
            Some(Which::Stream(trial)),
            Code::InvalidArgument,
            invalid,
            ("field", "stream.edition"),
        ),
        (Some(Which::Id(99)), Code::NotFound, missing, ("id", "99")),
        (Some(Which::Id(0)), Code::NotFound, missing, ("id", "0")),
        (Some(Which::Id(-1)), Code::NotFound, missing, ("id", "-1")),
    ];
    for (which, code, key, (name, value)) in cases {
        let logged = Logged::new();
        let refused = logged.during(put_back(&world, &*world.store, which)).await;
        let refused = refused.expect_err(key);
        assert_eq!((refused.code, &*refused.key), (code, key));
        assert_eq!(refused.args.get(name).map(String::as_str), Some(value));
        let [(_, outcome)] = &acts(&logged)[..] else {
            panic!("one line");
        };
        assert_eq!(outcome, key);
    }
    let logged = Logged::new();
    let none = put_back(&world, &*world.store, Which::Handler("nobody".to_string()));
    assert_eq!(logged.during(none).await, Ok(vec![]));
    let said = ("every one of nobody".to_string(), "none".to_string());
    assert_eq!(acts(&logged), [said]);
    assert_eq!(view.handed(), [0; 0]);
    assert_eq!(world.letters(), [letter]);
}

/// The account's three events deleted.
#[cfg(feature = "delete")]
fn deleted(store: &MemoryStore) {
    let cover = account();
    let stream = crate::StreamRef::try_from(&cover).expect("a stream");
    let meta = crate::v1::EventMeta::default();
    let deleted = angzarr_ports::Delete::delete(store, stream, 3, &meta, &[]);
    crate::testing::block_on_ready(deleted).expect("deleted");
}

/// That `told` says of `letter` that there is none such.
#[cfg(feature = "delete")]
#[track_caller]
fn assert_gone(told: Result<ReplayedDeadLetter, CodedError>, letter: &Letter) {
    let told = [told.expect("answered")];
    let why = failed_again(&told);
    assert_eq!(why.code, "ANGZARR_REASON_DEAD_LETTER_NOT_FOUND");
    let id = ("id".to_string(), letter.id.0.to_string());
    assert_eq!(why.flat_args().into_iter().collect::<Vec<_>>(), [id]);
}

/// Why: a letter whose stream is deleted before its turn has no event left to
/// handle, and its handler is given the delete alone. Told as handled, an
/// operator believes in a payment that was never booked; told with the reason
/// for which the handler failed on the delete, he mends another failure.
#[cfg(feature = "delete")]
#[tokio::test(start_paused = true)]
async fn a_letter_whose_event_was_deleted_meanwhile_is_not_told_as_handled() {
    for fails_on_the_delete in [false, true] {
        let failures = fails_on_the_delete.then(bug);
        let (view, world, letter) = failed_once(failures).await;
        let _handlers = world.running().await;
        let which = Some(Which::Id(id_of(&letter)));
        let mut asked = world.kernel.put_back(&*world.store, which).await;
        let asked = asked.as_mut().expect("answered");
        deleted(&world.store);
        assert_gone(asked.next().await.expect("one"), &letter);
        assert_eq!(view.handed(), [3], "the delete alone");
    }
}

/// Why: handling an event may be what has its stream deleted. It was handled
/// all the same, though nothing of it is left when that is looked up.
#[cfg(feature = "delete")]
#[tokio::test(start_paused = true)]
async fn a_letter_whose_event_was_deleted_once_handled_is_told_as_handled() {
    let (view, world, letter) = failed_once([]).await;
    let _handlers = world.running().await;
    let store = FaultyStore::new(Arc::clone(&world.store));
    let which = Some(Which::Id(id_of(&letter)));
    let mut asked = world.kernel.put_back(&store, which).await;
    let asked = asked.as_mut().expect("answered");
    store.before(At::Read, |store| {
        deleted(store);
        // Its handler goes on by itself meanwhile.
        let at = crate::toys::position(&**store, PROJECTOR, &account());
        passed(store, at, 4);
    });
    let told = asked.next().await.expect("one");
    assert!(store.ran(At::Read));
    assert_eq!(told, Ok(handled(&letter)));
    assert_eq!(view.handed()[0], 0);
}

// --------------------------------------------------------------- the list

/// The ids of each page of `store`'s letters, `size` asked for, to the last.
async fn paged(store: &impl DeadLetterStore, size: i32) -> Vec<Vec<i64>> {
    let mut request = ListDeadLettersRequest {
        page_size: size,
        ..ListDeadLettersRequest::default()
    };
    let mut pages = Vec::new();
    loop {
        let page = list_dead_letters(store, &request).await.expect("listed");
        pages.push(page.dead_letters.iter().map(|one| one.id).collect());
        if page.next_page_token.is_empty() {
            return pages;
        }
        request.page_token = page.next_page_token;
    }
}

/// Why (C-1904, C-1032): an operator who goes on to the last page has seen every
/// letter once; and a last page that is full must not promise another.
#[tokio::test(start_paused = true)]
async fn every_letter_is_on_one_page() {
    let view = Scripted::failing([bug(), bug()]);
    let world = World::projecting(&view);
    let handlers = world.running().await;
    world.commit(1).await;
    open_second(&world).await;
    handlers.quiet().await;
    let ids: Vec<i64> = world.letters().iter().map(id_of).collect();
    assert_eq!(ids.len(), 2);
    let store = &*world.store;
    assert_eq!(paged(store, 1).await, [[ids[0]], [ids[1]]]);
    for size in [0, 2, i32::MAX] {
        assert_eq!(
            paged(store, size).await,
            std::slice::from_ref(&ids),
            "{size}"
        );
    }
    let of = |handler: &str, stream| ListDeadLettersRequest {
        handler: handler.to_string(),
        stream,
        ..ListDeadLettersRequest::default()
    };
    for (request, count) in [
        (of(PROJECTOR, None), 2),
        (of("nobody", None), 0),
        (of("", Some(account())), 1),
        (of("nobody", Some(account())), 0),
    ] {
        let page = list_dead_letters(store, &request).await.expect("listed");
        assert_eq!(page.dead_letters.len(), count, "{request:?}");
    }
}

/// Why (C-1030): a token cut in a script reads as the first page, and an
/// operator goes round for ever.
#[tokio::test]
async fn a_page_that_cannot_be_is_refused() {
    let nameless = Cover {
        root: None,
        ..account()
    };
    let trial = Cover {
        edition: Some("what-if".to_string()),
        ..account()
    };
    let asks = |field: &str| {
        let mut request = ListDeadLettersRequest::default();
        match field {
            "page_token" => request.page_token = "garbage".to_string(),
            "page_size" => request.page_size = -1,
            "stream.edition" => request.stream = Some(trial.clone()),
            _ => request.stream = Some(nameless.clone()),
        }
        request
    };
    let store = crate::testing::MemoryStore::new();
    for field in ["page_token", "page_size", "stream", "stream.edition"] {
        let refused = list_dead_letters(&store, &asks(field)).await;
        let refused = refused.expect_err(field);
        assert_eq!(refused.key, "ANGZARR_REASON_DEAD_LETTER_QUERY_INVALID");
        assert_eq!(refused.args.get("field").map(String::as_str), Some(field));
    }
}

/// A store whose letters cannot be read.
struct Unread;

impl DeadLetterStore for Unread {
    async fn letters(
        &self,
        _: Option<&str>,
        _: Option<crate::StreamRef<'_>>,
        _: Option<crate::LetterId>,
        _: usize,
    ) -> Result<Vec<Letter>, crate::StoreError> {
        let cause = angzarr_ports::Cause::new("toy-away", []);
        Err(crate::StoreError::transient(cause))
    }

    async fn next_passing(
        &self,
        _: Option<(angzarr_ports::Timestamp, crate::LetterId)>,
    ) -> Result<Option<(angzarr_ports::Timestamp, crate::LetterId)>, crate::StoreError> {
        let cause = angzarr_ports::Cause::new("toy-away", []);
        Err(crate::StoreError::transient(cause))
    }

    async fn discard(&self, _: crate::LetterId, _: bool) -> Result<bool, crate::StoreError> {
        let cause = angzarr_ports::Cause::new("toy-away", []);
        Err(crate::StoreError::transient(cause))
    }
}

/// Why (C-1031): letters that cannot be read must not look like none.
#[tokio::test]
async fn while_the_store_is_away_letters_are_neither_shown_nor_put_back() {
    let key = "ANGZARR_REASON_STORE_UNAVAILABLE";
    let listed = list_dead_letters(&Unread, &ListDeadLettersRequest::default()).await;
    let listed = listed.expect_err(key);
    assert_eq!((listed.code, &*listed.key), (Code::Unavailable, key));
    for which in [Which::Id(8), Which::Handler(PROJECTOR.to_string())] {
        let refused = super::all_named(&Unread, Some(&which)).await.err();
        assert_eq!(refused.expect(key).key, key);
    }
}

/// Why (C-1903, C-1031, C-1029): an operator's act is told in one line, what it came to
/// among it: that the dead letter is gone, that there was none, or why nobody can say.
#[tokio::test(start_paused = true)]
async fn throwing_a_dead_letter_out_is_told_in_one_line() {
    let (_, world, letter) = failed_once([]).await;
    let store = FaultyStore::new(Arc::clone(&world.store));
    let id = id_of(&letter);
    // Of what is no only copy, that a caller would lose one changes nothing (C-2599).
    let request = DiscardDeadLetterRequest {
        id,
        lose_only_copy: true,
    };
    let logged = Logged::new();
    let throw_out = async || {
        logged
            .during(world.kernel.discard_dead_letter(&store, &request))
            .await
    };
    let gone = angzarr_ports::Cause::new("toy-disk-gone", []);
    store.refuse_writes(Some(crate::StoreError::Lost { cause: gone }));
    let lost = throw_out().await.expect_err("away").key;
    assert_eq!(world.letters(), [letter], "as it was");
    store.refuse_writes(None);
    throw_out().await.expect("thrown out");
    assert_eq!(world.letters(), []);
    let none = throw_out().await.expect_err("none").key;
    let told: Vec<_> = acts_named(&logged, crate::log::THROW_OUT);
    let asked = format!("dead letter {id}");
    let told_of = [&lost, "gone: 1", &none].map(|outcome| (asked.clone(), outcome.to_string()));
    assert_eq!(told, told_of);
    assert!(logged.of(crate::log::FACT).is_empty());
    assert_eq!(world.position(PROJECTOR), 0, "its stream waits as it did");
}

/// Why (dead-letters.md, section 7): with the store gone in the middle, what
/// became of a letter cannot be told, and the call says so. "Failed again"
/// would send the operator to the handler.
#[tokio::test(start_paused = true)]
async fn a_store_that_goes_away_ends_the_call() {
    let (_, world, letter) = failed_once([]).await;
    let store = Arc::new(FaultyStore::new(Arc::clone(&world.store)));
    let _handlers = world.running_over(&store).await;
    let gone = angzarr_ports::Cause::new("toy-disk-gone", []);
    store.refuse_writes(Some(crate::StoreError::Lost { cause: gone }));
    let logged = Logged::new();
    let call = put_back(&world, &*store, Which::Id(id_of(&letter)));
    let ended = logged.during(call).await.expect_err("away");
    let key = "ANGZARR_REASON_STORE_LOST";
    assert_eq!((ended.code, &*ended.key), (Code::Unavailable, key));
    let [(_, outcome)] = &acts(&logged)[..] else {
        panic!("one line");
    };
    assert_eq!(*outcome, format!("{key}, not_done: 1"));
    assert_eq!(world.letters(), [letter], "as it was");
}

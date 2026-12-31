//! What an operator asks of the dead letters: which he is shown, what putting
//! one back has its handler do, and what he is told. The clock is tokio's,
//! stopped: it moves only when every task waits.

use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

use angzarr_ports::faulty::{Fault, FaultyStore};
use angzarr_proto::google::rpc::Code;
use angzarr_proto_transport_distributed::v1::{
    catch_up_request::Scope, DiscardDeadLetterRequest, ListDeadLettersRequest,
    ReplayDeadLettersResponse,
};

use super::{list_dead_letters, Which};
use crate::event_handler::tests::{account, bug, Scripted, World, PROJECTOR};
use crate::event_handlers::tests::{busy, open_second};
use crate::testing::Logged;
use crate::v1::Cover;
use crate::{CodedError, DeadLetterStore, Letter, Store};

const HOUR: Duration = Duration::from_secs(3600);

/// What putting `which` of `store`'s letters back is answered.
async fn put_back<S: Store + DeadLetterStore>(
    world: &World,
    store: &S,
    which: impl Into<Option<Which>>,
) -> Result<ReplayDeadLettersResponse, CodedError> {
    world.kernel.put_back(store, which.into()).await
}

fn id_of(letter: &Letter) -> i64 {
    i64::try_from(letter.id.0).expect("an id")
}

/// The answer that `letters` were put back.
fn back(letters: &[&Letter]) -> Result<ReplayDeadLettersResponse, CodedError> {
    Ok(ReplayDeadLettersResponse {
        put_back: letters.iter().map(|letter| id_of(letter)).collect(),
        not_put_back: Vec::new(),
    })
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
        assert_eq!(told, back(&[&letter]));
        handlers.quiet().await;
        assert_eq!(view.handed(), [0, 1, 2]);
        assert_eq!((world.position(PROJECTOR), world.letters()), (3, vec![]));

        world.commit(4).await;
        handlers.quiet().await;
        assert_eq!(view.handed(), [0, 1, 2, 3], "nothing twice");
    }
}

/// Why (MANAGE-REPLAY-001, C-1903): what an event needs may be away for days. The operator
/// is told that it is given again, one line of the log says so, and from there on the dead
/// letter is on no list, though the try is not over.
#[tokio::test(start_paused = true)]
async fn the_answer_does_not_wait_for_the_try() {
    let (view, world, letter) = failed_once([]).await;
    let handlers = world.running().await;
    let gate = busy(&view);
    let logged = Logged::new();
    let call = put_back(&world, &*world.store, Which::Id(id_of(&letter)));
    assert_eq!(logged.during(call).await, back(&[&letter]));
    let said = format!("dead letter {}", letter.id.0);
    assert_eq!(acts(&logged), [(said, "put_back: 1".to_string())]);
    // The clock moves once every task waits: the handler is at the event.
    tokio::time::sleep(HOUR).await;
    assert_eq!((view.handed(), world.position(PROJECTOR)), (vec![0], 0));
    assert_eq!(world.letters(), []);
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
        assert_eq!(put_back(&world, &*world.store, which).await, back(&[]));
    }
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

/// Why (C-1155): an operator who put a dead letter back to see whether a repair helped finds
/// what became of it on the queue, and as an alert: a new one, whose number nobody has read
/// yet, and why its event fails now.
#[tokio::test(start_paused = true)]
async fn one_that_fails_again_is_a_new_one_and_says_why() {
    let closed = CodedError::new(Code::Internal, "TOY_LEDGER_CLOSED", []);
    let (view, world, before) = failed_once([closed]).await;
    let handlers = world.running().await;
    let told = put_back(&world, &*world.store, Which::Id(id_of(&before))).await;
    assert_eq!(told, back(&[&before]));
    handlers.quiet().await;
    assert_eq!(view.handed(), [0], "no further");
    let after = crate::toys::one_letter(&*world.store);
    assert_ne!(after.id, before.id);
    assert_eq!(crate::toys::last_code(&after), "TOY_LEDGER_CLOSED");
}

/// Why (C-1159, C-1160): an event recorded while the letter's is given again waits
/// behind it. If that fails once more, the later one is not given either: there is one
/// dead letter, and the stream's next event brings them all.
#[tokio::test(start_paused = true)]
async fn an_event_that_came_beside_a_letter_that_fails_again_is_not_given() {
    let (view, world, before) = failed_once([bug()]).await;
    let handlers = world.running().await;
    let gate = busy(&view);
    let call = put_back(&world, &*world.store, Which::Id(id_of(&before)));
    let told = beside(&world, &view, call, || gate.notify_one()).await;
    told.expect("answered");
    handlers.quiet().await;
    assert_eq!(view.handed(), [0], "no later one");
    let after = crate::toys::one_letter(&*world.store);
    assert_ne!(after.id, before.id);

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
    assert_eq!(told, back(&[&letter]));
    handlers.quiet().await;
    assert_eq!(view.handed(), [0, 1, 2, 3]);
}

/// Why (MANAGE-REPLAY-001): two operators put the same dead letter back. It has left the
/// queue with the first, and the second's call must not have the event tried twice.
#[tokio::test(start_paused = true)]
async fn a_dead_letter_is_put_back_once() {
    let (view, world, letter) = failed_once([]).await;
    let handlers = world.running().await;
    let gate = busy(&view);
    let first = put_back(&world, &*world.store, Which::Id(id_of(&letter))).await;
    assert_eq!(first, back(&[&letter]));
    let second = put_back(&world, &*world.store, Which::Id(id_of(&letter))).await;
    let second = second.expect_err("it has left the queue");
    assert_eq!(second.key, "ANGZARR_REASON_DEAD_LETTER_NOT_FOUND");
    let rest = put_back(&world, &*world.store, Which::Stream(account())).await;
    assert_eq!(rest, back(&[]));
    view.0.lock().unwrap().busy = None;
    gate.notify_one();
    handlers.quiet().await;
    assert_eq!(view.handed(), [0, 1, 2], "nothing twice");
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

/// Why (C-1153, C-1180): a handler that was renamed or removed leaves its dead letters, and a
/// suspended one is handed nothing. Off the queue, their events would be lost with nobody
/// told; and one reason for each of a thousand hides the next handler's.
#[tokio::test(start_paused = true)]
async fn the_letters_of_a_handler_that_takes_none_stay_and_the_answer_says_why_once() {
    use angzarr_proto::v1::AngzarrReason::{DeadLetterHandlerSuspended, DeadLetterReceiverUnknown};
    for suspended in [false, true] {
        let view = Scripted::failing([bug(), bug()]);
        let mut world = World::projecting(&view);
        let handlers = world.running().await;
        world.commit(1).await;
        open_second(&world).await;
        handlers.quiet().await;
        drop(handlers);
        let letters = world.letters();
        assert_eq!(letters.len(), 2);
        view.0.lock().unwrap().handed.clear();
        let component = ("component", PROJECTOR);
        let (reason, args) = if suspended {
            let suspended = angzarr_ports::Suspended {
                suspension: crate::Suspension::of_handler(PROJECTOR),
                since: angzarr_ports::Timestamp::UNIX_EPOCH,
            };
            let put = angzarr_ports::RuntimeStore::suspend(&*world.store, &suspended).await;
            put.expect("suspended");
            (DeadLetterHandlerSuspended, vec![component])
        } else {
            world.kernel = World::new(crate::toys::registry(), |settings| settings).kernel;
            let kind = ("component_kind", "COMPONENT_KIND_PROJECTOR");
            (DeadLetterReceiverUnknown, vec![component, kind])
        };
        let args = args.into_iter();
        let args = args.map(|(name, value)| (name.to_string(), value.to_string()));
        let handlers = world.running().await;
        let logged = Logged::new();
        let call = put_back(&world, &*world.store, Which::Handler(PROJECTOR.to_string()));
        let told = logged.during(call).await.expect("answered");
        handlers.quiet().await;
        let why = CodedError::spec(reason, args).diagnostic();
        assert_eq!((told.put_back, told.not_put_back), (vec![], vec![why]));
        let said = (
            format!("every one of {PROJECTOR}"),
            "not_put_back: 2".to_string(),
        );
        assert_eq!(acts(&logged), [said]);
        assert_eq!(view.handed(), [0; 0]);
        assert_eq!(world.letters(), letters);
    }
}

/// Why: a host may keep the call past its handlers' stop. "Receiver unknown" would send the
/// operator to look for a handler that was removed.
#[tokio::test(start_paused = true)]
async fn a_put_back_after_the_handlers_stopped_says_so_and_leaves_the_letter() {
    let (_, world, letter) = failed_once([]).await;
    let ended = put_back(&world, &*world.store, Which::Id(id_of(&letter))).await;
    let whose = angzarr_proto::unreachable::Logic::Component(PROJECTOR).args();
    let reason = angzarr_proto::v1::AngzarrReason::ComponentStopped;
    assert_eq!(ended, Err(CodedError::spec(reason, whose)));
    assert_eq!(world.letters(), [letter]);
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
    assert_eq!(logged.during(none).await, back(&[]));
    let said = ("every one of nobody".to_string(), "none".to_string());
    assert_eq!(acts(&logged), [said]);
    assert_eq!(view.handed(), [0; 0]);
    assert_eq!(world.letters(), [letter]);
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

    async fn letters_given_again(
        &self,
        handler: Option<&str>,
        stream: Option<crate::StreamRef<'_>>,
        after: Option<crate::LetterId>,
        limit: usize,
    ) -> Result<Vec<Letter>, crate::StoreError> {
        self.letters(handler, stream, after, limit).await
    }

    async fn give_again(
        &self,
        id: crate::LetterId,
        _: angzarr_ports::Timestamp,
    ) -> Result<bool, crate::StoreError> {
        self.discard(id, true).await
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

/// Why (dead-letters.md, section 7): a dead letter leaves the queue by a write. If that does
/// not land, it is there still, and the call must not say that it was put back.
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

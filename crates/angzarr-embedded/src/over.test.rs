//! What a message to a stream that is over leaves (BUS-STUCK-008): the event's dead
//! letter, behind a handler that goes on. The clock is tokio's, stopped: it moves only
//! when every task waits.

use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::SeqCst};
use std::sync::Arc;

use angzarr_ports::faulty::{At, Fault};
use angzarr_ports::DeadLetterStore as _;
use angzarr_proto::google::rpc::Code;
use angzarr_proto_transport_distributed::v1::replay_dead_letters_request::Which;
use angzarr_proto_transport_distributed::v1::replayed_dead_letter::Outcome;

use super::cpb;
use super::direct_tests::{does, notes, Does, Message, Rule, World, POLICY};
use crate::toys::cover;
use crate::v1::AngzarrReason;
use crate::{CodedError, Letter, Why};

const ENDED: &str = "ANGZARR_REASON_STREAM_ENDED";
const DELETED: &str = "ANGZARR_REASON_STREAM_DELETED";
/// Stock streams: one that was ended, one that was deleted, and one that takes.
const OF_ENDED: u128 = 7;
const OF_DELETED: u128 = 8;
const TAKES: u128 = 9;

/// A world whose policy answers an order's event 10 with `answer`'s messages, two of
/// its stock streams being over.
fn world(answer: impl Fn() -> Vec<cpb::Output> + Send + Sync + 'static) -> World {
    let world = World::usual([Rule::new((POLICY, "order"), move |value, _| match value {
        10 => answer(),
        _ => Vec::new(),
    })]);
    is_over(&world);
    world
}

fn is_over(world: &World) {
    for (n, reason) in [(OF_ENDED, ENDED), (OF_DELETED, DELETED)] {
        let over = Does::Fails(Code::FailedPrecondition, reason);
        world.desk.answers(&cover("stock", n), [over; 9]);
    }
}

/// Why `letter`'s event last failed: each reason, and the stream that it names.
fn reasons(letter: &Letter) -> Vec<&str> {
    let Why::Reasons(reasons) = &letter.latest.why else {
        panic!("reasons: {letter:?}");
    };
    reasons.items.iter().map(|one| &*one.code).collect()
}

/// The one dead letter there is: of its event, whether the handler went on, why, and
/// how often it failed.
#[track_caller]
fn the_letter(world: &World) -> (u64, bool, Vec<String>, u32) {
    let letter = crate::toys::one_letter(world.store.inner());
    let why = reasons(&letter).into_iter().map(str::to_string).collect();
    (
        letter.event.plain_sequence(),
        letter.behind,
        why,
        letter.failures,
    )
}

fn behind(reason: &str, failures: u32) -> (u64, bool, Vec<String>, u32) {
    (0, true, vec![reason.to_string()], failures)
}

/// What an operator is told who puts the one dead letter there is back.
async fn put_back(world: &World) -> Result<Option<Outcome>, CodedError> {
    let id = crate::toys::one_letter(world.store.inner()).id;
    put_back_of(world, id).await
}

async fn put_back_of(world: &World, id: crate::LetterId) -> Result<Option<Outcome>, CodedError> {
    let id = i64::try_from(id.0).expect("an id");
    let mut asked = (world.kernel)
        .put_back(&*world.store, Some(Which::Id(id)))
        .await?;
    let told = asked.next().await.expect("one")?;
    Ok(told.outcome)
}

/// The key of why it failed again.
#[track_caller]
fn failed_again(told: Result<Option<Outcome>, CodedError>) -> String {
    let Ok(Some(Outcome::FailedAgain(failure))) = told else {
        panic!("failed again: {told:?}");
    };
    let Some(angzarr_proto::v1::dead_letter_failure::Why::Reasons(reasons)) = failure.why else {
        panic!("reasons");
    };
    reasons.items[0].code.clone()
}

// ------------------------------------------------- the messages of one answer

/// Why (C-2521): each stream that is over is a mistake of its own, so a person reads
/// each on the one dead letter of the event, once however many messages went there. The
/// messages are in no part of it: they may be about somebody who was deleted.
#[tokio::test(start_paused = true)]
async fn the_dead_letter_names_each_stream_that_was_over_once() {
    let world = world(|| {
        vec![
            does("stock", OF_ENDED, 1),
            notes("stock", OF_DELETED, 2),
            notes("stock", OF_ENDED, 3),
            does("stock", TAKES, 4),
        ]
    });
    let live = world.started().await;
    world.records("order", 1, 10).await;
    live.quiet().await;
    let letter = crate::toys::one_letter(world.store.inner());
    let mut why = reasons(&letter);
    why.sort_unstable();
    assert_eq!(why, [DELETED, ENDED]);
    assert_eq!((letter.behind, letter.failures), (true, 1));
    assert_eq!(
        (letter.passes, letter.counts),
        (false, false),
        "for a person alone"
    );
    assert_eq!((world.stands_at(1), world.alerts()), (1, 1));
    assert_eq!(world.recorded("stock", TAKES), [4]);
}

/// Why (396, 754): only where nothing is left to be done in order does the handler go
/// on. Beside a stream that was over, a message that failed for good holds the event,
/// whichever was sent first; its dead letter says both, and once that one is taken the
/// event is behind, on the same dead letter. The message that was taken stands once.
#[tokio::test(start_paused = true)]
async fn a_message_that_failed_beside_one_to_a_stream_that_is_over_holds_the_event() {
    let fails = 6;
    let orders: [[u128; 3]; 2] = [[OF_ENDED, TAKES, fails], [fails, OF_ENDED, TAKES]];
    for order in orders {
        let world = world(move || order.map(|n| does("stock", n, 1)).to_vec());
        let broken = Does::Fails(Code::Internal, "test-broken");
        world.desk.answers(&cover("stock", fails), [broken]);
        let live = world.started().await;
        world.records("order", 1, 10).await;
        live.quiet().await;
        let held = crate::toys::one_letter(world.store.inner());
        let mut why = reasons(&held);
        why.sort_unstable();
        assert_eq!(why, [ENDED, "test-broken"], "{order:?}");
        assert_eq!((held.behind, world.stands_at(1)), (false, 0));
        assert_eq!(world.asked(POLICY), [10]);

        world.records("order", 1, 11).await;
        live.quiet().await;
        assert_eq!(world.asked(POLICY), [10, 10, 11], "it is given first");
        assert_eq!(the_letter(&world), behind(ENDED, 2));
        assert_eq!(crate::toys::one_letter(world.store.inner()).id, held.id);
        assert_eq!(world.recorded("stock", TAKES), [1], "once");
        assert_eq!(world.recorded("stock", fails), [1]);
    }
}

/// Why (C-1487, 396): what is over needs no second try, and what may pass does: it has
/// its few, and only then is the event done with.
#[tokio::test(start_paused = true)]
async fn a_message_that_may_pass_has_its_tries_beside_one_to_a_stream_that_is_over() {
    let passes = 6;
    for order in [[OF_ENDED, passes], [passes, OF_ENDED]] {
        let world = world(move || order.map(|n| does("stock", n, 1)).to_vec());
        let busy = Does::Fails(Code::Unavailable, "test-busy");
        world.desk.answers(&cover("stock", passes), [busy; 2]);
        let live = world.started().await;
        world.records("order", 1, 10).await;
        live.quiet().await;
        assert_eq!(the_letter(&world), behind(ENDED, 1), "{order:?}");
        assert_eq!((world.stands_at(1), world.alerts()), (1, 1));
        assert_eq!(world.recorded("stock", passes), [1]);
        assert_eq!(world.desk.reached(&cover("stock", OF_ENDED)).len(), 1);
    }
}

/// Why (C-2506): while a target is away its message is still to be taken in order, so
/// the event waits and has no dead letter yet, whatever else of it is settled.
#[tokio::test(start_paused = true)]
async fn a_target_that_is_away_holds_the_event_until_it_is_back() {
    let away = 6;
    for order in [[OF_ENDED, away], [away, OF_ENDED]] {
        let world = world(move || order.map(|n| does("stock", n, 1)).to_vec());
        let gone = || std::iter::repeat_n(Does::Away, 1000);
        world.desk.answers(&cover("stock", away), gone());
        world.desk.answers(
            &cover("stock", OF_ENDED),
            std::iter::repeat_n(Does::Fails(Code::FailedPrecondition, ENDED), 1000),
        );
        let live = world.started().await;
        world.records("order", 1, 10).await;
        world.records("order", 1, 11).await;
        tokio::time::sleep(std::time::Duration::from_secs(600)).await;
        assert_eq!((world.letters(), world.stands_at(1)), (vec![], 0));
        assert!(!world.asked(POLICY).contains(&11));

        world.desk.answers(&cover("stock", away), []);
        live.quiet().await;
        assert_eq!(the_letter(&world), behind(ENDED, 1), "{order:?}");
        assert_eq!(world.recorded("stock", away), [1]);
        assert_eq!(
            (world.stands_at(1), world.asked(POLICY).last()),
            (2, Some(&11))
        );
    }
}

// --------------------------------------------------- what comes between

/// Why (BUS-STUCK-008): were the dead letter one write and the position another, a crash
/// between them would keep a dead letter whose event is given again, or lose the only
/// sign of the mistake. However the one write ends, there is one of each.
#[tokio::test(start_paused = true)]
async fn the_dead_letter_and_the_position_are_one_write() {
    for (fault, failures) in [(Fault::Unavailable, 1), (Fault::LandsThenFails, 1)] {
        let world = world(|| vec![does("stock", OF_ENDED, 1)]);
        world.store.fail([Fault::Sound, fault.clone()]);
        let live = world.started().await;
        world.records("order", 1, 10).await;
        live.quiet().await;
        assert_eq!(the_letter(&world), behind(ENDED, failures), "{fault:?}");
        assert_eq!(world.stands_at(1), 1, "{fault:?}");
    }
}

/// Why (C-2505): the process ends before that write, and is started again: the event is
/// given again, and has its one dead letter. Started once more, nothing gives it again.
#[tokio::test(start_paused = true)]
async fn a_crash_leaves_one_dead_letter_which_no_start_gives_again() {
    let world = world(|| vec![does("stock", OF_ENDED, 1)]);
    let unavailable = std::iter::repeat_n(Fault::Unavailable, 1);
    world
        .store
        .fail(std::iter::once(Fault::Sound).chain(unavailable));
    let live = world.started().await;
    world.records("order", 1, 10).await;
    while world.store.attempts() < 2 {
        tokio::task::yield_now().await;
    }
    live.crash().await;
    assert_eq!((world.letters(), world.stands_at(1)), (vec![], 0));

    let live = world.started().await;
    live.quiet().await;
    assert_eq!(
        (the_letter(&world), world.stands_at(1)),
        (behind(ENDED, 1), 1)
    );
    let asked = world.asked(POLICY).len();
    live.crash().await;
    let live = world.started().await;
    world.records("order", 1, 11).await;
    live.quiet().await;
    assert_eq!(world.asked(POLICY)[asked..], [11]);
    assert_eq!((the_letter(&world), world.alerts()), (behind(ENDED, 1), 1));
}

/// Why (BUS-STUCK-008): a call that runs its handlers itself is answered once they have
/// done all that it leads to, but for a stream that is held. A handler that went on past
/// its dead letter holds nothing: what the call then leads to on that stream is handled.
#[test]
fn a_call_that_runs_its_handlers_waits_for_what_follows_such_a_dead_letter() {
    use crate::toys::prelude::*;
    let world = World::of([
        Rule::new((POLICY, "order"), |value, _| match value {
            10 => vec![does("stock", OF_ENDED, 1), does("stock", TAKES, 1)],
            _ => Vec::new(),
        }),
        Rule::new(("StockToOrder", "stock"), |_, _| vec![does("order", 1, 11)]),
    ]);
    is_over(&world);
    let attended = crate::testing::Attended::new(world.kernel.clone());
    let recorded = world.records("order", 1, 10);
    attended.during(world.store.inner(), recorded).ready();
    assert_eq!(the_letter(&world), behind(ENDED, 1));
    assert_eq!((world.asked(POLICY), world.stands_at(1)), (vec![10, 11], 2));
}

/// Why (750, HANDLER-DELETE-001): the order is deleted just before the write that says how its event
/// ended. The dead letter would keep what was deleted, for ever, for no position takes it.
/// The delete comes next.
#[cfg(feature = "delete")]
#[tokio::test(start_paused = true)]
async fn an_event_deleted_meanwhile_leaves_no_dead_letter_behind() {
    let world = World::of([Rule::new((POLICY, "order"), |value, _| match value {
        super::direct_tests::GONE => vec![does("stock", TAKES, 2)],
        _ => vec![does("stock", OF_ENDED, 1)],
    })]);
    is_over(&world);
    let live = world.started().await;
    world.store.before_nth(At::Write, 2, |store| {
        let order = cover("order", 1);
        let deleted = delete(store, &order, 1);
        assert_eq!(deleted, Ok(1));
    });
    world.records("order", 1, 10).await;
    live.quiet().await;
    live.handlers.told(&cover("order", 1), 2);
    live.quiet().await;
    assert_eq!(world.letters(), []);
    assert_eq!(
        world.recorded("stock", TAKES),
        [2],
        "it was given the delete"
    );
}

#[cfg(feature = "delete")]
fn delete(
    store: &angzarr_ports::memory::MemoryStore,
    stream: &crate::v1::Cover,
    at: u64,
) -> Result<u64, crate::StoreError> {
    use crate::toys::prelude::*;
    use angzarr_ports::Delete as _;
    let meta = crate::v1::EventMeta::default();
    store
        .delete(crate::toys::sref(stream), at, &meta, &[])
        .ready()
}

/// Why (682, STORE-DELETE-001): where the events are in another store, the delete's write
/// reaches no dead letter of a handler's, which holds an event's contents. So the delete
/// takes them as it reaches the handler, one that is suspended too, for that may last,
/// and it is handed the delete only later. Another stream's stays.
#[tokio::test(start_paused = true)]
async fn a_delete_that_comes_as_an_event_alone_takes_the_dead_letters_with_it() {
    for is_suspended in [false, true] {
        let world = World::of([Rule::new((POLICY, "order"), |value, _| match value {
            10 => vec![does("stock", OF_ENDED, 1)],
            11 => vec![does("stock", 6, 1)],
            _ => Vec::new(),
        })]);
        is_over(&world);
        let broken = Does::Fails(Code::Internal, "test-broken");
        world.desk.answers(&cover("stock", 6), [broken; 9]);
        let live = world.started().await;
        for (order, value) in [(1, 10), (1, 11), (2, 10)] {
            world.records("order", order, value).await;
        }
        live.quiet().await;
        assert_eq!(world.letters().len(), 3);
        if is_suspended {
            suspended(&world).await;
        }

        let order = cover("order", 1);
        let tombstone = [angzarr_ports::tombstone::page(
            2,
            crate::v1::EventMeta::default(),
        )];
        let delete =
            angzarr_ports::Write::append("order", crate::toys::sref(&order), 2, &tombstone);
        use angzarr_ports::EventStore as _;
        world.store.write(delete).await.expect("a mark alone");
        let runs = world.kernel.memory().on_tasks(POLICY).expect("it runs");
        runs.told(angzarr_ports::Touched::wrote(order, &tombstone));
        live.quiet().await;
        let left: Vec<_> = (world.letters().into_iter())
            .map(|one| one.stream)
            .collect();
        assert_eq!(left, [cover("order", 2)], "suspended: {is_suspended}");
        assert_eq!(world.stands_at(1), if is_suspended { 1 } else { 3 });
    }
}

/// The policy is suspended whole.
async fn suspended(world: &World) {
    use angzarr_ports::RuntimeStore as _;
    let suspended = angzarr_ports::Suspended {
        suspension: angzarr_ports::Suspension::of_handler(POLICY),
        since: crate::toys::at(1),
    };
    let put = world.store.inner().suspend(&suspended).await;
    assert_eq!(put, Ok(()));
}

/// Why (C-1347, 750): a delete is held up by no dead letter, one that holds the stream
/// or one behind its handler: both go with the events, and the handler has the delete.
#[cfg(feature = "delete")]
#[tokio::test(start_paused = true)]
async fn a_delete_reaches_a_handler_that_dead_letters_hold() {
    use super::direct_tests::GONE;
    let world = World::of([Rule::new((POLICY, "order"), |value, _| match value {
        10 => vec![does("stock", OF_ENDED, 1)],
        11 => vec![does("stock", 6, 1)],
        _ => Vec::new(),
    })]);
    is_over(&world);
    let broken = Does::Fails(Code::Internal, "test-broken");
    world.desk.answers(&cover("stock", 6), [broken; 9]);
    let live = world.started().await;
    for value in [10, 11] {
        world.records("order", 1, value).await;
    }
    live.quiet().await;
    let kept: Vec<_> = world.letters().iter().map(|one| one.behind).collect();
    assert_eq!((kept, world.stands_at(1)), (vec![true, false], 1));

    let request = crate::v1::DeleteStreamRequest {
        stream: Some(cover("order", 1)),
        request_id: Some(crate::toys::another_id()),
        ..Default::default()
    };
    let deleted = world.kernel.delete_stream(&*world.store, &request).await;
    deleted.expect("deleted");
    live.quiet().await;
    assert_eq!(world.letters(), []);
    assert_eq!(
        (world.asked(POLICY), world.stands_at(1)),
        (vec![10, 11, GONE], 3)
    );
}

// ------------------------------------------------------- put back

/// A world with one dead letter behind the policy, two later events handled, whose
/// next answer to the event goes to the stock stream that the number says.
async fn left_behind() -> (World, super::direct_tests::Live, Arc<AtomicU64>) {
    let to = Arc::new(AtomicU64::new(OF_ENDED as u64));
    let next = Arc::clone(&to);
    let world = world(move || vec![does("stock", next.load(SeqCst).into(), 1)]);
    let live = world.started().await;
    for value in [10, 11, 12] {
        world.records("order", 1, value).await;
    }
    live.quiet().await;
    assert_eq!(
        (the_letter(&world), world.stands_at(1)),
        (behind(ENDED, 1), 3)
    );
    (world, live, to)
}

/// Why (C-2504): the operator who puts it back hears how the event ended now, for his
/// is the only try there is. What followed it is not given again: it is handled.
#[tokio::test(start_paused = true)]
async fn a_dead_letter_behind_its_handler_is_given_alone() {
    let (world, live, to) = left_behind().await;
    let told = put_back(&world).await;
    assert_eq!(failed_again(told), ENDED);
    assert_eq!((the_letter(&world), world.alerts()), (behind(ENDED, 2), 2));
    assert_eq!(world.asked(POLICY), [10, 11, 12, 10]);

    to.store(TAKES as u64, SeqCst);
    let told = put_back(&world).await;
    assert!(matches!(told, Ok(Some(Outcome::Handled(_)))), "{told:?}");
    live.quiet().await;
    assert_eq!((world.letters(), world.stands_at(1)), (vec![], 3));
    assert_eq!(world.asked(POLICY), [10, 11, 12, 10, 10]);
    assert_eq!(world.recorded("stock", TAKES), [1]);
}

/// Why (396, C-2504): the handler is past the event, so nothing waits for it. However it
/// fails now, it fails on the same dead letter, which holds up nothing and counts to no
/// suspension; and where its target is away the operator hears that, and asks again.
#[tokio::test(start_paused = true)]
async fn one_that_fails_otherwise_when_it_is_put_back_holds_nothing_up() {
    let (world, live, to) = left_behind().await;
    let other = 6;
    to.store(other, SeqCst);
    let broken = Does::Fails(Code::Internal, "test-broken");
    (world.desk).answers(&cover("stock", other.into()), [broken, Does::Away]);
    let told = put_back(&world).await;
    assert_eq!(failed_again(told), "test-broken");
    assert_eq!(the_letter(&world), behind("test-broken", 2));
    let away = put_back(&world).await.expect_err("away");
    assert_eq!(away.key, AngzarrReason::HandlerUnavailable.as_str_name());
    assert_eq!(the_letter(&world), behind("test-broken", 2));
    assert_eq!(world.alerts(), 2, "nobody is told that it waits");

    world.records("order", 1, 13).await;
    live.quiet().await;
    assert_eq!(
        (world.asked(POLICY).last(), world.stands_at(1)),
        (Some(&13), 4)
    );
}

/// Why (MANAGE-REPLAY-001): two operators put it back at once. The event is given to one
/// after the other, and the second, whose dead letter is gone, hears that and has
/// nothing given again.
#[tokio::test(start_paused = true)]
async fn two_who_put_it_back_have_it_handled_once() {
    let (world, _live, to) = left_behind().await;
    to.store(TAKES as u64, SeqCst);
    let id = crate::toys::one_letter(world.store.inner()).id;
    let both = tokio::join!(put_back_of(&world, id), put_back_of(&world, id));
    let told = [both.0, both.1];
    let handled = |one: &&Result<_, _>| matches!(one, Ok(Some(Outcome::Handled(_))));
    assert_eq!(told.iter().filter(handled).count(), 1, "{told:?}");
    let other = told.into_iter().find(|one| !handled(&one)).expect("one");
    assert_eq!(failed_again(other), "ANGZARR_REASON_DEAD_LETTER_NOT_FOUND");
    assert_eq!(world.asked(POLICY), [10, 11, 12, 10], "once");
    assert_eq!((world.letters(), world.stands_at(1)), (vec![], 3));
}

/// Why (C-1029, C-2508): it is thrown out, or its order deleted, while the event that he
/// put back is handled. The operator hears that there is no such dead letter, and none
/// comes back.
#[tokio::test(start_paused = true)]
async fn one_that_goes_while_it_is_put_back_stays_gone() {
    let gone: &[fn(&angzarr_ports::memory::MemoryStore)] = &[
        |store| {
            use crate::toys::prelude::*;
            let id = crate::toys::one_letter(store).id;
            assert_eq!(store.discard(id, true).ready(), Ok(true));
        },
        #[cfg(feature = "delete")]
        |store| {
            assert_eq!(delete(store, &cover("order", 1), 3), Ok(3));
        },
    ];
    for goes in gone {
        let (world, _live, to) = left_behind().await;
        to.store(TAKES as u64, SeqCst);
        world.store.before(At::Discard, *goes);
        let told = put_back(&world).await;
        assert_eq!(failed_again(told), "ANGZARR_REASON_DEAD_LETTER_NOT_FOUND");
        assert_eq!(world.letters(), []);
    }
}

/// Why (C-1029, C-2508): the event fails again, and until that is written an operator
/// throws the dead letter out, or another copy handles the event, which takes it. He is
/// told that it is there no more, and it does not come back under a new number.
#[tokio::test(start_paused = true)]
async fn one_that_goes_while_its_event_fails_again_stays_gone() {
    // The third time it is read, the event's answer has failed.
    for (at, nth) in [(At::Letters, 3), (At::Write, 1)] {
        let (world, live, _to) = left_behind().await;
        let went = Arc::new(AtomicU64::new(0));
        let goes = Arc::clone(&went);
        world.store.before_nth(at, nth, move |store| {
            use crate::toys::prelude::*;
            let id = crate::toys::one_letter(store).id;
            goes.store(id.0, SeqCst);
            assert_eq!(store.discard(id, true).ready(), Ok(true));
        });
        let told = put_back(&world).await;
        live.quiet().await;
        let told = (went.load(SeqCst), failed_again(told), world.letters());
        let gone = "ANGZARR_REASON_DEAD_LETTER_NOT_FOUND".to_string();
        assert_eq!(told, (1, gone, vec![]), "at {at:?}");
        assert_eq!((world.asked(POLICY).len(), world.stands_at(1)), (4, 3));
    }
}

/// Why (BUS-STUCK-008, MANAGE-REPLAY-001): a dead letter that held its stream is put
/// back, and the event now meets a stream that is over. The operator hears that it
/// failed again, and what waited behind it goes on.
#[tokio::test(start_paused = true)]
async fn one_that_held_its_stream_lets_it_go_on_once_it_is_a_stream_that_is_over() {
    let to = 6;
    let world = world(move || vec![does("stock", to, 1)]);
    let broken = Does::Fails(Code::Internal, "test-broken");
    let over = Does::Fails(Code::FailedPrecondition, ENDED);
    world.desk.answers(&cover("stock", to), [broken, over]);
    let live = world.started().await;
    world.records("order", 1, 10).await;
    live.quiet().await;
    assert_eq!(world.stands_at(1), 0);
    let told = put_back(&world).await;
    assert_eq!(failed_again(told), ENDED);
    live.quiet().await;
    assert_eq!(
        (the_letter(&world), world.stands_at(1)),
        (behind(ENDED, 2), 1)
    );
}

/// Why (BUS-STUCK-008, MANAGE-REPLAY-001): another try, by age or another operator's, had
/// the handler go on past the event after this one asked, so the dead letter that he named
/// held its stream and is behind it by now. The event is given and fails: told that it was
/// handled, he would leave a payment that nobody recorded.
#[tokio::test(start_paused = true)]
async fn one_that_its_handler_left_behind_meanwhile_is_told_as_failed_again() {
    let to = 6;
    let world = world(move || vec![does("stock", to, 1)]);
    let broken = Does::Fails(Code::Internal, "test-broken");
    let over = Does::Fails(Code::FailedPrecondition, ENDED);
    let answers = [broken, over, over];
    world.desk.answers(&cover("stock", to), answers);
    let live = world.started().await;
    world.records("order", 1, 10).await;
    live.quiet().await;
    let id = crate::toys::one_letter(world.store.inner()).id;
    let named = Some(Which::Id(i64::try_from(id.0).expect("an id")));
    let asked = world.kernel.put_back(&*world.store, named).await;
    assert_eq!(failed_again(put_back(&world).await), ENDED);
    let told = asked.expect("asked").next().await.expect("one");
    assert_eq!(failed_again(told.map(|told| told.outcome)), ENDED);
    assert_eq!(the_letter(&world), behind(ENDED, 3));
}

/// An order's event that failed for good, whose target is over by now: its dead letter, which
/// holds the order.
async fn held() -> (World, super::direct_tests::Live, crate::LetterId) {
    let to = 6;
    let world = world(move || vec![does("stock", to, 1)]);
    let broken = Does::Fails(Code::Internal, "test-broken");
    let over = Does::Fails(Code::FailedPrecondition, ENDED);
    world.desk.answers(&cover("stock", to), [broken, over]);
    let live = world.started().await;
    world.records("order", 1, 10).await;
    live.quiet().await;
    let id = crate::toys::one_letter(world.store.inner()).id;
    (world, live, id)
}

/// The one dead letter of `store` thrown out before the first read of it that would find it
/// left behind: whether that came.
pub(super) fn thrown_out_once_left_behind(
    store: &crate::testing::FaultyStore<angzarr_ports::memory::MemoryStore>,
) -> Arc<AtomicBool> {
    let went = Arc::new(AtomicBool::new(false));
    for nth in 1..=20 {
        let went = Arc::clone(&went);
        store.before_nth(At::Letters, nth, move |store| {
            use crate::toys::prelude::*;
            let behind = crate::toys::letters(store)
                .into_iter()
                .find(|one| one.behind);
            if let Some(letter) = behind {
                assert_eq!(store.discard(letter.id, true).ready(), Ok(true));
                went.store(true, SeqCst);
            }
        });
    }
    went
}

/// Why (C-2508, MANAGE-REPLAY-001): the event met a stream that is over, so its handler goes
/// on past it, and another operator throws its dead letter out at once. Nothing came of the
/// event, and who put it back must not hear "handled".
#[tokio::test(start_paused = true)]
async fn one_that_is_left_behind_and_thrown_out_is_not_told_as_handled() {
    let (world, live, id) = held().await;
    let went = thrown_out_once_left_behind(&world.store);
    let told = put_back_of(&world, id).await;
    live.quiet().await;
    assert!(went.load(SeqCst));
    assert_eq!(failed_again(told), "ANGZARR_REASON_DEAD_LETTER_NOT_FOUND");
}

/// Why (BUS-STUCK-008, MANAGE-REPLAY-001): as for one that its handler left behind meanwhile,
/// where another copy's try does that while the answer is made up: the dead letter is read as
/// holding its stream, and then the position as past it. Told "handled", he would leave an
/// event that failed.
#[tokio::test(start_paused = true)]
async fn one_that_is_left_behind_while_its_answer_is_made_up_is_told_as_failed_again() {
    let mut after_the_try = 0;
    for nth in 1..=5 {
        let (world, live, id) = held().await;
        let broken = Does::Fails(Code::Internal, "test-broken");
        world.desk.answers(&cover("stock", 6), [broken]);
        let tries = Arc::new(AtomicU64::new(0));
        let (tried, desk) = (Arc::clone(&tries), Arc::clone(&world.desk));
        world.store.before_nth(At::Position, nth, move |store| {
            another_copy_leaves_it_behind(store);
            let reached = desk.reached(&cover("stock", 6)).len();
            tried.store(reached as u64, SeqCst);
        });
        let told = put_back_of(&world, id).await;
        live.quiet().await;
        let handled = matches!(told, Ok(Some(Outcome::Handled(_))));
        assert!(!handled, "before read {nth} of the position: {told:?}");
        after_the_try += u64::from(tries.load(SeqCst) == 2);
    }
    assert!(after_the_try > 0, "none came after the try");
}

/// What another copy writes whose try of the one dead letter's event met a stream that is
/// over.
fn another_copy_leaves_it_behind(store: &angzarr_ports::memory::MemoryStore) {
    use angzarr_ports::{EventStore as _, FailedEvent, Mark, StreamRef, Write};
    let letter = crate::toys::one_letter(store);
    let at = letter.event.plain_sequence();
    let stream = StreamRef::try_from(&letter.stream).expect("a stream");
    let marks = [Mark {
        stream,
        expected: at,
        next: at + 1,
    }];
    let failure = FailedEvent {
        stream,
        position: at,
        behind: true,
        handler_kind: letter.handler_kind,
        event: &letter.event,
        tries: std::num::NonZeroU32::MIN,
        first: &letter.first,
        latest: &letter.latest,
        counts: None,
        passes: false,
    };
    let write = Write {
        failure: Some(failure),
        ..Write::marks(&letter.handler, &marks)
    };
    let written = crate::testing::block_on_ready(store.write(write));
    drop(written);
}

/// Why (C-1487, BUS-STUCK-008): the compensation of a refused command, to a stream that
/// is ended, is a message as any other: its event's dead letter tells of it.
#[tokio::test(start_paused = true)]
async fn a_compensation_to_a_stream_that_ended_leaves_a_dead_letter() {
    let of: Message = does;
    let rule = Rule::new((POLICY, "order"), move |value, _| match value {
        10 => vec![of("stock", 6, 1)],
        _ => Vec::new(),
    });
    let world = World::of([rule.refused(|_| super::direct_tests::noted(98))]);
    world.records("order", 1, 10).await;
    world.desk.answers(&cover("stock", 6), [Does::Refuses]);
    let ended = Does::Fails(Code::FailedPrecondition, ENDED);
    world.desk.answers(&cover("order", 1), [ended]);
    let live = world.started().await;
    live.quiet().await;
    assert_eq!((the_letter(&world), world.alerts()), (behind(ENDED, 1), 1));
    assert_eq!(world.stands_at(1), 1);
}

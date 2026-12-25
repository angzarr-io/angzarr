//! A handler that fails on an event is tried a few times, and then the event
//! waits with its stream, for that handler alone, until something has the
//! stream looked at again: nothing tries it by itself.
//!
//! The clock is tokio's, stopped: a wait of an hour is one in which whatever
//! would try again by itself has tried many times over.

use super::direct_tests::{
    does, notes, noting, three, Does, Fails, Live, Rule, World, HOUR, POLICY,
};
use crate::angzarr_router::error::Code;
use crate::toys::cover;
use angzarr_ports::faulty::Fault;
use angzarr_proto_transport_distributed::v1::CatchUpOutcome;

const UNHANDLED: &str = "ANGZARR_REASON_UNHANDLED_HANDLER_ERROR";
const AWAY: Fails = Fails::With(Code::Unavailable, "test-away");

/// All that comes by itself has come.
async fn left_alone(live: &Live) {
    live.quiet().await;
    tokio::time::sleep(HOUR).await;
}

/// Why (C-1485, C-2256, ruling 436a): a failure that may pass is given three
/// calls and no more, a crash as an answer. Tried for ever, a handler that
/// cannot do its event would cost its host without end; and its other streams
/// must not wait for it.
#[tokio::test(start_paused = true)]
async fn an_event_is_tried_three_times_and_again_with_the_next() {
    for (fails, last) in [(AWAY, "test-away"), (Fails::Panics, UNHANDLED)] {
        let world = World::usual([noting().failing([fails; 3])]);
        let live = world.started().await;
        world.records("order", 1, 10).await;
        left_alone(&live).await;
        assert_eq!(world.asked(POLICY), [10, 10, 10], "{fails:?}");
        assert_eq!(world.stands_at(1), 0, "{fails:?}");
        assert_eq!(world.letter(), (0, last.to_string(), 3), "{fails:?}");
        assert_eq!(world.alerts(), 1, "{fails:?}: once");
        assert_eq!(world.reports.tried().len(), 3, "{fails:?}: each is logged");

        world.records("order", 2, 20).await;
        left_alone(&live).await;
        assert_eq!(world.stands_at(2), 1, "{fails:?}: another stream");

        world.records("order", 1, 11).await;
        left_alone(&live).await;
        let asked = world.asked(POLICY);
        assert_eq!(asked[4..], [10, 11], "{fails:?}: in order, each once");
        assert_eq!(world.recorded("stock", 7), [20, 10, 11], "{fails:?}");
        assert_eq!(world.stands_at(1), 2, "{fails:?}");
        assert_eq!(world.letters(), [], "{fails:?}: gone with its event");
        assert_eq!(world.alerts(), 1, "{fails:?}");
    }
}

/// Why (C-2256): how many calls a failure is given is the application's to
/// say.
#[tokio::test(start_paused = true)]
async fn an_application_that_wants_five_tries_has_five() {
    let world = World::trying(4, [noting().failing([AWAY; 5])]);
    let live = world.started().await;
    world.records("order", 1, 10).await;
    left_alone(&live).await;
    assert_eq!(world.asked(POLICY).len(), 5);
    assert_eq!(world.letter(), (0, "test-away".to_string(), 5));
}

/// Why (C-1158, C-1165): a failure that will not pass is called once for each
/// time its stream is looked at, and never the event behind it. It is the one
/// letter, which counts on, and a person is told each time.
#[tokio::test(start_paused = true)]
async fn a_failure_that_will_not_pass_is_called_once_for_each_look() {
    let wrong = Fails::With(Code::Internal, "test-wrong");
    let world = World::usual([noting().failing([wrong; 2])]);
    let live = world.started().await;
    for (value, asked, times) in [(10, vec![10], 1), (11, vec![10, 10], 2)] {
        world.records("order", 1, value).await;
        left_alone(&live).await;
        assert_eq!(world.asked(POLICY), asked);
        assert_eq!(world.letter(), (0, "test-wrong".to_string(), times));
        assert_eq!(world.alerts(), times as usize);
    }
    assert_eq!(world.stands_at(1), 0);
    let mended = world.caught_up(1).await;
    assert_eq!(mended, CatchUpOutcome::CaughtUp, "mended, and asked to");
    assert_eq!(world.asked(POLICY)[2..], [10, 11]);
    assert_eq!(world.letters(), []);
}

/// Why (C-1477, ruling 423): a start hands nothing: a process that ends at an
/// event would otherwise end at every start.
#[tokio::test(start_paused = true)]
async fn a_start_tries_no_failed_event() {
    for fails in [
        vec![AWAY; 3],
        vec![Fails::With(Code::Internal, "test-wrong")],
    ] {
        let world = World::usual([noting().failing(fails.clone())]);
        let live = world.started().await;
        world.records("order", 1, 10).await;
        left_alone(&live).await;
        live.crash().await;

        let live = world.started().await;
        left_alone(&live).await;
        assert_eq!(world.asked(POLICY).len(), fails.len(), "{fails:?}");
        world.records("order", 1, 11).await;
        left_alone(&live).await;
        assert_eq!(world.asked(POLICY)[fails.len()..], [10, 11], "{fails:?}");
        assert_eq!(world.stands_at(1), 2, "{fails:?}");
    }
}

/// Why (C-1166, C-2289, C-0981): a message its target cannot take is sent
/// three times under one id, and the handler asked nothing meanwhile, a
/// reactor's verdict neither: it would run an effect in the world again. Then
/// it is the event that waits. The other messages are there, once.
#[tokio::test(start_paused = true)]
async fn a_message_is_sent_three_times_and_then_its_event_waits() {
    let full = |key| Does::Fails(Code::Unavailable, key);
    for (reactor, how, last) in [
        (false, Does::Away, UNHANDLED),
        (true, Does::Away, UNHANDLED),
        (false, Does::Panics, UNHANDLED),
        (
            false,
            full("ANGZARR_REASON_COMPONENT_BUSY"),
            "ANGZARR_REASON_COMPONENT_BUSY",
        ),
        (
            false,
            full("ANGZARR_REASON_COMPONENT_STOPPED"),
            "ANGZARR_REASON_COMPONENT_STOPPED",
        ),
    ] {
        let rule = if reactor { three().reactor() } else { three() };
        let verdicts = std::sync::Arc::clone(&rule.verdicts);
        let world = World::usual([rule]);
        let eighth = cover("stock", 8);
        world.desk.answers(&eighth, [how; 3]);
        let live = world.started().await;
        world.records("order", 1, 10).await;
        left_alone(&live).await;
        let reached = world.desk.reached(&eighth);
        assert_eq!(reached.len(), 3, "reactor: {reactor}");
        assert!(reached.iter().all(|one| one.id == reached[0].id));
        assert_eq!(world.asked(POLICY), [10], "reactor: {reactor}");
        assert_eq!(*verdicts.lock().unwrap(), u32::from(reactor));
        assert_eq!(world.stands_at(1), 0);
        assert_eq!(
            world.letter(),
            (0, last.to_string(), 3),
            "reactor: {reactor}"
        );
        assert_eq!(world.alerts(), 1);

        world.records("order", 1, 11).await;
        left_alone(&live).await;
        for n in [7, 8, 9] {
            assert_eq!(world.recorded("stock", n), [10, 11], "stock {n}");
        }
        assert_eq!(world.desk.reached(&eighth)[3].id, reached[0].id);
        assert_eq!(world.stands_at(1), 2);
    }
}

/// Why (C-1526, ruling 436e): a target that fails for good is not sent the
/// message again by itself, and its event is not passed over: what it led to
/// was never recorded.
#[tokio::test(start_paused = true)]
async fn a_target_that_fails_for_good_is_sent_the_message_once() {
    let wrong = Does::Fails(Code::Internal, "test-wrong");
    for message in [does, notes] {
        let to_stock = move |value, _: &crate::v1::Cover| vec![message("stock", 7, value)];
        let world = World::usual([Rule::new((POLICY, "order"), to_stock)]);
        let stock = cover("stock", 7);
        world.desk.answers(&stock, [wrong]);
        let live = world.started().await;
        world.records("order", 1, 10).await;
        left_alone(&live).await;
        assert_eq!(world.desk.reached(&stock).len(), 1);
        assert_eq!(world.stands_at(1), 0, "not past it");
        assert_eq!(world.letter(), (0, "test-wrong".to_string(), 1));
        assert_eq!(world.alerts(), 1);

        world.records("order", 1, 11).await;
        left_alone(&live).await;
        assert_eq!(world.recorded("stock", 7), [10, 11]);
    }
}

/// Why (C-1456, C-1526): a write larger than the store takes is refused every
/// time, and says nothing of the store, which takes others: it is the failure
/// of the one whose write it is, the handler's or its target's, at once.
#[tokio::test(start_paused = true)]
async fn a_write_larger_than_the_store_takes_fails_its_event_at_once() {
    let too_large = || {
        let cause = angzarr_ports::Cause::new("test-too-large", []);
        Fault::Error(crate::StoreError::TooLarge { cause })
    };
    // The order's own write lands; then the stock's, and the position's.
    for landing in [1, 2] {
        let world = World::usual([noting()]);
        let live = world.started().await;
        let before = std::iter::repeat_n(Fault::Sound, landing);
        world.store.fail(before.chain([too_large()]));
        world.records("order", 1, 10).await;
        left_alone(&live).await;
        assert_eq!(world.asked(POLICY), [10], "{landing}");
        let reason = "ANGZARR_REASON_WRITE_TOO_LARGE".to_string();
        assert_eq!(world.letter(), (0, reason, 1), "{landing}");
        assert_eq!((world.stands_at(1), world.alerts()), (0, 1), "{landing}");

        world.records("order", 1, 11).await;
        left_alone(&live).await;
        assert_eq!(world.recorded("stock", 7), [10, 11], "{landing}: each once");
        assert_eq!(world.letters(), [], "{landing}");
    }
}

/// Why (C-1521): what the refusal callback fails on is the event's failure,
/// whose other messages are recorded once all the same. A letter of the refusal
/// alone would have the event pass without them.
#[tokio::test(start_paused = true)]
async fn a_failed_refusal_callback_leaves_a_letter_of_its_event() {
    let bare = |_: &crate::v1::Cover| {
        let mut fact = notes("order", 1, 99);
        fact.body = None;
        vec![fact]
    };
    let panics = |_: &crate::v1::Cover| panic!("the callback panics");
    type Callback = fn(&crate::v1::Cover) -> Vec<crate::angzarr_router::cpb::Output>;
    let callbacks: [(Callback, u32, bool); 4] = [
        (bare, 1, false),
        (panics, 3, false),
        (bare, 1, true),
        (panics, 3, true),
    ];
    for (callback, times, reactor) in callbacks {
        let to = |value, _: &crate::v1::Cover| {
            vec![
                notes("stock", 7, value),
                does("stock", 8, value),
                notes("stock", 9, value),
            ]
        };
        let rule = Rule::new((POLICY, "order"), to);
        let rule = rule.refused(move |_| callback(&cover("order", 1)));
        let rule = if reactor { rule.reactor() } else { rule };
        let world = World::usual([rule]);
        world.desk.answers(&cover("stock", 8), [Does::Refuses; 3]);
        let live = world.started().await;
        world.records("order", 1, 10).await;
        left_alone(&live).await;
        assert_eq!(world.asked(POLICY), [10], "asked for the event once");
        let (sequence, _, failures) = world.letter();
        assert_eq!((sequence, failures), (0, times));
        assert_eq!((world.stands_at(1), world.alerts()), (0, 1));
        for (n, values) in [(7, vec![10]), (8, vec![]), (9, vec![10])] {
            assert_eq!(world.recorded("stock", n), values, "stock {n}");
        }
        let refused = world.desk.reached(&cover("stock", 8));
        assert_eq!(refused.len(), 1, "a refusal is an answer: not sent again");
    }
}

/// Why (C-2288, C-1190): while the store does not answer, or takes no write,
/// no event has failed: a letter for each would bury the ones that did. A
/// person is told once the few quick tries are spent, and it goes on by itself.
#[tokio::test(start_paused = true)]
async fn while_the_store_is_away_no_event_has_failed() {
    let world = World::usual([noting()]);
    let live = world.started().await;
    // The order's own write lands, and none after it until the store is back.
    let away = std::iter::repeat_n(Fault::Unavailable, 1000);
    world.store.fail(std::iter::once(Fault::Sound).chain(away));
    world.records("order", 1, 10).await;
    tokio::time::sleep(HOUR).await;
    assert_eq!(world.letters(), []);
    assert_eq!(world.stands_at(1), 0);
    assert!(world.alerts() > 1, "at each try that fails");
    let held = world.reports.failed();
    let alerted: Vec<bool> = (held.iter())
        .map(|one| one.outcome == angzarr_bus::Outcome::Held { alert: true })
        .collect();
    assert_eq!(
        alerted[..4],
        [false, false, true, true],
        "the quick ones first"
    );

    world.store.fail([]);
    left_alone(&live).await;
    assert_eq!(world.recorded("stock", 7), [10], "with no event more");
    assert_eq!(world.stands_at(1), 1);
}

/// Why (C-1714): a client whose command meets a crash is told that sending it
/// again may help, and a person is told once for each call, not once for each
/// try. There is nothing to keep: the client has its command still.
#[tokio::test(start_paused = true)]
async fn a_crash_on_a_clients_command_is_alerted_once_a_call() {
    let world = World::usual([noting()]);
    let order = cover("order", 1);
    world.desk.answers(&order, [Does::Panics; 6]);
    let logged = crate::testing::Logged::new();
    for calls in 1..=2 {
        let sent = world.sends(&order, 10);
        let failed = logged.during(sent).await.expect_err("it crashes");
        assert_eq!(failed.recovery(), crate::Recovery::Retry);
        assert_eq!(world.desk.reached(&order).len(), 3 * calls);
        let alerts = logged.of(crate::log::HANDLER);
        assert_eq!(alerts.len(), calls);
        assert_eq!(alerts[calls - 1].field("component"), Some("order"));
    }
    assert_eq!(world.letters(), []);
    assert_eq!(world.recorded("order", 1), []);
}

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
    for fails in [AWAY, Fails::Panics] {
        let world = World::usual([noting().failing([fails; 3])]);
        let live = world.started().await;
        world.records("order", 1, 10).await;
        left_alone(&live).await;
        assert_eq!(world.asked(POLICY), [10, 10, 10], "{fails:?}");
        assert_eq!(world.stands_at(1), 0, "{fails:?}");

        world.records("order", 2, 20).await;
        left_alone(&live).await;
        assert_eq!(world.stands_at(2), 1, "{fails:?}: another stream");

        world.records("order", 1, 11).await;
        left_alone(&live).await;
        let asked = world.asked(POLICY);
        assert_eq!(asked[4..], [10, 11], "{fails:?}: in order, each once");
        assert_eq!(world.recorded("stock", 7), [20, 10, 11], "{fails:?}");
        assert_eq!(world.stands_at(1), 2, "{fails:?}");
    }
}

/// Why (C-1158, C-1165): a failure that will not pass is called once for each
/// time its stream is looked at, and never the event behind it.
#[tokio::test(start_paused = true)]
async fn a_failure_that_will_not_pass_is_called_once_for_each_look() {
    let wrong = Fails::With(Code::Internal, "test-wrong");
    let world = World::usual([noting().failing([wrong; 2])]);
    let live = world.started().await;
    for (value, asked) in [(10, vec![10]), (11, vec![10, 10])] {
        world.records("order", 1, value).await;
        left_alone(&live).await;
        assert_eq!(world.asked(POLICY), asked);
    }
    assert_eq!(world.stands_at(1), 0);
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
    for reactor in [false, true] {
        let rule = if reactor { three().reactor() } else { three() };
        let verdicts = std::sync::Arc::clone(&rule.verdicts);
        let world = World::usual([rule]);
        let eighth = cover("stock", 8);
        world.desk.answers(&eighth, [Does::Away; 3]);
        let live = world.started().await;
        world.records("order", 1, 10).await;
        left_alone(&live).await;
        let reached = world.desk.reached(&eighth);
        assert_eq!(reached.len(), 3, "reactor: {reactor}");
        assert!(reached.iter().all(|one| one.id == reached[0].id));
        assert_eq!(world.asked(POLICY), [10], "reactor: {reactor}");
        assert_eq!(*verdicts.lock().unwrap(), u32::from(reactor));
        assert_eq!(world.stands_at(1), 0);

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

        world.records("order", 1, 11).await;
        left_alone(&live).await;
        assert_eq!(world.recorded("stock", 7), [10, 11]);
    }
}

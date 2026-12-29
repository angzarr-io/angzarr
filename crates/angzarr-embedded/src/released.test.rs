//! An event whose waiting raised an alert waits no more, and the host hears of it
//! once (BUS-AWAY-002): whoever was alerted needs to know that the alert is over, and
//! nothing but the handler's position says so.
//!
//! The clock is tokio's, stopped; a target is away until the test says otherwise.

use super::direct_tests::{does, Does, Live, Rule, World, GONE, HOUR, POLICY};
use crate::angzarr_router::error::{Code, CodedError};
use crate::event_handler::EventHandler;
use crate::toys::{at, command_id, cover, sref};
use crate::v1::Cover;
use crate::{StoreError, Suspension};
use angzarr_bus::event_hub::{Handler, StreamKey};
use angzarr_ports::faulty::Fault;
use angzarr_ports::{Cause, Suspended};
use angzarr_proto_transport_distributed::v1::CatchUpOutcome;
use std::time::Duration;

/// Longer than a try, shorter than the first hold.
const MOMENT: Duration = Duration::from_millis(1);

/// A policy of the order that sends each event's value to a stock of its own: a
/// deleted stream's to stock 8.
fn to_its_stock() -> Rule {
    Rule::new((POLICY, "order"), |value, _: &Cover| match value {
        GONE => vec![does("stock", 8, 1)],
        value => vec![does("stock", u128::from(value), value)],
    })
}

/// Nothing told.
const NONE: [u64; 0] = [];

/// What the host was told of the end of a wait on the order 1, at each sequence.
fn released(world: &World) -> Vec<u64> {
    let released = world.reports.released().into_iter();
    let sequences = released.map(|(handler, stream, sequence)| {
        assert_eq!((&*handler, stream), (POLICY, cover("order", 1)));
        sequence
    });
    sequences.collect()
}

/// `stock` answers whatever it is sent so for as long as the test lasts.
fn stands(world: &World, stock: u128, how: Does) {
    world.desk.answers(&cover("stock", stock), [how; 10_000]);
}

/// `stock` is well again.
fn back(world: &World, stock: u128) {
    world.desk.answers(&cover("stock", stock), []);
}

/// The order 1, its first event waiting for the stock 10, alerts raised.
async fn alerted() -> (World, Live) {
    let world = World::usual([to_its_stock()]);
    stands(&world, 10, Does::Away);
    let live = world.started().await;
    world.records("order", 1, 10).await;
    tokio::time::sleep(HOUR).await;
    assert!(world.alerts() >= 2, "alerted again and again");
    assert_eq!(released(&world), NONE, "it waits still");
    (world, live)
}

/// The order 1 is deleted.
async fn deleted(world: &World) {
    let order = cover("order", 1);
    let id = command_id(40);
    let purged = (world.kernel).purge(&*world.store, sref(&order), 1, &id, at(5000));
    purged.await.expect("deleted");
}

/// Why (C-2480): an operator who was alerted would otherwise look for ever for what is
/// long done. One word for the whole wait, however many alerts it raised, and none for
/// the events after it.
// @spec BUS-AWAY-002
#[tokio::test(start_paused = true)]
async fn an_alerted_event_that_goes_through_is_told_of_once() {
    let (world, live) = alerted().await;
    back(&world, 10);
    tokio::time::sleep(HOUR).await;
    assert_eq!(world.stands_at(1), 1);
    assert_eq!(released(&world), [0]);
    let alerts = world.alerts();
    world.records("order", 1, 11).await;
    live.quiet().await;
    assert_eq!(world.stands_at(1), 2);
    assert_eq!(released(&world), [0], "the next one never waited");
    assert_eq!(world.alerts(), alerts);
}

/// Why (C-2480): a catch-up an operator asks for ends the wait as the hold's own end
/// does, and is told of the same way.
// @spec BUS-AWAY-002
#[tokio::test(start_paused = true)]
async fn an_operators_catch_up_that_ends_the_wait_is_told_of_too() {
    let (world, live) = alerted().await;
    back(&world, 10);
    assert_eq!(world.caught_up(1).await, CatchUpOutcome::CaughtUp);
    assert_eq!(released(&world), [0]);
    live.quiet().await;
    assert_eq!(released(&world), [0], "once");
}

/// Why (C-2481): nobody was alerted, so there is nothing to take back.
// @spec BUS-AWAY-002
#[tokio::test(start_paused = true)]
async fn a_wait_that_raised_no_alert_ends_in_silence() {
    let world = World::usual([to_its_stock()]);
    world.desk.answers(&cover("stock", 10), [Does::Away; 2]);
    let live = world.started().await;
    world.records("order", 1, 10).await;
    live.quiet().await;
    tokio::time::sleep(HOUR).await;
    assert_eq!(world.stands_at(1), 1);
    assert_eq!((world.alerts(), released(&world)), (0, Vec::new()));
}

/// Why (C-2481): the dead letter has its own report. Told of as over besides, the event
/// would look handled, and nobody would look at its letter; and what puts the letter
/// back later ends no wait.
// @spec BUS-AWAY-002
#[tokio::test(start_paused = true)]
async fn an_alerted_event_that_fails_for_good_has_its_dead_letter_alone() {
    let (world, live) = alerted().await;
    let alerts = world.alerts();
    stands(&world, 10, Does::Fails(Code::Internal, "test-wrong"));
    tokio::time::sleep(HOUR).await;
    assert_eq!(world.letter().1, "test-wrong");
    assert_eq!(world.alerts(), alerts + 1, "the letter's");
    assert_eq!(released(&world), NONE);

    back(&world, 10);
    assert_eq!(world.caught_up(1).await, CatchUpOutcome::CaughtUp);
    live.quiet().await;
    assert_eq!(released(&world), NONE);
}

/// Why (BUS-AWAY-002): what was alerted is known in memory alone. A program that is
/// started again tells of no end of a wait it never told of: whoever keeps a list
/// begins it anew with each start.
// @spec BUS-AWAY-002
#[tokio::test(start_paused = true)]
async fn a_start_knows_of_no_alert_before_it() {
    let (mut world, live) = alerted().await;
    live.crash().await;
    world.kernel = world.kernel.clone().remember_in(Default::default());
    back(&world, 10);
    let live = world.started().await;
    live.quiet().await;
    assert_eq!(world.stands_at(1), 1);
    assert_eq!(released(&world), NONE);
}

/// Why (C-2480): with the stream deleted nobody needs what the event led to, but until
/// the handler has handled the delete it still stands before it. At the delete itself
/// nothing has ended; and the target may stay away for ever.
// @spec BUS-AWAY-002
#[cfg(feature = "purge")]
#[tokio::test(start_paused = true)]
async fn a_deleted_streams_wait_ends_once_its_delete_is_handled() {
    let (world, live) = alerted().await;
    // The delete's own message is taken together with the order 2's, and not before.
    world.desk.answers(&cover("stock", 8), [Does::Meets]);
    world.desk.answers(&cover("stock", 9), [Does::Meets]);
    deleted(&world).await;
    assert_eq!(released(&world), NONE, "at the delete");
    tokio::time::sleep(MOMENT).await;
    while world.desk.reached(&cover("stock", 8)).is_empty() {
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
    assert_eq!(released(&world), NONE, "its delete is being handled");
    world.records("order", 2, 9).await;
    live.quiet().await;
    assert_eq!(released(&world), [0], "the event that raised the alerts");
}

/// Why (C-2480): a delete can wait as the event before it did. It is one wait of one
/// stream: two ends would leave a list of what waits a line short.
// @spec BUS-AWAY-002
#[cfg(feature = "purge")]
#[tokio::test(start_paused = true)]
async fn a_delete_that_waits_too_ends_the_one_wait_with_its_own_sequence() {
    let (world, live) = alerted().await;
    stands(&world, 8, Does::Away);
    deleted(&world).await;
    tokio::time::sleep(HOUR).await;
    assert_eq!(released(&world), NONE);
    let last = world.reports.failed().pop().expect("it waits");
    back(&world, 8);
    tokio::time::sleep(HOUR).await;
    live.quiet().await;
    assert_eq!(last.sequence, Some(1), "the delete's");
    assert_eq!(released(&world), [1]);
}

/// Why (BUS-AWAY-002): a suspended handler's event waits as before, now for a person
/// too. Told of as over, it would be off the list that person works through.
// @spec BUS-AWAY-002
#[tokio::test(start_paused = true)]
async fn a_suspension_and_its_resume_end_no_wait() {
    let (world, live) = alerted().await;
    let suspension = Suspension::of_handler(POLICY);
    let suspended = Suspended {
        suspension: suspension.clone(),
        since: at(5000),
    };
    let held = angzarr_ports::RuntimeStore::suspend(world.store.inner(), &suspended).await;
    held.expect("suspended");
    back(&world, 10);
    tokio::time::sleep(HOUR).await;
    assert_eq!((world.stands_at(1), released(&world)), (0, Vec::new()));
    stands(&world, 10, Does::Away);
    let resumed = world.kernel.resume(world.store.inner(), &suspension).await;
    resumed.expect("resumed");
    world.records("order", 1, 11).await;
    tokio::time::sleep(HOUR).await;
    assert_eq!((world.stands_at(1), released(&world)), (0, Vec::new()));

    back(&world, 10);
    world.desk.answers(&cover("stock", 11), [Does::Meets]);
    while world.desk.reached(&cover("stock", 11)).is_empty() {
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
    assert_eq!(released(&world), [0], "before the next event is handled");
    world.desk.answers(&cover("stock", 9), [Does::Meets]);
    world.records("order", 2, 9).await;
    live.quiet().await;
    assert_eq!(world.stands_at(1), 2);
    assert_eq!(released(&world), [0]);
}

/// Why (BUS-AWAY-002): while the store cannot be read nobody knows which event waits,
/// and a person is alerted all the same. That alert ends too, once the handler is found
/// past what it stood at.
// @spec BUS-AWAY-002
#[tokio::test(start_paused = true)]
async fn an_alert_of_a_position_that_could_not_be_read_ends_too() {
    let world = World::usual([to_its_stock()]);
    // Nobody is told of the first, which is then to be read.
    world.records("order", 1, 9).await;
    let live = world.started().await;
    for nth in 2..=20 {
        let unread = StoreError::transient(Cause::new("test-away", []));
        world.store.fail_read_with(nth, unread);
    }
    world.records("order", 1, 10).await;
    live.quiet().await;
    tokio::time::sleep(HOUR).await;
    assert!(world.alerts() > 0);
    assert_eq!(world.stands_at(1), 2);
    assert_eq!(released(&world), [0], "the one that it stood at");
}

/// Why (BUS-AWAY-002): the position could not be read for a moment, which the host hears of
/// as of any failure, and no alert is raised. An end of what nobody was alerted to would
/// have people look for an alert that there never was.
// @spec BUS-AWAY-002
#[tokio::test(start_paused = true)]
async fn a_moments_failure_that_raised_no_alert_ends_in_silence_too() {
    let world = World::usual([to_its_stock()]);
    world.records("order", 1, 9).await;
    let live = world.started().await;
    let unread = StoreError::transient(Cause::new("test-away", []));
    world.store.fail_read_with(2, unread);
    world.records("order", 1, 10).await;
    live.quiet().await;
    tokio::time::sleep(HOUR).await;
    assert_eq!(world.reports.failed().len(), 1, "the host heard of it");
    assert_eq!(world.stands_at(1), 2);
    assert_eq!((world.alerts(), released(&world)), (0, Vec::new()));
}

/// Why (BUS-AWAY-002): another copy may handle what this one was alerted to while it could
/// not read where it stands. Nothing is left on the stream, so no later event ends the wait:
/// it is over as soon as the hub finds that. Where an event waits still, it is not.
// @spec BUS-AWAY-002
#[tokio::test(start_paused = true)]
async fn an_alert_ends_when_the_stream_is_found_with_nothing_left_to_handle() {
    let world = World::usual([to_its_stock()]);
    let away = CodedError::new(Code::Unavailable, "test-away", []);
    let order = StreamKey::try_from(&cover("order", 1)).expect("a stream");
    for (waits, told) in [(true, vec![]), (false, vec![1])] {
        let handler = EventHandler::all(&world.kernel, &world.store).remove(0);
        let handler = handler.telling(world.reports.told());
        handler.held(&order, None, &away, 100);
        handler.stands(&order, 2, waits);
        assert_eq!(released(&world), told, "waits: {waits}");
    }
}

/// Why (BUS-AWAY-002): nobody knows whether a save landed whose answer was lost, so its
/// handlers look, and people are alerted for as long as the store is away. That alert ends
/// once, of the event that it named, whether the event is found or was never saved: on a
/// stream that has none, no later event would end it.
// @spec BUS-AWAY-002
#[tokio::test(start_paused = true)]
async fn an_alert_of_a_look_for_a_save_with_no_known_outcome_ends_once() {
    for (before, lands) in [(0, true), (0, false), (1, true), (1, false)] {
        let world = World::usual([to_its_stock()]);
        let live = world.started().await;
        if before == 1 {
            world.records("order", 1, 9).await;
        }
        live.quiet().await;
        let first = match lands {
            true => Fault::LandsThenFails,
            false => Fault::Unavailable,
        };
        let away = std::iter::repeat_n(Fault::Unavailable, 12);
        world.store.fail(std::iter::once(first).chain(away));
        let sent = world.sends(&cover("order", 1), 10).await;
        // Its own second try finds what landed.
        assert_eq!(sent.is_ok(), lands);
        live.quiet().await;
        tokio::time::sleep(HOUR).await;
        assert!(world.alerts() > 0, "the store was away for long");
        let told = world.reports.failed().pop().expect("it waited").sequence;
        assert_eq!(told, Some(before));
        assert_eq!(world.stands_at(1), before + u64::from(lands));
        assert_eq!(released(&world), [before], "before {before}, lands {lands}");
    }
}

//! Where a policy with a start time begins a stream, over a store in memory. The
//! account's event at sequence `n` is recorded at the instant `n + 1`
//! ([`World::commit`]).

use std::sync::Arc;

use angzarr_bus::event_hub::{positions_of, Positions};
use angzarr_ports::faulty::FaultyStore;
use angzarr_ports::EventStore;
use angzarr_proto_transport_distributed::v1::catch_up_request::Scope;
use angzarr_proto_transport_distributed::v1::CatchUpOutcome;

use super::{StartTime, PAGE};
use crate::event_handler::tests::{account, bug, key, Scripted, World, POLICY};
use crate::toys::at;
use crate::toys::prelude::*;
use crate::v1::EventPage;

/// `policy` with a start time of `start`, in seconds.
fn beginning(policy: &Scripted, start: i64) -> World {
    World::reacting_so(policy, |settings| {
        settings.component_handles_from(POLICY, at(start))
    })
}

impl World {
    /// The account's first `count` events recorded.
    async fn records(&self, count: u64) {
        for n in 1..=count {
            self.commit(n.into()).await;
        }
    }

    fn event(&self, sequence: u64) -> EventPage {
        let key = key();
        let read = self.store.read(key.at(), sequence, Some(sequence + 1));
        read.ready().expect("read").pages.remove(0)
    }
}

/// Why (ruling 580): a policy added to an application acts for its own time and not
/// for what others did before it. Then it goes on from its position, as any handler
/// does, whichever hub has it.
#[tokio::test(start_paused = true)]
async fn a_stream_begins_at_its_first_event_of_the_start_time() {
    let policy = Scripted::default();
    let world = beginning(&policy, 3);
    world.records(4).await;
    let hub = world.hub(POLICY);
    world.commit(5).await;
    hub.quiet().await;
    assert_eq!(policy.handed(), [2, 3, 4]);
    assert_eq!(world.position(POLICY), 5);
    drop(hub);

    let another = world.hub(POLICY);
    world.commit(6).await;
    another.quiet().await;
    assert_eq!(policy.handed(), [2, 3, 4, 5]);
}

/// Why (ruling 584): nothing is owed of a stream whose events are all older. A
/// position written for it would say that they were handled; and an operator told
/// that the policy failed on it would look for a failure that nobody finds.
#[tokio::test(start_paused = true)]
async fn nothing_is_owed_of_a_stream_whose_events_are_all_older() {
    let policy = Scripted::default();
    let world = beginning(&policy, 4);
    world.records(2).await;
    let running = world.running().await;
    let asked = Scope::Stream(account());
    let caught = world.kernel.catch_up(&world.store, POLICY, asked).await;
    let caught = caught.expect("asked").next().await;
    let caught = caught.expect("the stream").expect("caught up");
    assert_eq!(caught.outcome(), CatchUpOutcome::Level);
    assert_eq!((policy.handed(), world.position(POLICY)), (vec![], 0));

    // Told of the last older one, and then of the first that is not.
    world.commit(3).await;
    running.quiet().await;
    assert_eq!((policy.handed(), world.position(POLICY)), (vec![], 0));
    world.commit(4).await;
    running.quiet().await;
    assert_eq!((policy.handed(), world.position(POLICY)), (vec![3], 4));
}

/// Why: the store has no position of the stream until the policy handled an event,
/// so the dead letter of the first that it was handed is written where the store
/// has the policy: at the beginning. Anywhere else the store refuses it, and the
/// policy is handed the event for ever.
#[tokio::test(start_paused = true)]
async fn the_first_event_handed_can_leave_a_dead_letter() {
    let policy = Scripted::failing([bug()]);
    let world = beginning(&policy, 3);
    let hub = world.hub(POLICY);
    // Its look at what a stop left is over, as `toys::looked` says.
    hub.quiet().await;
    world.records(3).await;
    hub.quiet().await;
    let letters = world.letters();
    let [letter] = &letters[..] else {
        panic!("one, of the event it failed on: {letters:?}");
    };
    assert_eq!(letter.event.plain_sequence(), 2);
    assert_eq!(world.position(POLICY), 0);

    world.commit(4).await;
    hub.quiet().await;
    assert_eq!(policy.handed(), [2, 2, 3]);
    assert_eq!((world.position(POLICY), world.letters()), (4, vec![]));
}

/// Why (ruling 586): the warning that a start time is given before the policy first
/// runs. Nothing prevents what this shows, a cost that was accepted: only the DLQ
/// knows that the policy began this stream, and no part but the bus asks the DLQ. Who
/// gives the start time later is told where it is documented that the event is lost.
#[tokio::test(start_paused = true)]
async fn given_later_it_passes_over_a_first_event_that_is_on_the_dlq() {
    let failed = Scripted::failing([bug()]);
    let before = World::reacting(&failed);
    let hub = before.hub(POLICY);
    // Its look at what a stop left is over, as `toys::looked` says.
    hub.quiet().await;
    before.commit(1).await;
    hub.quiet().await;
    assert_eq!((failed.handed(), before.letters().len()), (vec![0], 1));
    drop(hub);

    let policy = Scripted::default();
    let world = World {
        store: before.store,
        ..beginning(&policy, 10)
    };
    let hub = world.hub(POLICY);
    world.commit(2).await;
    world.commit(10).await;
    hub.quiet().await;
    assert_eq!(
        policy.handed(),
        [2],
        "neither the one that failed nor the next"
    );
    assert_eq!((world.position(POLICY), world.letters()), (3, vec![]));
}

/// Why (BUS-FEED-004): the event that a message brings costs no read of the store. A
/// start time leaves that so for every stream that began since; and what is older is
/// looked for once, however long the history is.
#[tokio::test(start_paused = true)]
async fn the_store_is_read_once_and_only_for_what_is_older() {
    let world = World::reacting(&Scripted::default());
    let older = PAGE + 6;
    world.records(older + 1).await;
    let store = Arc::new(FaultyStore::new(Arc::clone(&world.store)));
    let kept = positions_of(Arc::clone(&store), POLICY);
    let begin = |start| StartTime::new(at(start), POLICY, Arc::clone(&kept));
    let key = key();

    let first = begin(1);
    store.fail_read(1);
    let passed = first
        .passes((&*store, &*store), &key, &world.event(0))
        .await;
    assert_eq!(passed, Ok(false), "it began since");

    let late = begin(older as i64 + 1);
    let passed = late.passes((&*store, &*store), &key, &world.event(0)).await;
    assert!(passed.is_err(), "it looks for the first: {passed:?}");
    assert_eq!(late.position(&key).await, Ok(0), "and will again");
    let passed = late.passes((&*store, &*store), &key, &world.event(0)).await;
    assert_eq!(passed, Ok(true));
    assert_eq!(late.position(&key).await, Ok(older));

    let later = begin(i64::from(u32::MAX));
    assert_eq!(
        later
            .passes((&*store, &*store), &key, &world.event(0))
            .await,
        Ok(true)
    );
    let head = later.position(&key).await.expect("read");
    assert_eq!(head, older + 1);
    world.commit(u128::from(head) + 1).await;
    store.fail_read(1);
    let passed = later
        .passes((&*store, &*store), &key, &world.event(head))
        .await;
    assert_eq!(passed, Ok(true), "without a read");
    assert_eq!(later.position(&key).await, Ok(head + 1));
}

/// Why (ruling 584): the message of an old event comes after a delete took the stream and
/// left its mark further on than one read goes. Taken for a stream with nothing more, it
/// would have the policy handed a delete from before its own time.
#[cfg(feature = "delete")]
#[tokio::test(start_paused = true)]
async fn a_delete_from_before_the_start_time_is_found_past_a_page() {
    use angzarr_ports::Delete as _;
    let world = World::reacting(&Scripted::default());
    let (key, mark) = (key(), PAGE + 6);
    world.records(mark).await;
    let old = world.event(0);
    let meta = crate::v1::EventMeta {
        recorded_at: Some(crate::WireTime::of(at(mark as i64 + 1))),
        ..Default::default()
    };
    let deleted = world.store.delete(key.at(), mark, &meta, &[]).await;
    deleted.expect("deleted");
    let kept = positions_of(Arc::clone(&world.store), POLICY);
    let later = StartTime::new(at(i64::from(u32::MAX)), POLICY, kept);
    let passed = later
        .passes((&*world.store, &*world.store), &key, &old)
        .await;
    assert_eq!(passed, Ok(true));
    assert_eq!(later.position(&key).await, Ok(mark + 1));
}

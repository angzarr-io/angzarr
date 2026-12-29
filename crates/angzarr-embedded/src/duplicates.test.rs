//! The events that came to a handler twice, as they are measured (MANAGE-MEASURE-004):
//! what a broker brought for nothing, and the work that another copy was faster with.
//! Which message is one too many is the bus's to know (its `event_hub_twice.test.rs`).

use std::num::NonZeroUsize;
use std::sync::Arc;

use angzarr_bus::event_hub::{start, Answer, Brought, Events, Feed, Hub, Notice, Parts};
use angzarr_ports::memory::MemoryStore;
use angzarr_ports::metrics::{Recorder, DISCARDED, SKIPPED};
use angzarr_ports::{CommitSignal, StoreError};
use tokio::sync::mpsc;
use tokio::task::JoinHandle;

use super::tests::{bug, key, Clock, Scripted, Tasks, World, POLICY, PROJECTOR, RETRY};
use super::EventHandler;
use crate::event_handlers::tests::busy;
use crate::toys::at;

/// What came to `handler` twice, as `recorder` has it: skipped, and thrown away.
fn twice(recorder: &Recorder, handler: &str) -> (u64, u64) {
    let of = |outcome| recorder.came_twice(handler, outcome);
    (of(SKIPPED), of(DISCARDED))
}

/// Why (R4, C-2488): two copies get in each other's way at each event if the broker gives
/// both the same one, and every outcome looks right. The copy whose work was thrown away
/// tells of it, and the first does not; so also where its work had come to nothing, for it
/// ran all the same.
// @spec MANAGE-MEASURE-004
#[tokio::test(start_paused = true)]
async fn work_that_another_copy_was_faster_with_is_told_of_by_the_slower() {
    for fails in [false, true] {
        let recorders = [(); 2].map(|()| Arc::new(Recorder::new()));
        let views = [Scripted::default(), Scripted::default()];
        if fails {
            views[1].0.lock().unwrap().failures.push_back(bug());
        }
        let [first, mut second] = [0, 1].map(|n| {
            let recorder = Arc::clone(&recorders[n]);
            World::projecting_so(&views[n], |set| set.metrics(recorder))
        });
        second.store = Arc::clone(&first.store);
        let gates = views.each_ref().map(busy);
        first.commit(1).await;
        let (one, other) = (first.running().await, second.running().await);
        tokio::time::sleep(std::time::Duration::from_millis(1)).await;
        gates[0].notify_one();
        one.quiet().await;
        gates[1].notify_one();
        other.quiet().await;
        assert_eq!(views.map(|view| view.handed()), [[0], [0]], "both ran");
        assert_eq!(twice(&recorders[0], PROJECTOR), (0, 0), "fails: {fails}");
        assert_eq!(twice(&recorders[1], PROJECTOR), (0, 1), "fails: {fails}");
        assert_eq!(second.letters(), []);
    }
}

/// Why (R4, C-2488): the handler's position was put back while its logic ran, by a person or
/// a store that was restored. The work is lost and done again, but no other copy did it:
/// told of as a duplicate, it would have an operator look for copies that collide.
// @spec MANAGE-MEASURE-004
#[tokio::test(start_paused = true)]
async fn work_that_is_lost_with_no_other_copy_having_done_it_is_no_duplicate() {
    let recorder = Arc::new(Recorder::new());
    let (view, metrics) = (Scripted::default(), Arc::clone(&recorder));
    let world = World::projecting_so(&view, |set| set.metrics(metrics));
    let handlers = world.running().await;
    world.commit(1).await;
    world.commit(2).await;
    handlers.quiet().await;
    let gate = busy(&view);
    world.commit(3).await;
    settled().await;
    assert_eq!(view.handed(), [0, 1, 2]);
    let stream = key();
    let marked = crate::testing::mark(&*world.store, PROJECTOR, stream.at(), 1);
    marked.await.expect("put back");
    view.0.lock().unwrap().busy = None;
    gate.notify_one();
    handlers.quiet().await;
    assert_eq!(view.handed(), [0, 1, 2, 1, 2]);
    assert_eq!(twice(&recorder, PROJECTOR), (0, 0));
}

/// A broker of the account's events: the head that each message tells of.
struct Broker(tokio::sync::Mutex<mpsc::UnboundedReceiver<u64>>);

impl Feed for Broker {
    type Ticket = ();
    type Error = StoreError;

    async fn next(&self) -> Result<Brought<()>, StoreError> {
        let Some(head) = self.0.lock().await.recv().await else {
            return std::future::pending().await;
        };
        Ok(Brought::Notice(Notice {
            stream: key(),
            head,
            pages: Vec::new(),
            trace: None,
            ticket: Some(()),
        }))
    }

    async fn answer(&self, (): (), _: Answer) -> Result<(), StoreError> {
        Ok(())
    }
}

/// A handler's hub, what sends the messages of its broker, and the task that takes them.
type Fed = (
    Hub<EventHandler<MemoryStore>>,
    mpsc::UnboundedSender<u64>,
    JoinHandle<Result<(), StoreError>>,
);

/// The one handler of `world`, fed by a broker alone.
fn fed(world: &World) -> Fed {
    let handler = EventHandler::all(&world.kernel, &world.store).remove(0);
    let parts = Parts {
        positions: handler.positions(),
        handler: Arc::new(handler),
        events: Arc::new(Events::new(Arc::clone(&world.store))),
        commits: CommitSignal::new().follow(),
        instances: NonZeroUsize::MIN,
        retry: RETRY,
    };
    let hub = start("fed", parts, &Tasks, Arc::new(Clock));
    let (send, messages) = mpsc::unbounded_channel();
    let feed = Broker(tokio::sync::Mutex::new(messages));
    let attached = tokio::spawn(hub.attach(feed));
    (hub, send, attached)
}

/// Every message sent so far is dealt with.
async fn settled() {
    tokio::time::sleep(std::time::Duration::from_millis(1)).await;
}

/// Why (R1, C-2488): a broker that sends everything twice costs an operator money, and
/// shows nowhere else.
// @spec MANAGE-MEASURE-004
#[tokio::test(start_paused = true)]
async fn events_that_a_broker_brings_again_are_counted_as_skipped() {
    let recorder = Arc::new(Recorder::new());
    let (view, metrics) = (Scripted::default(), Arc::clone(&recorder));
    let world = World::projecting_so(&view, |set| set.metrics(metrics));
    let (_hub, broker, _attached) = fed(&world);
    for head in [1, 2] {
        // Each brought before the handler reads on to it by itself.
        world.commit(u128::from(head)).await;
        world.was_without(PROJECTOR).await;
        broker.send(head).unwrap();
        settled().await;
    }
    assert_eq!(twice(&recorder, PROJECTOR), (0, 0));
    for head in [1, 2] {
        broker.send(head).unwrap();
        settled().await;
    }
    assert_eq!(view.handed(), [0, 1]);
    assert_eq!(twice(&recorder, PROJECTOR), (2, 0));
}

/// Why (R5, C-2489): a handler that begins at a time passes over what is older, and a
/// broker may bring all of that at once, with the first event that is not, or after it.
/// None of it was handled, so none came twice; a repeat of what it did handle counts.
// @spec MANAGE-MEASURE-004, BUS-RUN-004
#[tokio::test(start_paused = true)]
async fn events_older_than_the_start_time_did_not_come_twice() {
    for at_once in [true, false] {
        older_events_come(at_once).await;
    }
}

/// The messages of an event and of three before it that are older than the start time
/// come, `at_once` or one after another; the newest first, or the handler may read on to
/// it before its message comes, which then is one too many.
async fn older_events_come(at_once: bool) {
    let recorder = Arc::new(Recorder::new());
    let (policy, metrics) = (Scripted::default(), Arc::clone(&recorder));
    let world = World::reacting_so(&policy, |set| {
        (set.metrics(metrics)).component_handles_from(POLICY, at(4))
    });
    for n in 1..=4 {
        world.commit(n).await;
    }
    world.was_without(POLICY).await;
    let (_hub, broker, _attached) = fed(&world);
    for head in [4, 1, 2, 3] {
        broker.send(head).unwrap();
        if !at_once {
            settled().await;
        }
    }
    settled().await;
    assert_eq!(policy.handed(), [3], "the one that is not older");
    assert_eq!(world.position(POLICY), 4);
    assert_eq!(twice(&recorder, POLICY), (0, 0));
    broker.send(4).unwrap();
    settled().await;
    assert_eq!(twice(&recorder, POLICY), (1, 0));
}

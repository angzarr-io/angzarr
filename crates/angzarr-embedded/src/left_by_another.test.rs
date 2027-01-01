//! What a copy of the program that is gone left for a handler inside it, taken up by the
//! copy that stands, over a store that both use (ruling 788); and what the look for it
//! leaves alone, and costs. How the look goes round is angzarr-bus's tests'.
//!
//! The clock is tokio's, stopped: it moves only when every task waits.

use std::sync::Arc;
use std::time::Duration;

use angzarr_ports::faulty::{At, FaultyStore};
use angzarr_ports::manual_time::ManualTime;
use angzarr_ports::{RuntimeStore as _, Suspended, Suspension};
use angzarr_proto::unreachable::NOT_RUNNING;

use super::outbox_tests::{left, waits_for};
use super::tests::busy;
use crate::angzarr_router::error::CodedError;
use crate::event_handler::tests::{account, bug, Books, Scripted, View, World, POLICY, PROJECTOR};
use crate::toys::prelude::*;
use crate::toys::{cover, registry};
use crate::v1::{reason_args as args, AngzarrReason};

/// From one look to the next.
const LOOK: Duration = Duration::from_secs(10);

const HOUR: Duration = Duration::from_secs(3600);

/// Both kinds of handler, with these scripts.
fn both(view: &Scripted, policy: &Scripted) -> World {
    let mut registry = registry();
    let view = View(view.clone());
    registry.handler_projector(&["account"], view).unwrap();
    registry.component_policy(Books(policy.clone())).unwrap();
    World::new(registry, |settings| settings)
}

/// The store of `world` as one of several copies has it.
fn shared(world: &World) -> Arc<FaultyStore<Arc<MemoryStore>>> {
    Arc::new(FaultyStore::new(Arc::clone(&world.store)).shared())
}

/// Why (788): a node is drained and its pod is gone. Its stream is quiet, as an alarm's is,
/// so nobody ever tells the copy that stands of what waits there. One look alone may see
/// what another copy is only now at work on, so the second takes it up.
#[tokio::test(start_paused = true)]
async fn what_a_copy_left_is_handled_by_the_copy_that_stands_at_its_second_look() {
    let (view, policy) = (Scripted::default(), Scripted::default());
    let world = both(&view, &policy);
    let handlers = world.running_over(&shared(&world)).await;
    handlers.quiet().await;
    left(&world, &account(), 2, &[PROJECTOR, POLICY]).await;
    tokio::time::sleep(LOOK + LOOK / 2).await;
    assert_eq!(
        [view.handed(), policy.handed()],
        [[0_u64; 0]; 2],
        "seen once"
    );
    tokio::time::sleep(LOOK).await;
    handlers.quiet().await;
    assert_eq!([view.handed(), policy.handed()], [[0, 1]; 2]);
    assert_eq!(world.booked(), 2);
    for name in [PROJECTOR, POLICY] {
        assert_eq!(waits_for(&world, name, &account()).await, [0_u64; 0]);
    }
}

/// Why (788): two copies stand, and both come to the event at their looks. Each is held at
/// its logic until the other is there too. The target counts what it is told once, one
/// position lands, and the copy that came second has nothing to alert of.
#[tokio::test(start_paused = true)]
async fn of_two_copies_that_take_up_one_event_one_position_lands_and_the_target_has_it_once() {
    let scripts = [(); 2].map(|()| Scripted::default());
    let [one, mut two] = [0, 1].map(|n| World::reacting(&scripts[n]));
    two.store = Arc::clone(&one.store);
    let told = Arc::new(std::sync::Mutex::new(0));
    let mut copies = Vec::new();
    for world in [&one, &two] {
        let told = Arc::clone(&told);
        let on = super::OnTasks {
            spawn: &crate::event_handler::tests::Tasks,
            retry: crate::event_handler::tests::RETRY,
            reconnect: crate::event_handler::tests::RETRY,
            conditions: &world.unwritable,
            told: Arc::new(move |_: &angzarr_bus::Report<'_>| *told.lock().unwrap() += 1),
        };
        copies.push(super::EventHandlers::start(
            &world.kernel,
            &shared(world),
            &on,
        ));
    }
    for copy in &copies {
        copy.quiet().await;
    }
    let gates = [0, 1].map(|n| busy(&scripts[n]));
    left(&one, &account(), 1, &[POLICY]).await;
    tokio::time::sleep(LOOK * 3).await;
    assert_eq!(
        [0, 1].map(|n| scripts[n].handed()),
        [[0]; 2],
        "both are at it"
    );
    for (script, gate) in scripts.iter().zip(gates) {
        script.0.lock().unwrap().busy = None;
        gate.notify_one();
    }
    for copy in &copies {
        copy.quiet().await;
    }
    tokio::time::sleep(HOUR).await;
    assert_eq!(
        [0, 1].map(|n| scripts[n].handed()),
        [[0]; 2],
        "and never again"
    );
    assert_eq!((one.booked(), one.position(POLICY)), (1, 1));
    assert_eq!((one.letters(), *told.lock().unwrap()), (vec![], 0));
}

/// Why (788): a dead letter waits for a person or the stream's next event, not for the
/// clock: tried at each look it would alert for ever. What waits behind it waits too.
#[tokio::test(start_paused = true)]
async fn a_stream_with_a_dead_letter_is_not_tried_by_the_clock() {
    let view = Scripted::failing([bug()]);
    let world = World::projecting(&view);
    let handlers = world.running_over(&shared(&world)).await;
    handlers.quiet().await;
    left(&world, &account(), 2, &[PROJECTOR]).await;
    tokio::time::sleep(LOOK * 3).await;
    assert_eq!(view.handed(), [0]);
    assert_eq!(world.letters().len(), 1);
    tokio::time::sleep(HOUR).await;
    assert_eq!(view.handed(), [0], "nobody asked for it");

    // An operator takes the letter away, and with it what held the stream.
    let id = world.letters()[0].id;
    let taken = angzarr_ports::DeadLetterStore::discard(&*world.store, id, false).await;
    assert_eq!(taken, Ok(true));
    tokio::time::sleep(LOOK * 3).await;
    handlers.quiet().await;
    assert_eq!(view.handed(), [0, 0, 1]);
}

/// Why (788): a suspended handler may have an entry on every stream, and is handed none of
/// them. Its suspension is read, and nothing more, or each look would have 256 streams
/// opened for nothing. Once an operator has resumed it nobody need ask for each stream.
#[tokio::test(start_paused = true)]
async fn a_suspended_handler_is_left_alone_and_goes_on_by_itself_once_it_is_resumed() {
    let view = Scripted::default();
    let world = World::projecting(&view);
    let whole = Suspension::of_handler(PROJECTOR);
    let suspended = Suspended {
        suspension: whole.clone(),
        since: crate::toys::instant(1),
    };
    world.store.suspend(&suspended).await.expect("suspended");
    let store = shared(&world);
    let handlers = world.running_over(&store).await;
    handlers.quiet().await;
    left(&world, &account(), 2, &[PROJECTOR]).await;
    for at in [At::Position, At::Letters] {
        store.before(at, |_| {});
    }
    tokio::time::sleep(HOUR).await;
    assert_eq!(view.handed(), [0_u64; 0]);
    let read = [At::Position, At::Letters].map(|at| store.ran(at));
    assert_eq!(read, [false; 2], "its streams are not opened");

    let resumed = world.kernel.resume(&*world.store, &whole).await;
    resumed.expect("resumed");
    tokio::time::sleep(LOOK * 3).await;
    handlers.quiet().await;
    assert_eq!(view.handed(), [0, 1]);
}

/// The answer for a program that is not there.
fn not_running() -> CodedError {
    let args = [(args::COMPONENT, PROJECTOR), (args::CAUSE, NOT_RUNNING)];
    let args = args.map(|(name, value)| (name.to_string(), value.to_string()));
    CodedError::spec(AngzarrReason::HandlerUnavailable, args)
}

/// Why (788): the event is in hand here, its target away for minutes. The look finds it at
/// the same place each time, and must not have it tried off the host's curve.
#[tokio::test(start_paused = true)]
async fn what_this_copy_waits_to_try_again_keeps_its_pauses() {
    let mut tries = Vec::new();
    for shares in [false, true] {
        let view = Scripted::failing(std::iter::repeat_with(not_running).take(99));
        let world = World::projecting(&view);
        left(&world, &account(), 1, &[PROJECTOR]).await;
        let store = match shares {
            true => shared(&world),
            false => Arc::new(FaultyStore::new(Arc::clone(&world.store))),
        };
        let _handlers = world.running_over(&store).await;
        tokio::time::sleep(HOUR / 12).await;
        tries.push(view.handed().len());
    }
    assert!(tries[0] > 5, "{tries:?}");
    assert_eq!(tries[0], tries[1]);
}

/// Why (788, the cost): it is paid for ever, by every program over a shared database. One read
/// for each handler and look, where nothing waits.
#[tokio::test(start_paused = true)]
async fn where_nothing_waits_a_look_is_one_read_for_each_handler() {
    let world = both(&Scripted::default(), &Scripted::default());
    let store = shared(&world);
    let handlers = world.running_over(&store).await;
    world.commit(1).await;
    handlers.quiet().await;
    let (streams, before) = store.reads();
    store.before(At::Any, |_| panic!("the test's own: nothing else"));
    for at in [At::Position, At::Letters, At::Lookup, At::SnapshotRead] {
        store.before(at, |_| panic!("the test's own: nothing else"));
    }
    tokio::time::sleep(HOUR + LOOK / 2).await;
    let (still, after) = store.reads();
    assert_eq!((after - before, still - streams), (2 * 360, 0));
}

/// Why (788): a file has one copy at a time, so there is nobody whose work it could find. An
/// embedded program is not woken every ten seconds to read nothing: no read, and no timer.
#[tokio::test]
async fn over_sqlite_nothing_is_looked_for_and_no_timer_runs() {
    let time = Arc::new(ManualTime::default());
    let mut registry = registry();
    let view = View(Scripted::default());
    registry.handler_projector(&["account"], view).unwrap();
    let world = World::new(registry, |settings| settings.time_with(time.clone()));
    let settings = Default::default();
    let file = angzarr_store_sqlite::connect::in_memory(&settings).await;
    let sqlite = angzarr_store_sqlite::SqliteStore::over(file.expect("open"));
    let store = Arc::new(FaultyStore::new(sqlite));
    let handlers = world.running_over(&store).await;
    handlers.quiet().await;
    let before = store.reads();
    for _ in 0..360 {
        time.pass(LOOK);
        tokio::task::yield_now().await;
    }
    handlers.quiet().await;
    assert_eq!(store.reads(), before);
    assert_eq!(time.asked(), [], "no timer");
}

/// Why: a stream that this program has under way is no other's, whatever is looked for: an
/// event that is only now being handled here is not handed a second time beside itself.
#[tokio::test(start_paused = true)]
async fn an_event_that_takes_minutes_here_is_handed_once() {
    let view = Scripted::default();
    let world = World::projecting(&view);
    let handlers = world.running_over(&shared(&world)).await;
    handlers.quiet().await;
    let gate = busy(&view);
    let other = cover("account", 2);
    left(&world, &other, 1, &[PROJECTOR]).await;
    tokio::time::sleep(LOOK * 12).await;
    view.0.lock().unwrap().busy = None;
    gate.notify_one();
    handlers.quiet().await;
    tokio::time::sleep(LOOK * 3).await;
    assert_eq!(view.handed(), [0]);
}

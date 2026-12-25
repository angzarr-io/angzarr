//! A store's event handlers running beside its calls: what a caller waits for
//! and what it does not, what a start leaves alone, and what a stop
//! leaves. The clock is tokio's, stopped: it moves only when every task waits.

use std::sync::{Arc, Mutex};
use std::time::Duration;

use angzarr_bus::{Outcome, Report};
use angzarr_proto_transport_distributed::v1::{CatchUpOutcome, StreamCatchUp};

use super::{EventHandlers, OnTasks, Telling};
use crate::event_handler::tests::{
    account, away, bug, key, Books, Scripted, Tasks, View, World, POLICY, PROJECTOR, RETRY,
};
use crate::toys::prelude::*;
use crate::toys::{at, ledger_root, nth, registry};
use crate::v1::handler_result;
use crate::v1::Cover;
use crate::{KernelError, OnRetryable};

const HOUR: Duration = Duration::from_secs(3600);

impl World {
    /// Its handlers, running.
    async fn running(&self) -> EventHandlers {
        self.telling(Arc::new(|_: &Report<'_>| {})).await
    }

    /// Its handlers, running, what they report told to `told`.
    async fn telling(&self, told: Telling) -> EventHandlers {
        let on = OnTasks {
            spawn: &Tasks,
            retry: RETRY,
            conditions: &self.unwritable,
            told,
        };
        EventHandlers::start(&self.kernel, &self.store, &on)
    }

    /// The account's `n`th command, answered once `PROJECTOR` has seen it.
    async fn commit_sync(&self, n: u128) -> Result<crate::HandledSync, KernelError> {
        let (names, when) = ([PROJECTOR.to_string()], at(n as i64));
        let handled = (self.kernel).handle_sync(&*self.store, nth(n), &names, &when);
        match handled.await {
            Ok(crate::Answer::Accepted(handled)) => Ok(handled),
            Ok(crate::Answer::Refused(rejected)) => panic!("refused: {rejected:?}"),
            Err(crate::Failure::Kernel(error)) => Err(error),
            Err(_) => panic!("no other failure"),
        }
    }

    /// Both kinds of handler of the account.
    fn both(view: &Scripted, policy: &Scripted) -> World {
        let mut registry = registry();
        let view = View(view.clone());
        registry.handler_projector(&["account"], view).unwrap();
        registry.component_policy(Books(policy.clone())).unwrap();
        World::new(registry, |settings| settings)
    }

    /// What catching `handler` up on the account came to.
    async fn catch_up(&self, handler: &str) -> Vec<CatchUpOutcome> {
        let scope = crate::toys::Scope::Stream(account());
        let caught = (self.kernel).catch_up(&*self.store, handler, scope);
        let caught = caught.await.expect("caught up");
        caught.iter().map(StreamCatchUp::outcome).collect()
    }

    /// How many events the ledger has.
    fn booked(&self) -> usize {
        let ledger = Cover {
            aggregate: "ledger".to_string(),
            root: Some(ledger_root()),
            edition: None,
        };
        pages(&*self.store, &ledger).len()
    }
}

/// A handler at its work until it is let go.
fn busy(of: &Scripted) -> Arc<tokio::sync::Notify> {
    let gate = Arc::new(tokio::sync::Notify::new());
    of.0.lock().unwrap().busy = Some(Arc::clone(&gate));
    gate
}

// ------------------------------------------------ what waits for a handler

/// Why: a read model over a slow disk, or one that hangs, must cost nobody
/// else anything: not the caller whose event it is, and not the other handlers
/// of that event.
#[tokio::test(start_paused = true)]
async fn a_blocked_handler_delays_no_other_component_and_no_caller() {
    let (view, policy) = (Scripted::default(), Scripted::default());
    let world = World::both(&view, &policy);
    let gate = busy(&view);
    let _handlers = world.running().await;
    world.commit(1).await;
    world.commit(2).await;

    let reacted = world.catch_up(POLICY).await;
    assert_eq!(reacted, [CatchUpOutcome::CaughtUp]);
    assert_eq!(world.booked(), 2);
    assert_eq!(world.position(PROJECTOR), 0, "still at its first");
    drop(gate);
}

/// Why: a page that shows what the caller just wrote needs the read model to
/// have it. The caller is given what the projector made of its event, and the
/// commit's own notice does not have it applied again.
#[tokio::test(start_paused = true)]
async fn a_sync_call_is_answered_by_the_projector_it_names_which_sees_each_event_once() {
    let view = Scripted::default();
    let world = World::projecting(&view);
    let handlers = world.running().await;
    for n in 1..=3 {
        let handled = world.commit_sync(n).await.expect("projected");
        let [result] = &handled.results[..] else {
            panic!("one for each name");
        };
        let Some(handler_result::Outcome::Answered(answer)) = &result.outcome else {
            panic!("what it made of the event: {result:?}");
        };
        let made = crate::toys::ledger::Record {
            source_sequence: u64::try_from(n).unwrap() - 1,
            cents: 0,
        };
        assert_eq!(answer.state, Some(crate::pack(&made)));
    }
    handlers.quiet().await;
    assert_eq!(view.handed(), [0, 1, 2]);
}

/// Why: the event is stored, so the caller must hear that its read model did
/// not take it, and why, rather than wait; and the stream's next event has it
/// tried again.
#[tokio::test(start_paused = true)]
async fn a_sync_call_on_a_projector_that_fails_says_so_and_the_event_is_handled_later() {
    let view = Scripted::failing([away()]);
    let world = World::projecting(&view);
    let handlers = world.running().await;
    let refused = world.commit_sync(1).await.err().expect("not projected");
    assert!(
        matches!(&refused, KernelError::SyncProjectionFailed { projector, .. }
            if projector == PROJECTOR),
        "{refused:?}"
    );
    world.commit(2).await;
    handlers.quiet().await;
    assert_eq!(world.position(PROJECTOR), 2);
}

/// Why (C-1485): the caller's commit tells the projector of the event too, and
/// the two are one round: three tries, one letter that counts them, one alert.
/// Two rounds tell a person of two failures where there was one.
#[tokio::test(start_paused = true)]
async fn a_sync_call_and_its_commits_notice_are_one_round_of_tries() {
    let view = Scripted::failing(std::iter::repeat_n(away(), 6));
    let world = World::projecting_so(&view, |settings| {
        settings.on_retryable(OnRetryable::default())
    });
    let alerts = Arc::new(Mutex::new(0));
    let told = Arc::clone(&alerts);
    let handlers = (world.telling(Arc::new(move |report: &Report<'_>| {
        let Report::Failed(failed) = report else {
            return;
        };
        *told.lock().unwrap() += u32::from(failed.outcome == Outcome::DeadLettered);
    })))
    .await;
    assert!(world.commit_sync(1).await.is_err());
    handlers.quiet().await;
    assert_eq!(view.handed(), [0, 0, 0]);
    let counted: Vec<u32> = world.letters().iter().map(|one| one.failures).collect();
    assert_eq!(counted, [3]);
    assert_eq!(*alerts.lock().unwrap(), 1);
}

/// Why: a projector that never answers must not keep the caller for good.
#[tokio::test(start_paused = true)]
async fn a_sync_call_gives_up_at_its_deadline() {
    let view = Scripted::default();
    let world = World::projecting_so(&view, |settings| {
        settings.sync_within(Some(Duration::from_secs(2)))
    });
    let _gate = busy(&view);
    let _handlers = world.running().await;
    let late = world.commit_sync(1).await.err().expect("too late");
    let KernelError::SyncProjectionFailed { cause, .. } = &late else {
        panic!("not {late:?}");
    };
    assert!(format!("{cause:?}").contains("sync-deadline-passed"));
    assert_eq!(world.position(PROJECTOR), 0);
}

// ---------------------------------------------------------------- a start

/// Why (C-1477, ruling 423): a start hands nothing by itself, a stream whose
/// event failed or that was held when the process ended included: a runtime of
/// a million streams that looked for what it owes would not start. The
/// stream's next event, or a catch-up, goes on with it.
#[tokio::test(start_paused = true)]
async fn a_start_hands_nothing_until_an_event_or_a_catch_up() {
    let view = Scripted::failing([away()]);
    let world = World::projecting(&view);
    let handlers = world.running().await;
    world.commit(1).await;
    assert_eq!(world.catch_up(PROJECTOR).await, [CatchUpOutcome::Failed]);
    drop(handlers);

    let handlers = world.running().await;
    tokio::time::sleep(HOUR).await;
    assert_eq!(view.handed(), [0], "looked at before the start alone");
    assert_eq!(world.catch_up(PROJECTOR).await, [CatchUpOutcome::CaughtUp]);
    handlers.quiet().await;
    assert_eq!(world.position(PROJECTOR), 1);
}

/// Why: a triggered catch-up beside the handler's own turns would hand one
/// stream's events twice, or out of order. It asks for a turn like any event.
#[tokio::test(start_paused = true)]
async fn a_catch_up_takes_the_streams_own_turn() {
    let view = Scripted::default();
    let world = World::projecting(&view);
    world.commit(1).await;
    world.commit(2).await;
    let _handlers = world.running().await;
    assert!(view.handed().is_empty(), "a start compares nothing");

    let scope = crate::toys::every_behind();
    let caught = (world.kernel).catch_up(&*world.store, PROJECTOR, scope);
    let caught = caught.await.expect("answered");
    let outcomes: Vec<_> = caught.iter().map(|one| one.outcome()).collect();
    let caught_up = angzarr_proto_transport_distributed::v1::CatchUpOutcome::CaughtUp;
    assert_eq!(outcomes, [caught_up]);
    assert_eq!(view.handed(), [0, 1]);
}

// ------------------------------------------------------------------ a stop

/// Why: a command line's process ends right after its one call. What the call
/// set off would be left undone until the stream's next event, which may never
/// come.
#[tokio::test(start_paused = true)]
async fn a_one_shot_that_shuts_down_leaves_no_reaction_undone() {
    let (view, policy) = (Scripted::default(), Scripted::default());
    let world = World::both(&view, &policy);
    let handlers = world.running().await;
    world.commit(1).await;
    handlers.shutdown(HOUR).await;
    assert_eq!(world.booked(), 1);
    assert_eq!(world.position(PROJECTOR), 1);
}

/// Why (ruling 423): a host that must end now gives no time. Nothing is begun,
/// and nothing forgotten either: the event is below no handler's position, and
/// the stream's next event has both handled, in order.
#[tokio::test(start_paused = true)]
async fn a_stop_with_no_time_begins_nothing_and_loses_nothing() {
    let view = Scripted::default();
    let world = World::projecting(&view);
    let handlers = world.running().await;
    // No task has run since: the handler has yet to hear of it.
    world.commit(1).await;
    handlers.shutdown(Duration::ZERO).await;
    assert!(view.handed().is_empty(), "nothing is begun");
    assert_eq!(world.position(PROJECTOR), 0);

    let handlers = world.running().await;
    world.commit(2).await;
    handlers.quiet().await;
    assert_eq!(view.handed(), [0, 1]);
}

/// Why: a host that has shut down may move or delete the store's file. A task,
/// a callback or a kernel somebody kept must not have it open still.
#[tokio::test(start_paused = true)]
async fn nothing_holds_the_store_after_a_shutdown() {
    let world = World::both(&Scripted::failing([bug()]), &Scripted::default());
    let handlers = world.running().await;
    world.commit(1).await;
    handlers.shutdown(HOUR).await;
    assert_eq!(Arc::strong_count(&world.store), 1, "the test's own");
    // Asked of a handler that has stopped, the kernel has nobody to ask.
    assert!(world.kernel.memory().on_tasks(PROJECTOR).is_none());
    assert_eq!(world.position(PROJECTOR), 0);
    assert_eq!(key().cover(), &account());
}

/// Why: a step waits for the store to take writes, and a stop waits for the
/// step: on a full disk a stop would never end. The step has failed instead.
#[tokio::test(start_paused = true)]
async fn a_stop_waits_for_no_disk() {
    use crate::v1::RuntimeCondition::{Stopping, Unwritable};
    let view = Scripted::default();
    let world = World::projecting(&view);
    let handlers = world.running().await;
    world.unwritable.set(Unwritable, None);
    world.commit(1).await;
    // The clock moves once every task waits: the step waits for the disk.
    tokio::time::sleep(HOUR).await;
    assert!(view.handed().is_empty());

    world.unwritable.set(Stopping, None);
    let stopped = tokio::time::timeout(HOUR, handlers.shutdown(Duration::ZERO)).await;
    stopped.expect("it ends");
    assert!(view.handed().is_empty());
}

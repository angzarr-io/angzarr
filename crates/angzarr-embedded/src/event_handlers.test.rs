//! A store's event handlers running beside its calls: what a caller waits for
//! and what it does not, what a release and a start go on with, and what a stop
//! leaves. The clock is tokio's, stopped: it moves only when every task waits.

use std::sync::Arc;
use std::time::Duration;

use angzarr_ports::{Position, Waiting};

use super::{EventHandlers, OnTasks, Pending};
use crate::event_handler::tests::{
    account, at_rest, away, bug, failed, key, Books, Scripted, Tasks, View, World, POLICY,
    PROJECTOR, RETRY,
};
use crate::handle::catch_up::CatchUpError;
use crate::kept::tests::nth;
use crate::toys::prelude::*;
use crate::toys::{at, ledger_root, registry};
use crate::v1::Cover;
use crate::{KernelError, OnHandlerFailure};

const HOUR: Duration = Duration::from_secs(3600);

impl World {
    /// Its handlers, running, and gone on with what they were left waiting on.
    async fn running(&self) -> EventHandlers {
        let on = OnTasks {
            spawn: &Tasks,
            retry: RETRY,
            conditions: &self.unwritable,
            told: Arc::new(|_: &angzarr_bus::Report<'_>| {}),
        };
        let handlers = EventHandlers::start(&self.kernel, &self.store, &on);
        handlers.take_up().await.expect("the marks are read");
        handlers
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
    let handlers = world.running().await;
    world.commit(1).await;
    world.commit(2).await;

    let reacted = handlers.caught_up(&*world.store, &[POLICY]).await;
    assert!(reacted.is_ok(), "{reacted:?}");
    assert_eq!(world.booked(), 2);
    assert_eq!(world.row(PROJECTOR), at_rest(0), "still at its first");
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
        let [projection] = &handled.projections[..] else {
            panic!("one for each name");
        };
        let next = projection.next_sequence.map(|next| next.sequence);
        assert_eq!(next, Some(u64::try_from(n).unwrap()));
    }
    handlers.quiet().await;
    assert_eq!(view.handed(), [0, 1, 2]);
}

/// Why: the event is stored, so the caller must hear that its read model did
/// not take it, and why, rather than wait; and the work goes on without it.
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
    handlers.quiet().await;
    assert_eq!(world.row(PROJECTOR), at_rest(1));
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
    assert_eq!(world.row(PROJECTOR), at_rest(0), "and it left no mark");
}

/// Why: a job that reads a model it wrote to earlier asks once for everything
/// so far. Where that cannot come, it is told of the stream and the reason,
/// not left to read a model with a hole in it.
#[tokio::test(start_paused = true)]
async fn caught_up_answers_when_everything_before_it_is_handled_and_fails_with_the_stream_that_did()
{
    let view = Scripted::default();
    let world = World::projecting(&view);
    let handlers = world.running().await;
    world.commit(1).await;
    world.commit(2).await;
    let caught = handlers.caught_up(&*world.store, &[PROJECTOR]).await;
    assert!(caught.is_ok(), "{caught:?}");
    assert_eq!(view.handed(), [0, 1]);

    view.0.lock().unwrap().failures.push_back(bug());
    world.commit(3).await;
    let stuck = handlers.caught_up(&*world.store, &[PROJECTOR]).await;
    let Err(CatchUpError::Stuck {
        component, stream, ..
    }) = stuck
    else {
        panic!("not {stuck:?}");
    };
    assert_eq!((component.as_str(), *stream), (PROJECTOR, account()));
}

// ------------------------------------------------- a release, and a start

/// Why: while a handler is halted the events of every stream pass it by. Its
/// release must find each of them, though no event of them ever comes again,
/// and the person who released it does nothing more.
#[tokio::test(start_paused = true)]
async fn a_root_met_while_halted_or_suspended_is_handled_after_the_release() {
    let view = Scripted::failing([bug()]);
    let world = World::projecting_so(&view, |settings| {
        settings.on_handler_failure(OnHandlerFailure::Halt)
    });
    let handlers = world.running().await;
    world.commit(1).await;
    handlers.quiet().await;
    let other = crate::toys::cover("account", 2);
    let opens = crate::toys::AccountCmd::Open;
    let opens = crate::toys::command(other.clone(), crate::Payload::to_any(&opens));
    let when = at(9);
    let opened = (world.kernel).handle::<crate::toys::Account, _>(&*world.store, opens, &when);
    crate::toys::accepted(opened.await.expect("handled"));
    handlers.quiet().await;
    assert_eq!(position(&*world.store, PROJECTOR, &other), 0);

    let letter = world.letters()[0].id;
    let deleted = (world.kernel).delete_dead_letter(&*world.store, letter, &when);
    deleted.await.expect("deleted");
    handlers.quiet().await;
    assert_eq!(position(&*world.store, PROJECTOR, &other), 1);
    assert_eq!(world.row(PROJECTOR), at_rest(1), "moved past the letter");
}

/// Why: a stream that waited on something away when the process ended has
/// maybe no further event, a timer's for one. The next run goes on with it by
/// itself.
#[tokio::test(start_paused = true)]
async fn a_held_root_carries_on_after_a_restart_with_no_new_event() {
    let view = Scripted::failing([away(), away()]);
    let world = World::projecting(&view);
    let handlers = world.running().await;
    world.commit(1).await;
    let held = handlers.caught_up(&*world.store, &[PROJECTOR]).await;
    assert!(held.is_err());
    // The process dies: nothing is marked by a stop.
    drop(handlers);

    let handlers = world.running().await;
    handlers.quiet().await;
    assert_eq!(world.row(PROJECTOR), at_rest(1));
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

    let (scope, when) = (crate::toys::every_behind(), at(9));
    let caught = (world.kernel).catch_up(&*world.store, PROJECTOR, scope, &when);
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
    assert!(handlers.shutdown(HOUR).await.is_empty());
    assert_eq!(world.booked(), 1);
    assert_eq!(world.row(PROJECTOR), at_rest(1));
}

/// Why: a database that is away does not come back because a process wants to
/// end. What can be handled is, and what cannot is named with its reason and
/// kept for the next start: lost in silence, it would be found by nobody.
#[tokio::test(start_paused = true)]
async fn a_normal_stop_finishes_what_it_can_and_names_the_rest() {
    let view = Scripted::failing(std::iter::repeat_n(away(), 1000));
    let policy = Scripted::default();
    let world = World::both(&view, &policy);
    let handlers = world.running().await;
    world.commit(1).await;
    let pending = handlers.shutdown(Duration::from_secs(10)).await;
    assert_eq!(world.booked(), 1, "the policy was not held");
    let [left] = &pending[..] else {
        panic!("one stream of one handler, not {pending:?}");
    };
    assert_eq!((left.component.as_str(), left.saved), (PROJECTOR, true));
    let why = left.held.as_ref().map(|error| error.args["cause"].as_str());
    assert_eq!(why, Some("toy-away"));
    assert!(view.handed().len() > 1, "retried on its usual delay");
}

/// Why: a host that must end now gives no time. Nothing is begun, and nothing
/// forgotten either: each stream is named, marked, and handled by the next
/// start with no event to tell of it.
#[tokio::test(start_paused = true)]
async fn a_stop_with_no_time_only_reports() {
    let view = Scripted::default();
    let world = World::projecting(&view);
    let handlers = world.running().await;
    // No task has run since: the handler has yet to hear of it.
    world.commit(1).await;
    let pending = handlers.shutdown(Duration::ZERO).await;
    assert!(view.handed().is_empty(), "nothing is begun");
    let left = Pending {
        component: PROJECTOR.to_string(),
        stream: account(),
        from: Some(0),
        head: 1,
        held: None,
        saved: true,
        known: false,
    };
    assert_eq!(pending, [left]);
    let unfinished = Position {
        next: 0,
        waiting: Some(Waiting::Unfinished),
    };
    assert_eq!(world.row(PROJECTOR), unfinished);

    let handlers = world.running().await;
    handlers.quiet().await;
    assert_eq!(world.row(PROJECTOR), at_rest(1));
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
    assert_eq!(world.row(PROJECTOR), failed(0));
    assert_eq!(key().cover(), &account());
}

/// Why: a step waits for the store to take writes, and a stop waits for the
/// step: on a full disk a stop would never end. The step has failed instead.
/// Its mark cannot be saved either, which is what the host is told.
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
    let pending = stopped.expect("it ends");
    assert_eq!(pending.len(), 1, "{pending:?}");
    assert!(view.handed().is_empty());
}

/// Why: a halt is told of when it begins, by a letter written then. A process
/// that starts with its handler halted writes none, and an alert on the gauge
/// would clear at every restart though nothing goes on.
#[tokio::test(start_paused = true)]
async fn a_run_that_starts_halted_gauges_it() {
    let recorder = Arc::new(angzarr_ports::metrics::Recorder::new());
    let view = Scripted::failing([bug()]);
    let metrics = Arc::clone(&recorder);
    let world = World::projecting_so(&view, |settings| {
        settings
            .on_handler_failure(OnHandlerFailure::Halt)
            .metrics(metrics)
    });
    let handlers = world.running().await;
    world.commit(1).await;
    handlers.quiet().await;
    handlers.shutdown(Duration::ZERO).await;
    let gauged = recorder.measures().len();

    let _again = world.running().await;
    let since = recorder.measures().split_off(gauged);
    let halted = angzarr_ports::metrics::Measure::HandlerHalted {
        component: PROJECTOR.to_string(),
        halted: true,
    };
    assert_eq!(since, [halted]);
}

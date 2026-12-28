//! What an application reports of itself while its store is in trouble or it is
//! asked to stop, and what it does by itself once the trouble is over
//! (runtime_health.feature, store_failure.feature, component_admission.feature).
//!
//! The store's trouble is what its medium answers each write with, from a step
//! on: a test cannot fill or tear out a disk.

use angzarr_embedded::TimeLimit;
use std::sync::Arc;
use std::time::Duration;

use angzarr_embedded::angzarr_ports::{Backoff, Cause, StoreError};
use angzarr_embedded::v1::RuntimeCondition;
use angzarr_embedded::Input;
use tonic_health::pb::health_check_response::ServingStatus;

use crate::tests::apps::records_each;
use crate::tests::bind::{done, given, then, when, Binding, Captures as _};
use crate::tests::hold::Hold;
use crate::tests::hosted::{until, until_passing, Stopping, UnderWay};
use crate::tests::policy::locked;
use crate::tests::projecting::{run_inline, Pace};
use crate::tests::stops::{health_of, Health};
use crate::tests::world::Coordinator;

/// What these scenarios hold between their steps.
#[derive(Default)]
pub(crate) struct Trouble {
    /// The client's command that failed for it.
    failed: Option<Input>,
    /// The command in flight, and where its logic hangs.
    in_flight: Option<(UnderWay, Arc<Hold>)>,
    stopping: Option<Stopping>,
    /// What the clock read as the store took writes again.
    since: Duration,
}

/// The projector of these scenarios.
pub(crate) const NAME: &str = "OrderSummary";

/// This module's steps, bound.
pub(crate) const STEPS: &[Binding<Coordinator>] = &[
    // C-2294
    given(
        r"^a started runtime whose store, SQLite, (is full|is damaged|is lost until a restart)$",
        |w, c| {
            let order = w.order();
            let command = w.command(&order, "AddItem");
            let trouble = trouble(c.text(0));
            w.started().store.refuse_writes(Some(trouble));
            // It finds out as it writes.
            Box::pin(async move {
                w.handle(command).await;
                assert!(w.answer().status().is_some(), "{:?}", w.answer());
            })
        },
    ),
    then(
        r"^its readiness is serving, and its liveness is (serving|not serving)$",
        |w, c| {
            let liveness = match c.text(0) {
                "serving" => ServingStatus::Serving,
                _ => ServingStatus::NotServing,
            };
            let asked = w.apps.health.as_ref().expect("its health was asked");
            assert_eq!(asked.statuses[..2], [liveness, ServingStatus::Serving]);
            done()
        },
    ),
    // C-1199
    given(r"^a started runtime with a command in flight$", |w, _| {
        let order = w.order();
        let command = w.command(&order, "AddItem");
        let hold = w.business("order").hangs_on(Vec::new());
        let call = w.begun(command.into());
        hold.blocks(1);
        w.apps.trouble.in_flight = Some((call, hold));
        done()
    }),
    when(r"^the runtime is asked to stop$", |w, _| {
        let conditions = w.hosted().running().conditions();
        let stopping = w.hosted().stopping(Duration::from_secs(10));
        w.apps.health = Some(stopping.block_on(health_of(conditions)));
        w.apps.trouble.stopping = Some(stopping);
        done()
    }),
    then(
        r"^its readiness and its overall status are not serving at once$",
        |w, _| {
            assert_eq!(statuses(w)[1..], [ServingStatus::NotServing; 2]);
            done()
        },
    ),
    then(
        r"^its liveness is serving while the command in flight finishes$",
        |w, _| {
            assert_eq!(statuses(w)[0], ServingStatus::Serving);
            let (call, hold) = w.apps.trouble.in_flight.as_ref().expect("in flight");
            assert_eq!((call.is_finished(), hold.blocked()), (false, 1));
            done()
        },
    ),
    then(r"^the command in flight is answered$", |w, _| {
        let (call, hold) = w.apps.trouble.in_flight.take().expect("in flight");
        let stopping = w.apps.trouble.stopping.take().expect("asked to stop");
        hold.let_go();
        let answer = stopping.block_on(call).expect("the call ends");
        assert!(answer.is_ok(), "{answer:?}");
        assert!(stopping.ended(|| ()).0, "the stop ends");
        done()
    }),
    // C-1188
    given(
        r#"^an application whose store, SQLite, has a full disk, an event of order "([\w-]+)" waiting for the projector "OrderSummary", and a client's command that failed for it$"#,
        |w, c| {
            Box::pin(async move {
                waits_for_the_disk(w, c.text(0)).await;
                let other = w.cover("order", "order-2");
                let command = w.command(&other, "RecordItemAdded");
                w.handle(command.clone()).await;
                let answer = w.answer();
                assert_eq!(answer.reason(), Some("ANGZARR_REASON_STORE_UNAVAILABLE"));
                w.apps.trouble.failed = Some(command.into());
            })
        },
    ),
    when(
        r"^the disk has room again, and nobody calls the application$",
        |w, _| {
            has_room(w);
            let clock = Arc::clone(&w.hosted().clock);
            let conditions = w.hosted().running().conditions();
            until_passing(&clock, "it finds the disk has room", || {
                held(&conditions).is_empty()
            });
            done()
        },
    ),
    then(
        r#"^"OrderSummary" handles that event, and the application reports no condition$"#,
        |w, _| {
            // A task of its own hands it on, once the disk is found to have room.
            until("the event is handled", || handled(w, "order-1"));
            assert_eq!(held(&w.hosted().running().conditions()), []);
            done()
        },
    ),
    then(
        r"^the command has written nothing until its client sends it again$",
        |w, _| {
            let other = w.cover("order", "order-2");
            assert_eq!(w.pages(&other), []);
            let again = w.apps.trouble.failed.take().expect("a command that failed");
            Box::pin(async move {
                w.handle(again).await;
                assert_eq!(w.answer().delivery(), Some("APPLIED"), "{:?}", w.answer());
                assert_eq!(w.pages(&other).len(), 1);
            })
        },
    ),
    // C-2269
    given(
        r#"^an application whose store, SQLite, had a full disk, and an event of order "([\w-]+)" waiting for the projector "OrderSummary", its next try a minute away$"#,
        |w, c| {
            let minute = Duration::from_secs(60);
            w.hosted().retry_on = Some(Backoff {
                initial: TimeLimit::from(minute).into(),
                multiplier: 1.0,
                max: TimeLimit::from(minute).into(),
                jitter: 0.0,
            });
            Box::pin(async move { waits_for_the_disk(w, c.text(0)).await })
        },
    ),
    given(r"^the disk has room again$", |w, _| {
        has_room(w);
        done()
    }),
    when(
        r#"^a client sends order "([\w-]+)" a command, and its event is recorded$"#,
        |w, c| {
            assert!(!handled(w, "order-1"), "it waits");
            Box::pin(async move {
                records_each(w, &[(c.text(0), "RecordItemAdded")]).await;
            })
        },
    ),
    then(
        r#"^"OrderSummary" is handed the waiting event at once, before that minute is over$"#,
        |w, _| {
            w.hosted().settles = true;
            w.settled();
            assert!(handled(w, "order-1"));
            let now = w.hosted().clock.elapsed();
            assert_eq!(now, w.apps.trouble.since, "no time passed");
            done()
        },
    ),
];

/// What a store in that trouble answers.
pub(crate) fn trouble(named: &str) -> StoreError {
    match named {
        "is full" => StoreError::unwritable(Cause::new("x-disk-full", [])),
        "is damaged" => StoreError::Damaged {
            cause: Cause::new("x-corrupt", []),
        },
        "is lost until a restart" => StoreError::Lost {
            cause: Cause::new("x-moved", []),
        },
        other => panic!("no such trouble: {other}"),
    }
}

fn statuses(w: &Coordinator) -> &[ServingStatus; 3] {
    let Health { statuses, .. } = w.apps.health.as_ref().expect("its health was asked");
    statuses
}

/// The conditions that hold.
fn held(
    conditions: &angzarr_embedded::angzarr_ports::runtime_readiness::RuntimeConditions,
) -> Vec<RuntimeCondition> {
    conditions.readiness().conditions().collect()
}

/// `order`'s first event, whose handling by the projector could not be saved,
/// for the disk was full by then. The few quick tries are over: one that came
/// after the disk has room again would save it, with nobody's write before it.
pub(crate) async fn waits_for_the_disk(w: &mut Coordinator, order: &str) {
    w.business("order").sent("RecordItemAdded");
    let hold = Arc::<Hold>::default();
    run_inline(w, NAME, "order").paced(None, Pace::Blocks(Arc::clone(&hold)));
    w.hosted().settles = false;
    records_each(w, &[(order, "RecordOrderPlaced")]).await;
    hold.blocks(1);
    // What is waited for from here on is the disk.
    locked(&w.hosted().slept).clear();
    w.started().store.refuse_writes(Some(trouble("is full")));
    hold.let_go();
    let conditions = w.hosted().running().conditions();
    until("the application reports it", || {
        held(&conditions) == [RuntimeCondition::Unwritable]
    });
    let stream = w.cover("order", order);
    until("the event waits, its quick tries over", || {
        w.is_held(&stream)
    });
    assert!(!handled(w, order));
}

/// The disk has room, at the time that the clock reads.
fn has_room(w: &mut Coordinator) {
    w.started().store.refuse_writes(None);
    w.apps.trouble.since = w.hosted().clock.elapsed();
}

/// Whether the projector's handling of `order`'s one event is saved.
fn handled(w: &Coordinator, order: &str) -> bool {
    w.position(NAME, &w.cover("order", order)) == 1
}

//! The driven driver's checks (decision 14.171; angzarr-project's
//! `bus-interface.md` §8): what a bus a call drives must do, for every
//! implementation that drives one, beside the served checks
//! ([`bus_contract!`](crate::bus_contract)), with the same handlers,
//! registered the same way. A broker's bus is never driven, so it runs
//! none of them.
//!
//! | Check | Holds |
//! |---|---|
//! | [`a_drive_hands_what_its_call_committed_and_returns_quiet`] | every event the call committed handed before the drive returns |
//! | [`a_drive_runs_every_reaction_to_a_reaction_before_it_returns`] | transitively: a policy's outputs handed in the same drive |
//! | [`a_failure_in_a_drive_is_owed_never_retried`] | no retry or hold; a bug lettered; the position stays |
//! | [`a_policys_failure_in_a_drive_is_owed_and_sends_nothing`] | a policy's failure leaves its position and sends nothing |
//! | [`owed_work_is_handed_at_its_streams_next_event_never_at_another_streams`] | "next trigger" is the stream's next event |
//! | [`a_start_drive_hands_what_changed_since_the_restart_cursor`] | the restart cursor, kept by drives as by serves |
//! | [`a_drive_runs_a_triggered_catch_up`] | an operator's catch-up taken by the next drive |

use std::future::Future;
use std::sync::{Arc, Mutex, PoisonError};

use angzarr_ports::ChangeCursor;
use coded_diagnostic::Report as Cause;

use super::{
    append, event, events, project, react, stream, trigger, Delivery, Harness, Outcome, Probe,
    Relay, Report, Scope, Tally,
};
use crate::Since;

/// A bus implementation a call can drive, as the suite drives it.
pub trait DriveHarness: Harness {
    /// Where the change feed of the harness's store is now: what a call
    /// takes before it commits ([`Since::After`]).
    fn cursor(&self) -> impl Future<Output = ChangeCursor>;

    /// Drive `bus` from `since` until it is quiet, each settlement
    /// reported to `report`; why it ended, if it failed.
    fn drive<'a, 'h: 'a>(
        &'a self,
        bus: &'a Self::Bus<'h>,
        since: Since<'a>,
        report: &'a mut (dyn FnMut(&Report<'_>) + Send),
    ) -> impl Future<Output = Result<(), Cause>> + 'a
    where
        Self: 'h;
}

/// One test per check, under the caller's test attribute, each on a fresh
/// harness from the last argument, as [`bus_contract!`](crate::bus_contract)
/// stamps its own. Tests are named after their checks.
#[macro_export]
macro_rules! drive_contract {
    ($(#[$t:meta])+, $f:expr) => {
        $crate::drive_contract!(@each [$(#[$t])+], $f;
            a_drive_hands_what_its_call_committed_and_returns_quiet,
            a_drive_runs_every_reaction_to_a_reaction_before_it_returns,
            a_failure_in_a_drive_is_owed_never_retried,
            a_policys_failure_in_a_drive_is_owed_and_sends_nothing,
            owed_work_is_handed_at_its_streams_next_event_never_at_another_streams,
            a_start_drive_hands_what_changed_since_the_restart_cursor,
            a_drive_runs_a_triggered_catch_up,
        );
    };
    (@each [$($a:tt)*], $f:expr; $check:ident, $($rest:ident,)*) => {
        $($a)*
        async fn $check() {
            $crate::contract::drive::$check($f).await;
        }
        $crate::drive_contract!(@each [$($a)*], $f; $($rest,)*);
    };
    (@each [$($a:tt)*], $f:expr;) => {};
}

/// Drive `bus` from `since`: what it reported. A drive that fails fails
/// the check.
async fn driven<H: DriveHarness>(harness: &H, bus: &H::Bus<'_>, since: Since<'_>) -> Tally {
    let tally = Arc::new(Mutex::new(Tally::default()));
    let mut report = {
        let tally = Arc::clone(&tally);
        move |report: &Report<'_>| {
            let mut tally = tally.lock().unwrap_or_else(PoisonError::into_inner);
            tally.absorb(report);
        }
    };
    if let Err(cause) = harness.drive(bus, since, &mut report).await {
        panic!("the drive failed: {cause}");
    }
    let mut tally = tally.lock().unwrap_or_else(PoisonError::into_inner);
    std::mem::take(&mut *tally)
}

/// Of `handed`, those of `stream`, in the order handed.
fn of(handed: &[Delivery], stream: &angzarr_proto::v1::Cover) -> Vec<Delivery> {
    let ours = |delivery: &&Delivery| super::stream_of(delivery) == stream;
    handed.iter().filter(ours).cloned().collect()
}

/// Decision 14.171: the call that committed drives the bus until it is
/// quiet; every event it committed has been handed, in its stream's
/// order, and each position moved past it, when the drive returns.
pub async fn a_drive_hands_what_its_call_committed_and_returns_quiet<H: DriveHarness>(harness: H) {
    let aggregates = harness.aggregates();
    let (a, b) = (stream(&aggregates.first, 1), stream(&aggregates.first, 2));
    let probe = Probe::new();
    let mut bus = harness.bus(super::Wake::Poll, super::Carry::Exact);
    let scope = Scope::aggregate(&aggregates.first);
    project(
        &harness,
        &mut bus,
        super::PROBE,
        scope,
        super::credit(1),
        &probe,
    );
    let cursor = harness.cursor().await;
    append(&harness, &a, 2).await;
    append(&harness, &b, 1).await;
    let tally = driven(&harness, &bus, Since::After(&cursor)).await;
    let handed = probe.handed();
    assert_eq!(of(&handed, &a), events(&a, 0..2), "a's, in order");
    assert_eq!(of(&handed, &b), events(&b, 0..1), "b's");
    assert_eq!(handed.len(), 3, "each once");
    assert_eq!(tally.handled, 3);
    assert_eq!(harness.position(super::PROBE, &a).await, 2);
    assert_eq!(harness.position(super::PROBE, &b).await, 1);
}

/// Decision 14.171: sync inline runs every reaction before the call
/// returns, transitively: a policy's output, committed inside the drive,
/// is handed to its own receivers in the same drive.
pub async fn a_drive_runs_every_reaction_to_a_reaction_before_it_returns<H: DriveHarness>(
    harness: H,
) {
    let aggregates = harness.aggregates();
    let a = stream(&aggregates.first, 1);
    let t = stream(&aggregates.target, 9);
    let relay = Relay::to(std::slice::from_ref(&t));
    let probe = Probe::new();
    let mut bus = harness.bus(super::Wake::Poll, super::Carry::Exact);
    react(&harness, &mut bus, "relay", &aggregates.first, &relay);
    let scope = Scope::aggregate(&aggregates.target);
    project(
        &harness,
        &mut bus,
        super::PROBE,
        scope,
        super::credit(1),
        &probe,
    );
    let cursor = harness.cursor().await;
    append(&harness, &a, 1).await;
    driven(&harness, &bus, Since::After(&cursor)).await;
    assert_eq!(relay.triggers(), vec![trigger(&a, 0)], "reacted to once");
    assert_eq!(
        probe.handed(),
        events(&t, 0..1),
        "its output handed in the same drive"
    );
    assert_eq!(harness.position("relay", &a).await, 1);
}

/// Decision 14.171: nothing in a call retries, backs off or holds a
/// delivery, and a handler run inline has no failure setting: a failure,
/// retryable or a bug, is handed once and its position stays at the event,
/// held (reported so) for its stream's next event; the drive goes on with
/// every other stream. A bug, a permanent failure, is dead-lettered too
/// (the owner's ruling on 14.171 Q1), its work still owed: a replay and
/// the stream's next event may each run it, its position deciding once.
pub async fn a_failure_in_a_drive_is_owed_never_retried<H: DriveHarness>(harness: H) {
    let aggregates = harness.aggregates();
    let (a, b, c) = (
        stream(&aggregates.first, 1),
        stream(&aggregates.first, 2),
        stream(&aggregates.first, 3),
    );
    let probe = Probe::new();
    {
        let mut state = probe.lock();
        state.failing.push((event(&a, 0), true));
        state.failing.push((event(&b, 0), false));
    }
    let mut bus = harness.bus(super::Wake::Poll, super::Carry::Exact);
    let scope = Scope::aggregate(&aggregates.first);
    project(
        &harness,
        &mut bus,
        super::PROBE,
        scope,
        super::credit(1),
        &probe,
    );
    let cursor = harness.cursor().await;
    append(&harness, &a, 1).await;
    append(&harness, &b, 1).await;
    append(&harness, &c, 1).await;
    let tally = driven(&harness, &bus, Since::After(&cursor)).await;
    let handed = probe.handed();
    assert_eq!(of(&handed, &a), events(&a, 0..1), "a bug handed once");
    assert_eq!(
        of(&handed, &b),
        events(&b, 0..1),
        "a retryable failure handed once"
    );
    assert_eq!(of(&handed, &c), events(&c, 0..1), "the other stream flows");
    assert_eq!(harness.dead_letters().await, 1, "the bug alone lettered");
    assert_eq!(harness.position(super::PROBE, &a).await, 0);
    assert_eq!(harness.position(super::PROBE, &b).await, 0);
    assert_eq!(harness.position(super::PROBE, &c).await, 1);
    let outcomes: Vec<Outcome> = tally.failures.iter().map(|f| f.outcome).collect();
    assert_eq!(
        outcomes,
        vec![Outcome::Held, Outcome::Held],
        "each held, owed"
    );
}

/// Decision 14.171: a policy's failure in a drive is owed as a
/// projector's is: nothing sent, its position at the trigger; its bug
/// dead-lettered (14.171 Q1).
pub async fn a_policys_failure_in_a_drive_is_owed_and_sends_nothing<H: DriveHarness>(harness: H) {
    let aggregates = harness.aggregates();
    let a = stream(&aggregates.first, 1);
    let t = stream(&aggregates.target, 9);
    let relay = Relay::to(std::slice::from_ref(&t));
    relay.lock().failing = true;
    let mut bus = harness.bus(super::Wake::Poll, super::Carry::Exact);
    react(&harness, &mut bus, "relay", &aggregates.first, &relay);
    let cursor = harness.cursor().await;
    append(&harness, &a, 1).await;
    let tally = driven(&harness, &bus, Since::After(&cursor)).await;
    assert_eq!(relay.triggers(), vec![trigger(&a, 0)], "handed once");
    assert!(harness.landed(&t).await.is_empty(), "nothing sent");
    assert_eq!(harness.dead_letters().await, 1, "its bug lettered");
    assert_eq!(
        harness.position("relay", &a).await,
        0,
        "the position at the trigger"
    );
    let outcomes: Vec<Outcome> = tally.failures.iter().map(|f| f.outcome).collect();
    assert_eq!(outcomes, vec![Outcome::Held]);
}

/// Decision 14.171 (the owner's reading): owed work runs again when its
/// stream's next event is driven, which catches the stream up from the
/// position first, never at a call that commits to another stream.
pub async fn owed_work_is_handed_at_its_streams_next_event_never_at_another_streams<
    H: DriveHarness,
>(
    harness: H,
) {
    let aggregates = harness.aggregates();
    let (a, c) = (stream(&aggregates.first, 1), stream(&aggregates.first, 3));
    let probe = Probe::new();
    probe.lock().failing.push((event(&a, 0), true));
    let mut bus = harness.bus(super::Wake::Poll, super::Carry::Exact);
    let scope = Scope::aggregate(&aggregates.first);
    project(
        &harness,
        &mut bus,
        super::PROBE,
        scope,
        super::credit(1),
        &probe,
    );
    let cursor = harness.cursor().await;
    append(&harness, &a, 1).await;
    driven(&harness, &bus, Since::After(&cursor)).await;
    assert_eq!(probe.handed(), events(&a, 0..1), "failed once");
    let cursor = harness.cursor().await;
    append(&harness, &c, 1).await;
    driven(&harness, &bus, Since::After(&cursor)).await;
    assert_eq!(
        probe.handed()[1..],
        events(&c, 0..1)[..],
        "another stream's call hands nothing of the owed one"
    );
    let cursor = harness.cursor().await;
    append(&harness, &a, 1).await;
    driven(&harness, &bus, Since::After(&cursor)).await;
    assert_eq!(
        probe.handed()[2..],
        events(&a, 0..2)[..],
        "the stream's next event hands what it owes first"
    );
    assert_eq!(harness.position(super::PROBE, &a).await, 2);
}

/// Decision 14.171, by 14.166 as amended: a driven hub keeps the restart
/// cursor as a served one does, and a start drives it: a first start saves
/// the feed's place and hands nothing; what was committed with no drive
/// after it is handed at the next start; a start with nothing changed
/// since hands nothing.
pub async fn a_start_drive_hands_what_changed_since_the_restart_cursor<H: DriveHarness>(
    harness: H,
) {
    let aggregates = harness.aggregates();
    let a = stream(&aggregates.first, 1);
    let scope = Scope::aggregate(&aggregates.first);
    append(&harness, &a, 1).await;
    let probe = Probe::new();
    let mut bus = harness.bus(super::Wake::Poll, super::Carry::Exact);
    project(
        &harness,
        &mut bus,
        super::PROBE,
        scope.clone(),
        super::credit(1),
        &probe,
    );
    driven(&harness, &bus, Since::Restart).await;
    assert!(probe.handed().is_empty(), "a first start hands nothing");
    drop(bus);
    append(&harness, &a, 1).await;
    let probe = Probe::new();
    let mut bus = harness.bus(super::Wake::Poll, super::Carry::Exact);
    project(
        &harness,
        &mut bus,
        super::PROBE,
        scope,
        super::credit(1),
        &probe,
    );
    driven(&harness, &bus, Since::Restart).await;
    assert_eq!(
        probe.handed(),
        events(&a, 0..2),
        "caught up from the position"
    );
    driven(&harness, &bus, Since::Restart).await;
    assert_eq!(probe.handed().len(), 2, "the cursor moved past it");
}

/// Decision 14.166 under a driven hub: a catch-up an operator asks is run
/// by the next drive, through the stream's lane, and answered.
pub async fn a_drive_runs_a_triggered_catch_up<H: DriveHarness>(harness: H) {
    let aggregates = harness.aggregates();
    let a = stream(&aggregates.first, 1);
    append(&harness, &a, 2).await;
    let probe = Probe::new();
    let mut bus = harness.bus(super::Wake::Poll, super::Carry::Exact);
    let scope = Scope::aggregate(&aggregates.first);
    project(
        &harness,
        &mut bus,
        super::PROBE,
        scope,
        super::credit(1),
        &probe,
    );
    let standing = harness.standing(&bus);
    let asked = standing.catch_up(super::PROBE, a.clone(), 2);
    let cursor = harness.cursor().await;
    let (filled, _) = futures_join(asked, driven(&harness, &bus, Since::After(&cursor))).await;
    assert_eq!(probe.handed(), events(&a, 0..2), "to its head");
    let filled = filled.unwrap_or_else(|cause| panic!("not filled: {cause}"));
    assert_eq!(filled.settle, crate::Settle::Handled);
}

/// Both of two futures, polled together on the caller's task.
async fn futures_join<A: Future, B: Future>(a: A, b: B) -> (A::Output, B::Output) {
    let (mut a, mut b) = (std::pin::pin!(a), std::pin::pin!(b));
    let (mut left, mut right) = (None, None);
    std::future::poll_fn(|cx| {
        if left.is_none() {
            if let std::task::Poll::Ready(out) = a.as_mut().poll(cx) {
                left = Some(out);
            }
        }
        if right.is_none() {
            if let std::task::Poll::Ready(out) = b.as_mut().poll(cx) {
                right = Some(out);
            }
        }
        match (left.take(), right.take()) {
            (Some(l), Some(r)) => std::task::Poll::Ready((l, r)),
            (l, r) => {
                left = l;
                right = r;
                std::task::Poll::Pending
            }
        }
    })
    .await
}

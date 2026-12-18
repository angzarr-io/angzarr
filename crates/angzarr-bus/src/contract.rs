//! The conformance suite: what every [`Bus`] must do, as checks an
//! implementation's own tests run, one test per check.
//!
//! **Shape.**
//! - Each check is a `pub async fn` taking a fresh [`Harness`]: durable
//!   state (a stream store and the bus's positions) that nothing has
//!   written yet, and the means to build buses over it. Dropping a bus's
//!   serve and building another over the same state is a crash and a
//!   re-serve. It takes the [`Carry`] too, which it builds every bus with.
//! - The checks script their own handlers, a sink ([`Sink`]) and a policy
//!   ([`React`]), and the harness adapts each to its bus's handler types.
//! - The checks are runtime-agnostic: every wait is bounded by the
//!   harness's [`Harness::deadline`], on the caller's runtime.
//! - [`bus_contract!`](crate::bus_contract) stamps one test per check.
//!
//! **The checks.**
//!
//! | Check | Holds |
//! |---|---|
//! | [`a_crash_hands_again_exactly_what_the_stored_position_does_not_cover`] | at least once, nothing skipped, once an event arrives |
//! | [`a_re_served_policy_delivers_nothing_twice`] | routing in one place: ids derived, deduplicated |
//! | [`several_subscriptions_on_one_bus_are_each_served_their_scope`] | scope, one bus for many |
//! | [`a_streams_events_are_handed_one_at_a_time_in_order_by_default`] | per-stream order |
//! | [`credit_bounds_what_is_in_flight`] | instances, one of a stream |
//! | [`a_policys_position_moves_only_with_its_outputs`] | the atomic commit |
//! | [`a_held_failure_is_handed_again`] | a projector's retryable failure handed again |
//! | [`a_projectors_bug_is_dead_lettered_and_its_stream_goes_on`] | a projector's bug dead-lettered, passed |
//! | [`a_policys_bug_is_dead_lettered_or_held`] | a policy's failure is its router's |
//! | [`a_purged_stream_hands_a_projector_its_tombstone_then_what_follows`] | purged streams |
//! | [`a_commit_wakes_the_bus_with_no_poll`] | the wake source |
//! | [`out_of_order_deliveries_are_served_in_stream_order_from_the_store`] | order from the store, late originals not handled twice |
//! | [`a_policys_out_of_order_triggers_are_reacted_to_in_stream_order`] | a policy's order from the store |
//! | [`a_held_delivery_is_settled_held_and_delivered_again`] | every delivery settled; a nack redelivered |
//! | [`seventy_delivered_last_first_are_handled_in_order`] | recovery in batches, order from the store |
//! | [`a_missing_predecessor_holds_and_is_never_skipped`] | a miss holds; at the cap dead-lettered, never skipped |
//! | [`a_poison_event_recovered_from_the_store_is_dead_lettered_at_the_cap`] | attempts counted across sources |
//! | [`a_long_gap_is_recovered_within_credit`] | recovery within credit |
//! | [`a_held_delivery_carries_its_delay`] | held with the retry policy's delay |
//! | [`a_serve_with_nothing_to_serve_ends_only_when_it_is_stopped`] | no idle: a serve ends when it is stopped |
//! | [`a_stop_settles_what_is_in_flight_and_takes_nothing_new`] | the drain: settle, record, take nothing new |
//! | [`a_stop_fired_before_the_serve_delivers_nothing`] | a stop already fired |
//! | [`each_delivery_is_reported_as_it_settles`] | reports as each delivery settles, not at the end |
//! | [`a_stopped_serve_leaves_its_positions_for_the_next`] | positions recorded across a stop |
//! | [`a_failed_fill_is_retried_in_the_bus_and_never_reaches_the_transport`] | the bus's own read failing stays in the bus |
//! | [`a_store_failure_inside_a_delivery_is_retried_in_the_bus_not_handed_back`] | a store failure inside a delivery stays in the bus |
//! | [`a_store_lost_for_good_ends_the_serve_and_its_delivery_is_handed_again_after`] | a lost store never retried in place nor lettered (C-1193) |
//! | [`a_store_lost_inside_a_policys_step_ends_the_serve_and_its_trigger_is_handed_again_after`] | a lost store under a handler's step ends the serve too ([`Answer::Lost`](crate::Answer::Lost)) |
//! | [`deliveries_waiting_ahead_of_the_mark_stay_unsettled_and_are_never_nacked`] | credit, not a nack, bounds what waits ahead |
//! | [`a_handlers_failure_is_the_one_hold_the_transport_sees`] | only a handler's failure raises an attempt |
//! | [`a_held_delivery_never_comes_back_at_once`] | no zero-delay hold |
//! | [`a_serve_catches_nothing_up_at_its_start`] | a first start reads nothing; a stream caught up when an event of it arrives (decision 14.166) |
//! | [`an_event_committed_with_the_serve_down_is_handed_at_the_next_start`] | the restart cursor: what changed since it is handed at the next start, with no further event |
//! | [`a_held_fill_holds_the_arriving_delivery_and_is_handed_again`] | a fill's held event holds the delivery that arrived, redelivered |
//! | [`a_triggered_catch_up_hands_a_served_stream_to_its_head`] | an operator's catch-up through the stream's lane |
//! | [`a_store_lost_for_good_answers_every_triggered_catch_up_with_the_loss`] | no catch-up waits for a serve that never comes (decision 14.164) |
//!
//! **Broker-like.** [`bus_contract!`](crate::bus_contract) runs every check
//! twice: [`Carry::Exact`], and [`Carry::Broker`]: its transports redeliver
//! what was settled (duplicates), say nothing when caught up (no transport
//! can), deliver no two streams in step (no global order), and are slow
//! (what is in flight stays in flight). The contract may assume only what
//! RabbitMQ, Kafka, JetStream and SQS all honour, and the in-process bus may
//! not give its hosts more. **No check ends on a quiet moment**: each ends
//! on what was handled, a probe, or the harness's deadline, by firing a
//! stop.
//!
//! **The invariant every check keeps:** events missing or out of order are
//! recovered and applied in stream order; the transport's own copies,
//! arriving later, are dropped as duplicates, never handed again.
//!
//! **The driven driver's checks** ([`drive`],
//! [`drive_contract!`](crate::drive_contract)), for a bus a call drives.
//!
//! **A drain to the heads** ([`drain_to_heads`]): the stop a test serves
//! with to serve "what is there now".
//!
//! **The transport's checks** ([`transport`]), for any transport (a broker
//! adapter, the store's): what a delivery carries, redelivery of what was
//! not settled and of what was held, credit, and purged streams.

#[path = "transport_contract.rs"]
pub mod transport;

#[path = "positions_contract.rs"]
pub mod positions;

#[path = "broker_like_contract.rs"]
mod broker_like;

#[path = "reference_contract.rs"]
pub mod reference;

#[path = "support_contract.rs"]
mod support;

#[path = "drive_contract.rs"]
pub mod drive;

#[path = "drain_contract.rs"]
mod drain;

pub use drain::drain_to_heads;

pub use broker_like::{Brokerish, Carry};

use std::collections::{BTreeMap, VecDeque};
use std::future::{poll_fn, Future};
use std::num::NonZeroUsize;
use std::pin::{pin, Pin};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::task::Poll;

use angzarr_ports::{BoxFuture, CommitSignal, MaybeSend, MaybeSync, Opaque, Page, StoreError};
use angzarr_proto::ids::reaction_id;
use angzarr_proto::v1::{event_meta::Causation, Cover, EventPage, EventRef, Sequence, Uuid};
use coded_diagnostic::Report as Cause;

use super::stop::stop;
use super::transport::{
    Body, Delivery as Carried, Feed, Opening, OrderingKey, PullTransport, Settle,
};
use super::{
    Bus, Credit, Failed, Lost, MemoryPositions, Outcome, Report, Scope, Standing, Subscription,
    Unstarted,
};
use support::{bump, credit, nonzero, stream, yields, Driven};

/// How a bus the suite builds wakes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Wake {
    /// On a commit, and on a poll often enough that a held failure is
    /// handed again within the deadline.
    Poll,
    /// On a commit alone: no poll fires within the deadline.
    CommitOnly,
}

/// The aggregates the suite writes to.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Aggregates {
    /// An aggregate whose streams the suite appends to.
    pub first: String,
    /// Another, for scope.
    pub second: String,
    /// The aggregate a policy's outputs go to. Each output records exactly
    /// one event at its root.
    pub target: String,
}

/// What a sink is handed.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Delivery {
    /// One event: its stream and sequence.
    Event {
        /// The stream.
        stream: Cover,
        /// The event's sequence.
        sequence: u64,
    },
}

/// How a sink fails, as a handler's status classes it (command-handling.md
/// §3): the harness answers each under a status of its class.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Failing {
    /// A retryable failure (UNAVAILABLE): retried, then dead-lettered at the
    /// bus's retry cap.
    Retryable(Cause),
    /// A bug (INTERNAL): dead-lettered at once, the event passed.
    Bug(Cause),
}

/// The suite's projector: what a harness serves as its bus's
/// [`Bus::Projector`].
pub trait Sink: MaybeSend + MaybeSync {
    /// Handle `delivery`: `Ok` is handled, an error a failure of its class.
    fn handle(&self, delivery: Delivery) -> BoxFuture<'_, Result<(), Failing>>;
}

/// The suite's policy: what a harness serves as its bus's [`Bus::Policy`].
pub trait React: MaybeSend + MaybeSync {
    /// The outputs for `trigger`, as the roots of the target aggregate's
    /// streams each goes to, in order (one output each); an error is the
    /// policy's bug.
    fn react(&self, trigger: &EventRef) -> BoxFuture<'_, Result<Vec<Uuid>, Cause>>;
}

/// A bus implementation, as the suite drives it.
pub trait Harness {
    /// The bus's projector type.
    type Projector;
    /// The bus's policy type.
    type Policy;
    /// A bus over the harness's state.
    type Bus<'h>: Bus<Projector = Self::Projector, Policy = Self::Policy>
    where
        Self: 'h;
    /// The same bus over the suite's [`Scripted`] transport.
    type Scripted<'h>: Bus<Projector = Self::Projector, Policy = Self::Policy>
    where
        Self: 'h;

    /// The aggregates the suite writes to.
    fn aggregates(&self) -> Aggregates;
    /// A new bus with no subscription, over the harness's state: built
    /// again after another is dropped, it is that bus re-served. Its
    /// transport is carried as `carry` says: the harness wraps what it
    /// delivers through in [`Brokerish::new`]`(transport, carry)`.
    fn bus(&self, wake: Wake, carry: Carry) -> Self::Bus<'_>;
    /// A new bus over the harness's state whose deliveries `transport`
    /// makes, in the order it is scripted, carried as `carry` says.
    fn bus_over(&self, transport: Scripted, carry: Carry) -> Self::Scripted<'_>;
    /// Where `bus`'s subscriptions stand: what a check waits on to commit
    /// once a subscription is served (a serve's start catches up only what
    /// changed since its restart cursor, decision 14.166 as amended), and
    /// asks a triggered catch-up through.
    fn standing(&self, bus: &Self::Bus<'_>) -> Standing;
    /// `sink` as the bus's projector named `name`.
    fn projector(&self, name: &str, sink: Arc<dyn Sink>) -> Self::Projector;
    /// `react` as the bus's policy named `name`, over `source`'s events,
    /// to [`Aggregates::target`]: each root it answers one output there.
    fn policy(&self, name: &str, source: &str, react: Arc<dyn React>) -> Self::Policy;
    /// Commit one event at `stream`'s head.
    fn append(&self, stream: &Cover) -> impl Future<Output = ()>;
    /// Purge `stream`: its events gone, the positions on it kept.
    #[cfg(feature = "purge")]
    fn purge(&self, stream: &Cover) -> impl Future<Output = ()>;
    /// Every event on `stream`.
    fn landed(&self, stream: &Cover) -> impl Future<Output = Vec<EventPage>>;
    /// Subscription `name`'s stored position on `stream`.
    fn position(&self, name: &str, stream: &Cover) -> impl Future<Output = u64>;
    /// How many position rows are stored under subscription `name`, on any
    /// stream.
    fn position_rows(&self, name: &str) -> impl Future<Output = usize>;
    /// Put subscription `name`'s stored position on `stream` back at `to`:
    /// a checkpoint lost after what it covered landed.
    fn rewind(&self, name: &str, stream: &Cover, to: u64) -> impl Future<Output = ()>;
    /// The next `times` reads the bus makes of the stream store to fill a gap
    /// or resolve a reference (a recovery, the `GetEvents` call of a remote
    /// setup) fail: the store could not say.
    fn fail_reads(&self, times: u32);
    /// The next commit that moves a policy's position past a trigger whose
    /// answer was `outputs` outputs fails, landing nothing.
    fn fail_position_commit(&self, outputs: usize);
    /// The store is lost for good at the bus's next write (a projector's
    /// position, or a policy's commit of its position with its outputs):
    /// that write fails [`StoreError::Lost`], landing nothing (decision
    /// 14.164). Every write after it succeeds, as a restarted runtime's
    /// would: the bus must make none before it is built again.
    fn lose_store(&self);
    /// The bus's retry cap: how many attempts after the first a failing
    /// event is held before it is dead-lettered (at least 1).
    fn retry_cap(&self) -> u32;
    /// How many dead letters are kept.
    fn dead_letters(&self) -> impl Future<Output = usize>;
    /// Resolves when a check has waited longer than a check should. It must
    /// read no wall clock: a check is as slow as the machine it runs on (a
    /// debugger, a loaded host), and its outcome must not depend on that.
    /// [`hang`] builds one from the runtime's idle timer on a paused clock.
    fn deadline(&self) -> Pin<Box<dyn Future<Output = ()> + '_>>;
}

/// How often a check may be woken before it is a livelock: a bus that
/// spins without progress keeps the runtime busy, so a paused clock never
/// reaches its timer, and a count of wakes bounds it instead.
pub const WAKES: usize = 500_000;

/// A [`Harness::deadline`] from `idle`, a timer on a paused clock (which
/// advances only when every task is idle, so only a check that waits on
/// nothing spends it), and a bound of [`WAKES`] wakes for one that never
/// idles.
pub fn hang(idle: impl Future<Output = ()> + 'static) -> Pin<Box<dyn Future<Output = ()>>> {
    let mut idle = Box::pin(idle);
    let mut wakes = 0_usize;
    Box::pin(poll_fn(move |cx| {
        wakes += 1;
        if wakes > WAKES {
            return Poll::Ready(());
        }
        idle.as_mut().poll(cx)
    }))
}

/// The suite's projector's name.
const PROBE: &str = "probe";
/// Another projector's.
const SECOND: &str = "second";
/// A projector over both aggregates'.
const BOTH: &str = "both";
/// The suite's policy's.
const RELAY: &str = "relay";
/// How often a sink yields before it answers, so instances overlap.
const YIELDS: usize = 3;
/// How often a check yields to let a bus run to the point of waiting.
const WAITS: usize = 16;
/// The code of a scripted failure.
const SCRIPTED: &str = "angzarr-bus-contract-scripted-failure";

// ---------------------------------------------------------------- checks

/// A bus crashes with a stream's second event in its handler, the first
/// recorded: re-served, it hands the second again, the third and the new
/// one, and nothing it recorded, whether its start's restart cursor or the
/// new event's arrival catches the stream up.
pub async fn a_crash_hands_again_exactly_what_the_stored_position_does_not_cover<H: Harness>(
    harness: H,
    carry: Carry,
) {
    let aggregates = harness.aggregates();
    let a = stream(&aggregates.first, 1);
    let scope = Scope::aggregate(&aggregates.first);
    let stuck = Probe::new();
    stuck.lock().stuck.push(event(&a, 1));
    let mut bus = harness.bus(Wake::Poll, carry);
    project(&harness, &mut bus, PROBE, scope.clone(), credit(4), &stuck);
    let standing = harness.standing(&bus);
    let crash = async {
        served(&standing, &[PROBE]).await;
        append(&harness, &a, 3).await;
        until(|| async { harness.position(PROBE, &a).await == 1 }).await;
    };
    crash_when(&harness, &mut bus, "the first recorded", crash).await;
    drop(bus);
    let probe = Probe::new();
    let mut bus = harness.bus(Wake::Poll, carry);
    project(&harness, &mut bus, PROBE, scope, credit(4), &probe);
    let live = [(&a, 1)];
    serve_live(&harness, &mut bus, "re-served", &[PROBE], &live, |t| {
        t.handled >= 3
    })
    .await;
    assert_eq!(
        probe.handed(),
        events(&a, 1..4),
        "only what was not recorded, once an event arrived"
    );
    assert_eq!(harness.position(PROBE, &a).await, 4);
}

/// A policy answering two outputs per trigger delivers each once, its
/// command id `reaction_id(trigger, name, index)`; its checkpoint
/// lost and the bus re-served, it runs again on the stream's next event
/// and lands nothing twice.
pub async fn a_re_served_policy_delivers_nothing_twice<H: Harness>(harness: H, carry: Carry) {
    let aggregates = harness.aggregates();
    let a = stream(&aggregates.first, 1);
    let targets = [
        stream(&aggregates.target, 11),
        stream(&aggregates.target, 12),
    ];
    let relay = Relay::to(&targets);
    let mut bus = harness.bus(Wake::Poll, carry);
    react(&harness, &mut bus, RELAY, &aggregates.first, &relay);
    let live = [(&a, 2)];
    serve_live(&harness, &mut bus, "the policy", &[RELAY], &live, |t| {
        t.handled >= 2
    })
    .await;
    for (index, target) in targets.iter().enumerate() {
        let expected: Vec<Uuid> = (0..2).map(|s| derived(&a, s, index)).collect();
        let landed = causes(&harness.landed(target).await);
        assert_eq!(landed, expected, "output {index}'s ids, in order");
    }
    drop(bus);
    harness.rewind(RELAY, &a, 0).await;
    let mut bus = harness.bus(Wake::Poll, carry);
    react(&harness, &mut bus, RELAY, &aggregates.first, &relay);
    let live = [(&a, 1)];
    serve_live(&harness, &mut bus, "re-served", &[RELAY], &live, |t| {
        t.handled >= 3
    })
    .await;
    assert_eq!(relay.triggers().len(), 5, "the policy runs again");
    for (index, target) in targets.iter().enumerate() {
        let expected: Vec<Uuid> = (0..3).map(|s| derived(&a, s, index)).collect();
        let landed = causes(&harness.landed(target).await);
        assert_eq!(landed, expected, "output {index}: nothing lands twice");
    }
    assert_eq!(harness.position(RELAY, &a).await, 3);
}

/// Three projectors and a policy on one bus, over one aggregate, the other,
/// and both: each is handed every event of its scope and nothing else,
/// each with positions of its own.
pub async fn several_subscriptions_on_one_bus_are_each_served_their_scope<H: Harness>(
    harness: H,
    carry: Carry,
) {
    let aggregates = harness.aggregates();
    let (a, b) = (stream(&aggregates.first, 1), stream(&aggregates.second, 2));
    let (first, second, both) = (Probe::new(), Probe::new(), Probe::new());
    let relay = Relay::to(&[]);
    let mut bus = harness.bus(Wake::Poll, carry);
    let one = credit(2);
    let scope_both = Scope::of(&aggregates.first, &[&aggregates.second]);
    project(
        &harness,
        &mut bus,
        PROBE,
        Scope::aggregate(&aggregates.first),
        one,
        &first,
    );
    project(
        &harness,
        &mut bus,
        SECOND,
        Scope::aggregate(&aggregates.second),
        one,
        &second,
    );
    project(&harness, &mut bus, BOTH, scope_both, one, &both);
    react(&harness, &mut bus, RELAY, &aggregates.first, &relay);
    let names = [PROBE, SECOND, BOTH, RELAY];
    let live = [(&a, 2), (&b, 3)];
    serve_live(
        &harness,
        &mut bus,
        "four subscriptions",
        &names,
        &live,
        |t| t.handled >= 12,
    )
    .await;
    assert_eq!(sorted(first.done()), events(&a, 0..2));
    assert_eq!(sorted(second.done()), events(&b, 0..3));
    let mut all = events(&a, 0..2);
    all.extend(events(&b, 0..3));
    assert_eq!(sorted(both.done()), sorted(all));
    assert_eq!(relay.triggers(), [trigger(&a, 0), trigger(&a, 1)]);
    for (name, stream, at) in [
        (PROBE, &a, 2),
        (PROBE, &b, 0),
        (SECOND, &b, 3),
        (SECOND, &a, 0),
        (BOTH, &a, 2),
        (BOTH, &b, 3),
        (RELAY, &a, 2),
    ] {
        assert_eq!(
            harness.position(name, stream).await,
            at,
            "{name} on {}",
            stream.aggregate
        );
    }
}

/// With four instances and the default credit, two streams' events are
/// each handed one at a time, in order, to a projector and to a policy.
pub async fn a_streams_events_are_handed_one_at_a_time_in_order_by_default<H: Harness>(
    harness: H,
    carry: Carry,
) {
    let aggregates = harness.aggregates();
    let (a, b) = (stream(&aggregates.first, 1), stream(&aggregates.first, 2));
    let probe = Probe::new();
    let relay = Relay::to(&[]);
    let mut bus = harness.bus(Wake::Poll, carry);
    let scope = Scope::aggregate(&aggregates.first);
    project(
        &harness,
        &mut bus,
        PROBE,
        scope,
        Credit::new(nonzero(4)),
        &probe,
    );
    let policy = harness.policy(RELAY, &aggregates.first, relay.clone());
    subscribe(&mut bus, Subscription::policy(nonzero(4), policy));
    let live = [(&a, 5), (&b, 5)];
    serve_live(
        &harness,
        &mut bus,
        "in order",
        &[PROBE, RELAY],
        &live,
        |t| t.handled >= 20,
    )
    .await;
    assert_eq!(probe.lock().most_of_one, 1, "one event of a stream at once");
    let done = probe.done();
    let triggers = relay.triggers();
    for s in [&a, &b] {
        let of = |d: &&Delivery| matches!(d, Delivery::Event { stream, .. } if stream == s);
        let done: Vec<Delivery> = done.iter().filter(of).cloned().collect();
        assert_eq!(done, events(s, 0..5), "the projector, in order");
        let of = |t: &&EventRef| t.stream.as_ref() == Some(s);
        let reacted: Vec<EventRef> = triggers.iter().filter(of).cloned().collect();
        let expected: Vec<EventRef> = (0..5).map(|n| trigger(s, n)).collect();
        assert_eq!(reacted, expected, "the policy, in order");
    }
}

/// Two instances over four streams have two events in their handler at
/// once, never more, and never two of one stream. The first two wait for each
/// other in the handler, so a bus that takes fewer fails by its deadline.
pub async fn credit_bounds_what_is_in_flight<H: Harness>(harness: H, carry: Carry) {
    const INSTANCES: usize = 2;
    let aggregates = harness.aggregates();
    let streams: Vec<Cover> = (1..=4).map(|n| stream(&aggregates.first, n)).collect();
    let probe = Probe::new();
    let mut bus = harness.bus(Wake::Poll, carry);
    let scope = Scope::aggregate(&aggregates.first);
    project(&harness, &mut bus, PROBE, scope, credit(INSTANCES), &probe);
    let standing = harness.standing(&bus);
    // Half committed and handled, then half more, its first two meeting
    // in the handler: the credit bounds the handler, and the feed takes as
    // many as it allows.
    let live = async {
        served(&standing, &[PROBE]).await;
        for s in &streams {
            append(&harness, s, 2).await;
        }
        until(|| async { probe.done().len() >= 8 }).await;
        probe.meet_after(8, INSTANCES);
        for s in &streams {
            append(&harness, s, 2).await;
        }
    };
    let tally = Tally::default();
    let all = |t: &Totals| t.handled >= 16;
    serve_beside(&harness, &mut bus, "two instances", &tally, all, live).await;
    let state = probe.lock();
    assert_eq!(state.most, 2, "two instances, two at once");
    assert_eq!(state.most_of_one, 1, "one of a stream at once");
}

/// A policy's commit that would move its position past a trigger fails, and
/// is reported; handed again, the position moves and every output has
/// landed exactly once: never the position without its outputs, nor an
/// output twice.
pub async fn a_policys_position_moves_only_with_its_outputs<H: Harness>(harness: H, carry: Carry) {
    let aggregates = harness.aggregates();
    let a = stream(&aggregates.first, 1);
    let targets = [
        stream(&aggregates.target, 11),
        stream(&aggregates.target, 12),
    ];
    let relay = Relay::to(&targets);
    harness.fail_position_commit(targets.len());
    let mut bus = harness.bus(Wake::Poll, carry);
    react(&harness, &mut bus, RELAY, &aggregates.first, &relay);
    let live = [(&a, 1)];
    let what = "a failed commit, handed again";
    let handed = serve_live(&harness, &mut bus, what, &[RELAY], &live, |t| {
        !t.failures.is_empty() && t.handled >= 1
    })
    .await;
    let failed = handed
        .failures
        .iter()
        .map(|f| (f.subscription.as_str(), f.sequence));
    assert!(
        failed.into_iter().any(|at| at == (RELAY, Some(0))),
        "the commit failed"
    );
    assert_eq!(harness.position(RELAY, &a).await, 1);
    for target in &targets {
        assert_eq!(harness.landed(target).await.len(), 1, "each output once");
    }
}

/// A projector failing an event once, retryably, is handed it again (by
/// the bus's retry or its next poll), and handles it: nothing is
/// dead-lettered, and a failure reported names the subscription, stream
/// and sequence.
pub async fn a_held_failure_is_handed_again<H: Harness>(harness: H, carry: Carry) {
    let aggregates = harness.aggregates();
    let a = stream(&aggregates.first, 1);
    let probe = Probe::new();
    probe.lock().failing.push((event(&a, 0), false));
    let mut bus = harness.bus(Wake::Poll, carry);
    let scope = Scope::aggregate(&aggregates.first);
    project(&harness, &mut bus, PROBE, scope, credit(1), &probe);
    let live = [(&a, 1)];
    let tally = serve_live(&harness, &mut bus, "handed again", &[PROBE], &live, |t| {
        t.handled >= 1
    })
    .await;
    for failed in &tally.failures {
        let at = (
            failed.subscription.as_str(),
            &failed.stream,
            failed.sequence,
        );
        assert_eq!(at, (PROBE, &a, Some(0)));
    }
    assert_eq!(probe.handed(), [event(&a, 0), event(&a, 0)]);
    assert_eq!(probe.done(), [event(&a, 0)]);
    assert_eq!(harness.position(PROBE, &a).await, 1);
    assert_eq!(harness.dead_letters().await, 0, "nothing dead-lettered");
}

/// A projector's bug on an event is reported and dead-lettered at once,
/// and the event passed: it is not handed again, its stream goes on, and
/// the position is past it.
pub async fn a_projectors_bug_is_dead_lettered_and_its_stream_goes_on<H: Harness>(
    harness: H,
    carry: Carry,
) {
    let aggregates = harness.aggregates();
    let a = stream(&aggregates.first, 1);
    let probe = Probe::new();
    probe.lock().failing.push((event(&a, 0), true));
    let mut bus = harness.bus(Wake::Poll, carry);
    let scope = Scope::aggregate(&aggregates.first);
    project(&harness, &mut bus, PROBE, scope, credit(1), &probe);
    let live = [(&a, 2)];
    let what = "a projector's bug";
    let tally = serve_live(&harness, &mut bus, what, &[PROBE], &live, |t| {
        t.handled >= 1
    })
    .await;
    let reported: Vec<_> = (tally.failures.iter())
        .map(|f| (f.subscription.as_str(), &f.stream, f.sequence))
        .collect();
    assert_eq!(reported, [(PROBE, &a, Some(0))]);
    assert_eq!(probe.handed(), events(&a, 0..2), "handed once");
    assert_eq!(probe.done(), [event(&a, 1)]);
    assert_eq!(harness.position(PROBE, &a).await, 2);
    assert!(harness.dead_letters().await >= 1, "dead-lettered");
}

/// A policy whose every answer is a bug has it reported; then either its
/// position moved past the trigger with a dead letter kept, and it is not
/// run again, or the position stayed and it is.
pub async fn a_policys_bug_is_dead_lettered_or_held<H: Harness>(harness: H, carry: Carry) {
    let aggregates = harness.aggregates();
    let a = stream(&aggregates.first, 1);
    let relay = Relay::to(&[]);
    relay.lock().failing = true;
    let mut bus = harness.bus(Wake::Poll, carry);
    react(&harness, &mut bus, RELAY, &aggregates.first, &relay);
    // Passed (its position moved past it), or held and run again: either
    // ends on what was reported or run, never on a quiet moment.
    let watched = relay.clone();
    let enough = move |t: &Totals| {
        let passed = t.failures.iter().any(|f| f.outcome == Outcome::Passed);
        passed || (!t.failures.is_empty() && watched.triggers().len() >= 2)
    };
    let live = [(&a, 1)];
    let tally = serve_live(
        &harness,
        &mut bus,
        "a policy's bug",
        &[RELAY],
        &live,
        enough,
    )
    .await;
    for failed in &tally.failures {
        let at = (
            failed.subscription.as_str(),
            &failed.stream,
            failed.sequence,
        );
        assert_eq!(at, (RELAY, &a, Some(0)));
    }
    let runs = relay.triggers().len();
    match harness.position(RELAY, &a).await {
        0 => assert!(runs >= 2, "held, so handed again"),
        _ => {
            assert!(
                harness.dead_letters().await >= 1,
                "moved past, dead-lettered"
            );
            assert_eq!(runs, 1, "moved past, not run again");
        }
    }
}

/// A serve with nothing to serve does not end by itself: it ends when it is
/// stopped, having served nothing. A bus that returns because nothing is
/// owed has an idle moment no broker can give it.
pub async fn a_serve_with_nothing_to_serve_ends_only_when_it_is_stopped<H: Harness>(
    harness: H,
    carry: Carry,
) {
    let aggregates = harness.aggregates();
    let probe = Probe::new();
    let mut bus = harness.bus(Wake::Poll, carry);
    let scope = Scope::aggregate(&aggregates.first);
    project(&harness, &mut bus, PROBE, scope, credit(1), &probe);
    let (handle, stop) = stop();
    let tally = Tally::default();
    let mut serving = pin!(bus.serve(stop, tally.reporting()));
    let mut run = Driven::new(serving.as_mut(), harness.deadline());
    let mut polls = 0;
    let waited = run.until("waiting", || bump(&mut polls, WAITS * 4)).await;
    assert!(waited.is_none(), "it ended before it was stopped");
    handle.fire();
    let ended = run.until("stopped", || false).await;
    match ended {
        Some(Ok(())) => assert!(tally.is_empty(), "nothing was served"),
        Some(Err(error)) => panic!("stopped: the bus stopped: {}", Cause::of(&error)),
        None => panic!("stopped: it did not end"),
    }
}

/// A stop fired while a delivery is in its handler takes nothing new, waits
/// for that delivery to settle (its position recorded), and then returns:
/// the drain, in a serve that is never told it is caught up.
pub async fn a_stop_settles_what_is_in_flight_and_takes_nothing_new<H: Harness>(
    harness: H,
    carry: Carry,
) {
    let aggregates = harness.aggregates();
    let a = stream(&aggregates.first, 1);
    let probe = Probe::new();
    probe.lock().gated_on.push(event(&a, 0));
    let mut bus = harness.bus(Wake::Poll, carry);
    let scope = Scope::aggregate(&aggregates.first);
    project(&harness, &mut bus, PROBE, scope, credit(1), &probe);
    let standing = harness.standing(&bus);
    let (handle, stop) = stop();
    let tally = Tally::default();
    let mut serving = pin!(bus.serve(stop, tally.reporting()));
    let mut run = Driven::new(serving.as_mut(), harness.deadline());
    // Served first, then three committed: the first of them is in the
    // handler when the stop fires.
    let served = run.until("served", || standing.is(PROBE)).await;
    assert!(served.is_none(), "it ended before it was served");
    append(&harness, &a, 3).await;
    let early = run
        .until("the first is in its handler", || {
            probe.handed().contains(&event(&a, 0))
        })
        .await;
    assert!(early.is_none(), "it ended with a delivery to come");
    handle.fire();
    let mut polls = 0;
    let waited = run.until("draining", || bump(&mut polls, WAITS * 4)).await;
    assert!(waited.is_none(), "it ended with a delivery in its handler");
    probe.release();
    match run.until("drained", || false).await {
        Some(Ok(())) => {}
        Some(Err(error)) => panic!("drained: the bus stopped: {}", Cause::of(&error)),
        None => panic!("drained: it did not end"),
    }
    assert_eq!(probe.handed(), [event(&a, 0)], "nothing new was taken");
    assert_eq!(probe.done(), [event(&a, 0)], "what was in flight finished");
    assert_eq!(tally.handled(), 1, "and was served");
    assert_eq!(
        harness.position(PROBE, &a).await,
        1,
        "its position recorded"
    );
}

/// A stop fired before the serve begins delivers nothing: the serve returns
/// at once, nothing handed, no position moved.
pub async fn a_stop_fired_before_the_serve_delivers_nothing<H: Harness>(harness: H, carry: Carry) {
    let aggregates = harness.aggregates();
    let a = stream(&aggregates.first, 1);
    append(&harness, &a, 2).await;
    let probe = Probe::new();
    let mut bus = harness.bus(Wake::Poll, carry);
    let scope = Scope::aggregate(&aggregates.first);
    project(&harness, &mut bus, PROBE, scope, credit(1), &probe);
    let (handle, stop) = stop();
    handle.fire();
    let tally = Tally::default();
    let mut serving = pin!(bus.serve(stop, tally.reporting()));
    let mut run = Driven::new(serving.as_mut(), harness.deadline());
    match run.until("stopped", || false).await {
        Some(Ok(())) => {}
        Some(Err(error)) => panic!("stopped: the bus stopped: {}", Cause::of(&error)),
        None => panic!("stopped: it did not end"),
    }
    assert!(tally.is_empty(), "nothing served");
    assert!(probe.handed().is_empty(), "nothing handed");
    assert_eq!(harness.position(PROBE, &a).await, 0, "no position moved");
}

/// Each delivery is reported as it settles, not at the end of the serve:
/// when a handled event is reported its handler has answered and the next
/// has not, and a failure is reported at its turn with what became of it.
pub async fn each_delivery_is_reported_as_it_settles<H: Harness>(harness: H, carry: Carry) {
    let aggregates = harness.aggregates();
    let a = stream(&aggregates.first, 1);
    let probe = Probe::new();
    probe.lock().failing.push((event(&a, 1), true));
    let mut bus = harness.bus(Wake::Poll, carry);
    let scope = Scope::aggregate(&aggregates.first);
    project(&harness, &mut bus, PROBE, scope, credit(1), &probe);
    let standing = harness.standing(&bus);
    let (handle, stop) = stop();
    let log: Arc<Mutex<Vec<(String, usize)>>> = Arc::default();
    let (watched, kept) = (probe.clone(), log.clone());
    let report = move |report: &Report<'_>| {
        let answered = watched.done().len();
        let what = match report {
            Report::Handled { sequence, .. } => format!("handled {sequence}"),
            Report::Failed(f) => format!("failed {:?} {:?}", f.sequence, f.outcome),
            Report::Unstarted(unstarted) => format!("unstarted {unstarted}"),
            Report::Anomaly(anomaly) => format!("anomaly {anomaly}"),
        };
        kept.lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push((what, answered));
    };
    let mut serving = pin!(bus.serve(stop, report));
    let mut run = Driven::new(serving.as_mut(), harness.deadline());
    let served = run.until("served", || standing.is(PROBE)).await;
    assert!(served.is_none(), "it ended before it was served");
    append(&harness, &a, 3).await;
    let early = run.until("two handled", || probe.done().len() >= 2).await;
    assert!(early.is_none(), "it ended before it was stopped");
    handle.fire();
    match run.until("stopped", || false).await {
        Some(Ok(())) => {}
        Some(Err(error)) => panic!("stopped: the bus stopped: {}", Cause::of(&error)),
        None => panic!("stopped: it did not end"),
    }
    let log = log.lock().unwrap_or_else(PoisonError::into_inner).clone();
    let expected = [
        ("handled 0", 1),
        ("failed Some(1) Passed", 1),
        ("handled 2", 2),
    ];
    let expected: Vec<(String, usize)> = (expected.into_iter())
        .map(|(what, answered)| (what.to_string(), answered))
        .collect();
    assert_eq!(log, expected, "each, in its turn, as it settled");
}

/// A serve stopped leaves every position it handled recorded: served again,
/// the bus hands exactly what was not handled once an event of the stream
/// arrives, nothing twice and nothing skipped.
pub async fn a_stopped_serve_leaves_its_positions_for_the_next<H: Harness>(
    harness: H,
    carry: Carry,
) {
    let aggregates = harness.aggregates();
    let a = stream(&aggregates.first, 1);
    let scope = Scope::aggregate(&aggregates.first);
    let (first, second) = (Probe::new(), Probe::new());
    let mut bus = harness.bus(Wake::Poll, carry);
    project(&harness, &mut bus, PROBE, scope, credit(1), &first);
    let live = [(&a, 4)];
    serve_live(
        &harness,
        &mut bus,
        "the first serve",
        &[PROBE],
        &live,
        |t| t.handled >= 2,
    )
    .await;
    let handled = first.done();
    assert!(handled.len() >= 2, "stopped once two were handled");
    assert_eq!(
        harness.position(PROBE, &a).await,
        handled.len() as u64,
        "every one handled is recorded"
    );
    drop(bus);
    let mut bus = harness.bus(Wake::Poll, carry);
    let scope = Scope::aggregate(&aggregates.first);
    project(&harness, &mut bus, PROBE, scope, credit(1), &second);
    let owed = 5 - handled.len() as u64;
    let live = [(&a, 1)];
    serve_live(
        &harness,
        &mut bus,
        "the next serve",
        &[PROBE],
        &live,
        move |t| t.handled >= owed,
    )
    .await;
    let mut all = handled;
    all.extend(second.done());
    assert_eq!(
        all,
        events(&a, 0..5),
        "each once, in order, across the stop"
    );
    assert_eq!(harness.position(PROBE, &a).await, 5);
}

/// A fill the bus cannot read is the bus's own problem, not a failure of
/// the delivery: the read of the authoritative store (a recovery, in a
/// remote setup the `GetEvents` call) that fails is retried in the bus
/// while the delivery stays unsettled, so the broker is never handed back a
/// redelivery for it (which would count against its delivery limit). The
/// delivery is settled once, handled, its attempt never raised.
pub async fn a_failed_fill_is_retried_in_the_bus_and_never_reaches_the_transport<H: Harness>(
    harness: H,
    carry: Carry,
) {
    let aggregates = harness.aggregates();
    let a = stream(&aggregates.first, 1);
    append(&harness, &a, 3).await;
    // The feed carries the last of three: the fill of the first two from
    // the store fails three times.
    let script = Scripted::new([(a.clone(), 2, Body::Reference)]);
    harness.fail_reads(3);
    let probe = Probe::new();
    let mut bus = harness.bus_over(script.clone(), carry);
    let scope = Scope::aggregate(&aggregates.first);
    project(&harness, &mut bus, PROBE, scope, credit(1), &probe);
    let all = script.clone();
    serve(&harness, &mut bus, "a failed fill", move |_| {
        !all.settled().is_empty()
    })
    .await;
    let settled: Vec<_> = (script.settled().into_iter())
        .map(|(_, sequence, attempt, settle)| (sequence, attempt, settle))
        .collect();
    assert_eq!(
        settled,
        [(2, 0, Settle::Handled)],
        "settled once, no hold, no attempt counted"
    );
    assert_eq!(probe.handed(), events(&a, 0..3), "in order, once each");
    assert_eq!(harness.position(PROBE, &a).await, 3);
}

/// A store failure inside a delivery (here a position that cannot be
/// written) is the bus's own problem too: it is retried in the bus, the
/// handler is not called again for it, and the transport sees no hold.
pub async fn a_store_failure_inside_a_delivery_is_retried_in_the_bus_not_handed_back<H: Harness>(
    harness: H,
    carry: Carry,
) {
    let aggregates = harness.aggregates();
    let a = stream(&aggregates.first, 1);
    append(&harness, &a, 2).await;
    let script = Scripted::new([
        (a.clone(), 0, Body::Reference),
        (a.clone(), 1, Body::Reference),
    ]);
    let probe = Probe::new();
    harness.fail_position_commit(1);
    let mut bus = harness.bus_over(script.clone(), carry);
    let scope = Scope::aggregate(&aggregates.first);
    project(&harness, &mut bus, PROBE, scope, credit(1), &probe);
    let all = script.clone();
    serve(&harness, &mut bus, "a store failure", move |_| {
        all.settled().len() >= 2
    })
    .await;
    assert_eq!(probe.handed(), events(&a, 0..2), "each handled once");
    let settles = script.settled().into_iter();
    let settled: Vec<_> = settles
        .map(|(_, _, attempt, settle)| (attempt, settle))
        .collect();
    assert_eq!(
        settled,
        [(0, Settle::Handled), (0, Settle::Handled)],
        "no hold, no attempt counted"
    );
    assert_eq!(harness.position(PROBE, &a).await, 2);
}

/// C-1193, decision 14.164 (angzarr-project's `health.md` section 5): a
/// store lost for good (its connection gone, a reopen needed) is never
/// retried in place, for a later success on it could not be trusted, and
/// never dead-lettered for, for no letter could be written. The position
/// write after the handler answers meets it: the serve ends at once with
/// that error, though the store would take the write again; the delivery
/// is left unsettled, as a crash leaves it, the handler handed it once, no
/// letter kept, the position where it was. Served again (the restart), its
/// transport delivers it again, as a broker redelivers what was never
/// settled, and it is handed again and recorded.
pub async fn a_store_lost_for_good_ends_the_serve_and_its_delivery_is_handed_again_after<
    H: Harness,
>(
    harness: H,
    carry: Carry,
) {
    let aggregates = harness.aggregates();
    let a = stream(&aggregates.first, 1);
    append(&harness, &a, 1).await;
    let script = Scripted::new([(a.clone(), 0, Body::Reference)]);
    let probe = Probe::new();
    harness.lose_store();
    let mut bus = harness.bus_over(script.clone(), carry);
    let scope = Scope::aggregate(&aggregates.first);
    project(&harness, &mut bus, PROBE, scope.clone(), credit(1), &probe);
    let error = ended(&harness, &mut bus, "a lost store").await;
    assert!(
        error.is_lost(),
        "ended on the lost store: {}",
        Cause::of(&error)
    );
    assert_eq!(probe.handed(), events(&a, 0..1), "handed once, not again");
    let settled = script.settled();
    assert!(
        settled.is_empty(),
        "left unsettled, as a crash leaves it: {settled:?}"
    );
    assert_eq!(harness.dead_letters().await, 0, "no letter kept");
    assert_eq!(harness.position(PROBE, &a).await, 0, "nothing recorded");
    drop(bus);
    let again = Probe::new();
    let redelivered = Scripted::new([(a.clone(), 0, Body::Reference)]);
    let mut bus = harness.bus_over(redelivered, carry);
    project(&harness, &mut bus, PROBE, scope, credit(1), &again);
    serve(&harness, &mut bus, "restarted", |t| t.handled >= 1).await;
    assert_eq!(again.handed(), events(&a, 0..1), "handed again");
    assert_eq!(harness.position(PROBE, &a).await, 1);
}

/// Decision 14.164: a store lost for good under a handler's step (here a
/// policy's commit of its position with its output, which the dispatch
/// makes, not the bus) is a lost store to the bus as surely as one its own
/// call meets: the dispatch answers it lost
/// ([`Answer::Lost`](crate::Answer::Lost)), never held, so the bus neither
/// hands it again in place nor letters it, and the serve ends at once on
/// it. The delivery is left unsettled, as a crash leaves it, no letter
/// kept, neither the position nor the output landed. Served again (the
/// restart), its transport delivers it again, and the trigger is handed
/// again and its output lands once.
pub async fn a_store_lost_inside_a_policys_step_ends_the_serve_and_its_trigger_is_handed_again_after<
    H: Harness,
>(
    harness: H,
    carry: Carry,
) {
    let aggregates = harness.aggregates();
    let a = stream(&aggregates.first, 1);
    let target = stream(&aggregates.target, 11);
    append(&harness, &a, 1).await;
    let script = Scripted::new([(a.clone(), 0, Body::Reference)]);
    let relay = Relay::to(std::slice::from_ref(&target));
    harness.lose_store();
    let mut bus = harness.bus_over(script.clone(), carry);
    react(&harness, &mut bus, RELAY, &aggregates.first, &relay);
    let error = ended(&harness, &mut bus, "a lost store under a step").await;
    assert!(
        error.is_lost(),
        "ended on the lost store: {}",
        Cause::of(&error)
    );
    assert_eq!(
        relay.triggers(),
        [trigger(&a, 0)],
        "reacted once, not again"
    );
    let settled = script.settled();
    assert!(
        settled.is_empty(),
        "left unsettled, as a crash leaves it: {settled:?}"
    );
    assert_eq!(harness.dead_letters().await, 0, "no letter kept");
    assert_eq!(harness.position(RELAY, &a).await, 0, "nothing recorded");
    assert!(harness.landed(&target).await.is_empty(), "no output landed");
    drop(bus);
    let redelivered = Scripted::new([(a.clone(), 0, Body::Reference)]);
    let mut bus = harness.bus_over(redelivered, carry);
    react(&harness, &mut bus, RELAY, &aggregates.first, &relay);
    serve(&harness, &mut bus, "restarted", |t| t.handled >= 1).await;
    assert_eq!(relay.triggers().len(), 2, "handed again");
    assert_eq!(harness.position(RELAY, &a).await, 1);
    assert_eq!(harness.landed(&target).await.len(), 1, "its output once");
}

/// Deliveries that wait ahead of their stream's mark stay unsettled, within
/// the credit (the broker's prefetch): none is handed back to the broker to
/// make room, which would raise its attempt count with no handler having
/// failed.
pub async fn deliveries_waiting_ahead_of_the_mark_stay_unsettled_and_are_never_nacked<
    H: Harness,
>(
    harness: H,
    carry: Carry,
) {
    let aggregates = harness.aggregates();
    let a = stream(&aggregates.first, 1);
    append(&harness, &a, 10).await;
    let script = Scripted::new((0..10).rev().map(|n| (a.clone(), n, Body::Reference)));
    let probe = Probe::new();
    let mut bus = harness.bus_over(script.clone(), carry);
    let scope = Scope::aggregate(&aggregates.first);
    project(&harness, &mut bus, PROBE, scope, credit(10), &probe);
    let all = script.clone();
    serve(&harness, &mut bus, "ten ahead", move |_| {
        all.settled().len() >= 10
    })
    .await;
    assert_eq!(probe.handed(), events(&a, 0..10), "in order, once each");
    let settled = script.settled();
    assert_eq!(settled.len(), 10, "each settled once");
    let untouched = settled
        .iter()
        .all(|(_, _, attempt, settle)| *attempt == 0 && *settle == Settle::Handled);
    assert!(untouched, "none held, no attempt counted: {settled:?}");
}

/// What reaches a transport as a hold is a handler's failure alone: with
/// reads failing meanwhile, the one event its handler fails once is the one
/// hold the transport sees, and its attempt count rises by that one.
pub async fn a_handlers_failure_is_the_one_hold_the_transport_sees<H: Harness>(
    harness: H,
    carry: Carry,
) {
    let aggregates = harness.aggregates();
    let a = stream(&aggregates.first, 1);
    append(&harness, &a, 3).await;
    let script = Scripted::new([(a.clone(), 2, Body::Reference)]);
    let probe = Probe::new();
    probe.lock().failing.push((event(&a, 1), false));
    harness.fail_reads(2);
    let mut bus = harness.bus_over(script.clone(), carry);
    let scope = Scope::aggregate(&aggregates.first);
    project(&harness, &mut bus, PROBE, scope, credit(1), &probe);
    let all = script.clone();
    serve(&harness, &mut bus, "one failure", move |_| {
        all.settled().len() >= 2
    })
    .await;
    let settled: Vec<_> = (script.settled().into_iter())
        .map(|(_, sequence, attempt, settle)| (sequence, attempt, settle))
        .collect();
    assert!(
        matches!(
            settled[..],
            [(2, 0, Settle::Held { .. }), (2, 1, Settle::Handled)]
        ),
        "one hold, for the handler's failure: {settled:?}"
    );
    assert_eq!(harness.position(PROBE, &a).await, 3);
}

/// A hold is never immediate, whatever the retry policy: each is a delay of
/// at least [`RetryPolicy::MIN_DELAY`](crate::RetryPolicy::MIN_DELAY), so a
/// failing event cannot be redelivered at the broker's speed.
pub async fn a_held_delivery_never_comes_back_at_once<H: Harness>(harness: H, carry: Carry) {
    let aggregates = harness.aggregates();
    let a = stream(&aggregates.first, 1);
    append(&harness, &a, 1).await;
    let script = Scripted::new([(a.clone(), 0, Body::Reference)]);
    let probe = Probe::new();
    for _ in 0..2 {
        probe.lock().failing.push((event(&a, 0), false));
    }
    let mut bus = harness.bus_over(script.clone(), carry);
    let scope = Scope::aggregate(&aggregates.first);
    project(&harness, &mut bus, PROBE, scope, credit(1), &probe);
    let all = script.clone();
    serve(&harness, &mut bus, "two holds", move |_| {
        all.settled().len() >= 3
    })
    .await;
    let holds: Vec<_> = (script.settled().into_iter())
        .filter_map(|(_, _, _, settle)| match settle {
            Settle::Held { after } => Some(after),
            _ => None,
        })
        .collect();
    assert_eq!(holds.len(), 2, "held twice: {holds:?}");
    for after in holds {
        let delayed = after.is_some_and(|after| after >= crate::RetryPolicy::MIN_DELAY);
        assert!(
            delayed,
            "a hold carries a delay of at least a moment: {after:?}"
        );
    }
}

/// Decision 14.166 (angzarr-project's `bus-interface.md` §16.4): a first
/// serve's start catches nothing up (its restart cursor is taken there, so
/// what came before is no change since it). Events committed before it are not handed at
/// its start, however long it runs; once an event of their stream
/// arrives, the stream is handed from its position (0, for a subscription
/// that holds none) to that event, in order, once each, and a stream no
/// event arrives on stays unhanded. A start whose cost grows with the
/// store outlasts its supervisor.
pub async fn a_serve_catches_nothing_up_at_its_start<H: Harness>(harness: H, carry: Carry) {
    let aggregates = harness.aggregates();
    let (a, b) = (stream(&aggregates.first, 1), stream(&aggregates.first, 2));
    append(&harness, &a, 2).await;
    append(&harness, &b, 2).await;
    let probe = Probe::new();
    let mut bus = harness.bus(Wake::Poll, carry);
    let scope = Scope::aggregate(&aggregates.first);
    project(&harness, &mut bus, PROBE, scope, credit(2), &probe);
    let standing = harness.standing(&bus);
    let (handle, stop) = stop();
    let mut serving = pin!(bus.serve(stop, |_: &Report<'_>| {}));
    let mut run = Driven::new(serving.as_mut(), harness.deadline());
    let served = run.until("served", || standing.is(PROBE)).await;
    assert!(served.is_none(), "it ended before it was served");
    let mut polls = 0;
    let waited = run.until("started", || bump(&mut polls, WAITS * 4)).await;
    assert!(waited.is_none(), "it ended before it was stopped");
    assert!(probe.handed().is_empty(), "its start handed nothing");
    append(&harness, &a, 1).await;
    let arrived = run.until("arrived", || probe.done().len() >= 3).await;
    assert!(arrived.is_none(), "it ended before the event arrived");
    handle.fire();
    let ended = run.until("stopped", || false).await;
    assert!(ended.is_some_and(|ended| ended.is_ok()), "it ends, cleanly");
    assert_eq!(
        probe.handed(),
        events(&a, 0..3),
        "its stream, from 0, once each"
    );
    assert_eq!(harness.position(PROBE, &a).await, 3);
    assert_eq!(
        harness.position(PROBE, &b).await,
        0,
        "no event of it arrived"
    );
}

/// An event the fill reads from the store, which its handler fails
/// retryably, holds the delivery that arrived: settled held, it is
/// delivered again, and the fill reads the held event from the store
/// again, then what follows. Only the arriving delivery's hold reaches the
/// transport.
pub async fn a_held_fill_holds_the_arriving_delivery_and_is_handed_again<H: Harness>(
    harness: H,
    carry: Carry,
) {
    let aggregates = harness.aggregates();
    let a = stream(&aggregates.first, 1);
    append(&harness, &a, 3).await;
    let script = Scripted::new([(a.clone(), 2, Body::Reference)]);
    let probe = Probe::new();
    probe.lock().failing.push((event(&a, 1), false));
    let mut bus = harness.bus_over(script.clone(), carry);
    let scope = Scope::aggregate(&aggregates.first);
    project(&harness, &mut bus, PROBE, scope, credit(1), &probe);
    let caught = probe.clone();
    let tally = serve(&harness, &mut bus, "handed again", move |_| {
        caught.done().len() >= 3
    })
    .await;
    assert_eq!(
        probe.handed(),
        [event(&a, 0), event(&a, 1), event(&a, 1), event(&a, 2)],
        "the held event again, then what follows"
    );
    assert_eq!(tally.failures.len(), 1, "{:?}", tally.failures);
    let settled: Vec<_> = (script.settled().into_iter())
        .map(|(_, sequence, attempt, settle)| (sequence, attempt, settle))
        .collect();
    assert!(
        matches!(
            settled[..],
            [(2, 0, Settle::Held { .. }), (2, 1, Settle::Handled)]
        ),
        "the arriving delivery held once, then handled: {settled:?}"
    );
    assert_eq!(harness.position(PROBE, &a).await, 3);
    assert_eq!(harness.dead_letters().await, 0, "nothing dead-lettered");
}

/// The owner's amendment of decision 14.166 (C-1262): an event committed
/// while no serve runs (a crash between its commit and its delivery, a publish
/// lost) is handed at the next serve's start, though its stream never
/// gets another event: the start reads what changed since the
/// subscription's saved change-feed cursor. An alarm or an idle-close
/// timer serves exactly such streams; without it, the event waits for an
/// operator for good.
pub async fn an_event_committed_with_the_serve_down_is_handed_at_the_next_start<H: Harness>(
    harness: H,
    carry: Carry,
) {
    let aggregates = harness.aggregates();
    let a = stream(&aggregates.first, 1);
    let scope = Scope::aggregate(&aggregates.first);
    let first = Probe::new();
    let mut bus = harness.bus(Wake::Poll, carry);
    project(&harness, &mut bus, PROBE, scope.clone(), credit(1), &first);
    let live = [(&a, 1)];
    serve_live(&harness, &mut bus, "served", &[PROBE], &live, |t| {
        t.handled >= 1
    })
    .await;
    drop(bus);
    append(&harness, &a, 1).await;
    let probe = Probe::new();
    let mut bus = harness.bus(Wake::Poll, carry);
    project(&harness, &mut bus, PROBE, scope, credit(1), &probe);
    serve_live(&harness, &mut bus, "restarted", &[PROBE], &[], |t| {
        t.handled >= 1
    })
    .await;
    assert_eq!(
        probe.handed(),
        events(&a, 1..2),
        "the event committed while down, with no other event"
    );
    assert_eq!(harness.position(PROBE, &a).await, 2);
}

/// Decision 14.166: a catch-up an operator triggers on a served
/// subscription ([`Standing::catch_up`](crate::Standing::catch_up)) hands
/// the stream from the subscription's position up to the head asked, in
/// order, once each, through the stream's lane, and answers once it
/// settled; a stream at its head hands nothing. It is the remedy for a
/// stream no event arrives on (work a crash left owed, a subscription
/// added over existing history).
pub async fn a_triggered_catch_up_hands_a_served_stream_to_its_head<H: Harness>(
    harness: H,
    carry: Carry,
) {
    let aggregates = harness.aggregates();
    let a = stream(&aggregates.first, 1);
    append(&harness, &a, 3).await;
    let probe = Probe::new();
    let mut bus = harness.bus(Wake::Poll, carry);
    let scope = Scope::aggregate(&aggregates.first);
    project(&harness, &mut bus, PROBE, scope, credit(1), &probe);
    let standing = harness.standing(&bus);
    let answers: Arc<Mutex<Vec<Result<crate::Filled, Cause>>>> = Arc::default();
    let asking = async {
        let filled = standing.catch_up(PROBE, a.clone(), 3).await;
        answers
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(filled);
        let level = standing.catch_up(PROBE, a.clone(), 3).await;
        answers
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(level);
    };
    let tally = Tally::default();
    let asked = answers.clone();
    let done = move |_: &Totals| asked.lock().unwrap_or_else(PoisonError::into_inner).len() >= 2;
    serve_beside(&harness, &mut bus, "caught up", &tally, done, asking).await;
    assert_eq!(probe.handed(), events(&a, 0..3), "to its head, once each");
    assert_eq!(harness.position(PROBE, &a).await, 3);
    let handled = crate::Filled {
        settle: Settle::Handled,
        lettered: 0,
    };
    let answers = answers.lock().unwrap_or_else(PoisonError::into_inner);
    assert_eq!(
        answers[..],
        [Ok(handled), Ok(handled)],
        "handed, then level"
    );
}

/// Decision 14.164: a serve ended on a store lost for good is never served
/// again (only a restart of the runtime mends the store), so a triggered
/// catch-up that waited for the next serve would wait forever, and a
/// runtime's start that waits on one would never return. The catch-up
/// whose fill met the loss is answered with it as the serve ends, and one
/// asked after at once.
pub async fn a_store_lost_for_good_answers_every_triggered_catch_up_with_the_loss<H: Harness>(
    harness: H,
    carry: Carry,
) {
    let aggregates = harness.aggregates();
    let a = stream(&aggregates.first, 1);
    append(&harness, &a, 2).await;
    let probe = Probe::new();
    let mut bus = harness.bus(Wake::Poll, carry);
    let scope = Scope::aggregate(&aggregates.first);
    project(&harness, &mut bus, PROBE, scope, credit(1), &probe);
    let standing = harness.standing(&bus);
    harness.lose_store();
    let mut asked = pin!(standing.catch_up(PROBE, a.clone(), 2));
    let (_handle, stop) = stop();
    let mut serving = pin!(bus.serve(stop, |_: &Report<'_>| {}));
    let mut deadline = harness.deadline();
    let (mut answer, mut ended) = (None, None);
    poll_fn(|cx| {
        if ended.is_none() {
            ended = ready(serving.as_mut().poll(cx));
        }
        if answer.is_none() {
            answer = ready(asked.as_mut().poll(cx));
        }
        match (&answer, &ended) {
            (Some(_), Some(_)) => Poll::Ready(()),
            _ => deadline.as_mut().poll(cx),
        }
    })
    .await;
    assert!(
        matches!(answer, Some(Err(_))),
        "answered with the loss: {answer:?}"
    );
    let error = match ended {
        Some(Err(error)) => error,
        Some(Ok(_)) => panic!("the serve ended with no error"),
        None => panic!("the serve never ended"),
    };
    assert!(error.is_lost(), "ended on it: {}", Cause::of(&error));
    let lost = Err(Cause::of(&error));
    assert_eq!(answer, Some(lost.clone()), "the fill that met it");
    let mut later = pin!(standing.catch_up(PROBE, a.clone(), 2));
    let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
    assert_eq!(
        later.as_mut().poll(&mut cx),
        Poll::Ready(lost),
        "asked after, at once"
    );
    assert_eq!(probe.handed(), events(&a, 0..1), "handed until the loss");
    assert_eq!(harness.position(PROBE, &a).await, 0, "nothing recorded");
}

#[cfg(feature = "purge")]
/// A stream a projector handled is purged: sequences never restart, so the
/// projector is handed the tombstone at the next sequence, then what is
/// written after it, and its position moves past each.
pub async fn a_purged_stream_hands_a_projector_its_tombstone_then_what_follows<H: Harness>(
    harness: H,
    carry: Carry,
) {
    let aggregates = harness.aggregates();
    let a = stream(&aggregates.first, 1);
    let probe = Probe::new();
    let mut bus = harness.bus(Wake::Poll, carry);
    let scope = Scope::aggregate(&aggregates.first);
    project(&harness, &mut bus, PROBE, scope, credit(1), &probe);
    let live = [(&a, 2)];
    serve_live(
        &harness,
        &mut bus,
        "before the purge",
        &[PROBE],
        &live,
        |t| t.handled >= 2,
    )
    .await;
    let standing = harness.standing(&bus);
    let purged = async {
        served(&standing, &[PROBE]).await;
        harness.purge(&a).await;
    };
    let tally = Tally::default();
    let one = |t: &Totals| t.handled >= 1;
    serve_beside(&harness, &mut bus, "the purge", &tally, one, purged).await;
    assert_eq!(probe.done(), [event(&a, 0), event(&a, 1), event(&a, 2)]);
    assert_eq!(harness.position(PROBE, &a).await, 3);
    let live = [(&a, 1)];
    serve_live(&harness, &mut bus, "written again", &[PROBE], &live, |t| {
        t.handled >= 1
    })
    .await;
    assert_eq!(probe.done().last(), Some(&event(&a, 3)));
    assert_eq!(harness.position(PROBE, &a).await, 4);
}

/// A bus that is never polled, waiting, is woken by a commit and hands the
/// event committed, of a stream it had never seen.
pub async fn a_commit_wakes_the_bus_with_no_poll<H: Harness>(harness: H, carry: Carry) {
    let aggregates = harness.aggregates();
    let a = stream(&aggregates.first, 1);
    let probe = Probe::new();
    let mut bus = harness.bus(Wake::CommitOnly, carry);
    let scope = Scope::aggregate(&aggregates.first);
    project(&harness, &mut bus, PROBE, scope, credit(1), &probe);
    let standing = harness.standing(&bus);
    let tally = Tally::default();
    let commit = async {
        // Served, the bus is run to the point of waiting once everything
        // else has yielded many times, and no poll will fire to find the
        // commit.
        served(&standing, &[PROBE]).await;
        yields(WAITS).await;
        harness.append(&a).await;
    };
    serve_beside(
        &harness,
        &mut bus,
        "a commit",
        &tally,
        |t| t.handled >= 1,
        commit,
    )
    .await;
    assert_eq!(probe.handed(), [event(&a, 0)]);
}

/// A stream's deliveries arriving out of order (its last first, then the
/// others) are served in stream order: the first delivery's predecessors
/// are read from the store and handed first, and the late originals are
/// settled handled without their handler.
pub async fn out_of_order_deliveries_are_served_in_stream_order_from_the_store<H: Harness>(
    harness: H,
    carry: Carry,
) {
    let aggregates = harness.aggregates();
    let a = stream(&aggregates.first, 1);
    append(&harness, &a, 3).await;
    let pages = harness.landed(&a).await;
    let late = |at: usize| {
        (
            a.clone(),
            at as u64,
            Body::Event(Box::new(Page::decoded(pages[at].clone(), &Opaque))),
        )
    };
    let script = Scripted::new([(a.clone(), 2, Body::Reference), late(0), late(1)]);
    let probe = Probe::new();
    let mut bus = harness.bus_over(script.clone(), carry);
    let scope = Scope::aggregate(&aggregates.first);
    project(&harness, &mut bus, PROBE, scope, credit(1), &probe);
    let all = script.clone();
    serve(&harness, &mut bus, "out of order", move |_| {
        all.settled().len() >= 3
    })
    .await;
    assert_eq!(
        probe.handed(),
        events(&a, 0..3),
        "in stream order, once each"
    );
    let settled: Vec<_> = (script.settled().into_iter())
        .map(|(_, sequence, _, settle)| (sequence, settle))
        .collect();
    let handled = |sequence| (sequence, Settle::Handled);
    assert_eq!(settled, [handled(2), handled(0), handled(1)]);
    assert_eq!(harness.position(PROBE, &a).await, 3);
}

/// A policy's triggers delivered out of order are reacted to in stream
/// order.
pub async fn a_policys_out_of_order_triggers_are_reacted_to_in_stream_order<H: Harness>(
    harness: H,
    carry: Carry,
) {
    let aggregates = harness.aggregates();
    let a = stream(&aggregates.first, 1);
    append(&harness, &a, 2).await;
    let script = Scripted::new([
        (a.clone(), 1, Body::Reference),
        (a.clone(), 0, Body::Reference),
    ]);
    let relay = Relay::to(&[]);
    let mut bus = harness.bus_over(script.clone(), carry);
    react(&harness, &mut bus, RELAY, &aggregates.first, &relay);
    let all = script.clone();
    serve(&harness, &mut bus, "out of order", move |_| {
        all.settled().len() >= 2
    })
    .await;
    assert_eq!(relay.triggers(), [trigger(&a, 0), trigger(&a, 1)]);
    assert_eq!(harness.position(RELAY, &a).await, 2);
}

/// A delivery its handler fails retryably is settled held and delivered
/// again, its attempt one more, then settled handled.
pub async fn a_held_delivery_is_settled_held_and_delivered_again<H: Harness>(
    harness: H,
    carry: Carry,
) {
    let aggregates = harness.aggregates();
    let a = stream(&aggregates.first, 1);
    append(&harness, &a, 1).await;
    let script = Scripted::new([(a.clone(), 0, Body::Reference)]);
    let probe = Probe::new();
    probe.lock().failing.push((event(&a, 0), false));
    let mut bus = harness.bus_over(script.clone(), carry);
    let scope = Scope::aggregate(&aggregates.first);
    project(&harness, &mut bus, PROBE, scope, credit(1), &probe);
    let all = script.clone();
    serve(&harness, &mut bus, "held", move |_| {
        all.settled().len() >= 2
    })
    .await;
    let settled: Vec<_> = (script.settled().into_iter())
        .map(|(_, sequence, attempt, settle)| (sequence, attempt, settle))
        .collect();
    assert!(matches!(
        settled[..],
        [(0, 0, Settle::Held { .. }), (0, 1, Settle::Handled)]
    ));
}

/// Seventy events of a stream delivered last first are handled once each,
/// in stream order: the first delivery's predecessors recovered from the
/// store in batches, the later deliveries dropped as duplicates.
pub async fn seventy_delivered_last_first_are_handled_in_order<H: Harness>(
    harness: H,
    carry: Carry,
) {
    let aggregates = harness.aggregates();
    let a = stream(&aggregates.first, 1);
    append(&harness, &a, 70).await;
    let script = Scripted::new((0..70).rev().map(|n| (a.clone(), n, Body::Reference)));
    let probe = Probe::new();
    let mut bus = harness.bus_over(script.clone(), carry);
    let scope = Scope::aggregate(&aggregates.first);
    project(&harness, &mut bus, PROBE, scope, credit(4), &probe);
    let all = script.clone();
    serve(&harness, &mut bus, "seventy", move |_| {
        all.settled().len() >= 70
    })
    .await;
    assert_eq!(
        probe.handed(),
        events(&a, 0..70),
        "in stream order, once each"
    );
    let settles = script.settled().into_iter().map(|(_, _, _, settle)| settle);
    assert!(settles.into_iter().all(|settle| settle == Settle::Handled));
    assert_eq!(harness.position(PROBE, &a).await, 70);
}

/// A delivery whose predecessor no source has holds its stream: it is never
/// handed, the missing sequence never skipped; at the retry cap the
/// delivery is dead-lettered, and the stream stays where it was.
pub async fn a_missing_predecessor_holds_and_is_never_skipped<H: Harness>(
    harness: H,
    carry: Carry,
) {
    let aggregates = harness.aggregates();
    let (a, b) = (stream(&aggregates.first, 1), stream(&aggregates.first, 2));
    append(&harness, &a, 2).await;
    let pages = harness.landed(&a).await;
    let orphan = Body::Event(Box::new(Page::decoded(pages[1].clone(), &Opaque)));
    let script = Scripted::new([(b.clone(), 1, orphan)]);
    let probe = Probe::new();
    let mut bus = harness.bus_over(script.clone(), carry);
    let scope = Scope::aggregate(&aggregates.first);
    project(&harness, &mut bus, PROBE, scope, credit(1), &probe);
    let all = script.clone();
    let dead = move |_: &Totals| {
        let settles = all.settled().into_iter().map(|(_, _, _, settle)| settle);
        settles
            .into_iter()
            .any(|settle| settle == Settle::DeadLettered)
    };
    serve(&harness, &mut bus, "a missing predecessor", dead).await;
    let of_b: Vec<_> = (probe.handed().into_iter())
        .filter(|delivery| stream_of(delivery) == &b)
        .collect();
    assert!(of_b.is_empty(), "never handed past its gap: {of_b:?}");
    let held = (script.settled().into_iter())
        .filter(|(_, _, _, settle)| matches!(settle, Settle::Held { .. }))
        .count();
    assert_eq!(held, harness.retry_cap() as usize, "held to the cap");
    assert!(harness.dead_letters().await >= 1, "its letter kept");
    assert_eq!(harness.position(PROBE, &b).await, 0, "the stream held");
}

/// A poison event recovered from the store, not delivered by the
/// transport, counts its attempts all the same: it is handed up to the
/// retry cap, then dead-lettered, and its stream goes on.
pub async fn a_poison_event_recovered_from_the_store_is_dead_lettered_at_the_cap<H: Harness>(
    harness: H,
    carry: Carry,
) {
    let aggregates = harness.aggregates();
    let a = stream(&aggregates.first, 1);
    append(&harness, &a, 2).await;
    let script = Scripted::new([(a.clone(), 1, Body::Reference)]);
    let probe = Probe::new();
    let cap = harness.retry_cap();
    for _ in 0..=cap {
        probe.lock().failing.push((event(&a, 0), false));
    }
    let mut bus = harness.bus_over(script.clone(), carry);
    let scope = Scope::aggregate(&aggregates.first);
    project(&harness, &mut bus, PROBE, scope, credit(1), &probe);
    let (watched, second) = (probe.clone(), event(&a, 1));
    let done = move |_: &Totals| watched.done().contains(&second);
    serve(&harness, &mut bus, "a poison event", done).await;
    let tried = probe
        .handed()
        .into_iter()
        .filter(|d| *d == event(&a, 0))
        .count();
    assert_eq!(tried, cap as usize + 1, "handed up to the cap");
    assert!(harness.dead_letters().await >= 1, "dead-lettered");
    assert_eq!(harness.position(PROBE, &a).await, 2, "its stream went on");
}

/// A gap longer than a recovery batch is recovered in batches within the
/// credit, another stream going on meanwhile.
pub async fn a_long_gap_is_recovered_within_credit<H: Harness>(harness: H, carry: Carry) {
    let aggregates = harness.aggregates();
    let (a, b) = (stream(&aggregates.first, 1), stream(&aggregates.first, 2));
    append(&harness, &a, 150).await;
    append(&harness, &b, 1).await;
    let script = Scripted::new([
        (a.clone(), 149, Body::Reference),
        (b.clone(), 0, Body::Reference),
    ]);
    let probe = Probe::new();
    let mut bus = harness.bus_over(script.clone(), carry);
    let scope = Scope::aggregate(&aggregates.first);
    project(&harness, &mut bus, PROBE, scope, credit(2), &probe);
    let all = script.clone();
    serve(&harness, &mut bus, "a long gap", move |_| {
        all.settled().len() >= 2
    })
    .await;
    let of_a: Vec<Delivery> = (probe.handed().into_iter())
        .filter(|d| matches!(d, Delivery::Event { stream, .. } if *stream == a))
        .collect();
    assert_eq!(of_a, events(&a, 0..150), "in order, once each");
    assert!(
        probe.handed().contains(&event(&b, 0)),
        "the other stream handled"
    );
    let state = probe.lock();
    assert!(state.most <= 2, "within the instances");
    assert_eq!(state.most_of_one, 1, "one of a stream at once");
}

/// A held delivery is settled with the retry policy's delay.
pub async fn a_held_delivery_carries_its_delay<H: Harness>(harness: H, carry: Carry) {
    let aggregates = harness.aggregates();
    let a = stream(&aggregates.first, 1);
    append(&harness, &a, 1).await;
    let script = Scripted::new([(a.clone(), 0, Body::Reference)]);
    let probe = Probe::new();
    probe.lock().failing.push((event(&a, 0), false));
    let mut bus = harness.bus_over(script.clone(), carry);
    let scope = Scope::aggregate(&aggregates.first);
    project(&harness, &mut bus, PROBE, scope, credit(1), &probe);
    let all = script.clone();
    serve(&harness, &mut bus, "held", move |_| {
        all.settled().len() >= 2
    })
    .await;
    let first = script
        .settled()
        .into_iter()
        .next()
        .map(|(_, _, _, settle)| settle);
    assert!(
        matches!(first, Some(Settle::Held { after: Some(_) })),
        "held with a delay: {first:?}"
    );
}

/// An ephemeral projector keeps its positions in memory: each serve starts
/// every stream at 0, nothing is stored under its name, and after a
/// restart (a new bus) it is handed the history again, from 0, once an
/// event of the stream arrives.
pub async fn an_ephemeral_projector_starts_at_zero_each_serve_and_stores_no_position<H: Harness>(
    harness: H,
    carry: Carry,
) {
    let aggregates = harness.aggregates();
    let a = stream(&aggregates.first, 1);
    let scope = Scope::aggregate(&aggregates.first);
    let first = Probe::new();
    let mut bus = harness.bus(Wake::Poll, carry);
    project_ephemeral(&harness, &mut bus, PROBE, scope.clone(), credit(2), &first);
    let live = [(&a, 3)];
    serve_live(
        &harness,
        &mut bus,
        "the first serve",
        &[PROBE],
        &live,
        |t| t.handled >= 3,
    )
    .await;
    assert_eq!(first.handed(), events(&a, 0..3), "from 0, in order");
    assert_eq!(harness.position_rows(PROBE).await, 0, "no row stored");
    assert_eq!(harness.position(PROBE, &a).await, 0);
    drop(bus);
    let second = Probe::new();
    let mut bus = harness.bus(Wake::Poll, carry);
    project_ephemeral(&harness, &mut bus, PROBE, scope, credit(2), &second);
    let live = [(&a, 1)];
    serve_live(&harness, &mut bus, "the restart", &[PROBE], &live, |t| {
        t.handled >= 4
    })
    .await;
    assert_eq!(second.handed(), events(&a, 0..4), "the history again");
    assert_eq!(harness.position_rows(PROBE).await, 0, "still no row");
}

/// A policy's position moves only with its outputs, in the store's one
/// write, so a subscription that keeps its positions in memory may not be a
/// policy: the bus refuses it when it is subscribed.
pub async fn an_ephemeral_policy_is_refused<H: Harness>(harness: H, carry: Carry) {
    let aggregates = harness.aggregates();
    let relay = Relay::to(&[]);
    let mut bus = harness.bus(Wake::Poll, carry);
    let policy = harness.policy(RELAY, &aggregates.first, relay.clone());
    let tracker = Arc::new(MemoryPositions::new());
    let ephemeral = Subscription::policy(NonZeroUsize::MIN, policy).positions(tracker);
    assert!(bus.subscribe(ephemeral).is_err(), "refused");
    let policy = harness.policy(RELAY, &aggregates.first, relay);
    let durable = Subscription::policy(NonZeroUsize::MIN, policy);
    assert!(bus.subscribe(durable).is_ok(), "the same policy, durable");
}

/// An ephemeral projector is served deliveries out of order as a durable one
/// is: the first delivery's predecessors are recovered from the store and
/// handed first, the late originals dropped, and nothing is stored.
pub async fn an_ephemeral_projector_recovers_out_of_order_deliveries<H: Harness>(
    harness: H,
    carry: Carry,
) {
    let aggregates = harness.aggregates();
    let a = stream(&aggregates.first, 1);
    append(&harness, &a, 3).await;
    let script = Scripted::new([
        (a.clone(), 2, Body::Reference),
        (a.clone(), 0, Body::Reference),
        (a.clone(), 1, Body::Reference),
    ]);
    let probe = Probe::new();
    let mut bus = harness.bus_over(script.clone(), carry);
    let scope = Scope::aggregate(&aggregates.first);
    project_ephemeral(&harness, &mut bus, PROBE, scope, credit(1), &probe);
    let all = script.clone();
    serve(&harness, &mut bus, "out of order", move |_| {
        all.settled().len() >= 3
    })
    .await;
    assert_eq!(probe.handed(), events(&a, 0..3), "in order, once each");
    assert_eq!(harness.position_rows(PROBE).await, 0, "no row stored");
}

/// An ephemeral projector's failures are a durable one's: a retryable one is
/// held and handed again, a bug dead-lettered and passed, its stream going
/// on, and nothing is stored.
pub async fn an_ephemeral_projector_holds_and_dead_letters_as_a_durable_one<H: Harness>(
    harness: H,
    carry: Carry,
) {
    let aggregates = harness.aggregates();
    let a = stream(&aggregates.first, 1);
    let probe = Probe::new();
    probe.lock().failing.push((event(&a, 0), false));
    probe.lock().failing.push((event(&a, 1), true));
    let mut bus = harness.bus(Wake::Poll, carry);
    let scope = Scope::aggregate(&aggregates.first);
    project_ephemeral(&harness, &mut bus, PROBE, scope, credit(1), &probe);
    let live = [(&a, 3)];
    let tally = serve_live(&harness, &mut bus, "failures", &[PROBE], &live, |t| {
        t.handled >= 2
    })
    .await;
    let reported: Vec<_> = (tally.failures.iter())
        .map(|f| (f.subscription.as_str(), &f.stream, f.sequence))
        .collect();
    assert_eq!(reported, [(PROBE, &a, Some(0)), (PROBE, &a, Some(1))]);
    let mut expected = vec![event(&a, 0), event(&a, 0)];
    expected.extend(events(&a, 1..3));
    assert_eq!(
        probe.handed(),
        expected,
        "0 again; the bug at 1 handed once"
    );
    assert_eq!(probe.done(), [event(&a, 0), event(&a, 2)]);
    assert!(harness.dead_letters().await >= 1, "the bug dead-lettered");
    assert_eq!(harness.position_rows(PROBE).await, 0, "no row stored");
}

/// One bus serves a durable subscription and an ephemeral one side by side:
/// after a restart, once an event arrives, the durable one is handed only
/// what is new, the ephemeral one everything, and only the durable one has
/// a stored row.
pub async fn a_durable_and_an_ephemeral_projector_share_a_bus<H: Harness>(
    harness: H,
    carry: Carry,
) {
    let aggregates = harness.aggregates();
    let a = stream(&aggregates.first, 1);
    let scope = Scope::aggregate(&aggregates.first);
    let (durable, ephemeral) = (Probe::new(), Probe::new());
    let mut bus = harness.bus(Wake::Poll, carry);
    project(
        &harness,
        &mut bus,
        PROBE,
        scope.clone(),
        credit(1),
        &durable,
    );
    project_ephemeral(
        &harness,
        &mut bus,
        SECOND,
        scope.clone(),
        credit(1),
        &ephemeral,
    );
    let live = [(&a, 2)];
    serve_live(&harness, &mut bus, "both", &[PROBE, SECOND], &live, |t| {
        t.handled >= 4
    })
    .await;
    assert_eq!(
        harness.position_rows(PROBE).await,
        1,
        "the durable one's row"
    );
    assert_eq!(
        harness.position_rows(SECOND).await,
        0,
        "the ephemeral one's none"
    );
    drop(bus);
    let (durable, ephemeral) = (Probe::new(), Probe::new());
    let mut bus = harness.bus(Wake::Poll, carry);
    project(
        &harness,
        &mut bus,
        PROBE,
        scope.clone(),
        credit(1),
        &durable,
    );
    project_ephemeral(&harness, &mut bus, SECOND, scope, credit(1), &ephemeral);
    let live = [(&a, 1)];
    serve_live(
        &harness,
        &mut bus,
        "restarted",
        &[PROBE, SECOND],
        &live,
        |t| t.handled >= 4,
    )
    .await;
    assert_eq!(durable.handed(), events(&a, 2..3), "only what is new");
    assert_eq!(ephemeral.handed(), events(&a, 0..3), "everything again");
}

/// A failure is reported with what became of it: a retryable one held (it
/// is handed again), a bug dead-lettered and passed.
pub async fn a_failure_is_reported_with_what_became_of_it<H: Harness>(harness: H, carry: Carry) {
    let aggregates = harness.aggregates();
    let a = stream(&aggregates.first, 1);
    let probe = Probe::new();
    probe.lock().failing.push((event(&a, 0), false));
    probe.lock().failing.push((event(&a, 1), true));
    let mut bus = harness.bus(Wake::Poll, carry);
    let scope = Scope::aggregate(&aggregates.first);
    project(&harness, &mut bus, PROBE, scope, credit(1), &probe);
    let live = [(&a, 3)];
    let tally = serve_live(&harness, &mut bus, "failures", &[PROBE], &live, |t| {
        t.handled >= 2
    })
    .await;
    let reported: Vec<(Option<u64>, Outcome)> = (tally.failures.iter())
        .map(|f| (f.sequence, f.outcome))
        .collect();
    assert_eq!(
        reported,
        [(Some(0), Outcome::Held), (Some(1), Outcome::Passed)],
        "held to be handed again; passed, its letter kept"
    );
}

/// A delivery waiting on a predecessor no source has is reported held at
/// each attempt, then dead-lettered at the retry cap, its stream held.
pub async fn a_missing_predecessor_is_reported_held_then_dead_lettered<H: Harness>(
    harness: H,
    carry: Carry,
) {
    let aggregates = harness.aggregates();
    let (a, b) = (stream(&aggregates.first, 1), stream(&aggregates.first, 2));
    append(&harness, &a, 2).await;
    let pages = harness.landed(&a).await;
    let orphan = Body::Event(Box::new(Page::decoded(pages[1].clone(), &Opaque)));
    let script = Scripted::new([(b.clone(), 1, orphan)]);
    let probe = Probe::new();
    let mut bus = harness.bus_over(script.clone(), carry);
    let scope = Scope::aggregate(&aggregates.first);
    project(&harness, &mut bus, PROBE, scope, credit(1), &probe);
    let all = script.clone();
    let dead = move |_: &Totals| {
        let settles = all.settled().into_iter().map(|(_, _, _, settle)| settle);
        settles
            .into_iter()
            .any(|settle| settle == Settle::DeadLettered)
    };
    let tally = serve(&harness, &mut bus, "a missing predecessor", dead).await;
    let reported: Vec<(Option<u64>, Outcome)> = (tally.failures.iter())
        .map(|f| (f.sequence, f.outcome))
        .collect();
    let mut expected = vec![(Some(0), Outcome::Held); harness.retry_cap() as usize];
    expected.push((Some(0), Outcome::DeadLettered));
    assert_eq!(reported, expected, "held to the cap, then dead-lettered");
}

/// A policy's failure is reported held if its position stayed (it is run
/// again), and passed if its position moved past it with a letter kept.
pub async fn a_policys_failure_is_reported_by_what_became_of_its_position<H: Harness>(
    harness: H,
    carry: Carry,
) {
    let aggregates = harness.aggregates();
    let a = stream(&aggregates.first, 1);
    let relay = Relay::to(&[]);
    relay.lock().failing = true;
    let mut bus = harness.bus(Wake::Poll, carry);
    react(&harness, &mut bus, RELAY, &aggregates.first, &relay);
    let enough = |t: &Totals| !t.failures.is_empty();
    let live = [(&a, 1)];
    let tally = serve_live(
        &harness,
        &mut bus,
        "a policy's bug",
        &[RELAY],
        &live,
        enough,
    )
    .await;
    assert!(!tally.failures.is_empty(), "its bug is reported");
    let expected = match harness.position(RELAY, &a).await {
        0 => Outcome::Held,
        _ => Outcome::Passed,
    };
    for failed in &tally.failures {
        assert_eq!(failed.outcome, expected, "{failed:?}");
    }
}

// ---------------------------------------------------------------- the macro

/// One test per check, under the caller's test attribute (its runtime),
/// each on a fresh harness from the last argument: an expression evaluated
/// once per test, inside its `async fn`. Several attributes may be given,
/// as `#[tokio::test] #[ignore = "..."]`. Tests are named after their
/// checks.
///
/// Every check runs twice: [`Carry::Exact`], and again in a `broker_like`
/// module beside it, [`Carry::Broker`]: its buses' transports carried as a
/// broker would carry them (duplicates, no global order, a slow consumer,
/// never an idle signal). An implementation cannot take the first without
/// the second.
#[macro_export]
macro_rules! bus_contract {
    ($(#[$t:meta])+, $f:expr) => {
        $crate::bus_contract!(@checks @both broker_like, [$(#[$t])+], $f;);
    };
    (purge, $(#[$t:meta])+, $f:expr) => {
        $crate::bus_contract!(@purge_checks @both broker_like_purge, [$(#[$t])+], $f;);
    };
    // The one list of the checks (the purge arm's apart), handed to the arm
    // that follows `@checks`: the tests, or `CHECKS`'s names.
    (@checks $($then:tt)*) => {
        $crate::bus_contract! {
            $($then)*
            a_crash_hands_again_exactly_what_the_stored_position_does_not_cover,
            a_re_served_policy_delivers_nothing_twice,
            several_subscriptions_on_one_bus_are_each_served_their_scope,
            a_streams_events_are_handed_one_at_a_time_in_order_by_default,
            credit_bounds_what_is_in_flight,
            a_policys_position_moves_only_with_its_outputs,
            a_held_failure_is_handed_again,
            a_projectors_bug_is_dead_lettered_and_its_stream_goes_on,
            a_policys_bug_is_dead_lettered_or_held,
            a_commit_wakes_the_bus_with_no_poll,
            out_of_order_deliveries_are_served_in_stream_order_from_the_store,
            a_policys_out_of_order_triggers_are_reacted_to_in_stream_order,
            a_held_delivery_is_settled_held_and_delivered_again,
            seventy_delivered_last_first_are_handled_in_order,
            a_missing_predecessor_holds_and_is_never_skipped,
            a_poison_event_recovered_from_the_store_is_dead_lettered_at_the_cap,
            a_long_gap_is_recovered_within_credit,
            a_held_delivery_carries_its_delay,
            an_ephemeral_projector_starts_at_zero_each_serve_and_stores_no_position,
            an_ephemeral_policy_is_refused,
            an_ephemeral_projector_recovers_out_of_order_deliveries,
            an_ephemeral_projector_holds_and_dead_letters_as_a_durable_one,
            a_durable_and_an_ephemeral_projector_share_a_bus,
            a_failure_is_reported_with_what_became_of_it,
            a_missing_predecessor_is_reported_held_then_dead_lettered,
            a_policys_failure_is_reported_by_what_became_of_its_position,
            a_serve_with_nothing_to_serve_ends_only_when_it_is_stopped,
            a_stop_settles_what_is_in_flight_and_takes_nothing_new,
            a_stop_fired_before_the_serve_delivers_nothing,
            each_delivery_is_reported_as_it_settles,
            a_stopped_serve_leaves_its_positions_for_the_next,
            a_failed_fill_is_retried_in_the_bus_and_never_reaches_the_transport,
            a_store_failure_inside_a_delivery_is_retried_in_the_bus_not_handed_back,
            a_store_lost_for_good_ends_the_serve_and_its_delivery_is_handed_again_after,
            a_store_lost_inside_a_policys_step_ends_the_serve_and_its_trigger_is_handed_again_after,
            deliveries_waiting_ahead_of_the_mark_stay_unsettled_and_are_never_nacked,
            a_handlers_failure_is_the_one_hold_the_transport_sees,
            a_held_delivery_never_comes_back_at_once,
            a_serve_catches_nothing_up_at_its_start,
            an_event_committed_with_the_serve_down_is_handed_at_the_next_start,
            a_held_fill_holds_the_arriving_delivery_and_is_handed_again,
            a_triggered_catch_up_hands_a_served_stream_to_its_head,
            a_store_lost_for_good_answers_every_triggered_catch_up_with_the_loss,
        }
    };
    (@purge_checks $($then:tt)*) => {
        $crate::bus_contract! {
            $($then)*
            a_purged_stream_hands_a_projector_its_tombstone_then_what_follows,
        }
    };
    (@names $($check:ident,)*) => {
        $crate::bus_contract!(@purge_checks @named [$($check,)*])
    };
    (@named [$($check:ident,)*] $($purged:ident,)*) => {
        &[$(stringify!($check),)* $(#[cfg(feature = "purge")] stringify!($purged),)*]
    };
    (@both $module:ident, [$($a:tt)*], $f:expr; $($check:ident,)*) => {
        $crate::bus_contract!(@each Exact, [$($a)*], $f; $($check,)*);
        mod $module {
            use super::*;
            $crate::bus_contract!(@each Broker, [$($a)*], $f; $($check,)*);
        }
    };
    (@each $carry:ident, [$($a:tt)*], $f:expr; $check:ident, $($rest:ident,)*) => {
        $($a)*
        async fn $check() {
            $crate::contract::$check($f, $crate::contract::Carry::$carry).await;
        }
        $crate::bus_contract!(@each $carry, [$($a)*], $f; $($rest,)*);
    };
    (@each $carry:ident, [$($a:tt)*], $f:expr;) => {};
}

/// Every check's name, from [`bus_contract!`](crate::bus_contract)'s own
/// list: the purge arm's in the purge build alone.
pub const CHECKS: &[&str] = crate::bus_contract!(@checks @names);

// ---------------------------------------------------------------- scripted

/// A pull transport the suite scripts (served through
/// [`Pumped`](crate::Pumped), as any pull transport is): it delivers what it is given, in the
/// order given, whatever the credit, and records every settlement with
/// the attempt it was (it counts them, but does not tell the bus, as a
/// transport with no count of its own); a delivery settled held is
/// delivered again last.
/// For the bus's own ordering, which no transport's order may decide.
#[derive(Clone)]
pub struct Scripted(Arc<ScriptShared>);

struct ScriptShared {
    state: Mutex<ScriptState>,
    signal: CommitSignal,
}

#[derive(Default)]
struct ScriptState {
    queue: VecDeque<(Cover, u64, Body, u32)>,
    next: u64,
    out: BTreeMap<u64, (Cover, u64, Body, u32)>,
    settled: Vec<(Cover, u64, u32, Settle)>,
    ack_wait: Option<std::time::Duration>,
}

impl Scripted {
    /// Delivering `deliveries` (stream, sequence, body), in order.
    pub fn new(deliveries: impl IntoIterator<Item = (Cover, u64, Body)>) -> Scripted {
        let queue = deliveries.into_iter();
        let queue = queue.map(|(stream, sequence, body)| (stream, sequence, body, 0));
        Scripted(Arc::new(ScriptShared {
            state: Mutex::new(ScriptState {
                queue: queue.collect(),
                ..ScriptState::default()
            }),
            signal: CommitSignal::new(),
        }))
    }

    fn lock(&self) -> MutexGuard<'_, ScriptState> {
        self.0.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Declaring `ack_wait` as how long a delivery may stay unsettled
    /// before its broker redelivers it ([`PullTransport::ack_wait`]); it
    /// declares none otherwise.
    pub fn declaring_ack_wait(self, ack_wait: std::time::Duration) -> Scripted {
        self.lock().ack_wait = Some(ack_wait);
        self
    }

    /// Delivering `stream`'s `sequence` by reference after what it was
    /// given: what a broker carries of a commit made while it is attached.
    pub fn push(&self, stream: Cover, sequence: u64) {
        self.lock()
            .queue
            .push_back((stream, sequence, Body::Reference, 0));
        self.0.signal.notify();
    }

    /// Every settlement, in order: the stream, sequence, attempt, and how.
    pub fn settled(&self) -> Vec<(Cover, u64, u32, Settle)> {
        self.lock().settled.clone()
    }
}

/// [`Scripted`]'s one feed.
pub struct ScriptedFeed<'t>(&'t Scripted);

impl PullTransport for Scripted {
    type Token = u64;
    type Error = StoreError;
    type Feed<'t> = ScriptedFeed<'t>;

    fn ack_wait(&self) -> Option<std::time::Duration> {
        self.lock().ack_wait
    }

    async fn open<'t>(&'t self, _: Opening<'_>) -> Result<ScriptedFeed<'t>, StoreError> {
        Ok(ScriptedFeed(self))
    }
}

impl Feed for ScriptedFeed<'_> {
    type Token = u64;
    type Error = StoreError;

    async fn next(&self) -> Result<(u64, Box<Carried>), StoreError> {
        loop {
            let changed = self.0 .0.signal.wait();
            {
                let mut state = self.0.lock();
                if let Some((stream, sequence, body, attempt)) = state.queue.pop_front() {
                    let token = state.next;
                    state.next += 1;
                    let out = (stream.clone(), sequence, body.clone(), attempt);
                    state.out.insert(token, out);
                    let carried = Carried {
                        key: OrderingKey::of(&stream),
                        stream,
                        sequence,
                        attempt: None,
                        body,
                    };
                    return Ok((token, Box::new(carried)));
                }
            }
            changed.await;
        }
    }

    async fn settle(&self, token: u64, settle: Settle) -> Result<(), StoreError> {
        {
            let mut state = self.0.lock();
            if let Some((stream, sequence, body, attempt)) = state.out.remove(&token) {
                state
                    .settled
                    .push((stream.clone(), sequence, attempt, settle));
                if let Settle::Held { .. } = settle {
                    state.queue.push_back((stream, sequence, body, attempt + 1));
                }
            }
        }
        self.0 .0.signal.notify();
        Ok(())
    }

    async fn close(self) -> Result<(), StoreError> {
        Ok(())
    }
}

// ---------------------------------------------------------------- scripts

/// The scripted sink: what it was handed and handled, how many at once,
/// and what it does with each.
#[derive(Default)]
struct Probe {
    state: Mutex<ProbeState>,
}

#[derive(Default)]
struct ProbeState {
    handed: Vec<Delivery>,
    done: Vec<Delivery>,
    /// In its handler now, by stream.
    running: BTreeMap<String, usize>,
    now: usize,
    /// The most in its handler at once.
    most: usize,
    /// The most of one stream in its handler at once.
    most_of_one: usize,
    /// Never answered.
    stuck: Vec<Delivery>,
    /// Failed, once each: a bug if marked, else retryably.
    failing: Vec<(Delivery, bool)>,
    /// The first this many deliveries stay in the handler until that many
    /// are in it at once: overlap is awaited, never hoped for after a
    /// fixed number of yields. A bus that never overlaps them leaves the
    /// check to its deadline.
    meet: usize,
    /// `meet` were in the handler at once.
    met: bool,
    /// The gate is open.
    released: bool,
    /// These stay in the handler until [`Probe::release`], whenever handed.
    gated_on: Vec<Delivery>,
    /// How many were handed before the meeting's first.
    meet_after: usize,
}

impl Probe {
    fn new() -> Arc<Probe> {
        Arc::default()
    }

    /// From now on, the `n` deliveries after the first `after` wait for
    /// each other.
    fn meet_after(&self, after: usize, n: usize) {
        let mut state = self.lock();
        state.meet_after = after;
        state.meet = n;
        state.met = false;
    }

    /// Let the gated deliveries answer.
    fn release(&self) {
        self.lock().released = true;
    }

    fn lock(&self) -> MutexGuard<'_, ProbeState> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Whether `meet` deliveries have been in the handler together, once and
    /// for all: those that met first may leave before the rest look.
    fn met(&self) -> bool {
        let mut state = self.lock();
        state.met |= state.now >= state.meet;
        state.met
    }

    fn handed(&self) -> Vec<Delivery> {
        self.lock().handed.clone()
    }

    fn done(&self) -> Vec<Delivery> {
        self.lock().done.clone()
    }

    /// Take `delivery` into the handler: whether it sticks, and whether it
    /// fails (a bug, or retryably), and whether it waits to meet the others.
    fn enter(&self, delivery: &Delivery, key: &str) -> (bool, Option<bool>, bool, bool) {
        let mut state = self.lock();
        let at = state.handed.len();
        let meets = at >= state.meet_after && at < state.meet_after + state.meet;
        let gated = state.gated_on.contains(delivery);
        state.handed.push(delivery.clone());
        state.now += 1;
        let of_one = state.running.entry(key.to_string()).or_default();
        *of_one += 1;
        let of_one = *of_one;
        state.most = state.most.max(state.now);
        state.most_of_one = state.most_of_one.max(of_one);
        let stuck = state.stuck.contains(delivery);
        let failing = state.failing.iter().position(|(f, _)| f == delivery);
        let fails = failing.map(|at| state.failing.remove(at).1);
        (stuck, fails, meets, gated)
    }
}

impl Sink for Probe {
    fn handle(&self, delivery: Delivery) -> BoxFuture<'_, Result<(), Failing>> {
        Box::pin(async move {
            let key = format!("{:?}", stream_of(&delivery));
            let (stuck, fails, meets, gated) = self.enter(&delivery, &key);
            if stuck {
                std::future::pending::<()>().await;
            }
            if gated {
                until(|| async { self.lock().released }).await;
            }
            if meets {
                until(|| async { self.met() }).await;
            }
            yields(YIELDS).await;
            let answer = {
                let mut state = self.lock();
                state.now -= 1;
                if let Some(of_one) = state.running.get_mut(&key) {
                    *of_one -= 1;
                }
                match fails {
                    Some(true) => Err(Failing::Bug(Cause::new(SCRIPTED))),
                    Some(false) => Err(Failing::Retryable(Cause::new(SCRIPTED))),
                    None => {
                        state.done.push(delivery);
                        Ok(())
                    }
                }
            };
            answer
        })
    }
}

/// The scripted policy: every trigger it was called for, and its answer to
/// each: an output to each of its targets, or its bug.
#[derive(Default)]
struct Relay {
    state: Mutex<RelayState>,
}

#[derive(Default)]
struct RelayState {
    triggers: Vec<EventRef>,
    roots: Vec<Uuid>,
    failing: bool,
}

impl Relay {
    /// Answering one output to each of `targets`, in order.
    fn to(targets: &[Cover]) -> Arc<Relay> {
        let relay = Arc::<Relay>::default();
        relay.lock().roots = (targets.iter())
            .filter_map(|target| target.root.clone())
            .collect();
        relay
    }

    fn lock(&self) -> MutexGuard<'_, RelayState> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn triggers(&self) -> Vec<EventRef> {
        self.lock().triggers.clone()
    }
}

impl React for Relay {
    fn react(&self, trigger: &EventRef) -> BoxFuture<'_, Result<Vec<Uuid>, Cause>> {
        let mut state = self.lock();
        state.triggers.push(trigger.clone());
        let answer = match state.failing {
            true => Err(Cause::new(SCRIPTED)),
            false => Ok(state.roots.clone()),
        };
        Box::pin(std::future::ready(answer))
    }
}

// ---------------------------------------------------------------- driving

/// What a serve reported, summed: how many items were handled, what
/// failed, and what kept a subscription from starting.
#[derive(Debug, Default)]
struct Totals {
    handled: u64,
    failures: Vec<Failed>,
    unstarted: Vec<Unstarted>,
}

impl Totals {
    fn absorb(&mut self, report: &Report<'_>) {
        match report {
            Report::Handled { .. } => self.handled += 1,
            Report::Failed(failed) => self.failures.push((*failed).clone()),
            Report::Unstarted(unstarted) => self.unstarted.push((*unstarted).clone()),
            Report::Anomaly(_) => {}
        }
    }

    fn is_empty(&self) -> bool {
        self.handled == 0 && self.failures.is_empty() && self.unstarted.is_empty()
    }
}

/// A test's tally of what a serve reported ([`Tally::reporting`] is the
/// serve's report callback), which a serve and something beside it both
/// see: a serve returns nothing of what it served; its reports say it.
#[derive(Clone, Debug, Default)]
pub struct Tally(Arc<Mutex<Totals>>);

impl Tally {
    /// Nothing reported yet.
    pub fn new() -> Tally {
        Tally::default()
    }

    /// A report callback that adds to this tally.
    pub fn reporting(&self) -> impl FnMut(&Report<'_>) + MaybeSend + 'static {
        let tally = self.clone();
        move |report: &Report<'_>| tally.lock().absorb(report)
    }

    /// `report` added to this tally, for a callback of the caller's own
    /// (a host's report callback).
    pub fn absorb(&self, report: &Report<'_>) {
        self.lock().absorb(report);
    }

    /// A report callback that adds to this tally, then hands the report
    /// on to `then` (a drain's watch, a test's own record).
    pub fn and<F>(&self, mut then: F) -> impl FnMut(&Report<'_>) + MaybeSend
    where
        F: FnMut(&Report<'_>) + MaybeSend,
    {
        let tally = self.clone();
        move |report: &Report<'_>| {
            tally.lock().absorb(report);
            then(report);
        }
    }

    /// How many items were reported handled.
    pub fn handled(&self) -> u64 {
        self.lock().handled
    }

    /// What was reported failed, in order.
    pub fn failures(&self) -> Vec<Failed> {
        self.lock().failures.clone()
    }

    /// What was reported keeping a subscription from starting, in order.
    pub fn unstarted(&self) -> Vec<Unstarted> {
        self.lock().unstarted.clone()
    }

    /// Whether nothing was handled, nothing failed and nothing was kept
    /// from starting.
    pub fn is_empty(&self) -> bool {
        self.lock().is_empty()
    }

    fn lock(&self) -> MutexGuard<'_, Totals> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn take(&self) -> Totals {
        std::mem::take(&mut *self.lock())
    }
}

/// Subscribe `subscription`, which the bus must take.
fn subscribe<B: Bus>(bus: &mut B, subscription: Subscription<B::Projector, B::Policy>) {
    if let Err(refused) = bus.subscribe(subscription) {
        panic!("the subscription is refused: {}", Cause::of(&refused));
    }
}

/// Subscribe `probe` as projector `name` over `scope` at `credit`.
fn project<H: Harness, B: Bus<Projector = H::Projector, Policy = H::Policy>>(
    harness: &H,
    bus: &mut B,
    name: &str,
    scope: Scope,
    credit: Credit,
    probe: &Arc<Probe>,
) {
    let projector = harness.projector(name, probe.clone());
    subscribe(bus, Subscription::projector(scope, credit, projector));
}

/// Subscribe `probe` as projector `name` over `scope` at `credit`, its
/// positions in memory.
fn project_ephemeral<H: Harness, B: Bus<Projector = H::Projector, Policy = H::Policy>>(
    harness: &H,
    bus: &mut B,
    name: &str,
    scope: Scope,
    credit: Credit,
    probe: &Arc<Probe>,
) {
    let projector = harness.projector(name, probe.clone());
    let subscription = Subscription::projector(scope, credit, projector).ephemeral();
    subscribe(bus, subscription);
}

/// Subscribe `relay` as policy `name` over `source`, one instance.
fn react<H: Harness, B: Bus<Projector = H::Projector, Policy = H::Policy>>(
    harness: &H,
    bus: &mut B,
    name: &str,
    source: &str,
    relay: &Arc<Relay>,
) {
    let policy = harness.policy(name, source, relay.clone());
    subscribe(bus, Subscription::policy(NonZeroUsize::MIN, policy));
}

/// Serve `bus` until `done` says what it reported since this call began is
/// enough, then stop it and let it drain: what it reported. `done` is asked
/// after each poll of the serve, so what it reads (the tally, a probe, a
/// transport's own record) is as the poll left it: a check ends on what was
/// handled, never on a quiet moment.
async fn serve<H: Harness, B: Bus>(
    harness: &H,
    bus: &mut B,
    what: &str,
    done: impl FnMut(&Totals) -> bool + MaybeSend,
) -> Totals {
    let tally = Tally::default();
    serve_beside(harness, bus, what, &tally, done, async {}).await;
    tally.take()
}

/// Resolves once each of `names` is served on `standing`: its transport
/// attached, so what is committed from then on is delivered.
async fn served(standing: &Standing, names: &[&str]) {
    for name in names {
        standing.wait(name).await;
    }
}

/// Serve `bus` as [`serve`] does, each of `live`'s streams committed its
/// count of events once every one of `names` is served: what a check hands
/// its subscriptions, as a first serve's start catches nothing up
/// (decision 14.166).
async fn serve_live<H: Harness>(
    harness: &H,
    bus: &mut H::Bus<'_>,
    what: &str,
    names: &[&str],
    live: &[(&Cover, u64)],
    done: impl FnMut(&Totals) -> bool + MaybeSend,
) -> Totals {
    let standing = harness.standing(bus);
    let commits = async {
        served(&standing, names).await;
        for (stream, count) in live {
            append(harness, stream, *count).await;
        }
    };
    let tally = Tally::default();
    serve_beside(harness, bus, what, &tally, done, commits).await;
    tally.take()
}

/// Serve `bus` as [`serve`] does, into `tally`, with `beside` run alongside
/// it until it ends; the serve is stopped only once `beside` has ended (a
/// commit cut short would leave the stream shorter than the check counts).
async fn serve_beside<H: Harness, B: Bus>(
    harness: &H,
    bus: &mut B,
    what: &str,
    tally: &Tally,
    mut done: impl FnMut(&Totals) -> bool + MaybeSend,
    beside: impl Future<Output = ()>,
) {
    let (handle, stop) = stop();
    let mut serving = pin!(bus.serve(stop, tally.reporting()));
    let mut beside = pin!(beside);
    let mut beside_done = false;
    let mut stopped = false;
    let mut deadline = harness.deadline();
    let served = poll_fn(|cx| {
        if let Poll::Ready(served) = serving.as_mut().poll(cx) {
            return Poll::Ready(Some(served));
        }
        if !beside_done && beside.as_mut().poll(cx).is_ready() {
            beside_done = true;
        }
        if !stopped && beside_done && done(&tally.lock()) {
            stopped = true;
            handle.fire();
        }
        deadline.as_mut().poll(cx).map(|()| None)
    })
    .await;
    match served {
        Some(Ok(())) => {}
        Some(Err(error)) => panic!("{what}: the bus stopped: {}", Cause::of(&error)),
        None => panic!("{what}: timed out"),
    }
}

/// Serve `bus`, never stopped, until it ends on its own: the error it ends
/// with. Ending with no error, or not by the deadline, fails.
async fn ended<H: Harness, B: Bus>(harness: &H, bus: &mut B, what: &str) -> B::Error {
    let (_handle, stop) = stop();
    let mut serving = pin!(bus.serve(stop, |_: &Report<'_>| {}));
    let mut deadline = harness.deadline();
    let ended = poll_fn(|cx| {
        if let Poll::Ready(served) = serving.as_mut().poll(cx) {
            return Poll::Ready(Some(served));
        }
        deadline.as_mut().poll(cx).map(|()| None)
    })
    .await;
    match ended {
        Some(Err(error)) => error,
        Some(Ok(_)) => panic!("{what}: the serve ended with no error"),
        None => panic!("{what}: the serve never ended"),
    }
}

/// What `polled` resolved to, if it has.
fn ready<T>(polled: Poll<T>) -> Option<T> {
    match polled {
        Poll::Ready(value) => Some(value),
        Poll::Pending => None,
    }
}

/// Serve `bus` until `crash` resolves, then drop it mid-serve.
async fn crash_when<H: Harness>(
    harness: &H,
    bus: &mut H::Bus<'_>,
    what: &str,
    crash: impl Future<Output = ()>,
) {
    let (_handle, stop) = stop();
    let mut serving = pin!(bus.serve(stop, |_: &Report<'_>| {}));
    let mut crash = pin!(crash);
    let mut deadline = harness.deadline();
    let crashed = poll_fn(|cx| {
        if serving.as_mut().poll(cx).is_ready() {
            return Poll::Ready(Some(false));
        }
        if crash.as_mut().poll(cx).is_ready() {
            return Poll::Ready(Some(true));
        }
        deadline.as_mut().poll(cx).map(|()| None)
    })
    .await;
    match crashed {
        Some(true) => {}
        Some(false) => panic!("{what}: the bus stopped before the crash"),
        None => panic!("{what}: timed out"),
    }
}

/// Resolves once `holds` does, asking again after each yield.
async fn until<F: Future<Output = bool>>(mut holds: impl FnMut() -> F) {
    while !holds().await {
        yields(1).await;
    }
}

// ---------------------------------------------------------------- values

async fn append<H: Harness>(harness: &H, stream: &Cover, count: u64) {
    for _ in 0..count {
        harness.append(stream).await;
    }
}

fn event(stream: &Cover, sequence: u64) -> Delivery {
    Delivery::Event {
        stream: stream.clone(),
        sequence,
    }
}

fn events(stream: &Cover, sequences: std::ops::Range<u64>) -> Vec<Delivery> {
    sequences.map(|sequence| event(stream, sequence)).collect()
}

fn stream_of(delivery: &Delivery) -> &Cover {
    match delivery {
        Delivery::Event { stream, .. } => stream,
    }
}

fn trigger(stream: &Cover, sequence: u64) -> EventRef {
    EventRef {
        stream: Some(stream.clone()),
        sequence: Some(Sequence::at(sequence)),
    }
}

/// The command id of output `index` of the relay's answer to `sequence`
/// of `stream`.
fn derived(stream: &Cover, sequence: u64, index: usize) -> Uuid {
    let index = u32::try_from(index).unwrap_or(u32::MAX);
    match reaction_id(&trigger(stream, sequence), RELAY, index) {
        Ok(id) => id,
        Err(error) => panic!("a trigger with a root derives an id: {error:?}"),
    }
}

/// Each page's causation's id: its command's, or its fact's; an event
/// cause names none (decision 14.136).
fn causes(pages: &[EventPage]) -> Vec<Uuid> {
    let cause = |page: &EventPage| match page.meta.as_ref()?.causation.as_ref()? {
        Causation::Command(command) => command.command_id.clone(),
        Causation::Fact(fact) => fact.fact_id.clone(),
        Causation::Event(_) => None,
    };
    pages
        .iter()
        .map(|page| cause(page).unwrap_or_default())
        .collect()
}

/// `deliveries` by stream, then sequence.
fn sorted(mut deliveries: Vec<Delivery>) -> Vec<Delivery> {
    deliveries.sort_by_key(|delivery| {
        let stream = stream_of(delivery);
        let root = stream.root.as_ref().map(|root| root.value.to_vec());
        let Delivery::Event { sequence, .. } = delivery;
        let sequence = *sequence;
        (stream.aggregate.clone(), root, sequence)
    });
    deliveries
}

#[cfg(test)]
#[path = "contract.test.rs"]
mod tests;

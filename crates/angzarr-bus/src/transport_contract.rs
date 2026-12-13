//! The transport's conformance checks: what any transport (a broker
//! adapter, the store's own) must do under the bus, whatever the bus.
//!
//! A transport is driven as the bus drives it: [`Transport::run`] into a
//! [`Sink`] the checks script, each delivery answered by its call's
//! [`Settle`], and stopped as a serve is, by firing a [`Stop`](crate::Stop). A pull-shaped
//! transport is pumped ([`Pumped`](crate::Pumped)) by its harness, so the
//! one suite holds both shapes. Nothing here waits for a transport to say it
//! is caught up (none can): each check ends on what was delivered, or on its
//! deadline.
//!
//! | Check | Holds |
//! |---|---|
//! | [`a_delivery_carries_its_stream_sequence_key_and_body`] | what a broker needs to settle it, and the body or a reference the store resolves |
//! | [`an_unsettled_delivery_is_delivered_again_after_reopening`] | no dequeue without a settlement |
//! | [`a_transport_starts_each_stream_at_the_mark_it_is_opened_with`] | the opening's marks are where it starts, wherever the tracker keeps them |
//! | [`two_editions_of_a_root_start_each_at_its_own_mark`] | marks are per edition stream |
//! | [`an_edition_forked_after_the_transport_opened_is_delivered`] | the scope's streams as they come, an edition forked while it runs included |
//! | [`a_handled_and_recorded_delivery_is_not_delivered_again`] | handled dequeues |
//! | [`a_held_delivery_is_delivered_again_one_attempt_more`] | a nack redelivered, its attempt counted where the transport counts |
//! | [`a_held_delivery_waits_out_its_delay`] | held with a delay honoured |
//! | [`credit_bounds_what_is_unsettled`] | instances, and one of a stream |
//! | [`a_purged_stream_delivers_its_tombstone_then_what_follows`] | purged streams |
//! | [`a_transport_with_nothing_to_deliver_ends_only_when_it_is_stopped`] | no idle: a run ends when it is stopped |
//! | [`a_stop_drains_what_is_in_flight_and_delivers_nothing_new`] | the drain: settle what is in flight, take nothing new |
//! | [`a_stop_fired_before_the_run_delivers_nothing`] | a stop already fired |
//! | [`a_delivery_taken_as_the_stop_fires_is_not_lost`] | `Feed::next` is cancel-safe: a delivery a cancelled ask had taken is delivered again, never lost and never settled |
//! | [`a_transport_is_attached_once_before_its_first_delivery`] | the attached signal a catch-up waits for |
//! | [`a_stream_opened_now_delivers_only_what_follows_the_attach`] | [`Start::Now`]: nothing from before the attach, everything after it |
//!
//! **Broker-like.** [`transport_contract!`](crate::transport_contract) runs
//! every check twice: exact, and with the harness [`Brokered`]: the transport
//! redelivers what was settled (a lost ack), and each stream's deliveries
//! lag by their own amount, and the consumer is slow to take and to settle.
//! A delivery of what was settled handled and recorded is then a duplicate
//! the bus answers, not a failure; exact, it is one.
//!
//! **Marks.** The bus reads a subscription's marks from its tracker,
//! wherever the tracker keeps them (the store's position records, or the
//! subscriber's own database), and opens the transport at them
//! ([`Opening::marks`]). A transport keeps no positions of its own to start
//! from, so the checks record a mark by opening the next run at it.
//!
//! [`transport_contract!`](crate::transport_contract) stamps one test per
//! check.

use std::collections::{BTreeMap, BTreeSet};
use std::future::{poll_fn, Future};
use std::num::NonZeroUsize;
use std::pin::{pin, Pin};
use std::sync::{Mutex, MutexGuard, PoisonError};
use std::task::{Context, Poll};
use std::time::Duration;

#[cfg(feature = "purge")]
use angzarr_ports::tombstone;
use angzarr_ports::CommitSignal;
use angzarr_proto::v1::{Cover, EventPage, Uuid};

use super::Carry;
use crate::stop::{stop, StopHandle};
use crate::transport::{Body, Delivery, Opening, OrderingKey, Settle, Sink, Start, Transport};
use crate::{Credit, Scope};

/// A transport implementation, as the checks drive it.
pub trait TransportHarness {
    /// The transport: a push one, or a pull one pumped.
    type Transport<'h>: Transport
    where
        Self: 'h;

    /// How the transport carries deliveries: what the checks pass to
    /// [`TransportHarness::transport`]. Exact unless the suite runs
    /// broker-like ([`Brokered`]).
    fn carry(&self) -> Carry {
        Carry::Exact
    }
    /// An aggregate whose streams the checks append to.
    fn aggregate(&self) -> String;
    /// A new transport over the harness's durable state: built again after
    /// another is dropped, it is that transport reopened. Held deliveries
    /// are delivered again within the deadline. The harness wraps what it
    /// delivers through in [`Brokerish::new`](super::Brokerish::new)`(transport, carry)`.
    fn transport(&self, carry: Carry) -> Self::Transport<'_>;
    /// Commit one event at `stream`'s head. An edition's stream with no
    /// event of its own is forked first, at main's head.
    fn append(&self, stream: &Cover) -> impl Future<Output = ()>;
    /// Purge `stream`.
    #[cfg(feature = "purge")]
    fn purge(&self, stream: &Cover) -> impl Future<Output = ()>;
    /// The event at `sequence` of `stream`, as the store holds it.
    fn stored(&self, stream: &Cover, sequence: u64) -> impl Future<Output = Option<EventPage>>;
    /// Resolves when a check has waited longer than a check should.
    fn deadline(&self) -> Pin<Box<dyn Future<Output = ()> + '_>>;
}

/// A harness run broker-like: the same harness, its transport carried as a
/// broker would carry it ([`Carry::Broker`]).
pub struct Brokered<H>(H);

impl<H> Brokered<H> {
    /// `harness`, run broker-like.
    pub fn new(harness: H) -> Brokered<H> {
        Brokered(harness)
    }
}

impl<H: TransportHarness> TransportHarness for Brokered<H> {
    type Transport<'h>
        = H::Transport<'h>
    where
        Self: 'h;

    fn carry(&self) -> Carry {
        Carry::Broker
    }

    fn aggregate(&self) -> String {
        self.0.aggregate()
    }

    fn transport(&self, carry: Carry) -> Self::Transport<'_> {
        self.0.transport(carry)
    }

    fn append(&self, stream: &Cover) -> impl Future<Output = ()> {
        self.0.append(stream)
    }

    #[cfg(feature = "purge")]
    fn purge(&self, stream: &Cover) -> impl Future<Output = ()> {
        self.0.purge(stream)
    }

    fn stored(&self, stream: &Cover, sequence: u64) -> impl Future<Output = Option<EventPage>> {
        self.0.stored(stream, sequence)
    }

    fn deadline(&self) -> Pin<Box<dyn Future<Output = ()> + '_>> {
        self.0.deadline()
    }
}

/// The subscription the checks open.
const NAME: &str = "feed";

/// How often a check yields to let a transport run to the point of waiting,
/// or to show it takes nothing it should not.
const WAITS: usize = 64;

/// Each delivery names its stream and sequence, its key is its stream's,
/// and its body is the stored event or a reference the store resolves.
pub async fn a_delivery_carries_its_stream_sequence_key_and_body<H: TransportHarness>(harness: H) {
    let a = stream(&harness.aggregate(), 1);
    append(&harness, &a, 2).await;
    let transport = harness.transport(harness.carry());
    let scope = Scope::aggregate(&harness.aggregate());
    let sink = Taking::handling();
    let wait = received(&harness, &sink, 2, "two deliveries");
    running(
        &harness,
        &transport,
        (&scope, credit(4), &[]),
        &sink,
        |_| wait,
    )
    .await;
    for (delivery, sequence) in (sink.received().into_iter().take(2)).zip(0..) {
        assert_eq!((&delivery.stream, delivery.sequence), (&a, sequence));
        assert_eq!(delivery.key, OrderingKey::of(&a));
        assert!(
            delivery.attempt.is_none_or(|attempt| attempt == 0),
            "a first delivery"
        );
        let stored = harness.stored(&a, sequence).await;
        match delivery.body {
            Body::Event(page) => assert_eq!(Some(*page), stored),
            Body::Reference => assert!(stored.is_some(), "a reference resolves"),
        }
    }
}

/// A delivery never settled, its transport dropped (a crash) and reopened,
/// is delivered again.
pub async fn an_unsettled_delivery_is_delivered_again_after_reopening<H: TransportHarness>(
    harness: H,
) {
    let a = stream(&harness.aggregate(), 1);
    append(&harness, &a, 1).await;
    let scope = Scope::aggregate(&harness.aggregate());
    {
        let transport = harness.transport(harness.carry());
        let sink = Taking::manual();
        let wait = received(&harness, &sink, 1, "the first delivery");
        crashing(&harness, &transport, (&scope, credit(1), &[]), &sink, wait).await;
        assert_eq!(sink.received()[0].sequence, 0);
    }
    let transport = harness.transport(harness.carry());
    let sink = Taking::handling();
    let wait = received(&harness, &sink, 1, "the delivery again");
    running(
        &harness,
        &transport,
        (&scope, credit(1), &[]),
        &sink,
        |_| wait,
    )
    .await;
    let again = sink.received().remove(0);
    assert_eq!((again.stream, again.sequence), (a, 0));
}

/// A delivery settled handled, its position recorded, is not delivered
/// again when its transport is reopened at that mark: what is delivered is
/// what is new. Broker-like, a duplicate of it may come, and the bus
/// answers it.
pub async fn a_handled_and_recorded_delivery_is_not_delivered_again<H: TransportHarness>(
    harness: H,
) {
    let a = stream(&harness.aggregate(), 1);
    append(&harness, &a, 1).await;
    let scope = Scope::aggregate(&harness.aggregate());
    let handled = {
        let transport = harness.transport(harness.carry());
        let sink = Taking::manual();
        let steps = |_: StopHandle| async {
            received(&harness, &sink, 1, "the delivery").await;
            sink.answer(0, Settle::Handled);
        };
        running(&harness, &transport, (&scope, credit(1), &[]), &sink, steps).await;
        sink.received().remove(0)
    };
    append(&harness, &a, 1).await;
    let transport = harness.transport(harness.carry());
    let sink = Taking::handling().knowing(&handled);
    let wait = received(&harness, &sink, 1, "what is new");
    let marks = [(a.clone(), 1)];
    running(
        &harness,
        &transport,
        (&scope, credit(1), &marks),
        &sink,
        |_| wait,
    )
    .await;
    let delivered_again = sink.duplicates() > 0 && harness.carry() == Carry::Exact;
    assert!(
        !delivered_again,
        "nothing is owed once handled and recorded"
    );
    assert_eq!(
        sink.received()[0].sequence,
        1,
        "nothing is owed but what is new"
    );
}

/// Why: a subscriber that keeps its own durable marks (a projector's
/// database, its view and marks in one transaction) is opened at them, and
/// must not be offered again what it has handled. A stream marked starts at
/// its mark, never at 0 nor at any position the transport might find
/// elsewhere; a stream not marked starts at its beginning. Broker-like, a
/// duplicate of what was settled may come, and the bus answers it.
pub async fn a_transport_starts_each_stream_at_the_mark_it_is_opened_with<H: TransportHarness>(
    harness: H,
) {
    let (a, b) = (
        stream(&harness.aggregate(), 1),
        stream(&harness.aggregate(), 2),
    );
    append(&harness, &a, 3).await;
    append(&harness, &b, 1).await;
    let transport = harness.transport(harness.carry());
    let scope = Scope::aggregate(&harness.aggregate());
    let sink = Taking::handling();
    let marks = [(a.clone(), 2)];
    let steps = |_: StopHandle| async {
        received(&harness, &sink, 2, "one delivery of each stream").await;
        yields(WAITS).await;
    };
    running(
        &harness,
        &transport,
        (&scope, credit(2), &marks),
        &sink,
        steps,
    )
    .await;
    assert_eq!(
        starts(&sink),
        [(a, 2), (b, 0)],
        "each stream at its mark, an unmarked one at its start, nothing below"
    );
}

/// Why: an edition is a stream of its own, its sequences apart from main's.
/// Two covers that differ only in edition start each at its own mark; a
/// transport that keys marks by aggregate and root alone starts one at the
/// other's.
pub async fn two_editions_of_a_root_start_each_at_its_own_mark<H: TransportHarness>(harness: H) {
    let main = stream(&harness.aggregate(), 1);
    let edition = Cover {
        edition: Some("what-if".to_string()),
        ..main.clone()
    };
    append(&harness, &main, 3).await;
    // Forked at main's head (3), its own event at 4.
    append(&harness, &edition, 1).await;
    let transport = harness.transport(harness.carry());
    let scope = Scope::aggregate(&harness.aggregate());
    let sink = Taking::handling();
    let marks = [(main.clone(), 2), (edition.clone(), 4)];
    let steps = |_: StopHandle| async {
        received(&harness, &sink, 2, "one delivery of each edition").await;
        yields(WAITS).await;
    };
    running(
        &harness,
        &transport,
        (&scope, credit(2), &marks),
        &sink,
        steps,
    )
    .await;
    assert_eq!(
        starts(&sink),
        [(main, 2), (edition, 4)],
        "each edition at its own mark, nothing below"
    );
}

/// Why: an edition forked while a subscription runs is a stream of the
/// subscription's scope (its aggregate's), and its events are owed. A
/// transport that fixes the streams or timelines it reads when it opens
/// never delivers them, and its subscriber sees the edition only after a
/// restart. Its stream may be delivered from its fork or from its start
/// (the bus hands an edition stream its own pages, from its fork, either
/// way); its own event is delivered.
pub async fn an_edition_forked_after_the_transport_opened_is_delivered<H: TransportHarness>(
    harness: H,
) {
    let main = stream(&harness.aggregate(), 1);
    let edition = Cover {
        edition: Some("what-if".to_string()),
        ..main.clone()
    };
    append(&harness, &main, 2).await;
    let transport = harness.transport(harness.carry());
    let scope = Scope::aggregate(&harness.aggregate());
    let sink = Taking::handling();
    let delivered = |at: u64| {
        (sink.received().iter()).any(|taken| taken.stream == edition && taken.sequence == at)
    };
    let steps = |_: StopHandle| async {
        received(&harness, &sink, 2, "main's events, the transport open").await;
        // Forked at main's head (2), its own event at 3.
        append(&harness, &edition, 1).await;
        until(&harness, &sink, "the forked edition's event", || {
            delivered(3)
        })
        .await;
    };
    running(&harness, &transport, (&scope, credit(2), &[]), &sink, steps).await;
}

/// What `sink` received, as (stream, sequence), in a stable order.
fn starts(sink: &Taking) -> Vec<(Cover, u64)> {
    let mut starts: Vec<(Cover, u64)> = (sink.received().into_iter())
        .map(|delivery| (delivery.stream, delivery.sequence))
        .collect();
    starts.sort_by_key(|(cover, sequence)| (OrderingKey::of(cover), *sequence));
    starts
}

/// A delivery settled held with no delay is delivered again, its attempt
/// one more where the transport counts attempts.
pub async fn a_held_delivery_is_delivered_again_one_attempt_more<H: TransportHarness>(harness: H) {
    let a = stream(&harness.aggregate(), 1);
    append(&harness, &a, 1).await;
    let transport = harness.transport(harness.carry());
    let scope = Scope::aggregate(&harness.aggregate());
    let held = Settle::Held {
        after: Some(Duration::ZERO),
    };
    let sink = Taking::scripted(vec![held]);
    let wait = received(&harness, &sink, 2, "the delivery again");
    running(
        &harness,
        &transport,
        (&scope, credit(1), &[]),
        &sink,
        |_| wait,
    )
    .await;
    let delivered = sink.received();
    let (first, again) = (&delivered[0], &delivered[1]);
    assert_eq!(again.sequence, 0);
    if let Some(attempt) = again.attempt {
        assert_eq!(attempt, first.attempt.unwrap_or_default() + 1);
    }
}

/// A delivery held for an hour is not delivered again now, nor anything
/// after it on its stream.
pub async fn a_held_delivery_waits_out_its_delay<H: TransportHarness>(harness: H) {
    let a = stream(&harness.aggregate(), 1);
    append(&harness, &a, 2).await;
    let transport = harness.transport(harness.carry());
    let scope = Scope::aggregate(&harness.aggregate());
    let held = Settle::Held {
        after: Some(Duration::from_secs(3600)),
    };
    let sink = Taking::scripted(vec![held]);
    let steps = |_: StopHandle| async {
        received(&harness, &sink, 1, "the delivery").await;
        yields(WAITS).await;
    };
    running(&harness, &transport, (&scope, credit(1), &[]), &sink, steps).await;
    assert_eq!(
        sink.received().len(),
        1,
        "held for its delay, its stream with it"
    );
}

/// With two instances, two deliveries are unsettled at most, and of one
/// stream one: a stream's second waits for its first.
pub async fn credit_bounds_what_is_unsettled<H: TransportHarness>(harness: H) {
    let (a, b, c) = (
        stream(&harness.aggregate(), 1),
        stream(&harness.aggregate(), 2),
        stream(&harness.aggregate(), 3),
    );
    for s in [&a, &b, &c] {
        append(&harness, s, 2).await;
    }
    let transport = harness.transport(harness.carry());
    let scope = Scope::aggregate(&harness.aggregate());
    let sink = Taking::manual();
    let steps = |_: StopHandle| async {
        received(&harness, &sink, 2, "the first two").await;
        yields(WAITS).await;
        let (first, second) = (sink.received()[0].clone(), sink.received()[1].clone());
        assert_ne!(first.stream, second.stream, "one of a stream at a time");
        assert_eq!(sink.received().len(), 2, "two instances, two unsettled");
        sink.answer(0, Settle::Handled);
        received(&harness, &sink, 3, "the third").await;
        sink.answer(1, Settle::Handled);
        sink.answer(2, Settle::Handled);
        let third = sink.received()[2].clone();
        assert_ne!(third.stream, second.stream, "one of a stream at a time");
    };
    running(&harness, &transport, (&scope, credit(2), &[]), &sink, steps).await;
}

#[cfg(feature = "purge")]
/// A stream a subscription holds a position on, purged, opened at that
/// mark, delivers its tombstone at the sequence the mark stands at, then
/// what is written after it: sequences never restart, so a reopened
/// transport (or one opened across a purge and a rewrite) loses and repeats
/// nothing.
pub async fn a_purged_stream_delivers_its_tombstone_then_what_follows<H: TransportHarness>(
    harness: H,
) {
    let a = stream(&harness.aggregate(), 1);
    append(&harness, &a, 1).await;
    harness.purge(&a).await;
    append(&harness, &a, 1).await;
    let transport = harness.transport(harness.carry());
    let scope = Scope::aggregate(&harness.aggregate());
    let sink = Taking::handling();
    let wait = received(&harness, &sink, 2, "the tombstone, then what follows it");
    let marks = [(a.clone(), 1)];
    running(
        &harness,
        &transport,
        (&scope, credit(1), &marks),
        &sink,
        |_| wait,
    )
    .await;
    let delivered = sink.received();
    let (tombstone, next) = (&delivered[0], &delivered[1]);
    assert_eq!(
        (&tombstone.stream, tombstone.sequence),
        (&a, 1),
        "the tombstone first, at the mark"
    );
    let stored = harness.stored(&a, 1).await;
    assert!(stored.as_ref().is_some_and(tombstone::is), "{stored:?}");
    assert_eq!((&next.stream, next.sequence), (&a, 2));
}

/// A transport with nothing to deliver does not end by itself: it ends when
/// it is stopped. One that returns because nothing is owed has an idle
/// moment no broker can give it.
pub async fn a_transport_with_nothing_to_deliver_ends_only_when_it_is_stopped<
    H: TransportHarness,
>(
    harness: H,
) {
    let transport = harness.transport(harness.carry());
    let scope = Scope::aggregate(&harness.aggregate());
    let sink = Taking::handling();
    let (handle, stopped) = stop();
    let mut run = pin!(transport.run(opening(&scope, credit(1), &[]), &sink, stopped));
    let mut driven = Driven::new(&harness, run.as_mut());
    let mut polls = 0;
    let waited = driven.until("waiting", || bump(&mut polls, WAITS)).await;
    assert!(waited.is_none(), "it ended before it was stopped");
    handle.fire();
    let ended = driven.until("stopped", || false).await;
    assert!(
        ended.is_some_and(|ended| ended.is_ok()),
        "it ends, cleanly, once stopped"
    );
    assert!(sink.received().is_empty(), "nothing was delivered");
}

/// A stop fired while a delivery is unsettled takes nothing new, waits for
/// that delivery to be settled, and then ends: the drain.
pub async fn a_stop_drains_what_is_in_flight_and_delivers_nothing_new<H: TransportHarness>(
    harness: H,
) {
    let a = stream(&harness.aggregate(), 1);
    append(&harness, &a, 3).await;
    let transport = harness.transport(harness.carry());
    let scope = Scope::aggregate(&harness.aggregate());
    let sink = Taking::manual();
    let (handle, stopped) = stop();
    let mut run = pin!(transport.run(opening(&scope, credit(1), &[]), &sink, stopped));
    let mut driven = Driven::new(&harness, run.as_mut());
    let first = driven
        .until("the first delivery", || sink.count() == 1)
        .await;
    assert!(first.is_none(), "it ended with a delivery to come");
    handle.fire();
    let mut polls = 0;
    let waited = driven.until("draining", || bump(&mut polls, WAITS)).await;
    assert!(waited.is_none(), "it ended with a delivery unsettled");
    sink.answer(0, Settle::Handled);
    let ended = driven.until("drained", || false).await;
    assert!(ended.is_some_and(|ended| ended.is_ok()), "it ends, cleanly");
    assert_eq!(sink.received().len(), 1, "nothing new was taken");
}

/// A stop fired while the transport is waiting for a delivery that is about
/// to arrive loses nothing: whatever the stop cancelled (a pull feed's
/// pending `next` is dropped by the pump) was not settled, and the next run,
/// opened over what was recorded, is delivered what the first did not
/// receive. A broker that counts a delivery taken on receipt would lose it.
pub async fn a_delivery_taken_as_the_stop_fires_is_not_lost<H: TransportHarness>(harness: H) {
    let a = stream(&harness.aggregate(), 1);
    let scope = Scope::aggregate(&harness.aggregate());
    let transport = harness.transport(harness.carry());
    let sink = Taking::handling();
    let steps = |_: StopHandle| async {
        yields(WAITS).await;
        harness.append(&a).await;
        // Let the transport take it, then stop it with the ask pending.
        yields(1).await;
    };
    running(&harness, &transport, (&scope, credit(1), &[]), &sink, steps).await;
    let taken = sink.received().len();
    assert!(taken <= 1, "one event was written");
    let marks: Vec<(Cover, u64)> = (taken > 0).then(|| (a.clone(), 1)).into_iter().collect();
    let transport = harness.transport(harness.carry());
    let again = Taking::handling();
    let wait = received(&harness, &again, 1 - taken, "what the stop cancelled");
    running(
        &harness,
        &transport,
        (&scope, credit(1), &marks),
        &again,
        |_| wait,
    )
    .await;
    let owed = taken == 0;
    let delivered = again
        .received()
        .first()
        .map(|d| (d.stream.clone(), d.sequence));
    assert!(!owed || delivered == Some((a, 0)), "nothing was lost");
}

/// Why: a caller that opens at [`Start::Now`] catches up from the store
/// once the transport says it is attached, so the attach comes before
/// anything is delivered, and once a run: a transport that never says it,
/// or says it late, leaves a gap between the store and the feed.
pub async fn a_transport_is_attached_once_before_its_first_delivery<H: TransportHarness>(
    harness: H,
) {
    let a = stream(&harness.aggregate(), 1);
    append(&harness, &a, 1).await;
    let transport = harness.transport(harness.carry());
    let scope = Scope::aggregate(&harness.aggregate());
    let sink = Taking::handling();
    let wait = received(&harness, &sink, 1, "the delivery");
    running(
        &harness,
        &transport,
        (&scope, credit(1), &[]),
        &sink,
        |_| wait,
    )
    .await;
    assert_eq!(sink.attaches(), 1, "attached once");
    assert!(sink.attached_first(), "attached before the first delivery");
}

/// Why: a subscription opened at [`Start::Now`] reads what came before
/// from the store, so its transport must not deliver that (a broker's
/// retention may not reach it anyway), and must deliver everything
/// committed once it said it was attached, a stream new since included,
/// from its first event. A transport that starts at the beginning repeats
/// the catch-up; one that starts at its first poll loses what fell between.
pub async fn a_stream_opened_now_delivers_only_what_follows_the_attach<H: TransportHarness>(
    harness: H,
) {
    let (a, b) = (
        stream(&harness.aggregate(), 1),
        stream(&harness.aggregate(), 2),
    );
    append(&harness, &a, 2).await;
    let transport = harness.transport(harness.carry());
    let scope = Scope::aggregate(&harness.aggregate());
    let sink = Taking::handling();
    let steps = |_: StopHandle| async {
        attached(&harness, &sink).await;
        append(&harness, &a, 1).await;
        append(&harness, &b, 1).await;
        received(&harness, &sink, 2, "what followed the attach").await;
        yields(WAITS).await;
    };
    let now = Opening {
        unmarked: Start::Now,
        ..opening(&scope, credit(2), &[])
    };
    running_opened(&harness, &transport, now, &sink, steps).await;
    assert_eq!(
        starts(&sink),
        [(a, 2), (b, 0)],
        "what followed the attach, a new stream from its start, nothing before"
    );
}

/// A stop fired before the run begins delivers nothing: it ends at once.
pub async fn a_stop_fired_before_the_run_delivers_nothing<H: TransportHarness>(harness: H) {
    let a = stream(&harness.aggregate(), 1);
    append(&harness, &a, 2).await;
    let transport = harness.transport(harness.carry());
    let scope = Scope::aggregate(&harness.aggregate());
    let sink = Taking::handling();
    let (handle, stopped) = stop();
    handle.fire();
    let mut run = pin!(transport.run(opening(&scope, credit(1), &[]), &sink, stopped));
    let mut driven = Driven::new(&harness, run.as_mut());
    let ended = driven.until("stopped", || false).await;
    assert!(ended.is_some_and(|ended| ended.is_ok()), "it ends, cleanly");
    assert!(sink.received().is_empty(), "nothing was delivered");
}

/// One test per check, under the caller's test attribute, each on a fresh
/// harness from the last argument.
///
/// Every check runs twice: exact, and again in a `broker_like_transport`
/// module beside it ([`Brokered`]: the transport redelivers what was settled, its
/// streams lag apart, its consumer is slow, and it never says idle). An
/// implementation cannot take the first without the second.
#[macro_export]
macro_rules! transport_contract {
    ($(#[$t:meta])+, $f:expr) => {
        $crate::transport_contract!(@both broker_like_transport, [$(#[$t])+], $f;
            a_delivery_carries_its_stream_sequence_key_and_body,
            an_unsettled_delivery_is_delivered_again_after_reopening,
            a_transport_starts_each_stream_at_the_mark_it_is_opened_with,
            two_editions_of_a_root_start_each_at_its_own_mark,
            an_edition_forked_after_the_transport_opened_is_delivered,
            a_handled_and_recorded_delivery_is_not_delivered_again,
            a_held_delivery_is_delivered_again_one_attempt_more,
            a_held_delivery_waits_out_its_delay,
            credit_bounds_what_is_unsettled,
            a_transport_with_nothing_to_deliver_ends_only_when_it_is_stopped,
            a_stop_drains_what_is_in_flight_and_delivers_nothing_new,
            a_stop_fired_before_the_run_delivers_nothing,
            a_delivery_taken_as_the_stop_fires_is_not_lost,
            a_transport_is_attached_once_before_its_first_delivery,
            a_stream_opened_now_delivers_only_what_follows_the_attach,
        );
    };
    (purge, $(#[$t:meta])+, $f:expr) => {
        $crate::transport_contract!(@both broker_like_transport_purge, [$(#[$t])+], $f;
            a_purged_stream_delivers_its_tombstone_then_what_follows,
        );
    };
    (@both $module:ident, [$($a:tt)*], $f:expr; $($check:ident,)*) => {
        $crate::transport_contract!(@each [$($a)*], $f; $($check,)*);
        mod $module {
            use super::*;
            $crate::transport_contract!(@each_brokered [$($a)*], $f; $($check,)*);
        }
    };
    (@each [$($a:tt)*], $f:expr; $check:ident, $($rest:ident,)*) => {
        $($a)*
        async fn $check() {
            $crate::contract::transport::$check($f).await;
        }
        $crate::transport_contract!(@each [$($a)*], $f; $($rest,)*);
    };
    (@each [$($a:tt)*], $f:expr;) => {};
    (@each_brokered [$($a:tt)*], $f:expr; $check:ident, $($rest:ident,)*) => {
        $($a)*
        async fn $check() {
            $crate::contract::transport::$check(
                $crate::contract::transport::Brokered::new($f),
            )
            .await;
        }
        $crate::transport_contract!(@each_brokered [$($a)*], $f; $($rest,)*);
    };
    (@each_brokered [$($a:tt)*], $f:expr;) => {};
}

/// Every check's name, in [`transport_contract!`](crate::transport_contract)'s
/// order.
pub const CHECKS: &[&str] = &[
    "a_delivery_carries_its_stream_sequence_key_and_body",
    "an_unsettled_delivery_is_delivered_again_after_reopening",
    "a_transport_starts_each_stream_at_the_mark_it_is_opened_with",
    "two_editions_of_a_root_start_each_at_its_own_mark",
    "an_edition_forked_after_the_transport_opened_is_delivered",
    "a_handled_and_recorded_delivery_is_not_delivered_again",
    "a_held_delivery_is_delivered_again_one_attempt_more",
    "a_held_delivery_waits_out_its_delay",
    "credit_bounds_what_is_unsettled",
    #[cfg(feature = "purge")]
    "a_purged_stream_delivers_its_tombstone_then_what_follows",
    "a_transport_with_nothing_to_deliver_ends_only_when_it_is_stopped",
    "a_stop_drains_what_is_in_flight_and_delivers_nothing_new",
    "a_stop_fired_before_the_run_delivers_nothing",
    "a_delivery_taken_as_the_stop_fires_is_not_lost",
    "a_transport_is_attached_once_before_its_first_delivery",
    "a_stream_opened_now_delivers_only_what_follows_the_attach",
];

fn stream(aggregate: &str, n: u8) -> Cover {
    Cover {
        aggregate: aggregate.to_string(),
        root: Some(Uuid::from_bytes([n; 16])),
        edition: None,
    }
}

fn credit(instances: usize) -> Credit {
    Credit::new(NonZeroUsize::new(instances).unwrap_or(NonZeroUsize::MIN))
}

/// What a run is opened with: its scope, its credit, and its marks.
type Opened<'a> = (&'a Scope, Credit, &'a [(Cover, u64)]);

/// What a run is opened with, each unmarked stream from its beginning.
fn opening<'a>(scope: &'a Scope, credit: Credit, marks: &'a [(Cover, u64)]) -> Opening<'a> {
    Opening {
        name: NAME,
        scope,
        credit,
        marks,
        unmarked: Start::Beginning,
    }
}

async fn append<H: TransportHarness>(harness: &H, stream: &Cover, count: u64) {
    for _ in 0..count {
        harness.append(stream).await;
    }
}

/// How the checks answer what a transport delivers.
enum Answering {
    /// Handled, at once.
    Handling,
    /// As scripted, by the order of the deliveries (handled past its end).
    Script(Vec<Settle>),
    /// Never, until the check answers ([`Taking::answer`]).
    Manual,
}

/// The sink the checks drive a transport into: it keeps each delivery it
/// is called with, answers it as its [`Answering`] says, and counts what
/// a broker would send twice: a delivery of what it settled handled.
struct Taking {
    answering: Answering,
    state: Mutex<Taken>,
    /// Rung at every delivery and every answer.
    bell: CommitSignal,
}

#[derive(Default)]
struct Taken {
    /// How many times the transport said it was attached.
    attaches: usize,
    /// Whether it had, when the first delivery came.
    attached_first: Option<bool>,
    /// Each delivery, in the order it came, but those of what was settled
    /// handled already.
    received: Vec<Delivery>,
    answers: BTreeMap<usize, Settle>,
    /// What was settled handled: a delivery of it is a duplicate.
    settled: BTreeSet<(OrderingKey, u64)>,
    duplicates: usize,
}

impl Taking {
    fn with(answering: Answering) -> Taking {
        Taking {
            answering,
            state: Mutex::default(),
            bell: CommitSignal::new(),
        }
    }

    fn handling() -> Taking {
        Taking::with(Answering::Handling)
    }

    fn manual() -> Taking {
        Taking::with(Answering::Manual)
    }

    fn scripted(script: Vec<Settle>) -> Taking {
        Taking::with(Answering::Script(script))
    }

    /// As if `delivery` was settled handled by an earlier run.
    fn knowing(self, delivery: &Delivery) -> Taking {
        let settled = (delivery.key.clone(), delivery.sequence);
        self.lock().settled.insert(settled);
        self
    }

    fn lock(&self) -> MutexGuard<'_, Taken> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn received(&self) -> Vec<Delivery> {
        self.lock().received.clone()
    }

    fn count(&self) -> usize {
        self.lock().received.len()
    }

    fn duplicates(&self) -> usize {
        self.lock().duplicates
    }

    fn attaches(&self) -> usize {
        self.lock().attaches
    }

    fn attached_first(&self) -> bool {
        self.lock().attached_first == Some(true)
    }

    /// Answer the `at`th delivery received, for a manual sink.
    fn answer(&self, at: usize, settle: Settle) {
        self.lock().answers.insert(at, settle);
        self.bell.notify();
    }

    /// How delivery `at` is answered, once it is.
    async fn answered(&self, at: usize) -> Settle {
        match &self.answering {
            Answering::Handling => Settle::Handled,
            Answering::Script(script) => script.get(at).copied().unwrap_or(Settle::Handled),
            Answering::Manual => loop {
                let rung = self.bell.wait();
                if let Some(settle) = self.lock().answers.get(&at).copied() {
                    return settle;
                }
                rung.await;
            },
        }
    }
}

impl Sink for Taking {
    async fn deliver(&self, delivery: Delivery) -> Settle {
        let id = (delivery.key.clone(), delivery.sequence);
        let at = {
            let mut state = self.lock();
            let attached = state.attaches > 0;
            state.attached_first.get_or_insert(attached);
            if state.settled.contains(&id) {
                state.duplicates += 1;
                return Settle::Handled;
            }
            state.received.push(delivery);
            state.received.len() - 1
        };
        self.bell.notify();
        let settle = self.answered(at).await;
        if settle == Settle::Handled {
            self.lock().settled.insert(id);
        }
        self.bell.notify();
        settle
    }

    fn attached(&self) {
        self.lock().attaches += 1;
        self.bell.notify();
    }
}

/// A run being driven by hand, bounded by the harness's deadline.
struct Driven<'a, F> {
    run: Pin<&'a mut F>,
    deadline: Pin<Box<dyn Future<Output = ()> + 'a>>,
}

impl<'a, F: Future> Driven<'a, F> {
    fn new<H: TransportHarness>(harness: &'a H, run: Pin<&'a mut F>) -> Driven<'a, F> {
        Driven {
            run,
            deadline: harness.deadline(),
        }
    }

    /// Poll the run until `holds` (`None`, the run still going) or it ends
    /// (`Some`: what it returned), by the deadline otherwise. It keeps the
    /// runtime polling while it waits.
    async fn until(&mut self, what: &str, mut holds: impl FnMut() -> bool) -> Option<F::Output> {
        self.polling(what, |_| holds()).await
    }

    /// As [`Driven::until`], `holds` given the context the run is polled
    /// with: a future of the check polled beside it.
    async fn polling(
        &mut self,
        what: &str,
        mut holds: impl FnMut(&mut Context<'_>) -> bool,
    ) -> Option<F::Output> {
        poll_fn(|cx| {
            if let Poll::Ready(ended) = self.run.as_mut().poll(cx) {
                return Poll::Ready(Some(ended));
            }
            if holds(cx) {
                return Poll::Ready(None);
            }
            cx.waker().wake_by_ref();
            match self.deadline.as_mut().poll(cx) {
                Poll::Ready(()) => panic!("{what}: timed out"),
                Poll::Pending => Poll::Pending,
            }
        })
        .await
    }
}

/// Count one, and whether `limit` is reached.
fn bump(count: &mut usize, limit: usize) -> bool {
    *count += 1;
    *count >= limit
}

/// Run `transport` into `sink` while `steps` does its work, then stop it
/// and require it to drain and end cleanly. A run that ends before it is
/// stopped, or fails, fails the check.
async fn running<H, T, F>(
    harness: &H,
    transport: &T,
    (scope, credit, marks): Opened<'_>,
    sink: &Taking,
    steps: impl FnOnce(StopHandle) -> F,
) where
    H: TransportHarness,
    T: Transport,
    F: Future<Output = ()>,
{
    let opened = opening(scope, credit, marks);
    running_opened(harness, transport, opened, sink, steps).await;
}

/// [`running`], opened as `opened` says.
async fn running_opened<H, T, F>(
    harness: &H,
    transport: &T,
    opened: Opening<'_>,
    sink: &Taking,
    steps: impl FnOnce(StopHandle) -> F,
) where
    H: TransportHarness,
    T: Transport,
    F: Future<Output = ()>,
{
    let (handle, stopped) = stop();
    let mut run = pin!(transport.run(opened, sink, stopped));
    let mut driven = Driven::new(harness, run.as_mut());
    let mut steps = pin!(steps(handle.clone()));
    let early = driven
        .polling("the check", |cx| steps.as_mut().poll(cx).is_ready())
        .await;
    assert!(early.is_none(), "the transport ended before it was stopped");
    handle.fire();
    let ended = driven.until("the drain", || false).await;
    assert!(
        ended.is_some_and(|ended| ended.is_ok()),
        "the stopped transport ends, cleanly"
    );
}

/// Run `transport` into `sink` while `steps` does its work, then drop it
/// mid-run: a crash.
async fn crashing<H, T, F>(
    harness: &H,
    transport: &T,
    (scope, credit, marks): Opened<'_>,
    sink: &Taking,
    steps: F,
) where
    H: TransportHarness,
    T: Transport,
    F: Future<Output = ()>,
{
    let (_handle, stopped) = stop();
    let mut run = pin!(transport.run(opening(scope, credit, marks), sink, stopped));
    let mut driven = Driven::new(harness, run.as_mut());
    let mut steps = pin!(steps);
    let early = driven
        .polling("the check", |cx| steps.as_mut().poll(cx).is_ready())
        .await;
    assert!(early.is_none(), "the transport ended before it crashed");
}

/// Resolves once `sink` has been delivered `count` deliveries, or panics at
/// the harness's deadline.
async fn received<H: TransportHarness>(harness: &H, sink: &Taking, count: usize, what: &str) {
    until(harness, sink, what, || sink.count() >= count).await;
}

/// Resolves once the transport said it is attached, or panics at the
/// harness's deadline.
async fn attached<H: TransportHarness>(harness: &H, sink: &Taking) {
    until(harness, sink, "attached", || sink.attaches() > 0).await;
}

/// Resolves once `holds`, checked at each ring of `sink`'s bell, or panics
/// at the harness's deadline.
async fn until<H: TransportHarness>(
    harness: &H,
    sink: &Taking,
    what: &str,
    holds: impl Fn() -> bool,
) {
    let waiting = async {
        loop {
            let rung = sink.bell.wait();
            if holds() {
                return;
            }
            rung.await;
        }
    };
    let mut waiting = pin!(waiting);
    let mut deadline = harness.deadline();
    poll_fn(|cx| {
        if waiting.as_mut().poll(cx).is_ready() {
            return Poll::Ready(());
        }
        match deadline.as_mut().poll(cx) {
            Poll::Ready(()) => panic!("{what}: timed out"),
            Poll::Pending => Poll::Pending,
        }
    })
    .await;
}

/// Pending `times` times, waking itself: lets everything else polled beside
/// it run.
async fn yields(times: usize) {
    for _ in 0..times {
        let mut yielded = false;
        poll_fn(|cx| {
            if yielded {
                return Poll::Ready(());
            }
            yielded = true;
            cx.waker().wake_by_ref();
            Poll::Pending
        })
        .await;
    }
}

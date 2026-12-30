//! One delivery of several events: which of them logic elsewhere takes on one gRPC
//! stream, and what a failure on one of them leaves of the others.

use std::collections::VecDeque;
use std::sync::{Arc, Mutex};

use angzarr_ports::BoxFuture;
use angzarr_proto::unreachable;
use angzarr_router::cpb;
use angzarr_router::error::CodedError;
use angzarr_router::Deadline;

use super::Deliveries;
use crate::event_handler::tests::{account, bug, World, PROJECTOR};
use crate::toys::prelude::*;
use crate::toys::{cover, registry, Named};
use crate::v1::{reason_args as args, AngzarrReason};

/// What a stand-in for a gRPC client was handed: which stream each event went out in,
/// and whether that stays open for another.
#[derive(Clone, Default)]
struct Line(Arc<Mutex<Sent>>);

#[derive(Default)]
struct Sent {
    /// The event's sequence, its stream's number, and whether that goes on.
    events: Vec<(u64, u32, bool)>,
    streams: u32,
    fails: VecDeque<(u64, CodedError)>,
}

impl Line {
    fn failing(at: u64, with: CodedError) -> Line {
        let line = Line::default();
        line.0.lock().unwrap().fails.push_back((at, with));
        line
    }

    /// What was sent since this was asked last.
    fn sent(&self) -> Vec<(u64, u32, bool)> {
        std::mem::take(&mut self.0.lock().unwrap().events)
    }
}

impl cpb::ProjectorService for Line {
    fn project<'a>(
        &'a self,
        event: &'a cpb::EventCall,
        _: Deadline,
    ) -> BoxFuture<'a, Result<cpb::ProjectResponse, CodedError>> {
        let mut sent = self.0.lock().unwrap();
        let (delivery, at) = (&event.delivery, event.event.plain_sequence());
        let stream = delivery.take::<u32>().unwrap_or_else(|| {
            sent.streams += 1;
            sent.streams
        });
        sent.events.push((at, stream, delivery.goes_on()));
        let failed = sent.fails.pop_front_if(|(fails, _)| *fails == at);
        let answered = match failed {
            Some((_, error)) => Err(error),
            None => {
                if delivery.goes_on() {
                    delivery.keep(stream);
                }
                Ok(cpb::ProjectResponse::default())
            }
        };
        Box::pin(std::future::ready(answered))
    }
}

impl Named for Line {
    fn name(&self) -> &str {
        PROJECTOR
    }
}

/// An application whose projector is behind `line`, `missed` events recorded that
/// nobody told it of.
async fn behind(line: &Line, missed: u128) -> World {
    let mut registry = registry();
    registry
        .handler_projector(&["account"], line.clone())
        .unwrap();
    let world = World::new(registry, |settings| {
        settings.on_retryable(crate::OnRetryable::default())
    });
    for n in 1..=missed {
        world.commit(n).await;
    }
    world
}

/// Why (PLATFORM-CALL-002, C-2571): what a handler missed and the event that came are
/// one delivery, and so one gRPC stream; the next event alone is one of its own. A call
/// for each event would cost each of them its opening.
#[tokio::test(start_paused = true)]
async fn what_was_missed_and_the_event_that_came_go_out_in_one_stream() {
    let line = Line::default();
    let world = behind(&line, 2).await;
    let handlers = world.running().await;
    world.commit(3).await;
    handlers.quiet().await;
    assert_eq!(line.sent(), [(0, 1, true), (1, 1, true), (2, 1, false)]);
    world.commit(4).await;
    handlers.quiet().await;
    assert_eq!(line.sent(), [(3, 2, false)]);
}

/// Why (C-2573): a failure on the second of three leaves the first handled, is a dead
/// letter of the second alone, and keeps the third back. The stream's next event brings
/// them again from the second on, in a stream of their own.
#[tokio::test(start_paused = true)]
async fn a_failure_leaves_those_before_it_handled_and_names_its_own_event() {
    let line = Line::failing(1, bug());
    let world = behind(&line, 2).await;
    let handlers = world.running().await;
    world.commit(3).await;
    handlers.quiet().await;
    assert_eq!(line.sent(), [(0, 1, true), (1, 1, true)]);
    assert_eq!(world.position(PROJECTOR), 1);
    let letters = world.letters();
    let named: Vec<u64> = letters
        .iter()
        .map(|one| one.event.plain_sequence())
        .collect();
    assert_eq!(named, [1]);

    world.commit(4).await;
    handlers.quiet().await;
    assert_eq!(line.sent(), [(1, 2, true), (2, 2, true), (3, 2, false)]);
    assert_eq!(world.position(PROJECTOR), 4);
    assert_eq!(world.letters(), []);
}

/// Why (C-2572): a call that breaks off after the first of three was handled goes on
/// after it: one failed try of the second, and the first is not given again.
#[tokio::test(start_paused = true)]
async fn a_call_that_breaks_off_goes_on_after_the_last_event_handled() {
    let args = [
        (args::AGGREGATE, PROJECTOR),
        (args::CAUSE, unreachable::BROKEN_OFF),
    ];
    let args = args.map(|(name, value)| (name.to_string(), value.to_string()));
    let broken = CodedError::spec(AngzarrReason::HandlerUnavailable, args);
    let line = Line::failing(1, broken);
    let world = behind(&line, 2).await;
    let handlers = world.running().await;
    world.commit(3).await;
    handlers.quiet().await;
    let sent = line.sent();
    assert_eq!(sent[..2], [(0, 1, true), (1, 1, true)]);
    assert_eq!(sent[2..], [(1, 2, true), (2, 2, false)]);
    assert_eq!(world.position(PROJECTOR), 3);
    assert_eq!(world.letters(), []);
}

/// Why: where a delivery ends is known as it begins, and later events are the next
/// one's: a stream that every event kept open would never end under a steady load.
/// Another stream's delivery is its own.
#[test]
fn a_delivery_ends_where_it_was_to_as_it_began() {
    let deliveries = Deliveries::default();
    let goes_on = |at, end| deliveries.of(&account(), (at, end)).goes_on();
    assert!(goes_on(5, 7));
    deliveries.handled(&account(), 6);
    assert!(!goes_on(6, 9), "it was to end with 6");
    deliveries.handled(&account(), 7);
    assert!(goes_on(7, 9));
    deliveries.of(&account(), (7, 9)).keep(7u8);
    let other = deliveries.of(&cover("account", 2), (7, 9));
    assert_eq!(other.take::<u8>(), None);
    deliveries.over(&account());
    assert_eq!(deliveries.of(&account(), (7, 9)).take::<u8>(), None);
}

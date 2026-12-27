//! The conformance suite: what the driver of every broker must do, as checks that
//! the driver's own tests run against the real broker, one test per check.
//!
//! - A driver is a [`Feed`] over a consumer that several copies of a handler share.
//!   Its tests implement [`Broker`]: how an event is put there, how one more copy
//!   opens the feed, and the host's time.
//! - Each check is a `pub async fn` taking a fresh, EMPTY broker and panicking, naming
//!   what failed. It runs under the caller's runtime and starts nothing on it.
//! - [`bus_contract!`](crate::bus_contract) stamps one test per check of a section.
//! - Every check is proven able to fail: `tests/it/meta.rs` runs it on a broker broken
//!   on purpose.
//!
//! | Section | Holds |
//! |---|---|
//! | `feed` | the driver alone: what it brings, to whom, and when again |
//! | `hub` | hubs over it, each a process of its own, on one position store |
//!
//! **Nothing is waited out to show that something does not happen.** That a message
//! does not come is shown by another that comes, sent or given up after it.
//!
//! `angzarr-ports`' in-memory store is what the hubs read (feature `memory`).

use std::future::{poll_fn, Future};
use std::pin::pin;
use std::sync::Arc;
use std::task::Poll;
use std::time::Duration;

use angzarr_ports::{MaybeSend, SignedDuration, Time};
use angzarr_proto::v1::{event_page, Cover, EventPage, Sequence, Uuid};
use angzarr_proto::Any;

use crate::event_hub::{Answer, Brought, Feed, Notice, StreamKey, Unreadable};

mod hub;

pub use hub::*;

/// A broker, and the driver under test over it.
pub trait Broker {
    /// The driver. One that is dropped is a copy whose process has ended.
    type Feed: Feed<Ticket: 'static> + 'static;

    /// One more copy's feed of the handler's one consumer, which has every event of
    /// the aggregate [`AGGREGATE`], put there before it was opened or after. What a
    /// copy answered before it ended has reached the broker.
    fn copy(&self) -> impl Future<Output = Self::Feed> + MaybeSend;

    /// Put `event` of `stream` on the broker, as its publisher does, and return once
    /// the broker has it.
    fn publish(&self, stream: &Cover, event: &EventPage) -> impl Future<Output = ()> + MaybeSend;

    /// The same, as a copy of the event at `sequence` of which the bytes are damaged,
    /// and what the broker keeps beside them is not.
    fn publish_damaged(
        &self,
        stream: &Cover,
        sequence: u64,
    ) -> impl Future<Output = ()> + MaybeSend;

    /// The host's time.
    fn time(&self) -> Arc<dyn Time>;
}

/// The aggregate of every stream here.
pub const AGGREGATE: &str = "ledger";

/// Longer than any check takes, by far, a broker's own wait for an answer included:
/// past it, what a check waits for never comes.
const NEVER: Duration = Duration::from_secs(90);

/// How long a message is asked to wait where a check sees that it did.
const SOON: Duration = Duration::from_secs(1);

/// Longer than a check takes.
const LATER: Answer = Answer::Again(SignedDuration::from_hours(1));

/// More events of one stream than a window kept small to bound memory holds.
const WAITING: u64 = 2_000;

/// How many events a check puts there until each copy has been given one.
const SHARED_OUT: u64 = 200;

/// The stream `root`.
fn ledger(root: u8) -> Cover {
    Cover {
        aggregate: AGGREGATE.to_string(),
        root: Some(Uuid::from_bytes([root; 16])),
        edition: None,
    }
}

/// The event at `sequence`.
fn event(sequence: u64) -> EventPage {
    EventPage {
        sequence: Some(Sequence::at(sequence)),
        body: Some(event_page::Body::Event(Any {
            type_url: "/test.ledger.Noted".to_string(),
            value: sequence.to_be_bytes().to_vec().into(),
        })),
        meta: None,
    }
}

/// `future`'s output; `what` never came, if it does not end.
async fn soon<T>(broker: &impl Broker, what: &str, future: impl Future<Output = T>) -> T {
    let time = broker.time();
    let (mut future, mut never) = (pin!(future), time.sleep(NEVER));
    poll_fn(|cx| match future.as_mut().poll(cx) {
        Poll::Ready(output) => Poll::Ready(output),
        Poll::Pending => match never.as_mut().poll(cx) {
            Poll::Ready(()) => panic!("it never came: {what}"),
            Poll::Pending => Poll::Pending,
        },
    })
    .await
}

/// What `feed` brings next, while it keeps what it holds.
async fn taken<F: Feed>(feed: &F) -> Brought<F::Ticket> {
    let (mut next, mut keep) = (pin!(feed.next()), pin!(feed.keep()));
    let brought = poll_fn(|cx| {
        if let Poll::Ready(Err(error)) = keep.as_mut().poll(cx) {
            return Poll::Ready(Err(error));
        }
        next.as_mut().poll(cx)
    });
    brought.await.expect("the feed is sound")
}

/// The event that `feed` brings next: its root, the event, and the ticket.
async fn told<F: Feed>(feed: &F) -> (u8, EventPage, F::Ticket) {
    let brought = match taken(feed).await {
        Brought::Notice(notice) => notice,
        Brought::Unreadable(unreadable) => panic!("it is whole: {:?}", unreadable.event),
    };
    let Notice {
        stream,
        head,
        mut pages,
        ticket,
    } = brought;
    let page = pages.pop().expect("a message carries its event");
    assert!(pages.is_empty(), "one event a message");
    assert_eq!(head, page.plain_sequence() + 1, "the head is one past it");
    let root = stream.cover().root.as_ref().expect("a root").value[0];
    assert_eq!(stream.cover(), &ledger(root));
    (root, page, ticket.expect("a broker expects an answer"))
}

/// What the first of two copies to be brought something was brought, and which it is;
/// where both were, the one that is asked `first`.
async fn either<F: Feed>(copies: [&F; 2], first: usize) -> (usize, (u8, EventPage, F::Ticket)) {
    let (mut one, mut other) = (pin!(told(copies[first])), pin!(told(copies[1 - first])));
    poll_fn(|cx| {
        if let Poll::Ready(told) = one.as_mut().poll(cx) {
            return Poll::Ready((first, told));
        }
        other.as_mut().poll(cx).map(|told| (1 - first, told))
    })
    .await
}

async fn answer<F: Feed>(feed: &F, ticket: F::Ticket, answer: Answer) {
    let answered = feed.answer(ticket, answer).await;
    answered.expect("the feed is sound");
}

/// Why (BUS-FEED-004): the event is handed as its message brought it, with no read of
/// the store. So the message has to say which it is, carry it as it is, and be
/// answered.
pub async fn a_message_brings_its_stream_its_event_and_a_ticket(broker: impl Broker) {
    let copy = broker.copy().await;
    for (root, sequence) in [(1, 0), (1, 1), (2, 7)] {
        broker.publish(&ledger(root), &event(sequence)).await;
        let (of, page, ticket) = soon(&broker, "an event", told(&copy)).await;
        assert_eq!((of, page), (root, event(sequence)));
        answer(&copy, ticket, Answer::Done).await;
    }
}

/// Why (BUS-FEED-003, C-1476): an event that is not handled is the broker's to bring
/// again, as often as it takes. It comes with its event each time, or the store would
/// be read for it; and not before the delay, or a handler that is away
/// would be asked all the time.
pub async fn a_message_asked_for_again_comes_with_its_event_and_no_sooner(broker: impl Broker) {
    let copy = broker.copy().await;
    broker.publish(&ledger(1), &event(4)).await;
    let time = broker.time();
    let mut asked = None;
    for _ in 0..3 {
        let (root, page, ticket) = soon(&broker, "the event, again", told(&copy)).await;
        assert_eq!((root, page), (1, event(4)));
        let now = time.steady();
        let waited = asked.replace(now).map(|before| now - before);
        assert!(waited.is_none_or(|waited| waited >= SOON), "{waited:?}");
        let after = SignedDuration::try_from(SOON).expect("a second");
        answer(&copy, ticket, Answer::Again(after)).await;
    }
}

/// Why (BUS-FEED-003, C-2369): the broker forgets what is done, and nothing else.
/// What a copy had without an answer when it ended comes to the next one, with its
/// event, and nobody has to say that the copy is gone. The event that is done does
/// not: the one after it comes first.
pub async fn only_a_message_that_is_done_is_forgotten(broker: impl Broker) {
    let copy = broker.copy().await;
    for sequence in 0..3 {
        broker.publish(&ledger(1), &event(sequence)).await;
    }
    let mut unanswered = Vec::new();
    for sequence in 0..3 {
        let (_, page, ticket) = soon(&broker, "each event", told(&copy)).await;
        assert_eq!(page, event(sequence), "in the order of its stream");
        match sequence {
            0 => answer(&copy, ticket, Answer::Done).await,
            _ => unanswered.push(ticket),
        }
    }
    drop((unanswered, copy));

    let copy = broker.copy().await;
    let mut again = Vec::new();
    for _ in 1..3 {
        let (_, page, ticket) = soon(&broker, "what had no answer", told(&copy)).await;
        again.push(page.plain_sequence());
        answer(&copy, ticket, Answer::Done).await;
    }
    again.sort_unstable();
    assert_eq!(again, [1, 2]);
}

/// Why (ruling 607): the copies of a handler compete for its events. Were each
/// brought all of them, every event would be handled as often as there are copies,
/// and more of them would be no faster.
pub async fn two_copies_share_the_messages(broker: impl Broker) {
    let copies = [broker.copy().await, broker.copy().await];
    let mut brought = Vec::new();
    let mut had = [0, 0];
    let mut sequence = 0;
    while had.contains(&0) || sequence < 20 {
        assert!(sequence < SHARED_OUT, "one copy has all: {had:?}");
        broker.publish(&ledger(1), &event(sequence)).await;
        let next = either([&copies[0], &copies[1]], brought.len() % 2);
        let (which, (_, page, ticket)) = soon(&broker, "each event", next).await;
        had[which] += 1;
        brought.push(page.plain_sequence());
        answer(&copies[which], ticket, Answer::Done).await;
        sequence += 1;
    }
    assert_eq!(brought, (0..sequence).collect::<Vec<_>>(), "each once");
}

/// Why (ruling 607): a turn may take longer than the broker waits for an answer, and
/// what waits behind it waits as long. Given to another copy, each would be handled
/// twice. While its copy lives and keeps it, a message stays there. What a copy that
/// ended had is given away meanwhile, though it was brought later: so the broker's own
/// wait has passed for both.
pub async fn what_a_copy_holds_is_given_to_no_other(broker: impl Broker) {
    let (living, ended) = (broker.copy().await, broker.copy().await);
    let (mut holds, mut lost) = (Vec::new(), Vec::new());
    let mut sequence = 0;
    // The last that the ended copy was brought comes after one that the other holds.
    while holds.is_empty() || lost.is_empty() {
        assert!(sequence < SHARED_OUT, "one copy has all");
        broker.publish(&ledger(1), &event(sequence)).await;
        let next = either([&living, &ended], 0);
        let (which, (_, page, ticket)) = soon(&broker, "each event", next).await;
        match which {
            0 => holds.push((page, ticket)),
            _ if holds.is_empty() => answer(&ended, ticket, Answer::Done).await,
            _ => lost.push((page, ticket)),
        }
        sequence += 1;
    }
    let mut left: Vec<EventPage> = lost.into_iter().map(|(page, _)| page).collect();
    drop(ended);

    while !left.is_empty() {
        let what = "what the ended copy had";
        let (_, page, ticket) = soon(&broker, what, told(&living)).await;
        assert!(left.contains(&page), "held, and given again: {page:?}");
        left.retain(|one| *one != page);
        answer(&living, ticket, Answer::Done).await;
    }
    for (_, ticket) in holds {
        answer(&living, ticket, Answer::Done).await;
    }
}

/// Why (C-1483): bytes that the broker damaged say nothing of the event, so they are
/// told as what they are, with the event's name, and asked for again. Dropped, the
/// event would be missing until the next of its stream; told as a notice, its try would
/// be counted. By its name such a copy is let go once the event is handled.
pub async fn a_damaged_copy_says_whose_it_is_and_comes_again(broker: impl Broker) {
    let copy = broker.copy().await;
    broker.publish_damaged(&ledger(1), 4).await;
    let again = Answer::Again(SignedDuration::ZERO);
    for says in [again, Answer::Done] {
        let Brought::Unreadable(Unreadable { event, ticket }) =
            soon(&broker, "the damaged copy", taken(&copy)).await
        else {
            panic!("it cannot be read");
        };
        let (stream, sequence) = event.expect("the event it is of");
        let named = StreamKey::try_from(&ledger(1)).expect("a stream");
        assert_eq!((stream, sequence), (named, 4));
        answer(&copy, ticket, says).await;
    }
    broker.publish(&ledger(1), &event(5)).await;
    let (_, page, ticket) = soon(&broker, "the event after it", told(&copy)).await;
    assert_eq!(page, event(5));
    answer(&copy, ticket, Answer::Done).await;
}

/// Why (C-1511): the events behind one that failed are all kept by the broker, each
/// brought and not done. A broker lets only so many be so at once, and then
/// brings nothing more of any stream: one stream that stopped would stop them all.
pub async fn a_stream_with_many_waiting_events_stops_no_other(broker: impl Broker) {
    let copy = broker.copy().await;
    for sequence in 0..WAITING {
        broker.publish(&ledger(1), &event(sequence)).await;
    }
    for _ in 0..WAITING {
        let (root, _, ticket) = soon(&broker, "each that waits", told(&copy)).await;
        assert_eq!(root, 1);
        answer(&copy, ticket, LATER).await;
    }
    broker.publish(&ledger(2), &event(0)).await;
    let what = "another stream's event";
    let (root, page, ticket) = soon(&broker, what, told(&copy)).await;
    assert_eq!((root, page), (2, event(0)));
    answer(&copy, ticket, Answer::Done).await;
}

/// One test per check of a section, under the caller's test attribute (its runtime),
/// each on a fresh [`Broker`](crate::contract::Broker) from the last argument: an
/// expression evaluated once per test, inside its `async fn`, so it may `.await`.
/// `bus_contract!(feed, #[tokio::test], $fresh)` runs a section: `feed` or `hub`,
/// and a driver runs both. Tests are named after their checks, so each section is run
/// in a module of its own.
#[macro_export]
macro_rules! bus_contract {
    (feed, $(#[$t:meta])+, $f:expr) => {
        $crate::bus_contract!(@each [$(#[$t])+], $f;
            a_message_brings_its_stream_its_event_and_a_ticket,
            a_message_asked_for_again_comes_with_its_event_and_no_sooner,
            only_a_message_that_is_done_is_forgotten,
            two_copies_share_the_messages,
            what_a_copy_holds_is_given_to_no_other,
            a_damaged_copy_says_whose_it_is_and_comes_again,
            a_stream_with_many_waiting_events_stops_no_other,
        );
    };
    (hub, $(#[$t:meta])+, $f:expr) => {
        $crate::bus_contract!(@each [$(#[$t])+], $f;
            an_event_that_failed_is_handled_when_the_broker_brings_it_again,
            a_suspended_streams_event_is_handled_once_it_goes_on,
            a_damaged_copy_fails_nothing_and_its_event_comes_with_the_next,
            a_copy_given_a_later_event_first_handles_the_one_another_is_at,
            an_event_that_failed_in_one_copy_and_was_handled_by_another_leaves_no_letter,
            what_a_copy_had_not_finished_when_it_ended_is_handled_by_another,
        );
    };
    (@each $attributes:tt, $f:expr; $($check:ident,)+) => {
        $($crate::bus_contract!(@one $attributes, $f, $check);)+
    };
    (@one [$(#[$t:meta])+], $f:expr, $check:ident) => {
        /// The contract's check of the same name.
        $(#[$t])+
        async fn $check() {
            $crate::contract::$check($f).await;
        }
    };
}

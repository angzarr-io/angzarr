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
//! | `saves` | no driver: a store, and a hub told of what its saves answer. For the tests of each store |
//!
//! Two of the section `hub` hold the hub, and not the driver, whose every flaw that
//! they meet another check catches first: that a copy given a later event handles the
//! one another is at, and that an event it failed on leaves no dead letter. The hub's own
//! tests hold it to both. The section `saves` holds the hub too, over a store whose answers
//! `angzarr-ports`' suite holds.
//!
//! **Nothing is waited out to show that something does not happen.** That a message
//! does not come is shown by another that comes, sent or given up after it.
//!
//! `angzarr-ports`' in-memory store is what the hubs read (feature `memory`).

use std::cell::RefCell;
use std::future::{poll_fn, Future};
use std::num::NonZeroUsize;
use std::pin::{pin, Pin};
use std::sync::Arc;
use std::task::Poll;
use std::time::Duration;

use angzarr_ports::trace::{brought, TraceContext};
use angzarr_ports::{MaybeSend, SignedDuration, Time};
use angzarr_proto::v1::{event_page, Cover, EventPage, Sequence, Serialization, Uuid};
use angzarr_proto::Any;

use crate::event_hub::{Answer, Brought, Feed, Notice, Prefetch, StreamKey, Unreadable};
use crate::{format, Scope};

mod hub;
mod saves;

pub use hub::*;
pub use saves::*;

/// A broker, and the driver under test over it.
pub trait Broker {
    /// The driver. One that is dropped is a copy whose process has ended.
    type Feed: Feed<Ticket: 'static> + 'static;

    /// The handler's one consumer, of [`AGGREGATE`]: made first, before any event is put
    /// there and any copy is opened. Its host asks for a message again after `longest` at
    /// most. A driver whose broker has one delay for a whole queue sets it to that.
    fn made(&mut self, longest: SignedDuration) -> impl Future<Output = ()> + MaybeSend;

    /// One more copy's feed of the handler's one consumer, holding at most `prefetch`
    /// messages. The consumer has every event of `scope`, put there before it was
    /// opened or after: of the last one opened, where a new release reads more. What a
    /// copy answered before it ended has reached the broker.
    fn copy(
        &self,
        scope: &Scope,
        prefetch: Prefetch,
    ) -> impl Future<Output = Self::Feed> + MaybeSend;

    /// Put `event` of `stream` on the broker, as its publisher does, and return once
    /// the broker has it, the trace beside it in which it is called
    /// ([`taken`](angzarr_ports::trace::taken)).
    fn publish(&self, stream: &Cover, event: &EventPage) -> impl Future<Output = ()> + MaybeSend;

    /// The same, as a copy of the event at `sequence` of which the bytes are damaged,
    /// and what the broker keeps beside them is not.
    fn publish_damaged(
        &self,
        stream: &Cover,
        sequence: u64,
    ) -> impl Future<Output = ()> + MaybeSend;

    /// Put `event` of `stream` on the broker, sound but for its [`HEADER`](crate::format::HEADER):
    /// that says `name`, or is not there.
    fn publish_named(
        &self,
        stream: &Cover,
        event: &EventPage,
        name: Option<&str>,
    ) -> impl Future<Output = ()> + MaybeSend;

    /// The host's time.
    fn time(&self) -> Arc<dyn Time>;
}

/// The aggregate of every stream here.
pub const AGGREGATE: &str = "ledger";

/// The aggregate that a newer copy of the handler reads too.
const NEWER: &str = "till";

/// Longer than any check takes, by far, a broker's own wait for an answer included:
/// past it, what a check waits for never comes.
const NEVER: Duration = Duration::from_secs(90);

/// How long a message is asked to wait where a check sees that it did.
const SOON: SignedDuration = SignedDuration::from_millis(100);

/// How much sooner it may come: RabbitMQ counts a delay from and to whole milliseconds of
/// its clock, so one that begins within a millisecond is up to one shorter by ours.
const TICK: Duration = Duration::from_millis(1);

/// How often a message is asked for again: more often than a broker brings one that
/// has a limit of deliveries by default (a quorum queue of RabbitMQ's: 20).
const ATTEMPTS: u32 = 25;

/// Longer than a check takes.
const LONG: SignedDuration = SignedDuration::from_hours(1);
const LATER: Answer = Answer::Again(LONG);

/// More events of one stream than a window kept small to bound memory holds.
const WAITING: u64 = 2_000;

/// How many events a check puts there until each copy has been given one.
const SHARED_OUT: u64 = 200;

/// The stream `root`.
fn ledger(root: u8) -> Cover {
    stream_of(AGGREGATE, root)
}

fn stream_of(aggregate: &str, root: u8) -> Cover {
    Cover {
        aggregate: aggregate.to_string(),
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
        serialization: None,
    }
}

/// The same, its content in the format `name`.
fn written(sequence: u64, name: &str) -> EventPage {
    EventPage {
        serialization: Some(Serialization {
            format: name.to_string(),
        }),
        ..event(sequence)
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

/// A copy's feed, kept for as long as it is there whenever something is taken of it, as
/// an attachment keeps it.
struct Kept<F> {
    feed: Arc<F>,
    /// Ends with why it cannot be kept.
    keep: RefCell<Pin<Box<dyn Future<Output = String>>>>,
}

impl<F: Feed + 'static> Kept<F> {
    fn of(feed: F) -> Kept<F> {
        let feed = Arc::new(feed);
        let kept = Arc::clone(&feed);
        let keep = async move {
            match kept.keep().await {
                Err(error) => error.to_string(),
                Ok(never) => match never {},
            }
        };
        Kept {
            feed,
            keep: RefCell::new(Box::pin(keep)),
        }
    }

    async fn answer(&self, ticket: F::Ticket, answer: Answer) {
        let answered = self.feed.answer(ticket, answer).await;
        answered.expect("the feed is sound");
    }
}

/// `broker` with the consumer of a host that waits `longest` at most.
async fn made<B: Broker>(mut broker: B, longest: SignedDuration) -> B {
    broker.made(longest).await;
    broker
}

/// One more copy of a handler of [`AGGREGATE`].
async fn copy<B: Broker>(broker: &B, prefetch: Prefetch) -> Kept<B::Feed> {
    let scope = Scope::aggregate(AGGREGATE);
    Kept::of(broker.copy(&scope, prefetch).await)
}

/// What `copy` is brought next.
async fn taken<F: Feed>(copy: &Kept<F>) -> Brought<F::Ticket> {
    let mut next = pin!(copy.feed.next());
    let brought = poll_fn(|cx| {
        if let Poll::Ready(error) = copy.keep.borrow_mut().as_mut().poll(cx) {
            panic!("it cannot be kept: {error}");
        }
        next.as_mut().poll(cx)
    });
    brought.await.expect("the feed is sound")
}

/// The event that `feed` brings next: its root, the event, and the ticket.
async fn told<F: Feed>(feed: &Kept<F>) -> (u8, EventPage, F::Ticket) {
    let brought = match taken(feed).await {
        Brought::Notice(notice) => notice,
        Brought::Unreadable(unreadable) => panic!("it is whole: {:?}", unreadable.event),
    };
    let Notice {
        stream,
        head,
        mut pages,
        trace: _,
        redelivered: _,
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
async fn either<F: Feed>(
    copies: [&Kept<F>; 2],
    first: usize,
) -> (usize, (u8, EventPage, F::Ticket)) {
    let (mut one, mut other) = (pin!(told(copies[first])), pin!(told(copies[1 - first])));
    poll_fn(|cx| {
        if let Poll::Ready(told) = one.as_mut().poll(cx) {
            return Poll::Ready((first, told));
        }
        other.as_mut().poll(cx).map(|told| (1 - first, told))
    })
    .await
}

/// Why (BUS-FEED-004): the event is handed as its message brought it, with no read of
/// the store. So the message has to say which it is, carry it as it is, and be
/// answered.
pub async fn a_message_brings_its_stream_its_event_and_a_ticket(broker: impl Broker) {
    let broker = made(broker, LONG).await;
    let copy = copy(&broker, Prefetch::default()).await;
    for (root, sequence) in [(1, 0), (1, 1), (2, 7)] {
        broker.publish(&ledger(root), &event(sequence)).await;
        let (of, page, ticket) = soon(&broker, "an event", told(&copy)).await;
        assert_eq!((of, page), (root, event(sequence)));
        copy.answer(ticket, Answer::Done).await;
    }
}

/// Why (BUS-FEED-003, C-1476): an event that is not handled is the broker's to bring
/// again, as often as it takes. It comes with its event each time, or the store would
/// be read for it; and not before the delay, or a handler that is away
/// would be asked all the time.
pub async fn a_message_asked_for_again_comes_with_its_event_and_no_sooner(broker: impl Broker) {
    let broker = made(broker, SOON).await;
    let copy = copy(&broker, Prefetch::default()).await;
    broker.publish(&ledger(1), &event(4)).await;
    let time = broker.time();
    let mut asked: Option<Duration> = None;
    for _ in 0..ATTEMPTS {
        let (root, page, ticket) = soon(&broker, "the event, again", told(&copy)).await;
        assert_eq!((root, page), (1, event(4)));
        let now = time.steady();
        if let Some(before) = asked {
            let waited = now - before;
            let least = SOON.unsigned_abs() - TICK;
            assert!(waited >= least, "too soon: {waited:?}");
        }
        asked = Some(now);
        copy.answer(ticket, Answer::Again(SOON)).await;
    }
}

/// Why (MANAGE-TRACE-001, C-2406): a handler in another process stands in the trace of
/// the command that recorded its event, and one that the broker brings again, a restart
/// between or not, stays there. An event that came in none is in none, and not in the
/// one before it.
pub async fn a_message_brings_the_trace_it_was_sent_with_each_time(broker: impl Broker) {
    let copy = copy(&broker, Prefetch::default()).await;
    let trace = TraceContext {
        traceparent: "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01".to_string(),
        tracestate: "congo=t61rcWkgMzE".to_string(),
    };
    for (sequence, trace) in [(0, Some(Arc::new(trace))), (1, None)] {
        let (stream, event) = (ledger(1), event(sequence));
        let published = pin!(broker.publish(&stream, &event));
        brought(trace.clone(), published).await;
        for answer in [Answer::Again(SignedDuration::ZERO), Answer::Done] {
            let notice = match soon(&broker, "the event", taken(&copy)).await {
                Brought::Notice(notice) => notice,
                Brought::Unreadable(unreadable) => panic!("it is whole: {:?}", unreadable.event),
            };
            assert_eq!(notice.trace, trace, "the trace it was sent with");
            let ticket = notice.ticket.expect("a broker expects an answer");
            copy.answer(ticket, answer).await;
        }
    }
}

/// Why (ruling 634): a stream that waits for its next try is tried at once for an event that
/// is new, and for nothing else. Which message says something new only the broker can tell:
/// another copy may have given it back, or have died with it.
pub async fn a_message_says_whether_any_copy_was_brought_it_before(broker: impl Broker) {
    let broker = made(broker, SOON).await;
    let first = copy(&broker, Prefetch::default()).await;
    for sequence in 0..2 {
        broker.publish(&ledger(1), &event(sequence)).await;
    }
    let mut tickets = Vec::new();
    for sequence in 0..2 {
        let (redelivered, at, ticket) = soon(&broker, "each event", said(&first)).await;
        assert_eq!(
            (redelivered, at),
            (false, sequence),
            "nobody was brought it"
        );
        tickets.push(ticket);
    }
    let with_the_copy = tickets.pop();
    for ticket in tickets {
        first.answer(ticket, Answer::Again(SOON)).await;
    }
    let what = "the message that a copy gave back";
    let (redelivered, at, given_back) = soon(&broker, what, said(&first)).await;
    assert_eq!((redelivered, at), (true, 0), "it was brought before");
    drop((given_back, with_the_copy, first));

    let other = copy(&broker, Prefetch::default()).await;
    for _ in 0..2 {
        let what = "what a copy had as it ended";
        let (redelivered, _, ticket) = soon(&broker, what, said(&other)).await;
        assert!(redelivered, "it was brought before, to another");
        other.answer(ticket, Answer::Done).await;
    }
}

/// What the message that `copy` is brought next says of itself: whether it was brought before,
/// and which event it is of; and its ticket.
async fn said<F: Feed>(copy: &Kept<F>) -> (bool, u64, F::Ticket) {
    let notice = match taken(copy).await {
        Brought::Notice(notice) => notice,
        Brought::Unreadable(unreadable) => panic!("it is whole: {:?}", unreadable.event),
    };
    let ticket = notice.ticket.expect("a broker expects an answer");
    (notice.redelivered, notice.head - 1, ticket)
}

/// Why (BUS-FEED-003, C-2369): the broker forgets what is done, and nothing else.
/// What a copy had without an answer when it ended comes to the next one, with its
/// event, and nobody has to say that the copy is gone. The event that is done does
/// not: the one after it comes first.
pub async fn only_a_message_that_is_done_is_forgotten(broker: impl Broker) {
    let broker = made(broker, LONG).await;
    let copy = copy(&broker, Prefetch::default()).await;
    for sequence in 0..3 {
        broker.publish(&ledger(1), &event(sequence)).await;
    }
    let mut unanswered = Vec::new();
    for sequence in 0..3 {
        let (_, page, ticket) = soon(&broker, "each event", told(&copy)).await;
        assert_eq!(page, event(sequence), "in the order of its stream");
        match sequence {
            0 => copy.answer(ticket, Answer::Done).await,
            _ => unanswered.push(ticket),
        }
    }
    drop((unanswered, copy));

    let copy = self::copy(&broker, Prefetch::default()).await;
    let mut again = Vec::new();
    for _ in 1..3 {
        let (_, page, ticket) = soon(&broker, "what had no answer", told(&copy)).await;
        again.push(page.plain_sequence());
        copy.answer(ticket, Answer::Done).await;
    }
    again.sort_unstable();
    assert_eq!(again, [1, 2]);
}

/// Why: a release replaces every copy while events come. What the one that leaves has not
/// begun failed nowhere, and is another copy's once that one is gone, with no delay as of
/// an event that did. What it had begun is done, and does not come again.
pub async fn what_a_copy_leaves_is_anothers_with_no_delay(broker: impl Broker) {
    let broker = made(broker, LONG).await;
    const EACH: u64 = 5;
    let copy = copy(&broker, Prefetch::default()).await;
    let mut taken = Vec::new();
    for sequence in 0..EACH {
        broker.publish(&ledger(1), &event(sequence)).await;
        taken.push(soon(&broker, "each event", told(&copy)).await);
    }
    // These it has asked for, and does not take.
    for sequence in EACH..2 * EACH {
        broker.publish(&ledger(1), &event(sequence)).await;
    }
    copy.feed.leave().await.expect("the feed is sound");
    let (_, _, begun) = taken.remove(0);
    for (_, _, ticket) in taken {
        copy.answer(ticket, Answer::Left).await;
    }
    copy.answer(begun, Answer::Done).await;
    drop(copy);

    let next = self::copy(&broker, Prefetch::default()).await;
    let mut left = Vec::new();
    for _ in 1..2 * EACH {
        let (_, page, ticket) = soon(&broker, "what the other left", told(&next)).await;
        left.push(page.plain_sequence());
        next.answer(ticket, Answer::Done).await;
    }
    left.sort_unstable();
    assert_eq!(left, (1..2 * EACH).collect::<Vec<_>>());
}

/// Why (ruling 607): the copies of a handler compete for its events. Were each
/// brought all of them, every event would be handled as often as there are copies,
/// and more of them would be no faster.
pub async fn two_copies_share_the_messages(broker: impl Broker) {
    let broker = made(broker, LONG).await;
    let all = Prefetch::default();
    let copies = [copy(&broker, all).await, copy(&broker, all).await];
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
        copies[which].answer(ticket, Answer::Done).await;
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
    let broker = made(broker, LONG).await;
    let all = Prefetch::default();
    let (living, ended) = (copy(&broker, all).await, copy(&broker, all).await);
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
            _ if holds.is_empty() => ended.answer(ticket, Answer::Done).await,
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
        living.answer(ticket, Answer::Done).await;
    }
    for (_, ticket) in holds {
        living.answer(ticket, Answer::Done).await;
    }
}

/// Why (ruling 633): a copy is started because another has more than it can do. What
/// was there before it came must not all be with the first, which holds its prefetch and
/// no more, however long it is at that; the rest goes to the second.
pub async fn a_copy_that_comes_later_is_given_the_backlog_past_the_firsts_prefetch(
    broker: impl Broker,
) {
    let broker = made(broker, LONG).await;
    const BACKLOG: u64 = 40;
    let prefetch = Prefetch(NonZeroUsize::MIN.saturating_add(7));
    for sequence in 0..BACKLOG {
        broker.publish(&ledger(1), &event(sequence)).await;
    }
    let first = copy(&broker, prefetch).await;
    let mut holds = Vec::new();
    for _ in 0..8 {
        holds.push(soon(&broker, "the first copy's", told(&first)).await);
    }
    let second = copy(&broker, prefetch).await;
    for _ in 8..BACKLOG {
        let next = either([&first, &second], 0);
        let (which, (_, page, ticket)) = soon(&broker, "the rest of the backlog", next).await;
        assert_eq!(which, 1, "past its prefetch: {page:?}");
        second.answer(ticket, Answer::Done).await;
    }
    for (_, _, ticket) in holds {
        first.answer(ticket, Answer::Done).await;
    }
}

/// Why (ruling 633): all that a copy holds can wait behind events that fail. Given back
/// to the broker they make room, though none is done, and other streams go on.
pub async fn a_full_prefetch_goes_on_once_some_are_given_back(broker: impl Broker) {
    let broker = made(broker, LONG).await;
    let prefetch = Prefetch(NonZeroUsize::MIN.saturating_add(3));
    let copy = copy(&broker, prefetch).await;
    for sequence in 0..4 {
        broker.publish(&ledger(1), &event(sequence)).await;
    }
    broker.publish(&ledger(2), &event(0)).await;
    let mut waiting = Vec::new();
    for _ in 0..4 {
        let (root, _, ticket) = soon(&broker, "each that waits", told(&copy)).await;
        assert_eq!(root, 1);
        waiting.push(ticket);
    }
    copy.answer(waiting.remove(0), LATER).await;
    let what = "another stream's event, once there is room";
    let (root, _, ticket) = soon(&broker, what, told(&copy)).await;
    assert_eq!(root, 2);
    copy.answer(ticket, Answer::Done).await;
}

/// Why (ruling 633): a full copy that nothing is brought for is already waiting for its
/// next message when an answer makes room. Not woken by it, the feed would wait for
/// ever, with work for it at the broker.
pub async fn a_full_copy_that_waits_is_brought_more_once_there_is_room(broker: impl Broker) {
    let broker = made(broker, LONG).await;
    let copy = copy(&broker, Prefetch(NonZeroUsize::MIN)).await;
    broker.publish(&ledger(1), &event(0)).await;
    broker.publish(&ledger(1), &event(1)).await;
    let (_, page, ticket) = soon(&broker, "the first", told(&copy)).await;
    assert_eq!(page, event(0));

    let mut next = pin!(told(&copy));
    let time = broker.time();
    let mut waits = time.sleep(SOON.unsigned_abs());
    poll_fn(|cx| {
        assert!(next.as_mut().poll(cx).is_pending(), "it has no room");
        waits.as_mut().poll(cx)
    })
    .await;
    copy.answer(ticket, Answer::Done).await;
    let (_, page, ticket) = soon(&broker, "the next, once there is room", next).await;
    assert_eq!(page, event(1));
    copy.answer(ticket, Answer::Done).await;
}

/// Why (C-1483): bytes that the broker damaged say nothing of the event, so they are
/// told as what they are, with the event's name, and asked for again. Dropped, the
/// event would be missing until the next of its stream; told as a notice, its try would
/// be counted. By its name such a copy is let go once the event is handled.
pub async fn a_damaged_copy_says_whose_it_is_and_comes_again(broker: impl Broker) {
    let broker = made(broker, SOON).await;
    let copy = copy(&broker, Prefetch::default()).await;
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
        copy.answer(ticket, says).await;
    }
    broker.publish(&ledger(1), &event(5)).await;
    let (_, page, ticket) = soon(&broker, "the event after it", told(&copy)).await;
    assert_eq!(page, event(5));
    copy.answer(ticket, Answer::Done).await;
}

/// Why (PLATFORM-FORMAT-001, ruling 743): a driver and a coordinator know no business type, so
/// content in a format that they never heard of is only theirs to carry, and logic that has it
/// can read it by the name alone. A message with no name is protobuf, as whatever names none.
pub async fn a_message_brings_the_name_of_its_format(broker: impl Broker) {
    let broker = made(broker, LONG).await;
    let copy = copy(&broker, Prefetch::default()).await;
    let theirs = written(0, "a format of their own");
    let named = written(2, format::PROTOBUF);
    broker.publish(&ledger(1), &theirs).await;
    broker.publish_named(&ledger(1), &event(1), None).await;
    broker.publish_named(&ledger(1), &named, None).await;
    let protobuf = Some(format::PROTOBUF);
    broker.publish_named(&ledger(1), &event(3), protobuf).await;
    for sent in [theirs, event(1), named, event(3)] {
        let (_, page, ticket) = soon(&broker, "the event", told(&copy)).await;
        assert_eq!(page, sent, "the event and its format's name");
        copy.answer(ticket, Answer::Done).await;
    }
}

/// Why (ruling 743): where the header says one format and the event another, one of the two is
/// wrong, and content read by the wrong one is damage that nobody sees. So it is a damaged copy
/// as any other: told with the event's name, and asked for again.
pub async fn a_message_that_names_another_format_than_its_event_is_damaged(broker: impl Broker) {
    let broker = made(broker, SOON).await;
    let copy = copy(&broker, Prefetch::default()).await;
    let theirs = |sequence| written(sequence, "a format of their own");
    let announced = event(3).announced();
    for (sent, says) in [
        (event(0), Some("json")),
        (theirs(1), None),
        (theirs(2), Some(format::PROTOBUF)),
        (announced, Some("json")),
    ] {
        broker.publish_named(&ledger(1), &sent, says).await;
        let brought = soon(&broker, "the message", taken(&copy)).await;
        let Brought::Unreadable(Unreadable { event, ticket }) = brought else {
            panic!("its event says another format than {says:?}");
        };
        let named = StreamKey::try_from(&ledger(1)).expect("a stream");
        assert_eq!(event, Some((named, sent.plain_sequence())));
        copy.answer(ticket, Answer::Done).await;
    }
}

/// Why (C-1511): the events behind one that failed are all kept by the broker, each
/// brought and not done. A broker lets only so many be so at once, and then
/// brings nothing more of any stream: one stream that stopped would stop them all.
pub async fn a_stream_with_many_waiting_events_stops_no_other(broker: impl Broker) {
    let broker = made(broker, LONG).await;
    let copy = copy(&broker, Prefetch::default()).await;
    for sequence in 0..WAITING {
        broker.publish(&ledger(1), &event(sequence)).await;
    }
    for _ in 0..WAITING {
        let (root, _, ticket) = soon(&broker, "each that waits", told(&copy)).await;
        assert_eq!(root, 1);
        copy.answer(ticket, LATER).await;
    }
    broker.publish(&ledger(2), &event(0)).await;
    let what = "another stream's event";
    let (root, page, ticket) = soon(&broker, what, told(&copy)).await;
    assert_eq!((root, page), (2, event(0)));
    copy.answer(ticket, Answer::Done).await;
}

/// One test per check of a section, under the caller's test attribute (its runtime),
/// each on a fresh [`Broker`](crate::contract::Broker) from the last argument: an
/// expression evaluated once per test, inside its `async fn`, so it may `.await`.
/// `bus_contract!(feed, #[tokio::test], $fresh)` runs a section: `feed` or `hub`,
/// and a driver runs both; a store runs `saves`, `$fresh` being an empty one. Tests are named after their checks, so each section is run
/// in a module of its own.
#[macro_export]
macro_rules! bus_contract {
    (feed, $(#[$t:meta])+, $f:expr) => {
        $crate::bus_contract!(@each [$(#[$t])+], $f;
            a_message_brings_its_stream_its_event_and_a_ticket,
            a_message_asked_for_again_comes_with_its_event_and_no_sooner,
            a_message_brings_the_trace_it_was_sent_with_each_time,
            a_message_says_whether_any_copy_was_brought_it_before,
            only_a_message_that_is_done_is_forgotten,
            what_a_copy_leaves_is_anothers_with_no_delay,
            two_copies_share_the_messages,
            what_a_copy_holds_is_given_to_no_other,
            a_copy_that_comes_later_is_given_the_backlog_past_the_firsts_prefetch,
            a_full_prefetch_goes_on_once_some_are_given_back,
            a_full_copy_that_waits_is_brought_more_once_there_is_room,
            a_damaged_copy_says_whose_it_is_and_comes_again,
            a_message_brings_the_name_of_its_format,
            a_message_that_names_another_format_than_its_event_is_damaged,
            a_stream_with_many_waiting_events_stops_no_other,
        );
    };
    (hub, $(#[$t:meta])+, $f:expr) => {
        $crate::bus_contract!(@each [$(#[$t])+], $f;
            an_event_that_failed_is_handled_when_the_broker_brings_it_again,
            a_suspended_streams_event_is_handled_once_it_goes_on,
            streams_that_are_held_leave_room_for_another,
            each_message_of_an_event_that_came_doubled_is_answered,
            an_event_that_is_announced_is_handled_as_the_store_has_it,
            a_damaged_copy_fails_nothing_and_its_event_comes_with_the_next,
            a_copy_given_a_later_event_first_handles_the_one_another_is_at,
            an_event_that_failed_in_one_copy_and_was_handled_by_another_leaves_no_letter,
            what_a_copy_had_not_finished_when_it_ended_is_handled_by_another,
            what_an_older_copy_does_not_read_is_handled_by_a_newer_one,
        );
    };
    (saves, $(#[$t:meta])+, $f:expr) => {
        $crate::bus_contract!(@each [$(#[$t])+], $f;
            what_waits_behind_a_full_page_comes_before_the_event_just_saved,
            saves_heard_of_in_the_wrong_order_are_handed_once_and_in_order,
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

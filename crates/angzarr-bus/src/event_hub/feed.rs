//! [`Feed`]: what brings a hub events from outside its process.

use std::any::TypeId;
use std::convert::Infallible;
use std::future::{poll_fn, Future};
use std::num::NonZeroUsize;
use std::pin::{pin, Pin};
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Duration;

use angzarr_ports::trace::TraceContext;
use angzarr_ports::{BoxFuture, MaybeSend, MaybeSync, SignedDuration, Time, Touched};
use angzarr_proto::time::TimeLimit;
use angzarr_proto::v1::EventPage;
use coded_diagnostic::Diagnostic;
use futures_channel::mpsc::{self, UnboundedReceiver, UnboundedSender};

use super::reader::{locked, Mail, Reply, Through};
use super::roots::Early;
use super::{Called, Handler, Positions, StreamKey};
use crate::component::Notices;
use crate::{Fired, RetryPolicy, Stop};

/// What a feed brings next.
#[derive(Debug)]
pub enum Brought<T> {
    /// Word of a stream's events.
    Notice(Notice<T>),
    /// A copy too damaged to read.
    Unreadable(Unreadable<T>),
}

/// One message a feed brings: a stream has events up to `head`.
#[derive(Debug)]
pub struct Notice<T> {
    /// The stream.
    pub stream: StreamKey,
    /// The stream's head as the message says it: one past its event.
    pub head: u64,
    /// The events the message carried, in order, the last at `head - 1`, whether
    /// it comes for the first time or again. They
    /// are handed as they are, with no look at the store; so they are the events
    /// the store has, not a guess at them. None where it carries none: the stream
    /// is then looked at in the store.
    pub pages: Vec<EventPage>,
    /// The trace that came beside the message; none where none did.
    pub trace: Option<Arc<TraceContext>>,
    /// Whether the broker brought this message to a copy of the handler before, this one or
    /// another, whatever became of it there: it was given back, or its copy left or died, and
    /// may never have looked at it. So it says nothing new of a stream that waits for its
    /// next try, and starts none; and no copy has to know what another was brought. It is the
    /// message's: of an event that is put on the broker again it is false. A feed with no
    /// tickets says false, as does a driver whose broker does not tell it.
    pub redelivered: bool,
    /// What the message is answered by; none where the feed expects no
    /// answer, as one from the one process that commits the events. A feed with
    /// tickets is a broker's: an event of it may have been handed to another copy
    /// of the handler ([`Book::may_be_again`](super::Book::may_be_again)). Each is answered, two for one event too: the hub does not know whether
    /// the broker has the event twice or brought one message again. So a feed that
    /// hands tickets out bounds how many are unanswered at once, as a broker's window
    /// does.
    pub ticket: Option<T>,
}

/// A message whose event cannot be read. It says nothing of the event, which may be
/// whole in the store: nothing is handed for it, and nothing has failed.
#[derive(Debug)]
pub struct Unreadable<T> {
    /// The event it is a copy of, by its stream and sequence; none where that
    /// cannot be read either.
    pub event: Option<(StreamKey, u64)>,
    /// What it is answered by.
    pub ticket: T,
}

/// What a message is answered.
// @spec BUS-FEED-003
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Answer {
    /// The event is handled: the handler's position is past it. Never sooner, so
    /// a broker may forget it.
    Done,
    /// Anything else: bring it again after this long, and no sooner. The event failed,
    /// or waits behind one that did, dead letter or not; the handler is paused on its
    /// stream; what the handler needs is away; the copy cannot be read; this copy of
    /// the handler does not read its stream, which a newer one sharing the consumer
    /// may; or its stream names an edition, which nobody knows. It may come later than
    /// that, where a broker's delay is not each message's own: RabbitMQ's is one for a
    /// whole queue, where a message is given back over AMQP 0.9.1.
    Again(SignedDuration),
    /// This copy leaves and has not handled the event: it is another's as soon as the
    /// broker can bring it there, with no delay as of one that failed. A driver may leave
    /// the message unanswered, if that is what has it brought soonest once the feed is
    /// dropped.
    Left,
}

/// How many of a broker's messages one copy of a handler holds unanswered at most:
/// what its handler is at, and what waits here for its turn. The same setting for the
/// driver of every broker, 256 unless the host says otherwise. A copy that comes later
/// is given what is beyond it, so a higher one leaves more of a backlog with whoever
/// was there first; at a lower one a copy waits for the broker more often. Where all
/// that a copy holds waits for busy streams, it takes nothing of any other until some is
/// answered.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Prefetch(pub NonZeroUsize);

impl Default for Prefetch {
    fn default() -> Prefetch {
        Prefetch(NonZeroUsize::MIN.saturating_add(255))
    }
}

/// A connection that brings events: the driver of a broker, or of another
/// process's event stream. It connects, reads and writes; who wants an event,
/// its order, its repeats, its gaps and its retries are the hub's.
///
/// - **A broker's brings no more than its [`Prefetch`] at once.** That many messages
///   are taken and not answered: at it the feed asks for none, until one is answered,
///   done or again. What it has not asked for is there for the handler's other
///   copies. Within that the hub takes a message as soon as it comes, however busy the
///   handler; and a feed with no tickets is never slowed down.
/// - **It tells of what can be read.** Every event it tells of can already be
///   read from the store the handler reads ([`Events`](super::Events)).
/// - **An answer may be late, and may never come**: a message left unanswered
///   when the connection ends is the feed's to bring again, to whichever copy of
///   the handler is there. A broker that would sooner give it to another copy
///   is kept from it ([`Feed::keep`]).
/// - **A failure ends the attachment** ([`Hub::attach`](super::Hub::attach)),
///   which answers it; the hub goes on with what it was told, and the host
///   attaches a new connection when it will.
///
/// A broker's driver is held to this by the suite of the module `contract` (feature
/// `contract`), which its own tests run.
pub trait Feed: MaybeSend + MaybeSync {
    /// What one message is answered by: [`Infallible`] for a feed that takes no answers,
    /// which is no broker's.
    type Ticket: MaybeSend + 'static;
    /// Why the connection failed.
    type Error: Diagnostic + MaybeSend;

    /// Whether it is a broker's, which shares a handler's events among its copies: as
    /// its tickets say.
    fn is_a_brokers(&self) -> bool {
        TypeId::of::<Self::Ticket>() != TypeId::of::<Infallible>()
    }

    /// The next message; it waits for one, and never says that there is none.
    /// Its future may be dropped: a message it was about to give comes again.
    fn next(&self) -> impl Future<Output = Result<Brought<Self::Ticket>, Self::Error>> + MaybeSend;

    /// Answer the message `ticket` is of. That it was brought again since, or is gone, is
    /// no failure: each ticket is answered. No message is taken while it runs, so
    /// it hands the answer over and does not wait for the other side.
    fn answer(
        &self,
        ticket: Self::Ticket,
        answer: Answer,
    ) -> impl Future<Output = Result<(), Self::Error>> + MaybeSend;

    /// No more is taken ([`Feed::next`]), and none is to be brought: what is here already,
    /// or on its way, goes back as [`Answer::Left`]. Run once, after the last `next` and
    /// before the answers that follow it: a message given back earlier could be brought here
    /// again. For a feed that asks its broker ahead of `next`; dropped, it asks for
    /// nothing.
    fn leave(&self) -> impl Future<Output = Result<(), Self::Error>> + MaybeSend {
        std::future::ready(Ok(()))
    }

    /// Keep the broker from giving another copy what this one has not answered: it
    /// works on it, or it waits for its turn. Run beside the other two for as long
    /// as the attachment lasts, the steps that finish after a stop included. For a
    /// broker that gives a message away once it had no answer for some time, and can
    /// be told to go on waiting; no other has to be told anything.
    fn keep(&self) -> impl Future<Output = Result<Infallible, Self::Error>> + MaybeSend {
        std::future::pending()
    }
}

/// What takes a feed's messages in.
pub(super) struct Taker<H: Handler> {
    pub(super) handler: Arc<H>,
    pub(super) positions: Arc<dyn Positions>,
    pub(super) mail: Arc<Mail>,
    pub(super) notices: Notices<Through, Called<H::Answer>>,
    pub(super) retry: RetryPolicy,
    pub(super) time: Arc<dyn Time>,
}

/// A message's ticket, and its feed's own list of what to answer.
struct Due<T> {
    ticket: T,
    answers: UnboundedSender<(T, Answer)>,
}

impl<T: MaybeSend> Reply for Due<T> {
    fn give(self: Box<Self>, answer: Answer) {
        // Refused once the attachment has ended: the feed brings it again.
        let _ = self.answers.unbounded_send((self.ticket, answer));
    }
}

impl<H: Handler> Taker<H> {
    /// How long a message waits that no turn is made for.
    fn later(&self) -> SignedDuration {
        self.retry.longest(self.time.draw())
    }

    /// Whether a message of `stream` is not this copy's to take: nobody knows an
    /// edition, and an aggregate that it does not read a newer copy may.
    fn unwanted(&self, stream: &StreamKey) -> bool {
        let named = stream.cover();
        named.unknown_edition().is_some() || !self.handler.wants(named)
    }

    /// What a copy of `event` is answered that cannot be read. Its event may have
    /// been handled all the same, read from the store or brought whole by another
    /// copy.
    async fn unreadable(&self, event: Option<(StreamKey, u64)>) -> Answer {
        let later = self.later();
        let Some((stream, sequence)) = event.filter(|(stream, _)| !self.unwanted(stream)) else {
            return Answer::Again(later);
        };
        let position = self.positions.position(&stream).await;
        let handled = position.is_ok_and(|next| next > sequence);
        let head = sequence.saturating_add(1);
        let asked_for = {
            let mut mail = locked(&self.mail);
            let asked_for = mail.is_back(&stream, head);
            if !handled {
                mail.gives_back(&stream, head, self.until(later));
            }
            asked_for
        };
        if !handled {
            return Answer::Again(later);
        }
        if !asked_for {
            self.handler.skipped(&stream, &[sequence]);
        }
        Answer::Done
    }

    /// Until when a message is remembered that is given back to come again `after` that:
    /// a broker may take its time.
    fn until(&self, after: SignedDuration) -> Duration {
        let (after, slack) = (TimeLimit::from(after), TimeLimit::from(self.later()));
        (self.time.steady())
            .saturating_add(after.into())
            .saturating_add(slack.into())
    }

    /// Take `notice` in, at once. Its ticket is kept before the stream is told
    /// of, so that the turn which that brings finds it. While the stream waits for its
    /// next try the ticket is not kept, or streams that wait would have every place.
    fn take<T: MaybeSend + 'static>(
        &self,
        notice: Notice<T>,
        answers: &UnboundedSender<(T, Answer)>,
    ) {
        let Notice {
            stream,
            head,
            pages,
            trace,
            redelivered,
            ticket,
        } = notice;
        let due = ticket.map(|ticket| -> Box<dyn Reply> {
            let answers = answers.clone();
            Box::new(Due { ticket, answers })
        });
        if self.unwanted(&stream) {
            let again = Answer::Again(self.later());
            due.into_iter().for_each(|due| due.give(again));
            return;
        }
        if let Some(due) = due {
            let mut mail = locked(&self.mail);
            if mail.leaves() {
                drop(mail);
                due.give(Answer::Left);
                return;
            }
            match mail.pause(&stream, (head, redelivered), self.time.steady()) {
                Some(Early { left, held }) => {
                    let left = TimeLimit::from(left).into();
                    // One that was given back before is still the one message.
                    mail.is_back(&stream, head);
                    mail.gives_back(&stream, head, self.until(left));
                    drop(mail);
                    due.give(Answer::Again(left));
                    if !held {
                        return;
                    }
                }
                None => {
                    let one_too_many = mail.came(&stream, (head, redelivered), due);
                    drop(mail);
                    if one_too_many {
                        self.handler.skipped(&stream, &[head.saturating_sub(1)]);
                    }
                }
            }
        }
        let named = stream.cover().clone();
        let mut touched = [match pages.is_empty() {
            true => Touched::at(named, head),
            false => Touched::wrote(named, &pages),
        }];
        let trace = trace.filter(|_| self.handler.traces());
        Touched::within(&mut touched, trace.as_ref());
        let [touched] = touched;
        // Given back once the hub stops: the message is left unanswered.
        let _ = self.notices.tell(touched);
    }
}

/// What an attachment heard next.
enum Heard<N, T> {
    /// The hub stops.
    Stop,
    /// This is to be answered.
    Due(T, Answer),
    Came(N),
}

/// `feed`'s messages given to `taker` until `stop`, and answered and kept until
/// the last turn has ended.
pub(super) async fn attached<F: Feed, H: Handler>(
    feed: F,
    taker: Taker<H>,
    stop: Stop,
) -> Result<(), F::Error>
where
    F::Ticket: 'static,
{
    let mut keep = pin!(feed.keep());
    let mut served = pin!(served(&feed, taker, stop));
    poll_fn(|cx| match keep.as_mut().poll(cx) {
        Poll::Ready(Err(error)) => Poll::Ready(Err(error)),
        Poll::Pending => served.as_mut().poll(cx),
    })
    .await
}

/// `feed`'s messages given to `taker` until `stop`, and answered until the hub has none
/// of them any more.
async fn served<F: Feed, H: Handler>(feed: &F, taker: Taker<H>, stop: Stop) -> Result<(), F::Error>
where
    F::Ticket: 'static,
{
    let (answers, mut due) = mpsc::unbounded();
    taking(feed, taker, answers, &mut due, stop).await?;
    feed.leave().await?;
    // It ends once the hub keeps no message any more, answered or not. What
    // was not the feed brings to the next start.
    while let Ok((ticket, answer)) = due.recv().await {
        feed.answer(ticket, answer).await?;
    }
    Ok(())
}

/// Take what comes until `stop`, answering meanwhile. The taker goes with it:
/// after a stop the messages are the hub's alone.
async fn taking<F: Feed, H: Handler>(
    feed: &F,
    taker: Taker<H>,
    answers: UnboundedSender<(F::Ticket, Answer)>,
    due: &mut UnboundedReceiver<(F::Ticket, Answer)>,
    stop: Stop,
) -> Result<(), F::Error>
where
    F::Ticket: 'static,
{
    let mut fired = stop.fired();
    let mut damaged = Vec::new();
    loop {
        let mut next = pin!(feed.next());
        // One `next` for as long as it takes: an answer given meanwhile does
        // not start it again.
        let brought = loop {
            let heard = poll_fn(|cx| {
                damaged
                    .retain_mut(|one: &mut BoxFuture<'_, ()>| one.as_mut().poll(cx).is_pending());
                heard(cx, &mut fired, due, next.as_mut())
            });
            match heard.await {
                Heard::Stop => return Ok(()),
                Heard::Due(ticket, answer) => feed.answer(ticket, answer).await?,
                Heard::Came(brought) => break brought?,
            }
        };
        match brought {
            Brought::Notice(notice) => taker.take(notice, &answers),
            Brought::Unreadable(Unreadable { event, ticket }) => {
                // Beside the others: the store of the positions may hang.
                let (taker, answers) = (&taker, answers.clone());
                damaged.push(Box::pin(async move {
                    let answer = taker.unreadable(event).await;
                    let _ = answers.unbounded_send((ticket, answer));
                }));
            }
        }
        aside().await;
    }
}

/// Lets the executor run what waits on this thread, once. A feed that always
/// has a message would keep it from that for ever, the handler among it.
async fn aside() {
    let mut waited = false;
    poll_fn(|cx| {
        if std::mem::replace(&mut waited, true) {
            return Poll::Ready(());
        }
        cx.waker().wake_by_ref();
        Poll::Pending
    })
    .await;
}

fn heard<N: Future, T>(
    cx: &mut Context<'_>,
    fired: &mut Fired,
    due: &mut UnboundedReceiver<(T, Answer)>,
    next: Pin<&mut N>,
) -> Poll<Heard<N::Output, T>> {
    if pin!(fired).poll(cx).is_ready() {
        return Poll::Ready(Heard::Stop);
    }
    // Never closed here: `taking` holds a sender.
    if let Poll::Ready(Ok((ticket, answer))) = pin!(due.recv()).poll(cx) {
        return Poll::Ready(Heard::Due(ticket, answer));
    }
    next.poll(cx).map(Heard::Came)
}

//! [`Feed`]: what brings a hub events from outside its process.

use std::future::{poll_fn, Future};
use std::pin::{pin, Pin};
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Duration;

use angzarr_ports::{MaybeSend, MaybeSync, Touched};
use angzarr_proto::v1::EventPage;
use coded_diagnostic::Diagnostic;
use futures_channel::mpsc::{self, UnboundedReceiver, UnboundedSender};

use super::reader::{locked, Mail, Reply, Through};
use super::{Called, Handler, StreamKey};
use crate::component::Notices;
use crate::{Fired, Stop};

/// One message a feed brings: a stream has events up to `head`.
#[derive(Debug)]
pub struct Notice<T> {
    /// The stream.
    pub stream: StreamKey,
    /// The stream's head as the message says it: one past its event. 0 where
    /// the message does not say: it is answered once the stream was read to
    /// its end.
    pub head: u64,
    /// The events the message carried, in order, the last at `head - 1`. They
    /// are handed as they are, with no look at the store; so they are the events
    /// the store has, not a guess at them. None where it carried none, or one
    /// that does not decode, or where the message was sent before: the events
    /// after it may have been answered since, under the dead letter of this one, and
    /// only the store still says that they are owed. The stream is then looked at
    /// in the store.
    pub pages: Vec<EventPage>,
    /// What the message is answered by; none where the feed expects no
    /// answer. The hub keeps one for each event not yet answered: a message
    /// brought again replaces the ticket of its earlier delivery, which is
    /// dropped with no answer. So a feed that hands tickets out bounds how
    /// many messages are unanswered at once, as a broker's window does.
    pub ticket: Option<T>,
}

/// What a message is answered.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Answer {
    /// The event is the store's to bring now: the handler's position is past
    /// it, or the dead letter of the event the handler stands at is kept. Never
    /// sooner. Or the handler is paused on the stream, or does not read it, or
    /// the stream names an edition, which nobody knows.
    Done,
    /// Nothing in the store says that it is owed: bring it again after this
    /// long. The hub goes on trying meanwhile.
    Again(Duration),
}

/// A connection that brings events: the driver of a broker, or of another
/// process's event stream. It connects, reads and writes; who wants an event,
/// its order, its repeats, its gaps and its retries are the hub's.
///
/// - **It is never slowed down.** The hub takes a message as soon as it
///   comes, however busy the handler.
/// - **It tells of what can be read.** Every event it tells of can already be
///   read from the store the handler reads ([`Events`](super::Events)).
/// - **An answer may be late, and may never come**: a message left unanswered
///   when the connection ends is the feed's to bring again.
/// - **A failure ends the attachment** ([`Hub::attach`](super::Hub::attach)),
///   which answers it; the hub goes on with what it was told, and the host
///   attaches a new connection when it will.
pub trait Feed: MaybeSend + MaybeSync {
    /// What one message is answered by.
    type Ticket: MaybeSend;
    /// Why the connection failed.
    type Error: Diagnostic + MaybeSend;

    /// The next message; it waits for one, and never says that there is none.
    /// Its future may be dropped: a message it was about to give comes again.
    fn next(&self) -> impl Future<Output = Result<Notice<Self::Ticket>, Self::Error>> + MaybeSend;

    /// Answer the message `ticket` is of. No message is taken while it runs, so
    /// it hands the answer over and does not wait for the other side.
    fn answer(
        &self,
        ticket: Self::Ticket,
        answer: Answer,
    ) -> impl Future<Output = Result<(), Self::Error>> + MaybeSend;
}

/// What takes a feed's messages in.
pub(super) struct Taker<H: Handler> {
    pub(super) handler: Arc<H>,
    pub(super) mail: Arc<Mail>,
    pub(super) notices: Notices<Through, Called<H::Answer>>,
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
    /// Take `notice` in, at once. Its ticket is kept before the stream is told
    /// of, so that the turn which that brings finds it.
    fn take<T: MaybeSend + 'static>(
        &self,
        notice: Notice<T>,
        answers: &UnboundedSender<(T, Answer)>,
    ) {
        let Notice {
            stream,
            head,
            pages,
            ticket,
        } = notice;
        let due = ticket.map(|ticket| -> Box<dyn Reply> {
            let answers = answers.clone();
            Box::new(Due { ticket, answers })
        });
        let named = stream.cover();
        if named.unknown_edition().is_some() || !self.handler.wants(named) {
            due.into_iter().for_each(|due| due.give(Answer::Done));
            return;
        }
        if let Some(due) = due {
            locked(&self.mail).came(&stream, head, due);
        }
        let named = stream.cover().clone();
        let touched = match pages.is_empty() {
            true => Touched::at(named, head),
            false => Touched::wrote(named, &pages),
        };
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

/// `feed`'s messages given to `taker` until `stop`, and answered until the
/// last turn has ended.
pub(super) async fn attached<F: Feed, H: Handler>(
    feed: F,
    taker: Taker<H>,
    stop: Stop,
) -> Result<(), F::Error>
where
    F::Ticket: 'static,
{
    let (answers, mut due) = mpsc::unbounded();
    taking(&feed, taker, answers, &mut due, stop).await?;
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
    loop {
        let mut next = pin!(feed.next());
        // One `next` for as long as it takes: an answer given meanwhile does
        // not start it again.
        let notice = loop {
            let heard = poll_fn(|cx| heard(cx, &mut fired, due, next.as_mut()));
            match heard.await {
                Heard::Stop => return Ok(()),
                Heard::Due(ticket, answer) => feed.answer(ticket, answer).await?,
                Heard::Came(notice) => break notice?,
            }
        };
        taker.take(notice, &answers);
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

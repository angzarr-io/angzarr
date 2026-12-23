//! A component's caller: [`LocalClient`], and how a call reaches the
//! dispatcher.

use std::future::Future;
use std::num::NonZeroUsize;
use std::pin::Pin;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Duration;

use angzarr_ports::{BoxFuture, MaybeSend, Time, UnixTime};
use angzarr_proto::v1::{reason_args, AngzarrReason, Cover};
use angzarr_proto::CodedError;
use futures_channel::mpsc::UnboundedSender;
use futures_channel::oneshot;

use super::instance::Call;

/// How long a call may take, from when it is made: no bound, or a span
/// timed on the component's [`Time`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Deadline(Option<Duration>);

impl Deadline {
    /// The call waits for its answer.
    pub const NONE: Deadline = Deadline(None);

    /// A call not answered within `span` is answered
    /// `ANGZARR_REASON_DEADLINE_PASSED`.
    pub fn within(span: Duration) -> Deadline {
        Deadline(Some(span))
    }
}

/// What a client sends the dispatcher.
pub(super) enum Message<Req, Resp> {
    /// A call accepted.
    Call {
        stream: Cover,
        waiting: Waiting<Req, Resp>,
    },
    /// A caller of the stream left before its answer.
    Left { stream: Cover },
}

/// A call accepted and not yet started, and its place among them.
pub(super) struct Waiting<Req, Resp> {
    call: Call<Req, Resp>,
    _place: Place,
}

impl<Req, Resp> Waiting<Req, Resp> {
    /// The call, started: its place is free.
    pub(super) fn start(self) -> Call<Req, Resp> {
        self.call
    }

    /// Whether nobody waits for its answer.
    pub(super) fn left(&self) -> bool {
        self.call.reply.is_canceled()
    }
}

/// One of the places for a waiting call; dropped, it is free.
struct Place {
    taken: Arc<AtomicUsize>,
}

impl Drop for Place {
    fn drop(&mut self) {
        self.taken.fetch_sub(1, Ordering::AcqRel);
    }
}

/// What the clients of a component share.
pub(super) struct Reach<Req, Resp> {
    component: String,
    inbox: UnboundedSender<Message<Req, Resp>>,
    waiting: NonZeroUsize,
    taken: Arc<AtomicUsize>,
    time: Arc<dyn Time>,
}

impl<Req, Resp> Reach<Req, Resp> {
    pub(super) fn new(
        component: &str,
        inbox: UnboundedSender<Message<Req, Resp>>,
        waiting: NonZeroUsize,
        time: Arc<dyn Time>,
    ) -> Reach<Req, Resp> {
        Reach {
            component: component.to_string(),
            inbox,
            waiting,
            taken: Arc::default(),
            time,
        }
    }

    /// Take no more calls. What was accepted is still the dispatcher's.
    pub(super) fn close(&self) {
        self.inbox.close_channel();
    }

    /// A place for one more waiting call, unless all are taken.
    fn place(&self) -> Option<Place> {
        let one_more = |taken: usize| (taken < self.waiting.get()).then_some(taken + 1);
        let taken = (self.taken).fetch_update(Ordering::AcqRel, Ordering::Acquire, one_more);
        taken.ok().map(|_| Place {
            taken: Arc::clone(&self.taken),
        })
    }

    /// The refusal `reason` of a call, naming the component.
    fn refusal(&self, reason: AngzarrReason) -> CodedError {
        let component = (reason_args::COMPONENT.to_string(), self.component.clone());
        CodedError::spec(reason, [component])
    }

    fn stopped(&self) -> CodedError {
        self.refusal(AngzarrReason::ComponentStopped)
    }

    /// `request` accepted into the inbox, or refused. A stopped component
    /// says so even when its places are taken.
    fn accept(
        self: Arc<Self>,
        stream: Cover,
        request: Req,
    ) -> Result<Pending<Req, Resp>, CodedError> {
        if self.inbox.is_closed() {
            return Err(self.stopped());
        }
        let Some(place) = self.place() else {
            return Err(self.refusal(AngzarrReason::ComponentBusy));
        };
        let (reply, answer) = oneshot::channel();
        let waiting = Waiting {
            call: Call { request, reply },
            _place: place,
        };
        let call = Message::Call {
            stream: stream.clone(),
            waiting,
        };
        if self.inbox.unbounded_send(call).is_err() {
            return Err(self.stopped());
        }
        Ok(Pending {
            reach: self,
            stream,
            answer,
            answered: false,
        })
    }
}

/// An accepted call's answer, awaited. Dropped before it, the caller has
/// left: the dispatcher is told, to take back a call not yet started.
struct Pending<Req, Resp> {
    reach: Arc<Reach<Req, Resp>>,
    stream: Cover,
    answer: oneshot::Receiver<Result<Resp, CodedError>>,
    answered: bool,
}

impl<Req, Resp> Future for Pending<Req, Resp> {
    type Output = Result<Resp, CodedError>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = &mut *self;
        Pin::new(&mut this.answer).poll(cx).map(|answer| {
            this.answered = true;
            // Dropped unanswered, by a component that is over or an instance
            // that was dropped: a panicked step is answered.
            answer.unwrap_or_else(|_| Err(this.reach.stopped()))
        })
    }
}

impl<Req, Resp> Drop for Pending<Req, Resp> {
    fn drop(&mut self) {
        if self.answered {
            return;
        }
        // First, so that the dispatcher, told, finds the caller gone.
        self.answer.close();
        let stream = std::mem::take(&mut self.stream);
        // Refused once the component stops: what waits is then met by an
        // instance, which finds the caller gone.
        let _ = self.reach.inbox.unbounded_send(Message::Left { stream });
    }
}

/// A caller's handle on a component. Clones reach the same one.
pub struct LocalClient<Req, Resp> {
    reach: Arc<Reach<Req, Resp>>,
}

impl<Req, Resp> Clone for LocalClient<Req, Resp> {
    fn clone(&self) -> Self {
        LocalClient::new(Arc::clone(&self.reach))
    }
}

impl<Req, Resp> LocalClient<Req, Resp> {
    pub(super) fn new(reach: Arc<Reach<Req, Resp>>) -> Self {
        LocalClient { reach }
    }
}

impl<Req: MaybeSend + 'static, Resp: MaybeSend + 'static> LocalClient<Req, Resp> {
    /// Ask `request` of `stream`, and await its one answer. The call is made
    /// when the future is first polled, and a refusal is ready at that poll:
    /// it never waits for a place. The future borrows nothing.
    ///
    /// # Errors
    ///
    /// The step's own, or one of the component's:
    ///
    /// - `ANGZARR_REASON_COMPONENT_BUSY`: too many calls wait; nothing ran.
    /// - `ANGZARR_REASON_COMPONENT_STOPPED`: it was stopped, or a task of it
    ///   was dropped with the call.
    /// - `ANGZARR_REASON_DEADLINE_PASSED`: the call was not answered in time.
    ///   Its write may have begun, and then it lands.
    /// - `ANGZARR_REASON_UNHANDLED_HANDLER_ERROR`: the step panicked.
    pub fn call(
        &self,
        stream: Cover,
        request: Req,
        deadline: Deadline,
    ) -> BoxFuture<'static, Result<Resp, CodedError>> {
        let reach = Arc::clone(&self.reach);
        let time = Arc::clone(&reach.time);
        // Past the last instant a clock can name: no deadline at all.
        let fell = deadline.0.and_then(|span| time.now().checked_add(span));
        Box::pin(async move {
            let answer = reach.accept(stream, request)?;
            match fell {
                Some(fell) => cut_at(answer, time, fell).await,
                None => answer.await,
            }
        })
    }
}

/// `answer`, or that the deadline `fell` passed on `time` before it.
async fn cut_at<Req, Resp>(
    mut answer: Pending<Req, Resp>,
    time: Arc<dyn Time>,
    fell: UnixTime,
) -> Result<Resp, CodedError> {
    let mut timer = time.sleep(fell.duration_since(time.now()));
    std::future::poll_fn(|cx| {
        if let Poll::Ready(answer) = Pin::new(&mut answer).poll(cx) {
            return Poll::Ready(answer);
        }
        timer.as_mut().poll(cx).map(|()| Err(deadline_passed(fell)))
    })
    .await
}

/// `ANGZARR_REASON_DEADLINE_PASSED`, naming the instant `fell` (RFC 3339, in
/// UTC), as a gRPC server answers it.
fn deadline_passed(fell: UnixTime) -> CodedError {
    let deadline = prost_types::Timestamp::from(fell).to_string();
    let deadline = (reason_args::DEADLINE.to_string(), deadline);
    CodedError::spec(AngzarrReason::DeadlinePassed, [deadline])
}

#[cfg(test)]
#[path = "local.test.rs"]
mod tests;

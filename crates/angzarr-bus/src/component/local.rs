//! A component's caller: [`LocalClient`], and how a call reaches the
//! dispatcher.

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll, Waker};
use std::time::Duration;

use angzarr_ports::{BoxFuture, MaybeSend, Time, Touched, UnixTime};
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

/// What the dispatcher is sent.
pub(super) enum Message<Req, Resp> {
    /// A call made.
    Call {
        stream: Cover,
        call: Call<Req, Resp>,
    },
    /// A caller of the stream left before its answer.
    Left { stream: Cover },
    /// The stream is to be looked at.
    Told(Touched),
}

/// The refusal `reason` of `component`, naming it.
pub(super) fn refusal(component: &str, reason: AngzarrReason) -> CodedError {
    let component = (reason_args::COMPONENT.to_string(), component.to_string());
    CodedError::spec(reason, [component])
}

/// What the clients of a component share.
pub(super) struct Reach<Req, Resp> {
    component: String,
    inbox: UnboundedSender<Message<Req, Resp>>,
    time: Arc<dyn Time>,
}

impl<Req, Resp> Reach<Req, Resp> {
    pub(super) fn new(
        component: &str,
        inbox: UnboundedSender<Message<Req, Resp>>,
        time: Arc<dyn Time>,
    ) -> Reach<Req, Resp> {
        Reach {
            component: component.to_string(),
            inbox,
            time,
        }
    }

    /// Take no more calls and notices. What was sent is still the
    /// dispatcher's.
    pub(super) fn close(&self) {
        self.inbox.close_channel();
    }

    fn stopped(&self) -> CodedError {
        refusal(&self.component, AngzarrReason::ComponentStopped)
    }

    /// Tell the component of `touched`; given back once it stops.
    pub(super) fn tell(&self, touched: Touched) -> Result<(), Touched> {
        let sent = self.inbox.unbounded_send(Message::Told(touched.clone()));
        sent.map_err(|_| touched)
    }

    /// `request` sent to the dispatcher, unless the component stops.
    fn send(
        self: Arc<Self>,
        stream: Cover,
        request: Req,
        deadline: Option<UnixTime>,
    ) -> Result<Pending<Req, Resp>, CodedError> {
        let (reply, answer) = oneshot::channel();
        let call = Message::Call {
            stream: stream.clone(),
            call: Call {
                request,
                deadline,
                reply,
            },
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

/// A call's answer, awaited. Dropped before it, the caller has left: the
/// dispatcher is told, to take back a call not yet started.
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
    /// Ask `request` of `stream`, and await its one answer. The request is
    /// sent when the future is first polled, and its `deadline` counts from
    /// now. A call never waits for a place: a component that stops refuses it
    /// at that poll, a busy one as soon as its dispatcher has the request.
    /// The future borrows nothing.
    ///
    /// `stream` is the key the component orders by: one stream has to be
    /// named the same way by every caller and by whoever tells of it, or it
    /// has two lanes. The main timeline is `edition: None`, never an empty
    /// name.
    ///
    /// # Errors
    ///
    /// The step's own, or one of the component's:
    ///
    /// - `ANGZARR_REASON_COMPONENT_BUSY`: it could not start at once and too
    ///   many calls wait; nothing ran.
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
        // Past the last instant a clock can name: no deadline at all.
        let timed = deadline.0.and_then(|span| {
            let fell = reach.time.now().checked_add(span)?;
            Some((fell, Timer::start(Arc::clone(&reach.time), span)))
        });
        Box::pin(async move {
            let Some((fell, timer)) = timed else {
                return reach.send(stream, request, None)?.await;
            };
            let answer = reach.send(stream, request, Some(fell))?;
            cut_at(answer, timer, fell).await
        })
    }
}

/// A sleep counted from when it is started, on what passes: the wall clock
/// set back meanwhile does not move its end.
struct Timer {
    /// None once it has ended.
    sleep: Option<BoxFuture<'static, ()>>,
}

impl Timer {
    fn start(time: Arc<dyn Time>, span: Duration) -> Timer {
        let mut timer = Timer {
            sleep: Some(Box::pin(async move { time.sleep(span).await })),
        };
        // The future owns the time it borrows, so the sleep is made at its
        // first poll: this one, with nobody to wake yet.
        let _ = timer.poll(&mut Context::from_waker(Waker::noop()));
        timer
    }

    fn poll(&mut self, cx: &mut Context<'_>) -> Poll<()> {
        let Some(sleep) = &mut self.sleep else {
            return Poll::Ready(());
        };
        let ended = sleep.as_mut().poll(cx);
        if ended.is_ready() {
            self.sleep = None;
        }
        ended
    }
}

/// `answer`, or that the deadline `fell` passed on `timer` before it.
async fn cut_at<Req, Resp>(
    mut answer: Pending<Req, Resp>,
    mut timer: Timer,
    fell: UnixTime,
) -> Result<Resp, CodedError> {
    std::future::poll_fn(|cx| {
        if let Poll::Ready(answer) = Pin::new(&mut answer).poll(cx) {
            return Poll::Ready(answer);
        }
        timer.poll(cx).map(|()| Err(deadline_passed(fell)))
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

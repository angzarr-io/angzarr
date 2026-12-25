//! An instance: one task that does what it is given, one thing at a time,
//! and tells the dispatcher what each came to.

use std::future::Future;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};

use angzarr_ports::{BoxFuture, Time, UnixTime};
use angzarr_proto::v1::Cover;
use angzarr_proto::CodedError;
use futures_channel::mpsc::{UnboundedReceiver, UnboundedSender};
use futures_channel::oneshot;

use super::lanes::Work;
use super::{Answered, Asked, Behind, Cancellation, Hold, Outcome, Step};
use crate::{RetryPolicy, Stop};

/// A call an instance is given: what it asks, and where its answer goes.
pub(super) struct Call<Req, Resp> {
    pub(super) request: Req,
    pub(super) deadline: Option<UnixTime>,
    pub(super) reply: Reply<Resp>,
}

impl<Req, Resp> Call<Req, Resp> {
    /// Whether nobody waits for its answer.
    pub(super) fn left(&self) -> bool {
        self.reply.is_canceled()
    }
}

/// Where a call's answer goes. It knows whether the caller is still there.
pub(super) type Reply<Resp> = oneshot::Sender<Result<Resp, CodedError>>;

/// What an instance is given.
pub(super) type Given<Req, Resp> = Work<Call<Req, Resp>>;

/// What an instance tells the dispatcher.
pub(super) enum Note {
    /// It is free again. What it was given came to `how`; none, it ended with
    /// no outcome.
    Free { place: usize, how: Option<Outcome> },
    /// It is over: at its end, or dropped before it.
    Over { place: usize, dropped: bool },
}

/// One instance, at its place among the component's.
pub(super) struct Instance<S> {
    step: Arc<S>,
    time: Arc<dyn Time>,
    /// Fired, no step goes on ([`Running::cut`](super::Running::cut)).
    cut: Stop,
    end: End,
}

/// Tells the dispatcher that the instance is over, however it ends: a task
/// the executor drops, even one it never polled, included.
struct End {
    place: usize,
    notes: UnboundedSender<Note>,
    dropped: bool,
}

impl End {
    fn note(&self, note: Note) {
        // Refused only when the dispatcher is gone, and then nobody counts.
        let _ = self.notes.unbounded_send(note);
    }
}

impl Drop for End {
    fn drop(&mut self) {
        self.note(Note::Over {
            place: self.place,
            dropped: self.dropped,
        });
    }
}

impl<S: Step> Instance<S> {
    pub(super) fn new(
        place: usize,
        step: Arc<S>,
        notes: UnboundedSender<Note>,
        (time, cut): (Arc<dyn Time>, Stop),
    ) -> Instance<S> {
        let end = End {
            place,
            notes,
            dropped: true,
        };
        Instance {
            step,
            time,
            cut,
            end,
        }
    }

    /// Do what is `given`, until the dispatcher gives no more.
    pub(super) async fn run(
        mut self,
        mut given: UnboundedReceiver<Given<S::Request, S::Response>>,
    ) {
        while let Ok(work) = given.recv().await {
            match work {
                Work::Book(behind) => self.hand(behind).await,
                Work::Call {
                    stream,
                    head,
                    hold,
                    call,
                } => self.call(stream, (head, hold), call).await,
            }
        }
        self.end.dropped = false;
    }

    async fn hand(&self, behind: Behind) {
        let (head, hold) = (behind.head, behind.hold.clone());
        let handing = Box::pin(async { self.step.hand(behind).await });
        let how = match ran(handing, self.cut_off()).await {
            Ok(how) => Some(how),
            Err(Cut::Panicked) => {
                let failures = hold.as_ref().map_or(0, |hold| hold.failures);
                Some(Outcome::Held {
                    after: RetryPolicy::default().after(failures, self.time.draw()),
                    error: CodedError::panicked(),
                    head,
                })
            }
            Err(Cut::Left) => None,
        };
        self.free(how);
    }

    async fn call(
        &self,
        stream: Cover,
        (head, hold): (u64, Option<Hold>),
        call: Call<S::Request, S::Response>,
    ) {
        let Call {
            request,
            deadline,
            mut reply,
        } = call;
        let cancellation = Cancellation::default();
        let asked = Asked {
            stream,
            request,
            head,
            hold,
            deadline,
            cancellation: cancellation.clone(),
        };
        let answering = Box::pin(async { self.step.call(asked).await });
        let mut cut = self.cut_off();
        let left = |cx: &mut Context<'_>| {
            cut(cx) || !cancellation.is_closed() && reply.poll_canceled(cx).is_ready()
        };
        let (answer, how) = match ran(answering, left).await {
            Ok(Answered { answer, outcome }) => (Some(answer), outcome),
            Err(Cut::Panicked) => (Some(Err(CodedError::panicked())), None),
            Err(Cut::Left) => (None, None),
        };
        self.free(how);
        if let Some(answer) = answer {
            // Refused only when the caller has left: its answer is discarded.
            let _ = reply.send(answer);
        }
    }

    /// Whether the steps are cut off; the step's task is woken when they are.
    fn cut_off(&self) -> impl FnMut(&mut Context<'_>) -> bool {
        let mut cut = self.cut.fired();
        move |cx| Pin::new(&mut cut).poll(cx).is_ready()
    }

    fn free(&self, how: Option<Outcome>) {
        let place = self.end.place;
        self.end.note(Note::Free { place, how });
    }
}

/// Why a step did not come to its end.
pub(super) enum Cut {
    /// Its caller left, or it was cut off.
    Left,
    /// It panicked. The message is the panic hook's, the host's.
    Panicked,
}

/// What `step` comes to, unless it panics, where panics unwind, or `left`
/// says that nobody waits for it. That is asked first, so a caller that left
/// before the step started has none begun. The step is dropped here, and a
/// panic as it goes is caught as well.
///
/// A panicked step is not polled again, so nothing it left half-changed is
/// seen by it; what a step shares with others is its own to keep whole.
pub(super) async fn ran<T>(
    mut step: BoxFuture<'_, T>,
    mut left: impl FnMut(&mut Context<'_>) -> bool,
) -> Result<T, Cut> {
    let ran = std::future::poll_fn(|cx| {
        if left(cx) {
            return Poll::Ready(Err(Cut::Left));
        }
        match catch_unwind(AssertUnwindSafe(|| step.as_mut().poll(cx))) {
            Ok(polled) => polled.map(Ok),
            Err(_) => Poll::Ready(Err(Cut::Panicked)),
        }
    })
    .await;
    // What it came to is known; its going changes nothing.
    let _ = catch_unwind(AssertUnwindSafe(|| drop(step)));
    ran
}

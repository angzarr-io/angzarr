//! A component on tasks of its own, reached only through a client.
//!
//! [`start`] puts a component (an event handler's hub, or an aggregate) on
//! one dispatcher task and [`Limits::instances`] instance tasks, all handed
//! to the host's [`Spawn`] then and none after. The component's own code is
//! its [`Step`]. The dispatcher owns what waits, stream by stream, and gives
//! each free instance the next thing to do; an instance does it, from the
//! read to the write.
//!
//! Two things reach a component:
//!
//! - **A notice**: a stream was written ([`Touched`](angzarr_ports::Touched)),
//!   from the [`Follower`] it is started with. It waits for nothing and is
//!   never refused: the notices of one stream merge into one entry at the
//!   highest head, and the component's own [`Step::hand`] reads the events
//!   from its position on.
//! - **A call**: a request that wants an answer, through a [`LocalClient`].
//!   At most [`Limits::waiting`] calls wait to start; one more is answered
//!   `ANGZARR_REASON_COMPONENT_BUSY` at once.
//!
//! What holds for both:
//!
//! - **One stream, one thing at a time.** Its calls run in the order they
//!   were made and share their turns with its notices, so a call and the
//!   notice of the same events never run side by side, and the notice finds
//!   nothing left if the call moved the position past it. Two streams run at
//!   once, up to the instances.
//! - **Longest waiting first.** A stream with more to do goes to the back,
//!   so a long gap, read book by book, keeps no other stream out.
//! - **A hold waits alone.** [`Outcome::Held`] frees the instance and keeps
//!   the stream's entry until the delay has passed on the host's [`Time`];
//!   other streams go on. A call to a held stream is tried at once.
//!
//! How things end:
//!
//! - **A caller that leaves** (it drops its call, or its [`Deadline`]
//!   passes) takes back a call not yet started, and drops the handler's
//!   future of one that runs, until the step says it begins its write
//!   ([`Cancellation::close`]). From there the step runs to its end, its
//!   [`Outcome`] counts, and its answer is discarded.
//! - **A stop** ([`Running::stop`]) refuses new calls from the moment it is
//!   asked, answers the calls already accepted, lets a book being handed
//!   finish, starts no other, and names what is left ([`Stopped`]).
//! - **A panic** in a step ends that step alone, where panics unwind. A call
//!   is answered `ANGZARR_REASON_UNHANDLED_HANDLER_ERROR`, caused by
//!   `ANGZARR_REASON_HANDLER_PANICKED`; a book is held with that error, on
//!   the crate's default retry curve ([`RetryPolicy`](crate::RetryPolicy)),
//!   and its next attempt is told of it ([`Behind::hold`]). A step that wants
//!   its own delay for its business code's panic catches it itself.
//! - **A task the host's executor drops** before its end is counted
//!   ([`Running::lost`], [`Stopped::lost`]). Its caller is answered
//!   `ANGZARR_REASON_COMPONENT_STOPPED`; its book goes to another instance.
//!   With no dispatcher or no instance left the component is stopped: every
//!   caller, waiting or new, is answered so. A call that had begun its write
//!   may have taken effect; like any retryable answer it is resent under
//!   the same command id.
//!
//! No runtime, thread or timer is started here. The tasks are `Send`
//! wherever there are threads and need not be on `wasm32`
//! ([`MaybeSend`]), where the instances take turns on the one thread and a
//! step that never waits holds up the rest. So it does on a runtime of one
//! thread.
//!
//! Its users are the hub, whose notices and synchronous calls to a projector
//! share one component, and the aggregates, whose commands and facts arrive
//! as calls.

mod dispatcher;
mod instance;
mod lanes;
mod local;

use std::num::NonZeroUsize;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use angzarr_ports::{BoxFuture, Follower, MaybeSend, MaybeSync, Spawn, Time};
use angzarr_proto::v1::Cover;
use angzarr_proto::CodedError;
use futures_channel::{mpsc, oneshot};

pub use local::{Deadline, LocalClient};

use dispatcher::Dispatcher;
use instance::Instance;
use local::Reach;

/// What a component does with what waits for it. Its instances share it. A
/// future of either method is one whole step: load, business code, write.
pub trait Step: MaybeSend + MaybeSync + 'static {
    /// What a call asks: owned, it moves to the instance. A component that
    /// takes no calls names [`Infallible`](std::convert::Infallible).
    type Request: MaybeSend + 'static;
    /// What a call is answered.
    type Response: MaybeSend + 'static;

    /// Read the stream `behind` names from the component's position and hand
    /// one book. A stream with nothing past the position is left where it
    /// is: a stream is told of again at a head it was told of before.
    fn hand(&self, behind: Behind) -> BoxFuture<'_, Outcome>;

    /// Answer a call. Dropping the future cancels it (see
    /// [`Asked::cancellation`]).
    fn call(&self, asked: Asked<Self::Request>) -> BoxFuture<'_, Answered<Self::Response>>;
}

/// A stream with something owed on it.
#[derive(Clone, Debug, PartialEq)]
pub struct Behind {
    /// The stream.
    pub stream: Cover,
    /// The highest head told of: the sequence its next event gets. 0 where
    /// none was, on a stream a call held.
    pub head: u64,
    /// The failure this attempt follows; none on a first attempt.
    pub hold: Option<Hold>,
}

/// Why a stream was held.
#[derive(Clone, Debug, PartialEq)]
pub struct Hold {
    /// How many attempts in a row have failed.
    pub failures: u32,
    /// The last one's error.
    pub error: CodedError,
    /// Whether the store says the stream is stuck, as
    /// [`Outcome::Held`] answered it.
    pub marked: bool,
}

/// Where a step left its stream.
#[derive(Clone, Debug, PartialEq)]
pub enum Outcome {
    /// The component's position is this sequence, and nothing holds the
    /// stream. If it was told of a higher head, the stream takes another
    /// turn.
    At(u64),
    /// A failure that may pass: tried again once `after` has passed.
    Held {
        after: Duration,
        error: CodedError,
        /// Whether the store says the stream is stuck.
        marked: bool,
    },
    /// Stopped until something else releases it, and forgotten here: the
    /// release tells of the stream again.
    Parked,
}

/// One call, as the step is given it.
#[derive(Debug)]
pub struct Asked<Req> {
    /// The stream it was made to.
    pub stream: Cover,
    /// What it asks.
    pub request: Req,
    /// Whether the caller may still cancel it.
    pub cancellation: Cancellation,
}

/// Whether a call is still cancelled by its caller leaving.
#[derive(Clone, Debug, Default)]
pub struct Cancellation {
    closed: Arc<AtomicBool>,
}

impl Cancellation {
    /// The write begins: from here on a caller that leaves does not stop the
    /// step. Called before the write is first polled.
    pub fn close(&self) {
        self.closed.store(true, Ordering::Release);
    }

    fn is_closed(&self) -> bool {
        self.closed.load(Ordering::Acquire)
    }
}

/// What a call came to.
#[derive(Debug)]
pub struct Answered<Resp> {
    /// What its caller is told.
    pub answer: Result<Resp, CodedError>,
    /// Where it left its stream.
    pub outcome: Outcome,
}

/// How much a component does, and keeps waiting.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Limits {
    /// The streams it works on at once, each on an instance task.
    pub instances: NonZeroUsize,
    /// The calls accepted and not yet started.
    pub waiting: NonZeroUsize,
}

/// Start the component `name` (its registered name, what a refusal names):
/// its dispatcher and its instances handed to `spawn`, told of the streams
/// `events` is told of, its holds and its calls' deadlines timed on `time`.
///
/// `time` has to pass: on one whose sleeps end at once
/// ([`Inert`](angzarr_ports::time::Inert)) every deadline has passed and
/// every hold is over as soon as it is made.
pub fn start<S: Step>(
    name: &str,
    step: Arc<S>,
    events: Follower,
    limits: Limits,
    spawn: &dyn Spawn,
    time: Arc<dyn Time>,
) -> Running<S::Request, S::Response> {
    let (inbox, asked) = mpsc::unbounded();
    let (notes, noted) = mpsc::unbounded();
    let (end, ended) = oneshot::channel();
    let lost = Arc::new(AtomicUsize::new(0));
    let mut instances = Vec::with_capacity(limits.instances.get());
    for place in 0..limits.instances.get() {
        let (give, given) = mpsc::unbounded();
        instances.push(give);
        let instance = Instance::new(place, Arc::clone(&step), notes.clone(), time.clone());
        spawn.spawn(Box::pin(instance.run(given)));
    }
    let dispatcher = Dispatcher::new(asked, noted, events, instances, time.clone(), lost.clone());
    spawn.spawn(Box::pin(dispatcher.run(end)));
    Running {
        reach: Arc::new(Reach::new(name, inbox, limits.waiting, time)),
        ended,
        lost,
    }
}

/// A started component: its clients and its stop. Dropped, it stops the
/// component as [`Running::stop`] does, with nobody told how it ended.
pub struct Running<Req, Resp> {
    reach: Arc<Reach<Req, Resp>>,
    ended: oneshot::Receiver<Stopped>,
    lost: Arc<AtomicUsize>,
}

impl<Req: MaybeSend + 'static, Resp: MaybeSend + 'static> Running<Req, Resp> {
    /// A client of the component; cheap to clone.
    pub fn client(&self) -> LocalClient<Req, Resp> {
        LocalClient::new(Arc::clone(&self.reach))
    }

    /// How many of its tasks the host's executor has dropped before their
    /// end: each is an instance fewer, and none is started in its place.
    pub fn lost(&self) -> usize {
        self.lost.load(Ordering::Acquire)
    }

    /// Stop it: a call made after this one is refused
    /// (`ANGZARR_REASON_COMPONENT_STOPPED`), whether or not the future is
    /// awaited. The future ends once every accepted call is answered, a book
    /// being handed is finished, and the tasks are over.
    pub fn stop(mut self) -> BoxFuture<'static, Stopped> {
        self.reach.close();
        Box::pin(async move {
            let ended = (&mut self.ended).await;
            // The dispatcher tells its end however it ends, dropped included.
            ended.unwrap_or_else(|_| Stopped {
                unhandled: Vec::new(),
                lost: self.lost(),
            })
        })
    }
}

impl<Req, Resp> Drop for Running<Req, Resp> {
    fn drop(&mut self) {
        self.reach.close();
    }
}

/// How a component stopped.
#[derive(Clone, Debug, PartialEq)]
pub struct Stopped {
    /// The streams it still owed something, in no order: told of and not
    /// read to their head, or held, with why.
    pub unhandled: Vec<Behind>,
    /// How many of its tasks the host's executor dropped before their end.
    pub lost: usize,
}

#[cfg(test)]
#[path = "local_pool.test.rs"]
mod local_pool;

#[cfg(test)]
#[path = "component_fixture.test.rs"]
mod fixture;

#[cfg(test)]
#[path = "component.test.rs"]
mod tests;

#[cfg(target_arch = "wasm32")]
#[path = "component_wasm.test.rs"]
mod wasm_contract;

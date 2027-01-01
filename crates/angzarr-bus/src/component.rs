//! A component on tasks of its own, reached only through a client.
//!
//! [`start`] puts a component (an event handler's hub) on
//! one dispatcher task and [`Limits::instances`] instance tasks, all handed
//! to the host's [`Spawn`] then and none after. The component's own code is
//! its [`Step`]. The dispatcher owns what waits, stream by stream, and gives
//! each free instance the next thing to do; an instance does it, from the
//! read to the write.
//!
//! Two things reach a component:
//!
//! - **A notice**: a stream is to be looked at ([`Touched`]), because it was
//!   written or for a reason of its own (a broker's message, a person's request),
//!   through [`Notices`]. If the component wants the stream ([`Step::wants`]), it waits
//!   for nothing and is never refused: the component is told of the notice, with
//!   the events it brought ([`Step::told`]), the notices of one stream merge
//!   into one entry at the highest head, and the component's own [`Step::hand`]
//!   hands the events from its position on.
//! - **A call**: a request that wants an answer, through a [`LocalClient`].
//!   One that can start at once does, whatever waits elsewhere. Of the others
//!   at most [`Limits::waiting`] wait; one more the dispatcher answers
//!   `ANGZARR_REASON_COMPONENT_BUSY` as it takes it in.
//!
//! What holds for both:
//!
//! - **One stream, one thing at a time.** Its calls run in the order they
//!   were made and share their turns with its notices, so a call and the
//!   notice of the same events never run side by side. Two streams run at
//!   once, up to the instances.
//! - **The step says where the stream ends.** [`Outcome::At`] says how far the
//!   stream goes; the head told of does not, for a teller may not know it. A
//!   notice that brings no event ([`Touched::at`]) says so: its stream is to be
//!   looked at in the store ([`Behind::look`]). A stream told of while an
//!   instance has it always gets one more turn, which may find nothing: what it
//!   was told for may have come after the step last looked.
//! - **What a stream was told of stays owed.** A call tells of its stream as a
//!   notice does ([`Step::owes`]). A step is given the highest head told of,
//!   with a call as with a book ([`Asked::head`], [`Behind::head`]), and its
//!   outcome answers for that head. A call that ends short of it says so, or
//!   has no outcome.
//! - **Calls first, then the longest waiting.** A stream with a call waiting
//!   goes before every stream with books alone, and calls go in the order
//!   they were made: one waits for the turns in hand and the calls before it,
//!   not for the streams that are behind. Of those, one with more to do goes
//!   to the back, so a long gap, read book by book, keeps no other out.
//!   The accepted cost: a host that never stops calling, with a call always
//!   waiting, keeps the streams that only wait waiting for as long.
//! - **A hold waits alone.** [`Outcome::Held`] frees the instance and keeps
//!   the stream's entry until the delay has passed, on a sleep of its own
//!   made then on the host's [`Time`]; other streams go on. A call to a held
//!   stream is tried at once and told of the hold ([`Asked::hold`]).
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
//!   finish, starts no other, and names what is left ([`Stopped`]). A host
//!   that waits no longer cuts the steps off ([`Running::cut`]).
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
//! Its user is the hub ([`event_hub`](crate::event_hub)), whose notices and
//! synchronous calls to a projector share one component.

mod dispatcher;
mod holds;
mod instance;
mod lanes;
mod local;
mod rounds;

use std::future::Future;
use std::num::NonZeroUsize;
use std::ops::Range;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use angzarr_ports::{BoxFuture, MaybeSend, MaybeSync, SignedDuration, Spawn, Time, Touched};
use angzarr_proto::v1::Cover;
use angzarr_proto::CodedError;
use futures_channel::{mpsc, oneshot};

pub use angzarr_proto::Deadline;
pub use local::LocalClient;
pub use rounds::{More, Opening};

use crate::StopHandle;
use dispatcher::{Dispatcher, Parts};
use instance::Instance;
use local::Reach;

/// What a component does with what waits for it. Its instances share it. A
/// future of either method is one whole step: load, business code, write.
///
/// A step never awaits a call that can come back to its own component: not to
/// itself, not through another. It has its stream and its instance while it
/// waits, so a call to that stream, or to any with every instance waiting so,
/// is never started, and neither ends; with no deadline that is for ever, and
/// a stop waits for them. A handler that wants something of a component that
/// may call it answers with a message instead.
pub trait Step: MaybeSend + MaybeSync + 'static {
    /// What a call asks: owned, it moves to the instance. A component that
    /// takes no calls names [`Infallible`](std::convert::Infallible).
    type Request: MaybeSend + 'static;
    /// What a call is answered.
    type Response: MaybeSend + 'static;

    /// Whether the component reads `stream`: asked of every stream it is told
    /// of, on the way in. One it does not want takes no turn, no room and no
    /// place in what a stop leaves. A component that is only called answers
    /// false. It is asked on the dispatcher's task, so it looks at nothing but
    /// the stream's name; should it panic, the stream is taken as wanted.
    fn wants(&self, stream: &Cover) -> bool;

    /// `touched`, a stream it wants, was told of, with the events it brought:
    /// to be kept, if at all, before the turn that this owes the stream. Called
    /// on the dispatcher's task, so it waits for nothing.
    fn told(&self, touched: &Touched) {
        let _ = touched;
    }

    /// Whether `touched`, told of on a stream that is held ([`Outcome::Held`]), has it given
    /// a turn at once: what holds it does not hold what was told of just now. By default it
    /// waits for its delay with what was there before. Asked beside [`Step::told`].
    fn ends_hold(&self, touched: &Touched) -> bool {
        let _ = touched;
        false
    }

    /// Hand one book of the stream `behind` names, from the component's
    /// position on. A stream with nothing past the position is left where it
    /// is: a stream is told of again at a head it was told of before.
    fn hand(&self, behind: Behind) -> BoxFuture<'_, Outcome>;

    /// Answer a call. Dropping the future cancels it (see
    /// [`Asked::cancellation`]).
    fn call(&self, asked: Asked<Self::Request>) -> BoxFuture<'_, Answered<Self::Response>>;

    /// The head that a call with `request` tells its stream of, as a notice
    /// would: what it asked for is owed though its caller leaves or its step
    /// panics. None, it tells nothing: a component that is only called.
    fn owes(&self, request: &Self::Request) -> Option<u64> {
        let _ = request;
        None
    }

    /// What `request`, a call that waited while a step came to
    /// [`Outcome::Stopped`], is answered by that step; none, it has a step of
    /// its own.
    fn stopped(
        &self,
        request: &Self::Request,
        let_go: &Range<u64>,
        error: &CodedError,
    ) -> Option<Self::Response> {
        let _ = (request, let_go, error);
        None
    }

    /// A step on `stream` came to [`Outcome::Stopped`] and let go of `let_go`:
    /// the component keeps none of those events, which nobody is told of again.
    /// Whether something it keeps beside its calls still waits for a step there;
    /// that was kept before the component was told of the stream for it.
    fn awaited(&self, stream: &Cover, let_go: &Range<u64>) -> bool {
        let _ = (stream, let_go);
        false
    }
}

/// A stream with something owed on it.
#[derive(Clone, Debug, PartialEq)]
pub struct Behind {
    /// The stream.
    pub stream: Cover,
    /// The highest head told of: the sequence its next event gets. It says no
    /// more than that there is something to look for: what is there is what the
    /// step reads.
    pub head: u64,
    /// One of those who told of it knew of no event: only the store says
    /// whether there is one, at the head or past it.
    pub look: bool,
    /// One of them could not even say how far the stream goes, and told of head 0: a save
    /// whose outcome nobody knows. The stream is looked at, whatever was let go of it.
    pub unknown: bool,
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
}

/// Where a step left its stream.
#[derive(Clone, Debug, PartialEq)]
pub enum Outcome {
    /// The component's position is `next`, and nothing holds the stream.
    At {
        next: u64,
        /// How far the stream goes, as far as the step was told or read: past
        /// `next`, something was left, and the stream takes another turn.
        end: u64,
    },
    /// A failure that may pass: the stream is tried again once `after` has passed, up to
    /// where it is owed. Where nobody told of it, as after a call that owes
    /// nothing ([`Step::owes`]), the store is looked at for what it has ([`Behind::look`]).
    Held {
        after: SignedDuration,
        error: CodedError,
    },
    /// Forgotten here until something tells of the stream again.
    Parked,
    /// Forgotten the same way, for `error`, by a step that let go of the stream's
    /// events `let_go`, the component's position the first of them: what was told
    /// of those while it ran is told of nothing new, and starts no other step,
    /// unless something waits for one ([`Step::awaited`]). A look asked for by one who
    /// knew of no event ([`Behind::unknown`]) does. A call that
    /// waited is asked about ([`Step::stopped`]).
    Stopped {
        let_go: Range<u64>,
        error: CodedError,
    },
}

/// One call, as the step is given it.
#[derive(Debug)]
pub struct Asked<Req> {
    /// The stream it was made to.
    pub stream: Cover,
    /// What it asks.
    pub request: Req,
    /// The highest head the stream was told of beside it; 0, of none.
    pub head: u64,
    /// As of [`Behind::look`].
    pub look: bool,
    /// The failure the stream is held by; none, it is not held.
    pub hold: Option<Hold>,
    /// When its caller stops waiting, as the component's own time counts what
    /// has passed ([`Time::steady`]), for a handler that has to be told
    /// ([`Asked::left`]): the caller's leaving cancels the call by itself.
    pub deadline: Option<Duration>,
    /// Whether the caller may still cancel it.
    pub cancellation: Cancellation,
}

impl<Req> Asked<Req> {
    /// The time left at `now`, what has passed on the component's own time
    /// ([`Time::steady`]), until its caller stops waiting: what the step gives
    /// a service it asks. No time once that has come; no bound where the caller
    /// set none.
    pub fn left(&self, now: Duration) -> Deadline {
        let left = self.deadline.map(|ends| ends.saturating_sub(now));
        left.map_or(Deadline::NONE, Deadline::within)
    }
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

    pub(crate) fn is_closed(&self) -> bool {
        self.closed.load(Ordering::Acquire)
    }
}

/// What a call came to.
#[derive(Debug)]
pub struct Answered<Resp> {
    /// What its caller is told.
    pub answer: Result<Resp, CodedError>,
    /// Where it left its stream; none, as it was: what was owed there is
    /// still owed, and a hold goes on to the same end.
    pub outcome: Option<Outcome>,
}

/// How much a component does, and keeps waiting.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Limits {
    /// The streams it works on at once, each on an instance task.
    pub instances: NonZeroUsize,
    /// The calls accepted that could not start at once and still wait. 0: a
    /// call starts at once or is refused.
    pub waiting: usize,
}

/// Start the component `name` (its registered name, what a refusal names):
/// its dispatcher and its instances handed to `spawn`, its holds and its calls' deadlines timed on `time`.
///
/// `time` has to pass: on one whose sleeps end at once
/// ([`Inert`](angzarr_ports::time::Inert)) every deadline has passed and
/// every hold is over as soon as it is made.
pub fn start<S: Step>(
    name: &str,
    step: Arc<S>,
    limits: Limits,
    spawn: &dyn Spawn,
    time: Arc<dyn Time>,
) -> Running<S::Request, S::Response> {
    let (inbox, asked) = mpsc::unbounded();
    let (notes, noted) = mpsc::unbounded();
    let (end, ended) = oneshot::channel();
    let lost = Arc::new(AtomicUsize::new(0));
    let (cut, cut_off) = crate::stop();
    let mut instances = Vec::with_capacity(limits.instances.get());
    for place in 0..limits.instances.get() {
        let (give, given) = mpsc::unbounded();
        instances.push(give);
        let until = (time.clone(), cut_off.clone());
        let instance = Instance::new(place, Arc::clone(&step), notes.clone(), until);
        spawn.spawn(Box::pin(instance.run(given)));
    }
    let parts = Parts {
        component: name.to_string(),
        step,
        waiting: limits.waiting,
        time: Arc::clone(&time),
        lost: Arc::clone(&lost),
    };
    let dispatcher = Dispatcher::new(parts, asked, noted, instances);
    spawn.spawn(Box::pin(dispatcher.run(end)));
    Running {
        reach: Arc::new(Reach::new(name, inbox, time)),
        ended,
        lost,
        cut,
    }
}

/// A started component: its clients and its stop. Dropped, it stops the
/// component as [`Running::stop`] does, with nobody told how it ended.
pub struct Running<Req, Resp> {
    reach: Arc<Reach<Req, Resp>>,
    ended: oneshot::Receiver<Stopped>,
    lost: Arc<AtomicUsize>,
    /// Cuts off its steps.
    cut: StopHandle,
}

impl<Req: MaybeSend + 'static, Resp: MaybeSend + 'static> Running<Req, Resp> {
    /// A client of the component; cheap to clone.
    pub fn client(&self) -> LocalClient<Req, Resp> {
        LocalClient::new(Arc::clone(&self.reach))
    }

    /// A handle that tells this component, and no other, of a stream; cheap
    /// to clone.
    pub fn notices(&self) -> Notices<Req, Resp> {
        Notices {
            reach: Arc::clone(&self.reach),
        }
    }

    /// What tells this component of many streams, no more of them at once than it
    /// is to have waiting.
    pub fn opening(&self) -> Opening<Req, Resp> {
        Opening::new(Arc::clone(&self.reach), Arc::clone(&self.lost))
    }

    /// How many of its tasks the host's executor has dropped before their
    /// end: each is an instance fewer, and none is started in its place.
    pub fn lost(&self) -> usize {
        self.lost.load(Ordering::Acquire)
    }

    /// Wait until it owes nothing: nothing waits, runs or is held, and no
    /// [`Opening`] has more to tell. It answers
    /// a number that grows with whatever the component does or is told of, so
    /// one that is the same at a second asking says that nothing happened
    /// between. At once, with 0, for a component that stops.
    pub fn quiet(&self) -> impl Future<Output = u64> + MaybeSend + 'static {
        let (ask, answered) = oneshot::channel();
        // Refused once the component stops: then it is not waited for.
        self.reach.quiet(ask);
        async move { answered.await.unwrap_or(0) }
    }

    /// What ends its steps where they are, for a host whose time for a stop is
    /// up. Fired, a step that runs is dropped, its write begun or not, and any
    /// that would begin is dropped too: what each was given is owed as before,
    /// and its caller is answered `ANGZARR_REASON_COMPONENT_STOPPED`.
    pub fn cut(&self) -> StopHandle {
        self.cut.clone()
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

/// What `step` comes to; none, it panicked. For a step that has something of
/// its own to do about its business code's panic ([`start`] says what is done
/// about one that has not).
pub(crate) async fn unless_panicked<T>(step: BoxFuture<'_, T>) -> Option<T> {
    instance::ran(step, |_| false).await.ok()
}

/// Tells one component of streams ([`Running::notices`]).
pub struct Notices<Req, Resp> {
    reach: Arc<Reach<Req, Resp>>,
}

impl<Req, Resp> Clone for Notices<Req, Resp> {
    fn clone(&self) -> Self {
        Notices {
            reach: Arc::clone(&self.reach),
        }
    }
}

impl<Req, Resp> Notices<Req, Resp> {
    /// `touched` is to be looked at, as if a commit had written it: it is
    /// merged into the stream's one entry and never refused for room. A head
    /// that is not known may be any that is far enough. The stream is named
    /// as the commits and the callers name it ([`LocalClient::call`]).
    ///
    /// # Errors
    ///
    /// `touched` itself, once the component stops: it is still the teller's.
    pub fn tell(&self, touched: Touched) -> Result<(), Box<Touched>> {
        self.reach.tell(touched)
    }
}

/// How a component stopped.
pub struct Stopped {
    /// The streams it still owed something, in no order: told of and not
    /// read to their head, or held, with why.
    pub unhandled: Vec<Behind>,
    /// How many of its tasks the host's executor dropped before their end.
    pub lost: usize,
}

#[cfg(test)]
#[path = "local_pool.test.rs"]
pub(crate) mod local_pool;

#[cfg(test)]
#[path = "component_fixture.test.rs"]
pub(crate) mod fixture;

#[cfg(test)]
#[path = "component.test.rs"]
mod tests;

#[cfg(test)]
#[path = "component_threads.test.rs"]
pub(crate) mod threads;

#[cfg(target_arch = "wasm32")]
#[path = "component_wasm.test.rs"]
mod wasm_contract;

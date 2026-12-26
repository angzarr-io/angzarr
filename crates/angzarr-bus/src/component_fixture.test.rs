//! A component whose every step the test controls, and the host's time and
//! executor it is started with.
//!
//! - [`Gated`]: each call waits on a gate the test opens, and what started,
//!   finished or was dropped unfinished is recorded: so a test sees which
//!   instance ran what, and when. Each book comes to what the test scripted.
//! - [`ManualTime`]: the host's [`Time`], moved only by the test.
//! - [`Rig`]: the three together, with the signal that tells of streams.

use angzarr_proto::time::TimeLimit;
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::future::Future;
use std::num::NonZeroUsize;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Waker};
use std::time::Duration;

use angzarr_ports::{BoxFuture, CommitSignal, Time, Touched, UnixTime};
use angzarr_proto::google::rpc::Code;
use angzarr_proto::v1::{Cover, Uuid};
use angzarr_proto::CodedError;

use super::local_pool::{locked, LocalPool, Watched};
use super::{
    start, Answered, Asked, Behind, Deadline, Hold, Limits, LocalClient, Outcome, Running, Step,
};

/// The component's registered name, as a refusal names it.
pub(crate) const COMPONENT: &str = "projector-ledger-balances";

/// The ledger stream of root `root`.
pub(crate) fn ledger(root: u8) -> Cover {
    Cover {
        aggregate: "ledger".to_string(),
        root: Some(Uuid::from_bytes([root; 16])),
        edition: None,
    }
}

/// A failure that may pass.
pub(crate) fn unreachable_target() -> CodedError {
    CodedError::new(Code::Unavailable, "target-away", [])
}

/// Held with [`unreachable_target`] for `after`.
pub(crate) fn held(after: Duration) -> Outcome {
    Outcome::Held {
        after: TimeLimit::from(after).into(),
        error: unreachable_target(),
    }
}

/// Read to the end, at `next`.
pub(crate) fn ended(next: u64) -> Outcome {
    Outcome::At { next, end: next }
}

/// At `next`, with more past it, up to `end`.
pub(crate) fn more(next: u64, end: u64) -> Outcome {
    Outcome::At { next, end }
}

/// `count` as a limit.
pub(crate) fn some(count: usize) -> NonZeroUsize {
    NonZeroUsize::new(count).expect("a limit is at least one")
}

/// What a book comes to.
pub(crate) enum Book {
    Comes(Outcome),
    Panics,
    /// It waits on this gate, then comes to the head it was given.
    Waits(u32),
}

/// What [`Gated`] saw, in order.
#[derive(Default)]
struct Seen {
    started: Vec<u32>,
    finished: Vec<u32>,
    dropped: Vec<u32>,
    handed: Vec<Behind>,
    asked: Vec<(Option<Hold>, Option<Duration>)>,
}

/// A gate: open, or the waker of the step waiting on it.
#[derive(Default)]
struct Gate {
    open: bool,
    waiting: Option<Waker>,
}

/// A component that answers each request with its id, once the test opens
/// that request's gate, and leaves its stream as it was; and that reads each
/// book to its head, which is its end, unless a test scripted otherwise.
#[derive(Default)]
pub(crate) struct Gated {
    seen: Mutex<Seen>,
    gates: Mutex<BTreeMap<u32, Gate>>,
    writing: Mutex<BTreeSet<u32>>,
    panicking: Mutex<BTreeSet<u32>>,
    panicking_dropped: Mutex<BTreeSet<u32>>,
    unwanted: Mutex<Vec<Cover>>,
    panicking_asked: AtomicBool,
    leaving: Mutex<BTreeMap<u32, Outcome>>,
    books: Mutex<VecDeque<Book>>,
}

impl Gated {
    /// The requests started, in the order they started.
    pub(crate) fn started(&self) -> Vec<u32> {
        locked(&self.seen).started.clone()
    }

    /// The requests answered, in the order they finished.
    pub(crate) fn finished(&self) -> Vec<u32> {
        locked(&self.seen).finished.clone()
    }

    /// The requests whose step was dropped before it finished.
    pub(crate) fn dropped(&self) -> Vec<u32> {
        locked(&self.seen).dropped.clone()
    }

    /// The books handed, in order: each stream and head.
    pub(crate) fn handed(&self) -> Vec<(Cover, u64)> {
        let seen = locked(&self.seen);
        let books = seen.handed.iter();
        books.map(|b| (b.stream.clone(), b.head)).collect()
    }

    /// The last book handed, whole.
    pub(crate) fn last_handed(&self) -> Behind {
        let seen = locked(&self.seen);
        seen.handed.last().cloned().expect("a book was handed")
    }

    /// Request `id` begins its write as it starts, before its gate.
    pub(crate) fn writes(&self, id: u32) {
        locked(&self.writing).insert(id);
    }

    /// Request `id` panics once its gate is open.
    pub(crate) fn panics(&self, id: u32) {
        locked(&self.panicking).insert(id);
    }

    /// Request `id` panics if it is dropped unfinished.
    pub(crate) fn panics_dropped(&self, id: u32) {
        locked(&self.panicking_dropped).insert(id);
    }

    /// The component does not read `stream`.
    pub(crate) fn unwanted(&self, stream: Cover) {
        locked(&self.unwanted).push(stream);
    }

    /// The component panics when asked whether it reads a stream.
    pub(crate) fn panics_when_asked(&self) {
        self.panicking_asked.store(true, Ordering::SeqCst);
    }

    /// The hold and the deadline the last call was given.
    pub(crate) fn last_asked(&self) -> (Option<Hold>, Option<Duration>) {
        let seen = locked(&self.seen);
        seen.asked.last().cloned().expect("a call was started")
    }

    /// Request `id` leaves its stream so.
    pub(crate) fn leaves(&self, id: u32, outcome: Outcome) {
        locked(&self.leaving).insert(id, outcome);
    }

    /// The next book not scripted yet comes to this.
    pub(crate) fn book(&self, book: Book) {
        locked(&self.books).push_back(book);
    }

    /// Let what waits on gate `id` finish.
    pub(crate) fn open(&self, id: u32) {
        let waiting = {
            let mut gates = locked(&self.gates);
            let gate = gates.entry(id).or_default();
            gate.open = true;
            gate.waiting.take()
        };
        waiting.into_iter().for_each(Waker::wake);
    }

    /// Ready once gate `id` is open.
    async fn passed(&self, id: u32) {
        std::future::poll_fn(|cx| {
            let mut gates = locked(&self.gates);
            let gate = gates.entry(id).or_default();
            if gate.open {
                return Poll::Ready(());
            }
            gate.waiting = Some(cx.waker().clone());
            Poll::Pending
        })
        .await;
    }
}

/// Records request `id` as dropped unless it finished first.
struct Unfinished<'a> {
    gated: &'a Gated,
    id: u32,
    done: bool,
}

impl Drop for Unfinished<'_> {
    fn drop(&mut self) {
        if self.done {
            return;
        }
        locked(&self.gated.seen).dropped.push(self.id);
        let panics = locked(&self.gated.panicking_dropped).contains(&self.id);
        assert!(
            !panics,
            "the test's own: a step that panics as it is dropped"
        );
    }
}

impl Step for Gated {
    type Request = u32;
    type Response = u32;

    fn wants(&self, stream: &Cover) -> bool {
        let panics = self.panicking_asked.load(Ordering::SeqCst);
        assert!(
            !panics,
            "the test's own: a component that panics when asked"
        );
        !locked(&self.unwanted).contains(stream)
    }

    fn hand(&self, behind: Behind) -> BoxFuture<'_, Outcome> {
        Box::pin(async move {
            let head = behind.head;
            locked(&self.seen).handed.push(behind);
            let book = locked(&self.books).pop_front();
            match book {
                None => ended(head),
                Some(Book::Comes(outcome)) => outcome,
                Some(Book::Panics) => panic!("the test's own: a step that panics on a book"),
                Some(Book::Waits(gate)) => {
                    self.passed(gate).await;
                    ended(head)
                }
            }
        })
    }

    /// A call that is to leave its stream somewhere tells of it.
    fn owes(&self, id: &u32) -> Option<u64> {
        locked(&self.leaving).contains_key(id).then_some(0)
    }

    fn call(&self, asked: Asked<u32>) -> BoxFuture<'_, Answered<u32>> {
        Box::pin(async move {
            let id = asked.request;
            {
                let mut seen = locked(&self.seen);
                seen.started.push(id);
                seen.asked.push((asked.hold, asked.deadline));
            }
            let mut guard = Unfinished {
                gated: self,
                id,
                done: false,
            };
            if locked(&self.writing).contains(&id) {
                asked.cancellation.close();
            }
            self.passed(id).await;
            let panics = locked(&self.panicking).contains(&id);
            assert!(!panics, "the test's own: a step that panics on a call");
            guard.done = true;
            locked(&self.seen).finished.push(id);
            let outcome = locked(&self.leaving).remove(&id);
            Answered {
                answer: Ok(id),
                outcome,
            }
        })
    }
}

/// The host's time in a test: it stands still until the test moves it, and
/// a sleep ends when it has moved that far since the sleep was made.
#[derive(Default)]
pub(crate) struct ManualTime {
    state: Mutex<Moved>,
}

#[derive(Default)]
struct Moved {
    /// How far it has moved: what a sleep is measured on.
    passed: Duration,
    /// What the wall clock was set back by.
    set_back: Duration,
    asked: Vec<Duration>,
    waiting: Vec<Waker>,
}

/// Where the clock stands when a test starts, so that it can be set back.
const START: Duration = Duration::from_secs(1_000_000);

impl ManualTime {
    /// The spans slept for, in order.
    pub(crate) fn asked(&self) -> Vec<Duration> {
        locked(&self.state).asked.clone()
    }

    /// Time passes.
    pub(crate) fn pass(&self, span: Duration) {
        let waiting = {
            let mut state = locked(&self.state);
            state.passed += span;
            std::mem::take(&mut state.waiting)
        };
        waiting.into_iter().for_each(Waker::wake);
    }

    /// The wall clock is set back, as an operator or NTP sets it; what sleeps
    /// sleeps on.
    pub(crate) fn set_back(&self, span: Duration) {
        locked(&self.state).set_back += span;
    }
}

impl Time for ManualTime {
    fn sleep(&self, after: Duration) -> BoxFuture<'_, ()> {
        let ends = {
            let mut state = locked(&self.state);
            state.asked.push(after);
            state.passed.saturating_add(after)
        };
        Box::pin(std::future::poll_fn(move |cx| {
            let mut state = locked(&self.state);
            if state.passed >= ends {
                return Poll::Ready(());
            }
            state.waiting.push(cx.waker().clone());
            Poll::Pending
        }))
    }

    fn now(&self) -> UnixTime {
        let state = locked(&self.state);
        UnixTime::from_since_epoch(START + state.passed - state.set_back)
    }

    fn steady(&self) -> Duration {
        locked(&self.state).passed
    }

    fn draw(&self) -> f64 {
        0.5
    }
}

/// [`Gated`] on tasks of its own, on a pool the test runs.
pub(crate) struct Rig {
    pub(crate) pool: LocalPool,
    pub(crate) gated: Arc<Gated>,
    pub(crate) time: Arc<ManualTime>,
    pub(crate) commits: CommitSignal,
    pub(crate) client: LocalClient<u32, u32>,
}

/// The dispatcher's number among the pool's tasks, with `instances`
/// instances numbered before it.
pub(crate) fn dispatcher(instances: usize) -> usize {
    instances
}

impl Rig {
    /// Started with room for `waiting` calls, on `instances` instances.
    pub(crate) fn new(waiting: usize, instances: usize) -> (Running<u32, u32>, Rig) {
        let pool = LocalPool::new();
        let gated = Arc::new(Gated::default());
        let time = Arc::new(ManualTime::default());
        let commits = CommitSignal::new();
        let limits = Limits {
            instances: some(instances),
            waiting,
        };
        let spawn = pool.spawner();
        let (step, events) = (gated.clone(), commits.follow());
        let running = start(COMPONENT, step, events, limits, &*spawn, time.clone());
        let client = running.client();
        let rig = Rig {
            pool,
            gated,
            time,
            commits,
            client,
        };
        (running, rig)
    }

    /// Request `id` made to the ledger of `root`, with no deadline, by a
    /// task that waits for its answer.
    pub(crate) fn ask(&self, root: u8, id: u32) -> Watched<Result<u32, CodedError>> {
        let call = self.client.call(ledger(root), id, Deadline::NONE);
        self.pool.spawn_watched(call)
    }

    /// A commit that left the ledger of `root` at `head`.
    pub(crate) fn wrote(&self, root: u8, head: u64) {
        let stream = ledger(root);
        self.commits.wrote(&[Touched::at(stream, head)]);
    }

    pub(crate) fn run(&mut self) {
        self.pool.run_until_stalled();
    }
}

/// Poll `call` once, with no waker to speak of: it is made, or refused, at
/// this poll.
pub(crate) fn poll_once<T>(call: &mut Pin<Box<dyn Future<Output = T> + Send>>) -> Poll<T> {
    call.as_mut().poll(&mut Context::from_waker(Waker::noop()))
}

/// `call`'s answer, which is ready at its first poll.
pub(crate) fn at_once<T>(mut call: Pin<Box<dyn Future<Output = T> + Send>>) -> T {
    match poll_once(&mut call) {
        Poll::Ready(answer) => answer,
        Poll::Pending => panic!("the call waits"),
    }
}

//! The component on a real executor of several threads, where the pool the
//! other tests run on takes no turn: its callers, its instances, its
//! dispatcher and the commits all run at once. What it asserts holds in any
//! order they fall in, so the verdict does not depend on the run.

use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use angzarr_ports::{BoxFuture, CommitSignal, Spawn, Time, Timestamp, Touched};
use angzarr_proto::v1::{AngzarrReason, Cover};
use angzarr_proto::CodedError;

use super::fixture::{held, ledger, some, COMPONENT};
use super::local_pool::locked;
use super::{start, Answered, Asked, Behind, Deadline, Limits, LocalClient, Outcome, Step};

const STREAMS: u32 = 11;
const CALLERS: u32 = 16;
const CALLS: u32 = 300;
/// The head every stream is written to in the end.
const HEAD: u64 = 60;
/// Longer than any step of the test: past it, somebody hangs.
const HANGS: Duration = Duration::from_secs(60);

pub(crate) struct Tokio;

impl Spawn for Tokio {
    fn spawn(&self, task: BoxFuture<'static, ()>) {
        tokio::spawn(task);
    }
}

impl Time for Tokio {
    fn sleep(&self, after: Duration) -> BoxFuture<'_, ()> {
        Box::pin(tokio::time::sleep(after))
    }

    fn now(&self) -> Timestamp {
        let since = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH);
        Timestamp::UNIX_EPOCH + since.expect("a clock past 1970")
    }

    fn steady(&self) -> Duration {
        static STARTED: std::sync::LazyLock<tokio::time::Instant> =
            std::sync::LazyLock::new(tokio::time::Instant::now);
        STARTED.elapsed()
    }

    fn draw(&self) -> f64 {
        0.5
    }
}

/// Handles each stream five events at a time, failing every seventh book, and
/// knows when two steps are on one stream.
#[derive(Default)]
struct Busy {
    on: Mutex<HashSet<Cover>>,
    twice: AtomicBool,
    positions: Mutex<HashMap<Cover, u64>>,
    books: AtomicU32,
    moved: CommitSignal,
}

/// A step's time on its stream, however it ends.
struct On<'a>(&'a Busy, Cover);

impl Drop for On<'_> {
    fn drop(&mut self) {
        locked(&self.0.on).remove(&self.1);
    }
}

impl Busy {
    fn on(&self, stream: &Cover) -> On<'_> {
        if !locked(&self.on).insert(stream.clone()) {
            self.twice.store(true, Ordering::SeqCst);
        }
        On(self, stream.clone())
    }

    /// Every stream is read to `HEAD`.
    async fn done(&self) {
        loop {
            // Armed before the look: a move after it resolves the wait.
            let moved = self.moved.wait();
            let at_head = |root| locked(&self.positions).get(&ledger(root)) == Some(&HEAD);
            if (0..STREAMS as u8).all(at_head) {
                return;
            }
            moved.await;
        }
    }
}

impl Step for Busy {
    type Request = u32;
    type Response = u32;

    fn wants(&self, _: &Cover) -> bool {
        true
    }

    fn hand(&self, behind: Behind) -> BoxFuture<'_, Outcome> {
        Box::pin(async move {
            let _on = self.on(&behind.stream);
            let book = self.books.fetch_add(1, Ordering::SeqCst);
            tokio::task::yield_now().await;
            if book.is_multiple_of(7) {
                return held(Duration::from_micros(300));
            }
            let next = {
                let mut positions = locked(&self.positions);
                let at = positions.entry(behind.stream).or_default();
                *at = (*at).max((*at + 5).min(behind.head));
                *at
            };
            self.moved.notify();
            let end = behind.head;
            Outcome::At { next, end }
        })
    }

    fn call(&self, asked: Asked<u32>) -> BoxFuture<'_, Answered<u32>> {
        Box::pin(async move {
            let _on = self.on(&asked.stream);
            let id = asked.request;
            tokio::task::yield_now().await;
            if id.is_multiple_of(3) {
                asked.cancellation.close();
            }
            tokio::time::sleep(Duration::from_micros(u64::from(id % 200))).await;
            let next = locked(&self.positions).get(&asked.stream).copied();
            let more = Outcome::At {
                next: next.unwrap_or(0),
                end: asked.head,
            };
            Answered {
                answer: Ok(id),
                outcome: id.is_multiple_of(2).then_some(more),
            }
        })
    }
}

/// One caller's calls, a quarter of them with a deadline that may pass, and
/// the commits it makes between them.
async fn caller(number: u32, client: LocalClient<u32, u32>, commits: CommitSignal) {
    for made in 0..CALLS {
        let id = number * CALLS + made;
        let stream = ledger((id % STREAMS) as u8);
        let head = HEAD * u64::from(made + 1) / u64::from(CALLS);
        commits.wrote(&[Touched::at(stream.clone(), head)]);
        let deadline = match id % 4 {
            0 => Deadline::within(Duration::from_micros(150)),
            _ => Deadline::NONE,
        };
        let answer = client.call(stream, id, deadline);
        let answer = tokio::time::timeout(HANGS, answer).await;
        assert_answered(id, answer.expect("a caller hangs"));
    }
}

/// `answer` is the one to call `id`, or says why there is none.
fn assert_answered(id: u32, answer: Result<u32, CodedError>) {
    let refusals = [AngzarrReason::ComponentBusy, AngzarrReason::DeadlinePassed];
    match answer {
        Ok(answered) => assert_eq!(answered, id, "another's answer"),
        Err(error) => {
            let known = refusals.iter().any(|r| r.as_str_name() == error.key);
            assert!(known, "{error}");
        }
    }
}

/// Why: every rule of the component is one of order, and on one thread most
/// orders never happen. With all of it racing (calls, cancellations,
/// deadlines, failures, commits and the stop): never two steps on one stream,
/// every caller answered with its own answer or a reason, every stream read
/// to its head with no further commit, and a stop that ends.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn under_threads_no_stream_is_run_twice_and_nobody_is_forgotten() {
    for _ in 0..3 {
        let commits = CommitSignal::new();
        let step = Arc::new(Busy::default());
        let limits = Limits {
            instances: some(6),
            waiting: 12,
        };
        let (events, time) = (commits.follow(), Arc::new(Tokio));
        let running = start(COMPONENT, step.clone(), events, limits, &Tokio, time);
        let callers: Vec<_> = (0..CALLERS)
            .map(|number| tokio::spawn(caller(number, running.client(), commits.clone())))
            .collect();
        for caller in callers {
            caller.await.expect("every call was answered");
        }
        for root in 0..STREAMS as u8 {
            let stream = ledger(root);
            commits.wrote(&[Touched::at(stream, HEAD)]);
        }

        let done = tokio::time::timeout(HANGS, step.done()).await;
        done.expect("a stream never reached its head");
        let stopped = tokio::time::timeout(HANGS, running.stop()).await;

        let stopped = stopped.expect("the stop hangs");
        assert_eq!(stopped.lost, 0);
        assert!(!step.twice.load(Ordering::SeqCst), "two on one stream");
    }
}

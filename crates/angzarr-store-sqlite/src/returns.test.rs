//! The queue of connections on their way back, driven by its callers:
//! each return is held by the queue, not by whoever polled it last, so a
//! caller gone takes none with it; a caller waiting sleeps until a return
//! can go on; and a call waits only for what it let go of.

use std::future::Future;
use std::pin::{pin, Pin};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Wake, Waker};

use angzarr_ports::contract::main_stream;
use angzarr_ports::{CommitSignal, Follower, Touched};

use super::{HandOver, Returns};

/// How often a caller was woken.
#[derive(Default)]
struct Wakes(AtomicUsize);

impl Wake for Wakes {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        self.0.fetch_add(1, Ordering::SeqCst);
    }
}

impl Wakes {
    fn count(&self) -> usize {
        self.0.load(Ordering::SeqCst)
    }
}

/// A return that goes on only once opened, as one waits on its
/// connection's thread: it wakes whoever polled it last when opened.
#[derive(Clone, Default)]
struct Gate(Arc<Mutex<(bool, Option<Waker>)>>);

impl Gate {
    fn open(&self) {
        let waker = {
            let mut gate = self.0.lock().unwrap();
            gate.0 = true;
            gate.1.take()
        };
        if let Some(waker) = waker {
            waker.wake();
        }
    }

    /// The return through this gate, counting its completion on `done`.
    fn back(&self, done: &Arc<AtomicUsize>) -> impl Future<Output = ()> + Send + 'static {
        let gate = self.clone();
        let done = Arc::clone(done);
        std::future::poll_fn(move |cx| {
            let mut state = gate.0.lock().unwrap();
            if state.0 {
                done.fetch_add(1, Ordering::SeqCst);
                Poll::Ready(())
            } else {
                state.1 = Some(cx.waker().clone());
                Poll::Pending
            }
        })
    }
}

/// `future` polled once, by a caller counted on `wakes`.
fn poll_once<F: Future>(future: Pin<&mut F>, wakes: &Arc<Wakes>) -> Poll<F::Output> {
    let waker = Waker::from(Arc::clone(wakes));
    future.poll(&mut Context::from_waker(&waker))
}

/// Every return `returns` holds, driven by a caller counted on `wakes`
/// until none is left.
fn poll_all(returns: &Returns, wakes: &Arc<Wakes>) -> Poll<()> {
    let waker = Waker::from(Arc::clone(wakes));
    returns.poll_all(&mut Context::from_waker(&waker))
}

/// Why: a caller driving a return can be gone before the return is done
/// (its runtime ended with it). The return must stay queued for the next
/// caller to drive, not go with the first: a return dropped is a
/// connection lost for the store's life.
#[test]
fn a_return_outlives_the_caller_that_drove_it_and_the_next_finishes_it() {
    let returns = Returns::default();
    let gate = Gate::default();
    let done = Arc::new(AtomicUsize::new(0));
    returns.push(gate.back(&done), None);
    {
        let first = pin!(std::future::poll_fn(|cx| returns.poll_all(cx)));
        assert!(poll_once(first, &Arc::default()).is_pending());
    }
    gate.open();
    assert!(poll_all(&returns, &Arc::default()).is_ready());
    assert_eq!(done.load(Ordering::SeqCst), 1, "driven to its end once");
    assert_eq!(returns.pending().len(), 0, "nothing left queued");
}

/// Why: a caller waits for a return while the connection's thread works;
/// a wait that woke itself to look again would spin a core for as long as
/// a statement runs. It sleeps until the return can go on, then is woken.
#[test]
fn a_caller_waiting_on_a_return_sleeps_until_the_return_can_go_on() {
    let returns = Returns::default();
    let gate = Gate::default();
    let done = Arc::new(AtomicUsize::new(0));
    returns.push(gate.back(&done), None);
    let wakes = Arc::new(Wakes::default());
    assert!(poll_all(&returns, &wakes).is_pending());
    assert_eq!(wakes.count(), 0, "asleep while the return cannot go on");
    gate.open();
    assert_eq!(wakes.count(), 1, "woken once it can");
    assert!(poll_all(&returns, &wakes).is_ready());
}

/// Why: a connection's way back is a round trip to its thread (a ping).
/// Started as the connection is let go of, the thread answers while the
/// caller goes on, and the next taker finds it answered; left for the
/// next taker to start, every taker of a pool of one would wait out the
/// whole round trip. The return is polled once as it is queued, before
/// any caller drives it.
#[test]
fn a_return_is_started_as_it_is_queued() {
    let returns = Returns::default();
    let polled = Arc::new(AtomicUsize::new(0));
    let counted = Arc::clone(&polled);
    let never = std::future::poll_fn(move |_| {
        counted.fetch_add(1, Ordering::SeqCst);
        Poll::<()>::Pending
    });
    returns.push(never, None);
    assert_eq!(polled.load(Ordering::SeqCst), 1, "started on the spot");
    assert_eq!(returns.pending().len(), 1, "queued, not done");
}

/// Why: a return done in its first poll has nothing left for a caller to
/// drive; queued, it would wake every caller waiting for nothing.
#[test]
fn a_return_done_at_once_is_not_queued() {
    let returns = Returns::default();
    let wakes = Arc::new(Wakes::default());
    assert!(poll_all(&returns, &wakes).is_ready());
    returns.push(async {}, None);
    assert_eq!(returns.pending().len(), 0);
    assert_eq!(wakes.count(), 0, "no caller woken for it");
}

/// Why: a caller taking a connection puts back first every connection
/// whose way back can finish, so a pool's connections are not left held
/// on their way back while it has callers; and it waits on none of them
/// to do it: the one that cannot go on stays queued, and the caller is
/// not added to the waiting.
#[test]
fn driving_finishes_what_can_go_on_and_waits_on_nothing() {
    let returns = Returns::default();
    let (open, shut) = (Gate::default(), Gate::default());
    let done = Arc::new(AtomicUsize::new(0));
    returns.push(open.back(&done), None);
    returns.push(shut.back(&done), None);
    open.open();
    assert!(!returns.drive(), "one still on its way");
    assert_eq!(done.load(Ordering::SeqCst), 1, "the one that could, back");
    assert_eq!(returns.pending().len(), 1);
    shut.open();
    assert!(returns.drive());
    assert_eq!(done.load(Ordering::SeqCst), 2);
}

/// Why: a caller waiting for a connection may be waiting for one let go
/// of after it began, by a caller that will not drive it (its runtime
/// ended). The queueing wakes it, so it drives that return.
#[test]
fn a_return_queued_wakes_the_callers_driving_returns() {
    let returns = Returns::default();
    let wakes = Arc::new(Wakes::default());
    assert!(poll_all(&returns, &wakes).is_ready());
    assert_eq!(wakes.count(), 0);
    let gate = Gate::default();
    returns.push(gate.back(&Arc::default()), None);
    assert_eq!(wakes.count(), 1, "woken to drive it");
    gate.open();
}

/// A hand-over of one stream, and a follower of its signal.
fn owed() -> (HandOver, Follower) {
    let signal = CommitSignal::new();
    let follower = signal.follow();
    let touched = vec![Touched {
        stream: main_stream("tasks", 1).to_cover(),
        head: 1,
    }];
    (HandOver { signal, touched }, follower)
}

/// Whether `follower` has been told of anything it has not taken.
fn told(follower: &mut Follower) -> bool {
    poll_once(pin!(follower.next()), &Arc::default()).is_ready()
}

/// Why: a commit whose caller left is told as its connection's thread
/// answers, and other callers drive that connection's return meanwhile. A
/// caller's poll that put its own waker in place of the return's would take
/// the telling with it, and on a store then quiet nobody hears of the
/// commit. Not told while the return cannot go on either: the commit may
/// not have ended, and a follower that looks too soon finds nothing.
#[test]
fn what_a_return_owes_is_told_when_it_can_go_on_whoever_drove_it() {
    let returns = Returns::default();
    let gate = Gate::default();
    let (owed, mut follower) = owed();
    returns.push(gate.back(&Arc::default()), Some(owed));
    assert!(poll_all(&returns, &Arc::default()).is_pending());
    assert!(!told(&mut follower), "the commit may still be running");
    gate.open();
    assert!(told(&mut follower), "told by the wake, no caller driving");
}

/// Why: a thread that answers before the return first waits on it wakes
/// nobody: the return is done on the spot, and what it owes would be
/// dropped with it.
#[test]
fn what_a_return_done_at_once_owes_is_told() {
    let returns = Returns::default();
    let (owed, mut follower) = owed();
    returns.push(async {}, Some(owed));
    assert!(told(&mut follower));
}

/// Why: an answer can come as a caller polls the return, which then ends
/// in that poll with its wake never sent.
#[test]
fn what_a_return_ended_by_a_callers_poll_owes_is_told() {
    let returns = Returns::default();
    let (owed, mut follower) = owed();
    let mut polls = 0;
    let unwoken = std::future::poll_fn(move |_| {
        polls += 1;
        match polls {
            1 => Poll::Pending,
            _ => Poll::Ready(()),
        }
    });
    returns.push(unwoken, Some(owed));
    assert!(!told(&mut follower));
    assert!(returns.drive());
    assert!(told(&mut follower));
}

/// Why: a call that ran to its end answers at once. Waiting, as it ends,
/// for the connections it let go of to be back in their pools (a rollback
/// and a ping on each connection's thread) cost every call two round trips
/// to that thread, several times a read's own cost; the way back is the
/// next taker's to finish, or the close's. A return that cannot go on,
/// queued while the call ran, holds the call up not at all.
#[tokio::test]
async fn a_call_answers_without_waiting_for_any_connection_on_its_way_back() {
    use angzarr_ports::contract::{append, main_stream, page};
    use angzarr_ports::EventStore;

    use crate::sqlite::stall::{Point, Then};

    let path = crate::test_database::database();
    let (store, stall) = crate::test_database::open(&path).await.unwrap().stalled();
    let store = Arc::new(store);
    let stream = main_stream("tasks", 1);
    append(&*store, stream, 0, &[page(0, 1), page(1, 1)])
        .await
        .unwrap();
    let held = stall.arm(Point::Read, Then::Continue);
    let reader = Arc::clone(&store);
    let read = tokio::spawn(async move { reader.read(stream, 0, Some(2)).await });
    held.reached.notified().await;
    let stuck = Gate::default();
    let done = Arc::new(AtomicUsize::new(0));
    store
        .conn()
        .connections()
        .held()
        .returns
        .push(stuck.back(&done), None);
    held.release.notify_one();
    let answered = tokio::time::timeout(std::time::Duration::from_secs(10), read).await;
    stuck.open();
    let slice = answered
        .expect("the call answered while a return could not go on")
        .unwrap()
        .unwrap();
    assert_eq!(slice.pages.len(), 2);
    store.conn().connections().close().await;
}

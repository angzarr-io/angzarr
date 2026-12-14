//! The queue of connections on their way back, driven by its callers:
//! each return is held by the queue, not by whoever polled it last, so a
//! caller gone takes none with it; a caller waiting sleeps until a return
//! can go on; and a call waits only for what it let go of.

use std::future::Future;
use std::pin::{pin, Pin};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Wake, Waker};

use super::Returns;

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

/// Why: a caller driving a return can be gone before the return is done
/// (its runtime ended with it). The return must stay queued for the next
/// caller to drive, not go with the first: a return dropped is a
/// connection lost for the store's life.
#[test]
fn a_return_outlives_the_caller_that_drove_it_and_the_next_finishes_it() {
    let returns = Returns::default();
    let gate = Gate::default();
    let done = Arc::new(AtomicUsize::new(0));
    returns.push(gate.back(&done));
    {
        let first = pin!(returns.back(0..1));
        assert!(poll_once(first, &Arc::default()).is_pending());
    }
    gate.open();
    let next = Arc::new(Wakes::default());
    assert!(poll_once(pin!(returns.back(0..1)), &next).is_ready());
    assert_eq!(done.load(Ordering::SeqCst), 1, "driven to its end once");
    assert_eq!(returns.queue().pending.len(), 0, "nothing left queued");
}

/// Why: a caller waits for a return while the connection's thread works;
/// a wait that woke itself to look again would spin a core for as long as
/// a statement runs. It sleeps until the return can go on, then is woken.
#[test]
fn a_caller_waiting_on_a_return_sleeps_until_the_return_can_go_on() {
    let returns = Returns::default();
    let gate = Gate::default();
    let done = Arc::new(AtomicUsize::new(0));
    returns.push(gate.back(&done));
    let wakes = Arc::new(Wakes::default());
    let mut waiting = pin!(returns.back(0..1));
    assert!(poll_once(waiting.as_mut(), &wakes).is_pending());
    assert_eq!(wakes.count(), 0, "asleep while the return cannot go on");
    gate.open();
    assert_eq!(wakes.count(), 1, "woken once it can");
    assert!(poll_once(waiting.as_mut(), &wakes).is_ready());
}

/// Why: a call waits only for the connections it let go of. Another's,
/// still waiting on a long statement of a caller that gave up, would
/// otherwise hold up every call ending after it.
#[test]
fn a_call_waits_for_its_own_returns_only() {
    let returns = Returns::default();
    let stuck = Gate::default();
    let done = Arc::new(AtomicUsize::new(0));
    returns.push(stuck.back(&done));
    let from = returns.mark();
    let own = Gate::default();
    returns.push(own.back(&done));
    own.open();
    let to = returns.mark();
    assert!(poll_once(pin!(returns.back(from..to)), &Arc::default()).is_ready());
    assert_eq!(
        done.load(Ordering::SeqCst),
        1,
        "its own done, the other not"
    );
    assert_eq!(returns.queue().pending.len(), 1, "the other still queued");
}

/// Why: a caller waiting for a connection may be waiting for one let go
/// of after it began, by a caller that will not drive it (its runtime
/// ended). The queueing wakes it, so it drives that return.
#[test]
fn a_return_queued_wakes_the_callers_driving_returns() {
    let returns = Returns::default();
    let wakes = Arc::new(Wakes::default());
    let waker = Waker::from(Arc::clone(&wakes));
    let _ = returns.poll_within(&mut Context::from_waker(&waker), &(0..0));
    assert_eq!(wakes.count(), 0);
    returns.push(async {});
    assert_eq!(wakes.count(), 1, "woken to drive it");
}

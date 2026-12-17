//! What the tests share: books as a client sends them, the store the
//! kernel runs on in memory, and the timer and runner a retry test drives
//! the kernel or a bus with.

use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Wake, Waker};
use std::time::Duration;

use angzarr_embedded::markup::{self, DomainMessage};
use angzarr_embedded::testing::{MemoryStore, block_on_ready};
use angzarr_embedded::v1::{CommandBook, Cover, EventPage, Uuid};
use angzarr_embedded::{
    Aggregate, CommandBookExt as _, EventStore, OnRetryable, Sampled, StreamRef, Time, Timestamp,
};

/// The store the kernel runs on in these tests: angzarr-ports' in memory.
pub type Mem = MemoryStore;

/// The `n`th root.
pub fn root(n: u8) -> Uuid {
    Uuid::from_bytes([n; 16])
}

pub fn at(seconds: i64) -> Timestamp {
    Timestamp { seconds, nanos: 0 }
}

/// The stream of `D` at `root`.
pub fn cover_of(aggregate: &str, root: Uuid) -> Cover {
    Cover {
        aggregate: aggregate.to_string(),
        root: Some(root),
        edition: None,
    }
}

/// The id of command `n`, and so its correlation: the root of the buy-in
/// it starts (decision 14.136).
pub fn command_id(n: u8) -> Uuid {
    Uuid::from_bytes([0xc0 | n; 16])
}

/// `command` to the `D` stream at `root`, command `n`.
pub fn book<D: Aggregate, C: DomainMessage>(n: u8, root: Uuid, command: C) -> CommandBook {
    let cover = cover_of(D::NAME, root);
    CommandBook::command(cover, markup::pack_message(&command)).with_id(command_id(n))
}

/// What a call sampled at `n` seconds samples.
pub fn sampled(n: u8) -> Sampled {
    Sampled {
        now: at(i64::from(n)),
        command_id: Uuid::from_bytes([0x70 | n; 16]),
    }
}

/// The stored pages of the stream at `cover`; none when it has none.
pub fn pages(store: &Mem, cover: &Cover) -> Vec<EventPage> {
    let stream = StreamRef::try_from(cover).unwrap();
    block_on_ready(store.read(stream, 0, None)).unwrap().pages
}

/// Waits that end as soon as everything else ready has run (one yield),
/// each backoff kept: the kernel's and the bus's timer, so every retry
/// runs now and in order, and a bus's poll loop never starves its
/// deliveries.
#[derive(Default)]
pub struct Waits(Mutex<Vec<Duration>>);

/// Pending once, waking itself; then ready.
struct YieldOnce(bool);

impl Future for YieldOnce {
    type Output = ();

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        if self.0 {
            return Poll::Ready(());
        }
        self.0 = true;
        cx.waker().wake_by_ref();
        Poll::Pending
    }
}

impl Waits {
    pub fn waited(&self) -> Vec<Duration> {
        self.0.lock().unwrap().clone()
    }
}

impl Time for Waits {
    fn sleep(&self, backoff: Duration) -> Pin<Box<dyn Future<Output = ()> + Send + '_>> {
        self.0.lock().unwrap().push(backoff);
        Box::pin(YieldOnce(false))
    }

    fn draw(&self) -> f64 {
        0.0
    }

    fn now(&self) -> angzarr_embedded::UnixTime {
        angzarr_embedded::UnixTime::EPOCH
    }
}

/// Two retries, 10 ms doubling, no jitter.
pub fn two_retries() -> OnRetryable {
    OnRetryable {
        max_retries: 2,
        backoff: angzarr_embedded::Backoff {
            initial: Duration::from_millis(10),
            multiplier: 2.0,
            max: Duration::from_secs(1),
            jitter: 0.0,
        },
        ..OnRetryable::default()
    }
}

/// Run `future` on this thread to its end, parked while it waits, woken
/// by its own wakes: the bus needs no runtime of angzarr's.
pub fn block_on<F: Future>(future: F) -> F::Output {
    struct Unpark(std::thread::Thread);
    impl Wake for Unpark {
        fn wake(self: Arc<Self>) {
            self.0.unpark();
        }
    }
    let waker = Waker::from(Arc::new(Unpark(std::thread::current())));
    let mut cx = Context::from_waker(&waker);
    let mut future = std::pin::pin!(future);
    loop {
        if let Poll::Ready(out) = future.as_mut().poll(&mut cx) {
            return out;
        }
        std::thread::park();
    }
}

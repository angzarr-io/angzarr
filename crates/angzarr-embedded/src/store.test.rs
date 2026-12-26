//! What a commit does after it lands: its publish, its retries and their report.

use angzarr_proto::time::{SignedDuration, TimeLimit};
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::Mutex;
use std::task::{Context, Poll, Waker};
use std::time::Duration;

use angzarr_ports::memory::MemoryStore;
use angzarr_ports::metrics::Recorder;

use super::*;
use crate::publish::Publishing;
use crate::toys::{cover, opened, registry, BrokerDown};

/// A step offering no state.
fn no_state() -> StepState<'static> {
    crate::SnapshotPolicy::default().judged("account", None, None)
}

// ------------------------------------------- publishing after the commit

/// A broker whose first `failing` publishes fail ([`BrokerDown`], at the
/// first page's sequence) and whose others succeed: each publish kept, its
/// stream and sequences.
struct Broker {
    failing: usize,
    tried: Mutex<Vec<(Cover, Vec<u64>)>>,
}

impl Broker {
    fn failing(failing: usize) -> Broker {
        Broker {
            failing,
            tried: Mutex::default(),
        }
    }

    /// How many publishes it was handed.
    fn tried(&self) -> usize {
        self.tried.lock().unwrap().len()
    }
}

impl angzarr_bus::Publish for Broker {
    type Error = BrokerDown;

    fn publish<'a>(
        &'a self,
        stream: &'a Cover,
        pages: &'a [crate::v1::EventPage],
    ) -> impl Future<Output = Result<(), BrokerDown>> + angzarr_ports::MaybeSend + 'a {
        let sequences: Vec<u64> = pages
            .iter()
            .map(crate::v1::EventPage::plain_sequence)
            .collect();
        let mut tried = self.tried.lock().unwrap();
        let fails = tried.len() < self.failing;
        tried.push((stream.clone(), sequences));
        std::future::ready(match fails {
            true => Err(BrokerDown::at(pages[0].plain_sequence())),
            false => Ok(()),
        })
    }
}

/// A timer the test releases: the `n`th wait asked of it (from 1) ends
/// once the test has released `n` waits, never on its own. Every jitter
/// draw is `draw`.
struct Released {
    asked: Mutex<Vec<Duration>>,
    released: Mutex<usize>,
    draw: f64,
}

impl Released {
    fn drawing(draw: f64) -> Released {
        Released {
            asked: Mutex::default(),
            released: Mutex::new(0),
            draw,
        }
    }

    /// The next wait asked ends.
    fn release(&self) {
        *self.released.lock().unwrap() += 1;
    }

    /// Every wait asked, in order.
    fn asked(&self) -> Vec<Duration> {
        self.asked.lock().unwrap().clone()
    }
}

impl crate::Time for Released {
    fn sleep(&self, backoff: Duration) -> angzarr_ports::BoxFuture<'_, ()> {
        let nth = {
            let mut asked = self.asked.lock().unwrap();
            asked.push(backoff);
            asked.len()
        };
        Box::pin(std::future::poll_fn(move |_| {
            match *self.released.lock().unwrap() >= nth {
                true => Poll::Ready(()),
                false => Poll::Pending,
            }
        }))
    }

    fn draw(&self) -> f64 {
        self.draw
    }

    fn now(&self) -> crate::Timestamp {
        crate::Timestamp::UNIX_EPOCH
    }

    fn steady(&self) -> Duration {
        Duration::ZERO
    }
}

/// Two retries, from 10 ms, doubling, at most 1 s apart, each wait moved
/// up to half of it either side at random.
fn two_retries() -> crate::OnRetryable {
    crate::OnRetryable {
        max_retries: 2,
        backoff: crate::Backoff {
            initial: SignedDuration::from_millis(10),
            multiplier: 2.0,
            max: SignedDuration::from_secs(1),
            jitter: 0.5,
        },
        ..crate::OnRetryable::default()
    }
}

/// Publishing to `broker`, retried as `retry` says on `wait`, counted by
/// `metrics`.
fn publishing<'a>(
    broker: &'a Broker,
    retry: crate::OnRetryable,
    wait: &'a Released,
    metrics: &'a Recorder,
) -> Publishing<'a> {
    Publishing {
        to: broker,
        retry,
        time: wait,
        metrics,
    }
}

/// An empty store, and account 1's opening pages (sequences 0 and 1) to
/// commit to it.
fn committing() -> (MemoryStore, Cover, Vec<EventPage>) {
    let opened_elsewhere = MemoryStore::new();
    opened(&opened_elsewhere, &Arc::new(registry()), 1, 0);
    let account = cover("account", 1);
    let pages = crate::toys::pages(&opened_elsewhere, &account);
    (MemoryStore::new(), account, pages)
}

/// `future` polled once, by no one's waker: the test drives it.
fn poll_once<F: Future>(future: Pin<&mut F>) -> Poll<F::Output> {
    future.poll(&mut Context::from_waker(Waker::noop()))
}

/// `future` driven to its end, each wait it asks of `wait` released as it
/// asks it: how many times it was left pending.
fn released<F: Future>(mut future: Pin<&mut F>, wait: &Released) -> (F::Output, usize) {
    for pending in 0..100 {
        if let Poll::Ready(answer) = poll_once(future.as_mut()) {
            return (answer, pending);
        }
        wait.release();
    }
    panic!("never ended");
}

/// The owner's ruling: a broker that fails a publish once (a
/// reconnect, a moment's backlog) is tried again after the kernel's
/// backoff, waited out on the kernel's timer while the commit stands, and
/// a publish that then succeeds is no failure: nothing is reported or
/// counted, or an operator would chase a publish that was delivered.
#[test]
fn a_publish_that_fails_once_is_tried_again_after_its_backoff_and_reports_nothing() {
    let (store, account, pages) = committing();
    let (broker, wait, metrics) = (Broker::failing(1), Released::drawing(0.5), Recorder::new());
    let publish = publishing(&broker, two_retries(), &wait, &metrics);
    let mut port = StorePort::new(&store, Some(publish));
    let logged = crate::testing::Logged::new();
    let mut write = std::pin::pin!(logged.during(port.write(&account, 0, (&pages, no_state()))));
    assert!(poll_once(write.as_mut()).is_pending(), "its backoff waited");
    assert_eq!(
        crate::toys::pages(&store, &account),
        pages,
        "committed first"
    );
    assert_eq!(broker.tried(), 1, "the first attempt failed");
    assert_eq!(wait.asked(), [Duration::from_millis(10)]);
    wait.release();
    let Poll::Ready(answered) = poll_once(write.as_mut()) else {
        panic!("published on its retry");
    };
    assert_eq!(answered.unwrap(), 2, "the stream's new length");
    assert_eq!(broker.tried(), 2, "the retry succeeded");
    assert_eq!(wait.asked().len(), 1, "one wait");
    assert_eq!(logged.of(crate::log::PUBLISH), [], "nothing reported");
    assert_eq!(metrics.measures(), [], "nothing counted");
}

/// The owner's ruling: a broker that keeps failing is tried
/// the kernel's cap of times (the first and `max_retries` more), then
/// given up and reported once, never at an attempt before the last:
/// logged at error under [`crate::log::PUBLISH`], naming the stream, the
/// first and last sequence not published, the attempts and the broker's
/// error (its code, and its code and args), and counted once by aggregate
/// and code. The commit stands: the step answers its new length.
#[test]
fn a_publish_that_keeps_failing_is_given_up_at_the_cap_and_reported_once() {
    let (store, account, pages) = committing();
    let (broker, wait, metrics) = (
        Broker::failing(usize::MAX),
        Released::drawing(0.5),
        Recorder::new(),
    );
    let publish = publishing(&broker, two_retries(), &wait, &metrics);
    let mut port = StorePort::new(&store, Some(publish));
    let logged = crate::testing::Logged::new();
    let mut write = std::pin::pin!(logged.during(port.write(&account, 0, (&pages, no_state()))));
    for attempt in 1..=2 {
        assert!(
            poll_once(write.as_mut()).is_pending(),
            "attempt {attempt} waited out"
        );
        assert_eq!(broker.tried(), attempt);
        assert_eq!(logged.of(crate::log::PUBLISH), [], "not yet given up");
        assert_eq!(metrics.measures(), [], "not yet counted");
        wait.release();
    }
    let Poll::Ready(answered) = poll_once(write.as_mut()) else {
        panic!("given up at the cap");
    };
    assert_eq!(answered.unwrap(), 2, "the commit stands");
    assert_eq!(crate::toys::pages(&store, &account), pages);
    assert_eq!(broker.tried(), 3, "the first attempt and two retries");
    let given_up = logged.of(crate::log::PUBLISH);
    assert_eq!(given_up.len(), 1, "reported once: {given_up:?}");
    let event = &given_up[0];
    assert_eq!(event.level, tracing::Level::ERROR);
    let field = |name: &str| event.field(name).unwrap_or_default().to_string();
    assert_eq!(
        field(crate::log::STREAM),
        crate::error::cover_text(&account)
    );
    assert_eq!(field(crate::log::FIRST), "0");
    assert_eq!(field(crate::log::LAST), "1");
    assert_eq!(field(crate::log::ATTEMPTS), "3");
    assert_eq!(field(crate::log::REASON), BrokerDown::CODE);
    assert_eq!(field(crate::log::ERROR), "toy-broker-down sequence=0");
    assert_eq!(metrics.publish_failures("account", BrokerDown::CODE), 1);
    assert_eq!(metrics.measures().len(), 1, "counted once");
}

/// A retry of a publish waits what the kernel's retry settings say
/// ([`crate::OnRetryable::backoff`], the backoff every retry of the
/// kernel's waits), its jitter drawn from the kernel's timer: retry `n`
/// (from 0) waits `initial * multiplier^n`, at most `max`, moved either
/// side by up to `jitter` of it (here a draw of 0.25 at a jitter of 0.5:
/// a quarter off). A retry at once would hammer a broker that is
/// down; one on a clock of its own would wait where the host cannot see
/// or stop it.
#[test]
fn each_retry_of_a_publish_waits_the_kernels_backoff_on_its_timer() {
    let (store, account, pages) = committing();
    let (broker, wait, metrics) = (
        Broker::failing(usize::MAX),
        Released::drawing(0.25),
        Recorder::new(),
    );
    let retry = crate::OnRetryable {
        max_retries: 3,
        backoff: crate::Backoff {
            max: SignedDuration::from_millis(30),
            ..two_retries().backoff
        },
        ..two_retries()
    };
    let mut port = StorePort::new(&store, Some(publishing(&broker, retry, &wait, &metrics)));
    let write = std::pin::pin!(port.write(&account, 0, (&pages, no_state())));
    let (answered, pending) = released(write, &wait);
    assert!(answered.is_ok(), "{answered:?}");
    assert_eq!(pending, 3, "one wait per retry");
    let micros: Vec<u128> = (wait.asked().iter())
        .map(|waited| (waited.as_nanos() + 500) / 1_000)
        .collect();
    assert_eq!(
        micros,
        [7_500, 15_000, 22_500],
        "10, 20, then 30 (the max) ms, each less a quarter"
    );
    let delay = |n| TimeLimit::from(retry.backoff.delay(n, 0.25)).into();
    let backoffs: Vec<Duration> = (0..3).map(delay).collect();
    assert_eq!(wait.asked(), backoffs, "the kernel's own backoff");
}

/// A publish the broker takes is the path every commit takes: reporting
/// or counting it would bury the failures, and a wait would hold every
/// command's answer for nothing.
#[test]
fn a_publish_the_broker_takes_reports_nothing_and_waits_for_nothing() {
    let (store, account, pages) = committing();
    let (broker, wait, metrics) = (Broker::failing(0), Released::drawing(0.5), Recorder::new());
    let publish = publishing(&broker, two_retries(), &wait, &metrics);
    let mut port = StorePort::new(&store, Some(publish));
    let logged = crate::testing::Logged::new();
    let mut write = std::pin::pin!(logged.during(port.write(&account, 0, (&pages, no_state()))));
    let Poll::Ready(answered) = poll_once(write.as_mut()) else {
        panic!("published at once");
    };
    assert_eq!(answered.unwrap(), 2);
    assert_eq!(broker.tried(), 1);
    assert_eq!(wait.asked(), [], "no wait");
    assert_eq!(logged.of(crate::log::PUBLISH), [], "nothing reported");
    assert_eq!(metrics.measures(), [], "nothing counted");
}

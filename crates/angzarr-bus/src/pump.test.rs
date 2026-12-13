//! The pump's fairness: a feed that is always ready is asked a burst at a
//! time, and the runtime gets the rest of its turn. And its report: the
//! first of its calls to fail is the one it ends with.

use std::future::poll_fn;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;
use std::task::{Context, Poll, Wake, Waker};

use angzarr_proto::v1::{Cover, Uuid};

use super::*;
use crate::stop::stop;
use crate::transport::{Body, Delivery, OrderingKey, Settle};

/// Sequence `n` of one stream, as a reference.
fn delivery(n: u64) -> Box<Delivery> {
    let stream = Cover {
        aggregate: "d".to_string(),
        root: Some(Uuid::from_bytes([1; 16])),
        edition: None,
    };
    Box::new(Delivery {
        key: OrderingKey::of(&stream),
        stream,
        sequence: n,
        attempt: None,
        body: Body::Reference,
    })
}

/// A feed with a delivery for every ask.
#[derive(Default)]
struct Endless {
    asked: AtomicUsize,
}

impl Feed for Endless {
    type Token = u64;
    type Error = ();

    async fn next(&self) -> Result<(u64, Box<Delivery>), ()> {
        let n = self.asked.fetch_add(1, Ordering::SeqCst) as u64;
        Ok((n, delivery(n)))
    }

    async fn settle(&self, _: u64, _: Settle) -> Result<(), ()> {
        Ok(())
    }

    async fn close(self) -> Result<(), ()> {
        Ok(())
    }
}

/// A feed with a delivery for every ask, its token the ask's number,
/// whose every settle fails naming the token it was given: which call's
/// failure the pump reports is told by its error.
#[derive(Default)]
struct Unsettled {
    asked: AtomicUsize,
}

impl Feed for Unsettled {
    type Token = u64;
    type Error = u64;

    async fn next(&self) -> Result<(u64, Box<Delivery>), u64> {
        let n = self.asked.fetch_add(1, Ordering::SeqCst) as u64;
        Ok((n, delivery(n)))
    }

    async fn settle(&self, token: u64, _: Settle) -> Result<(), u64> {
        Err(token)
    }

    async fn close(self) -> Result<(), u64> {
        Ok(())
    }
}

/// A sink whose calls answer only once it is opened: until then every
/// call is in flight, and once it is they all answer in the same poll.
#[derive(Default)]
struct Gated {
    open: AtomicBool,
}

impl Sink for Gated {
    async fn deliver(&self, _: Delivery) -> Settle {
        poll_fn(|_| match self.open.load(Ordering::SeqCst) {
            true => Poll::Ready(Settle::Handled),
            false => Poll::Pending,
        })
        .await
    }
}

/// A sink whose calls never answer.
struct Parked;

impl Sink for Parked {
    async fn deliver(&self, _: Delivery) -> Settle {
        std::future::pending().await
    }
}

/// A waker that counts its wakes.
#[derive(Default)]
struct Woken(AtomicUsize);

impl Wake for Woken {
    fn wake(self: Arc<Self>) {
        self.0.fetch_add(1, Ordering::SeqCst);
    }
}

#[test]
fn test_a_feed_that_is_always_ready_is_asked_a_burst_in_one_poll_and_the_task_woken() {
    let feed = Endless::default();
    let (_handle, stopped) = stop();
    let woken = Arc::new(Woken::default());
    let waker = Waker::from(woken.clone());
    let mut cx = Context::from_waker(&waker);
    let mut pumping = Box::pin(pump(&feed, &Parked, 1000, &stopped));
    assert!(pumping.as_mut().poll(&mut cx).is_pending());
    assert_eq!(feed.asked.load(Ordering::SeqCst), BURST, "a burst, no more");
    assert!(
        woken.0.load(Ordering::SeqCst) >= 1,
        "it asks to be polled again"
    );
    assert!(pumping.as_mut().poll(&mut cx).is_pending());
    assert_eq!(feed.asked.load(Ordering::SeqCst), 2 * BURST, "and goes on");
}

#[test]
fn test_a_pump_never_has_more_calls_than_its_slots() {
    let feed = Endless::default();
    let (_handle, stopped) = stop();
    let mut cx = Context::from_waker(Waker::noop());
    let mut pumping = Box::pin(pump(&feed, &Parked, 3, &stopped));
    assert_eq!(pumping.as_mut().poll(&mut cx), Poll::Pending);
    assert_eq!(feed.asked.load(Ordering::SeqCst), 3);
}

/// Why: a pass of the pump polls every call in flight, and more than one
/// can fail in it. The pump ends with one error and promises the first
/// (`poll_calls`): the call started first, in the order the feed handed
/// them. A pass that keeps each failure it meets in place of the one
/// before reports the last instead, so which failure a host sees depends
/// on how many fail beside it. Two calls in flight fail in one poll: the
/// pump ends with the first's error.
#[test]
fn test_two_calls_failing_in_one_poll_end_the_pump_with_the_first_calls_error() {
    let (feed, sink) = (Unsettled::default(), Gated::default());
    let (_handle, stopped) = stop();
    let mut cx = Context::from_waker(Waker::noop());
    let mut pumping = Box::pin(pump(&feed, &sink, 2, &stopped));
    assert_eq!(pumping.as_mut().poll(&mut cx), Poll::Pending);
    assert_eq!(feed.asked.load(Ordering::SeqCst), 2, "two calls in flight");
    sink.open.store(true, Ordering::SeqCst);
    assert_eq!(
        pumping.as_mut().poll(&mut cx),
        Poll::Ready(Err(0)),
        "the first call's failure, not the last's"
    );
}

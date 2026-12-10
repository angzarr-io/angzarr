//! The pump's fairness: a feed that is always ready is asked a burst at a
//! time, and the runtime gets the rest of its turn.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::task::{Context, Poll, Wake, Waker};

use angzarr_proto::v1::{Cover, Uuid};

use super::*;
use crate::stop::stop;
use crate::transport::{Body, Delivery, OrderingKey, Settle};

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
        let stream = Cover {
            aggregate: "d".to_string(),
            root: Some(Uuid::from_bytes([1; 16])),
            edition: None,
        };
        let delivery = Delivery {
            key: OrderingKey::of(&stream),
            stream,
            sequence: n,
            attempt: None,
            body: Body::Reference,
        };
        Ok((n, Box::new(delivery)))
    }

    async fn settle(&self, _: u64, _: Settle) -> Result<(), ()> {
        Ok(())
    }

    async fn close(self) -> Result<(), ()> {
        Ok(())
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

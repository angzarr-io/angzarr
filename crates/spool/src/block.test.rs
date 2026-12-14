//! [`block_on`] drives a future on the calling thread.

use std::future::Future;
use std::pin::Pin;
use std::sync::mpsc;
use std::task::{Context, Poll, Waker};
use std::thread;

use super::*;

/// WHY: a ready future (every call of a Maildir or a memory queue) gives
/// its output at once.
#[test]
fn a_ready_future_gives_its_output() {
    assert_eq!(block_on(async { 7 }), 7);
}

/// A future pending until its value comes, its waker handed out on its
/// first poll.
struct Later {
    value: Option<u8>,
    wakers: mpsc::Sender<(Waker, u8)>,
}

impl Future for Later {
    type Output = u8;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<u8> {
        match self.value.take() {
            Some(value) => {
                self.wakers
                    .send((cx.waker().clone(), value))
                    .expect("the waker's taker is there");
                Poll::Pending
            }
            None => Poll::Ready(9),
        }
    }
}

/// WHY: a future that is pending is polled again when it is woken, from
/// another thread too: the thread parks between, and the output is the
/// future's.
#[test]
fn a_pending_future_is_polled_again_when_woken() {
    let (wakers, taken) = mpsc::channel();
    let waker = thread::spawn(move || {
        let (waker, value): (Waker, u8) = taken.recv().expect("polled once");
        waker.wake();
        value
    });
    let later = Later {
        value: Some(3),
        wakers,
    };
    assert_eq!(block_on(later), 9);
    assert_eq!(waker.join().expect("the waker ran"), 3);
}

//! After the store's medium refused a write, finding out that it takes
//! writes again (decision 14.200; angzarr-project's `health.md` section 4):
//! [`Observed::recover`], which tests it with writes of its own
//! ([`EventStore::probe`]) on the host's time, for as long as it refuses.
//!
//! The runtime keeps no refused write to make again: its caller was
//! answered, and sends it again. Nor does it wait for a caller: a runtime
//! drained for a full disk is sent none.

use std::future::Future;
use std::pin::{pin, Pin};
use std::task::Poll;

use angzarr_ports::time::Backoff;
use angzarr_ports::{BoxFuture, EventStore, Time};

use crate::medium::Medium;
use crate::wedge::Yielded;
use crate::Observed;

impl<S: EventStore> Observed<S> {
    /// Tests this store's medium whenever it refuses writes, until a write
    /// lands: each test write ([`EventStore::probe`]) made after a wait of
    /// `backoff` on `time`, the host's, its jitter drawn from it. One that
    /// lands clears UNWRITABLE for this store; so does work that lands
    /// meanwhile, which ends the wait. The waits grow at every test, across
    /// refusals too, and start again only once work lands: a disk with room
    /// for a test and none for the work is not tried every second.
    ///
    /// Runs until `stop` resolves, or the store is found lost, which only a
    /// restart mends; damage ends nothing, for the disk may fill and empty all the
    /// same. A stop drops a test write that has not ended: a store that is silent
    /// may not end one for long. One at a time for a store: its host runs it on a task
    /// of its own, beside every handle on the store of the same
    /// [`WriteWatch`](crate::WriteWatch).
    pub async fn recover(&self, time: &dyn Time, backoff: Backoff, stop: impl Future<Output = ()>) {
        let medium = self.watch().medium();
        let mut stop = pin!(stop);
        while refuses(medium, stop.as_mut()).await {
            let (tests, since) = medium.waiting_since();
            let sleep = time.backoff(&backoff, tests);
            match waited(medium, since, sleep, stop.as_mut()).await {
                Waited::Stopped => return,
                Waited::Changed => {}
                Waited::Out => {
                    medium.tested();
                    // Its outcome is this store's condition, seen as it
                    // was answered.
                    unless_stopped(self.probe(), stop.as_mut()).await;
                }
            }
            // A host's timer may let its time pass at once.
            Yielded::default().await;
        }
    }
}

/// Whether to go on: `true` once `medium` refuses writes, `false` once its
/// store is gone or `stop` resolves.
async fn refuses(medium: &Medium, mut stop: Pin<&mut impl Future<Output = ()>>) -> bool {
    std::future::poll_fn(|cx| match stop.as_mut().poll(cx) {
        Poll::Ready(()) => Poll::Ready(false),
        Poll::Pending => medium.poll_refuses(cx),
    })
    .await
}

/// `test` made to its end, or dropped once `stop` resolves.
async fn unless_stopped<T>(
    test: impl Future<Output = T>,
    mut stop: Pin<&mut impl Future<Output = ()>>,
) {
    let mut test = pin!(test);
    std::future::poll_fn(|cx| match stop.as_mut().poll(cx) {
        Poll::Ready(()) => Poll::Ready(()),
        Poll::Pending => test.as_mut().poll(cx).map(drop),
    })
    .await
}

/// How a wait for the next test write ended.
enum Waited {
    /// Its time passed.
    Out,
    /// The medium was found to take writes, or its store gone.
    Changed,
    Stopped,
}

/// `sleep` waited out, unless `stop` resolves or `medium` changes, from the
/// `since` landings the wait began at, first.
async fn waited(
    medium: &Medium,
    since: u64,
    mut sleep: BoxFuture<'_, ()>,
    mut stop: Pin<&mut impl Future<Output = ()>>,
) -> Waited {
    std::future::poll_fn(|cx| {
        if stop.as_mut().poll(cx).is_ready() {
            return Poll::Ready(Waited::Stopped);
        }
        if medium.poll_changed(cx, since).is_ready() {
            return Poll::Ready(Waited::Changed);
        }
        sleep.as_mut().poll(cx).map(|()| Waited::Out)
    })
    .await
}

#[cfg(test)]
#[path = "recover.test.rs"]
mod tests;

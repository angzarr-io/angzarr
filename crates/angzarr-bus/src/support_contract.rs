//! What the suites' checks share: a future driven by hand within the
//! harness's deadline, a count of polls, yielding, and the values they
//! build.

use std::future::{poll_fn, Future};
use std::num::NonZeroUsize;
use std::pin::Pin;
use std::task::{Context, Poll};

use angzarr_proto::v1::{Cover, Uuid};

use crate::Credit;

/// A serve or a run being driven by hand, bounded by the harness's
/// deadline.
pub(super) struct Driven<'a, F> {
    driven: Pin<&'a mut F>,
    deadline: Pin<Box<dyn Future<Output = ()> + 'a>>,
}

impl<'a, F: Future> Driven<'a, F> {
    /// `driven`, bounded by `deadline`, the harness's.
    pub(super) fn new(
        driven: Pin<&'a mut F>,
        deadline: Pin<Box<dyn Future<Output = ()> + 'a>>,
    ) -> Driven<'a, F> {
        Driven { driven, deadline }
    }

    /// Poll it until `holds` (`None`, it still going) or it ends (`Some`:
    /// what it returned), by the deadline otherwise. A check that must see
    /// what it does while it waits polls it this way: it asks after each
    /// poll, and keeps the runtime polling.
    pub(super) async fn until(
        &mut self,
        what: &str,
        mut holds: impl FnMut() -> bool,
    ) -> Option<F::Output> {
        self.polling(what, |_| holds()).await
    }

    /// As [`Driven::until`], `holds` given the context it is polled with: a
    /// future of the check polled beside it.
    pub(super) async fn polling(
        &mut self,
        what: &str,
        mut holds: impl FnMut(&mut Context<'_>) -> bool,
    ) -> Option<F::Output> {
        poll_fn(|cx| {
            if let Poll::Ready(ended) = self.driven.as_mut().poll(cx) {
                return Poll::Ready(Some(ended));
            }
            if holds(cx) {
                return Poll::Ready(None);
            }
            cx.waker().wake_by_ref();
            match self.deadline.as_mut().poll(cx) {
                Poll::Ready(()) => panic!("{what}: timed out"),
                Poll::Pending => Poll::Pending,
            }
        })
        .await
    }
}

/// Count one, and whether `limit` is reached.
pub(super) fn bump(count: &mut usize, limit: usize) -> bool {
    *count += 1;
    *count >= limit
}

/// Pending `times` times, waking itself: lets everything else polled beside
/// it run.
pub(super) async fn yields(times: usize) {
    for _ in 0..times {
        let mut yielded = false;
        poll_fn(|cx| {
            if yielded {
                return Poll::Ready(());
            }
            yielded = true;
            cx.waker().wake_by_ref();
            Poll::Pending
        })
        .await;
    }
}

pub(super) fn nonzero(count: usize) -> NonZeroUsize {
    NonZeroUsize::new(count).unwrap_or(NonZeroUsize::MIN)
}

pub(super) fn credit(instances: usize) -> Credit {
    Credit::new(nonzero(instances))
}

/// Stream `n` of `aggregate`, in main.
pub(super) fn stream(aggregate: &str, n: u8) -> Cover {
    Cover {
        aggregate: aggregate.to_string(),
        root: Some(Uuid::from_bytes([n; 16])),
        edition: None,
    }
}

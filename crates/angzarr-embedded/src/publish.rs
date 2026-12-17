//! Publishing after commit: the kernel puts each step's committed events on
//! the live feed through angzarr-bus' [`Publish`] seam, right after the
//! step's write lands (angzarr-project's A23, owner ruling 4). The seam is
//! trigger-agnostic: the kernel's commit drives it here, and a database's
//! write log could drive the same call.
//!
//! The commit stands whatever the publish answers. A publish that fails is
//! tried again as the kernel retries a step ([`OnRetryable`]: up to
//! `max_retries` more attempts, each after its backoff, waited out on the
//! kernel's [`Time`](angzarr_ports::Time)), the step's answer waiting for it. One that still
//! fails at its last attempt is given up, and reported once by the step's
//! write, which decides that the commit stands: logged at error under
//! [`crate::log::PUBLISH`] and counted by the kernel's metrics
//! ([`Metrics::publish_failed`]); it is never dead-lettered. Given up, or
//! never made (a crash between the commit and it), a publish loses
//! nothing: the events are in the store, and a subscription reaches them
//! from it when a later event of their stream reveals the gap, or at its
//! next serve's catch-up (a stream's last event waits until then).
//!
//! The events are published in memory ([`Page`]), each typed as the step
//! made it: a broker's adapter encodes them inside its port, through the
//! application's codec.

use angzarr_bus::Publish;
use angzarr_ports::metrics::Metrics;
use angzarr_ports::{BoxFuture, MaybeSend, MaybeSync, Page, Time};
use coded_diagnostic::Diagnostic;

use crate::handle::OnRetryable;
use crate::v1::Cover;

/// A broker's error as [`Publishes`] answers it, erased: its code and args
/// ([`Diagnostic`]) and its `source` chain ([`std::error::Error`]) kept as
/// the broker gave them. Every such error, `Send` and `Sync` on every
/// target but wasm32, is one.
pub trait PublishFailure: Diagnostic + std::error::Error + MaybeSend + MaybeSync {}

impl<E: Diagnostic + std::error::Error + MaybeSend + MaybeSync> PublishFailure for E {}

/// A [`Publish`] as the kernel holds it: object-safe, the broker's error
/// erased once, here ([`PublishFailure`]). Every [`Publish`] whose error is
/// a [`PublishFailure`] is one.
pub trait Publishes: MaybeSend + MaybeSync {
    /// Publish `pages`, committed on `stream`, in their order: `Ok` once
    /// the broker holds every one, else the broker's error.
    fn publish_committed<'a>(
        &'a self,
        stream: &'a Cover,
        pages: &'a [Page],
    ) -> BoxFuture<'a, Result<(), Box<dyn PublishFailure + 'a>>>;
}

impl<T> Publishes for T
where
    T: Publish,
    T::Error: PublishFailure,
{
    fn publish_committed<'a>(
        &'a self,
        stream: &'a Cover,
        pages: &'a [Page],
    ) -> BoxFuture<'a, Result<(), Box<dyn PublishFailure + 'a>>> {
        Box::pin(async move {
            let published = self.publish(stream, pages).await;
            published.map_err(|failure| Box::new(failure) as Box<dyn PublishFailure + 'a>)
        })
    }
}

/// Where the kernel publishes a step's committed events, and how it tries
/// a failed publish again: its [`Publishes`], its retry settings and its
/// timer; and what counts a publish given up, its metrics.
#[derive(Clone, Copy)]
pub(crate) struct Publishing<'k> {
    pub(crate) to: &'k dyn Publishes,
    pub(crate) retry: OnRetryable,
    pub(crate) time: &'k dyn Time,
    pub(crate) metrics: &'k dyn Metrics,
}

/// A publish given up: how many times it was tried, the first included,
/// and the broker's error at the last.
pub(crate) struct GivenUp<'a> {
    pub(crate) attempts: u32,
    pub(crate) failure: Box<dyn PublishFailure + 'a>,
}

impl<'k> Publishing<'k> {
    /// `pages`, committed on `stream`, published; a publish that fails
    /// tried again up to `retry`'s `max_retries` times, retry `n` (from 0)
    /// after its backoff's delay `n` waited out on `time`
    /// ([`Time::backoff`]). Given up ([`GivenUp`]) when its last attempt fails too.
    pub(crate) async fn committed<'a>(
        self,
        stream: &'a Cover,
        pages: &'a [Page],
    ) -> Result<(), GivenUp<'a>>
    where
        'k: 'a,
    {
        let mut retries = 0;
        loop {
            match self.to.publish_committed(stream, pages).await {
                Ok(()) => return Ok(()),
                Err(failure) if retries >= self.retry.max_retries => {
                    let attempts = retries.saturating_add(1);
                    return Err(GivenUp { attempts, failure });
                }
                // Not the last attempt: the next one answers in its place.
                Err(_superseded) => {}
            }
            self.time.backoff(&self.retry.backoff, retries).await;
            retries += 1;
        }
    }
}

#[cfg(test)]
#[path = "publish.test.rs"]
mod tests;

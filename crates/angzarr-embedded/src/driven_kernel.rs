//! A kernel whose registry's receivers run sync inline, as an App given no
//! bus runs them (decision 14.171): each call made through the kernel,
//! then its bus driven from the change-feed cursor taken before the call
//! until it is quiet. Tests of the kernel and the conformance world build
//! one in place of a bare [`Kernel`] and call it as they would the kernel:
//! every other method of the kernel is reached through it unchanged.
//!
//! [`Driven::serving`] drives with a served bus's semantics instead
//! ([`Bus::drive_served`]): retries waited out on the kernel's timer and
//! each handler's failure setting followed, as the async configuration
//! (a served in-process bus) runs them, made deterministic. Tests of
//! retries, failure settings and halts build that one.

use std::convert::Infallible;
use std::time::Duration;

use angzarr_ports::{ChangeCursor, Changes, FeedCursors};

use crate::v1::{CommandBook, Cover, ReferenceBook};
use crate::{
    Aggregate, Answer, Bus, Failure, Handled, HandledSync, Host, Kernel, KernelError, Outbox,
    Processed, Sampled, Store,
};

/// A kernel fed by the bus, driven after each call. See the module.
pub struct Driven<'k> {
    kernel: Kernel<'k>,
    served: bool,
    told: Option<&'k Told>,
    reports: Option<&'k Reports>,
}

/// A host's observer of what each drive reports, as a serve reports it:
/// a reaction's failure, no caller's answer, is seen here.
pub type Told = dyn Fn(&angzarr_bus::Report<'_>) + Send + Sync;

/// The failures each drive of a [`Driven`] reported, kept in the order
/// reported ([`Driven::reporting_to`]): where a test reads a reaction's
/// failure, its cause and the status a caller of the step would have been
/// answered, since a call's answer is its own decision alone.
#[derive(Default)]
pub struct Reports(std::sync::Mutex<Vec<angzarr_bus::Failed>>);

impl Reports {
    /// Nothing reported yet.
    pub fn new() -> Reports {
        Reports::default()
    }

    /// `report` kept, if it is a failure.
    pub fn keep(&self, report: &angzarr_bus::Report<'_>) {
        if let angzarr_bus::Report::Failed(failed) = report {
            self.locked().push((*failed).clone());
        }
    }

    /// Every failure reported, in order.
    pub fn failed(&self) -> Vec<angzarr_bus::Failed> {
        self.locked().clone()
    }

    /// The failures of subscription `name`, in order.
    pub fn of(&self, name: &str) -> Vec<angzarr_bus::Failed> {
        let failed = self.locked();
        (failed.iter())
            .filter(|failed| failed.subscription == name)
            .cloned()
            .collect()
    }

    fn locked(&self) -> std::sync::MutexGuard<'_, Vec<angzarr_bus::Failed>> {
        self.0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }
}

impl<'k> Driven<'k> {
    /// `kernel`, each call through it driven.
    pub fn new(kernel: Kernel<'k>) -> Driven<'k> {
        Driven {
            kernel,
            served: false,
            told: None,
            reports: None,
        }
    }

    /// `kernel`, each call through it driven with a served bus's
    /// semantics. See the module.
    pub fn serving(kernel: Kernel<'k>) -> Driven<'k> {
        Driven {
            kernel,
            served: true,
            told: None,
            reports: None,
        }
    }

    /// Each drive's reports told to `told`, the host's observer.
    pub fn told(mut self, told: &'k Told) -> Driven<'k> {
        self.told = Some(told);
        self
    }

    /// Each drive's failures kept in `reports`, beside what
    /// [`Driven::told`] is told.
    pub fn reporting_to(mut self, reports: &'k Reports) -> Driven<'k> {
        self.reports = Some(reports);
        self
    }

    /// The kernel it drives.
    pub fn kernel(&self) -> &Kernel<'k> {
        &self.kernel
    }

    /// [`Kernel::handle`], then the drive.
    pub async fn handle<D, S>(
        &self,
        store: &S,
        book: CommandBook,
        sampled: &Sampled,
    ) -> Result<Answer, Failure<Infallible>>
    where
        D: Aggregate,
        S: Store + Outbox + Processed + Changes + FeedCursors,
    {
        let since = cursor(store).await;
        let answered = self.kernel.handle::<D, S>(store, book, sampled).await;
        // A drive's own failure is never the caller's (an App reports it).
        let _undriven = self.drive(store, since, None).await;
        answered
    }

    /// [`Kernel::record`], then the drive.
    pub async fn record<D, S>(
        &self,
        store: &S,
        book: ReferenceBook,
        sampled: &Sampled,
    ) -> Result<Handled, Failure<Infallible>>
    where
        D: Aggregate,
        S: Store + Outbox + Processed + Changes + FeedCursors,
    {
        let since = cursor(store).await;
        let answered = self.kernel.record::<D, S>(store, book, sampled).await;
        // A drive's own failure is never the caller's (an App reports it).
        let _undriven = self.drive(store, since, None).await;
        answered
    }

    /// [`Kernel::handle_any`], then the drive.
    pub async fn handle_any<S>(
        &self,
        store: &S,
        book: CommandBook,
        sampled: &Sampled,
    ) -> Result<Answer, Failure<Infallible>>
    where
        S: Store + Outbox + Processed + Changes + FeedCursors,
    {
        let since = cursor(store).await;
        let answered = self.kernel.handle_any(store, book, sampled).await;
        // A drive's own failure is never the caller's (an App reports it).
        let _undriven = self.drive(store, since, None).await;
        answered
    }

    /// [`Kernel::record_any`], then the drive.
    pub async fn record_any<S>(
        &self,
        store: &S,
        book: ReferenceBook,
        sampled: &Sampled,
    ) -> Result<Handled, Failure<Infallible>>
    where
        S: Store + Outbox + Processed + Changes + FeedCursors,
    {
        let since = cursor(store).await;
        let answered = self.kernel.record_any(store, book, sampled).await;
        // A drive's own failure is never the caller's (an App reports it).
        let _undriven = self.drive(store, since, None).await;
        answered
    }

    /// [`Kernel::handle_sync`], then the drive, which hands the named
    /// projectors nothing of the call's stream ([`Host::excusing`]).
    pub async fn handle_sync<S>(
        &self,
        store: &S,
        book: CommandBook,
        projectors: &[String],
        sampled: &Sampled,
    ) -> Result<Answer<HandledSync>, Failure<Infallible>>
    where
        S: Store + Outbox + Processed + Changes + FeedCursors,
    {
        let since = cursor(store).await;
        let stream = book.cover.clone().unwrap_or_default();
        let answered = (self.kernel).handle_sync(store, book, projectors, sampled);
        let answered = answered.await;
        // A drive's own failure is never the caller's (an App reports it).
        let _undriven = self.drive(store, since, Some((projectors, &stream))).await;
        answered
    }

    /// [`Kernel::record_sync`], then the drive, as
    /// [`Driven::handle_sync`].
    pub async fn record_sync<S>(
        &self,
        store: &S,
        book: ReferenceBook,
        projectors: &[String],
        sampled: &Sampled,
    ) -> Result<HandledSync, Failure<Infallible>>
    where
        S: Store + Outbox + Processed + Changes + FeedCursors,
    {
        let since = cursor(store).await;
        let stream = book.cover.clone().unwrap_or_default();
        let answered = (self.kernel).record_sync(store, book, projectors, sampled);
        let answered = answered.await;
        // A drive's own failure is never the caller's (an App reports it).
        let _undriven = self.drive(store, since, Some((projectors, &stream))).await;
        answered
    }

    /// [`Kernel::purge`], then the drive: the tombstone handed to the
    /// projectors by the bus, as a commit's events are.
    pub async fn purge<S>(
        &self,
        store: &S,
        stream: crate::StreamRef<'_>,
        expected: u64,
        sampled: &Sampled,
    ) -> Result<u64, Failure<Infallible>>
    where
        S: Store + Outbox + Processed + Changes + FeedCursors + angzarr_ports::Purge,
    {
        let since = cursor(store).await;
        let purged = self.kernel.purge(store, stream, expected, sampled).await;
        // A drive's own failure is never the caller's (an App reports it).
        let _undriven = self.drive(store, since, None).await;
        purged
    }

    /// The bus over `store` driven from `since` (the restart read, when
    /// `None`) until it is quiet: its failure, if it met one. Panics on a
    /// registry whose receivers the bus refuses. A call
    /// through it drives from the cursor taken before the call; a test
    /// standing for a start drives the restart read.
    pub async fn drive<S>(
        &self,
        store: &S,
        since: Option<ChangeCursor>,
        excused: Option<(&[String], &Cover)>,
    ) -> Result<(), KernelError>
    where
        S: Store + Outbox + Processed + Changes + FeedCursors,
    {
        let kernel = &self.kernel;
        // A drive is never polled: the bus's timer is unused.
        let following = angzarr_bus::Following::FullScan;
        // A read that fails is the store's failure: never a drive under
        // no identity.
        let identity = store.identity().await.map_err(KernelError::Store)?;
        let host = Host::new(store, kernel, kernel.time(), Duration::MAX, following);
        let mut host = host.restarting(store, store).identified(identity);
        if let Some((projectors, stream)) = excused {
            host = host.excusing(projectors, stream);
        }
        let mut bus = Bus::driven(host);
        // A registry whose receivers the bus refuses is a test built wrong.
        let registered = bus.registered();
        registered.expect("the registry's receivers subscribe");
        let since = match &since {
            Some(cursor) => angzarr_bus::Since::After(cursor),
            None => angzarr_bus::Since::Restart,
        };
        let (told, reports) = (self.told, self.reports);
        // Its turn over the store: no other drive hands a stream with it.
        let _turn = kernel.memory().turn().await;
        let report = move |report: &angzarr_bus::Report<'_>| {
            if let Some(reports) = reports {
                reports.keep(report);
            }
            if let Some(told) = told {
                told(report);
            }
        };
        match self.served {
            true => bus.drive_served(since, report).await.map(drop),
            false => bus.drive(since, report).await.map(drop),
        }
    }
}

impl<'k> std::ops::Deref for Driven<'k> {
    type Target = Kernel<'k>;

    fn deref(&self) -> &Kernel<'k> {
        &self.kernel
    }
}

/// `store`'s change-feed cursor now, the point a call's drive reads
/// from; `None` (the restart read) if the feed cannot say.
async fn cursor<S: Changes>(store: &S) -> Option<ChangeCursor> {
    store.changes_cursor().await.ok()
}

#[cfg(test)]
#[path = "driven_kernel.test.rs"]
mod tests;

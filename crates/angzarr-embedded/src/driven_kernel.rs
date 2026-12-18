//! A kernel whose registry's receivers run sync inline (decision 14.171;
//! angzarr-project's `bus-interface.md` §8, "One hub, two drivers"): each
//! call made through the kernel, then its bus driven from the change-feed
//! cursor taken before the call until it is quiet. The one drive of the
//! sync inline configuration: an App given no bus drives its store's bus
//! with [`Driven::drive`] (angzarr-embedded-host's `driven`), and a host
//! with no App, or a test, builds one in place of a bare [`Kernel`] and
//! calls it as it would the kernel: every other method of the kernel is
//! reached through it unchanged.
//!
//! What each drive reports, a reaction's failure (no caller's answer) or a
//! sequencing anomaly, is told to the host's observer ([`Driven::told`]);
//! a drive's own failure is never a call's ([`Driven::handle`] and the
//! rest answer the kernel's decision alone).
//!
//! `Driven::serving` (with `test-support`) drives with a served bus's
//! semantics instead ([`Bus::drive_served`]): retries waited out on the
//! kernel's timer and each handler's failure setting followed, as the
//! async configuration (a served in-process bus) runs them, made
//! deterministic. Tests of retries, failure settings and halts build that
//! one.

use std::convert::Infallible;
use std::time::Duration;

use angzarr_ports::{ChangeCursor, Changes, FeedCursors};

use crate::v1::{CommandBook, Cover, ReferenceBook};

use crate::{
    Aggregate, Answer, Bus, Failure, Handled, HandledSync, Host, Kernel, KernelError,
    Misconfigured, Outbox, Processed, Sampled, Store,
};

/// A kernel fed by the bus, driven after each call. See the module.
pub struct Driven<'k> {
    kernel: Kernel<'k>,
    served: bool,
    told: Option<&'k Observer<'k>>,
}

/// A host's observer of what each drive reports, as a serve reports it:
/// a reaction's failure, no caller's answer, is seen here.
pub type Told = dyn Fn(&angzarr_bus::Report<'_>) + Send + Sync;

/// A [`Told`] that may borrow for `'k`, as a host's own closure does.
type Observer<'k> = dyn Fn(&angzarr_bus::Report<'_>) + Send + Sync + 'k;

/// Why a drive did not run its bus to quiet: the bus refused a receiver
/// of the kernel's registry (a host's start fails on it), or the drive
/// failed (the store's failure, a host's to report). Its code and args
/// are the refusal's or the failure's own.
#[derive(Debug)]
pub enum Undriven {
    /// The bus refused a receiver of the registry.
    Refused(Misconfigured),
    /// The drive failed.
    Failed(KernelError),
}

impl std::fmt::Display for Undriven {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        coded_diagnostic::display(self, f)
    }
}

impl std::error::Error for Undriven {}

impl coded_diagnostic::Diagnostic for Undriven {
    fn code(&self) -> &str {
        match self {
            Undriven::Refused(refused) => refused.code(),
            Undriven::Failed(failed) => failed.code(),
        }
    }

    fn args(&self) -> Vec<(&str, coded_diagnostic::Arg)> {
        match self {
            Undriven::Refused(refused) => refused.args(),
            Undriven::Failed(failed) => failed.args(),
        }
    }
}

impl<'k> Driven<'k> {
    /// `kernel`, each call through it driven.
    pub fn new(kernel: Kernel<'k>) -> Driven<'k> {
        Driven {
            kernel,
            served: false,
            told: None,
        }
    }

    /// `kernel`, each call through it driven with a served bus's
    /// semantics. See the module.
    #[cfg(any(test, feature = "test-support"))]
    pub fn serving(kernel: Kernel<'k>) -> Driven<'k> {
        Driven {
            kernel,
            served: true,
            told: None,
        }
    }

    /// Each drive's reports told to `told`, the host's observer.
    pub fn told(mut self, told: &'k Observer<'k>) -> Driven<'k> {
        self.told = Some(told);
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
        let _undriven = self.drive(store, since.as_ref(), None).await;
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
        let _undriven = self.drive(store, since.as_ref(), None).await;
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
        let _undriven = self.drive(store, since.as_ref(), None).await;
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
        let _undriven = self.drive(store, since.as_ref(), None).await;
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
        let _undriven = self
            .drive(store, since.as_ref(), Some((projectors, &stream)))
            .await;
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
        let _undriven = self
            .drive(store, since.as_ref(), Some((projectors, &stream)))
            .await;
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
        let _undriven = self.drive(store, since.as_ref(), None).await;
        purged
    }

    /// The bus over `store`, every receiver of the registry subscribed,
    /// driven from `since` (the restart read, when `None`) until it is
    /// quiet, the projectors `excused` names handed nothing of its stream
    /// ([`Host::excusing`]): why it did not, if it did not. A call through
    /// it drives from the cursor taken before the call; a start drives the
    /// restart read, so work a stopped run left owed is handed then.
    pub async fn drive<S>(
        &self,
        store: &S,
        since: Option<&ChangeCursor>,
        excused: Option<(&[String], &Cover)>,
    ) -> Result<(), Undriven>
    where
        S: Store + Outbox + Processed + Changes + FeedCursors,
    {
        let kernel = &self.kernel;
        // A drive is never polled: the bus's timer is unused.
        let following = angzarr_bus::Following::FullScan;
        // A read that fails is the store's failure: never a drive under
        // no identity.
        let identity = store.identity().await;
        let identity = identity.map_err(|cause| Undriven::Failed(KernelError::Store(cause)))?;
        let host = Host::new(store, kernel, kernel.time(), Duration::MAX, following);
        let mut host = host.restarting(store, store).identified(identity);
        if let Some((projectors, stream)) = excused {
            host = host.excusing(projectors, stream);
        }
        let mut bus = Bus::driven(host);
        bus.registered().map_err(Undriven::Refused)?;
        let since = match since {
            Some(cursor) => angzarr_bus::Since::After(cursor),
            None => angzarr_bus::Since::Restart,
        };
        let told = self.told;
        let report = move |report: &angzarr_bus::Report<'_>| {
            if let Some(told) = told {
                told(report);
            }
        };
        let drove = match self.served {
            true => bus.drive_served(since, report).await,
            false => bus.drive(since, report).await,
        };
        drove.map(drop).map_err(Undriven::Failed)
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

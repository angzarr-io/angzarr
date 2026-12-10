//! [`KernelEditions`]: the edge's command half over the kernel's EndEdition.

use std::sync::Arc;

use angzarr_coordinator::angzarr_coordinator_base::{Answer, Answered, Coded};
use angzarr_coordinator::{Commands, NoCommands, Reach, Served};
use angzarr_embedded::angzarr_ports::{BoxFuture, Editions};
use angzarr_embedded::v1::{CommandBook, ReferenceBook};
use angzarr_embedded::{Kernel, OnRetryable, Registry, Sampled, Wait};

use crate::Sample;

/// The kernel's EndEdition as the edge's command half: `Kernel::end_edition`
/// on `store`, sampled afresh for each call, retried as the kernel's
/// [`OnRetryable`] says. It serves no aggregate's inputs: a command or a
/// fact is refused as one not served, as [`NoCommands`] refuses it.
pub struct KernelEditions<S> {
    store: S,
    sample: Sample,
    retry: OnRetryable,
    wait: Option<Arc<dyn Wait>>,
    /// EndEdition calls no component: the kernel runs it over no registry.
    none: Registry,
}

impl<S> KernelEditions<S> {
    /// EndEdition on `store`, each call sampled by `sample`, under the
    /// kernel's default retries and its own wait.
    pub fn new(store: S, sample: impl Fn() -> Sampled + Send + Sync + 'static) -> Self {
        KernelEditions {
            store,
            sample: Arc::new(sample),
            retry: OnRetryable::default(),
            wait: None,
            none: Registry::new(),
        }
    }

    /// As [`KernelEditions::new`], retried as `retry` says.
    pub fn on_retryable(mut self, retry: OnRetryable) -> Self {
        self.retry = retry;
        self
    }

    /// As [`KernelEditions::new`], its backoffs waited out by `wait`.
    pub fn wait_with(mut self, wait: Arc<dyn Wait>) -> Self {
        self.wait = Some(wait);
        self
    }
}

impl<S> Served for KernelEditions<S> {
    fn reach(&self, _aggregate: &str) -> Reach {
        Reach::None
    }
}

impl<S: Editions> Commands for KernelEditions<S> {
    type Failure = Coded;

    fn unknown_aggregate(&self, aggregate: &str) -> Coded {
        NoCommands.unknown_aggregate(aggregate)
    }

    fn handle<'a>(&'a self, book: CommandBook) -> BoxFuture<'a, Result<Answer, Coded>> {
        NoCommands.handle(book)
    }

    fn record<'a>(&'a self, book: ReferenceBook) -> BoxFuture<'a, Result<Answered, Coded>> {
        NoCommands.record(book)
    }

    fn end_edition<'a>(&'a self, name: String) -> BoxFuture<'a, Result<(), Coded>> {
        Box::pin(async move {
            let kernel = Kernel::new(&self.none).on_retryable(self.retry);
            let kernel = match &self.wait {
                Some(wait) => kernel.wait_with(&**wait),
                None => kernel,
            };
            let sampled = (self.sample)();
            let ended = kernel.end_edition(&self.store, &name, &sampled).await;
            ended.map(|_| ()).map_err(|error| crate::coded(&error))
        })
    }
}

#[cfg(test)]
#[path = "editions.test.rs"]
mod tests;

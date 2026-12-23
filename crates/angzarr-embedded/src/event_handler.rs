//! An event handler as the hub runs it, on tasks of its own
//! ([`angzarr_bus::event_hub`]): a registered projector, policy, reactor or
//! process manager. Its step is not written: it parks every stream.

use std::sync::Arc;

use angzarr_bus::event_hub::{positions_of, Book, Handled, Handler, Positions, StreamKey};
use angzarr_ports::runtime_readiness::RuntimeConditions;
use angzarr_ports::{BoxFuture, Outbox};
use angzarr_proto::v1::Cover;
use angzarr_router::cpb::ProjectResponse;
use angzarr_router::error::CodedError;

use super::handle::Kernel;
use super::store::{Store, StoreError};

/// What a handler answered a book: a projector's answer, for the caller that
/// waits for it; none from any other handler, and where nothing was handed.
pub type Answered = Option<ProjectResponse>;

/// See the module.
pub struct EventHandler {
    name: String,
    sources: Vec<String>,
    positions: Arc<dyn Positions>,
}

impl EventHandler {
    /// Every event handler `kernel`'s registry holds, over `store`.
    pub fn all<S: Store + Outbox + 'static>(kernel: &Kernel, store: &Arc<S>) -> Vec<EventHandler> {
        let registry = kernel.registry();
        let policies = (registry.all_policies()).map(|one| (one.name(), one.sources()));
        let projectors =
            (registry.projectors().iter()).map(|one| (one.handler.name(), &one.sources[..]));
        let all = policies.chain(projectors);
        all.map(|(name, sources)| EventHandler {
            name: name.to_string(),
            sources: sources.to_vec(),
            positions: positions_of(Arc::clone(store), name),
        })
        .collect()
    }

    /// It, beginning no step while `conditions` hold UNWRITABLE.
    #[must_use]
    pub fn paused_by(self, _conditions: RuntimeConditions) -> EventHandler {
        self
    }

    /// Its registered name.
    pub fn name(&self) -> &str {
        &self.name
    }

    /// Where it stands on each stream.
    pub fn positions(&self) -> Arc<dyn Positions> {
        Arc::clone(&self.positions)
    }
}

impl Handler for EventHandler {
    type Answer = Answered;

    fn wants(&self, stream: &Cover) -> bool {
        self.sources.contains(&stream.aggregate)
    }

    fn takes_books(&self) -> bool {
        false
    }

    fn paused<'a>(&'a self, _: &'a StreamKey) -> BoxFuture<'a, Result<bool, StoreError>> {
        Box::pin(std::future::ready(Ok(false)))
    }

    fn handle(&self, _: Book) -> BoxFuture<'_, Handled<Answered>> {
        Box::pin(std::future::ready(Handled::Parked))
    }

    fn coded(&self, _: &StoreError) -> CodedError {
        CodedError::unhandled()
    }
}

#[cfg(test)]
#[path = "event_handler.test.rs"]
mod tests;

//! [`Events`]: a stream's events, read from the store a book at a time.

use std::sync::Arc;

use angzarr_ports::Codec;

use crate::DecodeOnce;

/// The store's events, each decoded once whichever handler reads it: one for
/// each store read, shared by its handlers. The store is read every time all
/// the same, so an event a purge deleted is never handed from memory.
pub struct Events<S> {
    store: Arc<S>,
    decoder: DecodeOnce<Arc<dyn Codec>>,
}

impl<S> Events<S> {
    /// The events of `store`, decoded by the application's `codec`; one it
    /// does not decode is carried as its bytes.
    pub fn new(store: Arc<S>, codec: Arc<dyn Codec>) -> Events<S> {
        Events {
            store,
            decoder: DecodeOnce::new(codec),
        }
    }

    pub(super) fn parts(&self) -> (&S, &DecodeOnce<Arc<dyn Codec>>) {
        (&self.store, &self.decoder)
    }
}

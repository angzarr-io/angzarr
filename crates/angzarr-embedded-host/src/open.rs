//! One open store as the application runs over it ([`Open`]): the store and
//! the settings its calls run on. It stands on no [`App`](crate::App), so
//! what it does for one store is built and tested over that store alone.

use std::sync::Arc;

use angzarr_embedded::angzarr_ports::Holds;
use angzarr_embedded::v1::ComponentReadiness;
use angzarr_embedded::{DeadLetterStore, Settings, StoreError};

/// One open store. See the module.
pub(crate) struct Open<S> {
    settings: Arc<Settings>,
    store: S,
}

impl<S> Open<S> {
    /// `store`, open, for the application of `settings`.
    pub(crate) fn new(settings: Arc<Settings>, store: S) -> Open<S> {
        Open { settings, store }
    }
}

impl<S: DeadLetterStore> Open<S> {
    /// Component `component`'s readiness now, read from this store. `None`
    /// for a name no component of the application has.
    pub(crate) async fn readiness(
        &self,
        component: &str,
    ) -> Result<Option<ComponentReadiness>, StoreError> {
        let Some(kind) = self.settings.registry().kind_of(component) else {
            return Ok(None);
        };
        let letters = self.store.letter_counts().await?.of(component);
        Ok(Some(letters.readiness(component, kind, Holds::default())))
    }
}

#[cfg(test)]
#[path = "open.test.rs"]
mod tests;

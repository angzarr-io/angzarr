//! What an application is built of, in one value: [`Settings`], filled once
//! by the host's builder and shared by every kernel made over it.

use std::sync::Arc;

use super::registry::Registry;

/// What an application's kernels run on.
pub struct Settings {
    registry: Arc<Registry>,
}

impl Settings {
    /// Over `registry`, every other setting its default.
    pub fn new(registry: impl Into<Arc<Registry>>) -> Settings {
        Settings {
            registry: registry.into(),
        }
    }

    /// Every component the application runs.
    pub fn registry(&self) -> &Registry {
        &self.registry
    }
}

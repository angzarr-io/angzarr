//! The suite over a broker in memory that does what a broker is to do: a check that
//! fails here is wrong, or the hub is.

use crate::model::Model;

mod feed {
    use super::*;

    angzarr_bus::bus_contract!(feed, #[tokio::test(start_paused = true)], Model::sound());
}

mod hub {
    use super::*;

    angzarr_bus::bus_contract!(hub, #[tokio::test(start_paused = true)], Model::sound());
}

/// Over the store in memory, as each store's own tests run it.
mod saves {
    use angzarr_ports::memory::MemoryStore;

    angzarr_bus::bus_contract!(saves, #[tokio::test(start_paused = true)], MemoryStore::new());
}

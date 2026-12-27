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

//! The application of one crate, started as its `main` starts it.

mod alarm;
mod ports;
mod program;
mod running;
mod stop;

use std::sync::Arc;

use angzarr_app::Starting;
use angzarr_build_alarms_app::Components;
use angzarr_build_alarms_app::default_offer::DefaultOffer;
use angzarr_build_alarms_app::default_offer_deadline::DefaultOfferDeadline;
use angzarr_embedded::testing::ManualTime;

/// `app` as src/main.rs has it, on a time that the test moves.
fn with_alarms(app: Starting, time: &Arc<ManualTime>) -> Starting {
    app.time(Arc::clone(time))
        .with(Components {
            offer: DefaultOffer::default(),
            offer_deadline: DefaultOfferDeadline,
        })
        .with_package(angzarr_scheduler::package)
}

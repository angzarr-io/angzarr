//! What the App tells its host of its event handlers.

use std::sync::Arc;
use std::time::Duration;

use angzarr_embedded::angzarr_router::cpb::ProjectorService;
use angzarr_embedded::testing::{Logged, LoggedEvent};
use angzarr_embedded::Registry;
use angzarr_ports::memory::MemoryStore;

use crate::counted::Logging;
use crate::described::{Described as _, Named};
use crate::seating::{registry, sampled, send, Broken, BROKEN};
use crate::App;

/// The table and the player, and `projector` of the table.
fn projecting(projector: impl ProjectorService + Named + 'static) -> Registry {
    let mut registry = registry();
    registry.handler_projector(&["table"], projector).unwrap();
    registry
}

/// Why (silent-error audit F1): what a handler that runs beside its store
/// fails on, no call answers. It is logged under the bus's target, whatever
/// the host's report callback, or a host that gave none hears nothing.
#[tokio::test(flavor = "multi_thread")]
async fn an_event_a_handler_failed_is_logged_with_no_report_callback() {
    let store = MemoryStore::new();
    let logged = Logged::new();
    let projector = Broken;
    let registered = projecting(projector);
    let app = App::builder(Arc::new(store.clone()), registered)
        .spawn_on(Arc::new(Logging(logged.clone())))
        .start()
        .await
        .expect("the App starts");
    let at = sampled(1);
    let call = app.handle(send("table", 1, "test.table.v1.Seat"), &at);
    call.await.expect("the call's own decision stands");
    app.quiet().await;

    let failed = logged.of(angzarr_embedded::log::BUS);
    let told = |outcome| {
        let ours = |line: &&LoggedEvent| line.field("outcome") == Some(outcome);
        let lines = failed.iter().filter(ours);
        lines
            .map(|line| line.field("subscription"))
            .collect::<Vec<_>>()
    };
    assert_eq!(told("dead_lettered"), [Some(BROKEN)], "{failed:?}");
    assert_eq!(told("tried"), [Some(BROKEN)], "{failed:?}");
    app.shutdown(Duration::ZERO).await;
}

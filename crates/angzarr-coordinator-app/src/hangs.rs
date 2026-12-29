//! Whether the business process hangs, and whether the upcaster does, for the liveness
//! probe of each one's own container: two more names on the health service of the
//! management port, which all containers of a pod share.
//!
//! Why: Kubernetes asks a socket nothing, and the author of the program would have to
//! put a command into its image, or listen on a port, for a probe of his own. The
//! coordinator asks the program already.

use std::sync::Arc;

use angzarr_coordinator_grpc::{Health, HealthStatus, Running};
use angzarr_embedded::Spawn;
use angzarr_embedded_host::Hangs;
use tokio::sync::watch;

/// NOT_SERVING while the business process hangs.
const COMPONENT: &str = "angzarr-component-liveness";

/// NOT_SERVING while the component's upcaster hangs.
const UPCASTER: &str = "angzarr-upcaster-liveness";

/// Both names answered on `management` from here on, each as `hangs` says.
pub async fn told(management: &Running, hangs: &Hangs, spawn: &Arc<dyn Spawn>) {
    for (name, mut hangs) in [(COMPONENT, hangs.logic()), (UPCASTER, hangs.upcaster())] {
        let health = management.health();
        said(&health, name, &mut hangs).await;
        spawn.spawn(Box::pin(async move {
            while hangs.changed().await.is_ok() {
                said(&health, name, &mut hangs).await;
            }
        }));
    }
}

/// `name` set on `health` as `hangs` says now.
async fn said(health: &Health, name: &str, hangs: &mut watch::Receiver<bool>) {
    let status = match *hangs.borrow_and_update() {
        true => HealthStatus::NotServing,
        false => HealthStatus::Serving,
    };
    health.set(name, status).await;
}

//! The program of the policy that reserves stock for an order.

use angzarr_component_serve::{Component, ServeError, terminated};
use angzarr_component_serve_app::{default_reservation::DefaultReservation, register_reservation};

#[tokio::main]
async fn main() -> Result<(), ServeError> {
    let at = std::env::var_os("ANGZARR_SOCKET");
    let component =
        Component::registered(|registry| register_reservation(registry, DefaultReservation))?;
    component.serve(at, terminated()?).await
}

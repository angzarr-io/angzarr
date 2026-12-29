//! The program of the policy that reserves stock for an order.

use angzarr_component_serve::{Component, ServeError, terminated};
use angzarr_component_serve_app::{adapters, default_reservation::DefaultReservation};

#[tokio::main]
async fn main() -> Result<(), ServeError> {
    let at = std::env::var_os("ANGZARR_SOCKET");
    let component = Component::registered(adapters::Reservation(DefaultReservation))?;
    component.serve(at, terminated()?).await
}

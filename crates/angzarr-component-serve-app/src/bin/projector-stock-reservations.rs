//! The program of the projector that writes a line for each reservation.

use angzarr_component_serve::{Component, ServeError, terminated};
use angzarr_component_serve_app::{
    default_reservations::DefaultReservations, register_reservations,
};

#[tokio::main]
async fn main() -> Result<(), ServeError> {
    let at = std::env::var_os("ANGZARR_SOCKET");
    let component =
        Component::registered(|registry| register_reservations(registry, DefaultReservations))?;
    component.serve(at, terminated()?).await
}

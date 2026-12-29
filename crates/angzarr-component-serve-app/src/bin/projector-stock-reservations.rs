//! The program of the projector that writes a line for each reservation.

use angzarr_component_serve::{Component, ServeError, terminated};
use angzarr_component_serve_app::{adapters, default_reservations::DefaultReservations};

#[tokio::main]
async fn main() -> Result<(), ServeError> {
    let at = std::env::var_os("ANGZARR_SOCKET");
    let component = Component::registered(adapters::Reservations(DefaultReservations))?;
    component.serve(at, terminated()?).await
}

//! The program of the order.

use angzarr_component_serve::{Component, ServeError, terminated};
use angzarr_component_serve_app::{adapters, default_order::DefaultOrder};

#[tokio::main]
async fn main() -> Result<(), ServeError> {
    let at = std::env::var_os("ANGZARR_SOCKET");
    let component = Component::registered(adapters::Order(DefaultOrder::default()))?;
    component.serve(at, terminated()?).await
}

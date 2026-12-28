//! The program of the stock.

use angzarr_component_serve::{Component, ServeError, terminated};
use angzarr_component_serve_app::{default_stock::DefaultStock, register_stock};

#[tokio::main]
async fn main() -> Result<(), ServeError> {
    let at = std::env::var_os("ANGZARR_SOCKET");
    let component =
        Component::registered(|registry| register_stock(registry, DefaultStock::default))?;
    component.serve(at, terminated()?).await
}

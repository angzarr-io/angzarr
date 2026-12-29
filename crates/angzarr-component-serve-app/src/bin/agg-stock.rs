//! The program of the stock.

use angzarr_component_serve::{Component, ServeError, terminated};
use angzarr_component_serve_app::{adapters, default_stock::DefaultStock};

#[tokio::main]
async fn main() -> Result<(), ServeError> {
    let at = std::env::var_os("ANGZARR_SOCKET");
    let component = Component::registered(adapters::Stock(DefaultStock::default()))?;
    component.serve(at, terminated()?).await
}

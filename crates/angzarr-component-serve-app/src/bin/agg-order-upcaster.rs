//! The program of the order's upcaster, for the orders that are stored in an older form.

use angzarr_component_serve::{Component, ServeError, terminated};
use angzarr_component_serve_app::old_orders;
use angzarr_embedded::Upcaster;

#[tokio::main]
async fn main() -> Result<(), ServeError> {
    let at = std::env::var_os("ANGZARR_SOCKET");
    let upcaster = Upcaster::new("order-upcaster", "order");
    let upcaster = old_orders::of_one(upcaster);
    Component::upcaster(upcaster).serve(at, terminated()?).await
}

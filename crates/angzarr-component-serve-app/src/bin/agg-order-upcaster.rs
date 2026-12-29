//! The program of the order's upcaster: an order placed before the shop took more than
//! one of an item at a time is one of it.

use angzarr_component_serve::{Component, ServeError, terminated};
use angzarr_component_serve_app::wire::shop::{v0, v1};
use angzarr_embedded::Upcaster;

#[tokio::main]
async fn main() -> Result<(), ServeError> {
    let at = std::env::var_os("ANGZARR_SOCKET");
    let upcaster = Upcaster::new("order-upcaster", "order");
    let upcaster = upcaster.rule(|old: v0::OrderPlaced| {
        Ok(v1::OrderPlaced {
            item: old.item,
            quantity: 1,
        })
    });
    Component::upcaster(upcaster).serve(at, terminated()?).await
}

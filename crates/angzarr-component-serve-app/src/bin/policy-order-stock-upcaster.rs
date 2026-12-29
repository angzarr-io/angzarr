//! The program of the upcaster of the policy, which knows the orders of today alone: for an
//! order of an older form that waited in the broker while the policy's release came. The
//! coordinator of the orders brings each that is read later to its form of today itself.

use angzarr_component_serve::{Component, ServeError, terminated};
use angzarr_component_serve_app::old_orders;
use angzarr_embedded::Upcaster;

#[tokio::main]
async fn main() -> Result<(), ServeError> {
    let at = std::env::var_os("ANGZARR_SOCKET");
    let upcaster = Upcaster::new("order-stock-upcaster", "policy-order-stock");
    let upcaster = old_orders::of_one(upcaster);
    Component::upcaster(upcaster).serve(at, terminated()?).await
}

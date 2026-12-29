//! The program of the reactor that has a receipt printed for each order, by the
//! printer at PRINTER, `printer:9100` unless set.

use angzarr_component_serve::{Component, ServeError, terminated};
use angzarr_component_serve_app::{
    default_receipts::DefaultReceipts, printer::Printer, register_receipts,
};

#[tokio::main]
async fn main() -> Result<(), ServeError> {
    let at = std::env::var_os("ANGZARR_SOCKET");
    let printer = std::env::var("PRINTER").map(Printer::at);
    let receipts = DefaultReceipts {
        printer: printer.unwrap_or_default(),
    };
    let component = Component::registered(|registry| register_receipts(registry, receipts))?;
    component.serve(at, terminated()?).await
}

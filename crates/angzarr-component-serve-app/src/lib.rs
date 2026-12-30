//! A shop whose components are a program each (`src/bin`): the order, the stock,
//! the policy that reserves stock for an order, the projector that writes a
//! line for each reservation, the reactor that has a receipt printed for each
//! order, and the ingester that records what the bank says was paid; and beside the order's and the policy's, one each that knows the orders of an
//! older form. Their layers are generated from one proto, their
//! logic written here; no program knows a store, a bus or another program.
//! The printer and the bank are programs too, and no part of the application: the world
//! outside.

angzarr_embedded::include_generated!();

pub mod bank;
pub mod bank_payments;
pub mod default_order;
pub mod default_receipts;
pub mod default_reservation;
pub mod default_reservations;
pub mod default_stock;
pub mod old_orders;
pub mod printer;

/// The alarm that an order's time to be paid is over: written once, for the policy that
/// sets it and the order that knows it again.
pub const PAYMENT: &str = "payment";

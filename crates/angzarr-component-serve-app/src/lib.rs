//! A shop whose components are a program each (`src/bin`): the order, the stock,
//! the policy that reserves stock for an order, and the projector that writes a
//! line for each reservation; and beside the order's, one that knows the orders of an
//! older form. Their layers are generated from one proto, their
//! logic written here; no program knows a store, a bus or another program.

angzarr_embedded::include_generated!();

pub mod default_order;
pub mod default_reservation;
pub mod default_reservations;
pub mod default_stock;

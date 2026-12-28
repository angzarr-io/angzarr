//! The aggregates of an application with alarms: an order, which is cancelled if
//! nobody pays it in time, a payment, which takes alarms too, and returns, which
//! take none. Their layers are generated from a proto that imports the
//! scheduler's.

angzarr_embedded::include_generated!();

pub mod default_order;
pub mod default_payment;
pub mod default_returns;

/// The alarm that an order's time to be paid is over: written once, for the
/// policy that sets it and the order that knows it again.
pub const PAYMENT: &str = "payment";

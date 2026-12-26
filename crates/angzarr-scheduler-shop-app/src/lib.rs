//! The aggregates of an application with alarms: an order, which is cancelled if
//! nobody pays it in time, a payment, which takes alarms too, and returns, which
//! take none. Their layers are generated from a proto that imports the
//! scheduler's.

pub mod wire {
    include!(concat!(env!("OUT_DIR"), "/shop.v1.rs"));
}
pub mod domain {
    include!(concat!(env!("OUT_DIR"), "/shop.v1.domain.rs"));
}
include!(concat!(env!("OUT_DIR"), "/angzarr-adapters.rs"));
include!(concat!(env!("OUT_DIR"), "/angzarr-register.rs"));

pub mod default_order;
pub mod default_payment;
pub mod default_returns;

/// The alarm that an order's time to be paid is over: written once, for the
/// policy that sets it and the order that knows it again.
pub const PAYMENT: &str = "payment";

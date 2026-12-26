//! An application with alarms: the policy that sets an order's, generated and
//! written here, over the shop's aggregates and the scheduler, each a crate of
//! its own.

pub mod domain {
    include!(concat!(env!("OUT_DIR"), "/angzarr-policies.domain.rs"));
}
include!(concat!(env!("OUT_DIR"), "/angzarr-adapters.rs"));
include!(concat!(env!("OUT_DIR"), "/angzarr-register.rs"));

pub mod default_payment_deadline;

// The application's components, its alarms told that they are due by hand.
#[cfg(test)]
#[path = "alarms.test.rs"]
mod alarms;

// The same as a host builds it, over a stop and a start.
#[cfg(test)]
#[path = "hosted.test.rs"]
mod hosted;

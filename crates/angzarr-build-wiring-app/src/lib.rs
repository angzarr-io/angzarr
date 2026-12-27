//! The wiring fixture's policies and reactor on angzarr-embedded: the wiring
//! layer, adapters and register() of the policies each way between approvals and
//! the scheduler, and of the reactor between them, generated alone (decision
//! 14.153), their implementations written here. Its `register` registers these
//! only: the host composes it with each aggregate crate's own.

pub mod domain {
    include!(concat!(env!("OUT_DIR"), "/angzarr-policies.domain.rs"));
}
include!(concat!(env!("OUT_DIR"), "/angzarr-adapters.rs"));
include!(concat!(env!("OUT_DIR"), "/angzarr-register.rs"));

pub mod default_approvals_scheduler_policy;
pub mod default_scheduler_approvals_policy;
pub mod default_slot_renewer;

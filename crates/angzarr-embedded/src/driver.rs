//! Which driver hands a bus's item to the kernel (decision 14.171;
//! angzarr-project's `bus-interface.md` §8): a served bus's task, or a
//! driven bus's caller ([`angzarr_bus::Item::driven`]). What differs is
//! only what becomes of a handler's failure, and each difference is one
//! method here, so a ruling still open with the owner changes one line.
//!
//! - **Served**: a failure follows the retry policy and the handler's
//!   failure setting ([`OnHandlerFailure`](crate::OnHandlerFailure)):
//!   retried, dead-lettered, passed, parked or halted.
//! - **Driven**: nothing in a call retries, backs off or holds a delivery,
//!   and a handler run inline has no failure setting: a failure leaves the
//!   handler's position at the event, its work owed, handed again at its
//!   stream's next event or the next start; a permanent one is
//!   dead-lettered as well.

/// Which driver hands an item. See the module.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Driver {
    /// A served bus's task.
    Served,
    /// The caller's call, driving the bus until it is quiet.
    Driven,
}

impl Driver {
    /// The driver of `item`.
    pub(crate) fn of(item: &angzarr_bus::Item<'_>) -> Driver {
        match item.driven {
            true => Driver::Driven,
            false => Driver::Served,
        }
    }

    /// Whether a step's failure moves its position past the event. Driven:
    /// never, its work owed. A permanent failure is dead-lettered under
    /// either driver; driven, its position stays at the event as well, with
    /// no park mark, so a replay of the letter and the stream's next event
    /// may each run it again, the position deciding once (the owner's
    /// ruling on decision 14.171, Q1).
    pub(crate) fn moves_past(self) -> bool {
        self == Driver::Served
    }

    /// Whether a handler's failure setting (SKIP, PARK, HALT) decides where
    /// its position goes after a failure. Driven: not, the position stays.
    /// A setting configured on a handler run sync is ignored, never refused
    /// at start (the owner's ruling on decision 14.171, Q2).
    pub(crate) fn follows_setting(self) -> bool {
        self == Driver::Served
    }

    /// Whether a step's retryable failure is run again within the step.
    /// Driven: never (nothing in a call retries).
    pub(crate) fn retries(self) -> bool {
        self == Driver::Served
    }
}

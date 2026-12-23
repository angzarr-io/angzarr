//! What hands a handler its event (decision 14.171), and what that changes of
//! its failure: each difference is one method here.
//!
//! - **Its tasks**: the hub's ([`EventHandler`](crate::EventHandler)): a
//!   failure that may pass is retried shortly and then held, for as long as
//!   it takes, with no letter; any other, an input that does not decode
//!   among them, is dead-lettered and follows the failure setting
//!   ([`OnHandlerFailure`](crate::OnHandlerFailure)).
//! - **A call**: an operator's replay of a letter, or a relay of owed
//!   outputs. A failure that may pass is dead-lettered once its retries are
//!   spent, for nothing hands the event again; an input that does not decode
//!   is passed.

/// What hands a handler its event. See the module.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Driver {
    /// A call that ends with the step.
    Call,
    /// The hub, on the handler's own tasks.
    OnTasks,
}

impl Driver {
    /// Whether a failure that may pass is dead-lettered once its retries are
    /// spent. On tasks never: its stream is held and tried again.
    pub(crate) fn letters_transient(self) -> bool {
        self == Driver::Call
    }

    /// Whether an input the handler cannot decode is passed whatever its
    /// failure setting says. On tasks the setting decides (the owner's ruling
    /// 44).
    pub(crate) fn passes_undecodable(self) -> bool {
        self != Driver::OnTasks
    }
}

//! A component's caller: [`LocalClient`].

use std::marker::PhantomData;
use std::time::Duration;

use angzarr_ports::{BoxFuture, MaybeSend};
use angzarr_proto::v1::Cover;
use angzarr_proto::CodedError;

/// How long a call may take, from when it is made: no bound, or a span
/// timed on the component's [`Time`](angzarr_ports::Time).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Deadline(Option<Duration>);

impl Deadline {
    /// The call waits for its answer.
    pub const NONE: Deadline = Deadline(None);

    /// A call not answered within `span` is answered
    /// `ANGZARR_REASON_DEADLINE_PASSED`.
    pub fn within(span: Duration) -> Deadline {
        Deadline(Some(span))
    }
}

/// A caller's handle on a component. Clones reach the same one.
pub struct LocalClient<Req, Resp> {
    of: PhantomData<fn(Req) -> Resp>,
}

impl<Req, Resp> Clone for LocalClient<Req, Resp> {
    fn clone(&self) -> Self {
        LocalClient { of: PhantomData }
    }
}

impl<Req: MaybeSend + 'static, Resp: MaybeSend + 'static> LocalClient<Req, Resp> {
    /// Ask `request` of `stream`, and await its one answer. The call is made
    /// when the future is first polled, and a refusal is ready at that poll:
    /// it never waits for a place. The future borrows nothing.
    ///
    /// # Errors
    ///
    /// The step's own, or one of the component's:
    ///
    /// - `ANGZARR_REASON_COMPONENT_BUSY`: too many calls wait; nothing ran.
    /// - `ANGZARR_REASON_COMPONENT_STOPPED`: it was stopped, or a task of it
    ///   was dropped with the call.
    /// - `ANGZARR_REASON_DEADLINE_PASSED`: the call was not answered in time.
    ///   Its write may have begun, and then it lands.
    /// - `ANGZARR_REASON_UNHANDLED_HANDLER_ERROR`: the step panicked.
    pub fn call(
        &self,
        stream: Cover,
        request: Req,
        deadline: Deadline,
    ) -> BoxFuture<'static, Result<Resp, CodedError>> {
        let _ = (stream, request, deadline.0);
        unimplemented!("LocalClient::call")
    }
}

#[cfg(test)]
#[path = "local.test.rs"]
mod tests;

//! The ordinary port before the component is there: the port answers from the start,
//! and says that it is too early.

use angzarr_coordinator::angzarr_coordinator_base::Answer;
use angzarr_coordinator::{Commands, Exposure, Served};
use angzarr_embedded::angzarr_proto_transport_distributed::v1::DistributedReason;
use angzarr_embedded::v1::CommandBook;
use angzarr_embedded::{BoxFuture, CodedError};

/// What is answered for `aggregate` until its component is there.
pub fn registered(aggregate: &str) -> CodedError {
    let reason = DistributedReason::ComponentNotRegistered;
    let named = reason.args().iter();
    let args = named.map(|arg| (arg.to_string(), aggregate.to_string()));
    CodedError::surfaced(reason.as_str_name(), reason.surface(), args)
}

/// No aggregate yet: each is answered as one that may be there soon, so its caller
/// sends the same again.
pub struct NotYet;

impl Served for NotYet {
    fn exposure(&self) -> &Exposure {
        Exposure::to_nobody()
    }
}

impl Commands for NotYet {
    type Failure = CodedError;

    fn unknown_aggregate(&self, aggregate: &str) -> CodedError {
        registered(aggregate)
    }

    fn handle<'a>(&'a self, book: CommandBook) -> BoxFuture<'a, Result<Answer, CodedError>> {
        let cover = book.cover.unwrap_or_default();
        Box::pin(async move { Err(self.unknown_aggregate(&cover.aggregate)) })
    }
}

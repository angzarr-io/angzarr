//! [`ServedApp`]: an embedded application as the edge's command half.

use std::sync::Arc;

use angzarr_coordinator::angzarr_coordinator_base::{Answer, Answered, CodedError, Written};
use angzarr_coordinator::{Commands, Exposure, Served, Synced};
use angzarr_embedded::angzarr_ports::BoxFuture;
use angzarr_embedded::angzarr_proto_transport_distributed::v1::{
    command_result, command_sync_result, Accepted, AcceptedSync, HandleSyncRequest,
    RecordSyncRequest,
};
use angzarr_embedded::v1::{CommandBook, ReferenceBook};
use angzarr_embedded::{CommandHandlerCoordinatorService, Deadline, KernelError, Malformed};
use angzarr_embedded_host::{coded, App, Stores};

/// An application of one store as the edge's command half: a command is
/// `App::handle` (`HandleSync`: `App::handle_sync`), a fact `App::record`
/// (`RecordSync`: `App::record_sync`), each run under the
/// App's own retries and wait. Each aggregate is served at its exposure
/// ([`App::exposure`]), so the edge refuses one not exposed to where a
/// request arrived as it refuses one nobody serves.
pub struct ServedApp<R: Stores> {
    app: Arc<App<R>>,
}

impl<R: Stores> ServedApp<R> {
    /// `app`, as the edge's.
    pub fn new(app: Arc<App<R>>) -> Self {
        ServedApp { app }
    }
}

impl<R: Stores> Served for ServedApp<R> {
    fn exposure(&self) -> &Exposure {
        self.app.exposure()
    }
}

/// An accepted input, as the App answered it.
fn answered(accepted: Accepted) -> Answered {
    Answered {
        delivery: accepted.delivery(),
        events: accepted.events,
    }
}

/// [`answered`], with what each handler made of it that was waited for.
fn synced(accepted: AcceptedSync) -> Synced {
    Synced {
        answered: Answered {
            delivery: accepted.delivery(),
            events: accepted.events,
        },
        results: accepted.results,
    }
}

/// The answer of a command: the App always gives one.
fn given<T>(answer: Option<T>) -> T {
    answer.unwrap_or_else(|| unreachable!("a command is accepted or refused"))
}

impl<R: Stores<Key = ()>> Commands for ServedApp<R> {
    type Failure = CodedError;

    fn unknown_aggregate(&self, aggregate: &str) -> CodedError {
        coded(&KernelError::Malformed(Malformed::UnknownAggregate {
            aggregate: aggregate.to_string(),
        }))
    }

    fn handle<'a>(&'a self, book: CommandBook) -> BoxFuture<'a, Result<Answer, CodedError>> {
        Box::pin(async move {
            let app: &dyn CommandHandlerCoordinatorService = &*self.app;
            let result = app.handle(&book, Deadline::NONE).await?;
            let serialization = result.serialization;
            Ok(match given(result.answer) {
                command_result::Answer::Accepted(accepted) => Answer::Accepted(answered(accepted)),
                command_result::Answer::Refused(payload) => Answer::Refused(Written {
                    payload,
                    serialization,
                }),
            })
        })
    }

    fn record<'a>(&'a self, book: ReferenceBook) -> BoxFuture<'a, Result<Answered, CodedError>> {
        Box::pin(async move {
            let app: &dyn CommandHandlerCoordinatorService = &*self.app;
            app.record(&book, Deadline::NONE).await.map(answered)
        })
    }

    fn handle_sync<'a>(
        &'a self,
        book: CommandBook,
        handlers: Vec<String>,
    ) -> BoxFuture<'a, Result<Answer<Synced>, CodedError>> {
        Box::pin(async move {
            let request = HandleSyncRequest {
                command: Some(book),
                handlers,
            };
            let app: &dyn CommandHandlerCoordinatorService = &*self.app;
            let result = app.handle_sync(&request, Deadline::NONE).await?;
            let serialization = result.serialization;
            Ok(match given(result.answer) {
                command_sync_result::Answer::Accepted(accepted) => {
                    Answer::Accepted(synced(accepted))
                }
                command_sync_result::Answer::Refused(payload) => Answer::Refused(Written {
                    payload,
                    serialization,
                }),
            })
        })
    }

    fn record_sync<'a>(
        &'a self,
        book: ReferenceBook,
        handlers: Vec<String>,
    ) -> BoxFuture<'a, Result<Synced, CodedError>> {
        Box::pin(async move {
            let request = RecordSyncRequest {
                fact: Some(book),
                handlers,
            };
            let app: &dyn CommandHandlerCoordinatorService = &*self.app;
            app.record_sync(&request, Deadline::NONE).await.map(synced)
        })
    }
}

#[cfg(test)]
#[path = "served.test.rs"]
pub(crate) mod tests;

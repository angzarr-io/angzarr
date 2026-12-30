//! What an [`App`] answers as the coordinator of its aggregates
//! ([`CommandHandlerCoordinatorService`]): to the edge that serves it, and to a
//! client in this program, which it answers alike.

use std::convert::Infallible;
use std::future::Future;
use std::task::Poll;
use std::time::Duration;

use angzarr_coordinator::angzarr_coordinator_base::{by_recovery, DiagnosticToWire};
use angzarr_embedded::angzarr_ports::BoxFuture;
use angzarr_embedded::v1::{CommandBook, Cover, EventBook, ReferenceBook};
use angzarr_embedded::{
    Answer, CodedError, CommandHandlerCoordinatorService, Deadline, Failure, Handled, HandledSync,
    KernelError, Time, TimeLimit, Timestamp,
};
use angzarr_proto_transport_distributed::v1::{
    command_result, command_sync_result, Accepted, AcceptedSync, CommandResult, CommandSyncResult,
    HandleSyncRequest, RecordSyncRequest,
};

use crate::{App, Stores};

/// `error` as a coordinator answers it: as the kernel codes it
/// ([`KernelError::as_coded`]: a store's failure, by the coordinators' one
/// table, and a failure with a spec key); any other with its own code and
/// args, under the status its recovery names ([`by_recovery`]).
pub fn coded(error: &KernelError) -> CodedError {
    error.as_coded().unwrap_or_else(|| {
        CodedError::from_diagnostic(by_recovery(error.recovery()), &error.to_wire())
    })
}

/// A failed call as a coordinator answers it.
fn failed(failure: &Failure<Infallible>) -> CodedError {
    match failure {
        Failure::Rejected(never) => match *never {},
        Failure::Kernel(error) => coded(error),
    }
}

/// The events of `handled` that the stream `cover` names recorded: an empty book
/// under its cover where none were, and no book where another coordinator's answer
/// came without them.
fn events(handled: &Handled, cover: Option<Cover>) -> Option<EventBook> {
    if handled.events_left_out() {
        return None;
    }
    let mut books = handled.books().into_iter();
    let book = books.find(|book| book.cover == cover);
    Some(book.unwrap_or(EventBook {
        cover,
        ..EventBook::default()
    }))
}

fn accepted(handled: &Handled, cover: Option<Cover>) -> Accepted {
    Accepted {
        delivery: handled.delivery().into(),
        events: events(handled, cover),
    }
}

fn accepted_sync(synced: HandledSync, cover: Option<Cover>) -> AcceptedSync {
    AcceptedSync {
        delivery: synced.handled.delivery().into(),
        events: events(&synced.handled, cover),
        results: synced.results,
    }
}

/// What `call` answers by `deadline`, on `time` ([`by`]).
async fn within<T>(
    time: &dyn Time,
    deadline: Deadline,
    call: impl Future<Output = Result<T, Failure<Infallible>>>,
) -> Result<T, CodedError> {
    let call = async { call.await.map_err(|failure| failed(&failure)) };
    by(time, deadline, call).await
}

/// What `call` answers by `deadline`, on `time`. A call that is given up has
/// written nothing, or its write is finished without it (`crate::door`): sent
/// again under the same id, it is one all the same.
pub(crate) async fn by<T>(
    time: &dyn Time,
    deadline: Deadline,
    call: impl Future<Output = Result<T, CodedError>>,
) -> Result<T, CodedError> {
    let timed = deadline
        .span()
        .map(|span| Duration::from(TimeLimit::from(span)))
        .map(|span| {
            (
                time.sleep(span),
                time.now().checked_add(span).unwrap_or(Timestamp::MAX),
            )
        });
    let mut call = std::pin::pin!(call);
    let Some((mut timer, fell)) = timed else {
        return call.await;
    };
    std::future::poll_fn(|cx| {
        if let Poll::Ready(answer) = call.as_mut().poll(cx) {
            return Poll::Ready(answer);
        }
        (timer.as_mut().poll(cx)).map(|()| Err(CodedError::deadline_passed(fell)))
    })
    .await
}

/// The application as the coordinator of its aggregates, for a client in this
/// program: each call is one from outside, answered as the coordinator of
/// another program answers it, and nothing of it is encoded. It stands behind no
/// exposure and no gate: those are the edge's (angzarr-embedded-serve).
impl<R: Stores<Key = ()>> CommandHandlerCoordinatorService for App<R> {
    fn handle<'a>(
        &'a self,
        book: &'a CommandBook,
        deadline: Deadline,
    ) -> BoxFuture<'a, Result<CommandResult, CodedError>> {
        Box::pin(async move {
            let call = App::handle(self, book.clone());
            Ok(match within(self.time(), deadline, call).await? {
                Answer::Accepted(handled) => {
                    let accepted = accepted(&handled, book.cover.clone());
                    CommandResult {
                        answer: Some(command_result::Answer::Accepted(accepted)),
                        serialization: None,
                    }
                }
                Answer::Refused(rejected) => {
                    let refusal = rejected.written();
                    CommandResult {
                        answer: Some(command_result::Answer::Refused(refusal.payload)),
                        serialization: refusal.serialization,
                    }
                }
            })
        })
    }

    fn handle_sync<'a>(
        &'a self,
        request: &'a HandleSyncRequest,
        deadline: Deadline,
    ) -> BoxFuture<'a, Result<CommandSyncResult, CodedError>> {
        Box::pin(async move {
            let book = request.command.clone().unwrap_or_default();
            let cover = book.cover.clone();
            let call = App::handle_sync(self, book, &request.handlers);
            Ok(match within(self.time(), deadline, call).await? {
                Answer::Accepted(synced) => {
                    let accepted = accepted_sync(synced, cover);
                    CommandSyncResult {
                        answer: Some(command_sync_result::Answer::Accepted(accepted)),
                        serialization: None,
                    }
                }
                Answer::Refused(rejected) => {
                    let refusal = rejected.written();
                    CommandSyncResult {
                        answer: Some(command_sync_result::Answer::Refused(refusal.payload)),
                        serialization: refusal.serialization,
                    }
                }
            })
        })
    }

    fn record<'a>(
        &'a self,
        book: &'a ReferenceBook,
        deadline: Deadline,
    ) -> BoxFuture<'a, Result<Accepted, CodedError>> {
        Box::pin(async move {
            let call = App::record(self, book.clone());
            let handled = within(self.time(), deadline, call).await?;
            Ok(accepted(&handled, book.cover.clone()))
        })
    }

    fn record_sync<'a>(
        &'a self,
        request: &'a RecordSyncRequest,
        deadline: Deadline,
    ) -> BoxFuture<'a, Result<AcceptedSync, CodedError>> {
        Box::pin(async move {
            let book = request.fact.clone().unwrap_or_default();
            let cover = book.cover.clone();
            let call = App::record_sync(self, book, &request.handlers);
            let synced = within(self.time(), deadline, call).await?;
            Ok(accepted_sync(synced, cover))
        })
    }
}

#[cfg(test)]
#[path = "answer.test.rs"]
mod tests;

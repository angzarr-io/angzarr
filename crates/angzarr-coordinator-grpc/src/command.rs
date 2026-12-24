//! `CommandHandlerCoordinatorService` through the gate: commands by `Handle`
//! and `HandleSync`, each OK whenever the business answered, accepted or
//! refused (decision 14.124); facts by `Record` and `RecordSync`, answered
//! accepted (a fact is never refused). Every input RPC takes either provenance
//! (decision 14.121; command-handling.md §10).

use angzarr_coordinator::{Commands, Gate, Served, Synced};
use angzarr_coordinator_base::{Answer, Answered};
use angzarr_proto::v1::handler_result::Outcome;
use angzarr_proto::v1::{AlreadyHandled, CommandBook, HandlerResult, Projection, ReferenceBook};
use angzarr_proto_transport_distributed::v1::command_handler_coordinator_service_server::CommandHandlerCoordinatorService;
use angzarr_proto_transport_distributed::v1::{
    command_result, command_sync_result, Accepted, AcceptedSync, CommandResult, CommandSyncResult,
    HandleSyncRequest, RecordSyncRequest,
};
use tonic::{Request, Response, Status};

use crate::edge::Presented;
use crate::{status_of, Edge};

/// An accepted input as the wire's `Accepted`.
fn accepted(answered: Answered) -> Accepted {
    Accepted {
        events: answered.events,
        delivery: answered.delivery.into(),
    }
}

/// An accepted input, waited for, as the wire's `AcceptedSync`.
fn accepted_sync(synced: Synced) -> AcceptedSync {
    AcceptedSync {
        events: synced.answered.events,
        delivery: synced.answered.delivery.into(),
        results: synced.projections.into_iter().map(result_of).collect(),
    }
}

/// A named projector's projection as its result on the wire: what it
/// answered, or, with no body, that it had handled the events before.
fn result_of(projection: Projection) -> HandlerResult {
    let outcome = match projection.projection {
        Some(entry) => Outcome::Answered(entry),
        None => Outcome::AlreadyHandled(AlreadyHandled {}),
    };
    HandlerResult {
        handler: projection.projector,
        outcome: Some(outcome),
    }
}

/// The business's answer to a command as `Handle` answers it.
fn command_result(answer: Answer) -> CommandResult {
    CommandResult {
        answer: Some(match answer {
            Answer::Accepted(answered) => command_result::Answer::Accepted(accepted(answered)),
            Answer::Refused(refusal) => command_result::Answer::Refused(refusal),
        }),
    }
}

/// The business's answer to a command as `HandleSync` answers it.
fn command_sync_result(answer: Answer<Synced>) -> CommandSyncResult {
    CommandSyncResult {
        answer: Some(match answer {
            Answer::Accepted(synced) => {
                command_sync_result::Answer::Accepted(accepted_sync(synced))
            }
            Answer::Refused(refusal) => command_sync_result::Answer::Refused(refusal),
        }),
    }
}

#[tonic::async_trait]
impl<C, R, G> CommandHandlerCoordinatorService for Edge<C, R, G>
where
    C: Commands + Served + 'static,
    R: Send + Sync + 'static,
    G: Gate + 'static,
{
    async fn handle(
        &self,
        request: Request<CommandBook>,
    ) -> Result<Response<CommandResult>, Status> {
        let presented = Presented::of(&request)?;
        let session = self.session(&presented).await?;
        let answer = session
            .handle(request.into_inner())
            .await
            .map_err(|failure| status_of(&failure))?;
        Ok(Response::new(command_result(answer)))
    }

    /// As `handle`, waiting for the named handlers: an absent command is
    /// the empty book, refused by the gate as `Handle` refuses it.
    async fn handle_sync(
        &self,
        request: Request<HandleSyncRequest>,
    ) -> Result<Response<CommandSyncResult>, Status> {
        let presented = Presented::of(&request)?;
        let session = self.session(&presented).await?;
        let HandleSyncRequest { command, handlers } = request.into_inner();
        let answer = session
            .handle_sync(command.unwrap_or_default(), handlers)
            .await
            .map_err(|failure| status_of(&failure))?;
        Ok(Response::new(command_sync_result(answer)))
    }

    async fn record(&self, request: Request<ReferenceBook>) -> Result<Response<Accepted>, Status> {
        let presented = Presented::of(&request)?;
        let session = self.session(&presented).await?;
        let answered = session
            .record(request.into_inner())
            .await
            .map_err(|failure| status_of(&failure))?;
        Ok(Response::new(accepted(answered)))
    }

    /// As `record`, waiting for the named handlers: an absent fact is the
    /// empty book, refused by the gate as `Record` refuses it.
    async fn record_sync(
        &self,
        request: Request<RecordSyncRequest>,
    ) -> Result<Response<AcceptedSync>, Status> {
        let presented = Presented::of(&request)?;
        let session = self.session(&presented).await?;
        let RecordSyncRequest { fact, handlers } = request.into_inner();
        let synced = session
            .record_sync(fact.unwrap_or_default(), handlers)
            .await
            .map_err(|failure| status_of(&failure))?;
        Ok(Response::new(accepted_sync(synced)))
    }
}

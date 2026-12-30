//! What an operator calls ([`serve_admin`]): `ReadinessAdminService`,
//! `DeadLetterQueueService`, `StreamAdminService` and `SuspensionAdminService`,
//! over an embedded application. `GetComponentReadiness` is
//! `App::component_readiness`, `CatchUp` `App::catch_up`, `ListDeadLetters`
//! `App::dead_letters`, `ReplayDeadLetters` `App::put_back`,
//! `DiscardDeadLetter` `App::discard_dead_letter`, `ResumeSuspension`
//! `App::resume_suspension`, `EndStream` `App::end_stream` and `DeleteStream`
//! `App::delete_stream`, which a handler of another process calls too;
//! `ListComponentReadiness`, `SuspendStream` and `SuspendAggregate` are not
//! built, and say so. A stream of answers has each as it
//! comes, polled by the connection it goes over, so a caller who leaves drops
//! it, and the act ends after the event in hand. `GetRuntimeReadiness` is
//! angzarr-coordinator-grpc's, over the App's own conditions.
//!
//! Nothing here asks who is calling: these are an operator's calls, for a
//! listener of the operator's own, never the one the application's clients
//! reach.

use std::pin::Pin;
use std::sync::Arc;

use angzarr_coordinator::angzarr_coordinator_base::DiagnosticToWire;
use angzarr_coordinator::Unimplemented;
use angzarr_coordinator_grpc::{RuntimeReadiness, Server};
use angzarr_embedded::angzarr_proto_transport_distributed::v1::dead_letter_queue_service_server::{
    DeadLetterQueueService, DeadLetterQueueServiceServer,
};
use angzarr_embedded::angzarr_proto_transport_distributed::v1::readiness_admin_service_server::{
    ReadinessAdminService, ReadinessAdminServiceServer,
};
use angzarr_embedded::angzarr_proto_transport_distributed::v1::stream_admin_service_server::{
    StreamAdminService, StreamAdminServiceServer,
};
use angzarr_embedded::angzarr_proto_transport_distributed::v1::suspension_admin_service_server::{
    SuspensionAdminService, SuspensionAdminServiceServer,
};
use angzarr_embedded::angzarr_proto_transport_distributed::v1::{
    CatchUpRequest, DeleteStreamResponse, DiscardDeadLetterRequest, DiscardDeadLetterResponse,
    EndStreamRequest, EndStreamResponse, GetComponentReadinessRequest, GetRuntimeReadinessRequest,
    ListComponentReadinessRequest, ListComponentReadinessResponse, ListDeadLettersRequest,
    ListDeadLettersResponse, ReplayDeadLettersRequest, ReplayedDeadLetter, ResumeSuspensionRequest,
    StreamCatchUp, SuspendAggregateRequest, SuspendStreamRequest,
};
use angzarr_embedded::{v1, CatchUpError, CodedError, DeadLetterStore};
use angzarr_embedded_host::{App, Stores};
use angzarr_proto_status::to_status;
use futures_util::{stream, Stream};
use tonic::{Request, Response, Status};

/// `server`, serving what an operator asks of `app` on every listener. It
/// serves `GetRuntimeReadiness` too, so a server of it takes no
/// [`RuntimeReadiness`] of its own.
pub fn serve_admin<R>(server: Server, app: &Arc<App<R>>) -> Server
where
    R: Stores<Key = ()> + 'static,
    R::Store: DeadLetterStore,
{
    let letters = Letters(Arc::clone(app));
    let readiness = Readiness {
        app: Arc::clone(app),
        runtime: RuntimeReadiness::new(app.runtime_conditions()),
    };
    server
        .add_service(ReadinessAdminServiceServer::new(readiness))
        .add_service(DeadLetterQueueServiceServer::new(letters))
        .add_service(StreamAdminServiceServer::new(Streams(Arc::clone(app))))
        .add_service(SuspensionAdminServiceServer::new(Suspensions(Arc::clone(
            app,
        ))))
}

/// What a call answers one by one, polled by its connection.
type Answers<T> = Pin<Box<dyn Stream<Item = Result<T, Status>> + Send>>;

/// `error` as a caller is answered it.
fn refused(error: CatchUpError) -> Status {
    to_status(&match error {
        CatchUpError::Away(error) => error,
        error => CodedError::from_diagnostic(error.status(), &error.to_wire()),
    })
}

/// What `operation` is answered, which is not built.
fn unbuilt(operation: &'static str) -> Status {
    to_status(&Unimplemented { operation }.coded())
}

/// `app`'s `ReadinessAdminService`.
struct Readiness<R: Stores> {
    app: Arc<App<R>>,
    /// What angzarr-coordinator-grpc answers of a runtime.
    runtime: RuntimeReadiness,
}

#[tonic::async_trait]
impl<R> ReadinessAdminService for Readiness<R>
where
    R: Stores<Key = ()> + 'static,
{
    async fn list_component_readiness(
        &self,
        request: Request<ListComponentReadinessRequest>,
    ) -> Result<Response<ListComponentReadinessResponse>, Status> {
        self.runtime.list_component_readiness(request).await
    }

    async fn get_component_readiness(
        &self,
        request: Request<GetComponentReadinessRequest>,
    ) -> Result<Response<v1::ComponentReadiness>, Status> {
        let component = &request.get_ref().component;
        let stands = self.app.component_readiness(component).await;
        stands.map(Response::new).map_err(|error| to_status(&error))
    }

    async fn get_runtime_readiness(
        &self,
        request: Request<GetRuntimeReadinessRequest>,
    ) -> Result<Response<v1::RuntimeReadiness>, Status> {
        self.runtime.get_runtime_readiness(request).await
    }

    type CatchUpStream = Answers<StreamCatchUp>;

    async fn catch_up(
        &self,
        request: Request<CatchUpRequest>,
    ) -> Result<Response<Answers<StreamCatchUp>>, Status> {
        let CatchUpRequest { component, scope } = request.into_inner();
        let caught = self.app.catch_up(&component, scope).await;
        let answers = stream::unfold(caught.map_err(refused)?, |mut caught| async {
            let answer = caught.next().await?;
            Some((answer.map_err(refused), caught))
        });
        Ok(Response::new(Box::pin(answers)))
    }
}

/// `App`'s `DeadLetterQueueService`.
struct Letters<R: Stores>(Arc<App<R>>);

#[tonic::async_trait]
impl<R> DeadLetterQueueService for Letters<R>
where
    R: Stores<Key = ()> + 'static,
    R::Store: DeadLetterStore,
{
    async fn list_dead_letters(
        &self,
        request: Request<ListDeadLettersRequest>,
    ) -> Result<Response<ListDeadLettersResponse>, Status> {
        let listed = self.0.dead_letters(request.get_ref()).await;
        listed.map(Response::new).map_err(|error| to_status(&error))
    }

    type ReplayDeadLettersStream = Answers<ReplayedDeadLetter>;

    async fn replay_dead_letters(
        &self,
        request: Request<ReplayDeadLettersRequest>,
    ) -> Result<Response<Answers<ReplayedDeadLetter>>, Status> {
        let letters = self.0.put_back(request.into_inner().which).await;
        let letters = letters.map_err(|error| to_status(&error))?;
        let answers = stream::unfold(letters, |mut letters| async {
            let answer = letters.next().await?;
            Some((answer.map_err(|error| to_status(&error)), letters))
        });
        Ok(Response::new(Box::pin(answers)))
    }

    async fn discard_dead_letter(
        &self,
        request: Request<DiscardDeadLetterRequest>,
    ) -> Result<Response<DiscardDeadLetterResponse>, Status> {
        let id = request.get_ref().id;
        let discarded = self.0.discard_dead_letter(id).await;
        let answer = discarded.map(|()| DiscardDeadLetterResponse {});
        (answer.map(Response::new)).map_err(|error| to_status(&error))
    }
}

/// `App`'s `StreamAdminService`.
struct Streams<R: Stores>(Arc<App<R>>);

#[tonic::async_trait]
impl<R: Stores<Key = ()> + 'static> StreamAdminService for Streams<R> {
    async fn end_stream(
        &self,
        request: Request<EndStreamRequest>,
    ) -> Result<Response<EndStreamResponse>, Status> {
        let answered = self.0.end_stream(request.get_ref()).await;
        (answered.map(Response::new)).map_err(|error| to_status(&error))
    }

    async fn delete_stream(
        &self,
        request: Request<v1::DeleteStreamRequest>,
    ) -> Result<Response<DeleteStreamResponse>, Status> {
        let answered = self.0.delete_stream(request.get_ref()).await;
        (answered.map(Response::new)).map_err(|error| to_status(&error))
    }
}

/// `App`'s `SuspensionAdminService`.
struct Suspensions<R: Stores>(Arc<App<R>>);

#[tonic::async_trait]
impl<R: Stores<Key = ()> + 'static> SuspensionAdminService for Suspensions<R> {
    async fn suspend_stream(
        &self,
        _: Request<SuspendStreamRequest>,
    ) -> Result<Response<v1::Suspension>, Status> {
        Err(unbuilt("suspend_stream"))
    }

    async fn suspend_aggregate(
        &self,
        _: Request<SuspendAggregateRequest>,
    ) -> Result<Response<v1::Suspension>, Status> {
        Err(unbuilt("suspend_aggregate"))
    }

    async fn resume_suspension(
        &self,
        request: Request<ResumeSuspensionRequest>,
    ) -> Result<Response<()>, Status> {
        let answered = self.0.resume_suspension(request.get_ref()).await;
        (answered.map(Response::new)).map_err(|error| to_status(&error))
    }
}

#[cfg(test)]
#[path = "admin.test.rs"]
pub(crate) mod tests;

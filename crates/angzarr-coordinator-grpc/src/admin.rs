//! `EditionAdminService` through the gate: `EndEdition` (an administration
//! the principal's allowlist must list, else PERMISSION_DENIED) to the
//! command half's `end_edition`; `ForkStream`, `EndStream`, `DeleteStream` and
//! `ListEditions` are UNIMPLEMENTED with a typed status.

use angzarr_coordinator::{Commands, Gate, Served};
use angzarr_proto::v1::{DeleteStreamRequest, EventRef};
use angzarr_proto_transport_distributed::v1::edition_admin_service_server::EditionAdminService;
use angzarr_proto_transport_distributed::v1::{
    DeleteStreamResponse, EndEditionRequest, EndStreamRequest, EndStreamResponse,
    ForkStreamRequest, ListEditionsRequest, ListEditionsResponse,
};
use tonic::{Request, Response, Status};

use crate::edge::{unimplemented, Presented};
use crate::{status_of, Edge};

#[tonic::async_trait]
impl<C, R, G> EditionAdminService for Edge<C, R, G>
where
    C: Commands + Served + 'static,
    R: Send + Sync + 'static,
    G: Gate + 'static,
{
    async fn fork_stream(
        &self,
        _request: Request<ForkStreamRequest>,
    ) -> Result<Response<EventRef>, Status> {
        Err(unimplemented("fork_stream"))
    }

    async fn end_stream(
        &self,
        _request: Request<EndStreamRequest>,
    ) -> Result<Response<EndStreamResponse>, Status> {
        Err(unimplemented("end_stream"))
    }

    async fn delete_stream(
        &self,
        _request: Request<DeleteStreamRequest>,
    ) -> Result<Response<DeleteStreamResponse>, Status> {
        Err(unimplemented("delete_stream"))
    }

    async fn list_editions(
        &self,
        _request: Request<ListEditionsRequest>,
    ) -> Result<Response<ListEditionsResponse>, Status> {
        Err(unimplemented("list_editions"))
    }

    /// OK only when every stream of the edition has ended; UNAVAILABLE and
    /// the caller calls again otherwise (the command half's to retry inside
    /// the call, edition-meta-events.md §4).
    async fn end_edition(
        &self,
        request: Request<EndEditionRequest>,
    ) -> Result<Response<()>, Status> {
        let presented = Presented::of(&request)?;
        let session = self.session(&presented).await?;
        session
            .end_edition(request.into_inner().name)
            .await
            .map_err(|failure| status_of(&failure))?;
        Ok(Response::new(()))
    }
}

//! `DeleteStream` on the port of the calls: a handler in another pod, whose answer to
//! an event is a delete, sends it as it sends its commands. An operator's delete, and
//! every other call of his, stays on the management port, which a network rule can close.
//!
//! What tells the two apart is that a handler's names the handler and the event that led
//! to it. That sorts them and guards nothing: who calls is not asked here either.

use std::sync::Arc;

use angzarr_embedded::angzarr_proto_transport_distributed::v1::stream_admin_service_server::StreamAdminService;
use angzarr_embedded::angzarr_proto_transport_distributed::v1::{
    DeleteStreamResponse, EndStreamRequest, EndStreamResponse,
};
use angzarr_embedded::angzarr_router::error::Code;
use angzarr_embedded::v1::DeleteStreamRequest;
use angzarr_embedded::{CodedError, DiagnosticToWire as _};
use angzarr_embedded_host::App;
use angzarr_proto_status::to_status;
use angzarr_store_postgres::PostgresStore;
use tonic::{Request, Response, Status};

use crate::error::AppError;
use crate::not_yet;

/// The deletes that handlers send, for `App`, once it is there.
pub struct Deletes(pub Option<Arc<App<Arc<PostgresStore>>>>);

/// What an operator is told who asks for `call` here.
fn operators(call: &'static str) -> Status {
    let refused = AppError::OperatorsCall { call };
    let refused = CodedError::from_diagnostic(Code::InvalidArgument, &refused.to_wire());
    to_status(&refused)
}

#[tonic::async_trait]
impl StreamAdminService for Deletes {
    async fn delete_stream(
        &self,
        request: Request<DeleteStreamRequest>,
    ) -> Result<Response<DeleteStreamResponse>, Status> {
        let request = request.get_ref();
        if request.produced.is_none() {
            return Err(operators("DeleteStream"));
        }
        let answered = match &self.0 {
            Some(app) => app.delete_stream(&(), request).await,
            None => {
                let stream = request.stream.clone().unwrap_or_default();
                Err(not_yet::registered(&stream.aggregate))
            }
        };
        (answered.map(Response::new)).map_err(|error| to_status(&error))
    }

    async fn end_stream(
        &self,
        _: Request<EndStreamRequest>,
    ) -> Result<Response<EndStreamResponse>, Status> {
        Err(operators("EndStream"))
    }
}

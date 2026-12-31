//! The calls of an ingester's program to its coordinator in the same process
//! ([`App::ingester_in`]), each passing the application's door.

use std::sync::Arc;

use angzarr_coordinator::angzarr_coordinator_base::Refusal as _;
use angzarr_embedded::angzarr_proto::{BoxFuture, CodedError, Deadline};
use angzarr_embedded::angzarr_router::error::Code;
use angzarr_embedded::{DiagnosticToWire as _, Misconfigured, StoreError};
use angzarr_proto::unreachable::Logic;
use angzarr_proto_transport_distributed::v1::{
    IngestRequest, IngestResponse, IngestService, PositionRequest, PositionResponse,
};

use crate::answer::by;
use crate::app::App;
use crate::door::AtDoor;
use crate::stores::Stores;

/// See [`App::ingester_in`].
pub(crate) fn calls<R>(
    app: &Arc<App<R>>,
    key: &R::Key,
    name: &str,
) -> Result<impl IngestService + Clone + use<R>, Misconfigured>
where
    R: Stores + 'static,
    R::Key: 'static,
{
    let component = name.to_string();
    if !app.registry().catalog().ingesters().contains(&component) {
        return Err(Misconfigured::UnknownComponent { component });
    }
    Ok(Passing {
        app: Arc::clone(app),
        key: key.clone(),
        name: component,
    })
}

/// One ingester's coordinator, behind the door.
struct Passing<R: Stores> {
    app: Arc<App<R>>,
    key: R::Key,
    name: String,
}

impl<R: Stores> Clone for Passing<R> {
    fn clone(&self) -> Self {
        Passing {
            app: Arc::clone(&self.app),
            key: self.key.clone(),
            name: self.name.clone(),
        }
    }
}

impl<R> Passing<R>
where
    R: Stores + 'static,
    R::Key: 'static,
{
    /// `asks`, made of the ingester's coordinator over its open store, answered by
    /// `deadline`.
    async fn passed<T, F>(
        &self,
        deadline: Deadline,
        asks: impl FnOnce(Arc<dyn IngestService>) -> F + Send + 'static,
    ) -> Result<T, CodedError>
    where
        T: Send + 'static,
        F: std::future::Future<Output = Result<T, CodedError>> + Send,
    {
        let name = self.name.clone();
        let call = |open: Arc<crate::open::Open<R::Store>>, store: AtDoor<R::Store>| async move {
            let calls = open.kernel.ingester(&Arc::new(store), &name);
            let calls = calls.map_err(|unknown| {
                CodedError::from_diagnostic(Code::Internal, &unknown.to_wire())
            })?;
            asks(Arc::new(calls)).await
        };
        let refusals = (
            std::convert::identity as fn(CodedError) -> _,
            |error: StoreError| error.coded(),
        );
        let to = (Logic::Component(&self.name), None);
        let passed = self.app.passed_to(&self.key, to, call, refusals);
        by(self.app.time(), deadline, passed).await
    }
}

impl<R> IngestService for Passing<R>
where
    R: Stores + 'static,
    R::Key: 'static,
{
    fn position<'a>(
        &'a self,
        request: &'a PositionRequest,
        deadline: Deadline,
    ) -> BoxFuture<'a, Result<PositionResponse, CodedError>> {
        let request = request.clone();
        Box::pin(self.passed(deadline, move |calls| async move {
            calls.position(&request, deadline).await
        }))
    }

    fn ingest<'a>(
        &'a self,
        request: &'a IngestRequest,
        deadline: Deadline,
    ) -> BoxFuture<'a, Result<IngestResponse, CodedError>> {
        let request = request.clone();
        Box::pin(self.passed(deadline, move |calls| async move {
            calls.ingest(&request, deadline).await
        }))
    }
}

#[cfg(test)]
#[path = "ingester.test.rs"]
mod tests;

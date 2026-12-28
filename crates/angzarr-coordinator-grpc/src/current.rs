//! What a running server serves, and can be given anew ([`Running::serves`]).
//!
//! [`Running::serves`]: crate::Running::serves

use std::sync::{Arc, PoisonError, RwLock};
use std::task::{Context, Poll};

use tonic::codegen::http;
use tonic::codegen::Service;
use tonic::service::Routes;

/// The services of every listener of one server: a request goes to those that are
/// there when it comes, on a connection opened before them too.
#[derive(Clone)]
pub(crate) struct Current(Arc<RwLock<Routes>>);

impl Current {
    pub(crate) fn new(routes: Routes) -> Current {
        Current(Arc::new(RwLock::new(routes.prepare())))
    }

    /// `routes` from the next request on; the calls under way go on.
    pub(crate) fn replace(&self, routes: Routes) {
        let mut current = self.0.write().unwrap_or_else(PoisonError::into_inner);
        *current = routes.prepare();
    }
}

impl Service<http::Request<tonic::body::Body>> for Current {
    type Response = <Routes as Service<http::Request<tonic::body::Body>>>::Response;
    type Error = <Routes as Service<http::Request<tonic::body::Body>>>::Error;
    type Future = <Routes as Service<http::Request<tonic::body::Body>>>::Future;

    /// Always ready: each request is answered by services of its own, asked in
    /// [`Service::call`], and a router's are always ready.
    fn poll_ready(&mut self, _: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, request: http::Request<tonic::body::Body>) -> Self::Future {
        let current = self.0.read().unwrap_or_else(PoisonError::into_inner);
        let mut routes = current.clone();
        drop(current);
        routes.call(request)
    }
}

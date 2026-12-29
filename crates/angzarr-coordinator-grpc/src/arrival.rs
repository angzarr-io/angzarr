//! The arrival a request came in under, as its listener declared it.
//!
//! [`Arrival`] and [`Reach`] are the coordinator edge's own types (this
//! crate re-exports them): the same two arrivals and the same admission
//! rule the gate applies. [`arrival_for_bind`] is the listener's default.

use std::net::SocketAddr;
use std::pin::Pin;
use std::task::{Context, Poll};

pub use angzarr_coordinator::{Arrival, Reach};
use angzarr_ports::trace::{self, Brought};
use angzarr_proto_status::call::trace_of;
use tonic::codegen::{http, Service};
use tonic::server::NamedService;
use tonic::Request;

/// What a TCP listener bound to `addr` declares unless told otherwise:
/// loopback for a loopback address, ip for any other.
pub fn arrival_for_bind(addr: SocketAddr) -> Arrival {
    if addr.ip().is_loopback() {
        Arrival::Loopback
    } else {
        Arrival::Ip
    }
}

/// The arrival the listener `request` came in on declared. A request that
/// carries none (a service called without a [`Server`](crate::Server) or a
/// [`DeclareArrival`]) is [`Arrival::Ip`], the arrival that reaches least.
pub fn arrival_of<T>(request: &Request<T>) -> Arrival {
    request
        .extensions()
        .get::<Arrival>()
        .copied()
        .unwrap_or(Arrival::Ip)
}

/// `inner`, every request it is handed carrying `arrival` as the arrival
/// its listener declared ([`arrival_of`]), and handled in the trace that its headers
/// name ([`trace`]): what every listener of a
/// [`Server`](crate::Server) wraps its services in, and what a host that
/// serves angzarr's services from a tonic server of its own wraps them in
/// (`tonic::transport::Server::builder().add_service(DeclareArrival::new(edge,
/// Arrival::Loopback))`). A service it does not wrap answers every request
/// as [`Arrival::Ip`], the arrival that reaches least.
#[derive(Clone, Debug)]
pub struct DeclareArrival<S> {
    inner: S,
    arrival: Arrival,
}

impl<S> DeclareArrival<S> {
    /// `inner`, its requests declared `arrival`.
    pub fn new(inner: S, arrival: Arrival) -> DeclareArrival<S> {
        DeclareArrival { inner, arrival }
    }
}

impl<S: NamedService> NamedService for DeclareArrival<S> {
    const NAME: &'static str = S::NAME;
}

impl<S, B> Service<http::Request<B>> for DeclareArrival<S>
where
    S: Service<http::Request<B>>,
{
    type Response = S::Response;
    type Error = S::Error;
    type Future = Brought<Pin<Box<S::Future>>>;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.inner.poll_ready(cx)
    }

    fn call(&mut self, mut request: http::Request<B>) -> Self::Future {
        request.extensions_mut().insert(self.arrival);
        let trace = trace_of(request.headers());
        trace::brought(trace, Box::pin(self.inner.call(request)))
    }
}

#[cfg(test)]
#[path = "arrival.test.rs"]
mod tests;

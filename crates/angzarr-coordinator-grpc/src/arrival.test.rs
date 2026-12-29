use std::convert::Infallible;
use std::future::Future;
use std::net::SocketAddr;
use std::sync::Arc;

use super::*;

/// Loopback addresses (v4 and v6) default to loopback, every other address,
/// the unspecified ones included, to ip.
#[test]
fn a_bind_address_declares_loopback_only_when_it_is_one() {
    let table = [
        ("127.0.0.1:1", Arrival::Loopback),
        ("127.9.9.9:1", Arrival::Loopback),
        ("[::1]:1", Arrival::Loopback),
        ("0.0.0.0:1", Arrival::Ip),
        ("[::]:1", Arrival::Ip),
        ("10.0.0.5:1", Arrival::Ip),
        ("192.168.1.2:1", Arrival::Ip),
    ];
    for (addr, arrival) in table {
        let addr: SocketAddr = addr.parse().unwrap();
        assert_eq!(arrival_for_bind(addr), arrival, "{addr}");
    }
}

/// What a listener inserted is what a handler reads; a request that has
/// none reads as the arrival that reaches least.
#[test]
fn a_request_without_a_declared_arrival_reads_as_ip() {
    let mut request = tonic::Request::new(());
    assert_eq!(arrival_of(&request), Arrival::Ip);
    request.extensions_mut().insert(Arrival::Loopback);
    assert_eq!(arrival_of(&request), Arrival::Loopback);
}

/// Answers the trace that it is called in, once it is polled.
#[derive(Clone)]
struct Tells;

impl Service<http::Request<()>> for Tells {
    type Response = Option<Arc<trace::TraceContext>>;
    type Error = Infallible;
    type Future = Pin<Box<dyn Future<Output = Result<Self::Response, Infallible>> + Send>>;

    fn poll_ready(&mut self, _: &mut Context<'_>) -> Poll<Result<(), Infallible>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, _: http::Request<()>) -> Self::Future {
        Box::pin(async { Ok(trace::taken()) })
    }
}

/// Why (MANAGE-TRACE-001, C-2403): a request is handled in the trace that its caller
/// names, or a trace ends where a program does; and one that names none is handled as
/// any other.
#[tokio::test]
async fn a_request_is_handled_in_the_trace_that_its_headers_name() {
    let asked = |request: http::Request<()>| async move {
        let mut service = DeclareArrival::new(Tells, Arrival::Ip);
        service.call(request).await.unwrap()
    };
    let request = || http::Request::builder();
    let headers = [("traceparent", "00-aa-bb-01"), ("tracestate", "a=b")];
    let traced = headers
        .into_iter()
        .fold(request(), |request, (name, value)| {
            request.header(name, value)
        });
    let place = asked(traced.body(()).unwrap()).await.expect("its trace");
    assert_eq!(place.headers().collect::<Vec<_>>(), headers);
    assert_eq!(asked(request().body(()).unwrap()).await, None);
}

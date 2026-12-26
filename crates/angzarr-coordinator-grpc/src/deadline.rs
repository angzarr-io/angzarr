//! A call's deadline, kept by the server: the shorter of the caller's own
//! (its `grpc-timeout`) and the listener's request timeout
//! ([`Listener::request_timeout`](crate::Listener::request_timeout)). A
//! call its handler has not answered by then is answered
//! `ANGZARR_REASON_DEADLINE_PASSED`, DEADLINE_EXCEEDED, its arg `deadline`
//! the instant the deadline fell (the call's arrival plus its time, RFC 3339
//! in UTC with a trailing `Z`; decision 14.156), and its handler is
//! dropped. The arrival is the host's clock's, and the wait what passes on the
//! host's time ([`Time::steady`]), whatever its clock is set to. A streaming
//! response is timed until its headers, not over its body.
//!
//! tonic's server (0.14.9) keeps the caller's `grpc-timeout` as well, in a
//! layer around every service that no setting of its builder removes and
//! no service is outside of, and answers its own cut CANCELLED ("Timeout
//! expired"), with no key. A [`Deadline`] is inside it, starts its timer
//! first, for the same time or a shorter one, and is polled before tonic's
//! timer, so a call past its deadline is mostly answered here. Not always:
//! tonic reads the call and then its own timer within one poll, and a timer
//! that fires between the two reads (the timer driver runs on another
//! worker) is tonic's cut. A call whose caller sent no `grpc-timeout` has
//! no tonic timer, and its cut at the request timeout is always keyed.

use std::convert::Infallible;
use std::future::Future;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Duration;

use angzarr_ports::{BoxFuture, Time, TimeLimit, Timestamp};
use angzarr_proto::CodedError;
use angzarr_proto_status::{call, to_status};
use tonic::body::Body;
use tonic::codegen::{http, Service};

/// The header a caller's own deadline travels in (gRPC over HTTP/2).
const GRPC_TIMEOUT: &str = "grpc-timeout";

/// `inner`, every call it serves cut at its deadline.
#[derive(Clone)]
pub(crate) struct Deadline<S> {
    inner: S,
    /// The listener's request timeout, if it has one.
    limit: Option<Duration>,
    /// The host's time, the deadline's clock and timer.
    time: Arc<dyn Time>,
}

impl<S> Deadline<S> {
    /// `inner`, each call cut at the shorter of its caller's deadline and
    /// `limit`.
    pub(crate) fn new(inner: S, limit: Option<Duration>, time: Arc<dyn Time>) -> Deadline<S> {
        Deadline { inner, limit, time }
    }
}

impl<S> Service<http::Request<Body>> for Deadline<S>
where
    S: Service<http::Request<Body>, Response = http::Response<Body>, Error = Infallible>,
    S::Future: Send + 'static,
{
    type Response = http::Response<Body>;
    type Error = Infallible;
    type Future = BoxFuture<'static, Result<http::Response<Body>, Infallible>>;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Infallible>> {
        self.inner.poll_ready(cx)
    }

    fn call(&mut self, request: http::Request<Body>) -> Self::Future {
        let within = shorter(grpc_timeout(request.headers()), self.limit);
        let answer = self.inner.call(request);
        let Some(within) = within else {
            return Box::pin(answer);
        };
        match self.time.now().checked_add(within).ok() {
            Some(fell) => cut_at(answer, Arc::clone(&self.time), (within, fell)),
            // Past the last instant a clock can name: no deadline at all.
            None => Box::pin(answer),
        }
    }
}

/// `answer`, or once `within` has passed on `time`, the host's, the answer
/// that the deadline `fell` passed. The wait is counted from the call's
/// arrival, now, not from when the answer is first polled.
fn cut_at<F>(
    answer: F,
    time: Arc<dyn Time>,
    (within, fell): (Duration, Timestamp),
) -> BoxFuture<'static, Result<http::Response<Body>, Infallible>>
where
    F: Future<Output = Result<http::Response<Body>, Infallible>> + Send + 'static,
{
    let mut answer = Box::pin(answer);
    let arrived = time.steady();
    let mut timer = Box::pin(async move {
        let passed = time.steady().saturating_sub(arrived);
        time.sleep(within.saturating_sub(passed)).await;
    });
    Box::pin(std::future::poll_fn(move |cx| {
        if let Poll::Ready(answered) = answer.as_mut().poll(cx) {
            return Poll::Ready(answered);
        }
        timer.as_mut().poll(cx).map(|()| Ok(deadline_passed(fell)))
    }))
}

/// The answer to a call whose deadline, `fell`, passed:
/// `ANGZARR_REASON_DEADLINE_PASSED` with the instant.
fn deadline_passed(fell: Timestamp) -> http::Response<Body> {
    to_status(&CodedError::deadline_passed(fell)).into_http()
}

/// The shorter of two deadlines, or the one there is.
fn shorter(caller: Option<Duration>, limit: Option<Duration>) -> Option<Duration> {
    match (caller, limit) {
        (Some(caller), Some(limit)) => Some(caller.min(limit)),
        (caller, limit) => caller.or(limit),
    }
}

/// The caller's `grpc-timeout`, read as tonic's server reads it, so every
/// deadline tonic keeps is kept here, for the same time. None when there is
/// none or it cannot be read, as for tonic.
fn grpc_timeout(headers: &http::HeaderMap) -> Option<Duration> {
    let sent = call::timeout(headers.get(GRPC_TIMEOUT)?.to_str().ok()?)?;
    Some(TimeLimit::from(sent).into())
}

#[cfg(test)]
#[path = "deadline.test.rs"]
mod tests;

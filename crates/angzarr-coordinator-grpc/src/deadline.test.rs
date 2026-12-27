//! A call's deadline, forced on the service alone, no transport around it:
//! a call past its caller's own deadline is answered that it passed, naming
//! the instant; the shorter of the caller's deadline and the request
//! timeout is the one kept; a call answered in time is its handler's
//! answer; the `grpc-timeout` header is read as gRPC over HTTP/2 writes it.
//! No test waits on the clock for a race: each waits for an outcome,
//! bounded by a guard far shorter than the long deadline it must not keep.

use std::convert::Infallible;
use std::task::{Context, Poll};
use std::time::{Duration, SystemTime};

use angzarr_ports::BoxFuture;
use angzarr_proto::v1::{reason_args, AngzarrReason};
use tonic::body::Body;
use tonic::codegen::{http, Service};

use super::{grpc_timeout, shorter, Deadline, GRPC_TIMEOUT};
use angzarr_proto_status::from_status;

/// A deadline short enough to be forced at once.
const SHORT: Duration = Duration::from_millis(100);

/// A deadline no test may keep: the guard ends first.
const LONG: Duration = Duration::from_secs(3600);

/// How long a test waits for an answer before it fails.
const GUARD: Duration = Duration::from_secs(60);

/// The header the answering handler marks its answer with.
const MARK: &str = "x-answered";

/// A handler that never answers.
#[derive(Clone)]
struct Hung;

impl Service<http::Request<Body>> for Hung {
    type Response = http::Response<Body>;
    type Error = Infallible;
    type Future = BoxFuture<'static, Result<http::Response<Body>, Infallible>>;

    fn poll_ready(&mut self, _: &mut Context<'_>) -> Poll<Result<(), Infallible>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, _: http::Request<Body>) -> Self::Future {
        Box::pin(std::future::pending())
    }
}

/// A handler that answers at once, its answer marked.
#[derive(Clone)]
struct Answers;

impl Service<http::Request<Body>> for Answers {
    type Response = http::Response<Body>;
    type Error = Infallible;
    type Future = BoxFuture<'static, Result<http::Response<Body>, Infallible>>;

    fn poll_ready(&mut self, _: &mut Context<'_>) -> Poll<Result<(), Infallible>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, _: http::Request<Body>) -> Self::Future {
        Box::pin(async {
            Ok(http::Response::builder()
                .header(MARK, "yes")
                .body(Body::empty())
                .expect("a response"))
        })
    }
}

/// A call, its caller's `grpc-timeout` set when there is one.
fn call(grpc_timeout: Option<&str>) -> http::Request<Body> {
    let mut request = http::Request::builder();
    if let Some(value) = grpc_timeout {
        request = request.header(GRPC_TIMEOUT, value);
    }
    request.body(Body::empty()).expect("a request")
}

/// `service`'s answer to `request`, within the guard.
async fn answer<S>(mut service: Deadline<S>, request: http::Request<Body>) -> http::Response<Body>
where
    S: Service<http::Request<Body>, Response = http::Response<Body>, Error = Infallible>,
    S::Future: Send + 'static,
{
    let answering = service.call(request);
    match tokio::time::timeout(GUARD, answering).await {
        Ok(Ok(response)) => response,
        Ok(Err(never)) => match never {},
        Err(_) => panic!("no answer within {GUARD:?}"),
    }
}

/// The instant an answer says a call's deadline passed: DEADLINE_EXCEEDED
/// under `ANGZARR_REASON_DEADLINE_PASSED`, its `deadline` RFC 3339 in UTC.
fn passed_at(response: &http::Response<Body>) -> SystemTime {
    let key = AngzarrReason::DeadlinePassed.as_str_name();
    let status = tonic::Status::from_header_map(response.headers()).expect("a status");
    assert_eq!(status.code(), tonic::Code::DeadlineExceeded, "{status:?}");
    assert_eq!(status.message(), key);
    let info = from_status(&status);
    assert_eq!(info.key, key);
    let deadline = &info.args[reason_args::DEADLINE];
    assert!(deadline.ends_with('Z'), "{deadline} is in UTC");
    let at: prost_types::Timestamp = deadline.parse().expect("RFC 3339");
    SystemTime::try_from(at).expect("an instant")
}

/// Why: decision 14.156, the server answers `ANGZARR_REASON_DEADLINE_PASSED`
/// when it cuts a call at its caller's `grpc-timeout`, naming the instant
/// it fell (the call's arrival plus the timeout), so every runtime gives
/// the same keyed answer; tonic's own cut is a bare CANCELLED.
#[tokio::test]
async fn a_call_past_its_callers_own_deadline_is_answered_that_it_passed() {
    let sent = SystemTime::now();
    let response = answer(Deadline::new(Hung, None, tokio_time()), call(Some("100m"))).await;
    let answered = SystemTime::now();
    let fell = passed_at(&response);
    assert!(
        sent + SHORT <= fell && fell <= answered,
        "{fell:?} is the arrival plus {SHORT:?}: sent {sent:?}, answered {answered:?}"
    );
}

/// Why: a call is cut at whichever deadline comes first, its caller's or
/// the listener's request timeout (as tonic keeps them, the shorter
/// winning); keeping the longer would hold a call its caller or the
/// listener has already given up on.
#[tokio::test]
async fn the_shorter_of_the_callers_deadline_and_the_request_timeout_is_kept() {
    for (limit, header) in [(LONG, "100m"), (SHORT, "1H")] {
        let sent = SystemTime::now();
        let response = answer(
            Deadline::new(Hung, Some(limit), tokio_time()),
            call(Some(header)),
        )
        .await;
        let answered = SystemTime::now();
        let fell = passed_at(&response);
        assert!(
            sent + SHORT <= fell && fell <= answered,
            "limit {limit:?}, header {header}: {fell:?} is the arrival plus {SHORT:?}"
        );
    }
}

/// The host's time on tokio's timer ([`OnTokio`](crate::on_tokio::OnTokio)).
fn tokio_time() -> std::sync::Arc<dyn angzarr_ports::Time> {
    std::sync::Arc::new(crate::on_tokio::OnTokio::new())
}

/// The host's time standing at an instant, every wait on it already over.
struct Passed(angzarr_ports::Timestamp);

impl angzarr_ports::Time for Passed {
    fn sleep(&self, _after: Duration) -> BoxFuture<'_, ()> {
        Box::pin(std::future::ready(()))
    }

    fn now(&self) -> angzarr_ports::Timestamp {
        self.0
    }

    fn steady(&self) -> Duration {
        Duration::ZERO
    }

    fn draw(&self) -> f64 {
        0.5
    }
}

/// Why: a library waits only on its host's time. A call's deadline is
/// kept on the host's clock and timer: the instant it fell is the host's
/// now plus the time it had, and a host whose time has passed it cuts the
/// call at once, however long the deadline (never on tokio's own timer).
#[tokio::test]
async fn a_calls_deadline_is_kept_on_the_hosts_time() {
    let instant = |at: SystemTime| {
        let since = at.duration_since(SystemTime::UNIX_EPOCH);
        angzarr_ports::Timestamp::UNIX_EPOCH + since.expect("past 1970")
    };
    let arrived = SystemTime::UNIX_EPOCH + Duration::from_secs(1_000_000);
    let time = std::sync::Arc::new(Passed(instant(arrived)));
    let response = answer(Deadline::new(Hung, Some(LONG), time), call(None)).await;
    assert_eq!(passed_at(&response), arrived + LONG);
}

/// Why: a request timeout past the last instant there is is a deadline like any
/// other, kept, and its answer names that instant.
#[tokio::test]
async fn a_deadline_past_the_last_instant_falls_there() {
    let time = std::sync::Arc::new(Leaps::default());
    let service = Deadline::new(Hung, Some(Duration::MAX), time.clone());
    let last = angzarr_ports::Timestamp::MAX;
    let fell = passed_at(&answer(service, call(None)).await);
    let since = fell.duration_since(SystemTime::UNIX_EPOCH).unwrap();
    assert_eq!(angzarr_ports::Timestamp::UNIX_EPOCH + since, last);
    assert_eq!(*time.slept.lock().unwrap(), [Duration::MAX]);
}

/// The host's time whose clock is set an hour forward after each reading,
/// while none passes; each sleep is noted, and over at once.
#[derive(Default)]
struct Leaps {
    read: std::sync::atomic::AtomicU32,
    slept: std::sync::Mutex<Vec<Duration>>,
}

impl angzarr_ports::Time for Leaps {
    fn sleep(&self, after: Duration) -> BoxFuture<'_, ()> {
        self.slept.lock().unwrap().push(after);
        Box::pin(std::future::ready(()))
    }

    fn now(&self) -> angzarr_ports::Timestamp {
        let read = self.read.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        angzarr_ports::Timestamp::UNIX_EPOCH + LONG * read
    }

    fn steady(&self) -> Duration {
        Duration::ZERO
    }

    fn draw(&self) -> f64 {
        0.5
    }
}

/// Why: a call has the time its caller gave it. The computer's clock set
/// forward between the call's arrival and its first poll is no time that
/// passed: read so, the call would be cut at once.
#[tokio::test]
async fn a_clock_set_forward_takes_no_time_from_a_call() {
    let time = std::sync::Arc::new(Leaps::default());
    let service = Deadline::new(Hung, Some(LONG), time.clone());
    passed_at(&answer(service, call(None)).await);
    assert_eq!(*time.slept.lock().unwrap(), [LONG]);
}

/// Why: a deadline only ever answers a call its handler has not; an answer
/// given in time is the caller's, whatever deadline it had, or none.
#[tokio::test]
async fn a_call_answered_in_time_is_its_handlers_answer() {
    for (limit, header) in [(Some(LONG), Some("1H")), (None, None)] {
        let response = answer(Deadline::new(Answers, limit, tokio_time()), call(header)).await;
        assert_eq!(response.headers()[MARK], "yes", "{limit:?}, {header:?}");
    }
}

/// Why: no deadline is kept where neither the caller nor the listener set
/// one, and where both did, the shorter.
#[test]
fn the_deadline_kept_is_the_shorter_one_set() {
    let (one, two) = (Duration::from_secs(1), Duration::from_secs(2));
    assert_eq!(shorter(None, None), None);
    assert_eq!(shorter(Some(one), None), Some(one));
    assert_eq!(shorter(None, Some(two)), Some(two));
    assert_eq!(shorter(Some(one), Some(two)), Some(one));
    assert_eq!(shorter(Some(two), Some(one)), Some(one));
}

/// Why: the header is read as tonic's server reads it (gRPC over HTTP/2:
/// at most eight digits, then its unit). A deadline tonic keeps and this
/// did not would be answered by tonic's bare CANCELLED; one this kept and
/// tonic did not would cut a call nothing bounded.
#[test]
fn the_callers_deadline_is_read_as_grpc_over_http2_writes_it() {
    let read = |value: Option<&str>| grpc_timeout(call(value).headers());
    assert_eq!(read(None), None);
    assert_eq!(read(Some("2H")), Some(Duration::from_secs(7200)));
    assert_eq!(read(Some("3M")), Some(Duration::from_secs(180)));
    assert_eq!(read(Some("4S")), Some(Duration::from_secs(4)));
    assert_eq!(read(Some("5m")), Some(Duration::from_millis(5)));
    assert_eq!(read(Some("6u")), Some(Duration::from_micros(6)));
    assert_eq!(read(Some("7n")), Some(Duration::from_nanos(7)));
    assert_eq!(
        read(Some("99999999S")),
        Some(Duration::from_secs(99_999_999))
    );
    for unreadable in ["", "S", "5", "5s", "1.5S", "-1S", "123456789S"] {
        assert_eq!(read(Some(unreadable)), None, "{unreadable:?}");
    }
}

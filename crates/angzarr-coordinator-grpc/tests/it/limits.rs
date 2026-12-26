//! A listener's limits, each forced: a peer that never answers a
//! ping is closed and one that answers is kept; a handler that never
//! returns is cut by the request timeout, answered
//! `ANGZARR_REASON_DEADLINE_PASSED`; a stream beyond the per-connection
//! maximum is refused, and the maximum is what the server advertises; a
//! connection past its maximum age and grace is closed (with its open
//! calls) and a new one is served, and a zero grace is refused. No
//! test waits on the clock for a race: each waits for an outcome, bounded by
//! a guard far longer than the limit it forces (and shorter than the
//! defaults, so a limit left at its default fails the test).

use crate::support;

use std::future::Future;
use std::net::SocketAddr;
use std::num::NonZeroU32;
use std::time::{Duration, SystemTime};

use angzarr_coordinator_grpc::{BoundEndpoint, ListenError, Listener, Running, Server};
use angzarr_proto::v1::{reason_args, AngzarrReason};
use angzarr_proto_status::from_status;
use support::frames::{self, Frame};
use test_dir::TestDir;

/// How long a test waits for an outcome before it fails.
const GUARD: Duration = Duration::from_secs(300);

/// A limit small enough to be forced at once.
const SHORT: Duration = Duration::from_millis(100);

async fn within<F: Future>(what: &str, future: F) -> F::Output {
    tokio::time::timeout(GUARD, future)
        .await
        .unwrap_or_else(|_| panic!("{what}: not within {GUARD:?}"))
}

async fn serve(listener: Listener) -> Running {
    Server::builder(support::spawner(), support::time())
        .add_service(support::Probe)
        .listen(listener)
        .bind()
        .await
        .expect("binds")
}

fn tcp_addr(running: &Running) -> SocketAddr {
    match running.bound().endpoints()[0] {
        BoundEndpoint::Tcp { addr, .. } => addr,
        ref other => panic!("{other:?}"),
    }
}

fn loopback() -> Listener {
    Listener::tcp("127.0.0.1:0".parse().unwrap())
}

/// The instant a call cut at its deadline was answered had passed, read
/// from its answer: DEADLINE_EXCEEDED under `ANGZARR_REASON_DEADLINE_PASSED`,
/// its `deadline` RFC 3339 in UTC with a trailing `Z` (decision 14.156).
fn deadline_passed(status: &tonic::Status) -> SystemTime {
    let key = AngzarrReason::DeadlinePassed.as_str_name();
    assert_eq!(status.code(), tonic::Code::DeadlineExceeded, "{status:?}");
    assert_eq!(status.message(), key);
    let info = from_status(status);
    assert_eq!(info.key, key);
    let deadline = &info.args[reason_args::DEADLINE];
    assert!(deadline.ends_with('Z'), "{deadline} is in UTC");
    let at: prost_types::Timestamp = deadline.parse().expect("RFC 3339");
    SystemTime::try_from(at).expect("an instant")
}

/// A handler that never answers is cut by the listener's request timeout
/// and answered `ANGZARR_REASON_DEADLINE_PASSED`, never a transport's bare
/// status (decision 14.156: every runtime keys a passed deadline alike),
/// naming the instant it fell: the call's arrival plus the timeout. A call
/// that answers is served as ever.
#[tokio::test]
async fn a_handler_that_never_returns_is_cut_by_the_request_timeout() {
    let running = serve(loopback().request_timeout(SHORT)).await;
    let channel = support::tcp(tcp_addr(&running)).await;
    assert_eq!(support::arrival(channel.clone()).await, "loopback");

    let sent = SystemTime::now();
    let status = within("the hung call", support::try_hang(channel.clone()))
        .await
        .expect_err("cut");
    let answered = SystemTime::now();
    let fell = deadline_passed(&status);
    assert!(
        sent + SHORT <= fell && fell <= answered,
        "{fell:?} is the call's arrival plus {SHORT:?}, sent at {sent:?}, answered at {answered:?}"
    );

    // The connection outlives the cut call.
    assert_eq!(support::arrival(channel).await, "loopback");
}

/// The request timeout holds on a Unix socket too, keyed alike.
#[tokio::test]
async fn the_request_timeout_holds_on_a_unix_socket() {
    let dir = TestDir::new("grpc-limit-uds-timeout");
    let socket = support::socket_in(&dir, "a.sock");
    let _running = serve(Listener::uds(&socket).request_timeout(SHORT)).await;
    let channel = support::uds(&socket).await;
    let status = within("the hung call", support::try_hang(channel))
        .await
        .expect_err("cut");
    deadline_passed(&status);
}

/// Every frame the server sends until it closes the connection, answering
/// the first `answer` pings it sends (and every SETTINGS) and then going
/// silent; the frames it read, in order.
async fn frames_until_closed<S>(stream: &mut S, answer: usize) -> Vec<Frame>
where
    S: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin,
{
    let mut read = Vec::new();
    let mut answered = 0;
    while let Some(frame) = frames::read(stream).await {
        if frame.kind == frames::PING && frame.flags & frames::ACK == 0 && answered < answer {
            frames::write(stream, frames::PING, frames::ACK, 0, &frame.payload)
                .await
                .unwrap();
            answered += 1;
        }
        read.push(frame);
    }
    read
}

fn pings(frames: &[Frame]) -> usize {
    frames
        .iter()
        .filter(|f| f.kind == frames::PING && f.flags & frames::ACK == 0)
        .count()
}

/// A peer that says its preface and then nothing, not even a ping's
/// acknowledgement, is pinged and then closed when the ping goes
/// unanswered.
#[tokio::test]
async fn a_peer_that_never_answers_a_ping_is_closed() {
    let running = serve(loopback().keepalive(SHORT, SHORT)).await;
    let mut stream = frames::open(tcp_addr(&running)).await;
    let read = within("the close", frames_until_closed(&mut stream, 0)).await;
    assert_eq!(pings(&read), 1, "{read:?}");
}

/// A peer that answers every ping is kept: it is pinged again and again
/// (each later ping proves the connection outlived the one before), and is
/// closed only once it stops answering.
#[tokio::test]
async fn a_peer_that_answers_pings_is_kept() {
    let running = serve(loopback().keepalive(SHORT, SHORT)).await;
    let mut stream = frames::open(tcp_addr(&running)).await;
    let read = within("the close", frames_until_closed(&mut stream, 3)).await;
    assert_eq!(pings(&read), 4, "{read:?}");
}

/// The first frame a server sends is its SETTINGS.
async fn server_settings(stream: &mut tokio::net::TcpStream) -> Frame {
    let settings = within("the server's settings", frames::read(stream))
        .await
        .expect("a frame");
    assert_eq!(settings.kind, frames::SETTINGS, "{settings:?}");
    assert_eq!(settings.flags & frames::ACK, 0);
    settings
}

/// The server advertises its stream limit, and a stream opened beyond it
/// is reset with REFUSED_STREAM while the streams within it stay open.
#[tokio::test]
async fn a_stream_beyond_the_maximum_is_refused() {
    let running = serve(loopback().max_concurrent_streams(NonZeroU32::new(2).unwrap())).await;
    let mut stream = frames::open(tcp_addr(&running)).await;
    let settings = server_settings(&mut stream).await;
    assert_eq!(settings.setting(frames::MAX_CONCURRENT_STREAMS), Some(2));
    frames::write(&mut stream, frames::SETTINGS, frames::ACK, 0, &[])
        .await
        .unwrap();

    // Three calls that never answer, none ending its request: the third is
    // one too many.
    let block = frames::request("/probe.Probe/Hang");
    for id in [1, 3, 5] {
        frames::write(
            &mut stream,
            frames::HEADERS,
            frames::END_HEADERS,
            id,
            &block,
        )
        .await
        .unwrap();
    }
    let reset = within("a reset", async {
        loop {
            let frame = frames::read(&mut stream).await.expect("still open");
            if frame.kind == frames::RST_STREAM {
                return frame;
            }
        }
    })
    .await;
    assert_eq!(reset.stream, 5, "{reset:?}");
    assert_eq!(reset.reset_code(), frames::REFUSED_STREAM);
}

/// A listener nobody tuned advertises the default stream limit (tonic on
/// its own advertises none).
#[tokio::test]
async fn the_default_listener_advertises_the_default_stream_limit() {
    let running = serve(loopback()).await;
    let mut stream = frames::open(tcp_addr(&running)).await;
    let settings = server_settings(&mut stream).await;
    assert_eq!(
        settings.setting(frames::MAX_CONCURRENT_STREAMS),
        Some(Listener::DEFAULT_MAX_CONCURRENT_STREAMS)
    );
}

/// A connection the client keeps open, answering every ping, is closed
/// once it has lived its age and its grace; a new connection is then
/// served. (Whether a GOAWAY comes first is tonic's to fix: today none
/// does, so none is asserted either way.)
#[tokio::test]
async fn a_connection_past_its_age_and_grace_is_closed_and_a_new_one_is_served() {
    let running = serve(
        loopback()
            .max_connection_age(SHORT)
            .max_connection_age_grace(SHORT),
    )
    .await;
    let addr = tcp_addr(&running);
    let mut stream = frames::open(addr).await;
    within("the close", frames_until_closed(&mut stream, usize::MAX)).await;

    assert_eq!(support::arrival(support::tcp(addr).await).await, "loopback");
}

/// The age holds on a Unix socket too.
#[tokio::test]
async fn the_age_holds_on_a_unix_socket() {
    let dir = TestDir::new("grpc-limit-uds-age");
    let socket = support::socket_in(&dir, "a.sock");
    let _running = serve(
        Listener::uds(&socket)
            .max_connection_age(SHORT)
            .max_connection_age_grace(SHORT),
    )
    .await;
    let mut stream = frames::open_uds(&socket).await;
    within("the close", frames_until_closed(&mut stream, usize::MAX)).await;

    assert_eq!(
        support::arrival(support::uds(&socket).await).await,
        "loopback"
    );
}

/// A call still open when the age and grace have passed does not keep its
/// connection: the connection is closed with the call in it.
#[tokio::test]
async fn a_call_open_past_the_age_and_grace_is_closed_with_its_connection() {
    let running = serve(
        loopback()
            .max_connection_age(SHORT)
            .max_connection_age_grace(SHORT),
    )
    .await;
    let addr = tcp_addr(&running);
    let mut stream = frames::open(addr).await;
    let block = frames::request("/probe.Probe/Hang");
    frames::write(&mut stream, frames::HEADERS, frames::END_HEADERS, 1, &block)
        .await
        .unwrap();
    within("the close", frames_until_closed(&mut stream, usize::MAX)).await;

    assert_eq!(support::arrival(support::tcp(addr).await).await, "loopback");
}

/// A zero grace is refused at bind, on every kind of listener, and nothing
/// is bound: tonic would panic on an age without one.
#[tokio::test]
async fn a_zero_connection_age_grace_is_refused_at_bind() {
    let bind = |listener: Listener| {
        Server::builder(support::spawner(), support::time())
            .add_service(support::Probe)
            .listen(listener.max_connection_age_grace(Duration::ZERO))
            .bind()
    };
    let error = bind(loopback()).await.err().expect("refused");
    assert_eq!(error, ListenError::ZeroConnectionAgeGrace);

    let dir = TestDir::new("grpc-limit-zero-grace");
    let socket = support::socket_in(&dir, "a.sock");
    let error = bind(Listener::uds(&socket)).await.err().expect("refused");
    assert_eq!(error, ListenError::ZeroConnectionAgeGrace);
    assert!(!socket.exists());

    // The smallest grace that is not zero binds.
    let _running = serve(loopback().max_connection_age_grace(Duration::from_nanos(1))).await;
}

/// Why (ruling 538): a limit of zero cuts every request, or every connection at its
/// first ping, as soon as it begins. It is refused at bind, by its name; without
/// pings nothing waits for their answer.
#[tokio::test]
async fn a_limit_of_zero_is_refused_at_bind() {
    let zero = Duration::ZERO;
    for (listener, limit) in [
        (loopback().request_timeout(zero), "request_timeout"),
        (loopback().keepalive(SHORT, zero), "keepalive"),
        (loopback().keepalive(zero, SHORT), "keepalive"),
    ] {
        let server = Server::builder(support::spawner(), support::time());
        let bound = server.add_service(support::Probe).listen(listener).bind();
        let refused = bound.await.err().expect("refused").to_string();
        let expected = format!("angzarr-coordinator-grpc-listen-zero-limit limit={limit}");
        assert_eq!(refused, expected);
    }
    let _running = serve(loopback().keepalive(SHORT, zero).without_keepalive()).await;
}

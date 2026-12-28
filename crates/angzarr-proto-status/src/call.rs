//! One call of a service's trait, over gRPC: what the generated client and
//! server share.
//!
//! A client's deadline is timed on the host's [`Time`], as a client in this
//! process times it, and travels as `grpc-timeout`, so the server can stop
//! too. Whichever of the two cuts the call, it is answered
//! `ANGZARR_REASON_DEADLINE_PASSED`.
//!
//! The trace that the call is made in goes beside it, `traceparent` and
//! `tracestate`, where its caller stands in one ([`trace`]).
//!
//! A call answered with a status is the error the status is
//! ([`from_status`]), as every client gives it
//! ([`CodedError::received`]). Three answers are the client's own:
//!
//! - one whose service could not be reached is
//!   `ANGZARR_REASON_HANDLER_UNAVAILABLE` for the component, `cause`
//!   [`TRANSPORT`], the transport's own text verbatim as `ext_err_txt`;
//! - one that had begun to be sent and ended without the service's own close is
//!   the same under `cause` [`BROKEN_OFF`]: whether anything had been sent, this
//!   side knows, of a stream ([`send`]) by itself and of a single request
//!   ([`ask`]) by whether there was a connection; and what the service did with
//!   it, nobody (handler-contract.md section 9). An answer whose close is
//!   missing is one. One that the server says it never processed had not
//!   begun for all that: HTTP/2 tells of each, in the `GOAWAY` of a server
//!   that closes in good order and as `REFUSED_STREAM`;
//! - UNIMPLEMENTED with no key, what a server of any language answers for a
//!   method it does not have, names the call ([`CodedError::missing`]).
//!
//! A stream of one thing goes out in its parts and is closed; [`one`] and
//! [`whole`] take it at the other end, where nothing of one that broke off with
//! its connection is handed on.
//!
//! One that its client cancelled while the connection stands looks closed there:
//! hyper says that it was cancelled, and tonic's `Streaming` of a request makes
//! the end of the stream of that. So the service is asked with what had come, a
//! history whose input had not come being refused as ever, unless hyper has let
//! go of the call before. A command that had come may be decided, and an upcaster
//! may be given a part of a load. Its answer reaches nobody: its caller gave up,
//! which is all that anybody goes by, so nothing is recorded of it.
//!
//! What either end sends is encoded before it is handed to the connection
//! ([`measure`]).
//!
//! A service that panics, where panics unwind, is answered as one in this
//! process is ([`CodedError::panicked`]).

use std::future::Future;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::pin::{pin, Pin};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Duration;

use angzarr_ports::trace::{self, TraceContext};
use angzarr_ports::{BoxFuture, MaybeSend};
use angzarr_proto::google::rpc::Code;
use angzarr_proto::time::{SignedDuration, TimeLimit, Timestamp};
use angzarr_proto::unreachable;
use angzarr_proto::v1::{reason_args, AngzarrReason};
use angzarr_proto::{CodedError, Deadline};
use prost::Message;
use tonic::codegen::http::HeaderMap;
use tonic::codegen::tokio_stream::{self, Stream};
use tonic::metadata::AsciiMetadataValue;
use tonic::{ConnectError, Request, Response, Status, Streaming};

pub use angzarr_ports::Time;

use crate::{details_of, from_status, to_status, unreached};

/// The header a deadline travels in.
const GRPC_TIMEOUT: &str = "grpc-timeout";

/// The most digits a `grpc-timeout` has.
const MOST_DIGITS: usize = 8;

/// The longest that a `grpc-timeout` says, its most hours: tonic panics on a
/// longer one.
const LONGEST: Duration = Duration::from_secs(99_999_999 * 3600);

/// What tonic says of a call its own `grpc-timeout` timer cut, under
/// CANCELLED (tonic's `TimeoutExpired`).
const CUT_BY_TONIC: &str = "Timeout expired";

/// The `cause` of a component that could not be reached.
pub const TRANSPORT: &str = unreachable::TRANSPORT;

/// The `cause` of a call that broke off: it had begun to be sent, and ended
/// without the service's close.
pub const BROKEN_OFF: &str = unreachable::BROKEN_OFF;

/// How h2 says that a call's stream is past the last one that the server's
/// `GOAWAY` names as processed, or was never sent after it. A stream that the
/// server did process never has this error, but the connection's own end.
const PAST_THE_LAST: &str = "connection error received: ";

/// How h2 says that the server refused a call's stream (`REFUSED_STREAM`).
const REFUSED: &str =
    "stream error received: refused stream before processing any application logic";

/// Which call is asked, and of whom.
#[derive(Clone, Copy, Debug)]
pub struct Call<'a> {
    /// The component's name, or its aggregate's: what an error that it
    /// cannot be reached names.
    pub component: &'a str,
    /// The call's gRPC path (`package.Service/Method`).
    pub path: &'a str,
}

/// `request` asked by `call` through `rpc`, a call of tonic's client, and
/// answered by `deadline`, which counts from now.
pub fn ask<'a, Req, Resp, Asked>(
    time: &'a dyn Time,
    call: Call<'a>,
    deadline: Deadline,
    request: &Req,
    rpc: impl FnOnce(Request<Req>) -> Asked,
) -> BoxFuture<'a, Result<Resp, CodedError>>
where
    Req: Clone + Message,
    Asked: Future<Output = Result<Response<Resp>, Status>> + MaybeSend + 'a,
{
    if let Err(error) = measured(std::slice::from_ref(request)) {
        return Box::pin(async move { Err(error) });
    }
    let answer = |request| {
        let asked = rpc(request);
        async move { asked.await.map(Response::into_inner) }
    };
    timed(time, deadline, Request::new(request.clone()), answer, {
        move |status| failed(call, status)
    })
}

/// `parts`, one thing for business logic to handle, sent by `call` through
/// `rpc`, a stream of tonic's client that is closed after the last, and answered
/// by `deadline`, which counts from now ([`only`], [`every`]). What the logic
/// itself answers never says that it was not given them ([`CodedError::of_logic`]).
pub fn send<'a, Req, Resp, Asked>(
    time: &'a dyn Time,
    call: Call<'a>,
    deadline: Deadline,
    parts: Vec<Req>,
    rpc: impl FnOnce(Request<Sending<Req>>) -> Asked,
) -> BoxFuture<'a, Result<Resp, CodedError>>
where
    Req: Message,
    Asked: Future<Output = Result<Resp, Status>> + MaybeSend + 'a,
{
    if let Err(error) = measured(&parts) {
        return Box::pin(async move { Err(error) });
    }
    let begun = Arc::new(AtomicBool::new(false));
    let sending = Sending {
        parts: parts.into_iter(),
        begun: Arc::clone(&begun),
    };
    timed(time, deadline, Request::new(sending), rpc, move |status| {
        let cause = match begun.load(Ordering::Acquire) && !never_processed(status) {
            true => BROKEN_OFF,
            false => TRANSPORT,
        };
        not_reached(call, status, cause).unwrap_or_else(|| said(call, status).of_logic())
    })
}

/// `request` through `rpc`, a status it comes to read by `failed`, or the
/// caller's `deadline`, which counts from now.
fn timed<'a, Req, Resp, Asked>(
    time: &'a dyn Time,
    deadline: Deadline,
    mut request: Request<Req>,
    rpc: impl FnOnce(Request<Req>) -> Asked,
    failed: impl FnOnce(&Status) -> CodedError + MaybeSend + 'a,
) -> BoxFuture<'a, Result<Resp, CodedError>>
where
    Asked: Future<Output = Result<Resp, Status>> + MaybeSend + 'a,
{
    traced(&mut request);
    let timed = (deadline.span()).map(|span| {
        let span = Duration::from(TimeLimit::from(span));
        (span, time.now().checked_add(span).unwrap_or(Timestamp::MAX))
    });
    let Some((span, fell)) = timed else {
        let answer = rpc(request);
        return Box::pin(async move { answer.await.map_err(|status| failed(&status)) });
    };
    request.set_timeout(span.min(LONGEST));
    let mut timer = time.sleep(span);
    let answer = rpc(request);
    Box::pin(async move {
        let mut answer = pin!(answer);
        let answer = std::future::poll_fn(move |cx| {
            if let Poll::Ready(answer) = answer.as_mut().poll(cx) {
                return Poll::Ready(Some(answer));
            }
            timer.as_mut().poll(cx).map(|()| None)
        })
        .await;
        match answer {
            None => Err(CodedError::deadline_passed(fell)),
            Some(Err(status)) if cut_by_tonic(&status) => Err(CodedError::deadline_passed(fell)),
            Some(answer) => answer.map_err(|status| failed(&status)),
        }
    })
}

/// `request` with the trace that the call is made in, if any ([`trace::taken`]), in the
/// two headers of W3C Trace Context.
fn traced<Req>(request: &mut Request<Req>) {
    let Some(place) = trace::taken() else {
        return;
    };
    for (name, value) in place.headers() {
        if let Ok(value) = AsciiMetadataValue::try_from(value) {
            request.metadata_mut().insert(name, value);
        }
    }
}

/// The trace that `headers` name, which a server's call was made in ([`trace::brought`]).
pub fn trace_of(headers: &HeaderMap) -> Option<Arc<TraceContext>> {
    let header = |name| headers.get(name)?.to_str().ok();
    TraceContext::of_headers(header).map(Arc::new)
}

/// The parts of one thing as tonic's client takes them, which know whether it
/// has taken any.
pub struct Sending<T> {
    parts: std::vec::IntoIter<T>,
    begun: Arc<AtomicBool>,
}

impl<T: Unpin> Stream for Sending<T> {
    type Item = T;

    fn poll_next(mut self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Option<T>> {
        self.begun.store(true, Ordering::Release);
        Poll::Ready(self.parts.next())
    }
}

/// The one message a call is answered with, which tonic gives only once the
/// service has closed.
pub async fn only<T>(answer: Result<Response<T>, Status>) -> Result<T, Status> {
    answer.map(Response::into_inner)
}

/// Every message a call is answered with, once the service has closed.
pub async fn every<T>(answer: Result<Response<Streaming<T>>, Status>) -> Result<Vec<T>, Status> {
    all(answer?.into_inner()).await
}

/// Every message of `stream`, up to its close, or its client's cancel (the
/// module's docs).
async fn all<T>(mut stream: Streaming<T>) -> Result<Vec<T>, Status> {
    let mut messages = Vec::new();
    while let Some(message) = stream.message().await? {
        messages.push(message);
    }
    Ok(messages)
}

/// The one message of `sent`: none, or a second, is no call of ours.
pub async fn one<T>(sent: Streaming<T>) -> Result<T, Status> {
    whole(sent, |mut messages| {
        let one = messages.pop();
        one.filter(|_| messages.is_empty())
    })
    .await
}

/// `sent`, all of it, as `gathered` makes one thing of it. What is not a
/// whole thing, a history whose input never came, is answered
/// INVALID_ARGUMENT, and no service is asked.
pub async fn whole<T, Whole>(
    sent: Streaming<T>,
    gathered: impl FnOnce(Vec<T>) -> Option<Whole>,
) -> Result<Whole, Status> {
    gathered(all(sent).await?).ok_or_else(|| Status::invalid_argument(""))
}

/// What a service answers with several messages, as tonic's server sends it.
pub type Answers<T> = tokio_stream::Iter<std::vec::IntoIter<Result<T, Status>>>;

/// `answer`, each message of it to be sent in its turn.
pub fn answers<T>(answer: Response<Vec<T>>) -> Response<Answers<T>> {
    answer.map(|messages| {
        let messages: Vec<_> = messages.into_iter().map(Ok).collect();
        tokio_stream::iter(messages)
    })
}

/// `message` measured, which encodes every payload in it that is still an
/// object: tonic would do it in the connection's own task, where a panic ends
/// every call on the connection.
pub fn measure<T: Message>(message: &T) {
    let _ = message.encoded_len();
}

/// Every one of `messages` measured ([`measure`]), a panic in it the crash
/// that it is.
fn measured<T: Message>(messages: &[T]) -> Result<(), CodedError> {
    let measured = catch_unwind(AssertUnwindSafe(|| messages.iter().for_each(measure)));
    measured.map_err(|_| CodedError::panicked())
}

/// What a service answers, as tonic's server sends it. A service that
/// panics ends this call alone, answered [`CodedError::panicked`], where
/// panics unwind; the message is the panic hook's, the host's.
pub async fn answered<Resp>(
    answer: impl Future<Output = Result<Resp, CodedError>>,
) -> Result<Response<Resp>, Status> {
    let mut answer = pin!(answer);
    // A panicked service is not polled again: this returns.
    let answer = std::future::poll_fn(|cx| {
        let polled = catch_unwind(AssertUnwindSafe(|| answer.as_mut().poll(cx)));
        polled.unwrap_or_else(|_| Poll::Ready(Err(CodedError::panicked())))
    });
    (answer.await)
        .map(Response::new)
        .map_err(|error| to_status(&error))
}

/// The time the caller of `request` left it, its `grpc-timeout`; none when
/// it sent none, or one that cannot be read.
pub fn deadline_of<Req>(request: &Request<Req>) -> Deadline {
    let sent = request.metadata().get(GRPC_TIMEOUT);
    sent.and_then(|value| timeout(value.to_str().ok()?))
        .map_or(Deadline::NONE, Deadline::within)
}

/// `text`, a `grpc-timeout`: at most eight digits, then `H`, `M`, `S`, `m`,
/// `u` or `n`.
pub fn timeout(text: &str) -> Option<SignedDuration> {
    let unit = text.chars().last()?;
    let digits = &text[..text.len() - unit.len_utf8()];
    if digits.len() > MOST_DIGITS {
        return None;
    }
    let amount: i64 = digits.parse::<u32>().ok()?.into();
    match unit {
        'H' => Some(SignedDuration::from_secs(amount * 3600)),
        'M' => Some(SignedDuration::from_secs(amount * 60)),
        'S' => Some(SignedDuration::from_secs(amount)),
        'm' => Some(SignedDuration::from_millis(amount)),
        'u' => Some(SignedDuration::from_micros(amount)),
        'n' => Some(SignedDuration::from_nanos(amount)),
        _ => None,
    }
}

/// `status`, what `call` came to, as its caller is told (the module's docs).
pub fn failed(call: Call<'_>, status: &Status) -> CodedError {
    let cause = match never_connected(status) || never_processed(status) {
        true => TRANSPORT,
        false => BROKEN_OFF,
    };
    not_reached(call, status, cause).unwrap_or_else(|| said(call, status))
}

/// `status` where the service did not send it: `call` unanswered, for `cause`.
fn not_reached(call: Call<'_>, status: &Status, cause: &str) -> Option<CodedError> {
    let text = unreached(status)?;
    let mut error = unavailable(call.component, cause);
    (error.args).insert(reason_args::EXT_ERR_TXT.to_string(), text);
    Some(error)
}

/// Whether there was no connection for the call that `status` ended, which says so
/// as its source ([`ConnectError`]).
fn never_connected(status: &Status) -> bool {
    causes_of(status).any(|error| error.is::<ConnectError>())
}

/// What `status` came of, where no server sent it, the first cause last.
fn causes_of(status: &Status) -> impl Iterator<Item = &(dyn std::error::Error + 'static)> {
    let first = std::error::Error::source(status);
    std::iter::successors(first, |error| error.source())
}

/// Whether the server said of the call that `status` ended that it processed
/// nothing of it. h2's error, whose text is all that tonic hands on of it
/// without a dependency on h2, is the transport's cause.
fn never_processed(status: &Status) -> bool {
    causes_of(status).any(|error| {
        let said = error.to_string();
        said.starts_with(PAST_THE_LAST) || said == REFUSED
    })
}

/// `status`, the service's own, as the caller of `call` is told.
fn said(call: Call<'_>, status: &Status) -> CodedError {
    let mut error = from_status(status);
    if error.code == Code::Unimplemented && details_of(status).is_empty() {
        error.args.extend(CodedError::missing(call.path).args);
    }
    error.received()
}

/// `ANGZARR_REASON_HANDLER_UNAVAILABLE` for `component`, for `cause`.
pub fn unavailable(component: &str, cause: &str) -> CodedError {
    let arg = |name: &str, value: &str| (name.to_string(), value.to_string());
    let args = [
        arg(reason_args::AGGREGATE, component),
        arg(reason_args::CAUSE, cause),
    ];
    CodedError::spec(AngzarrReason::HandlerUnavailable, args)
}

/// Whether `status` is tonic's own cut of a call that had a deadline: tonic
/// keeps `grpc-timeout` as well, at both ends, and can be the first to
/// notice. Any other CANCELLED or DEADLINE_EXCEEDED is the server's own
/// answer, of something it called or of its end.
fn cut_by_tonic(status: &Status) -> bool {
    status.code() == tonic::Code::Cancelled
        && status.message() == CUT_BY_TONIC
        && details_of(status).is_empty()
}

#[cfg(test)]
#[path = "call.test.rs"]
mod tests;

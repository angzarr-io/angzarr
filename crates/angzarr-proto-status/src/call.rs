//! One call of a service's trait, over gRPC: what the generated client and
//! server share.
//!
//! A client's deadline is timed on the host's [`Time`], as a client in this
//! process times it, and travels as `grpc-timeout`, so the server can stop
//! too. Whichever of the two cuts the call, it is answered
//! `ANGZARR_REASON_DEADLINE_PASSED`.
//!
//! A call answered with a status is the error the status is
//! ([`from_status`]), as every client gives it
//! ([`CodedError::received`]). Two answers are the client's own:
//!
//! - one that never reached the service, or whose answer never came back, is
//!   `ANGZARR_REASON_HANDLER_UNAVAILABLE` for the component, `cause`
//!   [`TRANSPORT`], the transport's own text verbatim as `ext_err_txt`;
//! - UNIMPLEMENTED with no key, what a server of any language answers for a
//!   method it does not have, names the call ([`CodedError::missing`]).
//!
//! A service that panics, where panics unwind, is answered as one in this
//! process is ([`CodedError::panicked`]).

use std::future::Future;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::pin::pin;
use std::task::Poll;
use std::time::Duration;

use angzarr_ports::{BoxFuture, MaybeSend};
use angzarr_proto::google::rpc::Code;
use angzarr_proto::time::{SignedDuration, TimeLimit, Timestamp};
use angzarr_proto::v1::{reason_args, AngzarrReason};
use angzarr_proto::{CodedError, Deadline};
use tonic::{Request, Response, Status};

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

/// The `cause` of a component that could not be reached: the call did not
/// arrive, or its answer did not come back.
pub const TRANSPORT: &str = "transport";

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
pub fn ask<'a, Req: Clone, Resp, Asked>(
    time: &'a dyn Time,
    call: Call<'a>,
    deadline: Deadline,
    request: &Req,
    rpc: impl FnOnce(Request<Req>) -> Asked,
) -> BoxFuture<'a, Result<Resp, CodedError>>
where
    Asked: Future<Output = Result<Response<Resp>, Status>> + MaybeSend + 'a,
{
    let timed = (deadline.span()).map(|span| {
        let span = Duration::from(TimeLimit::from(span));
        // One past the last instant there is falls there.
        let fell = time.now().checked_add(span).unwrap_or(Timestamp::MAX);
        (span, fell)
    });
    let mut request = Request::new(request.clone());
    let Some((span, fell)) = timed else {
        let answer = rpc(request);
        return Box::pin(async move { read(call, answer.await) });
    };
    request.set_timeout(span.min(LONGEST));
    let mut timer = time.sleep(span);
    let mut answer = Box::pin(rpc(request));
    Box::pin(std::future::poll_fn(move |cx| {
        if let Poll::Ready(answer) = answer.as_mut().poll(cx) {
            return Poll::Ready(match answer {
                Err(status) if cut_by_tonic(&status) => Err(CodedError::deadline_passed(fell)),
                answer => read(call, answer),
            });
        }
        (timer.as_mut().poll(cx)).map(|()| Err(CodedError::deadline_passed(fell)))
    }))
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

fn read<Resp>(call: Call<'_>, answer: Result<Response<Resp>, Status>) -> Result<Resp, CodedError> {
    answer
        .map(Response::into_inner)
        .map_err(|status| failed(call, &status))
}

/// `status`, what `call` came to, as its caller is told (the module's docs).
pub fn failed(call: Call<'_>, status: &Status) -> CodedError {
    if let Some(text) = unreached(status) {
        let mut error = unavailable(call.component, TRANSPORT);
        error
            .args
            .insert(reason_args::EXT_ERR_TXT.to_string(), text);
        return error;
    }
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

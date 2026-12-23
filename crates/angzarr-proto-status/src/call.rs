//! One call of a service's trait, over gRPC: what the generated client and
//! server share.
//!
//! A client's deadline is timed on the host's [`Time`], as a client in this
//! process times it, and travels as `grpc-timeout`, so the server can stop
//! too. Whichever of the two cuts the call, it is answered
//! `ANGZARR_REASON_DEADLINE_PASSED`.

use std::future::Future;
use std::task::Poll;
use std::time::Duration;

use angzarr_ports::{BoxFuture, MaybeSend, UnixTime};
use angzarr_proto::google::rpc::Code;
use angzarr_proto::v1::{reason_args, AngzarrReason};
use angzarr_proto::{CodedError, Deadline};
use tonic::{Request, Response, Status};

pub use angzarr_ports::Time;

use crate::{details_of, from_status, to_status};

/// The header a deadline travels in.
const GRPC_TIMEOUT: &str = "grpc-timeout";

/// The most digits a `grpc-timeout` has.
const MOST_DIGITS: usize = 8;

/// `request` asked through `rpc`, a call of tonic's client, and answered by
/// `deadline`, which counts from now.
pub fn ask<'a, Req: Clone, Resp, Asked>(
    time: &'a dyn Time,
    deadline: Deadline,
    request: &Req,
    rpc: impl FnOnce(Request<Req>) -> Asked,
) -> BoxFuture<'a, Result<Resp, CodedError>>
where
    Asked: Future<Output = Result<Response<Resp>, Status>> + MaybeSend + 'a,
{
    // Past the last instant a clock can name: no deadline at all.
    let timed = deadline
        .span()
        .and_then(|span| Some((span, time.now().checked_add(span)?)));
    let mut request = Request::new(request.clone());
    let Some((span, fell)) = timed else {
        let answer = rpc(request);
        return Box::pin(async move { read(answer.await) });
    };
    request.set_timeout(span);
    let mut timer = time.sleep(span);
    let mut answer = Box::pin(rpc(request));
    Box::pin(std::future::poll_fn(move |cx| {
        if let Poll::Ready(answer) = answer.as_mut().poll(cx) {
            return Poll::Ready(match answer {
                Err(status) if cut_by_tonic(&status) => Err(deadline_passed(fell)),
                answer => read(answer),
            });
        }
        timer.as_mut().poll(cx).map(|()| Err(deadline_passed(fell)))
    }))
}

/// What a service answered, as tonic's server sends it.
pub fn answered<Resp>(answer: Result<Resp, CodedError>) -> Result<Response<Resp>, Status> {
    answer.map(Response::new).map_err(|error| to_status(&error))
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
pub fn timeout(text: &str) -> Option<Duration> {
    let unit = text.chars().last()?;
    let digits = &text[..text.len() - unit.len_utf8()];
    if digits.len() > MOST_DIGITS {
        return None;
    }
    let amount: u64 = digits.parse().ok()?;
    match unit {
        'H' => Some(Duration::from_secs(amount * 3600)),
        'M' => Some(Duration::from_secs(amount * 60)),
        'S' => Some(Duration::from_secs(amount)),
        'm' => Some(Duration::from_millis(amount)),
        'u' => Some(Duration::from_micros(amount)),
        'n' => Some(Duration::from_nanos(amount)),
        _ => None,
    }
}

/// `ANGZARR_REASON_DEADLINE_PASSED`, naming the instant `fell` (RFC 3339,
/// in UTC).
pub fn deadline_passed(fell: UnixTime) -> CodedError {
    let deadline = prost_types::Timestamp::from(fell).to_string();
    let deadline = (reason_args::DEADLINE.to_string(), deadline);
    CodedError::spec(AngzarrReason::DeadlinePassed, [deadline])
}

fn read<Resp>(answer: Result<Response<Resp>, Status>) -> Result<Resp, CodedError> {
    answer
        .map(Response::into_inner)
        .map_err(|status| from_status(&status))
}

/// Whether `status` is tonic's own cut of a call that had a deadline
/// (CANCELLED, or DEADLINE_EXCEEDED, with no details): tonic keeps
/// `grpc-timeout` as well, at both ends, and can be the first to notice.
fn cut_by_tonic(status: &Status) -> bool {
    let code = Code::try_from(status.code() as i32);
    matches!(code, Ok(Code::Cancelled | Code::DeadlineExceeded)) && details_of(status).is_empty()
}

#[cfg(test)]
#[path = "call.test.rs"]
mod tests;

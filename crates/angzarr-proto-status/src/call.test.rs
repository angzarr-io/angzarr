//! One call's two ends, no transport between them: a deadline kept on the
//! host's time, tonic's own cut read as the same deadline, and what the
//! caller sent read back.

use angzarr_proto::time::TimeLimit;
use std::sync::atomic::{AtomicBool, Ordering};
use std::task::{Context, Waker};

use angzarr_ports::Timestamp;

use super::*;

/// A host's time a test moves itself: it reads one instant, and every sleep
/// ends once it is told to.
#[derive(Default)]
struct Told {
    ended: AtomicBool,
}

const NOW: Timestamp = Timestamp::constant(60, 0);

impl Time for Told {
    fn sleep(&self, _after: Duration) -> BoxFuture<'_, ()> {
        Box::pin(std::future::poll_fn(|_| {
            match self.ended.load(Ordering::Relaxed) {
                true => Poll::Ready(()),
                false => Poll::Pending,
            }
        }))
    }

    fn now(&self) -> Timestamp {
        NOW
    }

    fn steady(&self) -> std::time::Duration {
        std::time::Duration::ZERO
    }

    fn draw(&self) -> f64 {
        0.5
    }
}

fn poll<T>(future: &mut BoxFuture<'_, T>) -> Poll<T> {
    future
        .as_mut()
        .poll(&mut Context::from_waker(Waker::noop()))
}

/// The call every test asks.
const REACT: Call<'static> = Call {
    of: Whose::Component("player"),
    path: "io.angzarr.component.v1.PolicyService/React",
};

const SPAN: Duration = Duration::from_secs(5);

/// The refusal of a call given [`SPAN`] at [`NOW`].
fn passed() -> CodedError {
    CodedError::spec(
        AngzarrReason::DeadlinePassed,
        [("deadline".to_string(), "1970-01-01T00:01:05Z".to_string())],
    )
}

/// Why: a server that never answers must not hold its caller past the time
/// it gave, and the caller is told which instant that was, as a component
/// of its own process tells it.
#[test]
fn a_call_not_answered_by_its_deadline_is_told_that_it_passed() {
    let time = Told::default();
    let deadline = Deadline::within(SPAN);
    let mut asked = ask(&time, REACT, deadline, &(), |_: Request<()>| {
        std::future::pending::<Result<Response<()>, Status>>()
    });
    assert!(poll(&mut asked).is_pending(), "the time has not passed");
    time.ended.store(true, Ordering::Relaxed);
    assert_eq!(poll(&mut asked), Poll::Ready(Err(passed())));
}

/// Why: tonic keeps the time it is sent too, at both ends, and may be the
/// first to notice; it answers CANCELLED with no key, which would read as
/// another failure than the deadline the caller set. Without a deadline of
/// the caller's, CANCELLED is what the server said.
#[test]
fn tonics_own_cut_of_a_timed_call_is_the_deadline() {
    let time = Told::default();
    let cut = |deadline| {
        let status = Status::cancelled("Timeout expired");
        poll(&mut ask(&time, REACT, deadline, &(), |_: Request<()>| {
            std::future::ready(Err::<Response<()>, _>(status))
        }))
    };
    assert_eq!(cut(Deadline::within(SPAN)), Poll::Ready(Err(passed())));
    let Poll::Ready(Err(said)) = cut(Deadline::NONE) else {
        panic!("answered at once")
    };
    assert_eq!(said.code, Code::Unavailable);
}

/// Why: a server may answer CANCELLED or DEADLINE_EXCEEDED of its own, from
/// something it called or because it broke. Read as the caller's deadline,
/// it named an instant that had not come and hid what failed. Only tonic's
/// own cut is the deadline.
#[test]
fn a_servers_own_cut_of_a_timed_call_is_not_the_callers_deadline() {
    let time = Told::default();
    for status in [
        Status::deadline_exceeded("the ledger's database did not answer"),
        Status::cancelled("h2 protocol error: error reading a body"),
    ] {
        let code = status.code();
        let mut asked = ask(
            &time,
            REACT,
            Deadline::within(SPAN),
            &(),
            |_: Request<()>| std::future::ready(Err::<Response<()>, _>(status)),
        );
        let Poll::Ready(Err(said)) = poll(&mut asked) else {
            panic!("answered at once")
        };
        let key = AngzarrReason::UnhandledHandlerError.as_str_name();
        assert_eq!(said.key, key, "{code:?}: {said}");
    }
}

/// Why: a server's own keyed CANCELLED answer to a timed call is its answer,
/// not the deadline; UNAVAILABLE, as every CANCELLED is received.
#[test]
fn a_keyed_cancellation_is_the_servers_answer() {
    let time = Told::default();
    let error = CodedError::new(Code::Cancelled, "ledger-closing", []);
    let status = to_status(&error);
    let mut asked = ask(
        &time,
        REACT,
        Deadline::within(SPAN),
        &(),
        |_: Request<()>| std::future::ready(Err::<Response<()>, _>(status)),
    );
    assert_eq!(poll(&mut asked), Poll::Ready(Err(error.received())));
}

/// Why: a server that is not told how long its caller waits goes on working
/// for nobody. The deadline a client sends is the one the service is given;
/// a call with none is given none.
#[test]
fn a_service_is_given_its_callers_deadline() {
    let time = Told::default();
    for deadline in [Deadline::within(SPAN), Deadline::NONE] {
        let mut asked = ask(&time, REACT, deadline, &(), |request: Request<()>| {
            std::future::ready(Ok(Response::new(deadline_of(&request))))
        });
        assert_eq!(poll(&mut asked), Poll::Ready(Ok(deadline)));
    }
}

/// Why: a caller that means "for ever" may write a very long limit, and
/// `grpc-timeout` has eight digits: tonic panics on what does not fit, in the
/// caller's own task. The longest that it says is long enough; the caller's own
/// limit is timed as given.
#[test]
fn a_limit_too_long_for_the_header_is_the_longest_that_fits() {
    let time = Told::default();
    let longest = Duration::from_secs(99_999_999 * 3600);
    for (span, sent) in [
        (longest, longest),
        (longest + Duration::from_nanos(1), longest),
        (Duration::from_secs(1_000_000_000_000), longest),
    ] {
        let deadline = Deadline::within(span);
        let mut asked = ask(&time, REACT, deadline, &(), |request: Request<()>| {
            std::future::ready(Ok(Response::new(deadline_of(&request))))
        });
        assert_eq!(poll(&mut asked), Poll::Ready(Ok(Deadline::within(sent))));
    }
}

/// Why: `grpc-timeout` is written by every language's client in its own
/// unit; one misread is a deadline off by orders of magnitude, and one that
/// cannot be read is none.
#[test]
fn a_grpc_timeout_is_read_in_its_unit() {
    let read = [
        ("2H", Some(Duration::from_secs(7200))),
        ("2M", Some(Duration::from_secs(120))),
        ("2S", Some(Duration::from_secs(2))),
        ("2m", Some(Duration::from_millis(2))),
        ("2u", Some(Duration::from_micros(2))),
        ("2n", Some(Duration::from_nanos(2))),
        ("99999999S", Some(Duration::from_secs(99_999_999))),
        ("100000000S", None),
        ("2", None),
        ("S", None),
        ("-1S", None),
        ("2x", None),
        ("", None),
    ];
    for (text, expected) in read {
        assert_eq!(
            timeout(text),
            expected.map(|span| TimeLimit::from(span).into()),
            "{text}"
        );
    }
}

/// Why: a server without a method answers in its own language's words. The
/// caller is told which call is missing whatever they are, so what decides
/// on it never reads the text, and the text is kept for a person.
#[test]
fn a_method_the_server_does_not_have_is_named() {
    for text in ["", "Method not implemented!"] {
        let error = failed(REACT, &Status::unimplemented(text));
        assert_eq!(error.missing_call(), Some(REACT.path), "{text}: {error}");
        let kept = error.args.get("cause.ext_err_txt").map(String::as_str);
        assert_eq!(kept.unwrap_or_default(), text);
    }
    let other = CodedError::missing("some.v1.Service/Other");
    let passed_on = failed(REACT, &to_status(&other));
    assert_eq!(passed_on, other, "what the service itself was answered");
}

/// Why: a service that panics is tried again, and its caller must be told
/// what failed. Over gRPC the panic would take the call's task down with it,
/// which reads as a connection lost, never as the service's crash. One that
/// panics before its first await is the same.
#[test]
fn a_panicking_service_is_answered_as_one_in_this_process_is() {
    let mut served: BoxFuture<'_, _> = Box::pin(answered(async { panic!("a service's bug") }));
    let Poll::Ready(answer) = poll::<Result<Response<()>, Status>>(&mut served) else {
        panic!("answered at once")
    };
    let status = answer.expect_err("a crash");
    assert_eq!(status.code(), tonic::Code::Unavailable);
    assert_eq!(failed(REACT, &status), CodedError::panicked());
}

/// Why (MANAGE-TRACE-001): one trace follows a request from program to program, so a
/// call names the trace it is made in, in W3C's two headers. One made in none sends
/// neither: a server would take an empty one for a trace that it cannot read.
#[test]
fn a_call_names_the_trace_that_it_is_made_in() {
    let time = Told::default();
    let place = TraceContext {
        traceparent: "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01".to_string(),
        tracestate: "a=b".to_string(),
    };
    for place in [Some(Arc::new(place)), None] {
        let named = Arc::new(std::sync::Mutex::new(None));
        let read = Arc::clone(&named);
        let mut asked = trace::within(place.clone(), || {
            ask(
                &time,
                REACT,
                Deadline::NONE,
                &(),
                move |request: Request<()>| {
                    *read.lock().unwrap() = trace_of(request.metadata().as_ref());
                    std::future::ready(Ok(Response::new(())))
                },
            )
        });
        assert_eq!(poll(&mut asked), Poll::Ready(Ok(())));
        assert_eq!(*named.lock().unwrap(), place);
    }
}

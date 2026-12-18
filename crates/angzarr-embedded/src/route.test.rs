use angzarr_proto::Any;

use crate::v1::EventPage;
use coded_diagnostic::code;

/// A fold that fails on a persisted event says why as its cause, a key and
/// args (decision 14.37: `FoldFailure.cause`, flattened as `cause` and
/// `cause.<arg>`), never as text: here the kernel's own payload error for
/// bytes that do not decode as the event's type.
#[test]
fn a_fold_that_fails_carries_its_cause_as_a_key_and_args() {
    use crate::toys::{account, command, cover, registry, Ready};
    use angzarr_proto::v1::AngzarrReason;
    use angzarr_router::cpb::HandleRequest;
    use angzarr_router::router::DynCommandHandler;

    let registry = registry();
    let stream = cover("account", 1);
    let mut corrupt = crate::pack(&account::Deposited { cents: 1 });
    corrupt.value = vec![0xff, 0xff, 0xff].into();
    let type_url = corrupt.type_url.clone();
    let request = HandleRequest {
        history: Some(crate::v1::EventBook {
            cover: Some(stream.clone()),
            pages: vec![EventPage {
                sequence: Some(crate::v1::Sequence::at(0)),
                body: Some(crate::v1::event_page::Body::Event(corrupt)),
                meta: None,
            }],
            snapshot: None,
            next_sequence: Some(crate::v1::Sequence::at(1)),
        }),
        command: Some(command(
            stream,
            crate::pack(&account::cmd::Deposit { cents: 1 }),
        )),
        ..HandleRequest::default()
    };
    let handler = registry.handler("account").expect("registered");
    let error = DynCommandHandler::handle(handler, &request)
        .ready()
        .expect_err("the persisted event does not fold");
    assert_eq!(error.code, AngzarrReason::FoldFailed.as_str_name());
    let extra = |key: &str| error.extras.get(key).map(String::as_str);
    assert_eq!(extra("cause"), Some(code!("payload-decode")), "{error:?}");
    assert_eq!(
        extra("cause.type_url"),
        Some(type_url.as_str()),
        "{error:?}"
    );
}

/// A handler's typed refusal goes out as the router's refused answer, its
/// object alone and no status (decision 14.124: a refusal is an answer,
/// never a gRPC error), and `Rejected` reads it back keyed by the object's
/// type, with no args, and displays that key, never English (decision
/// 14.37).
#[test]
fn a_refusal_goes_out_as_its_object_and_reads_back_keyed_by_its_type() {
    use angzarr_router::error::HandlerError;
    use coded_diagnostic::Diagnostic;

    use super::{rejection, Rejected};

    let object = Any {
        type_url: "type.googleapis.com/toy.meter.v1.MeterSealed".to_string(),
        value: vec![1, 2].into(),
    };
    let HandlerError::Refused(refusal) = rejection((), object.clone()) else {
        panic!("a rejection is the router's refusal");
    };
    assert_eq!(refusal.packed(), &object);
    assert_eq!(refusal.key(), "toy.meter.v1.MeterSealed");
    let read = Rejected::of(object.clone());
    assert_eq!(read.code(), "toy.meter.v1.MeterSealed");
    assert!(read.args().is_empty(), "a refusal's object is its detail");
    assert_eq!(read.to_string(), "toy.meter.v1.MeterSealed");
    assert_eq!(
        read.refusal_object(),
        &object,
        "what a refused policy's ReactToRefusal is handed"
    );
}

/// What this thread holds allocated, net: every allocation counted against
/// the thread that made it, every free against the thread that freed it.
/// The test binary's allocator: the system's, counting.
mod counted {
    use std::alloc::{GlobalAlloc, Layout, System};
    use std::cell::Cell;

    thread_local! {
        // Const-initialized and without a destructor: reading it never
        // allocates, so the allocator may.
        static LIVE: Cell<isize> = const { Cell::new(0) };
    }

    pub struct Counting;

    fn count(delta: isize) {
        let _ = LIVE.try_with(|live| live.set(live.get() + delta));
    }

    // SAFETY: every call is the system allocator's, with its arguments
    // unchanged; the count beside it touches no allocation.
    unsafe impl GlobalAlloc for Counting {
        unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
            count(layout.size() as isize);
            unsafe { System.alloc(layout) }
        }

        unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
            count(-(layout.size() as isize));
            unsafe { System.dealloc(ptr, layout) }
        }

        unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
            count(layout.size() as isize);
            unsafe { System.alloc_zeroed(layout) }
        }

        unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
            count(new_size as isize - layout.size() as isize);
            unsafe { System.realloc(ptr, layout, new_size) }
        }
    }

    #[global_allocator]
    static COUNTING: Counting = Counting;

    /// The bytes this thread holds allocated, net, so far.
    pub fn live() -> isize {
        LIVE.with(Cell::get)
    }
}

/// A3: the codes and arg names a handler answers are held while its error
/// is, and freed with it. A child answers arbitrary strings, so a stream of
/// distinct codes must not grow what the process holds: each error, its
/// refusal, its diagnostic and its display, made and dropped, leaves
/// nothing behind.
#[test]
fn a_stream_of_distinct_child_codes_leaks_nothing() {
    use angzarr_router::error::CodedError;
    use coded_diagnostic::Diagnostic;

    let answered = |n: usize| {
        let rejected = super::Rejected::of(Any {
            type_url: format!("type.googleapis.com/child.v1.Refused{n}"),
            value: n.to_string().into_bytes().into(),
        });
        let shown = (
            rejected.to_string(),
            rejected.code().len(),
            rejected.args().len(),
        );
        let bug = CodedError {
            errors: Vec::new(),
            code: format!("CHILD_BROKE_{n}"),
            extras: [(format!("table_{n}"), n.to_string())].into(),
            grpc: angzarr_router::error::GrpcCode::Internal,
        };
        let routed = crate::KernelError::Router(bug.clone());
        let routed = (routed.to_string(), routed.code().len(), routed.args().len());
        let handler_bug = CodedError::bug(
            &format!("CHILD_BUG_{n}"),
            [(format!("hand_{n}"), n.to_string())],
        );
        let reported = super::report(&handler_bug).to_string();
        drop((shown, routed, reported));
    };
    // Whatever is built once, on first use, is built before counting.
    answered(0);
    let before = counted::live();
    for n in 1..=2_000 {
        answered(n);
    }
    let held = counted::live() - before;
    assert!(
        held < 1_024,
        "{held} bytes still held after 2000 distinct codes were answered and dropped"
    );
}

/// A kept refusal is the handler's value beside the object: two
/// rejections are equal by their refusal objects alone, kept or not, and a
/// kept one shows only that it is kept.
#[test]
fn a_rejection_is_compared_and_shown_by_its_object_not_its_kept_value() {
    use std::sync::Arc;

    let of = |code: &str| {
        super::Rejected::of(crate::pack(&crate::toys::ToyRefusal {
            code: code.to_string(),
        }))
    };
    let bare = of("toy-account-overdrawn");
    let kept = of("toy-account-overdrawn")
        .kept(Some(Arc::new(crate::toys::Refused::Overdrawn { short: 8 })));
    assert_eq!(bare, kept, "kept or not, the same refusal");
    assert_ne!(bare, of("toy-account-not-open"));
    assert_eq!(bare.rejection::<crate::toys::Refused>(), None);
    assert_eq!(
        kept.rejection::<crate::toys::Refused>(),
        Some(&crate::toys::Refused::Overdrawn { short: 8 })
    );
    let shown = format!("{kept:?}");
    assert!(shown.contains("kept: Some(..)"), "{shown}");
}

// Decision 14.65: a spec key travels under the status its option
// declares, read off the generated table; a readiness key, never answered
// as a status, is INTERNAL where the kernel would answer it.
#[test]
fn a_spec_key_is_coded_under_its_declared_status() {
    use angzarr_proto::v1::AngzarrReason;
    use angzarr_router::error::GrpcCode;
    let coded = super::spec_coded(
        AngzarrReason::PmNoInstance,
        [("type_url".to_string(), "/a.B".to_string())],
    );
    assert_eq!(coded.code, "ANGZARR_REASON_PM_NO_INSTANCE");
    assert_eq!(coded.grpc, GrpcCode::FailedPrecondition);
    assert_eq!(
        coded.extras.get("type_url").map(String::as_str),
        Some("/a.B")
    );
    for (grpc, expected) in [
        (
            super::spec_coded(AngzarrReason::ExpectedSequenceMismatch, []).grpc,
            GrpcCode::Aborted,
        ),
        (
            super::spec_coded(AngzarrReason::EditionNotForked, []).grpc,
            GrpcCode::FailedPrecondition,
        ),
        (
            super::spec_coded(AngzarrReason::HandlerUnavailable, []).grpc,
            GrpcCode::Unavailable,
        ),
        (
            super::spec_coded(AngzarrReason::PayloadUndecodable, []).grpc,
            GrpcCode::DataLoss,
        ),
        (
            super::spec_coded(AngzarrReason::MissingRulesVersion, []).grpc,
            GrpcCode::Internal,
        ),
    ] {
        assert_eq!(grpc, expected);
    }
    use super::SpecKey;
    assert_eq!(AngzarrReason::MissingRulesVersion.grpc(), None);
    assert_eq!(
        AngzarrReason::EditionNotForked.grpc(),
        Some(GrpcCode::FailedPrecondition)
    );
    assert_eq!(
        AngzarrReason::ExpectedSequenceMismatch.key(),
        "ANGZARR_REASON_EXPECTED_SEQUENCE_MISMATCH"
    );
}

/// Owner's ruling, 2026-12-14: bad parsing never retries. A handler's
/// input that does not parse is told by its key, as the code or as the
/// cause: the router's keys for it and the kernel's own payload decode
/// failure (decision 14.160: one key, whatever the kind). Any other key, whatever its status, and any other cause, are
/// not: a handler's own bug stays its bug, run again under
/// `OnHandlerFailure::Park`.
#[test]
fn an_unparseable_input_is_told_by_its_key_as_code_or_cause() {
    use angzarr_proto::v1::AngzarrReason;
    use angzarr_router::error::{CodedError, GrpcCode};
    let keyed = |code: &str, cause: Option<&str>| CodedError {
        errors: Vec::new(),
        code: code.to_string(),
        extras: cause
            .map(|cause| ("cause".to_string(), cause.to_string()))
            .into_iter()
            .collect(),
        grpc: GrpcCode::Internal,
    };
    let any = AngzarrReason::PayloadUndecodable.as_str_name();
    let decode = code!("payload-decode");
    let bug = AngzarrReason::UnhandledHandlerError.as_str_name();
    for (error, unparseable) in [
        (keyed(any, None), true),
        (keyed(decode, None), true),
        (keyed(bug, Some(any)), true),
        (keyed(bug, Some(decode)), true),
        (keyed(bug, Some("toy-broken")), false),
        (keyed(bug, None), false),
        (keyed("toy-broken", Some("toy-cause")), false),
        (keyed(code!("payload-invalid"), None), false),
    ] {
        assert_eq!(super::is_unparseable(&error), unparseable, "{error:?}");
    }
}

/// Why: a policy's failure is kept as a report; the errors the router's
/// error lists stay its errors there, never dropped on the way.
#[test]
fn a_routers_error_as_a_report_keeps_the_errors_it_lists() {
    use angzarr_router::error::CodedError;
    use coded_diagnostic::{Arg, Diagnostic};
    let first = CodedError {
        code: "first".to_string(),
        extras: [("at".to_string(), "3".to_string())].into(),
        errors: Vec::new(),
        grpc: angzarr_router::error::GrpcCode::Internal,
    };
    let listing = CodedError {
        code: "top".to_string(),
        extras: Default::default(),
        errors: vec![first],
        grpc: angzarr_router::error::GrpcCode::Internal,
    };
    let report = super::report(&listing);
    let args = report.args();
    let [("errors", Arg::List(errors))] = args.as_slice() else {
        panic!("one list arg: {args:?}");
    };
    assert_eq!(errors.len(), 1);
    assert_eq!(errors[0].code(), "first");
}

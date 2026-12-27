use angzarr_proto::Any;

use crate::v1::EventPage;
use coded_diagnostic::code;

/// What the account aggregate's handler answers a deposit, `event` being its
/// stream's one event: it fails.
#[track_caller]
fn decided_on(event: Any) -> angzarr_router::error::CodedError {
    use crate::toys::{account, command, cover, registry, Ready};
    use angzarr_router::cpb::CommandHandlerService;
    use angzarr_router::cpb::HandleCall;
    use angzarr_router::Deadline;

    let registry = registry();
    let stream = cover("account", 1);
    let request = HandleCall {
        history: crate::v1::EventBook {
            cover: Some(stream.clone()),
            pages: vec![EventPage {
                sequence: Some(crate::v1::Sequence::at(0)),
                body: Some(crate::v1::event_page::Body::Event(event)),
                meta: None,
                serialization: None,
            }],
            snapshot: None,
            next_sequence: Some(crate::v1::Sequence::at(1)),
        },
        command: command(stream, crate::pack(&account::cmd::Deposit { cents: 1 })),
        ..HandleCall::default()
    };
    let handler = registry.handler("account").expect("registered");
    CommandHandlerService::handle(handler, &request, Deadline::NONE)
        .ready()
        .expect_err("the stored event is not read")
}

/// Why (AGG-STATE-001, C-0293): bytes that are not what their type says are
/// damage that no resend mends, and no bug of the business logic: answered as
/// one, an operator would look for a mistake in the code.
#[test]
fn a_stored_event_that_does_not_decode_is_lost_data() {
    let mut damaged = crate::pack(&crate::toys::account::Deposited { cents: 1 });
    damaged.value = vec![0xff, 0xff, 0xff].into();
    let type_url = damaged.type_url.clone();
    let error = decided_on(damaged);
    assert_eq!(error.key, "ANGZARR_REASON_PAYLOAD_UNDECODABLE");
    assert_eq!(error.code, angzarr_router::error::Code::DataLoss);
    let named: Vec<_> = error.args.keys().map(String::as_str).collect();
    assert_eq!(named, ["ext_err_txt", "kind", "message_type", "type_url"]);
    assert_eq!(error.args["kind"], "event");
    assert_eq!(error.args["type_url"], type_url);
    assert_eq!(error.args["message_type"], crate::type_name(&type_url));
    assert_ne!(error.args["ext_err_txt"], "", "the decoder's own text");
}

/// Why (AGG-STATE-001, C-0288): a newer release may have recorded an event
/// whose type this one does not know. The event is sound, and the same command
/// is decided once that release runs, so its sender is told that sending it
/// again may help.
#[test]
fn a_stored_event_of_an_unknown_type_may_pass() {
    let unknown = Any {
        type_url: "/toy.account.v1.Frozen".to_string(),
        value: Default::default(),
    };
    let error = decided_on(unknown);
    assert_eq!(error.code, angzarr_router::error::Code::Unavailable);
    assert_eq!(error.key, "ANGZARR_REASON_UNHANDLED_HANDLER_ERROR");
    assert_eq!(error.args["cause"], code!("payload-unknown-type"));
    assert_eq!(error.args["cause.type_url"], "/toy.account.v1.Frozen");
    assert_eq!(error.args.len(), 2, "{error:?}");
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
    let read = Rejected::of(crate::toys::plain(object.clone()));
    assert_eq!(read.code(), "toy.meter.v1.MeterSealed");
    assert!(read.args().is_empty(), "a refusal's object is its detail");
    assert_eq!(read.to_string(), "toy.meter.v1.MeterSealed");
    assert_eq!(
        read.refusal_object(),
        &object,
        "what a refused policy's HandleRefusal is handed"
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
        let rejected = super::Rejected::of(crate::toys::plain(Any {
            type_url: format!("type.googleapis.com/child.v1.Refused{n}"),
            value: n.to_string().into_bytes().into(),
        }));
        let shown = (
            rejected.to_string(),
            rejected.code().len(),
            rejected.args().len(),
        );
        let bug = CodedError {
            errors: Vec::new(),
            key: format!("CHILD_BROKE_{n}"),
            args: [(format!("table_{n}"), n.to_string())].into(),
            code: angzarr_router::error::Code::Internal,
        };
        let routed = crate::KernelError::Router(bug.clone());
        let routed = (routed.to_string(), routed.code().len(), routed.args().len());
        drop((shown, routed));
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

/// A refusal made in this process is its handler's value, packed: it is given
/// back to the caller as that value, and compared and shown as the refusal it
/// is, wherever it was made.
#[test]
fn a_rejection_is_compared_and_shown_by_its_object_wherever_it_was_made() {
    use angzarr_router::error::HandlerError;

    let of = |code: &str| {
        crate::pack(&crate::toys::ToyRefusal {
            code: code.to_string(),
        })
    };
    let short = crate::toys::Refused::Overdrawn { short: 8 };
    let HandlerError::Refused(made) = super::rejection(short, of("toy-account-overdrawn")) else {
        panic!("a refusal");
    };
    let made = super::Rejected::of(crate::toys::plain(made.into_packed()));
    let of = |code: &str| super::Rejected::of(crate::toys::plain(of(code)));
    let bare = of("toy-account-overdrawn");
    assert_eq!(bare, made, "the same refusal");
    assert_ne!(bare, of("toy-account-not-open"));
    assert_eq!(bare.rejection::<crate::toys::Refused>(), None);
    assert_eq!(
        made.rejection::<crate::toys::Refused>(),
        Some(&crate::toys::Refused::Overdrawn { short: 8 })
    );
    assert_eq!(format!("{made:?}"), format!("{bare:?}"));
}

// Decision 14.65: a spec key travels under the status its option
// declares, read off the generated table; a readiness key, never answered
// as a status, is INTERNAL where the kernel would answer it.
#[test]
fn a_spec_key_is_coded_under_its_declared_status() {
    use angzarr_proto::v1::AngzarrReason;
    use angzarr_router::error::Code;
    let coded = super::spec_coded(
        AngzarrReason::StreamEnded,
        [("stream".to_string(), "a/1".to_string())],
    );
    assert_eq!(coded.key, "ANGZARR_REASON_STREAM_ENDED");
    assert_eq!(coded.code, Code::FailedPrecondition);
    assert_eq!(coded.args.get("stream").map(String::as_str), Some("a/1"));
    for (grpc, expected) in [
        (
            super::spec_coded(AngzarrReason::ExpectedSequenceMismatch, []).code,
            Code::Aborted,
        ),
        (
            super::spec_coded(AngzarrReason::HandlerUnavailable, []).code,
            Code::Unavailable,
        ),
        (
            super::spec_coded(AngzarrReason::PayloadUndecodable, []).code,
            Code::DataLoss,
        ),
        (
            super::spec_coded(AngzarrReason::MissingRulesVersion, []).code,
            Code::Internal,
        ),
    ] {
        assert_eq!(grpc, expected);
    }
    use super::SpecKey;
    assert_eq!(AngzarrReason::MissingRulesVersion.grpc(), None);
    assert_eq!(
        AngzarrReason::StreamEnded.grpc(),
        Some(Code::FailedPrecondition)
    );
    assert_eq!(
        AngzarrReason::ExpectedSequenceMismatch.key(),
        "ANGZARR_REASON_EXPECTED_SEQUENCE_MISMATCH"
    );
}

//! The markup library's types, used directly: a projector's one instance
//! on the projector port ([`Projected`]), taken out while a dispatch runs
//! it, which must always come back, a dispatch waiting for it sleeping
//! until it does; the contexts a handler, a policy and a projector read;
//! a handler's failure ([`Failed`]); the typed readers of a payload
//! ([`decode_message`], [`TypedRefusal`]); and the client library's step
//! idempotence test helpers, on the hand-written counter
//! (`hand_written.test.rs`).

use crate::WireTime;
use std::future::Future;
use std::pin::pin;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;
use std::task::{Context, Poll, Wake, Waker};

use angzarr_router::cpb::ProjectorService as _;
use angzarr_router::Deadline;

use super::{
    decode_message, pack_message, projecting, AsyncProjector, CommandContext, Failed,
    PolicyContext, Projected, Projecting, ProjectionContext, Report, RetryableStatus, TypedRefusal,
};
use crate::toys::domain::Refusal;
use crate::toys::{correlation, instant, AccountEvent, NegativeTotal, Refused, ToyRefusal};
use crate::v1::{event_page, EventPage};
use crate::Payload as _;

/// A projector whose handler waits until its gate is open, counting what
/// it projected.
struct Gated {
    open: Arc<AtomicBool>,
    projected: Arc<AtomicUsize>,
}

impl AsyncProjector for Gated {
    fn project<'a>(
        &'a mut self,
        _: &'a crate::markup::Received<'a>,
        _: &'a ProjectionContext,
    ) -> Option<Projecting<'a>> {
        let (open, projected) = (self.open.clone(), self.projected.clone());
        Some(Box::pin(std::future::poll_fn(move |_| {
            if !open.load(Ordering::SeqCst) {
                return Poll::Pending;
            }
            projected.fetch_add(1, Ordering::SeqCst);
            Poll::Ready(Ok(()))
        })))
    }
}

/// A waker counting its wakes.
#[derive(Default)]
struct Wakes(AtomicUsize);

impl Wake for Wakes {
    fn wake(self: Arc<Self>) {
        self.0.fetch_add(1, Ordering::SeqCst);
    }
}

/// A [`Gated`] projector on the port, its gate, and its count.
fn gated() -> (Projected<Gated>, Arc<AtomicBool>, Arc<AtomicUsize>) {
    let (open, projected) = (Arc::default(), Arc::default());
    let projector = Gated {
        open: Arc::clone(&open),
        projected: Arc::clone(&projected),
    };
    (Projected::new(projector), open, projected)
}

/// One account event, as a dispatch hands it.
fn request() -> crate::angzarr_router::cpb::EventCall {
    crate::angzarr_router::cpb::EventCall {
        cover: crate::toys::cover("account", 1),
        event: EventPage {
            sequence: Some(crate::v1::Sequence::at(0)),
            body: Some(event_page::Body::Event(AccountEvent::Opened.into_any())),
            meta: None,
            serialization: None,
        },
        ..Default::default()
    }
}

/// A dispatch dropped while its projector runs (a SIMPLE call's deadline,
/// a caller that stopped waiting, a panic caught around it) must give the
/// one instance back: else every later dispatch waits for it forever.
#[test]
fn a_dispatch_dropped_mid_run_gives_the_instance_back() {
    let (handler, open, projected) = gated();
    let request = request();
    let noop = &mut Context::from_waker(Waker::noop());
    {
        let first = pin!(handler.project(&request, Deadline::NONE));
        assert!(first.poll(noop).is_pending(), "the gate is shut");
    }
    open.store(true, Ordering::SeqCst);
    let second = pin!(handler.project(&request, Deadline::NONE));
    let ran = second.poll(noop);
    assert!(
        matches!(ran, Poll::Ready(Ok(_))),
        "the next dispatch runs on the instance given back: {ran:?}"
    );
    assert_eq!(projected.load(Ordering::SeqCst), 1);
}

/// A dispatch waiting for the instance another runs sleeps: it is not
/// woken until the instance is back, so it never spins the executor, and
/// it is woken then.
#[test]
fn a_dispatch_waiting_for_the_instance_sleeps_until_it_is_back() {
    let (handler, open, projected) = gated();
    let request = request();
    let noop = &mut Context::from_waker(Waker::noop());
    let mut first = pin!(handler.project(&request, Deadline::NONE));
    assert!(first.as_mut().poll(noop).is_pending(), "the gate is shut");
    let wakes = Arc::new(Wakes::default());
    let waker = Waker::from(Arc::clone(&wakes));
    let mut second = pin!(handler.project(&request, Deadline::NONE));
    assert!(second
        .as_mut()
        .poll(&mut Context::from_waker(&waker))
        .is_pending());
    assert_eq!(wakes.0.load(Ordering::SeqCst), 0, "asleep, not spinning");

    open.store(true, Ordering::SeqCst);
    assert!(matches!(first.as_mut().poll(noop), Poll::Ready(Ok(_))));
    assert!(
        wakes.0.load(Ordering::SeqCst) > 0,
        "woken once the instance is back"
    );
    assert!(matches!(
        second.as_mut().poll(&mut Context::from_waker(&waker)),
        Poll::Ready(Ok(_))
    ));
    assert_eq!(projected.load(Ordering::SeqCst), 2);
}

/// Two dispatches wait for the instance, and the first is dropped once it was woken and
/// before it ran, as one whose caller gave up is: the second is woken in its place.
///
/// Why: a wake that ended with the dropped one would leave the projector idle and the
/// second asleep for good, with nothing left to wake it.
#[test]
fn a_woken_dispatch_that_is_dropped_passes_its_wake_on() {
    let (handler, open, projected) = gated();
    let request = request();
    let noop = &mut Context::from_waker(Waker::noop());
    let mut running = pin!(handler.project(&request, Deadline::NONE));
    assert!(running.as_mut().poll(noop).is_pending(), "the gate is shut");
    let (first_woken, second_woken) = (Arc::new(Wakes::default()), Arc::new(Wakes::default()));
    let first_waker = Waker::from(Arc::clone(&first_woken));
    let second_waker = Waker::from(Arc::clone(&second_woken));
    let mut first = Box::pin(handler.project(&request, Deadline::NONE));
    let mut second = pin!(handler.project(&request, Deadline::NONE));
    let waiting = first.as_mut().poll(&mut Context::from_waker(&first_waker));
    assert!(waiting.is_pending());
    let waiting = second
        .as_mut()
        .poll(&mut Context::from_waker(&second_waker));
    assert!(waiting.is_pending());

    open.store(true, Ordering::SeqCst);
    assert!(matches!(running.as_mut().poll(noop), Poll::Ready(Ok(_))));
    let woken = || {
        (
            first_woken.0.load(Ordering::SeqCst),
            second_woken.0.load(Ordering::SeqCst),
        )
    };
    assert_eq!(woken(), (1, 0), "the instance is back: the first's turn");
    drop(first);
    assert_eq!(woken(), (1, 1), "the second's turn");
    let ran = second
        .as_mut()
        .poll(&mut Context::from_waker(&second_waker));
    assert!(matches!(ran, Poll::Ready(Ok(_))));
    assert_eq!(projected.load(Ordering::SeqCst), 2);
}

// ---------------------------------------------------------------- contexts

/// A full event metadata: a fact's cause with its origin, a correlation, an
/// instant and a program version.
fn full_meta() -> crate::v1::EventMeta {
    crate::v1::EventMeta {
        causation: Some(crate::v1::event_meta::Causation::Fact(
            crate::v1::FactCause {
                fact_id: Some(correlation(7)),
                provenance: Some(crate::v1::fact_cause::Provenance::External(
                    crate::v1::FactOrigin {
                        external_id: "pi_1234".to_string(),
                        ..crate::v1::FactOrigin::default()
                    },
                )),
            },
        )),
        correlation_id: Some(correlation(8)),
        recorded_at: Some(WireTime::of(instant(1_700_000_000))),
        program_version: "1.4.2+build.7".to_string(),
    }
}

/// Account 1's first event, as a policy's trigger.
fn trigger() -> crate::v1::EventRef {
    crate::v1::EventRef {
        stream: Some(crate::toys::cover("account", 1)),
        sequence: Some(crate::v1::Sequence::at(0)),
    }
}

/// A handler's instant is the router's, `ctx.command.recorded_at`: the
/// `HandleCall.recorded_at` the kernel stamped (decision 14.37). The
/// context keeps no instant of its own beside it, so the two never
/// disagree.
#[test]
fn a_contexts_instant_is_the_routers() {
    let ctx = super::Context::new(instant(5));
    assert_eq!(
        ctx.command.recorded_at,
        Some(instant(5)),
        "a unit test's instant is the router's field"
    );
    let ctx = ctx.with_command(CommandContext {
        recorded_at: Some(instant(9)),
        ..CommandContext::default()
    });
    assert_eq!(ctx.recorded_at(), instant(9));
}

/// A handler's context names its stream's root, and none without one.
#[test]
fn a_handlers_context_names_its_root() {
    let cover = crate::toys::cover("account", 1);
    let ctx = super::Context::new(instant(1)).with_command(CommandContext {
        cover: Some(cover.clone()),
        ..CommandContext::default()
    });
    assert_eq!(ctx.root(), cover.root.as_ref());
    assert_eq!(super::Context::new(instant(1)).root(), None);
}

/// A policy's context is its trigger and the trigger's whole metadata.
#[test]
fn a_policys_context_holds_the_whole_metadata() {
    let ctx = PolicyContext::of(trigger(), full_meta());
    assert_eq!(ctx.meta(), &full_meta());
    assert_eq!(ctx.command_id(), Some(&correlation(7)));
    assert_eq!(ctx.correlation_id(), &correlation(8));
    assert_eq!(
        ctx.fact_origin().map(|f| f.external_id.as_str()),
        Some("pi_1234")
    );
    assert_eq!(ctx.program_version(), "1.4.2+build.7");
    assert_eq!(ctx.recorded_at(), instant(1_700_000_000));
    let small = PolicyContext::new(trigger(), correlation(2), instant(3));
    assert_eq!(small.command_id(), None);
    assert_eq!(small.correlation_id(), &correlation(2));
    assert_eq!(small.recorded_at(), instant(3));
}

/// A context whose trigger names no stream (one only a test builds) has
/// the empty root.
#[test]
fn a_trigger_with_no_stream_has_the_empty_root() {
    let ctx = PolicyContext::new(crate::v1::EventRef::default(), correlation(1), instant(1));
    assert_eq!(ctx.source_root(), &crate::v1::Uuid::default());
}

/// A projector's context is its stream, sequence and the event's whole
/// metadata.
#[test]
fn a_projectors_context_holds_the_whole_metadata() {
    let stream = crate::toys::cover("account", 1);
    let ctx = ProjectionContext::of(stream.clone(), 4, full_meta());
    assert_eq!((ctx.stream(), ctx.sequence()), (&stream, 4));
    assert_eq!(ctx.meta(), &full_meta());
    assert_eq!(ctx.command_id(), Some(&correlation(7)));
    assert_eq!(ctx.correlation_id(), Some(&correlation(8)));
    assert_eq!(
        ctx.fact_origin().map(|f| f.external_id.as_str()),
        Some("pi_1234")
    );
    assert_eq!(ctx.program_version(), "1.4.2+build.7");
    assert_eq!(ctx.recorded_at(), instant(1_700_000_000));
    let small = ProjectionContext::new(stream, 4, instant(3));
    assert_eq!((small.command_id(), small.correlation_id()), (None, None));
    assert_eq!(small.recorded_at(), instant(3));
}

/// Why (ruling 878): what a projector keeps, it keeps by the root of the stream that
/// the event is of, and asks for it as a policy and a reactor do. A stream without a
/// root (one only a test builds) has the empty one, as theirs has.
#[test]
fn a_projector_asks_for_the_root_as_a_policy_and_a_reactor_do() {
    let trigger = trigger();
    let stream = trigger.stream.clone().unwrap();
    let ctx = ProjectionContext::of(stream.clone(), 4, full_meta());
    assert_eq!(Some(ctx.source_root()), stream.root.as_ref());
    let policys = PolicyContext::of(trigger, full_meta());
    assert_eq!(ctx.source_root(), policys.source_root());

    let rootless = crate::v1::Cover {
        root: None,
        ..stream
    };
    let ctx = ProjectionContext::of(rootless, 4, full_meta());
    assert_eq!(ctx.source_root(), &crate::v1::Uuid::default());
}

/// A projector keeping the metadata of each event it is handed.
struct Witness(Arc<std::sync::Mutex<Vec<crate::v1::EventMeta>>>);

impl AsyncProjector for Witness {
    fn project<'a>(
        &'a mut self,
        _: &'a crate::markup::Received<'a>,
        ctx: &'a ProjectionContext,
    ) -> Option<Projecting<'a>> {
        self.0.lock().unwrap().push(ctx.meta().clone());
        Some(Box::pin(std::future::ready(Ok(()))))
    }
}

/// The port hands a projector each event's whole metadata, as stored.
#[test]
fn a_projector_is_handed_each_events_whole_metadata() {
    let seen = Arc::default();
    let witness = Projected::new(Witness(Arc::clone(&seen)));
    let mut request = request();
    request.event.meta = Some(full_meta());
    crate::testing::block_on_ready(witness.project(&request, Deadline::NONE)).unwrap();
    assert_eq!(*seen.lock().unwrap(), [full_meta()]);
}

/// A projector whose every run fails: retryably (a [`super::Bug`] marked
/// UNAVAILABLE), or with a [`Report`] (a decode failure's shape).
struct Failing {
    retryable: bool,
}

impl AsyncProjector for Failing {
    fn project<'a>(
        &'a mut self,
        _: &'a crate::markup::Received<'a>,
        _: &'a ProjectionContext,
    ) -> Option<Projecting<'a>> {
        if self.retryable {
            let down = super::Bug::retryable(RetryableStatus::Unavailable, "toy-view-down", []);
            return Some(projecting(async move { Err(down) }));
        }
        let broke = Report::of(&NegativeTotal { total: -4 });
        Some(projecting(async move { Err(broke) }))
    }
}

/// `projector`'s answer to one event, on the port.
fn failed_with(projector: Failing) -> angzarr_router::error::CodedError {
    let port = Projected::new(projector);
    crate::testing::block_on_ready(port.project(&request(), Deadline::NONE))
        .expect_err("the run fails")
}

/// Why: a projector's retryable bug must reach the kernel under its
/// status, as a remote projector's does, or the kernel dead-letters at
/// once what a retry would have projected.
#[test]
fn a_projectors_retryable_bug_answers_its_status() {
    let error = failed_with(Failing { retryable: true });
    assert_eq!(error.code, angzarr_router::error::Code::Unavailable);
    assert_eq!(error.key, "ANGZARR_REASON_UNHANDLED_HANDLER_ERROR");
    assert_eq!(
        error.args.get("cause").map(String::as_str),
        Some("toy-view-down")
    );
}

/// Why: a report (a payload that does not decode) is a bug, INTERNAL,
/// dead-lettered at once, its code and args the cause.
#[test]
fn a_projectors_report_answers_a_bug_with_its_cause() {
    let error = failed_with(Failing { retryable: false });
    assert_eq!(error.code, angzarr_router::error::Code::Internal);
    assert_eq!(error.key, "ANGZARR_REASON_UNHANDLED_HANDLER_ERROR");
    let cause = |name: &str| error.args.get(name).map(String::as_str);
    assert_eq!(cause("cause"), Some("toy-ledger-negative-total"));
    assert_eq!(cause("cause.total"), Some("-4"));
}

// ---------------------------------------------------------------- failures

/// A failure reads as its refusal's code and args, or its bug's: never
/// English.
#[test]
fn a_failure_reads_as_its_refusal_or_its_bug() {
    let refused: Failed<Refused> = Failed::from(Refused::Overdrawn { short: 2 });
    let open: Failed<Refused> = Failed::from(Refused::AlreadyOpen);
    let broke: Failed<Refused> = Failed::bug(&NegativeTotal { total: -4 });

    assert_eq!(refused.to_string(), "toy-account-overdrawn short=2");
    assert_eq!(open.to_string(), "toy-account-already-open");
    assert_eq!(broke.to_string(), "toy-ledger-negative-total total=-4");
}

/// A retryable bug reads as its report's code and args, whatever its
/// status, and `widen` keeps it as it is, status and report.
#[test]
fn a_retryable_bug_reads_as_its_report() {
    let offline: Failed<Refused> = Failed::retryable_bug(
        RetryableStatus::ResourceExhausted,
        &NegativeTotal { total: -4 },
    );

    assert_eq!(offline.to_string(), "toy-ledger-negative-total total=-4");
    assert_eq!(
        offline.widen::<Refused>(),
        Failed::RetryableBug {
            status: RetryableStatus::ResourceExhausted,
            report: Report::of(&NegativeTotal { total: -4 }),
        }
    );
}

// ---------------------------------------------------------------- typed payloads

/// A payload of the type a reader decodes whose bytes do not decode is its
/// error, naming the type URL: what a policy's or a projector's handler
/// meets in an event it marks, a bug, never skipped as an event it does
/// not handle. One of another type is none of its; one that decodes to no
/// valid value is invalid.
#[test]
fn a_marked_payload_that_does_not_decode_is_its_error() {
    use coded_diagnostic::{Arg, Diagnostic as _};

    let mut corrupt = crate::pack(&ToyRefusal {
        code: "toy-account-not-open".to_string(),
    });
    corrupt.value = vec![0xff, 0xff, 0xff].into();
    let error = decode_message::<Refusal>(&corrupt)
        .expect_err("a payload of its type that does not decode fails it");
    assert_eq!(error.code(), coded_diagnostic::code!("payload-decode"));
    assert!(
        error.args().iter().any(|(name, arg)| *name == "type_url"
            && matches!(arg, Arg::Str(url) if *url == corrupt.type_url)),
        "{:?}",
        error.args()
    );
    let other = decode_message::<Refusal>(&AccountEvent::Opened.into_any());
    assert!(matches!(other, Ok(None)), "{other:?}");
    let empty = crate::pack(&ToyRefusal::default());
    let invalid = decode_message::<Refusal>(&empty);
    assert!(
        matches!(invalid, Err(crate::PayloadError::Invalid { .. })),
        "{invalid:?}"
    );
}

/// A typed refusal is keyed by its object's full type name, with no args:
/// a refusal is the business's answer, not a reason (decision 14.124), and
/// displays that key.
#[test]
fn a_typed_refusal_is_keyed_by_its_type() {
    use coded_diagnostic::Diagnostic as _;

    let object = Refusal {
        code: "toy-account-not-open".to_string(),
    };
    let typed = TypedRefusal::of(object.clone());
    assert_eq!(typed.code(), "toy.v1.ToyRefusal");
    assert!(typed.args().is_empty(), "{:?}", typed.args());
    assert_eq!(typed.to_string(), "toy.v1.ToyRefusal");
    assert_eq!(typed.object::<Refusal>(), Some(Arc::new(object.clone())));
    assert_eq!(typed.packed(), &pack_message(object));
}

/// Why: a policy's bug reaches the kernel as the handler marked it, a retryable one under its status, never flattened into a fatal
/// report.
#[test]
fn a_policys_bug_keeps_its_status() {
    use super::{policy_answer, Bug, Unsendable};
    use angzarr_router::error::HandlerError;
    let down = || Bug::retryable(RetryableStatus::Unavailable, "toy-view-down", []);
    let grpc = |bug: Option<Bug>| match bug.map(HandlerError::from) {
        Some(HandlerError::Coded(coded)) => Some(coded.code),
        _ => None,
    };
    let unavailable = Some(angzarr_router::error::Code::Unavailable);
    let answer = policy_answer::<Unsendable, _>(Err(down()));
    assert_eq!(grpc(answer.err()), unavailable);
}

/// The client library's step idempotence test helpers (C-0853, C-0878;
/// decision 14.104), on the hand-written counter: an aggregate of
/// angzarr-embedded as a dependent sees it (`::angzarr_embedded`, the
/// build of this crate its tests depend on), whose unit tests are where the
/// helpers are called.
mod step_helpers {
    use ::angzarr_embedded::markup::{
        assert_fact_step_idempotent, assert_step_idempotent, Bug, CommandContext, Context, Emit,
        FactEmit, Failed, Unrefusable,
    };
    use ::angzarr_embedded::Payload as _;

    use crate::hand_written::{Bumped, Counter, CounterEvent};
    use crate::toys::instant;

    /// The counter's continuation step bumping it up to ten: idempotent on
    /// its own result, since at ten it emits nothing.
    fn up_to_ten(counter: &Counter, _: &Context) -> Result<Option<Bumped>, Failed<Unrefusable>> {
        Ok((counter.total < 10).then(|| Bumped {
            by: 10 - counter.total,
        }))
    }

    /// A step bumping the counter by one whenever it runs: never
    /// idempotent.
    fn always_one(_: &Counter, _: &Context) -> Result<Bumped, Failed<Unrefusable>> {
        Ok(Bumped { by: 1 })
    }

    /// A step emitting nothing that continues every time it runs: never
    /// idempotent, though it emits nothing.
    fn always_continues(_: &Counter, _: &Context) -> Result<Emit<Counter>, Failed<Unrefusable>> {
        let nothing = |_: &Counter, _: &Context| Ok::<_, Failed<Unrefusable>>(None::<Bumped>);
        Ok(Emit::none().then(nothing))
    }

    /// The step helper passes a step idempotent on its own result and
    /// hands back the instance its first run left (C-0853): here the
    /// counter brought to ten. Guards the helper that skips applying the
    /// first run's events (it would see the step emit again) or hands back
    /// the instance it was given.
    #[test]
    fn the_step_helper_passes_an_idempotent_step() {
        let ctx = Context::new(instant(1));
        let after = assert_step_idempotent(Counter::default(), up_to_ten, &ctx);
        assert_eq!(after.total, 10);
    }

    /// The step helper fails a step that emits again on its own result,
    /// naming what the second run emitted (C-0853): a chain through such a
    /// step never settles, since there is no step cap.
    #[test]
    #[should_panic(
        expected = "the step is not idempotent: re-run on its own result, it emitted [Bumped(Bumped { by: 1 })]"
    )]
    fn the_step_helper_fails_a_step_that_emits_again() {
        assert_step_idempotent(Counter::default(), always_one, &Context::new(instant(1)));
    }

    /// The step helper fails a step that emits nothing but continues again
    /// on its own result: it never settles either.
    #[test]
    #[should_panic(
        expected = "the step is not idempotent: re-run on its own result, it emitted [] and continued"
    )]
    fn the_step_helper_fails_a_step_that_continues_again() {
        assert_step_idempotent(
            Counter::default(),
            always_continues,
            &Context::new(instant(1)),
        );
    }

    /// The counter's fact step bumping it up to ten: idempotent on its own
    /// result.
    fn fact_up_to_ten(counter: &Counter, _: &CommandContext) -> Result<FactEmit<Counter>, Bug> {
        let bump = (counter.total < 10).then(|| {
            CounterEvent::Bumped(Bumped {
                by: 10 - counter.total,
            })
            .into_any()
        });
        Ok(FactEmit::of(bump))
    }

    /// A fact step bumping the counter by one whenever it runs: never
    /// idempotent.
    fn fact_always_one(_: &Counter, _: &CommandContext) -> Result<FactEmit<Counter>, Bug> {
        Ok(FactEmit::of([
            CounterEvent::Bumped(Bumped { by: 1 }).into_any()
        ]))
    }

    /// The fact step helper passes a fact step idempotent on its own result
    /// (C-0878; decisions 14.104 and 14.110), its own events folded in
    /// through the counter's applier. Guards the helper that skips the fold
    /// (it would see the step emit again).
    #[test]
    fn the_fact_step_helper_passes_an_idempotent_step() {
        let ctx = CommandContext::default();
        assert_fact_step_idempotent(&Counter::default(), fact_up_to_ten, &ctx);
    }

    /// The fact step helper fails a fact step that emits again on its own
    /// result, naming what the second run emitted (C-0878).
    #[test]
    #[should_panic(expected = "the fact step is not idempotent: EmittedAgain")]
    fn the_fact_step_helper_fails_a_step_that_emits_again() {
        let ctx = CommandContext::default();
        assert_fact_step_idempotent(&Counter::default(), fact_always_one, &ctx);
    }
}

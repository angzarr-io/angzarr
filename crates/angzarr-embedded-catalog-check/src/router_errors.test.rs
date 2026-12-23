//! angzarr-router's errors as its raise sites build them, each reached
//! through the router's public API the way a host reaches it: what the
//! catalog check holds to the spec's keys (`lib.test.rs`). A sample built
//! from a key's declaration would hold the declaration to itself; these are
//! the router's own constructions, with the args it really gives.

use std::future::Future;
use std::pin::pin;
use std::task::{Context, Poll, Waker};

use angzarr_embedded::angzarr_router as router;
use angzarr_embedded::Any;
use router::aggregate::{AggregateDispatch, Emit};
use router::error::{Bug, CodedError, HandlerError, Refusal, RetryableStatus};
use router::policy::PolicyDispatch;
use router::process_manager::ProcessManagerDispatch;
use router::projector::ProjectorDispatch;
use router::rebuild::{FoldFailure, Rebuilder};
use router::router::RouterBuilder;
use router::upcaster::UpcasterDispatch;
use router::{cpb, pb};

/// The event type the samples' appliers, folds and handlers take.
const TAKEN: &str = "toy.v1.Taken";
/// The command type the samples' aggregates take.
const TAKE: &str = "toy.v1.Take";

/// A payload of `full_name`, empty.
fn any(full_name: &str) -> Any {
    Any {
        type_url: router::type_url(full_name),
        value: Default::default(),
    }
}

fn page(sequence: u64, event: Any) -> pb::EventPage {
    pb::EventPage {
        body: Some(pb::event_page::Body::Event(event)),
        sequence: Some(pb::Sequence::at(sequence)),
        meta: None,
    }
}

/// A book of `TAKEN` events at `sequences`.
fn taken(sequences: impl IntoIterator<Item = u64>) -> pb::EventBook {
    pb::EventBook {
        pages: sequences.into_iter().map(|s| page(s, any(TAKEN))).collect(),
        ..Default::default()
    }
}

/// A book whose only history is a starting state of `state` at sequence 2.
fn starting(state: Any) -> pb::EventBook {
    pb::EventBook {
        snapshot: Some(pb::Snapshot {
            sequence: Some(pb::Sequence::at(2)),
            state: Some(state),
            ..Default::default()
        }),
        ..Default::default()
    }
}

fn command(payload: Any) -> cpb::HandleRequest {
    cpb::HandleRequest {
        command: Some(pb::CommandBook {
            page: Some(pb::CommandPage {
                payload: Some(payload),
                ..Default::default()
            }),
            ..Default::default()
        }),
        ..Default::default()
    }
}

fn fact(payload: Any) -> cpb::RecordRequest {
    cpb::RecordRequest {
        fact: Some(pb::ReferenceBook {
            page: Some(pb::FactPage {
                payload: Some(payload),
                ..Default::default()
            }),
            ..Default::default()
        }),
        ..Default::default()
    }
}

/// The refusal of a sent `TAKE` command.
fn refused_take() -> pb::RefusedCommand {
    pb::RefusedCommand {
        command: Some(command(any(TAKE)).command.unwrap_or_default()),
        refusal: Some(any("toy.v1.NotEnough")),
        ..Default::default()
    }
}

/// An aggregate with no handler and no state.
fn aggregate() -> AggregateDispatch<()> {
    AggregateDispatch::new("toy", "toy", Rebuilder::new(|| ()))
}

/// An aggregate whose `TAKE` handler fails with `failure`.
fn failing(failure: fn() -> HandlerError) -> AggregateDispatch<()> {
    aggregate().on_command(TAKE, move |_, _, _| Err(failure()))
}

/// A rebuilder of no state whose state type is declared.
fn stateless() -> Rebuilder<()> {
    Rebuilder::new(|| ()).with_state_type("toy.v1.State")
}

/// `answered`'s error: the raise site at `site` must have raised one.
fn raised<T>(site: &str, answered: Result<T, CodedError>) -> CodedError {
    match answered {
        Err(error) => error,
        Ok(_) => panic!("{site}: answered, raising nothing"),
    }
}

/// `future`'s answer: nothing here waits.
fn now<F: Future>(future: F) -> F::Output {
    match pin!(future).poll(&mut Context::from_waker(Waker::noop())) {
        Poll::Ready(answer) => answer,
        Poll::Pending => panic!("nothing here waits"),
    }
}

/// A raise site: where it is, and the call that raises its error.
type Site = (&'static str, fn() -> CodedError);

/// Each of the router's raise sites, named, and the error it raised.
pub(crate) fn all() -> Vec<(&'static str, CodedError)> {
    let sites: [Site; 22] = [
        ("Handle: a command no handler takes", unknown_command),
        ("Record: a fact no handler takes", unknown_fact),
        ("decode_message: bytes that do not decode", undecodable),
        (
            "rebuild: a starting state that does not decode",
            corrupt_start,
        ),
        ("rebuild: a codec that panics", panicking_codec),
        ("rebuild: an applier failing with a key", failing_applier),
        ("rebuild: a batched fold failing at no page", failing_fold),
        (
            "Handle: an emitted event that does not fold",
            failing_emitted,
        ),
        ("Project: a fold handler that refuses", refusing_projector),
        ("Project: a fold handler that panics", panicking_projector),
        ("Handle: an unclassified failure", unclassified),
        ("Handle: a handler that panics", panicking_handler),
        ("Handle: a handler's own bug", own_bug),
        ("Record: a retryable bug", retryable),
        ("React: a policy that refuses", refusing_policy),
        ("upcast: a split into no parts", empty_split),
        (
            "HandleRefusal: a policy with no callback",
            policy_without_callback,
        ),
        (
            "HandleRefusal: a process manager with no callback",
            manager_without_callback,
        ),
        ("build: no component", no_component),
        ("build: a second component", second_component),
        ("refuse_another_component", another_component),
        ("dispatch: a kind the router does not host", wrong_kind),
    ];
    sites
        .into_iter()
        .map(|(site, raise)| (site, raise()))
        .collect()
}

fn unknown_command() -> CodedError {
    raised(
        "handle",
        aggregate().handle(&command(any("toy.v1.Unknown"))),
    )
}

fn unknown_fact() -> CodedError {
    raised("record", aggregate().record(&fact(any("toy.v1.Unknown"))))
}

fn undecodable() -> CodedError {
    raised(
        "decode_message",
        router::decode_message::<pb::EventBook>(
            router::error::PayloadKind::Event,
            &Any {
                value: vec![0xff, 0xff, 0xff].into(),
                ..any("io.angzarr.v1.EventBook")
            },
        ),
    )
}

fn corrupt_start() -> CodedError {
    let state = Any {
        type_url: router::type_url("io.angzarr.v1.Cover"),
        value: vec![0xff, 0xff, 0xff].into(),
    };
    let rebuilder = Rebuilder::<pb::Cover>::of_message();
    raised("rebuild", rebuilder.rebuild(Some(&starting(state))))
}

fn panicking_codec() -> CodedError {
    let rebuilder = stateless().with_state_codec(
        |_: &Any| -> Result<(), Box<dyn std::error::Error + Send + Sync>> { panic!("a codec bug") },
        |_: &()| Any::default(),
    );
    raised(
        "rebuild",
        rebuilder.rebuild(Some(&starting(any("toy.v1.State")))),
    )
}

fn failing_applier() -> CodedError {
    let rebuilder = stateless().apply(TAKEN, |_, _| {
        Err(CodedError::undecodable(
            router::error::PayloadKind::Event,
            "/toy.v1.Inner",
            "toy.v1.Inner",
            "bad bytes",
        )
        .into())
    });
    raised("rebuild", rebuilder.rebuild(Some(&taken([0]))))
}

fn failing_fold() -> CodedError {
    let rebuilder = stateless().with_fold(|_, _, _| {
        Err(FoldFailure {
            page_index: None,
            cause: None,
        })
    });
    raised("rebuild", rebuilder.rebuild(Some(&taken([3, 4]))))
}

fn failing_emitted() -> CodedError {
    let rebuilder = stateless().apply(TAKEN, |_, _| Err("a bad applier".into()));
    let aggregate = AggregateDispatch::new("toy", "toy", rebuilder)
        .on_command(TAKE, |_, _, _| Ok(Emit::of([any(TAKEN)])));
    raised("handle", aggregate.handle(&command(any(TAKE))))
}

fn refusing_projector() -> CodedError {
    let projector = ProjectorDispatch::new("toy-projector", || ())
        .with_projection_type("toy.v1.Board")
        .on_event(TAKEN, |_, _, _| {
            Err(Refusal::new(any("toy.v1.NotEnough")).into())
        });
    let run = cpb::ProjectRequest {
        events: Some(taken([0])),
        resequenced: false,
    };
    raised("dispatch", projector.dispatch(&run))
}

fn panicking_projector() -> CodedError {
    let projector = ProjectorDispatch::new("toy-projector", || ())
        .with_projection_type("toy.v1.Board")
        .on_event(TAKEN, |_, _, _| panic!("a fold bug"));
    let run = cpb::ProjectRequest {
        events: Some(taken([0, 1])),
        resequenced: false,
    };
    raised("dispatch", projector.dispatch(&run))
}

fn unclassified() -> CodedError {
    let aggregate = failing(|| HandlerError::Other("connection reset".to_string()));
    raised("handle", aggregate.handle(&command(any(TAKE))))
}

fn panicking_handler() -> CodedError {
    let aggregate = aggregate().on_command(TAKE, |_, _, _| panic!("a handler bug"));
    raised("handle", aggregate.handle(&command(any(TAKE))))
}

fn own_bug() -> CodedError {
    let aggregate = failing(|| {
        CodedError::bug(
            "TOY_LEDGER_OFFLINE",
            [("ledger".to_string(), "main".to_string())],
        )
        .into()
    });
    raised("handle", aggregate.handle(&command(any(TAKE))))
}

fn retryable() -> CodedError {
    let aggregate = aggregate().on_fact(TAKEN, |_, _, _| {
        Err(Bug::retryable(
            RetryableStatus::Unavailable,
            "TOY_LEDGER_OFFLINE",
            [],
        ))
    });
    raised("record", aggregate.record(&fact(any(TAKEN))))
}

fn refusing_policy() -> CodedError {
    let policy = PolicyDispatch::new("toy-policy").on_event("toy", TAKEN, |_, _| {
        Err(Refusal::new(any("toy.v1.NotEnough")).into())
    });
    let delivered = cpb::ReactRequest {
        events: Some(taken([0])),
    };
    raised("react", policy.react(&delivered))
}

fn empty_split() -> CodedError {
    let upcaster =
        UpcasterDispatch::new("toy-upcaster", "toy")
            .split_rule("toy.v0.Taken", &[TAKEN], |_| Ok(Vec::new()));
    raised("upcast_parts", upcaster.upcast_parts(&any("toy.v0.Taken")))
}

fn policy_without_callback() -> CodedError {
    let policy = PolicyDispatch::new("toy-policy");
    raised("handle_refusal", policy.handle_refusal(&refused_take()))
}

fn manager_without_callback() -> CodedError {
    let manager = ProcessManagerDispatch::new("toy-pm", "toy-pm", Rebuilder::new(|| ()));
    let refusal = cpb::RecordRefusal {
        refused: Some(refused_take()),
    };
    let request = cpb::RecordRequest {
        fact: Some(pb::ReferenceBook {
            page: Some(pb::FactPage {
                payload: Some(angzarr_embedded::pack(&refusal)),
                ..Default::default()
            }),
            ..Default::default()
        }),
        ..Default::default()
    };
    raised("record", manager.record(&request))
}

fn no_component() -> CodedError {
    raised("build", RouterBuilder::new().build())
}

fn second_component() -> CodedError {
    let builder = RouterBuilder::new()
        .aggregate("toy-aggregate", aggregate())
        .projector(
            "toy-projector",
            ProjectorDispatch::new("toy-projector", || ()),
        );
    raised("build", builder.build())
}

fn another_component() -> CodedError {
    let router = RouterBuilder::new()
        .aggregate("toy-aggregate", aggregate())
        .build();
    let router = router.unwrap_or_else(|e| panic!("one aggregate: {e}"));
    router.refuse_another_component("toy-projector")
}

fn wrong_kind() -> CodedError {
    let router = RouterBuilder::new()
        .aggregate("toy-aggregate", aggregate())
        .build();
    let router = router.unwrap_or_else(|e| panic!("one aggregate: {e}"));
    let run = cpb::ProjectRequest::default();
    raised("dispatch_project", now(router.dispatch_project(&run)))
}

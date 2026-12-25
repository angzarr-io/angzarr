//! RouterBuilder / Router: one router hosts ONE component (owner ruling: one
//! coordinator, one component, one business process). Build-time validation
//! (C-0060, C-0580) and dispatch to that component, on the component
//! contract's messages (decision 14.118).

use angzarr_proto::Any;

use crate::aggregate::{AggregateDispatch, Emit, FactEmit};
use crate::cpb;
use crate::cpb::{CommandHandlerService, PolicyService, ProjectorService};
use crate::error::{AngzarrReason, CodedError};
use crate::pb;
use crate::policy::{self, PolicyDispatch};
use crate::projector::ProjectorDispatch;
use crate::rebuild::Rebuilder;
use crate::router::{Router, RouterBuilder};
use crate::send::BoxFuture;
use crate::test_support::{
    accepted, command_page, event_page, fact_page, facts_of, fresh_rebuilder, now, uuid_of,
    LedgerState, TestState,
};
use crate::type_url;
use crate::Deadline;

fn any_of_type(fq: &str) -> Any {
    Any {
        type_url: type_url(fq),
        value: Default::default(),
    }
}

/// An aggregate in `aggregate` handling `commands`, each emitting one event
/// tagged (type URL) with `label`.
fn aggregate(
    label: &'static str,
    aggregate: &str,
    commands: &[&str],
) -> AggregateDispatch<TestState> {
    let mut agg = AggregateDispatch::new(label, aggregate, fresh_rebuilder());
    for c in commands {
        agg = agg.on_command(c, move |_, _, _| Ok(Emit::of([any_of_type(label)])));
    }
    agg
}

fn command(aggregate: &str, fq: &str) -> cpb::HandleRequest {
    cpb::HandleRequest {
        command: Some(pb::CommandBook {
            cover: Some(pb::Cover {
                aggregate: aggregate.to_string(),
                ..Default::default()
            }),
            page: Some(command_page(any_of_type(fq))),
        }),
        ..Default::default()
    }
}

/// A fact of `fq` recorded to `aggregate`.
fn fact(aggregate: &str, fq: &str) -> cpb::RecordRequest {
    cpb::RecordRequest {
        fact: Some(pb::ReferenceBook {
            cover: Some(pb::Cover {
                aggregate: aggregate.to_string(),
                ..Default::default()
            }),
            page: Some(fact_page(any_of_type(fq))),
        }),
        ..Default::default()
    }
}

fn label_of(events: &[Any]) -> String {
    events
        .first()
        .map(|any| crate::type_name_from_url(&any.type_url).to_string())
        .unwrap_or_default()
}

fn emitted_label(resp: &cpb::HandleResponse) -> String {
    label_of(&accepted(resp).events)
}

fn recorded_label(resp: &cpb::RecordResponse) -> String {
    label_of(&resp.accepted.as_ref().expect("accepted").events)
}

fn build_err(builder: RouterBuilder) -> CodedError {
    match builder.build() {
        Ok(_) => panic!("expected the build to fail"),
        Err(err) => err,
    }
}

#[test]
fn an_empty_configuration_fails_to_build() {
    assert_eq!(
        build_err(RouterBuilder::new()).key,
        AngzarrReason::NoHandlersRegistered.as_str_name(),
        "C-0060"
    );
}

/// A builder holding one component of `kind`, named `name`.
fn with_one(builder: RouterBuilder, kind: &str, name: &'static str) -> RouterBuilder {
    match kind {
        "aggregate" => builder.aggregate(name, aggregate(name, "order", &["test.Create"])),
        "policy" => builder.policy(PolicyDispatch::new(name)),
        _ => builder.projector(name, ProjectorDispatch::new(name, || ())),
    }
}

const KINDS: [&str; 3] = ["aggregate", "policy", "projector"];

// C-0580: one owner, the router, and one arg set, each a component name
// (decisions 14.87 and 14.88): `registered` and `refused`.
#[test]
fn a_router_hosts_one_component_and_refuses_a_second_of_any_kind() {
    for first in KINDS {
        assert!(
            with_one(RouterBuilder::new(), first, "first")
                .build()
                .is_ok(),
            "one {first} builds"
        );
        for second in KINDS {
            let err = build_err(with_one(
                with_one(RouterBuilder::new(), first, "first"),
                second,
                "second",
            ));
            assert_eq!(err.key, "ANGZARR_REASON_DUPLICATE_COMPONENT");
            assert_eq!(err.code, crate::error::Code::Internal);
            let extra = |key: &str| err.args.get(key).map(String::as_str);
            assert_eq!(
                extra(angzarr_proto::v1::reason_args::REGISTERED),
                Some("first")
            );
            assert_eq!(
                extra(angzarr_proto::v1::reason_args::REFUSED),
                Some("second")
            );
            assert_eq!(err.args.len(), 2, "{:?}", err.args);
        }
    }
}

#[test]
fn a_router_dispatches_commands_and_facts_to_its_aggregate() {
    let router = RouterBuilder::new()
        .aggregate(
            "created",
            aggregate("created", "order", &["test.Create"]).on_fact("test.Paid", |_, _, _| {
                Ok(FactEmit::of([any_of_type("paid")]))
            }),
        )
        .build()
        .expect("build");
    let resp = now(router.dispatch_handle(&command("order", "test.Create"))).expect("command");
    assert_eq!(emitted_label(&resp), "created");
    let resp = now(router.dispatch_record(&fact("order", "test.Paid"))).expect("fact");
    assert_eq!(recorded_label(&resp), "paid");
    let err = now(router.dispatch_handle(&command("order", "test.Unknown"))).unwrap_err();
    assert_eq!(err.key, "ANGZARR_REASON_UNKNOWN_COMMAND_TYPE");
    crate::test_support::assert_bug(&err);
    let err = now(router.dispatch_record(&fact("order", "test.Unrecorded"))).unwrap_err();
    assert_eq!(err.key, AngzarrReason::NoFactHandler.as_str_name());
    crate::test_support::assert_bug(&err);
}

fn trigger(aggregate: &str) -> cpb::ReactRequest {
    cpb::ReactRequest {
        events: Some(pb::EventBook {
            cover: Some(pb::Cover {
                aggregate: aggregate.to_string(),
                ..Default::default()
            }),
            pages: vec![event_page(any_of_type("test.Created"))],
            ..Default::default()
        }),
    }
}

fn reserve() -> cpb::Output {
    policy::command(Some(uuid_of(1)), any_of_type("test.Reserve"))
}

#[test]
fn a_router_runs_its_policy() {
    let router = RouterBuilder::new()
        .policy(
            PolicyDispatch::new("s").on_event("order", "test.Created", |_, _| Ok(vec![reserve()])),
        )
        .build()
        .expect("build");
    assert_eq!(
        now(router.dispatch_react(&trigger("order")))
            .expect("policy")
            .outputs,
        policy::caused_by(vec![reserve()], pb::Sequence::at(0))
    );
    // Decision 14.42: the coordinator delivers only the input aggregate's
    // events, and the router guards no envelope: a trigger from another
    // aggregate is handled all the same.
    assert_eq!(
        now(router.dispatch_react(&trigger("billing")))
            .expect("policy")
            .outputs
            .len(),
        1
    );
}

fn run(aggregate: &str) -> cpb::ProjectRequest {
    cpb::ProjectRequest {
        events: trigger(aggregate).events,
        state: None,
    }
}

#[test]
fn a_router_answers_its_projectors_projection() {
    let router = RouterBuilder::new()
        .projector(
            "p1",
            ProjectorDispatch::new("p1", || ()).finish(|_, _| Ok(any_of_type("test.Projected"))),
        )
        .build()
        .expect("build");
    let projection = now(router.dispatch_project(&run("order"))).expect("projection");
    assert_eq!(projection.state, Some(any_of_type("test.Projected")));
}

// Dispatching a kind the router does not host is a misroute:
// ANGZARR_REASON_NO_COMPONENT_OF_KIND, UNIMPLEMENTED (C-0670), for every
// verb of every other kind.
#[test]
fn a_router_refuses_dispatch_of_another_kind() {
    let no_kind = AngzarrReason::NoComponentOfKind.as_str_name();
    for kind in KINDS {
        let router: Router = with_one(RouterBuilder::new(), kind, "one")
            .build()
            .expect("build");
        let answers: [(&str, _); 5] = [
            (
                "aggregate",
                now(router.dispatch_handle(&command("order", "test.Create"))).err(),
            ),
            (
                "aggregate",
                now(router.dispatch_record(&fact("order", "test.Paid"))).err(),
            ),
            (
                "policy",
                now(router.dispatch_react(&trigger("order"))).err(),
            ),
            (
                "policy",
                now(router.dispatch_handle_refusal(&crate::pb::RefusedCommand::default())).err(),
            ),
            (
                "projector",
                now(router.dispatch_project(&run("order"))).err(),
            ),
        ];
        for (verb_kind, err) in answers {
            if verb_kind == kind {
                continue;
            }
            let err = err.unwrap_or_else(|| panic!("a {kind} router answered a {verb_kind} verb"));
            assert_eq!(err.key, no_kind, "{kind} router, {verb_kind} verb");
            assert_eq!(err.code, crate::error::Code::Unimplemented);
        }
    }
}

// --- boxed and hand-written components ---------------------------------------

#[test]
fn boxed_components_build_routers() {
    let boxed: Box<dyn CommandHandlerService> =
        Box::new(aggregate("boxed", "order", &["test.Create"]));
    let router = RouterBuilder::new()
        .aggregate("boxed", boxed)
        .build()
        .expect("build");
    let resp = now(router.dispatch_handle(&command("order", "test.Create"))).expect("dispatch");
    assert_eq!(emitted_label(&resp), "boxed");

    let projector: Box<dyn ProjectorService> =
        Box::new(ProjectorDispatch::new("p", || ()).finish(|_, _| Ok(any_of_type("boxed"))));
    let router = RouterBuilder::new()
        .projector("p", projector)
        .build()
        .expect("build");
    let projection =
        now(router.dispatch_project(&cpb::ProjectRequest::default())).expect("dispatch");
    assert_eq!(projection.state, Some(any_of_type("boxed")));
}

/// A hand-written aggregate.
struct Plain;

impl CommandHandlerService for Plain {
    fn handle<'a>(
        &'a self,
        _: &'a cpb::HandleRequest,
        _deadline: Deadline,
    ) -> BoxFuture<'a, Result<cpb::HandleResponse, CodedError>> {
        Box::pin(async move { Ok(cpb::HandleResponse::default()) })
    }
    fn record<'a>(
        &'a self,
        _: &'a cpb::RecordRequest,
        _deadline: Deadline,
    ) -> BoxFuture<'a, Result<cpb::RecordResponse, CodedError>> {
        Box::pin(async move {
            Ok(cpb::RecordResponse {
                rules_version: "plain".to_string(),
                ..Default::default()
            })
        })
    }
}

#[test]
fn a_hand_written_aggregate_builds_a_router() {
    let router = RouterBuilder::new()
        .aggregate("plain", Plain)
        .build()
        .expect("build");
    assert_eq!(
        now(router.dispatch_handle(&command("plain", "test.Plain"))).expect("dispatch"),
        cpb::HandleResponse::default()
    );
    assert_eq!(
        now(router.dispatch_record(&fact("plain", "test.Plain")))
            .expect("dispatch")
            .rules_version,
        "plain"
    );
}

// A host offered a component after its router is built refuses it beside
// the one it has, naming both (C-0580).
#[test]
fn a_router_refuses_another_component_naming_both() {
    let router = RouterBuilder::new()
        .aggregate("plain", Plain)
        .build()
        .expect("build");
    let err = router.refuse_another_component("payment");
    assert_eq!(err.key, AngzarrReason::DuplicateComponent.as_str_name());
    assert_eq!(
        err.args,
        [
            ("refused".to_string(), "payment".to_string()),
            ("registered".to_string(), "plain".to_string()),
        ]
        .into()
    );
}

// A runtime holds every component by its service's trait alone, and calls
// it there: what it is answered is the dispatcher's own answer.
#[test]
fn a_held_component_answers_as_itself() {
    let none = Deadline::NONE;
    let agg: Box<dyn CommandHandlerService> = Box::new(
        AggregateDispatch::new("agg", "agg", Rebuilder::<LedgerState>::of_message())
            .with_rules_version("3")
            .on_command("test.Start", |_, _, _| Ok(Emit::none()))
            .on_fact("test.Seen", |_, _, _| Ok(FactEmit::none())),
    );
    let handled = now(agg.handle(&command("agg", "test.Start"), none));
    assert_eq!(handled.expect("handled").rules_version, "3");
    let recorded = now(agg.record(&fact("agg", "test.Seen"), none));
    assert_eq!(recorded.expect("recorded").rules_version, "3");

    let projector: Box<dyn ProjectorService> =
        Box::new(ProjectorDispatch::new("p", || ()).finish(|_, _| Ok(any_of_type("p"))));
    let projected = now(projector.project(&run("order"), none));
    assert_eq!(projected.expect("projected").state, Some(any_of_type("p")));
}

// --- the registration descriptor (types.proto ComponentDescriptor) -----------

fn ledger(version: &str) -> AggregateDispatch<LedgerState> {
    AggregateDispatch::new("ledger", "ledger", Rebuilder::of_message())
        .with_rules_version(version)
        .on_command("test.Ledger", |_, _, _| Ok(Emit::none()))
}

// Decision 14.42: angzarr-cli generates the descriptor at build time; the
// business process answers Describe with it unchanged, and the router builds
// and checks none. One the coordinator would refuse is answered as given,
// and a router given none answers none.
#[test]
fn describe_answers_the_descriptor_it_was_given_unchanged() {
    let given = pb::ComponentDescriptor {
        name: "ledger".to_string(),
        rules_version: String::new(),
        kind: Some(pb::component_descriptor::Kind::Policy(
            pb::PolicyDescriptor {
                sends: vec!["inventory.v1.Reserve".to_string()],
                ..Default::default()
            },
        )),
    };
    let router = RouterBuilder::new()
        .aggregate("ledger", ledger(""))
        .descriptor(given.clone())
        .build()
        .expect("build");
    assert_eq!(router.component_descriptor(), Some(&given));
    let undescribed = RouterBuilder::new()
        .aggregate("ledger", ledger("1"))
        .build()
        .expect("build");
    assert_eq!(undescribed.component_descriptor(), None);
}

/// A hand-written policy (a policy in another process, say), answering one output per trigger and translating every refusal into a
/// fact named for the refused command's type.
struct Relay;

impl PolicyService for Relay {
    fn react<'a>(
        &'a self,
        _: &'a cpb::ReactRequest,
        _deadline: Deadline,
    ) -> BoxFuture<'a, Result<cpb::ReactResponse, CodedError>> {
        Box::pin(async move {
            Ok(cpb::ReactResponse {
                outputs: vec![reserve()],
            })
        })
    }
    fn handle_refusal<'a>(
        &'a self,
        req: &'a crate::pb::RefusedCommand,
        _deadline: Deadline,
    ) -> BoxFuture<'a, Result<cpb::HandleRefusalResponse, CodedError>> {
        Box::pin(async move {
            let refused = req
                .command
                .as_ref()
                .and_then(|book| book.page.as_ref())
                .and_then(|page| page.payload.as_ref())
                .map(|payload| payload.type_url.clone())
                .unwrap_or_default();
            Ok(cpb::HandleRefusalResponse {
                state: None,
                outputs: vec![policy::fact(
                    None,
                    any_of_type(&format!("relayed{refused}")),
                )],
            })
        })
    }
}

/// A refusal of a `test.Reserve` command, triggered by an `order` event.
fn reserve_refused() -> crate::pb::RefusedCommand {
    crate::pb::RefusedCommand {
        trigger: trigger("order").events,
        command: Some(pb::CommandBook {
            page: Some(command_page(any_of_type("test.Reserve"))),
            ..Default::default()
        }),
        answer: Some(crate::pb::refused_command::Answer::Refusal(any_of_type(
            "test.Short",
        ))),
    }
}

// A policy as a runtime holds it, whatever it is (decision 14.41): a
// hand-written one, boxed, answers through the trait.
#[test]
fn a_hand_written_policy_answers_through_its_services_trait() {
    let boxed: Box<dyn PolicyService> = Box::new(Relay);
    assert_eq!(
        now(PolicyService::react(
            &boxed,
            &trigger("order"),
            Deadline::NONE
        ))
        .expect("policy")
        .outputs,
        [reserve()]
    );
    assert_eq!(
        facts_of(
            now(PolicyService::handle_refusal(
                &boxed,
                &reserve_refused(),
                Deadline::NONE
            ))
            .expect("answered")
        ),
        [any_of_type("relayed/test.Reserve")]
    );
}

// A PolicyDispatch through the trait: its outputs, and its one refusal
// callback's payload.
#[test]
fn a_policy_dispatch_answers_through_its_services_trait() {
    let dispatch = PolicyDispatch::new("s")
        .sending(["test.Reserve"])
        .on_event("order", "test.Created", |_, _| Ok(vec![reserve()]))
        .on_refused(|_, _, _| {
            Ok(vec![crate::policy::fact(
                None,
                any_of_type("test.ReserveFailed"),
            )])
        });
    let policy: &dyn PolicyService = &dispatch;
    assert_eq!(
        now(PolicyService::react(
            policy,
            &trigger("order"),
            Deadline::NONE
        ))
        .expect("policy")
        .outputs,
        policy::caused_by(vec![reserve()], pb::Sequence::at(0))
    );
    assert_eq!(
        facts_of(
            now(PolicyService::handle_refusal(
                policy,
                &reserve_refused(),
                Deadline::NONE
            ))
            .expect("translated")
        ),
        [any_of_type("test.ReserveFailed")]
    );
    let boxed: Box<dyn PolicyService> = Box::new(dispatch);
    assert_eq!(
        facts_of(
            now(PolicyService::handle_refusal(
                &boxed,
                &reserve_refused(),
                Deadline::NONE
            ))
            .expect("translated")
        ),
        [any_of_type("test.ReserveFailed")]
    );
}

/// Why (Editions, "Built now"): a program built today must not take a trial for
/// the real thing, so its business code never sees what names an edition,
/// whoever sent it and by whichever call; the empty name is one too.
#[test]
fn what_names_an_edition_is_refused_before_any_business_code() {
    let trial = |edition: &str| pb::Cover {
        edition: Some(edition.to_string()),
        ..crate::test_support::stream("order", None, 1)
    };
    let aggregate = AggregateDispatch::new("order", "order", fresh_rebuilder())
        .on_command("test.Create", |_, _, _| panic!("a command was decided"))
        .on_fact("test.Paid", |_, _, _| panic!("a fact was decided"));
    let policy = PolicyDispatch::new("s")
        .on_event("order", "test.Created", |_, _| panic!("a reaction ran"))
        .on_refused(|_, _, _| panic!("a refusal callback ran"));
    let projector = ProjectorDispatch::new("p", || panic!("a projection began"))
        .on_event("test.Created", |_: &mut (), _, _| Ok(()));
    for edition in ["what-if", ""] {
        let mut sent = command("order", "test.Create");
        sent.command.as_mut().unwrap().cover = Some(trial(edition));
        let mut told = fact("order", "test.Paid");
        told.fact.as_mut().unwrap().cover = Some(trial(edition));
        let mut handed = trigger("order");
        handed.events.as_mut().unwrap().cover = Some(trial(edition));
        let refused_command = pb::RefusedCommand {
            command: sent.command.clone(),
            ..Default::default()
        };
        let refused_trigger = pb::RefusedCommand {
            trigger: handed.events.clone(),
            ..Default::default()
        };
        let run = cpb::ProjectRequest {
            events: handed.events.clone(),
            ..Default::default()
        };
        let expected = CodedError::new(
            crate::error::Code::InvalidArgument,
            "angzarr-router-unknown-edition",
            [("edition".to_string(), edition.to_string())],
        );
        let refusals = [
            aggregate.handle(&sent).err(),
            aggregate.record(&told).err(),
            policy.react(&handed).err(),
            policy.handle_refusal(&refused_command).err(),
            policy.handle_refusal(&refused_trigger).err(),
            projector.dispatch(&run).err(),
        ];
        for refused in refusals {
            assert_eq!(refused.as_ref(), Some(&expected));
        }
    }
}

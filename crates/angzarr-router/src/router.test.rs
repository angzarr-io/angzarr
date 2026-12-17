//! RouterBuilder / Router: one router hosts ONE component (owner ruling: one
//! coordinator, one component, one business process). Build-time validation
//! (C-0060, C-0580) and dispatch to that component, on the component
//! contract's messages (decision 14.118).

use angzarr_proto::Any;

use crate::aggregate::{AggregateDispatch, Emit, FactEmit};
use crate::cpb;
use crate::error::{AngzarrReason, CodedError};
use crate::pb;
use crate::policy::{self, PolicyDispatch};
use crate::process_manager::{ProcessManagerDispatch, Reaction};
use crate::projector::ProjectorDispatch;
use crate::rebuild::Rebuilder;
use crate::router::{
    CommandHandler, DynCommandHandler, DynPolicyComponent, DynProcessManagerHandler,
    DynProjectorHandler, PolicyComponent, ProcessManagerHandler, ProjectorHandler, Router,
    RouterBuilder,
};
use crate::test_support::{
    accepted, command_page, event_page, fact_page, facts_of, fresh_rebuilder, now, uuid_of,
    LedgerState, TestState,
};
use crate::type_url;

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

/// A process manager in `pm` answering each `test.Created` with a
/// `test.Started` event and a `test.Reserve` command.
fn pm(name: &'static str) -> ProcessManagerDispatch<LedgerState> {
    ProcessManagerDispatch::new(name, "pm", Rebuilder::<LedgerState>::of_message())
        .with_rules_version("9")
        .on_event("test.Created", |_, _, _| {
            Ok(Reaction {
                events: vec![any_of_type("test.Started")],
                outputs: vec![reserve()],
            })
        })
}

/// The RecordTrigger a process manager's coordinator wraps `aggregate`'s
/// event in (decision 14.168).
fn pm_request(aggregate: &str) -> cpb::RecordRequest {
    wrapped_fact(crate::test_support::any_of(&cpb::RecordTrigger {
        trigger: trigger(aggregate).events,
    }))
}

/// The RecordRefusal a process manager's coordinator wraps a refusal in.
fn pm_refusal() -> cpb::RecordRequest {
    wrapped_fact(crate::test_support::any_of(&cpb::RecordRefusal::default()))
}

fn wrapped_fact(payload: Any) -> cpb::RecordRequest {
    cpb::RecordRequest {
        fact: Some(pb::ReferenceBook {
            page: Some(fact_page(payload)),
            ..Default::default()
        }),
        ..Default::default()
    }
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
        build_err(RouterBuilder::new()).code,
        AngzarrReason::NoHandlersRegistered.as_str_name(),
        "C-0060"
    );
}

/// A builder holding one component of `kind`, named `name`.
fn with_one(builder: RouterBuilder, kind: &str, name: &'static str) -> RouterBuilder {
    match kind {
        "aggregate" => builder.aggregate(aggregate(name, "order", &["test.Create"])),
        "policy" => builder.policy(PolicyDispatch::new(name, "inventory")),
        "process manager" => builder.process_manager(pm(name)),
        _ => builder.projector(ProjectorDispatch::new(name, || ())),
    }
}

const KINDS: [&str; 4] = ["aggregate", "policy", "process manager", "projector"];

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
            assert_eq!(err.code, "ANGZARR_REASON_DUPLICATE_COMPONENT");
            assert_eq!(err.grpc, crate::error::GrpcCode::Internal);
            let extra = |key: &str| err.extras.get(key).map(String::as_str);
            assert_eq!(
                extra(angzarr_proto::v1::reason_args::REGISTERED),
                Some("first")
            );
            assert_eq!(
                extra(angzarr_proto::v1::reason_args::REFUSED),
                Some("second")
            );
            assert_eq!(err.extras.len(), 2, "{:?}", err.extras);
        }
    }
}

#[test]
fn a_router_dispatches_commands_and_facts_to_its_aggregate() {
    let router = RouterBuilder::new()
        .aggregate(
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
    assert_eq!(err.code, "ANGZARR_REASON_UNKNOWN_COMMAND_TYPE");
    crate::test_support::assert_bug(&err);
    let err = now(router.dispatch_record(&fact("order", "test.Unrecorded"))).unwrap_err();
    assert_eq!(err.code, AngzarrReason::NoFactHandler.as_str_name());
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
            PolicyDispatch::new("s", "inventory")
                .on_event("order", "test.Created", |_, _| Ok(vec![reserve()])),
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

// A process manager's business process serves CommandHandlerService on
// Record only (decision 14.168): the router hands it the trigger its
// coordinator wrapped and answers accepted, its events, its outputs and its
// rules version; a wrapped refusal reaches its one callback.
#[test]
fn a_router_runs_its_process_manager() {
    let router = RouterBuilder::new()
        .process_manager(pm("pm").on_refused(|_, _, _, _| Ok(Reaction::default())))
        .build()
        .expect("build");
    let resp = now(router.dispatch_record(&pm_request("order"))).expect("pm");
    let accepted = resp.accepted.unwrap_or_default();
    assert_eq!(label_of(&accepted.events), "test.Started");
    assert_eq!(resp.rules_version, "9");
    assert_eq!(
        accepted.outputs,
        policy::caused_by(vec![reserve()], pb::Sequence::at(0))
    );
    let resp = now(router.dispatch_record(&pm_refusal())).expect("translated");
    let accepted = resp.accepted.unwrap_or_default();
    assert!(accepted.events.is_empty() && accepted.outputs.is_empty());
}

fn run(aggregate: &str) -> cpb::ProjectRequest {
    cpb::ProjectRequest {
        events: trigger(aggregate).events,
        resequenced: false,
    }
}

#[test]
fn a_router_answers_its_projectors_projection() {
    let router = RouterBuilder::new()
        .projector(
            ProjectorDispatch::new("p1", || ()).finish(|_, _| Ok(any_of_type("test.Projected"))),
        )
        .build()
        .expect("build");
    let projection = now(router.dispatch_project(&run("order"))).expect("projection");
    assert_eq!(projection.projection, Some(any_of_type("test.Projected")));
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
        // Record is an aggregate's verb and a process manager's (decision
        // 14.168).
        let answers: [(&[&str], _); 6] = [
            (
                &["aggregate"],
                now(router.dispatch_handle(&command("order", "test.Create"))).err(),
            ),
            (
                &["aggregate", "process manager"],
                now(router.dispatch_record(&fact("order", "test.Paid"))).err(),
            ),
            (
                &["policy"],
                now(router.dispatch_react(&trigger("order"))).err(),
            ),
            (
                &["policy"],
                now(router.dispatch_react_to_refusal(&crate::pb::RefusedCommand::default())).err(),
            ),
            (
                &["aggregate", "process manager"],
                now(router.dispatch_record(&pm_request("order"))).err(),
            ),
            (
                &["projector"],
                now(router.dispatch_project(&run("order"))).err(),
            ),
        ];
        for (verb_kinds, err) in answers {
            if verb_kinds.contains(&kind) {
                continue;
            }
            let verb_kind = verb_kinds.join(" or ");
            let err = err.unwrap_or_else(|| panic!("a {kind} router answered a {verb_kind} verb"));
            assert_eq!(err.code, no_kind, "{kind} router, {verb_kind} verb");
            assert_eq!(err.grpc, crate::error::GrpcCode::Unimplemented);
        }
    }
}

// --- boxed and hand-written components ---------------------------------------

#[test]
fn boxed_components_build_routers() {
    let boxed: Box<dyn DynCommandHandler> = Box::new(aggregate("boxed", "order", &["test.Create"]));
    assert_eq!(
        CommandHandler::command_types(&boxed),
        vec!["test.Create".to_string()]
    );
    let router = RouterBuilder::new()
        .aggregate(boxed)
        .build()
        .expect("build");
    let resp = now(router.dispatch_handle(&command("order", "test.Create"))).expect("dispatch");
    assert_eq!(emitted_label(&resp), "boxed");

    let projector: Box<dyn DynProjectorHandler> =
        Box::new(ProjectorDispatch::new("p", || ()).finish(|_, _| Ok(any_of_type("boxed"))));
    let router = RouterBuilder::new()
        .projector(projector)
        .build()
        .expect("build");
    let projection =
        now(router.dispatch_project(&cpb::ProjectRequest::default())).expect("dispatch");
    assert_eq!(projection.projection, Some(any_of_type("boxed")));
}

/// A hand-written aggregate.
struct Plain;

impl CommandHandler for Plain {
    fn name(&self) -> &str {
        "plain"
    }
    fn command_types(&self) -> Vec<String> {
        vec!["test.Plain".to_string()]
    }
    async fn handle(&self, _: &cpb::HandleRequest) -> Result<cpb::HandleResponse, CodedError> {
        Ok(cpb::HandleResponse::default())
    }
    async fn record(&self, _: &cpb::RecordRequest) -> Result<cpb::RecordResponse, CodedError> {
        Ok(cpb::RecordResponse {
            rules_version: "plain".to_string(),
            ..Default::default()
        })
    }
}

#[test]
fn a_hand_written_aggregate_builds_a_router() {
    let router = RouterBuilder::new()
        .aggregate(Plain)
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
        .aggregate(Plain)
        .build()
        .expect("build");
    let err = router.refuse_another_component("payment");
    assert_eq!(err.code, AngzarrReason::DuplicateComponent.as_str_name());
    assert_eq!(
        err.extras,
        [
            ("refused".to_string(), "payment".to_string()),
            ("registered".to_string(), "plain".to_string()),
        ]
        .into()
    );
}

// The object-safe twins (owner ruling 2026-10-30): every component is one,
// and a `dyn` twin is the component again, answering what it answers.
#[test]
fn a_dyn_twin_is_its_component_again() {
    let agg: Box<dyn DynCommandHandler> = Box::new(
        AggregateDispatch::new("agg", "agg", Rebuilder::<LedgerState>::of_message())
            .with_rules_version("3")
            .on_command("test.Start", |_, _, _| Ok(Emit::none()))
            .on_fact("test.Seen", |_, _, _| Ok(FactEmit::none())),
    );
    let held: &dyn DynCommandHandler = &*agg;
    assert_eq!(CommandHandler::name(held), "agg");
    assert_eq!(CommandHandler::command_types(held), ["test.Start"]);
    assert_eq!(
        now(CommandHandler::handle(held, &command("agg", "test.Start")))
            .expect("handled")
            .rules_version,
        "3"
    );
    assert_eq!(
        now(CommandHandler::record(held, &fact("agg", "test.Seen")))
            .expect("recorded")
            .rules_version,
        "3"
    );
    assert_eq!(CommandHandler::name(&agg), "agg");
    assert_eq!(CommandHandler::command_types(&agg), ["test.Start"]);
    assert_eq!(
        now(CommandHandler::record(&agg, &fact("agg", "test.Seen")))
            .expect("recorded")
            .rules_version,
        "3"
    );

    let boxed_pm: Box<dyn DynProcessManagerHandler> =
        Box::new(pm("pm").on_refused(|_, _, _, _| Ok(Reaction::default())));
    let held: &dyn DynProcessManagerHandler = &*boxed_pm;
    assert_eq!(ProcessManagerHandler::name(held), "pm");
    assert_eq!(ProcessManagerHandler::name(&boxed_pm), "pm");
    assert_eq!(
        now(ProcessManagerHandler::record(held, &pm_request("order")))
            .expect("recorded")
            .rules_version,
        "9"
    );
    assert_eq!(
        now(ProcessManagerHandler::record(&boxed_pm, &pm_refusal()))
            .expect("translated")
            .rules_version,
        "9"
    );

    let projector: Box<dyn DynProjectorHandler> =
        Box::new(ProjectorDispatch::new("p", || ()).finish(|_, _| Ok(any_of_type("p"))));
    let held: &dyn DynProjectorHandler = &*projector;
    assert_eq!(ProjectorHandler::name(held), "p");
    assert_eq!(ProjectorHandler::name(&projector), "p");
    assert_eq!(
        now(ProjectorHandler::dispatch(held, &run("order")))
            .expect("dispatch")
            .projection,
        Some(any_of_type("p"))
    );
}

// --- a projector keeping its own position (decision 14.172) -----------------

/// A keeper answering one fixed position for every stream asked.
struct Kept {
    at: u64,
}

impl crate::router::PositionKeeper for Kept {
    fn positions<'a>(
        &'a self,
        req: &'a cpb::PositionsRequest,
    ) -> crate::send::BoxFuture<'a, Result<cpb::PositionsResponse, CodedError>> {
        let positions = (req.streams.iter())
            .map(|stream| cpb::StreamPosition {
                stream: Some(stream.clone()),
                sequence: Some(pb::Sequence::at(self.at)),
            })
            .collect();
        Box::pin(std::future::ready(Ok(cpb::PositionsResponse { positions })))
    }
    fn list_positions<'a>(
        &'a self,
        _req: &'a cpb::ListPositionsRequest,
    ) -> crate::send::BoxFuture<'a, Result<cpb::ListPositionsResponse, CodedError>> {
        Box::pin(std::future::ready(
            Ok(cpb::ListPositionsResponse::default()),
        ))
    }
    fn clear<'a>(
        &'a self,
        _req: &'a cpb::ClearRequest,
    ) -> crate::send::BoxFuture<'a, Result<cpb::ClearResponse, CodedError>> {
        Box::pin(std::future::ready(Ok(cpb::ClearResponse {})))
    }
    fn advance<'a>(
        &'a self,
        _req: &'a cpb::AdvanceRequest,
    ) -> crate::send::BoxFuture<'a, Result<cpb::AdvanceResponse, CodedError>> {
        Box::pin(std::future::ready(Ok(cpb::AdvanceResponse {})))
    }
}

/// A projector answering `keeper` as its own position.
struct SelfPositioned {
    keeper: Kept,
}

impl ProjectorHandler for SelfPositioned {
    fn name(&self) -> &str {
        "kept"
    }
    async fn dispatch(
        &self,
        _req: &cpb::ProjectRequest,
    ) -> Result<cpb::ProjectResponse, CodedError> {
        Ok(cpb::ProjectResponse::default())
    }
    fn keeper(&self) -> Option<&dyn crate::router::PositionKeeper> {
        Some(&self.keeper)
    }
}

// Decision 14.172: the opt-in is the projector's. One that says nothing
// keeps no position of its own, so the runtime tracks it as before; a
// default that answered a keeper would have the runtime ask a projector
// that stores nothing, and hand it every stream from 0.
#[test]
fn test_a_projector_keeps_no_position_of_its_own_unless_it_answers_a_keeper() {
    let plain: Box<dyn DynProjectorHandler> =
        Box::new(ProjectorDispatch::new("p", || ()).finish(|_, _| Ok(any_of_type("p"))));
    assert!(ProjectorHandler::keeper(&plain).is_none());
    assert!(DynProjectorHandler::keeper(&*plain).is_none());
}

// Decision 14.172: a runtime holds every projector boxed, so the keeper must
// come through the box and the object-safe twin, or a self-positioned
// projector would be tracked by the runtime after all.
#[test]
fn test_a_boxed_projector_answers_its_own_keeper() {
    let kept: Box<dyn DynProjectorHandler> = Box::new(SelfPositioned {
        keeper: Kept { at: 7 },
    });
    let keeper = ProjectorHandler::keeper(&kept).expect("its keeper");
    let asked = cpb::PositionsRequest {
        streams: vec![pb::Cover {
            aggregate: "order".into(),
            ..Default::default()
        }],
        ..Default::default()
    };
    let answered = now(keeper.positions(&asked)).expect("answered");
    assert_eq!(answered.positions.len(), 1);
    assert_eq!(
        answered.positions[0].sequence.as_ref().map(|s| s.sequence),
        Some(7)
    );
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
                output_aggregate: "inventory".to_string(),
                ..Default::default()
            },
        )),
    };
    let router = RouterBuilder::new()
        .aggregate(ledger(""))
        .descriptor(given.clone())
        .build()
        .expect("build");
    assert_eq!(router.component_descriptor(), Some(&given));
    let undescribed = RouterBuilder::new()
        .aggregate(ledger("1"))
        .build()
        .expect("build");
    assert_eq!(undescribed.component_descriptor(), None);
}

/// A hand-written policy (a policy in another process, say): from `order`,
/// answering one output per trigger and translating every refusal into a
/// fact named for the refused command's type.
struct Relay;

impl PolicyComponent for Relay {
    fn name(&self) -> &str {
        "relay"
    }
    fn input_aggregates(&self) -> &[String] {
        static SOURCES: std::sync::LazyLock<Vec<String>> =
            std::sync::LazyLock::new(|| vec!["order".to_string()]);
        &SOURCES
    }
    fn sends(&self) -> &[String] {
        static SENDS: std::sync::LazyLock<Vec<String>> =
            std::sync::LazyLock::new(|| vec!["test.Reserve".to_string()]);
        &SENDS
    }
    async fn react(&self, _: &cpb::ReactRequest) -> Result<cpb::ReactResponse, CodedError> {
        Ok(cpb::ReactResponse {
            outputs: vec![reserve()],
        })
    }
    async fn react_to_refusal(
        &self,
        req: &crate::pb::RefusedCommand,
    ) -> Result<cpb::ReactResponse, CodedError> {
        let refused = req
            .command
            .as_ref()
            .and_then(|book| book.page.as_ref())
            .and_then(|page| page.payload.as_ref())
            .map(|payload| payload.type_url.clone())
            .unwrap_or_default();
        Ok(cpb::ReactResponse {
            outputs: vec![policy::fact(
                None,
                any_of_type(&format!("relayed{refused}")),
            )],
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
        refusal: Some(any_of_type("test.Short")),
        instance: None,
    }
}

// A policy as a runtime holds it, whatever it is (decision 14.41): a
// hand-written one, boxed, answers through the trait.
#[test]
fn a_hand_written_policy_answers_through_policy_component() {
    let boxed: Box<dyn DynPolicyComponent> = Box::new(Relay);
    assert_eq!(PolicyComponent::name(&boxed), "relay");
    assert_eq!(PolicyComponent::input_aggregates(&boxed), ["order"]);
    assert_eq!(PolicyComponent::sends(&boxed), ["test.Reserve"]);
    assert_eq!(
        now(PolicyComponent::react(&boxed, &trigger("order")))
            .expect("policy")
            .outputs,
        [reserve()]
    );
    assert_eq!(
        facts_of(
            now(PolicyComponent::react_to_refusal(
                &boxed,
                &reserve_refused()
            ))
            .expect("answered")
        ),
        [any_of_type("relayed/test.Reserve")]
    );
}

// A PolicyDispatch through the trait: its outputs, and its one refusal
// callback's payload.
#[test]
fn a_policy_dispatch_answers_through_policy_component() {
    let dispatch = PolicyDispatch::new("s", "inventory")
        .sending(["test.Reserve"])
        .on_event("order", "test.Created", |_, _| Ok(vec![reserve()]))
        .on_refused(|_, _, _| {
            Ok(vec![crate::policy::fact(
                None,
                any_of_type("test.ReserveFailed"),
            )])
        });
    let policy: &dyn DynPolicyComponent = &dispatch;
    assert_eq!(PolicyComponent::name(policy), "s");
    assert_eq!(PolicyComponent::input_aggregates(policy), ["order"]);
    assert_eq!(PolicyComponent::sends(policy), ["test.Reserve"]);
    assert_eq!(PolicyComponent::name(&dispatch), "s");
    assert_eq!(PolicyComponent::input_aggregates(&dispatch), ["order"]);
    assert_eq!(
        now(PolicyComponent::react(policy, &trigger("order")))
            .expect("policy")
            .outputs,
        policy::caused_by(vec![reserve()], pb::Sequence::at(0))
    );
    assert_eq!(
        facts_of(
            now(PolicyComponent::react_to_refusal(
                policy,
                &reserve_refused()
            ))
            .expect("translated")
        ),
        [any_of_type("test.ReserveFailed")]
    );
    let boxed: Box<dyn DynPolicyComponent> = Box::new(dispatch);
    assert_eq!(
        facts_of(
            now(PolicyComponent::react_to_refusal(
                &boxed,
                &reserve_refused()
            ))
            .expect("translated")
        ),
        [any_of_type("test.ReserveFailed")]
    );
}

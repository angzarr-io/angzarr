//! An upcaster's description (decision 14.155): the checks it is held to,
//! the readiness of a sidecar described or not, and the routing it gives:
//! only payloads a rule takes go to the upcaster, and each answer is held
//! to the type the rules produce.

use std::collections::BTreeSet;
use std::sync::{Arc, Mutex};

use angzarr_router::cpb::CommandHandlerService;
use angzarr_router::cpb::{self, upcast_request, upcast_response, UpcastCall, UpcastResponse};
use angzarr_router::send::BoxFuture;
use angzarr_router::Deadline;
use coded_diagnostic::Diagnostic as _;

use super::{checked, Checked as _, Component, Routes};
use crate::toys::ready;
use crate::v1::{
    component_descriptor::Kind, AggregateDescriptor, ComponentDescriptor, EventDescriptor,
    EventPage, StateDescriptor, UpcastRule, UpcasterDescriptor,
};
use crate::{Misconfigured, Registry, UpcastError, UpcasterReadiness};

/// A rule from `from` to `to`.
fn rule(from: &str, to: &str) -> UpcastRule {
    UpcastRule {
        from_type: from.to_string(),
        to_type: to.to_string(),
    }
}

/// The order's current types: two events.
fn current() -> BTreeSet<String> {
    ["orders.v1.OrderPlaced", "orders.v1.OrderNoted"]
        .map(String::from)
        .into()
}

/// The order's sidecar's description, with `rules`.
fn described(rules: Vec<UpcastRule>) -> ComponentDescriptor {
    ComponentDescriptor {
        name: "order".to_string(),
        program_version: "s1".to_string(),
        kind: Some(Kind::Upcaster(UpcasterDescriptor {
            component: "order".to_string(),
            rules,
        })),
    }
}

/// The routes the kernel holds for the order's rules: V1 to current, and
/// a V0 to a V1.
fn routes() -> Routes {
    Routes::of(vec![
        rule("orders.v0.OrderPlaced", "orders.v1.OrderPlacedV1"),
        rule("orders.v1.OrderPlacedV1", "orders.v1.OrderPlaced"),
    ])
}

/// C-1114: each fault a sidecar's description may have is refused under
/// its spec key, as a readiness refusal; a sound one passes.
#[test]
fn a_sidecar_description_is_refused_for_each_fault_under_its_key() {
    let current = current();
    let component = Component {
        name: "order",
        current: Some(&current),
    };
    let check = |descriptor: ComponentDescriptor| {
        checked(&descriptor, &component).map_err(|refusal| refusal.code().to_string())
    };
    let sound = described(vec![rule(
        "orders.v1.OrderPlacedV1",
        "orders.v1.OrderPlaced",
    )]);
    assert!(check(sound.clone()).is_ok());
    let unversioned = ComponentDescriptor {
        program_version: String::new(),
        ..sound.clone()
    };
    let aggregate_kind = ComponentDescriptor {
        kind: Some(Kind::Aggregate(AggregateDescriptor::default())),
        ..sound.clone()
    };
    let no_kind = ComponentDescriptor {
        kind: None,
        ..sound.clone()
    };
    let no_component = ComponentDescriptor {
        kind: Some(Kind::Upcaster(UpcasterDescriptor::default())),
        ..sound.clone()
    };
    let other_component = ComponentDescriptor {
        name: "invoice".to_string(),
        ..sound.clone()
    };
    let other_part = ComponentDescriptor {
        kind: Some(Kind::Upcaster(UpcasterDescriptor {
            component: "invoice".to_string(),
            rules: Vec::new(),
        })),
        ..sound
    };
    let rows = [
        (unversioned, "ANGZARR_REASON_MISSING_PROGRAM_VERSION"),
        (aggregate_kind, "ANGZARR_REASON_DESCRIPTOR_NO_KIND"),
        (no_kind, "ANGZARR_REASON_DESCRIPTOR_NO_KIND"),
        (no_component, "ANGZARR_REASON_UPCASTER_NOT_ITS_COMPONENT"),
        (other_component, "ANGZARR_REASON_UPCASTER_NOT_ITS_COMPONENT"),
        (other_part, "ANGZARR_REASON_UPCASTER_NOT_ITS_COMPONENT"),
        (
            described(vec![rule("orders.v1.OrderPlaced", "orders.v1.OrderNoted")]),
            "ANGZARR_REASON_UPCAST_FROM_CURRENT_TYPE",
        ),
        (
            described(vec![
                rule("orders.v0.OrderPlaced", "orders.v1.OrderPlaced"),
                rule("orders.v0.OrderPlaced", "orders.v1.OrderNoted"),
            ]),
            "ANGZARR_REASON_UPCAST_RULE_DUPLICATE",
        ),
        (
            described(vec![rule("orders.v0.OrderPlaced", "")]),
            "ANGZARR_REASON_UPCAST_CHAIN_NOT_CURRENT",
        ),
        (
            described(vec![rule("orders.v0.OrderPlaced", "orders.v9.Unknown")]),
            "ANGZARR_REASON_UPCAST_CHAIN_NOT_CURRENT",
        ),
        (
            described(vec![
                rule("orders.v0.OrderPlaced", "orders.v0.OrderPlacedV1"),
                rule("orders.v0.OrderPlacedV1", "orders.v0.OrderPlaced"),
            ]),
            "ANGZARR_REASON_UPCAST_CHAIN_NOT_CURRENT",
        ),
    ];
    for (descriptor, key) in rows {
        assert_eq!(
            check(descriptor.clone()),
            Err(key.to_string()),
            "{descriptor:?}"
        );
    }
}

/// A chain's fault names where it goes wrong: the empty type for a rule
/// producing nothing, the produced type no rule takes, the type a cycle
/// comes back to.
#[test]
fn a_chain_not_ending_in_current_types_names_where_it_goes_wrong() {
    let current = current();
    let problem = |rules: Vec<UpcastRule>| Routes::of(rules).problems("order", Some(&current));
    let not_current = |from: &str, to: &str| Misconfigured::UpcastChainNotCurrent {
        component: "order".to_string(),
        from_type: from.to_string(),
        to_type: to.to_string(),
    };
    assert_eq!(
        problem(vec![rule("orders.v0.A", "")]),
        [not_current("orders.v0.A", "")]
    );
    assert_eq!(
        problem(vec![rule("orders.v0.A", "orders.v9.B")]),
        [not_current("orders.v0.A", "orders.v9.B")],
        "a produced type that ends nowhere"
    );
    assert_eq!(
        problem(vec![
            rule("orders.v0.A", "orders.v0.B"),
            rule("orders.v0.B", "orders.v0.A"),
        ]),
        [
            not_current("orders.v0.A", "orders.v0.A"),
            not_current("orders.v0.B", "orders.v0.B")
        ]
    );
    assert_eq!(
        problem(vec![
            rule("orders.v0.A", "orders.v0.B"),
            rule("orders.v0.B", "orders.v1.OrderPlaced"),
        ]),
        [],
        "v0 to v0.B to current finishes"
    );
    assert_eq!(
        problem(vec![
            rule("orders.v0.A", "orders.v1.OrderPlaced"),
            rule("orders.v1.OrderPlaced", "orders.v1.OrderPlaced"),
        ]),
        [Misconfigured::UpcastFromCurrentType {
            component: "order".to_string(),
            from_type: "orders.v1.OrderPlaced".to_string(),
        }],
        "a current type ends a chain: the rule taking it is the one fault"
    );
}

/// Every problem is named once, under its own key, in rule order: two
/// rules taking one type to a dead end are one dead end and one duplicate,
/// and the refusal is the first of them.
#[test]
fn each_problem_is_named_once_and_the_first_refuses() {
    let current = current();
    let twice = Routes::of(vec![
        rule("orders.v0.A", "orders.v9.B"),
        rule("orders.v0.A", "orders.v9.B"),
    ]);
    let dead_end = Misconfigured::UpcastChainNotCurrent {
        component: "order".to_string(),
        from_type: "orders.v0.A".to_string(),
        to_type: "orders.v9.B".to_string(),
    };
    assert_eq!(
        twice.problems("order", Some(&current)),
        [
            dead_end.clone(),
            Misconfigured::UpcastRuleDuplicate {
                component: "order".to_string(),
                from_type: "orders.v0.A".to_string(),
            },
        ]
    );
    let order = Component {
        name: "order",
        current: Some(&current),
    };
    assert_eq!(twice.refusal(&order), Some(dead_end));
    assert_eq!(routes().refusal(&order), None);
}

/// The order aggregate, handled elsewhere in this process, whose events
/// are `events` (full names).
fn order(events: &[&str]) -> ComponentDescriptor {
    ComponentDescriptor {
        name: "order".to_string(),
        program_version: "b1".to_string(),
        kind: Some(Kind::Aggregate(AggregateDescriptor {
            aggregate: "order".to_string(),
            state: Some(StateDescriptor {
                type_name: "orders.v1.OrderState".to_string(),
            }),
            events: (events.iter())
                .map(|event| EventDescriptor {
                    type_name: event.to_string(),
                    commutes_with: Vec::new(),
                })
                .collect(),
            ..Default::default()
        })),
    }
}

/// The order's business process: it handles nothing; its descriptor is
/// what these tests read.
struct Business;

impl CommandHandlerService for Business {
    fn handle<'a>(
        &'a self,
        _: &'a cpb::HandleCall,
        _deadline: Deadline,
    ) -> BoxFuture<'a, Result<cpb::HandleResponse, angzarr_router::error::CodedError>> {
        Box::pin(async move { Ok(Default::default()) })
    }

    fn record<'a>(
        &'a self,
        _: &'a cpb::RecordCall,
        _deadline: Deadline,
    ) -> BoxFuture<'a, Result<cpb::RecordResponse, angzarr_router::error::CodedError>> {
        Box::pin(async move { Ok(Default::default()) })
    }
}

/// A sidecar answering each page with `answer`'s type for it (by the type
/// sent), recording every request.
#[derive(Clone, Default)]
struct Recording {
    requests: Arc<Mutex<Vec<UpcastCall>>>,
    answers: Arc<Mutex<Vec<(String, String)>>>,
}

impl Recording {
    fn answering(self, from: &str, to: &str) -> Self {
        self.answers
            .lock()
            .unwrap()
            .push((from.to_string(), to.to_string()));
        self
    }

    fn requests(&self) -> Vec<UpcastCall> {
        self.requests.lock().unwrap().clone()
    }

    fn answer(&self, any: &crate::Any) -> crate::Any {
        let name = crate::type_name(&any.type_url).to_string();
        let answers = self.answers.lock().unwrap();
        let to = (answers.iter())
            .find(|(from, _)| *from == name)
            .map_or(name.clone(), |(_, to)| to.clone());
        crate::Any {
            type_url: format!("/{to}"),
            value: any.value.clone(),
        }
    }
}

impl crate::angzarr_router::cpb::UpcasterService for Recording {
    fn upcast<'a>(
        &'a self,
        call: &'a UpcastCall,
        _deadline: crate::angzarr_router::Deadline,
    ) -> angzarr_router::send::BoxFuture<
        'a,
        Result<Vec<UpcastResponse>, crate::angzarr_router::error::CodedError>,
    > {
        self.requests.lock().unwrap().push(call.clone());
        let answers = call.payloads.iter().filter_map(|sent| {
            let (key, payload) = match sent.input.as_ref()? {
                upcast_request::Input::LonePayload(payload) => {
                    let key = upcast_response::Key::NoSequence(cpb::NoSequence {});
                    (key, payload)
                }
                upcast_request::Input::Event(page) => {
                    let key = upcast_response::Key::Sequence(page.sequence.unwrap_or_default());
                    (key, angzarr_router::page_event(page)?)
                }
            };
            Some(UpcastResponse {
                key: Some(key),
                payload: Some(self.answer(payload)),
                serialization: None,
            })
        });
        Box::pin(std::future::ready(Ok(answers.collect())))
    }
}

/// An order page at `sequence` holding an event of type `name`.
fn page(sequence: u64, name: &str) -> EventPage {
    EventPage {
        sequence: Some(crate::v1::Sequence::at(sequence)),
        body: Some(crate::v1::event_page::Body::Event(crate::Any {
            type_url: format!("/{name}"),
            value: vec![7].into(),
        })),
        meta: None,
        serialization: None,
    }
}

/// The order registered with `sidecar` as its upcaster sidecar.
fn registered(sidecar: Recording) -> (Registry, crate::Description, crate::UpcasterDescription) {
    let mut registry = Registry::new();
    let business = (registry.described_handler(
        "order",
        Business,
        order(&["orders.v1.OrderPlaced", "orders.v1.OrderNoted"]),
    ))
    .unwrap();
    let upcaster = registry
        .upcast_sidecar("order", "order-upcaster", sidecar)
        .unwrap();
    (registry, business, upcaster)
}

/// The type of each page of `pages`, by name.
fn types(pages: &[EventPage]) -> Vec<String> {
    (pages.iter())
        .filter_map(angzarr_router::page_event)
        .map(|event| crate::type_name(&event.type_url).to_string())
        .collect()
}

/// C-1112 and C-1113: a sidecar counts as unreachable until it is
/// described, is ready once its description passes, and is described again
/// before it is asked anything once its connection came back up.
#[test]
fn a_sidecar_is_unreachable_until_described_and_again_once_withdrawn() {
    let sidecar = Recording::default()
        .answering("orders.v0.OrderPlaced", "orders.v1.OrderPlaced")
        .answering("orders.v0.OrderNoted", "orders.v1.OrderNoted");
    let (registry, _, upcaster) = registered(sidecar.clone());
    let catalog = registry.catalog();
    let stored = vec![page(0, "orders.v0.OrderPlaced")];
    assert_eq!(upcaster.readiness(), UpcasterReadiness::Undescribed);
    assert!(matches!(
        ready(catalog.upcast_pages("order", stored.clone())),
        Err(UpcastError::Unavailable { .. })
    ));
    assert!(sidecar.requests().is_empty(), "asked nothing undescribed");

    let rules = vec![rule("orders.v0.OrderPlaced", "orders.v1.OrderPlaced")];
    upcaster.replace(described(rules.clone())).unwrap();
    assert_eq!(
        catalog.upcaster_readiness("order"),
        Some(UpcasterReadiness::Ready)
    );
    let upcast = ready(catalog.upcast_pages("order", stored.clone())).unwrap();
    assert_eq!(types(&upcast), ["orders.v1.OrderPlaced"]);

    upcaster.withdraw();
    assert_eq!(upcaster.readiness(), UpcasterReadiness::Undescribed);
    let asked = sidecar.requests().len();
    assert!(ready(catalog.upcast_pages("order", stored.clone())).is_err());
    assert_eq!(
        sidecar.requests().len(),
        asked,
        "asked nothing until described again"
    );
    let mut more = rules;
    more.push(rule("orders.v0.OrderNoted", "orders.v1.OrderNoted"));
    upcaster.replace(described(more)).unwrap();
    assert_eq!(upcaster.readiness(), UpcasterReadiness::Ready);
    let noted = ready(catalog.upcast_pages("order", vec![page(0, "orders.v0.OrderNoted")]));
    assert_eq!(
        types(&noted.unwrap()),
        ["orders.v1.OrderNoted"],
        "routed by the description given on reconnecting"
    );
}

/// Why (C-0681, C-2305): an upcaster's outage would else stop an aggregate that has
/// hardly an old event. What is of its current types goes on, and one old event keeps
/// back all that it is read with, so that nobody is given a stream with a gap.
#[test]
fn while_the_sidecar_is_away_only_what_is_old_waits() {
    let (registry, _, upcaster) = registered(Recording::default());
    let catalog = registry.catalog();
    let (old, new) = ("orders.v0.OrderPlaced", "orders.v1.OrderPlaced");
    let input = |name: &str| angzarr_coordinator_base::Written {
        payload: crate::Any {
            type_url: format!("/{name}"),
            value: vec![1].into(),
        },
        serialization: None,
    };
    let refused = || upcaster.replace(described(vec![rule(old, "orders.v9.Lost")]));
    let known = || upcaster.replace(described(vec![rule(old, new)]));
    let away: [(&str, &dyn Fn()); 3] = [
        ("never described", &|| {}),
        ("refused", &|| {
            refused().map_or_else(drop, |()| panic!("refused"))
        }),
        ("withdrawn", &|| {
            known().expect("sound");
            upcaster.withdraw();
        }),
    ];
    for (how, happens) in away {
        happens();
        let current = vec![page(0, new), page(1, "orders.v1.OrderNoted")];
        let read = ready(catalog.upcast_pages("order", current.clone()));
        assert_eq!(read, Ok(current), "{how}");
        let mixed = ready(catalog.upcast_pages("order", vec![page(0, new), page(1, old)]));
        assert!(
            matches!(mixed, Err(UpcastError::Unavailable { .. })),
            "{how}"
        );
        let sent = ready(catalog.upcast_input("order", input(new)));
        assert_eq!(sent, Ok(input(new)), "{how}");
        let sent = ready(catalog.upcast_input("order", input(old)));
        assert!(
            matches!(sent, Err(UpcastError::Unavailable { .. })),
            "{how}"
        );
    }
}

/// Why (C-1198): an operator reads there that an upcaster is away, and which one's
/// trouble it is; a runtime taken out of service for it would answer nobody, though it
/// can answer most.
#[test]
fn an_upcaster_that_is_away_is_reported_and_makes_nothing_unready() {
    use crate::v1::RuntimeCondition::UpcasterUnavailable;
    let (registry, business, upcaster) = registered(Recording::default());
    let conditions = angzarr_ports::runtime_readiness::RuntimeConditions::new();
    registry.catalog().report_upcasters(&conditions);
    let why = || {
        let readiness = conditions.readiness();
        assert!(conditions.statuses().overall, "it stays in service");
        (readiness.failures.first()).map(|one| one.cause.clone().expect("why").code)
    };
    assert_eq!(
        why().as_deref(),
        Some("angzarr-embedded-upcaster-undescribed")
    );
    let sound = || described(vec![rule("orders.v0.OrderPlaced", "orders.v1.OrderPlaced")]);
    upcaster.replace(sound()).expect("sound");
    assert!(!conditions.holds(UpcasterUnavailable));
    let chain = "ANGZARR_REASON_UPCAST_CHAIN_NOT_CURRENT";
    business.replace(order(&["orders.v1.OrderNoted"])).unwrap();
    assert_eq!(why().as_deref(), Some(chain));
    business.replace(order(&["orders.v1.OrderPlaced"])).unwrap();
    assert!(!conditions.holds(UpcasterUnavailable));
    upcaster.withdraw();
    assert!(conditions.holds(UpcasterUnavailable));
}

/// Why: each upcaster of an application has troubles of its own. The first to be back
/// would else hide that another is still away.
#[test]
fn an_upcaster_that_is_back_hides_no_other_that_is_away() {
    use crate::v1::RuntimeCondition::UpcasterUnavailable;
    let (mut registry, _, order_upcaster) = registered(Recording::default());
    let mut invoice = order(&["orders.v1.OrderPlaced"]);
    invoice.name = "invoice".to_string();
    if let Some(crate::v1::component_descriptor::Kind::Aggregate(aggregate)) = invoice.kind.as_mut()
    {
        aggregate.aggregate = "invoice".to_string();
    }
    registry
        .described_handler("invoice", Business, invoice)
        .unwrap();
    let invoice = registry
        .upcast_sidecar("invoice", "i", Recording::default())
        .unwrap();
    let conditions = angzarr_ports::runtime_readiness::RuntimeConditions::new();
    registry.catalog().report_upcasters(&conditions);
    order_upcaster.replace(described(vec![])).expect("sound");
    assert!(conditions.holds(UpcasterUnavailable));
    let mut its = described(vec![]);
    its.name = "invoice".to_string();
    if let Some(crate::v1::component_descriptor::Kind::Upcaster(upcaster)) = its.kind.as_mut() {
        upcaster.component = "invoice".to_string();
    }
    invoice.replace(its).expect("sound");
    assert!(!conditions.holds(UpcasterUnavailable));
}

/// Why: an operator is woken once for one outage. A second alert for the same one
/// teaches him to pass over them, and none for the next one leaves him asleep.
#[test]
fn an_outage_is_alerted_once_and_the_next_one_again() {
    let (_registry, _, upcaster) = registered(Recording::default());
    let logged = crate::testing::Logged::new();
    let _here = tracing::dispatcher::set_default(&logged.dispatch());
    let why = upcaster.undescribed();
    let alerts = || logged.of(crate::log::UPCASTER).len();
    upcaster.stays_away(&why);
    upcaster.stays_away(&why);
    assert_eq!(alerts(), 1);
    upcaster.replace(described(vec![])).expect("sound");
    upcaster.stays_away(&why);
    assert_eq!(alerts(), 1, "it is there");
    upcaster.withdraw();
    assert_eq!(alerts(), 1, "it may be back at once");
    upcaster.stays_away(&why);
    assert_eq!(alerts(), 2);
    upcaster.replace(described(vec![])).expect("sound");
    let faulty = vec![rule("orders.v0.OrderPlaced", "orders.v9.Lost")];
    upcaster.replace(described(faulty)).expect_err("refused");
    assert_eq!(alerts(), 3, "a refusal is told as it is met");
    upcaster.withdraw();
    upcaster.stays_away(&why);
    assert_eq!(alerts(), 3);
}

/// C-1114: a refused description leaves the sidecar unreachable, its
/// readiness the refusal, and a later sound description makes it ready.
#[test]
fn a_refused_description_leaves_the_sidecar_unreachable() {
    let (registry, _, upcaster) = registered(Recording::default());
    let taking_current = described(vec![rule("orders.v1.OrderPlaced", "orders.v1.OrderNoted")]);
    let refused = upcaster.replace(taking_current).unwrap_err();
    assert_eq!(refused.code(), "ANGZARR_REASON_UPCAST_FROM_CURRENT_TYPE");
    assert_eq!(upcaster.readiness(), UpcasterReadiness::Refused(refused));
    assert!(matches!(
        ready(
            registry
                .catalog()
                .upcast_pages("order", vec![page(0, "orders.v0.OrderPlaced")])
        ),
        Err(UpcastError::Unavailable { .. })
    ));
    assert!(registry.check().is_err(), "the check names its refusal");
    let sound = described(vec![rule("orders.v0.OrderPlaced", "orders.v1.OrderPlaced")]);
    upcaster.replace(sound).unwrap();
    assert_eq!(upcaster.readiness(), UpcasterReadiness::Ready);
    assert_eq!(registry.check(), Ok(crate::UpcastersChecked::default()));
}

/// C-1118: the business process described again is checked against the
/// sidecar's rules: a build that no longer has the type the sidecar's chain
/// ends in leaves the sidecar refused, and one that has it again revives
/// it.
#[test]
fn the_component_described_again_checks_the_sidecars_rules_again() {
    let (registry, business, upcaster) = registered(Recording::default());
    upcaster
        .replace(described(vec![rule(
            "orders.v0.OrderPlaced",
            "orders.v1.OrderPlaced",
        )]))
        .unwrap();
    business.replace(order(&["orders.v1.OrderNoted"])).unwrap();
    let UpcasterReadiness::Refused(refused) = upcaster.readiness() else {
        panic!("refused: {:?}", upcaster.readiness());
    };
    assert_eq!(refused.code(), "ANGZARR_REASON_UPCAST_CHAIN_NOT_CURRENT");
    assert!(registry.catalog().upcaster_readiness("order") != Some(UpcasterReadiness::Ready));
    business
        .replace(order(&["orders.v1.OrderPlaced", "orders.v1.OrderNoted"]))
        .unwrap();
    assert_eq!(upcaster.readiness(), UpcasterReadiness::Ready);
}

/// C-1115 and C-1116: only a page or input of a type a rule takes is sent
/// to the sidecar; every other page passes as stored, in its place, and a
/// read or input none of whose types a rule takes calls nothing.
#[test]
fn only_what_a_rule_takes_is_sent_to_the_sidecar() {
    let sidecar = Recording::default().answering("orders.v0.OrderPlaced", "orders.v1.OrderPlaced");
    let (registry, _, upcaster) = registered(sidecar.clone());
    upcaster
        .replace(described(vec![rule(
            "orders.v0.OrderPlaced",
            "orders.v1.OrderPlaced",
        )]))
        .unwrap();
    let catalog = registry.catalog();
    let stored = vec![
        page(0, "orders.v0.OrderPlaced"),
        page(1, "orders.v1.OrderNoted"),
    ];
    let upcast = ready(catalog.upcast_pages("order", stored)).unwrap();
    assert_eq!(
        types(&upcast),
        ["orders.v1.OrderPlaced", "orders.v1.OrderNoted"]
    );
    let requests = sidecar.requests();
    let sequences: Vec<u64> = (requests[0].payloads.iter())
        .map(|sent| match &sent.input {
            Some(upcast_request::Input::Event(page)) => page.plain_sequence(),
            other => panic!("an event: {other:?}"),
        })
        .collect();
    assert_eq!(sequences, [0], "the page at sequence 0 only");

    let current = vec![
        page(0, "orders.v1.OrderPlaced"),
        page(1, "orders.v1.OrderNoted"),
    ];
    assert_eq!(
        ready(catalog.upcast_pages("order", current.clone())),
        Ok(current)
    );
    let input = angzarr_coordinator_base::Written {
        payload: crate::Any {
            type_url: "/orders.v1.AddItem".to_string(),
            value: vec![1].into(),
        },
        serialization: None,
    };
    assert_eq!(
        ready(catalog.upcast_input("order", input.clone())),
        Ok(input)
    );
    assert_eq!(sidecar.requests().len(), 1, "nothing more asked");
}

/// C-1117: an answer of a type the sent type's chain does not end in, the
/// type sent unchanged among them, is the upcaster's rule bug, as a
/// mis-keyed answer is: nothing of it is used.
#[test]
fn an_answer_of_a_type_its_rules_do_not_produce_is_the_rules_bug() {
    for answered in ["orders.v1.OrderNoted", "orders.v0.OrderPlaced"] {
        let sidecar = Recording::default().answering("orders.v0.OrderPlaced", answered);
        let (registry, _, upcaster) = registered(sidecar);
        upcaster
            .replace(described(vec![rule(
                "orders.v0.OrderPlaced",
                "orders.v1.OrderPlaced",
            )]))
            .unwrap();
        let catalog = registry.catalog();
        let bug = UpcastError::AnswerType {
            from_type: "orders.v0.OrderPlaced".to_string(),
            answered: answered.to_string(),
        };
        assert_eq!(
            ready(catalog.upcast_pages("order", vec![page(0, "orders.v0.OrderPlaced")])),
            Err(UpcastError::OfEvent {
                sequence: 0,
                error: Box::new(bug.clone()),
            })
        );
        let old = angzarr_coordinator_base::Written {
            payload: crate::Any {
                type_url: "/orders.v0.OrderPlaced".to_string(),
                value: vec![1].into(),
            },
            serialization: None,
        };
        assert_eq!(ready(catalog.upcast_input("order", old)), Err(bug));
    }
}

/// Decision 14.155: no rule may take a current type. An in-process
/// upcaster is checked when it is registered; the business process
/// described again after it ([`crate::Description::replace`]) is checked
/// against its rules too. A descriptor making a type a rule takes current
/// is refused under the key registering that upcaster against it would be,
/// and the descriptor it was registered by is kept: listed, every page of
/// that type would be sent to the upcaster and its answer refused
/// (`UpcastError::AnswerType`), failing each read long after start-up.
#[test]
fn the_component_described_again_is_refused_where_an_in_process_rule_takes_a_now_current_type() {
    let mut registry = Registry::new();
    let business =
        (registry.described_handler("order", Business, order(&["toy.account.v1.Deposited"])))
            .unwrap();
    let credited =
        crate::Upcaster::new("order-upcaster", "order")
            .rule::<crate::toys::account::v0::Credited, crate::toys::account::Deposited>(|c| {
                Ok(crate::toys::account::Deposited {
                    cents: c.euros * 100,
                })
            });
    registry.upcast_with("order", credited).unwrap();
    let refused = business.replace(order(&[
        "toy.account.v1.Deposited",
        "toy.account.v0.Credited",
    ]));
    assert_eq!(
        refused,
        Err(Misconfigured::UpcastFromCurrentType {
            component: "order".to_string(),
            from_type: "toy.account.v0.Credited".to_string(),
        })
    );
    assert_eq!(
        registry.check(),
        Ok(crate::UpcastersChecked::default()),
        "the descriptor it was registered by is kept, its rules passing"
    );
    business
        .replace(order(&["toy.account.v1.Deposited", "orders.v1.OrderNoted"]))
        .unwrap();
}

/// The projector "summary", following the order, with an upcaster of its own.
fn followed_by_a_projector() -> (Registry, crate::UpcasterDescription) {
    struct Summary;
    impl cpb::ProjectorService for Summary {
        fn project<'a>(
            &'a self,
            _: &'a cpb::EventCall,
            _: Deadline,
        ) -> BoxFuture<'a, Result<cpb::ProjectResponse, crate::angzarr_router::error::CodedError>>
        {
            unreachable!("it is given nothing")
        }
    }
    let mut registry = Registry::new();
    let described = crate::toys::projector_descriptor("summary", &["order"]);
    registry.described_projector(described, Summary).unwrap();
    let port = Recording::default();
    let upcaster = registry.upcast_sidecar("summary", "summary-upcaster", port);
    let upcaster = upcaster.expect("registered");
    (registry, upcaster)
}

/// The projector's sidecar's description, with `rules`.
fn described_for_a_projector(component: &str, rules: Vec<UpcastRule>) -> ComponentDescriptor {
    ComponentDescriptor {
        name: component.to_string(),
        program_version: "s1".to_string(),
        kind: Some(Kind::Upcaster(UpcasterDescriptor {
            component: component.to_string(),
            rules,
        })),
    }
}

/// C-2524. Why: a handler names no types, so nobody can say that a chain ends in the
/// wrong one; to refuse every chain for that would leave it with no upcaster. What can
/// be seen without its types is refused, or it would be found by the first old event.
// @spec C-2524
#[test]
fn a_handlers_upcaster_is_refused_for_doubles_and_circles_alone() {
    let (old, older, new) = ("orders.v1.Placed", "orders.v0.Placed", "orders.v2.Placed");
    let double = vec![rule(old, new), rule(old, "orders.v2.Noted")];
    let circle = vec![rule(older, old), rule(old, older)];
    let rows = [
        (
            "invoice",
            vec![],
            "ANGZARR_REASON_UPCASTER_NOT_ITS_COMPONENT",
        ),
        ("summary", double, "ANGZARR_REASON_UPCAST_RULE_DUPLICATE"),
        ("summary", circle, "ANGZARR_REASON_UPCAST_CHAIN_NOT_CURRENT"),
    ];
    let (registry, upcaster) = followed_by_a_projector();
    let unchecked = registry.check().expect("nothing is wrong yet").unchecked;
    assert_eq!(unchecked, ["summary"]);
    for (component, rules, reason) in rows {
        let refused = upcaster.replace(described_for_a_projector(component, rules));
        assert_eq!(refused.expect_err("refused").code(), reason);
        assert!(registry.check().is_err(), "the check names it too");
    }
    let sound = vec![rule(older, old), rule(old, "orders.v9.NobodyKnows")];
    let held = upcaster.replace(described_for_a_projector("summary", sound));
    held.expect("nothing says that it is wrong");
    let ready = registry.catalog().upcaster_readiness("summary");
    assert_eq!(ready, Some(UpcasterReadiness::Ready));
    assert_eq!(registry.check(), Ok(crate::UpcastersChecked::default()));
}

/// Why (C-1198): an operator is told of a handler's upcaster that is away as of an
/// aggregate's, and by the handler's name: what it holds up is that handler's work.
#[test]
fn a_handlers_upcaster_that_is_away_is_reported_by_the_handlers_name() {
    use crate::v1::RuntimeCondition::UpcasterUnavailable;
    let (registry, upcaster) = followed_by_a_projector();
    let conditions = angzarr_ports::runtime_readiness::RuntimeConditions::new();
    registry.catalog().report_upcasters(&conditions);
    assert!(conditions.holds(UpcasterUnavailable) && conditions.statuses().overall);
    let failures = conditions.readiness().failures;
    let cause = failures[0].cause.clone().expect("why");
    assert!(format!("{cause:?}").contains("summary"), "{cause:?}");
    let undescribed = crate::UpcasterUndescribed {
        name: "summary".to_string(),
    };
    let undescribed = angzarr_coordinator_base::DiagnosticToWire::to_wire(&undescribed);
    assert_eq!(cause, undescribed);
    let known = upcaster.replace(described_for_a_projector("summary", vec![]));
    known.expect("sound");
    assert!(!conditions.holds(UpcasterUnavailable));
}

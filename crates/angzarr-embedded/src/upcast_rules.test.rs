//! An upcaster's description (decision 14.155): the checks it is held to,
//! the readiness of a sidecar described or not, and the routing it gives:
//! only payloads a rule takes go to the upcaster, and each answer is held
//! to the types the rules produce.

use std::collections::BTreeSet;
use std::sync::{Arc, Mutex};

use angzarr_router::cpb::CommandHandlerService;
use angzarr_router::cpb::{self, upcast_request, upcasted, UpcastRequest, UpcastResponse};
use angzarr_router::send::BoxFuture;
use angzarr_router::Deadline;
use coded_diagnostic::Diagnostic as _;

use super::{checked, Component, Routes};
use crate::toys::ready;
use crate::v1::{
    component_descriptor::Kind, AggregateDescriptor, ComponentDescriptor, EventDescriptor,
    EventPage, StateDescriptor, UpcastRule, UpcasterDescriptor,
};
use crate::{Misconfigured, Registry, UpcastError, UpcastPort, UpcasterReadiness};

/// A rule from `from` to `to`.
fn rule(from: &str, to: &[&str]) -> UpcastRule {
    UpcastRule {
        from_type: from.to_string(),
        to_types: to.iter().map(|t| t.to_string()).collect(),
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
        rules_version: "s1".to_string(),
        kind: Some(Kind::Upcaster(UpcasterDescriptor {
            aggregate: "order".to_string(),
            rules,
        })),
    }
}

/// The routes the kernel holds for the order's rules: V1 to current, and
/// a V0 split into a V1 and a note.
fn routes() -> Routes {
    Routes::of(vec![
        rule(
            "orders.v0.OrderPlaced",
            &["orders.v1.OrderPlacedV1", "orders.v1.OrderNoted"],
        ),
        rule("orders.v1.OrderPlacedV1", &["orders.v1.OrderPlaced"]),
    ])
}

/// What an answer is held to: the types no rule takes, reached from the
/// type sent, through every part of a split; a type no rule takes has no
/// chain, and is never sent.
#[test]
fn a_types_chain_ends_in_the_types_no_rule_takes() {
    let routes = routes();
    assert!(routes.takes("orders.v0.OrderPlaced"));
    assert!(!routes.takes("orders.v1.OrderNoted"));
    assert_eq!(
        routes.ends("orders.v0.OrderPlaced"),
        ["orders.v1.OrderNoted", "orders.v1.OrderPlaced"]
            .map(String::from)
            .into()
    );
    assert_eq!(
        routes.ends("orders.v1.OrderPlacedV1"),
        BTreeSet::from(["orders.v1.OrderPlaced".to_string()])
    );
    assert!(routes.ends("orders.v1.OrderNoted").is_empty());
}

/// C-1114: each fault a sidecar's description may have is refused under
/// its spec key, as a readiness refusal; a sound one passes.
#[test]
fn a_sidecar_description_is_refused_for_each_fault_under_its_key() {
    let current = current();
    let component = Component {
        name: "order",
        current: &current,
    };
    let check = |descriptor: ComponentDescriptor| {
        checked(&descriptor, "order", &component).map_err(|refusal| refusal.code().to_string())
    };
    let sound = described(vec![rule(
        "orders.v1.OrderPlacedV1",
        &["orders.v1.OrderPlaced"],
    )]);
    assert!(check(sound.clone()).is_ok());
    let unversioned = ComponentDescriptor {
        rules_version: String::new(),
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
    let no_aggregate = ComponentDescriptor {
        kind: Some(Kind::Upcaster(UpcasterDescriptor::default())),
        ..sound.clone()
    };
    let other_component = ComponentDescriptor {
        name: "invoice".to_string(),
        ..sound.clone()
    };
    let other_aggregate = ComponentDescriptor {
        kind: Some(Kind::Upcaster(UpcasterDescriptor {
            aggregate: "invoice".to_string(),
            rules: Vec::new(),
        })),
        ..sound
    };
    let rows = [
        (unversioned, "ANGZARR_REASON_MISSING_RULES_VERSION"),
        (aggregate_kind, "ANGZARR_REASON_DESCRIPTOR_NO_KIND"),
        (no_kind, "ANGZARR_REASON_DESCRIPTOR_NO_KIND"),
        (no_aggregate, "ANGZARR_REASON_DESCRIPTOR_NO_AGGREGATE"),
        (other_component, "ANGZARR_REASON_UPCASTER_NOT_ITS_COMPONENT"),
        (other_aggregate, "ANGZARR_REASON_UPCASTER_NOT_ITS_COMPONENT"),
        (
            described(vec![rule(
                "orders.v1.OrderPlaced",
                &["orders.v1.OrderNoted"],
            )]),
            "ANGZARR_REASON_UPCAST_FROM_CURRENT_TYPE",
        ),
        (
            described(vec![
                rule("orders.v0.OrderPlaced", &["orders.v1.OrderPlaced"]),
                rule("orders.v0.OrderPlaced", &["orders.v1.OrderNoted"]),
            ]),
            "ANGZARR_REASON_UPCAST_RULE_DUPLICATE",
        ),
        (
            described(vec![rule("orders.v0.OrderPlaced", &[])]),
            "ANGZARR_REASON_UPCAST_CHAIN_NOT_CURRENT",
        ),
        (
            described(vec![rule("orders.v0.OrderPlaced", &["orders.v9.Unknown"])]),
            "ANGZARR_REASON_UPCAST_CHAIN_NOT_CURRENT",
        ),
        (
            described(vec![
                rule("orders.v0.OrderPlaced", &["orders.v0.OrderPlacedV1"]),
                rule("orders.v0.OrderPlacedV1", &["orders.v0.OrderPlaced"]),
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
    let problem = |rules: Vec<UpcastRule>| Routes::of(rules).problems("order", &current);
    let not_current = |from: &str, to: &str| Misconfigured::UpcastChainNotCurrent {
        component: "order".to_string(),
        from_type: from.to_string(),
        to_type: to.to_string(),
    };
    assert_eq!(
        problem(vec![rule("orders.v0.A", &[])]),
        [not_current("orders.v0.A", "")]
    );
    assert_eq!(
        problem(vec![rule(
            "orders.v0.A",
            &["orders.v1.OrderPlaced", "orders.v9.B"]
        )]),
        [not_current("orders.v0.A", "orders.v9.B")],
        "a split part that ends nowhere"
    );
    assert_eq!(
        problem(vec![
            rule("orders.v0.A", &["orders.v0.B"]),
            rule("orders.v0.B", &["orders.v0.A"]),
        ]),
        [
            not_current("orders.v0.A", "orders.v0.A"),
            not_current("orders.v0.B", "orders.v0.B")
        ]
    );
    assert_eq!(
        problem(vec![
            rule("orders.v0.A", &["orders.v0.B"]),
            rule("orders.v0.B", &["orders.v1.OrderPlaced"]),
        ]),
        [],
        "v0 to v0.B to current finishes"
    );
    assert_eq!(
        problem(vec![
            rule("orders.v0.A", &["orders.v1.OrderPlaced"]),
            rule("orders.v1.OrderPlaced", &["orders.v1.OrderPlaced"]),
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
        rule("orders.v0.A", &["orders.v9.B"]),
        rule("orders.v0.A", &["orders.v9.B"]),
    ]);
    let dead_end = Misconfigured::UpcastChainNotCurrent {
        component: "order".to_string(),
        from_type: "orders.v0.A".to_string(),
        to_type: "orders.v9.B".to_string(),
    };
    assert_eq!(
        twice.problems("order", &current),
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
        current: &current,
    };
    assert_eq!(twice.refusal(&order), Some(dead_end));
    assert_eq!(routes().refusal(&order), None);
}

/// The order aggregate, handled elsewhere in this process, whose events
/// are `events` (full names).
fn order(events: &[&str]) -> ComponentDescriptor {
    ComponentDescriptor {
        name: "order".to_string(),
        rules_version: "b1".to_string(),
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
        _: &'a cpb::HandleRequest,
        _deadline: Deadline,
    ) -> BoxFuture<'a, Result<cpb::HandleResponse, angzarr_router::error::CodedError>> {
        Box::pin(async move { Ok(Default::default()) })
    }

    fn record<'a>(
        &'a self,
        _: &'a cpb::RecordRequest,
        _deadline: Deadline,
    ) -> BoxFuture<'a, Result<cpb::RecordResponse, angzarr_router::error::CodedError>> {
        Box::pin(async move { Ok(Default::default()) })
    }
}

/// A sidecar answering each page with `answer`'s type for it (by the type
/// sent), recording every request.
#[derive(Clone, Default)]
struct Recording {
    requests: Arc<Mutex<Vec<UpcastRequest>>>,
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

    fn requests(&self) -> Vec<UpcastRequest> {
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

impl UpcastPort for Recording {
    fn upcast<'a>(
        &'a self,
        request: &'a UpcastRequest,
    ) -> angzarr_router::send::BoxFuture<'a, Result<UpcastResponse, UpcastError>> {
        self.requests.lock().unwrap().push(request.clone());
        let pages = match &request.input {
            Some(upcast_request::Input::LonePayload(payload)) => vec![cpb::Upcasted {
                key: Some(upcasted::Key::NoSequence(cpb::NoSequence {})),
                payload: Some(self.answer(payload)),
            }],
            Some(upcast_request::Input::Pages(pages)) => (pages.events.iter())
                .filter_map(|page| {
                    let event = angzarr_router::page_event(page)?;
                    Some(cpb::Upcasted {
                        key: Some(upcasted::Key::Sequence(page.sequence.unwrap_or_default())),
                        payload: Some(self.answer(event)),
                    })
                })
                .collect(),
            None => Vec::new(),
        };
        Box::pin(std::future::ready(Ok(UpcastResponse { pages })))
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

    let rules = vec![rule("orders.v0.OrderPlaced", &["orders.v1.OrderPlaced"])];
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
    more.push(rule("orders.v0.OrderNoted", &["orders.v1.OrderNoted"]));
    upcaster.replace(described(more)).unwrap();
    assert_eq!(upcaster.readiness(), UpcasterReadiness::Ready);
    let noted = ready(catalog.upcast_pages("order", vec![page(0, "orders.v0.OrderNoted")]));
    assert_eq!(
        types(&noted.unwrap()),
        ["orders.v1.OrderNoted"],
        "routed by the description given on reconnecting"
    );
}

/// C-1114: a refused description leaves the sidecar unreachable, its
/// readiness the refusal, and a later sound description makes it ready.
#[test]
fn a_refused_description_leaves_the_sidecar_unreachable() {
    let (registry, _, upcaster) = registered(Recording::default());
    let taking_current = described(vec![rule(
        "orders.v1.OrderPlaced",
        &["orders.v1.OrderNoted"],
    )]);
    let refused = upcaster.replace(taking_current).unwrap_err();
    assert_eq!(refused.code(), "ANGZARR_REASON_UPCAST_FROM_CURRENT_TYPE");
    assert_eq!(upcaster.readiness(), UpcasterReadiness::Refused(refused));
    assert!(matches!(
        ready(
            registry
                .catalog()
                .upcast_pages("order", vec![page(0, "orders.v1.OrderNoted")])
        ),
        Err(UpcastError::Unavailable { .. })
    ));
    assert!(registry.check().is_err(), "the check names its refusal");
    let sound = described(vec![rule(
        "orders.v0.OrderPlaced",
        &["orders.v1.OrderPlaced"],
    )]);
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
            &["orders.v1.OrderPlaced"],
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
            &["orders.v1.OrderPlaced"],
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
    let Some(upcast_request::Input::Pages(sent)) = &requests[0].input else {
        panic!("pages: {requests:?}");
    };
    let sequences: Vec<u64> = sent.events.iter().map(EventPage::plain_sequence).collect();
    assert_eq!(sequences, [0], "the page at sequence 0 only");

    let current = vec![
        page(0, "orders.v1.OrderPlaced"),
        page(1, "orders.v1.OrderNoted"),
    ];
    assert_eq!(
        ready(catalog.upcast_pages("order", current.clone())),
        Ok(current)
    );
    let input = crate::Any {
        type_url: "/orders.v1.AddItem".to_string(),
        value: vec![1].into(),
    };
    assert_eq!(ready(catalog.upcast_input("order", &input)), Ok(input));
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
                &["orders.v1.OrderPlaced"],
            )]))
            .unwrap();
        let catalog = registry.catalog();
        let bug = UpcastError::AnswerType {
            from_type: "orders.v0.OrderPlaced".to_string(),
            answered: answered.to_string(),
        };
        assert_eq!(
            ready(catalog.upcast_pages("order", vec![page(0, "orders.v0.OrderPlaced")])),
            Err(bug.clone())
        );
        let old = crate::Any {
            type_url: "/orders.v0.OrderPlaced".to_string(),
            value: vec![1].into(),
        };
        assert_eq!(ready(catalog.upcast_input("order", &old)), Err(bug));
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

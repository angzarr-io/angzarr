//! The resolver's rules at the edges the codegen tier's scenarios do not
//! state: one function holds them for the lint, the descriptors and the
//! generators alike, and each rule refuses only what it names.

use angzarr_proto::v1::{ComponentDescriptor, component_descriptor::Kind};
use prost::Message as _;

use angzarr_codegen::{
    AppSeed, CodegenError, MarkupError, RetrySeed, Warning, app, descriptors, markup_domain_with,
    policies, python_app, scaffold_with, warnings,
};

// The tier's own builder of protos.
use crate::spec::protos::{Component, Field, Input, Protos, compile};

const VERSION: &str = "1.0.0";

fn component(kind: &str, name: &str) -> Component {
    Component {
        kind: kind.to_string(),
        component_name: name.to_string(),
        ..Default::default()
    }
}

/// A policy `name` following `events`.
fn policy(name: &str, events: &[&str]) -> Component {
    Component {
        follows: events.iter().map(|e| e.to_string()).collect(),
        ..component("POLICY", name)
    }
}

/// The aggregate `name`, declared in its own package by `<name>.Aggregate`,
/// taking one fact that emits `events`.
fn owns(p: &mut Protos, name: &str, events: &[&str]) {
    let fact = format!("{name}.Record");
    p.message(&fact).input = Some(Input {
        fact: true,
        emits: events.iter().map(|e| e.to_string()).collect(),
        ..Default::default()
    });
    p.message(&format!("{name}.Aggregate")).component = Some(Component {
        aggregate: Some(name.to_string()),
        takes: vec![fact],
        ..component("AGGREGATE", name)
    });
}

/// The set of `protos`, compiled; the file names, `imports` after.
fn set(protos: &Protos) -> (Vec<u8>, Vec<String>) {
    let files = protos.files();
    let names = protos.generated(&files);
    (
        compile(&files),
        names.into_iter().map(str::to_string).collect(),
    )
}

fn lint(protos: &Protos) -> Result<Vec<Warning>, CodegenError> {
    let (set, names) = set(protos);
    let names: Vec<&str> = names.iter().map(String::as_str).collect();
    warnings(&set, &names)
}

fn describe(protos: &Protos) -> Result<usize, CodegenError> {
    let (set, names) = set(protos);
    let names: Vec<&str> = names.iter().map(String::as_str).collect();
    descriptors(&set, &names, VERSION).map(|d| d.len())
}

/// An order aggregate, whose fact emits `OrderPlaced` and `OrderShipped`.
fn orders() -> Protos {
    let mut p = Protos::default();
    owns(
        &mut p,
        "order",
        &["order.OrderPlaced", "order.OrderShipped"],
    );
    p
}

#[test]
fn a_policy_naming_no_event_is_refused_by_the_descriptors_as_by_the_lint() {
    let mut p = orders();
    p.message("policies.Idle").component = Some(policy("idle", &[]));
    let refused = CodegenError::Markup(MarkupError::NoEvent {
        component: "policies.Idle".to_string(),
        kind: "COMPONENT_KIND_POLICY".to_string(),
    });
    assert_eq!(describe(&p), Err(refused.clone()));
    assert_eq!(lint(&p), Err(refused));
}

#[test]
fn a_policy_naming_an_event_is_not_refused() {
    let mut p = orders();
    p.message("policies.Ship").component = Some(policy("ship", &["order.OrderPlaced"]));
    assert_eq!(describe(&p), Ok(2));
    assert_eq!(lint(&p).map(|w| w.len()), Ok(0));
}

/// An event that nothing emits is refused where its file is generated, and a
/// reference where it is not: its aggregate is another generation's.
#[test]
fn an_event_that_nothing_emits_is_refused_only_where_its_file_is_generated() {
    let mut p = Protos::default();
    p.message("policies.Ship").component = Some(policy("ship", &["order.OrderPlaced"]));
    assert_eq!(
        describe(&p),
        Err(CodegenError::Markup(MarkupError::EventWithoutSource {
            component: "policies.Ship".to_string(),
            event: "order.OrderPlaced".to_string(),
        }))
    );
    p.elsewhere.insert("order".to_string());
    assert_eq!(describe(&p), Ok(1));
    assert_eq!(
        lint(&p),
        Ok(vec![Warning::EventElsewhere {
            handler: "policies.Ship".to_string(),
            event: "order.OrderPlaced".to_string(),
        }])
    );
}

/// One event may be emitted by several inputs of its one aggregate.
#[test]
fn an_event_two_inputs_of_one_aggregate_emit_is_its_one_event() {
    let mut p = orders();
    p.message("order.Again").input = Some(Input {
        emits: vec!["order.OrderPlaced".to_string()],
        refuses: vec!["order.Closed".to_string()],
        ..Default::default()
    });
    let order = p.message("order.Aggregate").component.as_mut();
    order.unwrap().takes.push("order.Again".to_string());
    assert_eq!(describe(&p), Ok(1));
}

/// One component folds an event: a second aggregate emitting it would split
/// its stream's history between two states.
#[test]
fn an_event_two_aggregates_emit_names_the_first_two() {
    let mut p = orders();
    owns(&mut p, "audit", &["order.OrderPlaced"]);
    let Err(CodegenError::Markup(MarkupError::EventFoldedTwice {
        event,
        first,
        second,
    })) = describe(&p)
    else {
        panic!("not refused");
    };
    assert_eq!(event, "order.OrderPlaced");
    let mut both = [first, second];
    both.sort();
    assert_eq!(both, ["audit.Aggregate", "order.Aggregate"]);
}

#[test]
fn a_policy_of_two_events_of_one_aggregate_has_one_source() {
    let mut p = orders();
    let both = ["order.OrderPlaced", "order.OrderShipped"];
    p.message("policies.Ship").component = Some(policy("ship", &both));
    assert_eq!(describe(&p), Ok(2));
}

/// A delete and an end of a stream reach every handler, named or not
/// (event-receivers.md section 2.2): one that names a delete beside its
/// events follows no second aggregate by it, and one that names nothing else
/// follows none.
#[test]
fn a_named_delete_is_no_event_of_an_aggregate() {
    const DELETED: &str = "io.angzarr.v1.StreamDeleted";
    let mut p = orders();
    let follows = ["order.OrderPlaced", DELETED];
    p.message("policies.Ship").component = Some(policy("ship", &follows));
    assert_eq!(describe(&p), Ok(2));
    p.message("policies.Ship").component = Some(policy("ship", &[DELETED]));
    assert!(matches!(
        describe(&p),
        Err(CodegenError::Markup(MarkupError::NoEvent { .. }))
    ));
}

/// An order policy sending `Hold` to the wallet aggregate, which refuses with
/// `Insufficient` when `refuses`, and `more`.
fn translating(refuses: bool, more: &[&str]) -> Protos {
    let mut p = orders();
    owns(&mut p, "wallet", &["wallet.Held"]);
    let refusals = refuses.then(|| "wallet.Insufficient".to_string());
    p.message("wallet.Hold").input = Some(Input {
        refuses: refusals.into_iter().collect(),
        ..Default::default()
    });
    let wallet = p.message("wallet.Aggregate").component.as_mut();
    wallet.unwrap().takes.push("wallet.Hold".to_string());
    let sends = ["wallet.Hold"].iter().chain(more);
    p.message("policies.ToWallet").component = Some(Component {
        sends: sends.map(|s| s.to_string()).collect(),
        ..policy("to-wallet", &["order.OrderPlaced"])
    });
    p
}

/// A refusal callback may answer no compensation (decision 14.140;
/// C-0799 retired): a source that takes no fact is no bar to a policy
/// sending a command, one that can refuse or one that cannot.
#[test]
fn a_sent_command_needs_no_fact_of_the_source() {
    assert_eq!(describe(&translating(true, &[])), Ok(3));
    assert_eq!(describe(&translating(false, &[])), Ok(3));
}

/// A policy's sends may list its source's fact, a compensation its refusal
/// callback answers (decision 14.140; C-1078), not only its destination's
/// inputs.
#[test]
fn a_policys_sends_may_list_its_sources_fact() {
    assert_eq!(describe(&translating(true, &["order.Record"])), Ok(3));
}

/// An event is no input: sending one is refused, whoever emits it.
#[test]
fn a_policys_sends_may_not_list_an_event() {
    assert_eq!(
        describe(&translating(true, &["wallet.Held"])),
        Err(CodegenError::Markup(MarkupError::SendsNotInput {
            component: "policies.ToWallet".to_string(),
            sends: "wallet.Held".to_string(),
        }))
    );
}

/// An `(id_part)` counts in a fact's id alone: on a command it would do
/// nothing where it stands, so it is refused, naming the field (C-2271); on a
/// fact its field number reaches the domain layer, ascending, which is what
/// the sender hashes, and never the description, for no coordinator reads it.
#[test]
fn an_id_part_marks_a_fact_alone() {
    let mut p = orders();
    let part = |name: &str, number: u32| Field {
        number,
        name: name.to_string(),
        ty: "string".to_string(),
        id_part: true,
        ..Default::default()
    };
    p.message("order.Record").fields = vec![part("room", 2), part("night", 1)];
    let (set, names) = set(&p);
    let names: Vec<&str> = names.iter().map(String::as_str).collect();
    let layers = markup_domain_with(&set, &names, &[("order", "crate::wire")], &[]).unwrap();
    let domain = &layers[0].source;
    assert!(domain.contains("&[1u32, 2u32]"), "{domain}");

    p.message("order.OrderPlaced").fields = vec![part("night", 1)];
    assert_eq!(
        lint(&p),
        Err(CodegenError::Markup(MarkupError::IdPartOnNonFact {
            message: "order.OrderPlaced".to_string(),
            field: "night".to_string(),
        }))
    );
}

/// Why (identity-and-streams.md section 3.3): the bytes of a list do not say
/// where one element ends, so two facts would share an id and the second be lost;
/// a map has no order, so one fact would be recorded twice. Neither is a part, nor
/// is a message that holds one, however deep; a message that holds itself is
/// looked at once. An Any may hold any message, one with a map among them, so it is
/// no part either. The author is told which field.
#[test]
fn a_list_or_a_map_is_no_part_of_an_id_nor_is_a_message_that_holds_one() {
    let field = |name: &str, number: u32, ty: &str| Field {
        number,
        name: name.to_string(),
        ty: ty.to_string(),
        ..Default::default()
    };
    let list = |name: &str, number: u32, ty: &str| Field {
        repeated: true,
        ..field(name, number, ty)
    };
    for (ty, repeated, fits) in [
        ("string", false, true),
        ("bytes", false, true),
        ("string", true, false),
        ("order.Shop", true, false),
        ("map<string, int64>", false, false),
        ("order.Shop", false, true),
        ("order.Shelves", false, false),
        ("order.Counts", false, false),
        ("order.Street", false, false),
        ("order.Itself", false, true),
        ("order.ItselfAndList", false, false),
        ("google.protobuf.Any", false, false),
        ("order.Sealed", false, false),
    ] {
        let mut p = orders();
        p.message("order.Shop").fields = vec![field("name", 1, "string")];
        p.message("order.Shelves").fields = vec![list("names", 1, "string")];
        p.message("order.Counts").fields = vec![field("by_name", 1, "map<string, int64>")];
        p.message("order.Street").fields = vec![
            field("shop", 1, "order.Shop"),
            field("shelves", 2, "order.Shelves"),
        ];
        p.message("order.Sealed").fields = vec![field("held", 1, "google.protobuf.Any")];
        p.message("order.Itself").fields =
            vec![field("name", 1, "string"), field("next", 2, "order.Itself")];
        p.message("order.ItselfAndList").fields = vec![
            field("next", 1, "order.ItselfAndList"),
            list("names", 2, "string"),
        ];
        p.message("order.Record").fields = vec![Field {
            id_part: true,
            repeated,
            ..field("place", 1, ty)
        }];
        let refused = || {
            CodegenError::Markup(MarkupError::IdPartFieldType {
                message: "order.Record".to_string(),
                field: "place".to_string(),
            })
        };
        let answer = |count| if fits { Ok(count) } else { Err(refused()) };
        assert_eq!(describe(&p), answer(1), "{ty}, repeated {repeated}");
        assert_eq!(lint(&p).err(), answer(0).err(), "{ty}, repeated {repeated}");
    }
}

/// Why: a fact that no aggregate here takes is another build's to take, by the
/// descriptor that this one writes, so its marks are judged where it is declared.
#[test]
fn a_list_is_no_part_of_the_id_of_a_fact_that_nobody_here_takes() {
    let mut p = orders();
    p.message("feed.Seen").input = Some(Input {
        fact: true,
        ..Default::default()
    });
    p.message("feed.Seen").fields = vec![Field {
        number: 1,
        name: "shelves".to_string(),
        ty: "string".to_string(),
        repeated: true,
        id_part: true,
        ..Default::default()
    }];
    let refused = MarkupError::IdPartFieldType {
        message: "feed.Seen".to_string(),
        field: "shelves".to_string(),
    };
    assert_eq!(lint(&p), Err(CodegenError::Markup(refused)));
}

/// An aggregate's name is an address's first part: one that is no identifier
/// (a `:` parts an address) is refused, naming its declaration (C-2270).
#[test]
fn an_aggregate_name_that_is_no_identifier_is_refused() {
    for (name, fits) in [
        ("order_1", true),
        ("Order-1", true),
        ("1order", false),
        ("or:der", false),
        ("", false),
    ] {
        let mut p = orders();
        let order = p.message("order.Aggregate").component.as_mut().unwrap();
        order.aggregate = Some(name.to_string());
        let refused = CodegenError::Markup(MarkupError::AggregateName {
            component: "order.Aggregate".to_string(),
            aggregate: name.to_string(),
        });
        assert_eq!(
            describe(&p),
            if fits { Ok(1) } else { Err(refused) },
            "{name}"
        );
    }
}

/// Keeps has one field (component-options.md section 2): two of one type are
/// two states as two of two types are.
#[test]
fn a_second_field_in_keeps_is_refused_whatever_its_type() {
    for second in ["order.Row", "order.Other"] {
        let mut p = orders();
        let order = p.message("order.Aggregate").component.as_mut().unwrap();
        order.keeps = vec!["order.Row".to_string(), second.to_string()];
        let refused = MarkupError::Misplaced {
            message: "order.Aggregate".to_string(),
            type_name: second.to_string(),
        };
        assert_eq!(describe(&p), Err(CodegenError::Markup(refused)));
    }
}

/// Why: a crate that imports a file with an ingester's marker would generate the
/// ingester a second time.
#[test]
fn an_ingester_of_a_file_that_is_only_imported_is_another_generations() {
    let mut p = orders();
    p.message("feed.Rates").component = Some(component("INGESTER", "rates"));
    assert_eq!(describe(&p), Ok(2));
    p.elsewhere.insert("feed.markers".to_string());
    assert_eq!(describe(&p), Ok(1));
    assert_eq!(lint(&p), Ok(vec![]));
}

/// A fact that its own package's aggregate takes is that aggregate's, not one
/// that any may take (component-options.md section 7): another aggregate that
/// takes it too says which events it records for it, as for any fact of another
/// package, and its layer gives a sender no second way to address it.
#[test]
fn a_fact_taken_at_home_is_not_shared_by_another_taker() {
    let mut p = orders();
    owns(&mut p, "wallet", &["wallet.Opened"]);
    p.message("order.Note").input = Some(Input {
        fact: true,
        ..Default::default()
    });
    for taker in ["order.Aggregate", "wallet.Aggregate"] {
        let taker = p.message(taker).component.as_mut().unwrap();
        taker.takes.push("order.Note".to_string());
    }
    let undeclared = MarkupError::FactEventsUndeclared {
        message: "wallet.Aggregate".to_string(),
        type_name: "order.Note".to_string(),
    };
    assert_eq!(describe(&p), Err(CodegenError::Markup(undeclared)));
    let wallet = p.message("wallet.Aggregate").component.as_mut().unwrap();
    wallet.fact_events = vec![("Note".to_string(), Vec::new())];
    let (set, names) = set(&p);
    let names: Vec<&str> = names.iter().map(String::as_str).collect();
    let described = descriptors(&set, &names, VERSION).unwrap();
    let wallet = (described.iter())
        .map(|d| ComponentDescriptor::decode(d.encoded.as_slice()).unwrap())
        .find_map(|d| match d.kind {
            Some(Kind::Aggregate(a)) if a.aggregate == "wallet" => Some(a),
            _ => None,
        })
        .unwrap();
    let note = wallet.facts.iter().find(|f| f.type_name == "order.Note");
    assert_eq!(note.unwrap().emits, Vec::<String>::new());

    let wire = [
        ("order", "crate::wire::order"),
        ("wallet", "crate::wire::wallet"),
    ];
    let domain = [
        ("order", "crate::domain::order"),
        ("wallet", "crate::domain::wallet"),
    ];
    let layers = markup_domain_with(&set, &names, &wire, &domain).unwrap();
    let sendable = |package: &str| {
        let layer = layers.iter().find(|l| l.package == package).unwrap();
        layer.source.matches("Sendable for Note").count()
    };
    assert_eq!((sendable("order"), sendable("wallet")), (1, 0));
}

/// Why: the streams of an aggregate are stored under its name. Two that have the same read
/// each other's events, and were generated without a word, in Rust as in Python.
#[test]
fn two_aggregates_of_one_name_are_refused_with_both_places() {
    let mut p = orders();
    owns(&mut p, "store", &["store.Opened"]);
    let store = p.message("store.Aggregate").component.as_mut().unwrap();
    store.aggregate = Some("order".to_string());
    let twice = MarkupError::AggregateTwice {
        aggregate: "order".to_string(),
        first: "order.Aggregate".to_string(),
        second: "store.Aggregate".to_string(),
    };
    let twice = CodegenError::Markup(twice);
    assert_eq!(describe(&p), Err(twice.clone()));
    assert_eq!(lint(&p), Err(twice.clone()));
    let (set, names) = set(&p);
    let names: Vec<&str> = names.iter().map(String::as_str).collect();
    let seed = shop();
    let rust = app(&set, &names, &seed, None, None, false);
    assert_eq!(rust, Err(twice.clone()));
    assert_eq!(python_app(&set, &names, &seed, None), Err(twice));
}

fn shop() -> AppSeed {
    AppSeed {
        name: "shop".to_string(),
        includes: Vec::new(),
        languages: Vec::new(),
        expose: Vec::new(),
        retry: RetrySeed::default(),
        in_memory: false,
        angzarr_build: None,
        domain: None,
    }
}

const OTHERS: &str = "a/v1/order.proto";
const ALARM: &str = "io.angzarr.scheduler.v1.ArmAlarm";
const OWN: &str = "b/v1/order.proto";
const BETWEEN: &str = "c/v1/between.proto";

/// An order of the package `b`, whose file imports that of `a` for its money; each has an
/// aggregate `order`, by a component `order`. A policy of `b` follows `followed` and sends
/// `sent`; one of `c`, which has no aggregate, follows the order of `b`.
fn two_shops(followed: &str, sent: &str) -> Vec<u8> {
    let order = |package: &str, more: &str| {
        format!(
            r#"syntax = "proto3"; package {package}.v1;
            import "io/angzarr/v1/options.proto";
            {more}
            message Order {{
              option (io.angzarr.v1.component) = {{component_name: "order" aggregate: {{aggregate: "order"}}}};
              message Takes {{ Place place = 1; }}
            }}
            message Place {{
              option (io.angzarr.v1.command) = {{}};
              message Emits {{ Placed placed = 1; }}
              a.v1.Money price = 1;
            }}
            message Placed {{ a.v1.Money price = 1; }}"#
        )
    };
    let others = order("a", "message Money { int64 cents = 1; }");
    let policy = |(name, component): (&str, &str), followed: &str, sent: &str| {
        format!(
            r#"import "{OTHERS}"; import "io/angzarr/scheduler/v1/scheduler.proto";
            message {name} {{
              option (io.angzarr.v1.component) = {{component_name: "{component}" policy: {{}}}};
              message Follows {{ {followed} placed = 1; }}
              message Sends {{ {sent} sent = 1; }}
            }}"#
        )
    };
    let deadline = ("Deadline", "policy-deadline");
    let own = order("b", &policy(deadline, followed, sent));
    let between = format!(
        "syntax = \"proto3\"; package c.v1; import \"io/angzarr/v1/options.proto\"; \
         import \"{OWN}\"; {}",
        policy(("Between", "policy-between"), "b.v1.Placed", ALARM)
    );
    let sources = [
        (OTHERS, others.as_str()),
        (OWN, own.as_str()),
        (BETWEEN, between.as_str()),
    ];
    crate::common::descriptors_of(&sources, &[OWN, BETWEEN])
}

/// Why: a file is imported for one of its types, and brings an aggregate along that the
/// application never runs. That it has the name of its own is no fault of the author's, and
/// what he wrote of his own is never read as of the other.
#[test]
fn an_aggregate_that_is_only_imported_may_have_the_name_of_one_that_runs() {
    let set = two_shops("Placed", ALARM);
    let wire = [
        ("a.v1", "::a::wire"),
        ("b.v1", "crate::wire"),
        ("io.angzarr.scheduler.v1", "::angzarr_scheduler::wire"),
    ];
    let domain = [
        ("a.v1", "::a::domain"),
        ("b.v1", "crate::domain"),
        ("io.angzarr.scheduler.v1", "::angzarr_scheduler::domain"),
    ];
    descriptors(&set, &[OWN], VERSION).unwrap();
    warnings(&set, &[OWN]).unwrap();
    app(&set, &[OWN], &shop(), None, None, false).unwrap();
    markup_domain_with(&set, &[OWN], &wire, &domain).unwrap();
    python_app(&set, &[OWN], &shop(), None).unwrap();
    let first = scaffold_with(&set, &[OWN], &wire[..2], &domain[..2]).unwrap();
    let policy = first.iter().find(|file| file.component == "b.v1.Deadline");
    let policy = &policy.unwrap().source;
    assert!(policy.contains("use crate::domain::*;"), "{policy}");

    // Of a crate of policies neither is its own: it means the one that it follows.
    let between = [("a.v1", "::a::domain"), ("b.v1", "::b::domain"), domain[2]];
    let layer = policies(&set, &[BETWEEN], &between, &[], VERSION).unwrap();
    let source = crate::common::squash(&layer.adapters);
    assert!(source.contains("::b::domain::OrderEvent"), "{source}");
    assert!(!source.contains("::a::domain"), "{source}");
}

/// Why: an application that follows the events of the other one, or sends to it, knows both
/// by the one name, and takes each for the other.
#[test]
fn one_that_is_followed_or_sent_to_may_not() {
    for (followed, sent, files) in [
        ("a.v1.Placed", ALARM, &[OWN][..]),
        ("Placed", "a.v1.Place", &[OWN]),
        ("Placed", ALARM, &[OWN, OTHERS]),
    ] {
        let refused = warnings(&two_shops(followed, sent), files).unwrap_err();
        let is_it = matches!(&refused, CodegenError::Markup(MarkupError::DuplicateName { name, .. }) if name == "order");
        assert!(is_it, "{refused}");
    }
}

/// Why: a file that is named twice on a line, as by two patterns of the shell, declares each
/// component once. Each was refused as beside itself.
#[test]
fn a_file_that_is_named_twice_is_read_once() {
    let set = two_shops("Placed", ALARM);
    let of = |files: &[&str]| descriptors(&set, files, VERSION).unwrap().len();
    assert_eq!(of(&[OWN, OWN]), of(&[OWN]));
}

/// Why: a fact that any aggregate may take goes to the one that the sender names, by its
/// name alone. Where only the imported order takes it, it would be put to the application's
/// own, which refuses it. Where the application has a taker it may go there.
#[test]
fn a_fact_that_only_an_imported_aggregate_of_the_name_takes_is_not_sent() {
    let desk = |takes: &str| {
        format!(
            r#"message Desk {{
              option (io.angzarr.v1.component) = {{component_name: "desk" aggregate: {{aggregate: "desk"}}}};
              message Takes {{ Open open = 1; {takes} }}
              {}
            }}
            message Open {{
              option (io.angzarr.v1.command) = {{}};
              message Emits {{ Opened opened = 1; }}
            }}
            message Opened {{}}"#,
            match takes.is_empty() {
                true => "",
                false => "message Noted { message Emits { Opened opened = 1; } }",
            }
        )
    };
    let linted = |takes: &str| {
        let shared = "syntax = \"proto3\"; package n.v1; import \"io/angzarr/v1/options.proto\"; \
                      message Noted { option (io.angzarr.v1.fact) = {}; }";
        let taker = r#"syntax = "proto3"; package a.v1;
            import "io/angzarr/v1/options.proto"; import "n/v1/note.proto";
            message Order {
              option (io.angzarr.v1.component) = {component_name: "order" aggregate: {aggregate: "order"}};
              message Takes { n.v1.Noted noted = 1; }
              message Noted { message Emits { Kept kept = 1; } }
            }
            message Kept {}
            message Money { int64 cents = 1; }"#;
        let own = format!(
            r#"syntax = "proto3"; package b.v1;
            import "io/angzarr/v1/options.proto"; import "n/v1/note.proto"; import "{OTHERS}";
            message Order {{
              option (io.angzarr.v1.component) = {{component_name: "own-order" aggregate: {{aggregate: "order"}}}};
              message Takes {{ Place place = 1; }}
            }}
            message Place {{
              option (io.angzarr.v1.command) = {{}};
              message Emits {{ Placed placed = 1; }}
            }}
            message Placed {{ a.v1.Money price = 1; }}
            message Teller {{
              option (io.angzarr.v1.component) = {{component_name: "policy-teller" policy: {{}}}};
              message Follows {{ Placed placed = 1; }}
              message Sends {{ n.v1.Noted noted = 1; }}
            }}
            {}"#,
            desk(takes)
        );
        let sources = [("n/v1/note.proto", shared), (OTHERS, taker), (OWN, &own)];
        warnings(&crate::common::descriptors_of(&sources, &[OWN]), &[OWN])
    };
    let twice = MarkupError::AggregateTwice {
        aggregate: "order".to_string(),
        first: "b.v1.Order".to_string(),
        second: "a.v1.Order".to_string(),
    };
    assert_eq!(linted(""), Err(CodegenError::Markup(twice)));
    linted("n.v1.Noted noted = 2;").unwrap();
}

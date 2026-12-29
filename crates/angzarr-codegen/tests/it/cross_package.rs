//! A component reading another package's types in one generation, each
//! package's layer at its own path: every type it names that its layer
//! does not hold is named at its package's layer, never bare, or the layer
//! and the adapters do not compile (the wiring crate's design, D1 and D2).

use crate::common;

use angzarr_codegen::{
    CodegenError, MarkupError, UseError, adapters_with, markup_domain_with, register_with,
    scaffold_with,
};
use common::{descriptors, squash};

/// Approvals and the scheduler, each its own package, with the policies
/// each way between them in a third.
const WIRING: &[&str] = &[
    "wiring/approvals/v1/approvals.proto",
    "wiring/scheduler/v1/scheduler.proto",
    "wiring/policies/v1/policies.proto",
];
const WIRING_WIRE: &[(&str, &str)] = &[
    ("wiring.approvals.v1", "crate::wire::approvals"),
    ("wiring.scheduler.v1", "crate::wire::scheduler"),
];
const WIRING_DOMAIN: &[(&str, &str)] = &[
    ("wiring.approvals.v1", "crate::domain::approvals"),
    ("wiring.scheduler.v1", "crate::domain::scheduler"),
    ("wiring.policies.v1", "crate::domain::policies"),
];

/// The layer of `package` among `files`' layers, squashed.
fn layer(files: &[&str], wire: &[(&str, &str)], domain: &[(&str, &str)], package: &str) -> String {
    let layers = markup_domain_with(&descriptors(files), files, wire, domain).unwrap();
    let found = layers
        .iter()
        .find(|g| g.package == package)
        .unwrap_or_else(|| panic!("no layer of {package}"));
    squash(&found.source)
}

/// A policy's interface is in its target's layer: the event it reacts to,
/// of its source's package, is that package's domain type, at its path.
/// Named bare, the scheduler's layer names a type it does not hold.
#[test]
fn test_a_policys_interface_names_its_sources_event_at_its_packages_layer() {
    let scheduler = layer(WIRING, WIRING_WIRE, WIRING_DOMAIN, "wiring.scheduler.v1");
    assert!(
        scheduler.contains("event:&crate::domain::approvals::ApprovalRequested,"),
        "{scheduler}"
    );
    let approvals = layer(WIRING, WIRING_WIRE, WIRING_DOMAIN, "wiring.approvals.v1");
    assert!(
        approvals.contains("event:&crate::domain::scheduler::Fired,"),
        "{approvals}"
    );
}

/// A policy's adapter decodes and hands on its source's event as that
/// package's domain type, at its path.
#[test]
fn test_a_policys_adapter_names_its_sources_event_at_its_packages_layer() {
    let adapters =
        squash(&adapters_with(&descriptors(WIRING), WIRING, &[], WIRING_DOMAIN).unwrap());
    for named in [
        "event:&crate::domain::approvals::ApprovalRequested,",
        "read::<crate::domain::approvals::ApprovalRequested>",
        "event:&crate::domain::scheduler::Fired,",
        "read::<crate::domain::scheduler::Fired>",
    ] {
        assert!(adapters.contains(named), "{named} in {adapters}");
    }
}

/// A depot, and its policy declared in a package with no domain types.
const SPLIT: &[&str] = &["split/v1/depot.proto", "split/policy/v1/route.proto"];
const SPLIT_DOMAIN: &[(&str, &str)] = &[
    ("split.v1", "crate::domain::depot"),
    ("split.policy.v1", "crate::domain::route"),
];

/// A policy's interface is in its target's layer, so its adapter, its
/// registration and its scaffolded implementation name it there, never at
/// the layer of the package that declares the policy: with a path given for
/// each package, that layer is another, or none.
#[test]
fn test_a_policys_interface_adapter_and_registration_agree_on_its_layer() {
    let set = descriptors(SPLIT);
    let layers =
        markup_domain_with(&set, SPLIT, &[("split.v1", "crate::wire")], SPLIT_DOMAIN).unwrap();
    let homes: Vec<&str> = layers
        .iter()
        .filter(|g| g.source.contains("pub trait RoutePolicy:"))
        .map(|g| g.package.as_str())
        .collect();
    assert_eq!(homes, ["split.v1"]);
    let adapters = squash(&adapters_with(&set, SPLIT, &[], SPLIT_DOMAIN).unwrap());
    assert!(
        adapters.contains("pubstructRoutePolicy<I:crate::domain::depot::RoutePolicy="),
        "{adapters}"
    );
    assert!(
        !adapters.contains("crate::domain::route"),
        "the policy's package has no layer: {adapters}"
    );
    let register = squash(&register_with(&set, SPLIT, &[], "1.0.0", SPLIT_DOMAIN).unwrap());
    assert!(
        register
            .contains("impl<I:crate::domain::depot::RoutePolicy>::angzarr_embedded::Registerfor"),
        "{register}"
    );
    let scaffold =
        scaffold_with(&set, SPLIT, &[("split.v1", "crate::wire")], SPLIT_DOMAIN).unwrap();
    let implementation = scaffold
        .iter()
        .find(|f| f.path == "default_route_policy.rs")
        .expect("the policy's implementation");
    assert!(
        implementation
            .source
            .contains("use crate::domain::depot::*;"),
        "{}",
        implementation.source
    );
}

/// A policy anchored in a package of policies alone reads its target's
/// layer, where its interface, its markers and its choices are: its adapter
/// is among its target's package's, never in a module of its own package
/// importing a layer that package does not have.
#[test]
fn test_a_policys_adapter_reads_its_targets_layer() {
    let adapters =
        squash(&adapters_with(&descriptors(WIRING), WIRING, &[], WIRING_DOMAIN).unwrap());
    assert!(
        adapters.contains(
            "pubstructApprovalsSchedulerPolicy<I:crate::domain::scheduler::ApprovalsSchedulerPolicy="
        ),
        "{adapters}"
    );
    assert!(
        !adapters.contains("crate::domain::policies"),
        "the policies' package has no layer: {adapters}"
    );
}

/// A policy's adapter names its source by its domain layer: its
/// `<Aggregate>Event`, at its
/// package's layer, so it needs no other adapter (decision 14.153).
#[test]
fn test_a_policys_adapter_names_its_source_by_its_domain_layer() {
    let adapters =
        squash(&adapters_with(&descriptors(WIRING), WIRING, &[], WIRING_DOMAIN).unwrap());
    for ends in [
        "typeSources=crate::domain::approvals::ApprovalsEvent;",
        "typeSources=crate::domain::scheduler::SchedulerEvent;",
    ] {
        assert!(adapters.contains(ends), "{ends} in {adapters}");
    }
}

/// Two policies of one name, declared in two packages, in one ordinary
/// generation: their interfaces (in one target's layer), adapters and
/// `register_<policy>` functions would be declared twice, a compile
/// failure in generated code, and their scaffolded implementations written
/// to one file. Each emitter refuses them instead, naming both.
#[test]
fn test_an_ordinary_generation_refuses_two_policies_of_one_name() {
    const TWIN: &[&str] = &["twin/left/v1/left.proto", "twin/right/v1/right.proto"];
    let domain = [
        ("twin.left.v1", "crate::domain::left"),
        ("twin.right.v1", "crate::domain::right"),
    ];
    let wire = [
        ("twin.left.v1", "crate::wire::left"),
        ("twin.right.v1", "crate::wire::right"),
    ];
    let taken = CodegenError::Use(UseError::PolicyNameTaken {
        name: "TwinPolicy".to_string(),
        first: "twin.left.v1.TwinPolicy".to_string(),
        second: "twin.right.v1.TwinPolicy".to_string(),
    });
    let set = descriptors(TWIN);
    assert_eq!(
        markup_domain_with(&set, TWIN, &wire, &domain).unwrap_err(),
        taken
    );
    assert_eq!(adapters_with(&set, TWIN, &[], &domain).unwrap_err(), taken);
    assert_eq!(
        register_with(&set, TWIN, &[], "1.0.0", &domain).unwrap_err(),
        taken
    );
    // The scaffold would write both implementations to one file.
    assert_eq!(
        scaffold_with(&set, TWIN, &wire, &domain).unwrap_err(),
        taken
    );
}

/// A command or a fact declared outside its aggregate's package: the
/// aggregate's own command and output choices, generated in its package's
/// layer, would name a type of another layer bare and not compile.
/// Generation refuses it, naming the message and both packages (decision
/// 14.154).
#[test]
fn test_a_command_or_fact_outside_its_aggregates_package_is_refused() {
    for (marker, input, message) in [
        ("wallet", "command", "homeless.ledger.v1.HoldFunds"),
        ("purse", "fact", "homeless.ledger.v1.FundsDeposited"),
    ] {
        let marker = format!("homeless/wallet/v1/{marker}.proto");
        let input = format!("homeless/ledger/v1/{input}.proto");
        let files = [marker.as_str(), input.as_str()];
        let set = descriptors(&files);
        let domain = [
            ("homeless.wallet.v1", "crate::domain::wallet"),
            ("homeless.ledger.v1", "crate::domain::ledger"),
        ];
        assert_eq!(
            adapters_with(&set, &files, &[], &domain).unwrap_err(),
            CodegenError::Markup(MarkupError::OutsidePackage {
                message: message.to_string(),
                package: "homeless.ledger.v1".to_string(),
                aggregate_package: "homeless.wallet.v1".to_string(),
            })
        );
    }
}

/// Facts of two packages that no aggregate of theirs takes, each package `Ring` of
/// its own.
fn ringing(package: &str) -> String {
    format!(
        r#"syntax = "proto3"; package {package}.v1;
import "io/angzarr/v1/options.proto";
message Ring {{ option (io.angzarr.v1.fact) = {{}}; }}
"#
    )
}

/// What the generator makes of a bell that takes the `Ring` of `packages` and has
/// `declared` in its declaration.
fn bell(packages: &[&str], declared: &str) -> Result<(), CodegenError> {
    let takes: String = (packages.iter().enumerate())
        .map(|(at, package)| format!("{package}.v1.Ring f{0} = {0}; ", at + 1))
        .collect();
    let bell = format!(
        r#"syntax = "proto3"; package bell.v1;
import "io/angzarr/v1/options.proto"; import "bells/v1/a.proto"; import "chimes/v1/a.proto";
message Bell {{
  option (io.angzarr.v1.component) = {{component_name: "bell" aggregate: {{aggregate: "bell"}}}};
  message Takes {{ {takes} }}
  {declared}
}}
message Rung {{}}
message Toll {{ option (io.angzarr.v1.command) = {{}}; message Emits {{ Rung rung = 1; }} }}
message Tolled {{ option (io.angzarr.v1.fact) = {{}}; message Emits {{ Rung rung = 1; }} }}
"#
    );
    let files = ["bell/v1/bell.proto"];
    let (bells, chimes) = (ringing("bells"), ringing("chimes"));
    let sources = [
        ("bells/v1/a.proto", bells.as_str()),
        ("chimes/v1/a.proto", &chimes),
        (files[0], &bell),
    ];
    let set = common::descriptors_of(&sources, &files);
    angzarr_codegen::warnings(&set, &files).map(drop)
}

/// The refusal of the bell that names `type_name`.
fn misplaced(message: &str, type_name: &str) -> CodegenError {
    CodegenError::Markup(MarkupError::Misplaced {
        message: message.to_string(),
        type_name: type_name.to_string(),
    })
}

/// Why: the nested message names a fact by its name alone, so of two facts of one
/// name nobody could tell which is meant, and one would have the other's events.
#[test]
fn test_two_facts_of_one_name_in_one_aggregate_are_refused() {
    let declared = "message Ring { message Emits { Rung rung = 1; } }";
    bell(&["bells"], declared).expect("one of them alone");
    let refused = MarkupError::FactsOfOneName {
        message: "bell.v1.Bell".to_string(),
        first: "bells.v1.Ring".to_string(),
        second: "chimes.v1.Ring".to_string(),
    };
    let refused = CodegenError::Markup(refused);
    assert_eq!(bell(&["bells", "chimes"], declared).unwrap_err(), refused);
}

/// Why: a command listed where an event belongs is the mistake of who lists it. The
/// refusal names the declaration that holds it, and not the command, which is right.
#[test]
fn test_a_command_among_the_events_of_a_fact_is_the_facts_mistake() {
    let toll = "message Ring { message Emits { Toll toll = 1; } }";
    assert_eq!(
        bell(&["bells"], toll).unwrap_err(),
        misplaced("bell.v1.Bell.Ring", "bell.v1.Toll")
    );
    let tolled = "message Ring { message Emits { Tolled tolled = 1; } }";
    assert_eq!(
        bell(&["bells"], tolled).unwrap_err(),
        misplaced("bell.v1.Bell.Ring", "bell.v1.Tolled")
    );
}

/// Why: a misspelled `Emits` would read as nothing said, or be passed over beside a
/// right one; and a message with no Emits at all says nothing of the events.
#[test]
fn test_the_events_of_a_shared_fact_are_said_by_emits_alone() {
    let stray = "message Ring { message Emit { Rung rung = 1; } }";
    assert_eq!(
        bell(&["bells"], stray).unwrap_err(),
        misplaced("bell.v1.Bell.Ring", "bell.v1.Bell.Ring.Emit")
    );
    let undeclared = CodegenError::Markup(MarkupError::FactEventsUndeclared {
        message: "bell.v1.Bell".to_string(),
        type_name: "bells.v1.Ring".to_string(),
    });
    assert_eq!(bell(&["bells"], "message Ring {}").unwrap_err(), undeclared);
}

/// The words of a package of types alone, which a seat's commands, refusals
/// and events carry.
const WORDS: (&str, &str) = (
    "words/v1/words.proto",
    r#"syntax = "proto3"; package words.v1;
enum Reason { REASON_UNSPECIFIED = 0; REASON_BUSY = 1; }
message Said { string text = 1; }
"#,
);

/// A seat that refuses with the words' `Reason` and records `event`.
fn seat(event: &str) -> String {
    format!(
        r#"syntax = "proto3"; package seat.v1;
import "io/angzarr/v1/options.proto"; import "words/v1/words.proto";
message Seat {{
  option (io.angzarr.v1.component) = {{component_name: "seat" aggregate: {{aggregate: "seat"}}}};
  message Takes {{ Open open = 1; }}
}}
message Open {{
  option (io.angzarr.v1.command) = {{}};
  message Emits {{ {event} opened = 1; }}
  message Refuses {{ Closed closed = 1; }}
}}
message Opened {{}}
message Closed {{ words.v1.Reason why = 1; optional words.v1.Reason then = 2; }}
"#
    )
}

const SEAT_WIRE: &[(&str, &str)] = &[("seat.v1", "crate::wire"), ("words.v1", "::words::wire")];
const SEAT_DOMAIN: &[(&str, &str)] = &[
    ("seat.v1", "crate::domain"),
    ("words.v1", "::words::domain"),
];

/// The seat's layer and the words', the seat's event `event`.
fn seat_layers(event: &str) -> (String, String) {
    let files = &["seat/v1/seat.proto"];
    let set = common::descriptors_of(&[WORDS, (files[0], &seat(event))], files);
    let layers = markup_domain_with(&set, files, SEAT_WIRE, SEAT_DOMAIN).unwrap();
    let of = |package: &str| {
        let layer = layers.iter().find(|g| g.package == package).unwrap();
        squash(&layer.source)
    };
    (of("seat.v1"), of("words.v1"))
}

/// Why: a refusal writes the wire name of each enum it carries into its
/// diagnostic's args. An enum of another package named bare is a type that the
/// layer does not hold, and the application does not compile.
#[test]
fn test_a_refusals_enum_of_another_package_is_named_at_its_packages_layer() {
    let (layer, _) = seat_layers("Opened");
    let arm = "::words::domain::Reason::Busy=>\"BUSY\"";
    assert_eq!(layer.matches(arm).count(), 2, "{layer}");
    assert!(!layer.contains("{Reason::Busy"), "{layer}");
}

/// Why: an aggregate may record an event that another package declares, and its
/// layer, its adapter and the author's own files name each event bare. Its layer
/// has to bring that name in, and the event's own layer has to say how it is
/// written, or neither compiles.
#[test]
fn test_an_event_of_another_package_is_named_in_its_aggregates_layer() {
    let (seat, words) = seat_layers("words.v1.Said");
    assert!(seat.contains("pubuse::words::domain::Said;"), "{seat}");
    let written = "impl::angzarr_embedded::markup::DomainMessageforSaid{";
    assert!(words.contains(written), "{words}");
    assert!(!seat.contains(written), "{seat}");
}

/// Why: a crate's components are often in one of its packages, whose layer is not at
/// `crate::domain` where another package has a layer too: the adapters name what they
/// take bare, so they import that package's layer, or none of them compiles.
#[test]
fn test_the_adapters_of_one_package_import_its_layer_where_it_is() {
    let files = &["buyin/v1/wallet.proto"];
    let set = descriptors(&["buyin/v1/wallet.proto", "buyin/v1/policies.proto"]);
    let domain = &[("buyin.v1", "crate::domain::buyin::v1")];
    let adapters = squash(&adapters_with(&set, files, &[], domain).unwrap());
    assert!(
        adapters.contains("usecrate::domain::buyin::v1::*;"),
        "{adapters}"
    );
}

//! The catalog: what is registered, listed from each component's
//! descriptor; every registration fallible the one way, a refused one
//! listing and keeping nothing.

use crate::toys::Declares as _;
use angzarr_router::policy::PolicyDispatch;
use coded_diagnostic::Diagnostic;

use crate::angzarr_router::cpb::{ProjectRequest, ProjectResponse};
use crate::toys::registry;
use crate::v1::ComponentKind;
use crate::{Misconfigured, Registry, Upcaster};

/// A projector that projects nothing, named `name`.
struct Named(&'static str);

impl angzarr_router::router::ProjectorHandler for Named {
    fn name(&self) -> &str {
        self.0
    }

    async fn dispatch(
        &self,
        _: &ProjectRequest,
    ) -> Result<ProjectResponse, angzarr_router::error::CodedError> {
        Ok(ProjectResponse::default())
    }
}

/// A coordinator elsewhere that is never called.
struct Elsewhere;

impl crate::CoordinatorPort for Elsewhere {
    fn handle(&self, _: crate::v1::CommandBook) -> crate::Coordinated<'_> {
        unreachable!("never called")
    }

    fn record(&self, _: crate::v1::ReferenceBook) -> crate::Coordinated<'_> {
        unreachable!("never called")
    }
}

/// A policy or a projector of a name registered already is refused,
/// named; the first is kept, alone.
#[test]
fn a_policy_or_projector_registered_twice_is_refused() {
    let mut registry = Registry::new();
    registry
        .dispatch_policy(
            PolicyDispatch::new("audit", "y").on_event("x", "x.v1.Noted", |_, _| Ok(vec![])),
        )
        .unwrap()
        .handler_projector(&["x"], Named("view"))
        .unwrap();
    let twice = || Misconfigured::DuplicateComponent {
        component: "audit".to_string(),
    };
    assert_eq!(
        registry
            .dispatch_policy(PolicyDispatch::new("audit", "y").on_event(
                "z",
                "z.v1.Noted",
                |_, _| Ok(vec![])
            ))
            .err(),
        Some(twice())
    );
    assert_eq!(
        registry.handler_projector(&["z"], Named("view")).err(),
        Some(Misconfigured::DuplicateComponent {
            component: "view".to_string()
        })
    );
    assert_eq!(
        registry.catalog().policy_names().collect::<Vec<_>>(),
        ["audit"]
    );
    assert_eq!(
        registry.catalog().projector_names().collect::<Vec<_>>(),
        ["view"]
    );
    assert_eq!(
        (registry.all_policies())
            .filter(|p| p.sources().iter().any(|s| s == "z"))
            .count(),
        0,
        "nothing kept"
    );
    assert_eq!(registry.projectors().len(), 1);
    assert_eq!(twice().code(), "ANGZARR_REASON_DUPLICATE_COMPONENT");
}

/// A projector naming no aggregate it reads is refused under the spec's key
/// (decision 14.55), its name the arg `component`; nothing is kept.
#[test]
fn a_projector_with_no_source_is_refused_under_the_spec_key() {
    let mut registry = Registry::new();
    let refused = registry.handler_projector(&[], Named("no-view")).err();
    assert_eq!(
        refused,
        Some(Misconfigured::NoInputAggregate {
            component: "no-view".to_string(),
            kind: "COMPONENT_KIND_PROJECTOR".to_string(),
        })
    );
    let refused = refused.unwrap();
    assert_eq!(refused.code(), "ANGZARR_REASON_NO_INPUT_AGGREGATE");
    assert_eq!(
        refused.to_string(),
        "ANGZARR_REASON_NO_INPUT_AGGREGATE component=no-view component_kind=COMPONENT_KIND_PROJECTOR"
    );
    assert_eq!(registry.catalog().projector_names().count(), 0);
    assert!(registry.projectors().is_empty());
}

/// An upcaster given for an aggregate not registered is refused, the aggregate
/// named; one for a registered aggregate is its port, ready at once in
/// process.
#[test]
fn an_upcaster_for_an_aggregate_not_registered_is_refused() {
    let mut registry = registry();
    assert_eq!(
        registry
            .upcast_with("nowhere", Upcaster::new("u", "nowhere"))
            .err(),
        Some(Misconfigured::UpcasterUnknownAggregate {
            aggregate: "nowhere".to_string()
        })
    );
    assert_eq!(registry.catalog().upcaster_readiness("nowhere"), None);
    registry
        .upcast_with("account", Upcaster::new("sidecar", "account"))
        .unwrap();
    assert_eq!(
        registry.catalog().upcaster_readiness("account"),
        Some(crate::UpcasterReadiness::Ready)
    );
}

/// A remote aggregate is listed apart from the aggregates handled here, and is
/// no kind here; a policy or projector of its events, refused, keeps
/// nothing, and an aggregate of its name is refused as taken.
#[test]
fn a_remote_aggregate_is_listed_apart_and_keeps_its_readers_out() {
    let mut registry = registry();
    registry.remote("bank", Elsewhere).unwrap();
    let catalog = registry.catalog();
    assert_eq!(catalog.remotes().collect::<Vec<_>>(), ["bank"]);
    assert!(!catalog.aggregates().any(|d| d == "bank"));
    assert_eq!(catalog.kind("bank"), ComponentKind::Unspecified);
    assert_eq!(catalog.component_name("bank"), None);
    assert!(catalog.is_remote("bank") && !catalog.is_here("bank"));
    assert!(catalog.is_here("account") && !catalog.is_remote("account"));

    let remote_source = Some(Misconfigured::RemoteSource {
        aggregate: "bank".to_string(),
        component: "till".to_string(),
    });
    assert_eq!(
        registry
            .dispatch_policy(PolicyDispatch::new("till", "account").on_event(
                "bank",
                "bank.v1.Rang",
                |_, _| Ok(vec![])
            ))
            .err(),
        remote_source
    );
    assert_eq!(
        registry
            .handler_projector(&["account", "bank"], Named("till"))
            .err(),
        remote_source
    );
    assert_eq!(registry.catalog().policy_names().count(), 0);
    assert_eq!(registry.catalog().projector_names().count(), 0);
    assert_eq!(registry.all_policies().count(), 0);
    assert!(registry.projectors().is_empty());
    assert_eq!(
        registry.remote("account", Elsewhere).err(),
        Some(Misconfigured::DuplicateComponent {
            component: "account".to_string()
        })
    );
    assert_eq!(
        registry.remote("bank", Elsewhere).err(),
        Some(Misconfigured::DuplicateComponent {
            component: "bank".to_string()
        })
    );
}

/// Decision 14.65 (the owner's ruling on decision 21 of the 2026-10-31
/// run): every misconfiguration, a Rust registration's or a child's
/// descriptor's, is refused under a spec key, its args exactly the key's.
#[test]
fn every_misconfiguration_is_a_spec_key_with_its_declared_args() {
    use coded_diagnostic::Diagnostic as _;
    let samples = crate::misconfigured_samples();
    let mut keys: Vec<&str> = samples.iter().map(|m| m.code()).collect();
    keys.sort_unstable();
    keys.dedup();
    assert_eq!(
        keys,
        [
            "ANGZARR_REASON_DESCRIPTOR_NOT_ITS_COMPONENT",
            "ANGZARR_REASON_DESCRIPTOR_NO_AGGREGATE",
            "ANGZARR_REASON_DESCRIPTOR_NO_KIND",
            "ANGZARR_REASON_DUPLICATE_COMPONENT",
            "ANGZARR_REASON_MISSING_RULES_VERSION",
            "ANGZARR_REASON_NO_INPUT_AGGREGATE",
            "ANGZARR_REASON_POLICY_NO_OUTPUT_AGGREGATE",
            "ANGZARR_REASON_REMOTE_SOURCE",
            "ANGZARR_REASON_UNDECLARED_OUTPUT",
            "ANGZARR_REASON_UPCASTER_NOT_ITS_COMPONENT",
            "ANGZARR_REASON_UPCASTER_OTHER_AGGREGATE",
            "ANGZARR_REASON_UPCASTER_UNKNOWN_AGGREGATE",
            "ANGZARR_REASON_UPCAST_CHAIN_NOT_CURRENT",
            "ANGZARR_REASON_UPCAST_FROM_CURRENT_TYPE",
            "ANGZARR_REASON_UPCAST_RULE_DUPLICATE",
        ]
    );
    for misconfigured in &samples {
        let declared = angzarr_proto::reason_key_args(misconfigured.code())
            .unwrap_or_else(|| panic!("{} is no spec key", misconfigured.code()));
        let given: Vec<&str> = misconfigured.args().iter().map(|(n, _)| *n).collect();
        for name in &given {
            assert!(declared.contains(name), "{misconfigured:?}: {name}");
        }
    }
}

/// A policy is registered as its descriptor declares it (decision 14.126):
/// listed by name as a policy, and held to its sources, its one output
/// aggregate and what it sends, so its outputs are held to what it
/// declares.
#[test]
fn a_policy_is_registered_with_its_output_aggregate_and_sends() {
    let mut registry = Registry::new();
    registry
        .dispatch_policy(
            PolicyDispatch::new("audit", "y")
                .on_event("x", "x.v1.Noted", |_, _| Ok(vec![]))
                .on_event("w", "w.v1.Noted", |_, _| Ok(vec![]))
                .sending(["y.v1.Note"]),
        )
        .unwrap();
    let listed: Vec<&str> = registry.catalog().policy_names().collect();
    assert_eq!(listed, ["audit"]);
    assert_eq!(registry.kind_of("audit"), Some(ComponentKind::Policy));
    let entry = registry.all_policies().next().expect("one policy");
    assert_eq!(entry.sources(), ["x", "w"]);
    let declared = entry.declared();
    assert_eq!(declared.output_aggregate, "y");
    assert_eq!(declared.sends, ["y.v1.Note"]);
}

/// A policy naming no event reads no aggregate: there is no wildcard
/// (decision 14.53), so it is refused, ANGZARR_REASON_NO_INPUT_AGGREGATE, and
/// nothing is listed.
#[test]
fn a_policy_naming_no_event_has_no_input_aggregate_and_is_refused() {
    let mut registry = Registry::new();
    assert_eq!(
        registry
            .dispatch_policy(PolicyDispatch::new("idle", "y"))
            .err(),
        Some(Misconfigured::NoInputAggregate {
            component: "idle".to_string(),
            kind: ComponentKind::Policy.as_str_name().to_string(),
        })
    );
    assert_eq!(registry.catalog().policy_names().count(), 0);
}

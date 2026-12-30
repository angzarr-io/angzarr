//! The generated layer names only angzarr-embedded's public, documented
//! API: every path into the runtime's crates in the generated domain
//! layers, adapters, registrations and descriptors of the fixtures and the
//! spec's blackjack protos, and in a wiring crate's layer of policies alone,
//! is one of [`ALLOWED`], and none is a `__`
//! item. A hand-written component can name everything generated code
//! does, so generated and hand-written code stay interchangeable.

use crate::common;

use std::collections::BTreeSet;

use angzarr_codegen::{adapters, descriptors_rs, markup_domain_with, policies, register};
use common::*;
use proc_macro2::{TokenStream, TokenTree};

/// Every runtime path the generator emits, and no other, each public and
/// documented: in angzarr-embedded (its root, `markup`) and its diagnostics, and,
/// for a reactor, the service that it implements and what answers it in
/// angzarr-router.
const ALLOWED: &[&str] = &[
    "angzarr_embedded::Accepted",
    "angzarr_embedded::Aggregate",
    "angzarr_embedded::Answer",
    "angzarr_embedded::Any",
    "angzarr_embedded::BoxFuture",
    "angzarr_embedded::CodedError",
    "angzarr_embedded::Deadline",
    "angzarr_embedded::Envelope",
    "angzarr_embedded::GeneratedDescriptors::descriptor",
    "angzarr_embedded::KernelError",
    "angzarr_embedded::Misconfigured",
    "angzarr_embedded::Payload",
    "angzarr_embedded::Payload::into_any",
    "angzarr_embedded::PayloadError",
    "angzarr_embedded::PayloadError::UnknownType",
    "angzarr_embedded::Register",
    "angzarr_embedded::RegisterAs",
    "angzarr_embedded::RegisterAs::register_as",
    "angzarr_embedded::Registry",
    "angzarr_embedded::SendOptions",
    "angzarr_embedded::SendOptions::new",
    "angzarr_embedded::State",
    "angzarr_embedded::SignedDuration",
    "angzarr_embedded::Timestamp",
    "angzarr_embedded::Unwritten",
    "angzarr_embedded::WireError",
    "angzarr_embedded::WireError::Missing",
    "angzarr_embedded::WireError::NotATime",
    "angzarr_embedded::WireError::UnknownEnum",
    "angzarr_embedded::WireTime::of",
    "angzarr_embedded::WireTime::time",
    "angzarr_embedded::angzarr_router::caused_by",
    "angzarr_embedded::angzarr_router::cpb::HandleRefusalResponse",
    "angzarr_embedded::angzarr_router::cpb::ReactorRefusal",
    "angzarr_embedded::angzarr_router::cpb::ReactorResponse",
    "angzarr_embedded::angzarr_router::cpb::ReactorService",
    "angzarr_embedded::angzarr_router::cpb::ReactorTrigger",
    "angzarr_embedded::angzarr_router::cpb::ReactorVerdict::Deliver",
    "angzarr_embedded::angzarr_router::cpb::ReactorVerdict::Skip",
    "angzarr_embedded::angzarr_router::cpb::VerdictRequest",
    "angzarr_embedded::angzarr_router::cpb::VerdictResponse",
    "angzarr_embedded::angzarr_router::cpb::verdict_request::Cause::Refusal",
    "angzarr_embedded::angzarr_router::cpb::verdict_request::Cause::Trigger",
    "angzarr_embedded::angzarr_router::error::map_handler_error",
    "angzarr_embedded::angzarr_router::policy::fact",
    "angzarr_embedded::coded_diagnostic::Arg",
    "angzarr_embedded::coded_diagnostic::Arg::from",
    "angzarr_embedded::coded_diagnostic::Diagnostic",
    "angzarr_embedded::coded_diagnostic::Diagnostic::args",
    "angzarr_embedded::coded_diagnostic::Diagnostic::code",
    "angzarr_embedded::coded_diagnostic::display",
    "angzarr_embedded::ids::UuidError",
    "angzarr_embedded::markup::ByField",
    "angzarr_embedded::markup::ByRoot",
    "angzarr_embedded::markup::Compensation",
    "angzarr_embedded::markup::IdFor",
    "angzarr_embedded::markup::NamedByField",
    "angzarr_embedded::markup::NamedByRoot",
    "angzarr_embedded::markup::Takes",
    "angzarr_embedded::markup::AggregateDispatch",
    "angzarr_embedded::markup::AggregateRoot",
    "angzarr_embedded::markup::AsyncProjector",
    "angzarr_embedded::markup::Bug",
    "angzarr_embedded::markup::Bug::coded",
    "angzarr_embedded::markup::Bug::from",
    "angzarr_embedded::markup::Bug::retryable",
    "angzarr_embedded::markup::Bug::unimplemented",
    "angzarr_embedded::markup::Call",
    "angzarr_embedded::markup::Client",
    "angzarr_embedded::markup::CommandContext",
    "angzarr_embedded::markup::CommandTarget",
    "angzarr_embedded::markup::Commands",
    "angzarr_embedded::markup::Context",
    "angzarr_embedded::markup::Continuation",
    "angzarr_embedded::markup::Continuation::new",
    "angzarr_embedded::markup::Decides",
    "angzarr_embedded::markup::DomainMessage",
    "angzarr_embedded::markup::Emit",
    "angzarr_embedded::markup::Ended",
    "angzarr_embedded::markup::Ended::of",
    "angzarr_embedded::markup::EventSource",
    "angzarr_embedded::markup::FactCall",
    "angzarr_embedded::markup::FactEmit",
    "angzarr_embedded::markup::Failed",
    "angzarr_embedded::markup::HandIn",
    "angzarr_embedded::markup::Filled",
    "angzarr_embedded::markup::Filled::filled",
    "angzarr_embedded::markup::Ingests",
    "angzarr_embedded::markup::IntoBug",
    "angzarr_embedded::markup::IntoBug::into_bug",
    "angzarr_embedded::markup::Output",
    "angzarr_embedded::markup::Outputs",
    "angzarr_embedded::markup::Outputs::send",
    "angzarr_embedded::markup::PageContext",
    "angzarr_embedded::markup::Policy",
    "angzarr_embedded::markup::PolicyContext",
    "angzarr_embedded::markup::Projecting",
    "angzarr_embedded::markup::ProjectionContext",
    "angzarr_embedded::markup::ReactorContext",
    "angzarr_embedded::markup::ReactorContext::from",
    "angzarr_embedded::markup::Named",
    "angzarr_embedded::markup::Received",
    "angzarr_embedded::markup::Refusals",
    "angzarr_embedded::markup::Refused",
    "angzarr_embedded::markup::Report",
    "angzarr_embedded::markup::Report::of",
    "angzarr_embedded::markup::Resolved",
    "angzarr_embedded::markup::RetryableStatus",
    "angzarr_embedded::markup::RootError",
    "angzarr_embedded::markup::Rooted",
    "angzarr_embedded::markup::Routed",
    "angzarr_embedded::markup::Sendable",
    "angzarr_embedded::markup::Sends",
    "angzarr_embedded::markup::SharedFact",
    "angzarr_embedded::markup::Snapshots",
    "angzarr_embedded::markup::TypedRefusal",
    "angzarr_embedded::markup::TypedRefusal::of",
    "angzarr_embedded::markup::Unrefusable",
    "angzarr_embedded::markup::Unrooted",
    "angzarr_embedded::markup::Unsendable",
    "angzarr_embedded::markup::Verdict",
    "angzarr_embedded::markup::Window",
    "angzarr_embedded::markup::WindowOf",
    "angzarr_embedded::markup::decode_message",
    "angzarr_embedded::markup::fold",
    "angzarr_embedded::markup::natural_root",
    "angzarr_embedded::markup::pack_message",
    "angzarr_embedded::markup::policy_answer",
    "angzarr_embedded::markup::projecting",
    "angzarr_embedded::markup::required",
    "angzarr_embedded::markup::restore_wire",
    "angzarr_embedded::markup::run_command",
    "angzarr_embedded::markup::run_fact",
    "angzarr_embedded::markup::sent",
    "angzarr_embedded::markup::snapshot_wire",
    "angzarr_embedded::markup::type_url_of",
    "angzarr_embedded::markup::uuid_root",
    "angzarr_embedded::markup::windowed",
    "angzarr_embedded::pack",
    "angzarr_embedded::v1::ComponentDescriptor",
    "angzarr_embedded::v1::Cover",
    "angzarr_embedded::v1::DeleteStreamRequest",
    "angzarr_embedded::v1::DeliveryOutcome",
    "angzarr_embedded::v1::Sequence",
    "angzarr_embedded::v1::StreamEnded",
    "angzarr_embedded::v1::Uuid",
    "angzarr_embedded::v1::Uuid::from",
    "angzarr_embedded::unwritten",
];

/// Every path into a crate named `angzarr_embedded*` in `tokens`, a `use`
/// group's members each its own path.
fn runtime_paths(tokens: TokenStream, out: &mut BTreeSet<String>) {
    let trees: Vec<TokenTree> = tokens.into_iter().collect();
    let mut i = 0;
    while i < trees.len() {
        if let TokenTree::Ident(id) = &trees[i]
            && id.to_string().starts_with("angzarr_embedded")
        {
            let mut path = id.to_string();
            i = follow(&trees, i + 1, &mut path, out);
            continue;
        }
        if let TokenTree::Group(group) = &trees[i] {
            runtime_paths(group.stream(), out);
        }
        i += 1;
    }
}

/// `path` extended by the `::segment`s from `i`, a trailing `::{..}`
/// group expanded: each full path into `out`. The index after it.
fn follow(
    trees: &[TokenTree],
    mut i: usize,
    path: &mut String,
    out: &mut BTreeSet<String>,
) -> usize {
    loop {
        let colons = matches!(
            (trees.get(i), trees.get(i + 1)),
            (Some(TokenTree::Punct(a)), Some(TokenTree::Punct(b))) if a.as_char() == ':' && b.as_char() == ':'
        );
        if !colons {
            out.insert(path.clone());
            return i;
        }
        match trees.get(i + 2) {
            Some(TokenTree::Ident(segment)) => {
                path.push_str(&format!("::{segment}"));
                i += 3;
            }
            Some(TokenTree::Group(group)) => {
                let members: Vec<TokenTree> = group.stream().into_iter().collect();
                let mut j = 0;
                while j < members.len() {
                    if let TokenTree::Ident(id) = &members[j] {
                        let mut member = format!("{path}::{id}");
                        j = follow(&members, j + 1, &mut member, out);
                    } else {
                        j += 1;
                    }
                }
                return i + 3;
            }
            _ => {
                out.insert(path.clone());
                return i + 2;
            }
        }
    }
}

fn generated(files: &[&str], wire: &[(&str, &str)], remote: &[&str]) -> Vec<String> {
    generated_with(files, wire, &[], remote)
}

fn generated_with(
    files: &[&str],
    wire: &[(&str, &str)],
    aggregate: &[(&str, &str)],
    remote: &[&str],
) -> Vec<String> {
    let set = descriptors(files);
    let mut sources: Vec<String> = markup_domain_with(&set, files, wire, aggregate)
        .unwrap()
        .into_iter()
        .map(|g| g.source)
        .collect();
    sources.push(adapters(&set, files, remote).unwrap());
    sources.push(register(&set, files, remote, "1.0.0").unwrap());
    sources.push(descriptors_rs(&set, files, remote, "1").unwrap());
    sources
}

/// A wiring crate's layer, adapters and registration (decision 14.153).
fn wiring() -> Vec<String> {
    const WIRING: &[&str] = &[
        "wiring/approvals/v1/approvals.proto",
        "wiring/scheduler/v1/scheduler.proto",
        "wiring/policies/v1/policies.proto",
    ];
    let domain = [
        ("wiring.approvals.v1", "::wa::domain"),
        ("wiring.scheduler.v1", "::ws::domain"),
    ];
    let layer = policies(&descriptors(WIRING), WIRING, &domain, &[], "1.0.0").unwrap();
    vec![layer.domain, layer.adapters, layer.register]
}

#[test]
fn test_generated_code_names_only_the_runtimes_public_api() {
    let mut found = BTreeSet::new();
    for source in [
        generated(BUYIN, &[("buyin.v1", "crate::wire")], &[]),
        generated(
            &["kinds/v1/kinds.proto"],
            &[("kinds.v1", "crate::wire")],
            &[],
        ),
        generated(
            BLACKJACK,
            &[("io.angzarr.examples.v1", "crate::wire")],
            &["player"],
        ),
        generated_with(
            &["handled/notes/v1/notes.proto", "handled/v1/handled.proto"],
            &[
                ("handled.notes.v1", "crate::wire::notes"),
                ("handled.v1", "crate::wire"),
            ],
            &[
                ("handled.notes.v1", "crate::domain::notes"),
                ("handled.v1", "crate::domain"),
            ],
            &[],
        ),
        generated_with(
            &[
                "shapes/common/v1/common.proto",
                "shapes/catalog/v1/catalog.proto",
                "shapes/order/v1/order.proto",
            ],
            &[
                ("shapes.common.v1", "crate::wire::common"),
                ("shapes.catalog.v1", "crate::wire::catalog"),
                ("shapes.order.v1", "crate::wire::order"),
            ],
            &[
                ("shapes.common.v1", "crate::domain::common"),
                ("shapes.catalog.v1", "crate::domain::catalog"),
                ("shapes.order.v1", "crate::domain::order"),
            ],
            &[],
        ),
        generated(
            &["addressed/v1/addressed.proto"],
            &[("addressed.v1", "crate::wire")],
            &[],
        ),
        generated(
            &["window/v1/window.proto"],
            &[("window.v1", "crate::wire")],
            &[],
        ),
        generated(
            &["rooted/v1/rooted.proto"],
            &[("rooted.v1", "crate::wire")],
            &[],
        ),
        generated(
            &["booking/v1/booking.proto"],
            &[("booking.v1", "crate::wire")],
            &[],
        ),
        wiring(),
    ]
    .concat()
    {
        let tokens: TokenStream = source.parse().expect("generated source tokenizes");
        runtime_paths(tokens, &mut found);
    }
    let private: Vec<&String> = found
        .iter()
        .filter(|p| p.split("::").any(|s| s.starts_with("__")))
        .collect();
    assert!(private.is_empty(), "private runtime items: {private:?}");
    let unknown: Vec<&String> = found
        .iter()
        .filter(|p| !ALLOWED.contains(&p.as_str()))
        .collect();
    assert!(
        unknown.is_empty(),
        "runtime paths outside the allowlist: {unknown:?}"
    );
    // Each path listed is one that generated code names, so the walk sees what it
    // is checking, and a path that goes leaves the list.
    let unused: Vec<&&str> = ALLOWED.iter().filter(|p| !found.contains(**p)).collect();
    assert!(unused.is_empty(), "allowed and never named: {unused:?}");
}

#[test]
fn test_the_walk_finds_each_path_and_each_use_groups_member() {
    let mut found = BTreeSet::new();
    let tokens: TokenStream = "use ::angzarr_embedded::markup::{Emit, Record}; \
         fn f() { ::angzarr_embedded::markup::__pack(x); }"
        .parse()
        .unwrap();
    runtime_paths(tokens, &mut found);
    assert_eq!(
        found.into_iter().collect::<Vec<_>>(),
        [
            "angzarr_embedded::markup::Emit",
            "angzarr_embedded::markup::Record",
            "angzarr_embedded::markup::__pack",
        ]
    );
}

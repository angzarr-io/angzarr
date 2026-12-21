//! Typed refusals (decision 14.50): a refusal's diagnostic key from its
//! full name and its `Reason`, its args the fields that are set, and a
//! command refusing several types. The fixture is
//! `kinds/v1/kinds.proto`, one refusal per field kind; the generated layer
//! is pinned by golden files, which `angzarr-build-kinds-app`
//! type-checks and runs against angzarr-embedded.

use crate::common;

use angzarr_codegen::{CodegenError, ProtoError, adapters, markup_domain, refusal_key, scaffold};
use common::*;

const KINDS: &str = "kinds/v1/kinds.proto";
const GOLDEN: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/tests/golden");

/// `actual` is the golden file at `path` (rewritten under `ANGZARR_BLESS`).
fn golden(path: &str, actual: &str) {
    let path = format!("{GOLDEN}/{path}");
    if std::env::var_os("ANGZARR_BLESS").is_some() {
        crate::common::write(&path, actual).unwrap();
        return;
    }
    let expected = crate::common::read_to_string(&path).unwrap_or_else(|_| panic!("no {path}"));
    assert_eq!(actual, expected, "{path}");
}

fn kinds_domain() -> String {
    let generated = markup_domain(
        &descriptors(&[KINDS]),
        &[KINDS],
        &[("kinds.v1", "crate::wire")],
    )
    .unwrap();
    let [one] = generated.as_slice() else {
        panic!("one package expected");
    };
    one.source.clone()
}

#[test]
fn test_the_kinds_domain_layer_matches_the_golden_file() {
    golden("kinds.domain.rs", &kinds_domain());
}

#[test]
fn test_the_kinds_adapters_match_the_golden_file() {
    let source = adapters(&descriptors(&[KINDS]), &[KINDS], &[]).unwrap();
    golden("kinds.adapters.rs", &source);
}

/// A policy's generated descriptor declares what its declaration's
/// `sends` lists (decision 14.126), so the embedded runtime holds its
/// outputs to it; its adapter names its source and target alone, by their
/// domain layers' event and output choices.
#[test]
fn test_a_policys_adapter_declares_its_sends() {
    let source = adapters(&descriptors(&[KINDS]), &[KINDS], &[]).unwrap();
    let declaration = squash("type Sources = LedgerEvent; type Target = AuditOutput;");
    assert!(squash(&source).contains(&declaration), "{source}");
    let Some(angzarr_proto::v1::component_descriptor::Kind::Policy(policy)) =
        described(&[KINDS], "policy-ledger-audit").kind
    else {
        panic!("policy-ledger-audit is a policy");
    };
    // Its source's fact too: what its refusal callback answers back to the
    // ledger (decision 14.140).
    assert_eq!(policy.sends, ["kinds.v1.RunAudit", "kinds.v1.Arrived"]);
    assert_eq!(policy.output_aggregate, "audit");
}

#[test]
fn test_the_kinds_scaffold_matches_the_golden_files() {
    for file in scaffold(&descriptors(&[KINDS]), &[KINDS])
        .unwrap()
        .iter()
        .filter(|f| f.owner == angzarr_codegen::Owner::User)
    {
        golden(&format!("rust/kinds/{}", file.path), &file.source);
    }
}

#[test]
fn test_a_refusal_key_is_its_full_name_then_its_reason_in_kebab_case() {
    assert_eq!(
        refusal_key("refusals.v1.BetRefused", Some("ALREADY_BET")),
        "refusals-v1-betrefused-already-bet"
    );
    assert_eq!(
        refusal_key("io.angzarr.examples.v1.SeatNotConfirmable", None),
        "io-angzarr-examples-v1-seatnotconfirmable"
    );
}

#[test]
fn test_a_command_refusing_several_types_refuses_with_their_choice() {
    let interface = kinds_domain();
    assert!(
        interface.contains(
            "fn post(&self, cmd: &Post, ctx: &Context) -> Result<PostEmits<Self>, Failed<PostRefuses>>;"
        ),
        "{interface}"
    );
    let adapters = adapters(&descriptors(&[KINDS]), &[KINDS], &[]).unwrap();
    assert!(
        squash(&adapters).contains("ctx:&Context)->Result<Emit<Self>,Failed<PostRefuses>>"),
        "{adapters}"
    );
}

/// Why: a choice of refusals as large as its largest refusal message makes
/// every handler's `Result<_, Failed<Choice>>` trip clippy's
/// `result_large_err` once one refusal grows. The owner's ruling
/// (2026-12-14): every variant boxes its refusal, and is still built from
/// the bare refusal (`From`), packed and shown as the refusal it holds.
#[test]
fn test_a_choice_of_refusals_boxes_every_refusal() {
    let flat = squash(&kinds_domain());
    let choice = "pubenumPostRefuses{\
                  PostRefused(::std::boxed::Box<PostRefused>),\
                  Unreasoned(::std::boxed::Box<Unreasoned>),\
                  Listed(::std::boxed::Box<Listed>),\
                  Elsewhere(::std::boxed::Box<Elsewhere>),\
                  Mislabeled(::std::boxed::Box<Mislabeled>),\
                  }";
    assert!(flat.contains(&squash(choice)), "{flat}");
    for built in [
        "PostRefuses::Listed(::std::boxed::Box::new(refusal))",
        "PostRefuses::Listed(refusal)=>{::angzarr_embedded::markup::TypedRefusal::of(&*refusal)",
        "PostRefuses::Listed(refusal)=>{::angzarr_embedded::coded_diagnostic::Diagnostic::code(&**refusal)",
    ] {
        assert!(flat.contains(built), "{built}:\n{flat}");
    }
}

#[test]
fn test_markup_domain_refuses_a_type_named_as_a_refusal_choice() {
    const FILE: &str = "bad/v1/refusal_choice.proto";
    assert_eq!(
        markup_domain(&descriptors(&[FILE]), &[FILE], &[("bad.v1", "crate::wire")])
            .expect_err("refused"),
        CodegenError::Proto(ProtoError::RefusalChoiceName {
            message: "bad.v1.BookRefuses".to_string(),
            name: "BookRefuses".to_string(),
            command: "bad.v1.Book".to_string(),
        })
    );
}

#[test]
fn test_a_command_refusing_one_type_has_no_choice_to_collide_with() {
    const FILE: &str = "lone/v1/lone.proto";
    let generated = markup_domain(
        &descriptors(&[FILE]),
        &[FILE],
        &[("lone.v1", "crate::wire")],
    )
    .unwrap();
    assert!(generated[0].source.contains("pub struct BookRefuses"));
}

/// A refusal is an OK answer, its body the refusal (decision 14.95, the
/// owner's ruling A13): the domain layer gives a refusal message no status
/// and the adapter refuses with what the handler returned, as it returned
/// it, for one refusal type and for several: the kernel packs it.
#[test]
fn test_a_refusal_carries_no_status() {
    let domain = kinds_domain();
    let flat = domain.split_whitespace().collect::<String>();
    for absent in ["REFUSAL_STATUS", "with_declared_status", "pubtraitRefusal"] {
        assert!(!flat.contains(absent), "{absent}:\n{domain}");
    }
    // The kernel packs whichever refusal the choice holds.
    assert!(
        flat.contains(
            "impl::core::convert::From<PostRefuses>for::angzarr_embedded::markup::TypedRefusal"
        ),
        "{domain}"
    );
    let adapters = adapters(&descriptors(&[KINDS]), &[KINDS], &[]).unwrap();
    let flat = adapters.split_whitespace().collect::<String>();
    for refused in [".map(Self::post_emits)}", ".map(Self::batch_emits)}"] {
        assert!(flat.contains(refused), "{refused}:\n{adapters}");
    }
    assert!(!flat.contains("with_declared_status"), "{adapters}");
}

/// A domain type taking the name the domain layer gives a component's
/// interface (its trait), or its facts' choice, is refused, naming it; an
/// aggregate taking no fact has no choice, and leaves the name free (item S).
#[test]
fn test_markup_domain_refuses_a_type_named_as_an_interface_or_a_fact_choice() {
    for (file, message, name, component) in [
        (
            "bad/v1/interface_name.proto",
            "bad.v1.Shelf",
            "Shelf",
            "bad.v1.ShelfState",
        ),
        (
            "bad/v1/fact_choice_name.proto",
            "bad.v1.BinFact",
            "BinFact",
            "bad.v1.BinState",
        ),
    ] {
        assert_eq!(
            markup_domain(&descriptors(&[file]), &[file], &[("bad.v1", "crate::wire")])
                .expect_err("refused"),
            CodegenError::Proto(ProtoError::InterfaceName {
                message: message.to_string(),
                name: name.to_string(),
                component: component.to_string(),
            }),
            "{file}"
        );
    }
    const FREE: &str = "bad/v1/no_fact_choice.proto";
    let layer = markup_domain(&descriptors(&[FREE]), &[FREE], &[("bad.v1", "crate::wire")])
        .expect("no choice of facts, no clash");
    assert!(
        !layer[0].source.contains("enum CrateFact"),
        "{}",
        layer[0].source
    );
}

/// A state not ending in `State` keeps its name, so its component's
/// interface, named for it less that suffix (Scheme A), would take the
/// same name: refused, naming the state and the name to give it, rather
/// than renamed silently.
#[test]
fn test_markup_domain_refuses_a_state_not_named_as_one() {
    const FILE: &str = "bad/v1/state_name.proto";
    assert_eq!(
        markup_domain(&descriptors(&[FILE]), &[FILE], &[("bad.v1", "crate::wire")])
            .expect_err("refused"),
        CodegenError::Proto(ProtoError::StateName {
            message: "bad.v1.Drawer".to_string(),
            name: "DrawerState".to_string(),
        }),
    );
}

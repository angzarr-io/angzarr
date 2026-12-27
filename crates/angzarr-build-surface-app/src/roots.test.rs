//! A (root) field on the generated surface (decision 14.150; the owner's
//! ruling R9): the wallet's Hold names its wallet in a UUID field marked
//! (root). The generator types it as rooted and its descriptor names the
//! field; the policy sends it with no root, and it lands on the wallet the
//! field names; the kernel refuses one addressed to another wallet before
//! the wallet's code runs. Each proves on generated code what the spec's
//! root-field scenarios state.

use angzarr_embedded::GeneratedDescriptors as _;
use angzarr_embedded::v1::component_descriptor::Kind;
use angzarr_embedded::v1::{AngzarrReason, Cover, RootField, RootKind, Uuid};
use angzarr_embedded::{Answer, Failure, KernelError};
use std::sync::Arc;

use crate::adapters;
use crate::domain::surface::v1::*;
use crate::fixtures::*;

/// A wallet other than the fixtures' [`root`].
fn other() -> Uuid {
    Uuid::from_bytes([0x0d; 16])
}

/// The wallet stream at `wallet`.
fn wallet(wallet: Uuid) -> Cover {
    Cover {
        aggregate: "wallet".to_string(),
        root: Some(wallet),
        edition: None,
    }
}

/// C-1103: the wallet's descriptor names Hold's root field by its number
/// and kind, as the business-blind kernel reads it; a command marking
/// none has no root field.
#[test]
fn the_descriptor_names_the_hold_s_root_field() {
    let descriptor = crate::descriptors::DESCRIPTORS
        .descriptor("wallet")
        .unwrap();
    let Some(Kind::Aggregate(aggregate)) = descriptor.kind else {
        panic!("an aggregate's descriptor, not {:?}", descriptor.kind);
    };
    let root_of = |name: &str| {
        let command = aggregate.commands.iter().find(|c| c.type_name == name);
        command.expect("declared").root
    };
    assert_eq!(
        root_of("surface.v1.Hold"),
        Some(RootField {
            number: 2,
            kind: RootKind::Uuid as i32,
        })
    );
    assert_eq!(root_of("surface.v1.Open"), None);
}

/// C-1104: the policy sends Hold with no root, and the hold lands on the
/// wallet its field names, here not the fixtures' wallet.
#[test]
fn the_policy_s_hold_lands_on_the_wallet_its_field_names() {
    let mut registry = angzarr_embedded::Registry::new();
    crate::register(&mut registry).unwrap();
    let registry = Arc::new(registry);
    let store = Mem::new();
    accept::<adapters::Wallet>(&store, &registry, 1, any(Open { bonus: 10 }), other()).unwrap();
    let start = StartBuyIn {
        wallet: other().value.to_vec(),
        cents: 6,
    };
    let buy_in = Uuid::from_bytes([0x0e; 16]);
    accept::<adapters::BuyIn>(&store, &registry, 2, any(start), buy_in).unwrap();
    let last = pages(&store, &wallet(other())).unwrap().pop().unwrap();
    let recorded = angzarr_embedded::angzarr_router::page_event(&last).cloned();
    assert_eq!(recorded, Some(any(Held { cents: 6 })));
    assert_eq!(pages(&store, &wallet(root())), None, "no other wallet");
}

/// C-1105: a Hold sent to a wallet other than the one its field names is
/// malformed, INVALID_ARGUMENT NOT_ITS_STREAM, before the wallet's code
/// runs: nothing is appended to either wallet.
#[test]
fn a_hold_sent_to_another_wallet_is_not_its_stream() {
    let registry = Arc::new(registry());
    let store = Mem::new();
    accept::<adapters::Wallet>(&store, &registry, 1, any(Open { bonus: 10 }), root()).unwrap();
    let hold = Hold {
        cents: 1,
        wallet: other(),
    };
    let mut book = send("wallet", 2, any(hold), None);
    book.cover.as_mut().unwrap().root = Some(root());
    let failure =
        handle::<adapters::Wallet>(&store, &registry, 2, book).expect_err("another wallet's hold");
    let Failure::Kernel(KernelError::Router(coded)) = &failure else {
        panic!("a coded kernel failure, not {failure:?}");
    };
    assert_eq!(coded.key, AngzarrReason::NotItsStream.as_str_name());
    assert_eq!(
        pages(&store, &wallet(root())).unwrap().len(),
        2,
        "opened only"
    );
    assert_eq!(pages(&store, &wallet(other())), None);
}

/// Why: a Hold sent inside the program is checked by the stream that it says it
/// is for, and is not encoded for that; one that names no wallet says nothing,
/// and a command marking no root field neither.
#[test]
fn a_hold_says_which_wallet_it_is_for() {
    use angzarr_embedded::markup::DomainMessage as _;
    let hold = |wallet| Hold { cents: 3, wallet };
    assert_eq!(hold(other()).its_root(), Some(("wallet", other())));
    assert_eq!(hold(Uuid::default()).its_root(), None);
    assert_eq!(Open { bonus: 10 }.its_root(), None);
}

/// C-1106: a Hold sent to the wallet its field names is handled as any
/// command: the wallet decides it.
#[test]
fn a_hold_sent_to_its_own_wallet_is_handled() {
    let registry = Arc::new(registry());
    let store = Mem::new();
    accept::<adapters::Wallet>(&store, &registry, 1, any(Open { bonus: 10 }), root()).unwrap();
    let hold = Hold {
        cents: 3,
        wallet: root(),
    };
    let mut book = send("wallet", 2, any(hold), None);
    book.cover.as_mut().unwrap().root = Some(root());
    let answer = handle::<adapters::Wallet>(&store, &registry, 2, book);
    assert!(matches!(answer, Ok(Answer::Accepted(_))), "{answer:?}");
    let last = pages(&store, &wallet(root())).unwrap().pop().unwrap();
    let recorded = angzarr_embedded::angzarr_router::page_event(&last).cloned();
    assert_eq!(recorded, Some(any(Held { cents: 3 })));
}

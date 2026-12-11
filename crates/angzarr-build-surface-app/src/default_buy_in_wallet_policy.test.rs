//! The policy's one refusal callback on the generated surface: its
//! interface method called on the implementation, and a refused hold
//! flowing back to the buy-in through the generated registration.

use angzarr_embedded::angzarr_router::cpb::Output;
use angzarr_embedded::angzarr_router::policy::fact;
use angzarr_embedded::coded_diagnostic::Diagnostic as _;
use angzarr_embedded::v1::{
    CommandBook, CommandPage, Cover, EventMeta, EventRef, Produced, Sequence, Uuid, command_page,
};
use angzarr_embedded::{Answer, Any, MemoryDeadLetters, Registry};

use super::*;
use crate::adapters;
use crate::fixtures::*;

/// The buy-in stream whose BuyInStarted set the hold off.
fn trigger() -> EventRef {
    EventRef {
        stream: Some(Cover {
            aggregate: "buyin".to_string(),
            root: Some(Uuid::from_bytes([0x0c; 16])),
            edition: None,
        }),
        sequence: Some(Sequence::at(0)),
    }
}

/// The id the refused hold's book carries.
fn hold_id() -> Uuid {
    Uuid::from_bytes([0x09; 16])
}

/// The refusal of a hold for `cents` the policy sent, refused with
/// `refusal`, as its refusal callback is handed it.
fn hold_refused(cents: i64, refusal: Any) -> Refused {
    let command = CommandBook {
        cover: Some(Cover {
            aggregate: "wallet".to_string(),
            root: Some(root()),
            edition: None,
        }),
        page: Some(CommandPage {
            payload: Some(any(Hold {
                cents,
                wallet: root(),
            })),
            provenance: Some(command_page::Provenance::Produced(Produced {
                causation: Some(trigger()),
                component: "policy-buyin-wallet".to_string(),
                depth: 1,
            })),
            command_id: Some(hold_id()),
            correlation_id: Some(Uuid::from_bytes([0x0c; 16])),
        }),
    };
    Refused::new(command, refusal, trigger(), EventMeta::default())
}

/// The callback's answer to `refused`, its command and refusal read as
/// the generated choices the policy declares, as the outputs it sends.
fn answer(refused: &Refused) -> Result<Vec<Output>, Bug> {
    let (command, refusal) = BuyInWalletPolicyRefusal::read(refused)?;
    let outputs = DefaultBuyInWalletPolicy.refused(command, refusal, refused)?;
    Ok(outputs.into_outputs().expect("every root derived"))
}

/// The buy-in's `HoldLost` of `short`, sent back to the trigger's buy-in.
fn lost(short: i64) -> Vec<Output> {
    let buy_in = Uuid::from_bytes([0x0c; 16]);
    vec![fact(Some(buy_in), any(HoldLost { short }))]
}

/// The refusal callback is handed the refused command and its typed
/// refusal, each as the generated choice the policy declares, read from
/// the answer, and answers outputs (decision 14.140): here the source's
/// own fact, the buy-in's `HoldLost`, sent to the trigger's buy-in, which
/// its sends lists; run by the generated registration, a hold the wallet
/// refuses comes back to the buy-in as that fact, which it records.
#[test]
fn the_refused_callback_answers_the_sources_own_fact() {
    let refused = hold_refused(30, any(InsufficientFunds { short: 20 }));
    assert_eq!(
        BuyInWalletPolicyRefusal::read(&refused),
        Ok((
            BuyInWalletPolicyCommand::Hold(Hold {
                cents: 30,
                wallet: root(),
            }),
            BuyInWalletPolicyRefusal::InsufficientFunds(InsufficientFunds { short: 20 }),
        ))
    );
    assert_eq!(answer(&refused), Ok(lost(20)));

    let mut registry = Registry::new();
    crate::register(&mut registry).unwrap();
    let store = Mem::new();
    accept::<adapters::Wallet>(&store, &registry, 1, any(Open { bonus: 10 }), root()).unwrap();
    let buy_in = Uuid::from_bytes([0x0c; 16]);
    let start = StartBuyIn {
        wallet: root().value.to_vec(),
        cents: 30,
    };
    let mut book = send("buyin", 2, any(start), Some(buy_in.clone()));
    book.cover.as_mut().unwrap().root = Some(buy_in.clone());
    let log = MemoryDeadLetters::new();
    let started = handle::<adapters::BuyIn>(&store, &registry, &log, 2, book);
    assert!(matches!(started, Ok(Answer::Accepted(_))), "{started:?}");
    let cover = Cover {
        aggregate: "buyin".to_string(),
        root: Some(buy_in),
        edition: None,
    };
    let last = pages(&store, &cover).unwrap().pop().unwrap();
    let recorded = angzarr_embedded::angzarr_router::page_event(&last).cloned();
    assert_eq!(recorded, Some(any(BuyInFailed { short: 20 })));
}

/// The callback answers outputs over what its sends lists: a refusal it
/// has an answer for is answered; one it has none for is its error, a
/// `Bug`, as there is no declining.
#[test]
fn a_callback_answers_or_fails() {
    let funds = hold_refused(30, any(InsufficientFunds { short: 20 }));
    assert_eq!(answer(&funds), Ok(lost(20)));
    let closed = hold_refused(30, any(WalletClosed {}));
    let error = answer(&closed).expect_err("a refusal it has no fact for");
    assert_eq!(error.code(), "surface-untranslated");
}

/// The callback's `Bug` is its answer: its code and args, the refused
/// command named from the book it was handed.
#[test]
fn the_callbacks_bug_carries_its_code_and_args() {
    let refused = hold_refused(
        30,
        any(InsufficientFunds {
            short: IMPOSSIBLE_SHORT,
        }),
    );
    let error = answer(&refused).expect_err("the callback failed");
    assert_eq!(error.code(), "surface-impossible-short");
    assert_eq!(
        error.args,
        [
            ("short", IMPOSSIBLE_SHORT.to_string()),
            ("command", hold_id().to_string()),
        ]
    );
}

/// A second implementation of the policy, beside the first: it holds half
/// the stake. It writes no `Sends` impl: its reaction's `Outputs` carry the
/// domain layer's `BuyInWalletPolicySends`, which sends exactly what the
/// proto's `sends` declares.
struct HalfHold;

impl BuyInWalletPolicy for HalfHold {
    fn buy_in_started(
        &self,
        event: &BuyInStarted,
        _ctx: &PolicyContext,
    ) -> Result<Outputs<BuyInWalletPolicySends>, Bug> {
        let wallet = Uuid {
            value: event.wallet.clone().into(),
        };
        let cents = event.cents / 2;
        Ok(Outputs::new().send(Hold { cents, wallet }))
    }

    fn refused(
        &self,
        _command: BuyInWalletPolicyCommand,
        _refusal: BuyInWalletPolicyRefusal,
        _ctx: &Refused,
    ) -> Result<Outputs<BuyInWalletPolicyRefusalSends>, Bug> {
        Err(Bug::new("surface-half-hold-refused"))
    }
}

/// Every implementation of a policy sends what its proto declares (the
/// sends marker is generated per policy, not per implementation): a second
/// implementation, registered by the generated function in the first's
/// place, sends the declared Hold with no impl of its own, and the wallet
/// records the hold it decided.
#[test]
fn a_second_implementation_sends_what_the_proto_declares() {
    let mut registry = Registry::new();
    crate::register_wallet(&mut registry, crate::default_wallet::DefaultWallet::default).unwrap();
    crate::register_buy_in(&mut registry, crate::default_buy_in::DefaultBuyIn::default).unwrap();
    crate::register_buy_in_wallet_policy(&mut registry, HalfHold).unwrap();
    let store = Mem::new();
    accept::<adapters::Wallet>(&store, &registry, 1, any(Open { bonus: 10 }), root()).unwrap();
    let buy_in = Uuid::from_bytes([0x0c; 16]);
    let start = StartBuyIn {
        wallet: root().value.to_vec(),
        cents: 8,
    };
    accept::<adapters::BuyIn>(&store, &registry, 2, any(start), buy_in).unwrap();
    let wallet = Cover {
        aggregate: "wallet".to_string(),
        root: Some(root()),
        edition: None,
    };
    let last = pages(&store, &wallet).unwrap().pop().unwrap();
    let recorded = angzarr_embedded::angzarr_router::page_event(&last).cloned();
    assert_eq!(recorded, Some(any(Held { cents: 4 })));
}

/// A policy that answers a refused hold with nothing: its refusal callback
/// may answer no output (decision 14.140), and nothing is sent to the
/// source unless it answers it.
struct Shrugs;

impl BuyInWalletPolicy for Shrugs {
    fn buy_in_started(
        &self,
        event: &BuyInStarted,
        ctx: &PolicyContext,
    ) -> Result<Outputs<BuyInWalletPolicySends>, Bug> {
        DefaultBuyInWalletPolicy.buy_in_started(event, ctx)
    }

    fn refused(
        &self,
        _command: BuyInWalletPolicyCommand,
        _refusal: BuyInWalletPolicyRefusal,
        _ctx: &Refused,
    ) -> Result<Outputs<BuyInWalletPolicyRefusalSends>, Bug> {
        Ok(Outputs::new())
    }
}

/// A refusal answered with no output is answered: the buy-in records only
/// its start, nothing is dead-lettered, and the call is accepted.
#[test]
fn a_refusal_answered_with_nothing_sends_nothing() {
    let mut registry = Registry::new();
    crate::register_wallet(&mut registry, crate::default_wallet::DefaultWallet::default).unwrap();
    crate::register_buy_in(&mut registry, crate::default_buy_in::DefaultBuyIn::default).unwrap();
    crate::register_buy_in_wallet_policy(&mut registry, Shrugs).unwrap();
    let store = Mem::new();
    accept::<adapters::Wallet>(&store, &registry, 1, any(Open { bonus: 10 }), root()).unwrap();
    let buy_in = Uuid::from_bytes([0x0c; 16]);
    let start = StartBuyIn {
        wallet: root().value.to_vec(),
        cents: 30,
    };
    let mut book = send("buyin", 2, any(start), Some(buy_in.clone()));
    book.cover.as_mut().unwrap().root = Some(buy_in.clone());
    let log = MemoryDeadLetters::new();
    let started = handle::<adapters::BuyIn>(&store, &registry, &log, 2, book);
    assert!(matches!(started, Ok(Answer::Accepted(_))), "{started:?}");
    assert!(log.letters().is_empty(), "{:?}", log.letters());
    let cover = Cover {
        aggregate: "buyin".to_string(),
        root: Some(buy_in),
        edition: None,
    };
    assert_eq!(pages(&store, &cover).unwrap().len(), 1, "only its start");
}

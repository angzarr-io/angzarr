//! The policy's one refusal callback on the generated surface: its
//! interface method called on the implementation, and a refused hold
//! flowing back to the buy-in through the generated registration.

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
            payload: Some(any(Hold { cents })),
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
/// the generated choices the policy declares.
fn answer(refused: &Refused) -> Result<BuyInStateFact, Bug> {
    let (command, refusal) = BuyInWalletPolicyRefusal::read(refused)?;
    BuyInWalletPolicyImpl.refused(command, refusal, refused)
}

/// The refusal callback is handed the refused command and its typed
/// refusal, each as the generated choice the policy declares, read from
/// the answer, and answers the source's own fact, the buy-in's
/// `HoldLost`; run by the generated registration, a hold the wallet
/// refuses comes back to the buy-in as that fact, which it records.
#[test]
fn the_refused_callback_answers_the_sources_own_fact() {
    let refused = hold_refused(30, any(InsufficientFunds { short: 20 }));
    assert_eq!(
        BuyInWalletPolicyRefusal::read(&refused),
        Ok((
            BuyInWalletPolicyCommand::Hold(Hold { cents: 30 }),
            BuyInWalletPolicyRefusal::InsufficientFunds(InsufficientFunds { short: 20 }),
        ))
    );
    assert_eq!(answer(&refused), Ok(HoldLost { short: 20 }.into()));

    let mut registry = Registry::new();
    crate::register(&mut registry).unwrap();
    let store = Mem::new();
    accept::<adapters::WalletState>(&store, &registry, 1, any(Open { bonus: 10 }), root()).unwrap();
    let buy_in = Uuid::from_bytes([0x0c; 16]);
    let start = StartBuyIn {
        wallet: root().value.to_vec(),
        cents: 30,
    };
    let mut book = send("buyin", 2, any(start), Some(buy_in.clone()));
    book.cover.as_mut().unwrap().root = Some(buy_in.clone());
    let log = MemoryDeadLetters::new();
    let started = handle::<adapters::BuyInState>(&store, &registry, &log, 2, book);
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

/// The callback answers a choice of the source's facts
/// (`BuyInStateFact`): a refusal it has a fact for translates into that
/// fact; one it has none for is its error, a `Bug`, as there is no
/// declining.
#[test]
fn a_callback_answering_a_choice_of_facts_translates_or_fails() {
    let funds = hold_refused(30, any(InsufficientFunds { short: 20 }));
    assert_eq!(
        answer(&funds),
        Ok(BuyInStateFact::HoldLost(HoldLost { short: 20 }))
    );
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

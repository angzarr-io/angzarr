//! A stream addressed by its natural key, and a command or a fact wrapped
//! for it.

use crate::toys::{command_id, origin, registry, Account, AccountCmd, AccountFact};
use crate::v1::{
    command_page, fact_page, ClientProvenance, CommandBook, Cover, FactPage, Handling, Produced,
    ReferenceBook, Sequence,
};
use crate::{check, ids, CommandBookExt, CoverExt, Payload, ReferenceBookExt};

#[test]
fn a_natural_cover_is_the_main_stream_rooted_at_its_keys_uuidv5() {
    assert_eq!(
        Cover::natural("tasks", "swift-amber-falcon"),
        Cover {
            aggregate: "tasks".to_string(),
            root: Some(ids::compute_root("tasks", "swift-amber-falcon").unwrap()),
            edition: None,
        }
    );
    assert_ne!(
        Cover::natural("tasks", "swift-amber-falcon").root,
        Cover::natural("plans", "swift-amber-falcon").root,
        "the aggregate is part of the key"
    );
}

#[test]
fn a_natural_cover_of_an_aggregate_that_derives_no_root_has_none() {
    let cover = Cover::natural("ta:sks", "swift-amber-falcon");
    assert_eq!(cover.aggregate, "ta:sks");
    assert_eq!(
        cover.root, None,
        "the kernel's check refuses a cover with no root"
    );
    assert_eq!(cover.edition, None);
}

#[test]
fn a_command_book_carries_the_payload_to_the_cover_with_no_ids_and_no_handling() {
    let payload = AccountCmd::Deposit(5).into_any();
    let book = CommandBook::command(crate::toys::cover("account", 1), payload.clone());
    assert_eq!(book.cover, Some(crate::toys::cover("account", 1)));
    let page = book.page.expect("a page");
    assert_eq!(page.command_id, None);
    assert_eq!(page.correlation_id, None);
    assert_eq!(page.payload, Some(payload));
    assert_eq!(
        page.provenance,
        Some(command_page::Provenance::Client(ClientProvenance {
            handling: None
        })),
        "a client's command, deciding against no stated head"
    );
    // The book the kernel checks, as a hand-built one would be.
    let checked = check(
        CommandBook::command(
            crate::toys::cover("account", 1),
            AccountCmd::Open.into_any(),
        )
        .with_id(crate::toys::command_id(1)),
        registry().catalog(),
    )
    .expect("well formed");
    assert_eq!(checked.aggregate(), <Account as crate::Aggregate>::NAME);
}

/// The command's Handling, if its page holds a client's command.
fn handling(book: &CommandBook) -> Option<Handling> {
    match book.page.as_ref().and_then(|page| page.provenance.as_ref()) {
        Some(command_page::Provenance::Client(client)) => client.handling,
        _ => None,
    }
}

#[test]
fn at_sets_the_commands_expected_sequence() {
    let book = CommandBook::command(
        crate::toys::cover("account", 1),
        AccountCmd::Open.into_any(),
    );
    assert_eq!(
        handling(&book.clone().at(7)),
        Some(Handling {
            expected_sequence: Some(Sequence::at(7)),
        })
    );
    assert_eq!(
        handling(&book.at(7).at(3)),
        Some(Handling {
            expected_sequence: Some(Sequence::at(3)),
        }),
        "the last head sent is the one named"
    );
}

/// Only a client decides against a head: a produced command carries no
/// Handling, so `at` leaves it as stamped.
#[test]
fn at_leaves_a_produced_command_unchanged() {
    let produced = CommandBook {
        page: Some(crate::v1::CommandPage {
            provenance: Some(command_page::Provenance::Produced(Produced {
                component: "bookkeeping".to_string(),
                ..Produced::default()
            })),
            ..crate::v1::CommandPage::default()
        }),
        ..CommandBook::command(
            crate::toys::cover("account", 1),
            AccountCmd::Open.into_any(),
        )
    };
    assert_eq!(produced.clone().at(7), produced);
}

/// An external fact is its own book, with its origin and no ids: the
/// kernel derives its id and correlation from the origin's external id.
#[test]
fn a_fact_book_carries_the_payload_from_its_origin_with_no_ids() {
    let cover = crate::toys::cover("account", 1);
    let payload = AccountFact::PaymentReceived(5).into_any();
    let book = ReferenceBook::fact(cover.clone(), payload.clone(), origin("pi_5"));
    assert_eq!(
        book,
        ReferenceBook {
            cover: Some(cover.clone()),
            page: Some(FactPage {
                payload: Some(payload),
                provenance: Some(fact_page::Provenance::External(origin("pi_5"))),
                fact_id: None,
                correlation_id: None,
                serialization: None,
            }),
        }
    );
    assert_eq!(
        ReferenceBook::fact_of(cover, AccountFact::PaymentReceived(5), origin("pi_5")),
        book,
        "a fact of a payload is the fact of its packing"
    );
    check(book, registry().catalog()).expect("well formed");
}

#[test]
fn with_id_sets_the_clients_command_id_and_nothing_else() {
    let book = CommandBook::command(
        crate::toys::cover("account", 1),
        AccountCmd::Open.into_any(),
    );
    let identified = book.clone().with_id(command_id(4));
    let page = identified.page.clone().unwrap();
    assert_eq!(page.command_id, Some(command_id(4)));
    assert_eq!(
        CommandBook {
            page: Some(crate::v1::CommandPage {
                command_id: None,
                ..page
            }),
            ..identified
        },
        book
    );
    let bare = CommandBook { page: None, ..book }.with_id(command_id(5));
    assert_eq!(bare.page.unwrap().command_id, Some(command_id(5)));
}

#[test]
fn a_command_of_a_payload_is_the_command_of_its_packing() {
    let cover = crate::toys::cover("account", 1);
    assert_eq!(
        CommandBook::command_of(cover.clone(), AccountCmd::Deposit(5)),
        CommandBook::command(cover, AccountCmd::Deposit(5).into_any())
    );
}

//! The client that the generator writes for each aggregate, as an application's
//! own code calls it: what compiles, and what the compiler holds its caller to.
//! What the calls do is client.test.rs's.

use crate::compiled::compile;

/// `body` in an async function of an application, with a client of each
/// aggregate, an id and a limit at hand.
fn calling(body: &str) -> Option<String> {
    compile(&format!(
        "use std::time::Duration;\n\
         use angzarr_build_surface_app::angzarr_embedded::v1::Uuid;\n\
         use angzarr_build_surface_app::angzarr_embedded::{{KernelError, SendOptions}};\n\
         use angzarr_build_surface_app::domain::surface::v1::*;\n\
         pub async fn called(\n    \
             wallet: WalletClient, market: MarketClient,\n    \
             at: WalletRoot, stock: MarketRoot, id: Uuid, limit: Duration,\n\
         ) -> Result<(), KernelError> {{\n    \
             {body}\n    \
             Ok(())\n\
         }}\n"
    ))
}

const HOLD: &str =
    "let answer = wallet.hold().wallet(at.uuid().clone()).cents(5).send(id, limit).await?;";

/// Why (tests 1 and 2): every refusal that a command declares is an answer
/// that its caller has to have thought of. One left out is found by the
/// compiler, not by the first customer who is refused so.
#[test]
fn a_refusal_left_out_does_not_compile() {
    let matched = |funds: &str| {
        format!(
            "{HOLD}\n    match answer {{\n        \
                 HoldAnswer::Accepted(accepted) => {{ let _: Vec<WalletEvent> = accepted.events()?; }}\n        \
                 {funds}\n        \
                 HoldAnswer::Refused(HoldRefuses::WalletClosed(_)) => {{}}\n    \
             }}"
        )
    };
    let whole = matched(
        "HoldAnswer::Refused(HoldRefuses::InsufficientFunds(why)) => { let _: i64 = why.short; }",
    );
    assert_eq!(calling(&whole), None);
    let missing = calling(&matched("")).expect("a refusal is not matched");
    assert!(missing.contains("InsufficientFunds"), "{missing}");
}

/// Why (test 4): a fact has happened, and nobody can refuse it. Neither its
/// answer nor that of a command that declares no refusal has one to match.
#[test]
fn a_fact_and_a_command_that_nobody_refuses_answer_what_was_done() {
    let gift = "let accepted = wallet.gift(at).cents(5).send(\"gift-1\", limit).await?;\n    \
                let _: Vec<WalletEvent> = accepted.events()?;";
    assert_eq!(calling(gift), None);
    let restock = "let restock = market.restock(stock).call(\"a\").expected_sequence(1);\n    \
                   let restock = restock.correlation_id(\"c\").wait_for(2);\n    \
                   let accepted = restock.send(id, limit).await?;\n    \
                   let _: Vec<MarketEvent> = accepted.events()?;";
    assert_eq!(calling(restock), None);
}

/// A message sent by `form` under `id`.
fn sending(form: &str, id: &str) -> String {
    match form {
        "send" => format!("send({id}, limit)"),
        _ => format!("send_with(SendOptions::new({id}, limit))"),
    }
}

/// Why (test 7): a call without an id cannot be sent again safely, and one
/// without a limit waits for ever. Neither can be forgotten.
#[test]
fn a_call_without_its_id_or_its_limit_does_not_compile() {
    assert_eq!(calling(HOLD), None);
    for left in ["id", "limit"] {
        for form in ["send", "send_with"] {
            let short = sending(form, "id").replace("id, limit", left);
            let short = HOLD.replace("send(id, limit)", &short);
            let missing = calling(&short).expect(left);
            assert!(missing.contains("argument"), "{form}, {left}: {missing}");
        }
    }
}

/// Why (test 7): a fact whose author marked the parts of its id is known by
/// them, so its sender need make up none, and may.
#[test]
fn a_fact_that_marks_the_parts_of_its_id_goes_without_one() {
    for id in ["None", "\"till-7\""] {
        let sale = "market.record_sale().market(\"m\").day(\"d\").till(1u32).cents(5)";
        for sent in ["send", "send_with"] {
            let sale = format!("{sale}.{}.await?;", sending(sent, id));
            assert_eq!(calling(&sale), None, "{sent}, {id}");
        }
    }
    for sent in ["send", "send_with"] {
        let gift = format!("wallet.gift(at).cents(5).{}.await?;", sending(sent, "None"));
        let gift = calling(&gift).expect("a gift marks none");
        assert!(gift.contains("mismatched types"), "{gift}");
    }
}

/// Why (tests 5 and 6): what a caller may say about the sending is said beside the
/// message, each part of it or none; a fact has no sequence to expect, for nobody
/// can refuse it.
#[test]
fn a_call_says_what_it_expects_and_whom_it_waits_for() {
    let whole = "let options = SendOptions::new(id.clone(), limit).expected_sequence(3)\
                 .correlation_id(id).wait_for([\"balances\"]);\n    \
                 wallet.note(at).send_with(options).await?;";
    assert_eq!(calling(whole), None);
    let gift = |said: &str| {
        let options = format!("SendOptions::new(\"gift-1\", limit){said}");
        calling(&format!(
            "wallet.gift(at).cents(5).send_with({options}).await?;"
        ))
    };
    assert_eq!(gift(".correlation_id(id).wait_for([\"balances\"])"), None);
    let fact = gift(".expected_sequence(3)").expect("a fact expects nothing");
    assert!(fact.contains("expected_sequence"), "{fact}");
}

/// Why (C-1100): a message that names its own stream is given no other, and one
/// that names none is not sent without.
#[test]
fn a_stream_is_named_once() {
    let twice = calling("wallet.hold(at).cents(5);").expect("Hold names its wallet");
    assert!(twice.contains("argument"), "{twice}");
    let never = calling("wallet.gift().cents(5);").expect("Gift names none");
    assert!(never.contains("argument"), "{never}");
}

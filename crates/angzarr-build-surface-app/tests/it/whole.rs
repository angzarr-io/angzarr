//! A message that is there whole, sent by an aggregate's generated client: what the
//! compiler lets through and what it refuses, beside what it does of one that is built field
//! by field (client.rs). What the calls do is client.test.rs's.

use crate::client::calling;

const HOLD: &str = "Hold { cents: 5, wallet: at.uuid().clone() }";
const GIFT: &str = "Gift { cents: 5 }";

/// Why (the owner's "struct there too"): the two forms are one interface, so `send`,
/// `send_to` and their options answer what the built message's last step does, the typed
/// refusals of that very command among it, and a spawned task may await them.
#[test]
fn a_whole_message_answers_as_a_built_one() {
    let command = format!(
        "let answer = wallet.send({HOLD}, id.clone()).await?;\n    \
         match answer {{\n        \
             HoldAnswer::Accepted(accepted) => {{ let _: Vec<WalletEvent> = accepted.events()?; }}\n        \
             HoldAnswer::Refused(HoldRefuses::InsufficientFunds(why)) => {{ let _: i64 = why.short; }}\n        \
             HoldAnswer::Refused(HoldRefuses::WalletClosed(_)) => {{}}\n    \
         }}\n    \
         let options = SendOptions::new(id).within(limit).expected_sequence(3);\n    \
         let _: HoldAnswer = wallet.send_with({HOLD}, options).await?;"
    );
    assert_eq!(calling(&command), None);
    let fact = format!(
        "let accepted = wallet.send_to(at.clone(), {GIFT}, &format!(\"gift-{{}}\", 1)).await?;\n    \
         let _: Vec<WalletEvent> = accepted.events()?;\n    \
         let options = SendOptions::new(\"gift-2\").wait_for([\"balances\"]);\n    \
         wallet.send_to_with(at, {GIFT}, options).await?;"
    );
    assert_eq!(calling(&fact), None);
    let spawned = format!(
        "fn spawned<F: std::future::Future + Send + 'static>(_: F) {{}}\n    \
         spawned(async move {{ wallet.send_to(at, {GIFT}, \"gift-1\").await.map(|_| ()) }});"
    );
    assert_eq!(calling(&spawned), None);
}

/// Why (307, 308): a fact is known by its sender's name for it, and only one whose author
/// marked the parts of its id goes without; a command's id is a UUID. A wrong one would be
/// found by the first repeat, which is done twice. A name is a text, borrowed or owned.
#[test]
fn a_whole_message_takes_the_id_that_its_type_asks_for() {
    let sale =
        "RecordSale { market: \"m\".to_string(), day: \"d\".to_string(), till: 1, cents: 5 }";
    for id in [
        "None",
        "\"till-7\"",
        "format!(\"till-{}\", 7)",
        "&format!(\"till-{}\", 7)",
    ] {
        assert_eq!(
            calling(&format!("market.send({sale}, {id}).await?;")),
            None,
            "{id}"
        );
    }
    let owned = format!("wallet.send_to(at, {GIFT}, format!(\"gift-{{}}\", 1)).await?;");
    assert_eq!(calling(&owned), None);
    let none = calling(&format!("wallet.send_to(at, {GIFT}, None).await?;"));
    let none = none.expect("a gift marks none");
    assert!(
        none.contains("no id that this message is sent under"),
        "{none}"
    );
    let text = calling(&format!("wallet.send({HOLD}, \"hold-1\").await?;"));
    let text = text.expect("a command's id is a UUID");
    assert!(text.contains("v1::Uuid: From<&str>"), "{text}");
}

/// Why (C-1100): the root is given where the type marks no field for it and nowhere else, as
/// for a policy's outputs, and it is one of the client's own aggregate. Whoever takes the one
/// function for the other is told which it is: the types that differ say nothing to him.
#[test]
fn a_whole_message_names_its_stream_once() {
    let of = "angzarr_build_surface_app::domain::surface::v1::";
    let twice =
        format!("error[E0277]: `{of}Hold` names its stream itself: `send(..)`, with no root");
    let never =
        format!("error[E0277]: `{of}Gift` marks no stream: name its root, `send_to(root, ..)`");
    for (sent, said) in [
        (format!("send_to(at, {HOLD}, id)"), &twice),
        (
            format!("send_to_with(at, {HOLD}, SendOptions::new(id))"),
            &twice,
        ),
        (format!("send({GIFT}, \"gift-1\")"), &never),
        (
            format!("send_with({GIFT}, SendOptions::new(\"gift-1\"))"),
            &never,
        ),
    ] {
        let refused = calling(&format!("wallet.{sent}.await?;")).expect(&sent);
        assert!(refused.contains(said), "{sent}: {refused}");
        assert!(!refused.contains("type mismatch"), "{sent}: {refused}");
    }
    let other = calling(&format!(
        "wallet.send_to(stock, {GIFT}, \"gift-1\").await?;"
    ));
    let other = other.expect("a market's root");
    assert!(
        other.contains("expected `WalletRoot`, found `MarketRoot`"),
        "{other}"
    );
}

/// Why: a message for another aggregate would be refused by the coordinator when it runs.
/// The compiler finds it, and says whose message it is not and where to declare it.
#[test]
fn a_whole_message_that_the_aggregate_does_not_take_does_not_compile() {
    let other = calling(&format!(
        "market.send_to(stock, {GIFT}, \"gift-1\").await?;"
    ));
    let other = other.expect("the market takes no gift");
    let of = "angzarr_build_surface_app::domain::surface::v1::";
    let only = calling(&format!(
        "async fn on(tally: TallyClient, at: TallyRoot) {{ \
         let _ = tally.send_to(at, {GIFT}, \"gift-1\").await; }}"
    ));
    let only = only.expect("the tally takes one message, and no gift");
    let said = format!("the aggregate of `{of}TallyClient` does not take `{of}Gift`");
    assert!(only.contains(&said), "{only}");
    for said in [
        format!("the aggregate of `{of}MarketClient` does not take `{of}Gift`"),
        format!("add `{of}Gift` to the messages of the aggregate in its .proto"),
    ] {
        assert!(other.contains(&said), "{said}: {other}");
    }
}

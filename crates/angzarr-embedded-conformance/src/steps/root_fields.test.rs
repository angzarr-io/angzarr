//! `root_fields.feature`: an input whose type marks a `(root)` field
//! lands on the stream that field names (decision 14.150). The scripted
//! business process's descriptor lists the root field; a client's input
//! carries the field in its payload, encoded as the wire carries it, so
//! the kernel reads it by number, business-blind.

use angzarr_embedded::v1::{Cover, RootKind, Uuid};

use crate::tests::bind::{done, given, then, when, Binding, Captures as _};
use crate::tests::world::Coordinator;

/// The aggregate the background marks root fields on.
const AGGREGATE: &str = "inventory";

/// This module's steps, bound.
pub(crate) const STEPS: &[Binding<Coordinator>] = &[
    given(
        r#"^an "(\w+)" aggregate whose command (\w+) marks its string field "\w+" \(root\)$"#,
        |w, c| {
            command_rooted(w, c.arg(0), c.arg(1));
            done()
        },
    ),
    given(
        r#"^its fact (\w+) marks its io\.angzarr\.v1\.UUID field "\w+" \(root\)$"#,
        |w, c| {
            fact_rooted(w, c.arg(0));
            done()
        },
    ),
    when(
        r#"^a client sends an? (\w+) with (\w+) "([^"]*)" to "([\w-]+)" root (compute_root\("[\w-]+", "[^"]*"\)|"[^"]+") through (Handle|Record|HandleAsync)$"#,
        |w, c| {
            Box::pin(async move {
                client_sends(
                    w,
                    c.arg(0),
                    c.arg(1),
                    c.arg(2),
                    c.arg(3),
                    c.arg(4),
                    c.arg(5),
                )
                .await
            })
        },
    ),
    then(
        r#"^the call fails (\w+) with reason (\w+), naming the stream, input_type (\w+) and key "([^"]*)"$"#,
        |w, c| {
            fails_naming(w, c.arg(0), c.arg(1), c.arg(2), c.arg(3));
            done()
        },
    ),
    then(r"^nothing is appended$", |w, _| {
        nothing_appended(w);
        done()
    }),
    then(r"^business code is invoked with it$", |w, _| {
        invoked_with_it(w);
        done()
    }),
    then(r"^the decision is recorded on that stream$", |w, _| {
        recorded_there(w);
        done()
    }),
];

fn command_rooted(w: &mut Coordinator, aggregate: String, command: String) {
    let business = w.business(&aggregate);
    business.sent(&command);
    business.declare_root(&command, 1, RootKind::NaturalKey);
}

fn fact_rooted(w: &mut Coordinator, fact: String) {
    let business = w.business(AGGREGATE);
    business.declare_fact(&fact);
    business.declare_root(&fact, 1, RootKind::Uuid);
}

/// A root as a scenario writes it: `compute_root("a", "key")`, or a UUID
/// in quotes.
fn root_of(text: &str) -> Uuid {
    if let Some(args) = text.strip_prefix("compute_root(") {
        let quoted: Vec<&str> = args.split('"').collect();
        return angzarr_embedded::ids::compute_root(quoted[1], quoted[3])
            .expect("a natural key's root");
    }
    text.trim_matches('"').parse().expect("a UUID")
}

/// `type`'s payload with its root field, field 1, `value`: a string key,
/// or, for the fact, a UUID message.
fn payload_value(field: &str, value: &str) -> Vec<u8> {
    let mut bytes = Vec::new();
    match field {
        "bin" => {
            let uuid: Uuid = value.parse().expect("a UUID");
            prost::encoding::message::encode(1, &uuid, &mut bytes);
        }
        _ => prost::encoding::string::encode(1, &value.to_string(), &mut bytes),
    }
    bytes
}

/// Every caller waits: one sent through HandleAsync is handled as one
/// sent through Handle (that scenario is tagged).
async fn client_sends(
    w: &mut Coordinator,
    input: String,
    field: String,
    value: String,
    aggregate: String,
    root: String,
    rpc: String,
) {
    let cover = Cover {
        aggregate,
        root: Some(root_of(&root)),
        edition: None,
    };
    let value = payload_value(&field, &value);
    w.begin();
    if rpc == "Record" {
        let mut book = w.fact(&cover, &input, "count-1");
        let page = book.page.as_mut().expect("a page");
        page.payload.as_mut().expect("a payload").value = value.into();
        w.handle(book).await;
    } else {
        let mut book = w.command(&cover, &input);
        let page = book.page.as_mut().expect("a page");
        page.payload.as_mut().expect("a payload").value = value.into();
        w.handle(book).await;
    }
}

/// The stream the last input was sent to.
fn sent_to(w: &Coordinator) -> Cover {
    let (input, _) = w.handled.last().expect("an input was sent");
    input.cover().cloned().expect("a cover")
}

fn fails_naming(w: &mut Coordinator, status: String, reason: String, input: String, key: String) {
    let answer = w.answer();
    assert_eq!(
        answer.status(),
        Some(crate::tests::answer::status(&status)),
        "{answer:?}"
    );
    assert_eq!(answer.reason(), Some(reason.as_str()), "{answer:?}");
    let stream = crate::tests::streams::text(&sent_to(w));
    assert_eq!(answer.arg("stream"), Some(stream.as_str()), "{answer:?}");
    let input_type = answer.arg("input_type").unwrap_or_default();
    assert!(input_type.ends_with(&format!(".{input}")), "{answer:?}");
    assert_eq!(answer.arg("key"), Some(key.as_str()), "{answer:?}");
}

fn nothing_appended(w: &mut Coordinator) {
    let cover = sent_to(w);
    assert!(w.persisted(&cover).is_empty(), "{:?}", w.persisted(&cover));
}

fn invoked_with_it(w: &mut Coordinator) {
    let delivered = w.business(AGGREGATE).delivered();
    assert_eq!(delivered.len(), 1, "{delivered:?}");
}

fn recorded_there(w: &mut Coordinator) {
    let cover = sent_to(w);
    assert!(!w.persisted(&cover).is_empty(), "nothing on {cover:?}");
}

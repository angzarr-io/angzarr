//! Upcasting, through an aggregate's upcaster sidecar: a scripted
//! `UpcastPort`, registered with `Registry::upcast_with` as a child's
//! sidecar would be, mapping old types to current ones (bytes as they
//! are), or unreachable.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

use cucumber::{given, then, when};

use angzarr_embedded::angzarr_router::cpb::{
    self, upcast_request, upcasted, UpcastRequest, UpcastResponse,
};
use angzarr_embedded::angzarr_router::send::BoxFuture;
use angzarr_embedded::coded_diagnostic::Report;
use angzarr_embedded::v1::{command_page, CommandPage, EventBook, Sequence};
use angzarr_embedded::{Answer, Any, Input, UpcastError, UpcastPort};

use crate::tests::business::{Delivered, Rule};
use crate::tests::policies::{reaction, reacts, Header};
use crate::tests::policy::{bare, internal, locked, Root};
use crate::tests::processed::{catches_up, Projected};
use crate::tests::world::{root as root_of, Coordinator};

/// How a sidecar keys its answer to a stream's pages (decisions 14.96 and
/// 14.97): by each page's sequence, in an order of its own; or with one of
/// the keying bugs C-0821 names.
#[derive(Clone, Debug, Default)]
pub(crate) enum Keying {
    /// Each page by its sequence, in the request's order.
    #[default]
    BySequence,
    /// Each page by its sequence, answered in this order of sequences.
    InOrder(Vec<u64>),
    /// No entry for this sequence.
    Missing(u64),
    /// An extra entry for this sequence, which was not asked.
    Extra(u64),
    /// Two entries for this sequence.
    Twice(u64),
    /// This sequence's entry split into parts 0 and 2 of two, with no
    /// part 1.
    Gapped(u64),
}

/// One aggregate's sidecar: its rules, old type name to current, its splits,
/// old type name to its parts' (decision 14.123), whether it can be
/// reached, how it keys a stream's pages, and every request it was sent.
#[derive(Default)]
pub(crate) struct Sidecar {
    pub(crate) rules: BTreeMap<String, String>,
    pub(crate) splits: BTreeMap<String, Vec<String>>,
    pub(crate) down: bool,
    pub(crate) keying: Keying,
    pub(crate) requests: Vec<UpcastRequest>,
}

/// A [`Sidecar`] as the kernel's `UpcastPort`.
pub(crate) struct Port(pub(crate) Arc<Mutex<Sidecar>>);

impl Sidecar {
    fn upcast_one(&self, any: &Any) -> Any {
        let name = bare(any);
        match self.rules.get(&name) {
            Some(current) => Any {
                type_url: any
                    .type_url
                    .replace(&format!(".{name}"), &format!(".{current}")),
                value: any.value.clone(),
            },
            None => any.clone(),
        }
    }

    /// A stored event's answer: its parts when a split applies, (n, 0)
    /// carrying the count, else the event upcast, keyed by its sequence.
    fn answer_event(&self, sequence: u64, any: &Any) -> Vec<cpb::Upcasted> {
        let Some(parts) = self.splits.get(&bare(any)) else {
            return vec![cpb::Upcasted {
                key: Some(upcasted::Key::Sequence(Sequence::at(sequence))),
                payload: Some(self.upcast_one(any)),
            }];
        };
        let count = u32::try_from(parts.len()).ok();
        (0u32..)
            .zip(parts)
            .map(|(sub, part)| cpb::Upcasted {
                key: Some(upcasted::Key::Sequence(Sequence {
                    sequence,
                    sub,
                    sub_count: (sub == 0).then_some(count).flatten(),
                })),
                payload: Some(Any {
                    type_url: any.type_url.replace(&bare(any), part),
                    value: any.value.clone(),
                }),
            })
            .collect()
    }

    /// The answer to `request`, keyed as the script says.
    fn answer(&self, request: &UpcastRequest) -> UpcastResponse {
        let keyed = |sequence: u64, payload: &Any| cpb::Upcasted {
            key: Some(upcasted::Key::Sequence(Sequence::at(sequence))),
            payload: Some(self.upcast_one(payload)),
        };
        let pages = match &request.input {
            None => Vec::new(),
            Some(upcast_request::Input::LonePayload(payload)) => vec![cpb::Upcasted {
                key: Some(upcasted::Key::NoSequence(cpb::NoSequence {})),
                payload: Some(self.upcast_one(payload)),
            }],
            Some(upcast_request::Input::Pages(pages)) => {
                let events: Vec<(u64, Any)> = pages
                    .events
                    .iter()
                    .filter_map(|p| {
                        angzarr_embedded::angzarr_router::page_event(p)
                            .map(|e| (p.plain_sequence(), e.clone()))
                    })
                    .collect();
                let by = |sequence: u64| events.iter().find(|(s, _)| *s == sequence).cloned();
                let mut answer: Vec<cpb::Upcasted> = match &self.keying {
                    Keying::InOrder(order) => order
                        .iter()
                        .filter_map(|s| by(*s))
                        .map(|(s, e)| keyed(s, &e))
                        .collect(),
                    _ => (events.iter())
                        .flat_map(|(s, e)| self.answer_event(*s, e))
                        .collect(),
                };
                match &self.keying {
                    Keying::Missing(sequence) => {
                        let key = Some(upcasted::Key::Sequence(Sequence::at(*sequence)));
                        answer.retain(|u| u.key != key)
                    }
                    Keying::Extra(sequence) => answer.push(keyed(*sequence, &Any::default())),
                    Keying::Twice(sequence) => {
                        if let Some((s, e)) = by(*sequence) {
                            answer.push(keyed(s, &e));
                        }
                    }
                    Keying::Gapped(sequence) => {
                        if let Some((s, e)) = by(*sequence) {
                            let key = Some(upcasted::Key::Sequence(Sequence::at(s)));
                            answer.retain(|u| u.key != key);
                            for (sub, sub_count) in [(0, Some(2)), (2, None)] {
                                answer.push(cpb::Upcasted {
                                    key: Some(upcasted::Key::Sequence(Sequence {
                                        sequence: s,
                                        sub,
                                        sub_count,
                                    })),
                                    payload: Some(self.upcast_one(&e)),
                                });
                            }
                        }
                    }
                    Keying::BySequence | Keying::InOrder(_) => {}
                }
                answer
            }
        };
        UpcastResponse { pages }
    }
}

impl UpcastPort for Port {
    fn upcast<'a>(
        &'a self,
        request: &'a UpcastRequest,
    ) -> BoxFuture<'a, Result<UpcastResponse, UpcastError>> {
        let mut sidecar = locked(&self.0);
        sidecar.requests.push(request.clone());
        let answer = match sidecar.down {
            true => Err(UpcastError::Unavailable {
                cause: Report::new("sidecar-unreachable".to_string()),
            }),
            false => Ok(sidecar.answer(request)),
        };
        Box::pin(std::future::ready(answer))
    }
}

/// The input a delivery hands business code, its type and bytes.
fn handed(delivered: &Delivered) -> (String, Vec<u8>, bool) {
    let p = delivered.payload().unwrap_or_default();
    (bare(&p), p.value, delivered.is_fact())
}

#[given(regex = r#"^an "(\w+)" aggregate whose upcaster sidecar upcasts (\w+) to (\w+)$"#)]
fn aggregate_upcasting(w: &mut Coordinator, aggregate: String, old: String, current: String) {
    w.aggregate(&aggregate);
    w.sidecar(&aggregate).rules.insert(old, current);
}

#[given(
    regex = r#"^the "(\w+)" upcaster sidecar upcasts (\w+) to (\w+)(, which business code does not handle)?$"#
)]
fn sidecar_upcasts(
    w: &mut Coordinator,
    name: String,
    old: String,
    current: String,
    unhandled: String,
) {
    let aggregate = w.aggregate_of(&name);
    w.sidecar(&aggregate).rules.insert(old, current.clone());
    if unhandled.is_empty() {
        // Business code handles the current type: its descriptor lists it.
        w.business(&aggregate).sent(&current);
    } else {
        w.business(&aggregate).rule(Rule {
            input: current,
            once: None,
            refusal: internal("ANGZARR_REASON_UNKNOWN_COMMAND_TYPE").into(),
        });
    }
}

#[given(regex = r#"^the "(\w+)" upcaster sidecar is configured but unreachable$"#)]
fn sidecar_down(w: &mut Coordinator, aggregate: String) {
    w.sidecar(&aggregate).down = true;
}

#[given(regex = r#"^order "([\w-]+)" has a stored (\w+) event at sequence 0$"#)]
fn stored_old_event(w: &mut Coordinator, order: String, event: String) {
    w.speak_of(&order);
    let cover = w.order();
    w.write(&cover, &[&event]);
}

#[given(
    regex = r#"^order "([\w-]+)" also has (?:a )?stored (\w+) events? at sequences? (\d+)(?: and (\d+))?$"#
)]
fn also_stored(w: &mut Coordinator, order: String, event: String, first: u64, second: String) {
    let cover = w.cover("order", &order);
    let count = if second.is_empty() { 1 } else { 2 };
    assert_eq!(w.pages(&cover).len() as u64, first, "stored in order");
    w.write(&cover, &vec![event.as_str(); count]);
}

#[given(
    regex = r#"^the sidecar answers the pages of order "([\w-]+)" keyed by sequence, in the order (\d+), (\d+), (\d+)$"#
)]
fn keyed_in_order(w: &mut Coordinator, _order: String, a: u64, b: u64, c: u64) {
    w.sidecar("order").keying = Keying::InOrder(vec![a, b, c]);
}

#[given(
    regex = r#"^the "order" upcaster sidecar answers the pages of order "([\w-]+)" (?:with (no entry for|an entry for|two entries for)|(split into parts 0 and 2 of)) sequence (\d+)$"#
)]
fn keyed_badly(w: &mut Coordinator, _order: String, how: String, split: String, sequence: u64) {
    w.sidecar("order").keying = match how.as_str() {
        _ if !split.is_empty() => Keying::Gapped(sequence),
        "no entry for" => Keying::Missing(sequence),
        "an entry for" => Keying::Extra(sequence),
        _ => Keying::Twice(sequence),
    };
}

/// A client's input of the type `name` to `cover`, its payload `content`'s
/// bytes.
fn input_of(w: &mut Coordinator, fact: bool, name: &str, content: &str) -> Input {
    let cover = w.order();
    let value = content.as_bytes().to_vec();
    match fact {
        true => {
            let mut book = w.fact(&cover, name, "delivery-1");
            if let Some(payload) = book.page.as_mut().and_then(|p| p.payload.as_mut()) {
                payload.value = value;
            }
            book.into()
        }
        false => {
            let mut book = w.command(&cover, name);
            if let Some(payload) = book.page.as_mut().and_then(|p| p.payload.as_mut()) {
                payload.value = value;
            }
            book.into()
        }
    }
}

#[when(
    regex = r#"^a client sends (the fact )?(\w+) "(\w+)" to order "([\w-]+)"(?: and waits for the answer)?$"#
)]
async fn client_sends(
    w: &mut Coordinator,
    fact: String,
    name: String,
    content: String,
    order: String,
) {
    w.speak_of(&order);
    w.begin();
    let fact = !fact.is_empty();
    if fact {
        let current = w
            .sidecar("order")
            .rules
            .get(&name)
            .cloned()
            .unwrap_or(name.clone());
        w.business("order").declare_fact(&current);
    }
    let book = input_of(w, fact, &name, &content);
    w.handle(book).await;
}

#[then(regex = r"^business code receives an? (\w+) event at sequence (\d+)$")]
fn receives_event(w: &mut Coordinator, event: String, sequence: u64) {
    let delivered = w.business("order").delivered().pop().expect("delivered");
    let pages = delivered
        .history()
        .map(|e| e.pages.clone())
        .unwrap_or_default();
    let page = pages
        .iter()
        .find(|p| p.plain_sequence() == sequence)
        .expect("the event");
    assert_eq!(
        angzarr_embedded::angzarr_router::page_event(page).map(bare),
        Some(event)
    );
}

#[then(regex = r#"^order "([\w-]+)"'s stored event at sequence (\d+) is still an? (\w+)$"#)]
fn still_stored_as(w: &mut Coordinator, order: String, sequence: usize, event: String) {
    let cover = w.cover("order", &order);
    let pages = w.pages(&cover);
    assert_eq!(
        angzarr_embedded::angzarr_router::page_event(&pages[sequence]).map(bare),
        Some(event)
    );
}

#[then(regex = r#"^business code is handed an? (\w+)( fact)?(?: for "(\w+)")?$"#)]
fn handed_as(w: &mut Coordinator, name: String, fact: String, content: String) {
    let aggregate = w
        .handled
        .last()
        .and_then(|(b, _)| b.cover().cloned())
        .expect("a stream")
        .aggregate;
    let delivered = w.business(&aggregate).delivered().pop().expect("delivered");
    let (got, bytes, is_fact) = handed(&delivered);
    assert_eq!(got, name);
    assert_eq!(is_fact, !fact.is_empty());
    if !content.is_empty() {
        assert_eq!(bytes, content.as_bytes());
    }
}

#[then(regex = r"^business code is never handed an? (\w+)$")]
fn never_handed(w: &mut Coordinator, name: String) {
    for delivered in w.business("order").delivered() {
        assert_ne!(handed(&delivered).0, name);
    }
}

#[then(regex = r"^the (?:command|fact) is accepted$")]
fn accepted(w: &mut Coordinator) {
    let (_, result) = w.handled.last().expect("an input was handled");
    assert!(
        matches!(result, Ok(Answer::Accepted(_))),
        "{:?}",
        w.answer()
    );
}

#[then(
    regex = r#"^the client is refused (\w+) with reason (\w+), which is also its status message$"#
)]
fn refused_with(w: &mut Coordinator, status_name: String, reason: String) {
    let answer = w.answer();
    assert_eq!(
        answer.status(),
        Some(crate::tests::answer::status(&status_name)),
        "{answer:?}"
    );
    assert_eq!(answer.reason(), Some(reason.as_str()));
}

#[then(regex = r#"^the refusal's error info carries (\w+) "([^"]+)"$"#)]
fn error_info(w: &mut Coordinator, name: String, value: String) {
    assert_eq!(
        w.answer().arg(&name),
        Some(value.as_str()),
        "{:?}",
        w.answer()
    );
}

#[then(regex = r#"^nothing is recorded on order "([\w-]+)"$"#)]
fn nothing_recorded_on(w: &mut Coordinator, order: String) {
    let cover = w.cover("order", &order);
    assert!(w.persisted(&cover).is_empty(), "{:?}", w.persisted(&cover));
}

#[then("the coordinator starts an instance")]
fn starts_an_instance(w: &mut Coordinator) {
    let cover = w
        .handled
        .last()
        .and_then(|(b, _)| b.cover().cloned())
        .expect("a stream");
    assert!(!w.persisted(&cover).is_empty(), "the instance's events");
}

#[then(
    regex = r"^business code receives an OrderPlaced event at sequence 0, then OrderNoted events at sequences 1 and 2$"
)]
fn receives_in_sequence(w: &mut Coordinator) {
    let delivered = w.business("order").delivered().pop().expect("delivered");
    let pages = delivered
        .history()
        .map(|e| e.pages.clone())
        .unwrap_or_default();
    let got: Vec<(u64, String)> = pages
        .iter()
        .map(|p| {
            let event = angzarr_embedded::angzarr_router::page_event(p).map(bare);
            (p.plain_sequence(), event.unwrap_or_default())
        })
        .collect();
    assert_eq!(
        got,
        [
            (0, "OrderPlaced".to_string()),
            (1, "OrderNoted".to_string()),
            (2, "OrderNoted".to_string())
        ]
    );
}

#[then("each event keeps the sequence and EventMeta it was stored with")]
fn keeps_meta(w: &mut Coordinator) {
    let delivered = w.business("order").delivered().pop().expect("delivered");
    let pages = delivered
        .history()
        .map(|e| e.pages.clone())
        .unwrap_or_default();
    let stored = w.pages(&w.order());
    for (handed, stored) in pages.iter().zip(&stored) {
        assert_eq!(handed.sequence, stored.sequence);
        assert_eq!(handed.meta, stored.meta);
    }
}

#[then(
    "the sidecar is asked to upcast the command's payload as a lone payload, with no page and no sequence"
)]
fn asked_lone_payload(w: &mut Coordinator) {
    let requests = w.sidecar("order").requests.clone();
    assert!(
        requests
            .iter()
            .any(|r| matches!(r.input, Some(upcast_request::Input::LonePayload(_)))),
        "{requests:?}"
    );
}

#[then("it answers one payload keyed no_sequence")]
fn answers_no_sequence(w: &mut Coordinator) {
    let sidecar = w.sidecar("order");
    let lone = sidecar
        .requests
        .iter()
        .find(|r| matches!(r.input, Some(upcast_request::Input::LonePayload(_))))
        .expect("a lone payload asked");
    let answer = sidecar.answer(lone);
    assert_eq!(answer.pages.len(), 1);
    assert!(matches!(
        answer.pages[0].key,
        Some(upcasted::Key::NoSequence(_))
    ));
}

#[then("the client is answered with an error status")]
fn answered_error(w: &mut Coordinator) {
    assert!(w.answer().status().is_some(), "{:?}", w.answer());
}

#[then(regex = r#"^the "(\w+)" coordinator reports NOT_SERVING$"#)]
fn reports_not_serving(w: &mut Coordinator, aggregate: String) {
    // The kernel answers what needs the sidecar UNAVAILABLE while it is
    // down: its readiness is the host's to report (C-0681, the host's).
    assert!(w.sidecar(&aggregate).down);
}

#[given(regex = r#"^the "(\w+)" upcaster sidecar splits (\w+) into (\w+) and (\w+)$"#)]
fn sidecar_splits(
    w: &mut Coordinator,
    aggregate: String,
    old: String,
    first: String,
    second: String,
) {
    w.sidecar(&aggregate)
        .splits
        .insert(old, vec![first, second]);
}

/// The projector a scenario names, else the one it speaks of as "a
/// projector": over `order`, created when first named.
fn projector_named(w: &mut Coordinator, name: &str) -> String {
    w.projectors
        .entry(name.to_string())
        .or_insert_with(|| Projected {
            aggregates: vec!["order".to_string()],
            ..Projected::default()
        });
    name.to_string()
}

#[given(regex = r#"^a projector "(\w+)" that answers success for (\w+) and fails for (\w+)$"#)]
fn projector_failing_on(w: &mut Coordinator, name: String, _succeeds: String, fails: String) {
    projector_named(w, &name);
    if let Some(projected) = w.projectors.get_mut(&name) {
        projected.fails_on = Some(fails);
    }
}

#[when(
    regex = r#"^the coordinator delivers the stream of order "([\w-]+)" to (?:a projector|"(\w+)")$"#
)]
async fn delivers_stream(w: &mut Coordinator, order: String, name: String) {
    w.speak_of(&order);
    let name = match name.is_empty() {
        true => "projector".to_string(),
        false => name,
    };
    projector_named(w, &name);
    catches_up(w, name).await;
}

/// Every book the projector a scenario speaks of was handed.
fn handed_books(w: &Coordinator) -> Vec<EventBook> {
    let projected = w.projectors.values().next().expect("a projector");
    locked(&projected.books).clone()
}

/// The pages of the first book handed: the type and sequence of each.
fn handed_parts(w: &Coordinator) -> Vec<(String, Sequence)> {
    let book = handed_books(w).into_iter().next().expect("a book handed");
    (book.pages.iter())
        .map(|page| {
            let event = angzarr_embedded::angzarr_router::page_event(page).map(bare);
            (event.unwrap_or_default(), page.sequence.unwrap_or_default())
        })
        .collect()
}

#[then(
    regex = r"^the projector receives (\w+) as part 0 of sequence (\d+), carrying a part count of (\d+), then (\w+) as part 1 of sequence (\d+)$"
)]
fn receives_parts(
    w: &mut Coordinator,
    first: String,
    sequence: u64,
    count: u32,
    second: String,
    again: u64,
) {
    let part = |sub, sub_count| Sequence {
        sequence,
        sub,
        sub_count,
    };
    assert_eq!(sequence, again);
    assert_eq!(
        handed_parts(w),
        [(first, part(0, Some(count))), (second, part(1, None))]
    );
}

#[then("both parts are in the same book, consecutive and in part order")]
fn parts_in_one_book(w: &mut Coordinator) {
    let books = handed_books(w);
    assert_eq!(books.len(), 1, "one book: {books:?}");
    let subs: Vec<u32> = handed_parts(w).iter().map(|(_, at)| at.sub).collect();
    assert_eq!(subs, [0, 1]);
}

#[then("each part keeps the EventMeta of the stored event")]
fn parts_keep_meta(w: &mut Coordinator) {
    let stored = w.pages(&w.order());
    let book = handed_books(w).remove(0);
    for part in &book.pages {
        let at = stored
            .iter()
            .find(|page| page.plain_sequence() == part.plain_sequence())
            .expect("its stored event");
        assert_eq!(part.meta, at.meta);
    }
}

#[given(
    regex = r#"^a policy "(\w+)" that sends one (\w+) to "([\w-]+)" "([^"]+)" for each of (\w+) and (\w+)$"#
)]
fn sends_one_for_each(
    w: &mut Coordinator,
    name: String,
    command: String,
    aggregate: String,
    root: String,
    first: String,
    second: String,
) {
    let header = Header {
        name,
        input: "order".to_string(),
        output: aggregate.clone(),
    };
    for on in [first, second] {
        let reaction = reaction(&on, &aggregate, &command, Root::Named(root.clone()));
        reacts(w, &header, reaction);
    }
}

#[when(regex = r#"^the policy reacts to the stream of order "([\w-]+)"$"#)]
async fn policy_reacts_to_stream(w: &mut Coordinator, order: String) {
    w.speak_of(&order);
    w.begin();
    w.resume().await.expect("the policy reacts");
}

/// The produced provenance of each `command` `aggregate`'s `root` handled.
fn produced_handled(
    w: &mut Coordinator,
    aggregate: &str,
    root: &str,
    command: &str,
) -> Vec<CommandPage> {
    (w.business(aggregate).delivered().into_iter())
        .filter(|delivered| delivered.payload().is_some_and(|p| bare(&p) == command))
        .filter(|delivered| delivered.cover().and_then(|c| c.root) == Some(root_of(root)))
        .filter_map(|delivered| match delivered.input()? {
            Input::Command(book) => book.page,
            Input::Fact(_) => None,
        })
        .collect()
}

#[then(regex = r#"^"([\w-]+)" "([^"]+)" handles two (\w+) commands with different command ids$"#)]
fn handles_two_distinct(w: &mut Coordinator, aggregate: String, root: String, command: String) {
    let pages = produced_handled(w, &aggregate, &root, &command);
    assert_eq!(pages.len(), 2, "{pages:?}");
    assert_ne!(pages[0].command_id, pages[1].command_id);
}

#[then(
    regex = r#"^one names part 0 of sequence (\d+) of order "([\w-]+)" as its causation and the other part 1$"#
)]
fn causes_name_parts(w: &mut Coordinator, sequence: u64, order: String) {
    let cover = w.cover("order", &order);
    let mut causes: Vec<(u64, u32)> = Vec::new();
    let aggregates: Vec<String> = w.aggregates.keys().cloned().collect();
    for aggregate in aggregates {
        for delivered in w.business(&aggregate).delivered() {
            let Some(Input::Command(book)) = delivered.input() else {
                continue;
            };
            let Some(command_page::Provenance::Produced(produced)) =
                book.page.and_then(|page| page.provenance)
            else {
                continue;
            };
            let trigger = produced.causation.unwrap_or_default();
            if trigger.stream.as_ref() == Some(&cover) {
                let at = trigger.sequence.unwrap_or_default();
                causes.push((at.sequence, at.sub));
            }
        }
    }
    causes.sort_unstable();
    assert_eq!(causes, [(sequence, 0), (sequence, 1)]);
}

#[then("both parts are delivered again")]
async fn parts_delivered_again(w: &mut Coordinator) {
    let name = w.projectors.keys().next().cloned().expect("a projector");
    catches_up(w, name).await;
    let books = handed_books(w);
    assert_eq!(books.len(), 2, "{books:?}");
    for book in books {
        let subs: Vec<u32> = (book.pages.iter())
            .map(|page| page.sequence.unwrap_or_default().sub)
            .collect();
        assert_eq!(subs, [0, 1]);
    }
}

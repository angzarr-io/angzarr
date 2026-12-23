use std::sync::Mutex;

use angzarr_proto::v1::event_page::Body;
use angzarr_proto::v1::{EventMeta, EventPage, MetaEvent, Sequence};
use coded_diagnostic::Diagnostic;

use super::*;
use crate::support::block_on;
use crate::Code;

fn any(name: &str, value: u8) -> Any {
    Any {
        type_url: format!("/test.{name}"),
        value: vec![value].into(),
    }
}

fn page(sequence: u64, name: &str) -> EventPage {
    EventPage {
        meta: Some(EventMeta {
            rules_version: format!("v{sequence}"),
            ..EventMeta::default()
        }),
        sequence: Some(Sequence::at(sequence)),
        body: Some(Body::Event(any(name, sequence as u8))),
    }
}

fn upcasted(sequence: u64, name: &str) -> Upcasted {
    Upcasted {
        key: Key::Sequence(Sequence::at(sequence)),
        payload: any(name, 100 + sequence as u8),
    }
}

/// Part `sub` of the split of `sequence`, carrying `count` (part 0's).
fn part(sequence: u64, sub: u32, count: Option<u32>, name: &str) -> Upcasted {
    Upcasted {
        key: Key::Sequence(Sequence {
            sequence,
            sub,
            sub_count: count,
        }),
        payload: any(name, 100 + sub as u8),
    }
}

/// What the port was asked.
#[derive(Debug, PartialEq)]
enum Asked {
    Pages(Vec<EventPage>),
    Lone(Any),
}

/// A port that answers what the test scripted, once, and remembers what it
/// was asked.
struct Scripted {
    answer: Mutex<Option<Result<Vec<Upcasted>, UpcastError>>>,
    asked: Mutex<Vec<(String, Asked)>>,
}

impl Scripted {
    fn answering(answer: Result<Vec<Upcasted>, UpcastError>) -> Scripted {
        Scripted {
            answer: Mutex::new(Some(answer)),
            asked: Mutex::new(Vec::new()),
        }
    }

    fn asked(&self) -> Vec<(String, Asked)> {
        std::mem::take(&mut self.asked.lock().unwrap())
    }
}

impl Upcast for Scripted {
    fn upcast<'a>(
        &'a self,
        aggregate: &'a str,
        input: Input<'a>,
    ) -> BoxFuture<'a, Result<Vec<Upcasted>, UpcastError>> {
        let asked = match input {
            Input::Pages(pages) => Asked::Pages(pages.to_vec()),
            Input::Lone(payload) => Asked::Lone(payload.clone()),
        };
        self.asked
            .lock()
            .unwrap()
            .push((aggregate.to_string(), asked));
        let answer = self.answer.lock().unwrap().take().expect("one request");
        Box::pin(std::future::ready(answer))
    }
}

fn down() -> UpcastError {
    UpcastError::Unavailable {
        cause: Report::new("annals-upcaster-io").arg("errno", 111u64),
    }
}

/// A stream's pages go to the port as one request, and what comes back,
/// keyed by sequence and in ANY order, is put in the page of its sequence:
/// the pages keep their order, their sequences and their meta, and only
/// their payloads are the upcast ones.
#[test]
fn upcast_pages_round_trips_keyed_pages() {
    let pages = vec![page(0, "A1"), page(1, "B1"), page(2, "C1")];
    let port = Scripted::answering(Ok(vec![
        upcasted(2, "C2"),
        upcasted(0, "A2"),
        upcasted(1, "B2"),
    ]));
    let upcast = block_on(upcast_pages(&port, "player", &pages)).expect("upcast");
    assert_eq!(upcast.len(), 3);
    for (n, (before, after)) in pages.iter().zip(&upcast).enumerate() {
        assert_eq!(after.sequence, before.sequence);
        assert_eq!(after.meta, before.meta);
        assert_eq!(
            after.body,
            Some(Body::Event(Any {
                type_url: format!("/test.{}2", ["A", "B", "C"][n]),
                value: vec![100 + n as u8].into(),
            }))
        );
    }
    assert_eq!(
        port.asked(),
        [("player".to_string(), Asked::Pages(pages))],
        "one request: the aggregate and every page, as read"
    );
}

/// C-1003: an upcaster may split one stored event into parts. They come
/// back in the stored event's place, consecutive and in part order whatever
/// order they were answered in, each (sequence, part) its own identity, part
/// 0 carrying the part count, every part keeping the stored event's meta.
#[test]
fn a_split_is_its_parts_in_place_part_zero_carrying_the_count() {
    let pages = vec![page(0, "A1"), page(1, "Placed1"), page(2, "C1")];
    let port = Scripted::answering(Ok(vec![
        upcasted(2, "C2"),
        part(1, 1, None, "PaymentRequested"),
        upcasted(0, "A2"),
        part(1, 0, Some(2), "OrderPlaced"),
    ]));
    let upcast = block_on(upcast_pages(&port, "order", &pages)).expect("upcast");
    let identities: Vec<_> = upcast.iter().map(|page| page.sequence).collect();
    assert_eq!(
        identities,
        [
            Some(Sequence::at(0)),
            Some(Sequence {
                sequence: 1,
                sub: 0,
                sub_count: Some(2),
            }),
            Some(Sequence {
                sequence: 1,
                sub: 1,
                sub_count: None,
            }),
            Some(Sequence::at(2)),
        ]
    );
    assert_eq!(upcast[1].body, Some(Body::Event(any("OrderPlaced", 100))));
    assert_eq!(
        upcast[2].body,
        Some(Body::Event(any("PaymentRequested", 101)))
    );
    assert_eq!(
        upcast[1].meta, pages[1].meta,
        "part 0 keeps the stored meta"
    );
    assert_eq!(
        upcast[2].meta, pages[1].meta,
        "part 1 keeps the stored meta"
    );
}

/// C-1004: an event no rule splits is part 0 with no part count, so it costs
/// nothing on the wire.
#[test]
fn an_unsplit_event_is_part_zero_with_no_count() {
    let pages = vec![page(1, "Noted1")];
    let port = Scripted::answering(Ok(vec![upcasted(1, "Noted1")]));
    let upcast = block_on(upcast_pages(&port, "order", &pages)).expect("upcast");
    assert_eq!(upcast.len(), 1);
    assert_eq!(upcast[0].sequence, Some(Sequence::at(1)));
    assert_eq!(upcast[0].meta, pages[0].meta);
}

/// An answer that is not exactly the requested events, one each (whole or
/// split into parts 0..count), is the upcaster's rule bug (upcasting.md §5,
/// §6): INTERNAL, never a page silently left in its old shape or a stray
/// payload taken. Each case names the stream position it is about.
#[test]
fn an_answer_that_is_not_exactly_the_requested_events_is_a_rule_bug() {
    let pages = vec![page(5, "A1"), page(6, "B1")];
    let cases: Vec<(Vec<Upcasted>, &str, &str)> = vec![
        (vec![upcasted(6, "B2")], "5", "unanswered"),
        (
            vec![upcasted(5, "A2"), upcasted(6, "B2"), upcasted(9, "Z2")],
            "9",
            "unrequested",
        ),
        (
            vec![upcasted(5, "A2"), upcasted(6, "B2"), upcasted(6, "B3")],
            "6",
            "repeated",
        ),
        (
            vec![
                upcasted(5, "A2"),
                part(6, 0, Some(2), "B2"),
                part(6, 2, None, "B3"),
            ],
            "6",
            "parts-not-contiguous",
        ),
        (
            vec![
                upcasted(5, "A2"),
                part(6, 0, Some(3), "B2"),
                part(6, 1, None, "B3"),
            ],
            "6",
            "count-mismatch",
        ),
        (
            vec![
                upcasted(5, "A2"),
                part(6, 0, None, "B2"),
                part(6, 1, None, "B3"),
            ],
            "6",
            "count-mismatch",
        ),
        (
            vec![upcasted(5, "A2"), part(6, 0, Some(1), "B2")],
            "6",
            "count-mismatch",
        ),
        (
            vec![
                upcasted(5, "A2"),
                part(6, 0, Some(2), "B2"),
                part(6, 1, Some(2), "B3"),
            ],
            "6",
            "count-mismatch",
        ),
        (
            vec![
                upcasted(5, "A2"),
                upcasted(6, "B2"),
                Upcasted {
                    key: Key::NoSequence,
                    payload: any("Lone", 1),
                },
            ],
            "no_sequence",
            "unrequested",
        ),
    ];
    for (answer, at, problem) in cases {
        let port = Scripted::answering(Ok(answer.clone()));
        let error = block_on(upcast_pages(&port, "order", &pages)).unwrap_err();
        assert_eq!(error.code, Code::Internal, "{answer:?}");
        assert_eq!(
            error.key, "angzarr-coordinator-base-upcast-rule",
            "{answer:?}"
        );
        assert_eq!(
            error.args.into_iter().collect::<Vec<_>>(),
            [
                ("aggregate".to_string(), "order".to_string()),
                ("at".to_string(), at.to_string()),
                ("problem".to_string(), problem.to_string()),
            ],
            "{answer:?}"
        );
    }
}

/// Upcasting is of events: a framework meta-event, or a page with no body,
/// is never replaced, and an answer under its sequence is passed over, so
/// an upcaster that echoes every page it was sent is not a rule bug.
#[test]
fn a_meta_event_and_an_empty_page_are_never_replaced() {
    let meta = EventPage {
        meta: None,
        sequence: Some(Sequence::at(0)),
        body: Some(Body::MetaEvent(MetaEvent::default())),
    };
    let empty = EventPage {
        meta: None,
        sequence: Some(Sequence::at(1)),
        body: None,
    };
    let pages = vec![meta, empty];
    let port = Scripted::answering(Ok(vec![upcasted(0, "A2"), upcasted(1, "B2")]));
    let upcast = block_on(upcast_pages(&port, "player", &pages)).expect("upcast");
    assert_eq!(upcast, pages);
}

/// No pages, no request: the port is not asked at all.
#[test]
fn no_pages_is_no_request() {
    let port = Scripted::answering(Err(down()));
    let upcast = block_on(upcast_pages(&port, "player", &[])).expect("upcast");
    assert!(upcast.is_empty());
    assert_eq!(port.asked(), []);
}

/// A lone payload goes as a lone payload, and the answer with no sequence
/// is taken.
#[test]
fn upcast_input_takes_the_answer_with_no_sequence() {
    let sent = any("Cmd1", 1);
    let answer = Upcasted {
        key: Key::NoSequence,
        payload: any("Cmd2", 2),
    };
    let port = Scripted::answering(Ok(vec![answer.clone()]));
    let got = block_on(upcast_input(&port, "player", &sent)).expect("upcast");
    assert_eq!(got, answer.payload);
    assert_eq!(port.asked(), [("player".to_string(), Asked::Lone(sent))]);
}

/// A lone payload's answer is exactly one entry keyed `no_sequence`
/// (upcasting.md §5): none, two, or one keyed by a sequence is the
/// upcaster's rule bug, INTERNAL, never the payload passed on as sent.
#[test]
fn a_lone_answer_that_is_not_one_no_sequence_entry_is_a_rule_bug() {
    let lone = || Upcasted {
        key: Key::NoSequence,
        payload: any("Cmd2", 2),
    };
    let cases: Vec<(Vec<Upcasted>, &str)> = vec![
        (Vec::new(), "unanswered"),
        (vec![lone(), upcasted(0, "Z2")], "unrequested"),
        (vec![lone(), lone()], "repeated"),
    ];
    for (answer, problem) in cases {
        let port = Scripted::answering(Ok(answer.clone()));
        let error = block_on(upcast_input(&port, "player", &any("Cmd1", 1))).unwrap_err();
        assert_eq!(error.code, Code::Internal, "{answer:?}");
        assert_eq!(error.key, "angzarr-coordinator-base-upcast-rule");
        assert_eq!(error.args.get("problem").map(String::as_str), Some(problem));
    }
}

/// An upcaster that cannot be reached is the spec's
/// `ANGZARR_REASON_UPCASTER_UNAVAILABLE`, UNAVAILABLE, whichever driver
/// asked, naming the aggregate and carrying the failure as `cause`.
#[test]
fn a_down_upcaster_is_unavailable_with_its_key() {
    let want = |error: CodedError| {
        assert_eq!(error.key, "ANGZARR_REASON_UPCASTER_UNAVAILABLE");
        assert_eq!(error.code, Code::Unavailable);
        assert_eq!(
            error.args.into_iter().collect::<Vec<_>>(),
            [
                ("aggregate".to_string(), "player".to_string()),
                ("cause".to_string(), "annals-upcaster-io".to_string()),
                ("cause.errno".to_string(), "111".to_string()),
            ]
        );
    };
    let port = Scripted::answering(Err(down()));
    want(block_on(upcast_pages(&port, "player", &[page(0, "A1")])).unwrap_err());
    let port = Scripted::answering(Err(down()));
    want(block_on(upcast_input(&port, "player", &any("Cmd", 1))).unwrap_err());
    want(down().coded("player"));
}

/// An upcaster's own refusal is passed on as it is: its key, its status.
#[test]
fn an_upcasters_refusal_is_passed_on_unchanged() {
    let refusal = CodedError::new(
        Code::InvalidArgument,
        "player-upcast-bad-version",
        [("version".to_string(), "9".to_string())],
    );
    let port = Scripted::answering(Err(UpcastError::Refused(refusal.clone())));
    assert_eq!(
        block_on(upcast_pages(&port, "player", &[page(0, "A1")])),
        Err(refusal.clone())
    );
    let port = Scripted::answering(Err(UpcastError::Refused(refusal.clone())));
    assert_eq!(
        block_on(upcast_input(&port, "player", &any("Cmd", 1))),
        Err(refusal.clone())
    );
    assert_eq!(
        UpcastError::Refused(refusal.clone()).coded("player"),
        refusal
    );
}

/// The failure's own code and args: what a log shows and the catalog
/// renders.
#[test]
fn an_upcast_error_has_its_code_and_args() {
    let unavailable = down();
    assert_eq!(
        unavailable.code(),
        "angzarr-coordinator-base-upcast-unavailable"
    );
    assert_eq!(
        unavailable.to_string(),
        "angzarr-coordinator-base-upcast-unavailable cause=annals-upcaster-io cause.errno=111"
    );
    let refused = UpcastError::Refused(CodedError::new(Code::Internal, "player-bad", []));
    assert_eq!(refused.code(), "angzarr-coordinator-base-upcast-refused");
    assert_eq!(
        refused.to_string(),
        "angzarr-coordinator-base-upcast-refused reason=player-bad"
    );
    let rule = UpcastError::Rule {
        at: Key::Sequence(Sequence::at(6)),
        problem: RuleProblem::CountMismatch,
    };
    assert_eq!(rule.code(), "angzarr-coordinator-base-upcast-rule");
    assert_eq!(
        rule.to_string(),
        "angzarr-coordinator-base-upcast-rule at=6 problem=count-mismatch"
    );
    assert_eq!(samples().len(), 3);
}

/// The port is object-safe, as a coordinator holds it.
#[test]
fn the_port_is_object_safe() {
    let port = Scripted::answering(Ok(vec![Upcasted {
        key: Key::NoSequence,
        payload: any("X", 1),
    }]));
    let dynamic: &dyn Upcast = &port;
    let got = block_on(upcast_input(dynamic, "d", &any("X", 1))).expect("upcast");
    assert_eq!(got, any("X", 1));
}

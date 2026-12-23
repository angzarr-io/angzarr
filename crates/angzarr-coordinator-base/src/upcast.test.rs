use std::sync::Mutex;

use angzarr_proto::v1::event_page::Body;
use angzarr_proto::v1::{EventMeta, EventPage, MetaEvent, Sequence};
use angzarr_proto_component::v1::NoSequence;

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
    part(sequence, 0, None, name)
}

/// Part `sub` of the split of `sequence`, carrying `count` (part 0's).
fn part(sequence: u64, sub: u32, count: Option<u32>, name: &str) -> Upcasted {
    Upcasted {
        key: Some(upcasted::Key::Sequence(Sequence {
            sequence,
            sub,
            sub_count: count,
        })),
        payload: Some(any(name, 100 + sequence as u8 + sub as u8)),
    }
}

/// A lone payload's answer.
fn unsequenced(name: &str) -> Upcasted {
    Upcasted {
        key: Some(upcasted::Key::NoSequence(NoSequence {})),
        payload: Some(any(name, 2)),
    }
}

/// The rules these tests' upcaster is described by: each old type `X1` to
/// `X2`, and `Placed1` split.
fn routes() -> Routes {
    let rule = |from: &str, to: &[&str]| UpcastRule {
        from_type: format!("test.{from}"),
        to_types: to.iter().map(|to| format!("test.{to}")).collect(),
    };
    Routes::of(vec![
        rule("A1", &["A2"]),
        rule("B1", &["B2", "B3"]),
        rule("C1", &["C2"]),
        rule("Cmd1", &["Cmd2"]),
        rule("Placed1", &["OrderPlaced", "PaymentRequested"]),
    ])
}

/// An upcaster that answers what the test scripted, once, and remembers
/// what it was asked.
struct Scripted {
    answer: Mutex<Option<Result<Vec<Upcasted>, CodedError>>>,
    asked: Mutex<Vec<UpcastRequest>>,
}

impl Scripted {
    fn answering(answer: Result<Vec<Upcasted>, CodedError>) -> Scripted {
        Scripted {
            answer: Mutex::new(Some(answer)),
            asked: Mutex::new(Vec::new()),
        }
    }

    fn asked(&self) -> Vec<UpcastRequest> {
        std::mem::take(&mut self.asked.lock().unwrap())
    }
}

impl UpcasterService for Scripted {
    fn upcast<'a>(
        &'a self,
        request: &'a UpcastRequest,
        _deadline: Deadline,
    ) -> BoxFuture<'a, Result<UpcastResponse, CodedError>> {
        self.asked.lock().unwrap().push(request.clone());
        let answer = self.answer.lock().unwrap().take().expect("one request");
        Box::pin(std::future::ready(
            answer.map(|pages| UpcastResponse { pages }),
        ))
    }
}

/// `pages` of a player's stream, lent, upcast through `port`.
fn through(port: &Scripted, pages: &[EventPage]) -> Result<Vec<EventPage>, UpcastError> {
    let routes = routes();
    let upcast = upcast_pages(port, &routes, "player", Cow::Borrowed(pages));
    block_on(upcast).map(Cow::into_owned)
}

/// `payload`, a player's input, upcast through `port`.
fn input_through(port: &Scripted, payload: &Any) -> Result<Any, UpcastError> {
    block_on(upcast_input(port, &routes(), "player", payload))
}

/// What an answer is held to: the types no rule takes, reached from the
/// type sent, through every part of a split; a type no rule takes has no
/// chain, and is never sent.
#[test]
fn a_types_chain_ends_in_the_types_no_rule_takes() {
    let rule = |from: &str, to: &[&str]| UpcastRule {
        from_type: from.to_string(),
        to_types: to.iter().map(ToString::to_string).collect(),
    };
    let routes = Routes::of(vec![
        rule("v0.Placed", &["v1.PlacedV1", "v1.Noted"]),
        rule("v1.PlacedV1", &["v1.Placed"]),
    ]);
    assert!(routes.takes("v0.Placed"));
    assert!(!routes.takes("v1.Noted"));
    let ends = |from: &str| Vec::from_iter(routes.ends(from));
    assert_eq!(ends("v0.Placed"), ["v1.Noted", "v1.Placed"]);
    assert_eq!(ends("v1.PlacedV1"), ["v1.Placed"]);
    assert_eq!(ends("v1.Noted"), Vec::<String>::new());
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
    let upcast = through(&port, &pages).expect("upcast");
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
    let sent = UpcastRequest {
        aggregate: "player".to_string(),
        input: Some(upcast_request::Input::Pages(SentPages { events: pages })),
    };
    assert_eq!(
        port.asked(),
        [sent],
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
    let upcast = through(&port, &pages).expect("upcast");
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
    assert_eq!(upcast[1].body, Some(Body::Event(any("OrderPlaced", 101))));
    assert_eq!(
        upcast[2].body,
        Some(Body::Event(any("PaymentRequested", 102)))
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
    let pages = vec![page(1, "A1")];
    let port = Scripted::answering(Ok(vec![upcasted(1, "A2")]));
    let upcast = through(&port, &pages).expect("upcast");
    assert_eq!(upcast.len(), 1);
    assert_eq!(upcast[0].sequence, Some(Sequence::at(1)));
    assert_eq!(upcast[0].meta, pages[0].meta);
}

/// An answer that is not exactly the requested events, one each (whole or
/// split into parts 0..count), is the upcaster's rule bug (upcasting.md section 5,
/// section 6), never a page silently left in its old shape or a stray
/// payload taken. Each case names the stream position it is about.
#[test]
fn an_answer_that_is_not_exactly_the_requested_events_is_a_rule_bug() {
    let pages = vec![page(5, "A1"), page(6, "B1")];
    let cases: Vec<(Vec<Upcasted>, Option<u64>, RuleProblem)> = vec![
        (vec![upcasted(6, "B2")], Some(5), RuleProblem::Unanswered),
        (
            vec![upcasted(5, "A2"), upcasted(6, "B2"), upcasted(9, "Z2")],
            Some(9),
            RuleProblem::Unrequested,
        ),
        (
            vec![upcasted(5, "A2"), upcasted(6, "B2"), upcasted(6, "B3")],
            Some(6),
            RuleProblem::Repeated,
        ),
        (
            vec![
                upcasted(5, "A2"),
                part(6, 0, Some(2), "B2"),
                part(6, 2, None, "B3"),
            ],
            Some(6),
            RuleProblem::PartsNotContiguous,
        ),
        (
            vec![
                upcasted(5, "A2"),
                part(6, 0, Some(3), "B2"),
                part(6, 1, None, "B3"),
            ],
            Some(6),
            RuleProblem::CountMismatch,
        ),
        (
            vec![
                upcasted(5, "A2"),
                part(6, 0, None, "B2"),
                part(6, 1, None, "B3"),
            ],
            Some(6),
            RuleProblem::CountMismatch,
        ),
        (
            vec![upcasted(5, "A2"), part(6, 0, Some(1), "B2")],
            Some(6),
            RuleProblem::CountMismatch,
        ),
        (
            vec![
                upcasted(5, "A2"),
                part(6, 0, Some(2), "B2"),
                part(6, 1, Some(2), "B3"),
            ],
            Some(6),
            RuleProblem::CountMismatch,
        ),
        (
            vec![upcasted(5, "A2"), upcasted(6, "B2"), unsequenced("Lone")],
            None,
            RuleProblem::Unrequested,
        ),
    ];
    for (answer, at, problem) in cases {
        let port = Scripted::answering(Ok(answer.clone()));
        let refused = through(&port, &pages);
        assert_eq!(
            refused,
            Err(UpcastError::Keys { at, problem }),
            "{answer:?}"
        );
    }
}

/// Why (decision 14.155): an upcaster answering a type its rules do not
/// declare (the type sent among them) would hand the business a shape it
/// does not read: it is the rule's bug, for a page and for a lone payload.
#[test]
fn an_answer_of_a_type_the_rules_do_not_produce_is_a_rule_bug() {
    for answered in ["A1", "Z9"] {
        let port = Scripted::answering(Ok(vec![upcasted(5, answered)]));
        let refused = Err(UpcastError::Type {
            from_type: "test.A1".to_string(),
            answered: format!("test.{answered}"),
        });
        assert_eq!(through(&port, &[page(5, "A1")]), refused);
    }
    let port = Scripted::answering(Ok(vec![unsequenced("Cmd1")]));
    let refused = Err(UpcastError::Type {
        from_type: "test.Cmd1".to_string(),
        answered: "test.Cmd1".to_string(),
    });
    assert_eq!(input_through(&port, &any("Cmd1", 1)), refused);
}

/// Why (decision 14.155): an upcaster is another process: a payload no rule
/// takes, a meta-event and a page with no body are kept as they are and
/// never sent, and with nothing to send it is not asked at all.
#[test]
fn only_what_a_rule_takes_is_sent() {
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
    let current = page(2, "A2");
    let pages = vec![meta, empty, current.clone()];
    let port = Scripted::answering(Ok(Vec::new()));
    assert_eq!(through(&port, &pages), Ok(pages));
    assert_eq!(
        input_through(&port, &any("Cmd2", 1)),
        Ok(any("Cmd2", 1)),
        "as sent"
    );
    assert_eq!(port.asked(), []);

    let old = page(3, "A1");
    let port = Scripted::answering(Ok(vec![upcasted(3, "A2")]));
    let upcast = through(&port, &[current.clone(), old.clone()]).expect("upcast");
    assert_eq!(upcast[0], current);
    let input = Some(upcast_request::Input::Pages(SentPages {
        events: vec![old],
    }));
    assert_eq!(port.asked()[0].input, input, "the old page alone");
}

/// A lone payload goes as a lone payload, and the answer with no sequence
/// is taken.
#[test]
fn upcast_input_takes_the_answer_with_no_sequence() {
    let sent = any("Cmd1", 1);
    let port = Scripted::answering(Ok(vec![unsequenced("Cmd2")]));
    assert_eq!(input_through(&port, &sent), Ok(any("Cmd2", 2)));
    let asked = UpcastRequest {
        aggregate: "player".to_string(),
        input: Some(upcast_request::Input::LonePayload(sent)),
    };
    assert_eq!(port.asked(), [asked]);
}

/// A lone payload's answer is exactly one entry keyed `no_sequence`
/// (upcasting.md section 5): none, two, one with no payload, or one keyed by
/// a sequence is the upcaster's rule bug, never the payload passed on as
/// sent.
#[test]
fn a_lone_answer_that_is_not_one_no_sequence_entry_is_a_rule_bug() {
    let lone = || unsequenced("Cmd2");
    let empty = Upcasted {
        payload: None,
        ..lone()
    };
    let cases = vec![
        (Vec::new(), None, RuleProblem::Unanswered),
        (vec![empty], None, RuleProblem::Unanswered),
        (
            vec![lone(), upcasted(0, "Z2")],
            Some(0),
            RuleProblem::Unrequested,
        ),
        (vec![lone(), lone()], None, RuleProblem::Repeated),
    ];
    for (answer, at, problem) in cases {
        let port = Scripted::answering(Ok(answer.clone()));
        let refused = input_through(&port, &any("Cmd1", 1));
        assert_eq!(
            refused,
            Err(UpcastError::Keys { at, problem }),
            "{answer:?}"
        );
    }
}

/// Why: the status decides a retry (decision 14.37): an upcaster that cannot
/// be reached is asked again, its key and args the cause; one that failed
/// its rule never is, and is named with the type it was sent.
#[test]
fn an_upcasters_failure_is_unavailable_or_its_rules_by_its_status() {
    let failed = |code, key: &str| {
        let args = [("errno".to_string(), "111".to_string())];
        CodedError::new(code, key, args)
    };
    let down = failed(Code::Unavailable, "annals-upcaster-io");
    let unavailable = UpcastError::Unavailable {
        cause: Report::new("annals-upcaster-io").arg("errno", "111"),
    };
    let port = Scripted::answering(Err(down.clone()));
    assert_eq!(through(&port, &[page(0, "A1")]), Err(unavailable.clone()));
    let port = Scripted::answering(Err(down));
    assert_eq!(
        input_through(&port, &any("Cmd1", 1)),
        Err(unavailable.clone())
    );

    // Every retryable status, not UNAVAILABLE alone: a sidecar that is
    // overloaded, or a call that did not finish, is asked again.
    for code in [
        Code::ResourceExhausted,
        Code::DeadlineExceeded,
        Code::Cancelled,
    ] {
        let port = Scripted::answering(Err(failed(code, "annals-upcaster-io")));
        assert_eq!(
            through(&port, &[page(0, "A1")]),
            Err(unavailable.clone()),
            "{code:?}"
        );
    }

    // ABORTED is the runtime's alone to answer (decision 14.163): an
    // upcaster's is its bug, as every other component's is.
    for code in [Code::Internal, Code::InvalidArgument, Code::Aborted] {
        let error = failed(code, "player-upcast-bad-version");
        let port = Scripted::answering(Err(error.clone()));
        let source = "test.A1".to_string();
        assert_eq!(
            through(&port, &[page(0, "A1")]),
            Err(UpcastError::Failed { source, error })
        );
    }
}

/// The failure's own code and args: what a log shows and the catalog
/// renders.
#[test]
fn an_upcast_error_has_its_code_and_args() {
    let shown: Vec<String> = samples().iter().map(ToString::to_string).collect();
    assert_eq!(
        shown,
        [
            "angzarr-coordinator-base-upcast-unavailable cause=annals-upcaster-io cause.errno=111",
            "angzarr-coordinator-base-upcast-failed source=player.v0.Seated reason=player-upcast-bad-version",
            "angzarr-coordinator-base-upcast-keys at=no_sequence problem=unanswered",
            "angzarr-coordinator-base-upcast-type from_type=player.v0.Seated answered=player.v0.Seated",
        ]
    );
    let at = UpcastError::Keys {
        at: Some(6),
        problem: RuleProblem::CountMismatch,
    };
    assert_eq!(
        at.to_string(),
        "angzarr-coordinator-base-upcast-keys at=6 problem=count-mismatch"
    );
}

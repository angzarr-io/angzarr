use std::sync::Mutex;

use angzarr_proto::unreachable;
use angzarr_proto::v1::event_page::Body;
use angzarr_proto::v1::{reason_args, EventMeta, EventPage, MetaEvent, Sequence};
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

/// A format of its own, so that one that went astray is seen.
fn format(of: u64) -> Serialization {
    Serialization {
        format: format!("format-{of}"),
    }
}

fn page(sequence: u64, name: &str) -> EventPage {
    EventPage {
        meta: Some(EventMeta {
            program_version: format!("v{sequence}"),
            ..EventMeta::default()
        }),
        sequence: Some(Sequence::at(sequence)),
        body: Some(Body::Event(any(name, sequence as u8))),
        serialization: None,
    }
}

fn upcasted(sequence: u64, name: &str) -> UpcastResponse {
    UpcastResponse {
        key: Some(upcast_response::Key::Sequence(Sequence::at(sequence))),
        payload: Some(any(name, 100 + sequence as u8)),
        serialization: Some(format(sequence)),
    }
}

/// A lone payload's answer.
fn unsequenced(name: &str) -> UpcastResponse {
    UpcastResponse {
        key: Some(upcast_response::Key::NoSequence(NoSequence {})),
        payload: Some(any(name, 2)),
        serialization: Some(format(2)),
    }
}

/// The rules these tests' upcaster is described by: each old type `X1` to
/// `X2`.
fn routes() -> Routes {
    let rule = |from: &str, to: &str| UpcastRule {
        from_type: format!("test.{from}"),
        to_type: format!("test.{to}"),
    };
    Routes::of(vec![
        rule("A1", "A2"),
        rule("B1", "B2"),
        rule("C1", "C2"),
        rule("Cmd1", "Cmd2"),
    ])
}

/// `pages`, one call: each payload a message of its own.
fn call(pages: Vec<EventPage>) -> UpcastCall {
    let sent = pages.into_iter().map(|page| UpcastRequest {
        input: Some(upcast_request::Input::Event(page)),
        serialization: None,
    });
    UpcastCall {
        payloads: sent.collect(),
    }
}

/// The sequences of the events of `call`.
fn sequences(call: &UpcastCall) -> Vec<u64> {
    let sent = call.payloads.iter().map(|sent| match &sent.input {
        Some(upcast_request::Input::Event(page)) => page.plain_sequence(),
        other => panic!("a stream's pages: {other:?}"),
    });
    sent.collect()
}

/// An upcaster that answers what the test scripted, once, and remembers
/// what it was asked.
struct Scripted {
    answer: Mutex<Option<Result<Vec<UpcastResponse>, CodedError>>>,
    asked: Mutex<Vec<UpcastCall>>,
}

impl Scripted {
    fn answering(answer: Result<Vec<UpcastResponse>, CodedError>) -> Scripted {
        Scripted {
            answer: Mutex::new(Some(answer)),
            asked: Mutex::new(Vec::new()),
        }
    }

    fn asked(&self) -> Vec<UpcastCall> {
        std::mem::take(&mut self.asked.lock().unwrap())
    }
}

impl UpcasterService for Scripted {
    fn upcast<'a>(
        &'a self,
        call: &'a UpcastCall,
        _deadline: Deadline,
    ) -> BoxFuture<'a, Result<Vec<UpcastResponse>, CodedError>> {
        self.asked.lock().unwrap().push(call.clone());
        let answer = self.answer.lock().unwrap().take().expect("one request");
        Box::pin(std::future::ready(answer))
    }
}

/// `pages` of a player's stream, lent, upcast through `port`.
fn through(port: &Scripted, pages: &[EventPage]) -> Result<Vec<EventPage>, UpcastError> {
    let routes = routes();
    let upcast = upcast_pages(port, &routes, Cow::Borrowed(pages));
    block_on(upcast).map(Cow::into_owned)
}

/// `payload` as its page carries it, of the format 1.
fn written(payload: &Any) -> Written {
    Written {
        payload: payload.clone(),
        serialization: Some(format(1)),
    }
}

/// `payload`, a player's input, upcast through `port`.
fn input_through(port: &Scripted, payload: &Any) -> Result<Written, UpcastError> {
    block_on(upcast_input(port, &routes(), written(payload)))
}

/// What an answer is held to: the type no rule takes, reached from the type
/// sent; a type no rule takes has no chain, and is never sent; a chain that
/// goes round has no end, so nothing is answered to it.
#[test]
fn a_types_chain_ends_in_the_type_no_rule_takes() {
    let rule = |from: &str, to: &str| UpcastRule {
        from_type: from.to_string(),
        to_type: to.to_string(),
    };
    let routes = Routes::of(vec![
        rule("v0.Placed", "v1.PlacedV1"),
        rule("v1.PlacedV1", "v1.Placed"),
        rule("v0.Round", "v1.Round"),
        rule("v1.Round", "v0.Round"),
    ]);
    assert!(routes.takes("v0.Placed"));
    assert!(!routes.takes("v1.Placed"));
    assert_eq!(routes.end("v0.Placed"), Some("v1.Placed"));
    assert_eq!(routes.end("v1.PlacedV1"), Some("v1.Placed"));
    assert_eq!(routes.end("v1.Placed"), None);
    assert_eq!(routes.end("v0.Round"), None);
}

/// A stream's pages go to the port as one stream (one call for each load), and what comes back,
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
        let answered = Some(format(n as u64));
        assert_eq!(after.serialization, answered, "of its new payload");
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
        [call(pages)],
        "one stream: every page, as read"
    );
}

/// An answer that is not exactly the requested events, one each,
/// is the upcaster's rule bug (C-1003; upcasting.md section 5, section 6), never a page silently left in its old shape or a stray
/// payload taken. Each case names the stream position it is about.
#[test]
fn an_answer_that_is_not_exactly_the_requested_events_is_a_rule_bug() {
    let pages = vec![page(5, "A1"), page(6, "B1")];
    let cases: Vec<(Vec<UpcastResponse>, Option<u64>, RuleProblem)> = vec![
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
            at: Some(5),
            from_type: "test.A1".to_string(),
            answered: format!("test.{answered}"),
        });
        assert_eq!(through(&port, &[page(5, "A1")]), refused);
    }
    let port = Scripted::answering(Ok(vec![unsequenced("Cmd1")]));
    let refused = Err(UpcastError::Type {
        at: None,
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
        serialization: None,
    };
    let empty = EventPage {
        meta: None,
        sequence: Some(Sequence::at(1)),
        body: None,
        serialization: None,
    };
    let current = page(2, "A2");
    let pages = vec![meta, empty, current.clone()];
    let port = Scripted::answering(Ok(Vec::new()));
    assert_eq!(through(&port, &pages), Ok(pages));
    assert_eq!(
        input_through(&port, &any("Cmd2", 1)),
        Ok(written(&any("Cmd2", 1))),
        "as sent"
    );
    assert_eq!(port.asked(), []);

    let old = page(3, "A1");
    let port = Scripted::answering(Ok(vec![upcasted(3, "A2")]));
    let upcast = through(&port, &[current.clone(), old.clone()]).expect("upcast");
    assert_eq!(upcast[0], current);
    assert_eq!(port.asked(), [call(vec![old])], "the old page alone");
}

/// A lone payload goes as a lone payload, and the answer with no sequence
/// is taken.
#[test]
fn upcast_input_takes_the_answer_with_no_sequence() {
    let sent = any("Cmd1", 1);
    let answered = Written {
        payload: any("Cmd2", 2),
        serialization: Some(format(2)),
    };
    let port = Scripted::answering(Ok(vec![unsequenced("Cmd2")]));
    assert_eq!(input_through(&port, &sent), Ok(answered));
    let asked = UpcastRequest {
        input: Some(upcast_request::Input::LonePayload(sent)),
        serialization: Some(format(1)),
    };
    assert_eq!(port.asked()[0].payloads, [asked]);
}

/// A lone payload's answer is exactly one entry keyed `no_sequence`
/// (upcasting.md section 5): none, two, one with no payload, or one keyed by
/// a sequence is the upcaster's rule bug, never the payload passed on as
/// sent.
#[test]
fn a_lone_answer_that_is_not_one_no_sequence_entry_is_a_rule_bug() {
    let lone = || unsequenced("Cmd2");
    let empty = UpcastResponse {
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

/// Why (upcasting.md, sections 5 and 6): an upcaster that gave no answer is asked
/// again, its key and args the cause: whoever waits can tell one that was not
/// reached from one that broke off. One that answered, with whatever status, has
/// failed its rule, and is named with the type it was sent: asked again, it would
/// fail the same.
#[test]
fn an_upcaster_that_gave_no_answer_is_unavailable_and_any_status_of_its_own_its_rules_failure() {
    let cause = |cause: &str| [(reason_args::CAUSE.to_string(), cause.to_string())];
    let unanswered = |why| CodedError::spec(AngzarrReason::HandlerUnavailable, cause(why));
    for down in [
        unanswered(unreachable::NOT_RUNNING),
        unanswered(unreachable::BROKEN_OFF),
        unanswered(unreachable::TIMEOUT),
        CodedError::panicked(),
        CodedError::spec(AngzarrReason::FormatUnsupported, []),
    ] {
        let mut told = Report::new(down.key.clone());
        for (name, value) in &down.args {
            told = told.arg(name.clone(), value.clone());
        }
        let unavailable = UpcastError::Unavailable { cause: told };
        let port = Scripted::answering(Err(down.clone()));
        assert_eq!(through(&port, &[page(0, "A1")]), Err(unavailable.clone()));
        let port = Scripted::answering(Err(down));
        assert_eq!(input_through(&port, &any("Cmd1", 1)), Err(unavailable));
    }

    for code in [
        Code::Internal,
        Code::InvalidArgument,
        Code::Aborted,
        Code::Unavailable,
        Code::ResourceExhausted,
        Code::DeadlineExceeded,
    ] {
        let error = CodedError::new(code, "player-upcast-bad-version", []);
        let port = Scripted::answering(Err(error.clone()));
        let source = "test.A1".to_string();
        assert_eq!(
            through(&port, &[page(0, "A1")]),
            Err(UpcastError::Failed {
                at: Some(0),
                source,
                error
            }),
            "{code:?}"
        );
    }
}

/// An upcaster whose rule fails on the event at `fails`, as angzarr's own does: the
/// whole request is refused, and nothing in the refusal says for which event.
struct FailsOn {
    fails: u64,
    asked: Mutex<usize>,
}

impl UpcasterService for FailsOn {
    fn upcast<'a>(
        &'a self,
        call: &'a UpcastCall,
        _deadline: Deadline,
    ) -> BoxFuture<'a, Result<Vec<UpcastResponse>, CodedError>> {
        *self.asked.lock().unwrap() += 1;
        let sent = sequences(call).into_iter();
        let answer = match sent.clone().any(|sequence| sequence == self.fails) {
            true => Err(CodedError::new(Code::Internal, "player-bad-version", [])),
            false => Ok(sent.map(|sequence| upcasted(sequence, "A2")).collect()),
        };
        Box::pin(std::future::ready(answer))
    }
}

/// Why (C-2254): a person has to find the one event of a long stream that its rule
/// fails on, and an upcaster of any language refuses a request as a whole. The event
/// is named, whichever it is, for a few more requests than one.
#[test]
fn a_rule_that_fails_is_named_with_its_event() {
    let mut pages: Vec<EventPage> = (3..103).map(|sequence| page(sequence, "A1")).collect();
    pages[96] = page(99, "B1");
    for (fails, source) in [(3, "test.A1"), (50, "test.A1"), (99, "test.B1")] {
        let port = FailsOn {
            fails,
            asked: Mutex::new(0),
        };
        let routes = routes();
        let upcast = upcast_pages(&port, &routes, Cow::Borrowed(&pages));
        let error = CodedError::new(Code::Internal, "player-bad-version", []);
        let refused = Err(UpcastError::Failed {
            at: Some(fails),
            source: source.to_string(),
            error,
        });
        assert_eq!(block_on(upcast), refused);
        assert!(*port.asked.lock().unwrap() <= 9, "a hundred pages");
    }
}

/// An upcaster that refuses a request of more than `most` events, as a transport
/// does one over its size.
struct TakesAtMost(usize);

impl UpcasterService for TakesAtMost {
    fn upcast<'a>(
        &'a self,
        call: &'a UpcastCall,
        _deadline: Deadline,
    ) -> BoxFuture<'a, Result<Vec<UpcastResponse>, CodedError>> {
        let sent = sequences(call);
        let answer = match sent.len() > self.0 {
            true => Err(CodedError::new(Code::OutOfRange, "too-large", [])),
            false => Ok(sent.into_iter().map(|at| upcasted(at, "A2")).collect()),
        };
        Box::pin(std::future::ready(answer))
    }
}

/// Why: a request refused for its size, or a rule that failed once, fails on no event
/// that is asked about alone. To name one would send a person to an event that has
/// nothing wrong with it.
#[test]
fn a_failure_that_comes_with_no_event_alone_names_none() {
    let pages: Vec<EventPage> = (3..11).map(|sequence| page(sequence, "A1")).collect();
    for most in [1, 3, 7] {
        let port = TakesAtMost(most);
        let routes = routes();
        let upcast = upcast_pages(&port, &routes, Cow::Borrowed(&pages));
        let refused = Err(UpcastError::Failed {
            at: None,
            source: "test.A1".to_string(),
            error: CodedError::new(Code::OutOfRange, "too-large", []),
        });
        assert_eq!(block_on(upcast), refused, "at most {most}");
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
            "angzarr-coordinator-base-upcast-failed at=6 source=player.v0.Seated reason=player-upcast-bad-version",
            "angzarr-coordinator-base-upcast-keys at=no_sequence problem=unanswered",
            "angzarr-coordinator-base-upcast-type at=no_sequence from_type=player.v0.Seated answered=player.v0.Seated",
        ]
    );
    let at = UpcastError::Keys {
        at: Some(6),
        problem: RuleProblem::Repeated,
    };
    assert_eq!(
        at.to_string(),
        "angzarr-coordinator-base-upcast-keys at=6 problem=repeated"
    );
}

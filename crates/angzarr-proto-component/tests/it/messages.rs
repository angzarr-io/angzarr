//! What each kind of business logic takes and answers (decision 14.78), as
//! the spec shapes it: each request carries core's books, and each answer
//! only what business code decides. Field numbers are contiguous from 1,
//! oneof members included (decision 14.100), so a renumbered field fails
//! here before a peer in another language misreads it.

use angzarr_proto::v1::{
    command_page, fact_page, ClientProvenance, CommandBook, CommandPage, Cover, EventBook,
    EventPage, FactOrigin, FactPage, ReferenceBook, RefusedCommand, Sequence, Snapshot, Uuid,
};
use angzarr_proto_component::v1::{
    handle_response, output, project_request, react_request, upcast_request, upcast_response,
    Accepted, HandleCall, HandleRefusalResponse, HandleRequest, HandleResponse, History,
    NoSequence, Output, Parts, ProjectRequest, ProjectResponse, ReactRequest, ReactResponse,
    RecordCall, RecordResponse, UpcastRequest, UpcastResponse,
};
use prost::{Message, Name};

fn any(type_url: &str) -> angzarr_proto::Any {
    angzarr_proto::Any {
        type_url: type_url.into(),
        value: vec![1].into(),
    }
}

fn round_trip<M: Message + Default + PartialEq + std::fmt::Debug>(m: &M) {
    assert_eq!(&M::decode(&*m.encode_to_vec()).unwrap(), m);
}

/// The tags of a message's top-level fields, in wire order (every value
/// here is length-delimited and under 128 bytes).
fn tags<M: Message>(m: &M) -> Vec<u8> {
    let bytes = m.encode_to_vec();
    let mut out = Vec::new();
    let mut i = 0;
    while i < bytes.len() {
        out.push(bytes[i]);
        i += 2 + usize::from(bytes[i + 1]);
    }
    out
}

const fn ld(n: u8) -> u8 {
    (n << 3) | 2
}

fn root() -> Uuid {
    Uuid {
        value: vec![7; 16].into(),
    }
}

fn cover() -> Cover {
    Cover {
        aggregate: "player".into(),
        root: Some(root()),
        edition: None,
    }
}

fn events() -> EventBook {
    EventBook {
        cover: Some(cover()),
        pages: vec![EventPage::default()],
    }
}

fn command() -> CommandBook {
    CommandBook {
        cover: Some(cover()),
        page: Some(CommandPage {
            payload: Some(any("/table.v1.PlaceBet")),
            provenance: Some(command_page::Provenance::Client(ClientProvenance::default())),
            ..CommandPage::default()
        }),
    }
}

fn accepted() -> Accepted {
    Accepted {
        events: vec![any("/table.v1.BetPlaced")],
        state: Some(any("/table.v1.TableState")),
    }
}

/// Decisions 14.122 and 14.124: Handle takes the command, its history and
/// (for AGGREGATE_HANDLES) the window; the answer is a business answer,
/// accepted with the events and state or refused with a typed refusal, so
/// a refusal is never a status.
#[test]
fn handle_answers_accepted_or_refused_and_carries_the_window() {
    let call = HandleCall {
        command: command(),
        history: History {
            snapshot: Some(Snapshot::default()),
            pages: vec![EventPage::default()],
            ..History::default()
        },
        recorded_at: Some(prost_types::Timestamp::default()),
        window: vec![EventPage::default()],
    };
    let sent = call.parts();
    sent.iter().for_each(round_trip);
    let numbers: Vec<_> = sent.iter().flat_map(tags).collect();
    assert_eq!(numbers, [ld(1), ld(2), ld(3), ld(4)]);
    let ok = HandleResponse {
        answer: Some(handle_response::Answer::Accepted(accepted())),
        program_version: "1.4.2".into(),
        serialization: None,
    };
    let refused = HandleResponse {
        answer: Some(handle_response::Answer::Refused(any(
            "/table.v1.AlreadyBet",
        ))),
        program_version: "1.4.2".into(),
        serialization: None,
    };
    round_trip(&ok);
    round_trip(&refused);
    // accepted 1, refused 2, program_version 3.
    assert_eq!(tags(&ok), [ld(1), ld(3)]);
    assert_eq!(tags(&refused), [ld(2), ld(3)]);
    // Accepted: events 1, state 2.
    assert_eq!(tags(&accepted()), [ld(1), ld(2)]);
}

/// Decision 14.121: Record takes a fact in its reference book and answers
/// accepted only, so a refused fact cannot be written.
#[test]
fn record_takes_a_reference_book_and_answers_accepted_only() {
    let call = RecordCall {
        fact: ReferenceBook {
            cover: Some(cover()),
            page: Some(FactPage {
                payload: Some(any("/wallet.v1.FundsCredited")),
                provenance: Some(fact_page::Provenance::External(FactOrigin::default())),
                ..FactPage::default()
            }),
        },
        history: History {
            snapshot: Some(Snapshot::default()),
            pages: vec![EventPage::default()],
            ..History::default()
        },
        recorded_at: Some(prost_types::Timestamp::default()),
    };
    let sent = call.parts();
    sent.iter().for_each(round_trip);
    let numbers: Vec<_> = sent.iter().flat_map(tags).collect();
    assert_eq!(numbers, [ld(1), ld(2), ld(3)]);
    let response = RecordResponse {
        accepted: Some(accepted()),
        program_version: "1.4.2".into(),
        serialization: None,
    };
    round_trip(&response);
    assert_eq!(tags(&response), [ld(1), ld(2)]);
}

/// One event-handler interface (decision 14.118): React takes a stream and its
/// events, one after the other, and each answer names its event.
#[test]
fn react_takes_one_streams_events_and_each_answer_names_its_event() {
    let part = |part| ReactRequest { part: Some(part) };
    let stream = part(react_request::Part::Cover(cover()));
    let event = part(react_request::Part::Event(EventPage::default()));
    round_trip(&stream);
    round_trip(&event);
    assert_eq!(tags(&stream), [ld(1)]);
    assert_eq!(event.encode_to_vec(), [ld(2), 0]);
    let cause = Some(Sequence::at(4));
    let command = Output {
        cover: Some(cover()),
        body: Some(output::Body::Command(any("/table.v1.SitDown"))),
        cause,
        serialization: None,
    };
    let fact = Output {
        cover: Some(cover()),
        body: Some(output::Body::Fact(any("/table.v1.Seated"))),
        cause,
        serialization: None,
    };
    // cover 1, command 2, fact 3, cause 4.
    assert_eq!(tags(&command), [ld(1), ld(2), ld(4)]);
    assert_eq!(tags(&fact), [ld(1), ld(3), ld(4)]);
    let answer = ReactResponse {
        sequence: Some(Sequence::at(4)),
        outputs: vec![command, fact],
    };
    round_trip(&answer);
    assert_eq!(tags(&answer), [ld(1), ld(2), ld(2)]);
}

/// Decisions 14.140 and 14.151: HandleRefusal is handed core's
/// RefusedCommand, the trigger, the command and its refusal, and answers its
/// compensation, one fact, and nothing that anybody keeps (ruling 561).
#[test]
fn handle_refusal_takes_a_refusal_and_answers_a_compensation() {
    let refused = RefusedCommand {
        trigger: Some(events()),
        command: Some(command()),
        refusal: Some(any("/table.v1.AlreadyBet")),
        serialization: None,
    };
    round_trip(&refused);
    assert_eq!(tags(&refused), [ld(1), ld(2), ld(3)]);
    let answer = HandleRefusalResponse {
        compensation: Some(any("/player.v1.MoveRefused")),
        serialization: None,
    };
    round_trip(&answer);
    assert_eq!(tags(&answer), [ld(1)]);
}

/// Ruling 562: a projector is handed the event alone and answers what it
/// publishes, naming the event; neither message carries its state.
#[test]
fn project_takes_an_event_and_answers_what_it_publishes() {
    let part = |part| ProjectRequest { part: Some(part) };
    let stream = part(project_request::Part::Cover(cover()));
    let event = part(project_request::Part::Event(EventPage::default()));
    round_trip(&stream);
    round_trip(&event);
    assert_eq!(tags(&stream), [ld(1)]);
    assert_eq!(event.encode_to_vec(), [ld(2), 0]);
    let published = ProjectResponse {
        sequence: Some(Sequence::at(4)),
        publish: vec![any("/io.cloudevents.v1.CloudEvent")],
        serialization: None,
    };
    assert_eq!(tags(&published), [ld(1), ld(2)]);
}

/// Decisions 14.96 and 14.97: a stream's events are answered by
/// their sequence, a lone payload by NoSequence; never by position.
#[test]
fn an_upcast_is_keyed_by_sequence_or_no_sequence() {
    let asked = |input| UpcastRequest {
        input: Some(input),
        serialization: None,
    };
    let event = asked(upcast_request::Input::Event(EventPage::default()));
    let lone = asked(upcast_request::Input::LonePayload(any(
        "/table.v1.PlaceBet",
    )));
    round_trip(&event);
    round_trip(&lone);
    // event 1, lone_payload 2.
    assert_eq!(event.encode_to_vec(), [ld(1), 0]);
    assert_eq!(tags(&lone), [ld(2)]);
    round_trip(&UpcastResponse {
        key: Some(upcast_response::Key::Sequence(Sequence::at(4))),
        payload: Some(any("/table.v2.BetPlaced")),
        serialization: None,
    });
    // sequence 1, no_sequence 2, payload 3.
    let keyed = |key| UpcastResponse {
        key: Some(key),
        payload: None,
        serialization: None,
    };
    assert_eq!(
        tags(&keyed(upcast_response::Key::Sequence(Sequence::at(4)))),
        [ld(1)]
    );
    assert_eq!(
        keyed(upcast_response::Key::NoSequence(NoSequence {})).encode_to_vec(),
        [ld(2), 0]
    );
}

#[test]
fn the_messages_are_the_component_package() {
    assert_eq!(
        HandleRequest::full_name(),
        "io.angzarr.component.v1.HandleRequest"
    );
    assert_eq!(
        NoSequence::type_url(),
        "/io.angzarr.component.v1.NoSequence"
    );
}

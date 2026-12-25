//! What each kind of business logic takes and answers (decision 14.78), as
//! the spec shapes it: each request carries core's books, and each answer
//! only what business code decides. Field numbers are contiguous from 1,
//! oneof members included (decision 14.100), so a renumbered field fails
//! here before a peer in another language misreads it.

use angzarr_proto::v1::refused_command::Answer;
use angzarr_proto::v1::{
    command_page, fact_page, ClientProvenance, CommandBook, CommandPage, Cover, EventBook,
    EventPage, FactOrigin, FactPage, ReferenceBook, RefusedCommand, Sequence, Snapshot,
    TargetMoved, Uuid,
};
use angzarr_proto_component::v1::{
    handle_response, output, upcast_request, upcasted, Accepted, HandleRefusalResponse,
    HandleRequest, HandleResponse, NoSequence, Output, ProjectRequest, ProjectResponse,
    ReactRequest, ReactResponse, RecordRequest, RecordResponse, UpcastPages, UpcastRequest,
    UpcastResponse, Upcasted,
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
        ..EventBook::default()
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
    let request = HandleRequest {
        command: Some(command()),
        history: Some(events()),
        recorded_at: Some(prost_types::Timestamp::default()),
        window: vec![EventPage::default()],
    };
    round_trip(&request);
    assert_eq!(tags(&request), [ld(1), ld(2), ld(3), ld(4)]);
    let ok = HandleResponse {
        answer: Some(handle_response::Answer::Accepted(accepted())),
        rules_version: "1.4.2".into(),
    };
    let refused = HandleResponse {
        answer: Some(handle_response::Answer::Refused(any(
            "/table.v1.AlreadyBet",
        ))),
        rules_version: "1.4.2".into(),
    };
    round_trip(&ok);
    round_trip(&refused);
    // accepted 1, refused 2, rules_version 3.
    assert_eq!(tags(&ok), [ld(1), ld(3)]);
    assert_eq!(tags(&refused), [ld(2), ld(3)]);
    // Accepted: events 1, state 2.
    assert_eq!(tags(&accepted()), [ld(1), ld(2)]);
}

/// Decision 14.121: Record takes a fact in its reference book and answers
/// accepted only, so a refused fact cannot be written.
#[test]
fn record_takes_a_reference_book_and_answers_accepted_only() {
    let request = RecordRequest {
        fact: Some(ReferenceBook {
            cover: Some(cover()),
            page: Some(FactPage {
                payload: Some(any("/wallet.v1.FundsCredited")),
                provenance: Some(fact_page::Provenance::External(FactOrigin::default())),
                ..FactPage::default()
            }),
        }),
        history: Some(events()),
        recorded_at: Some(prost_types::Timestamp::default()),
    };
    round_trip(&request);
    assert_eq!(tags(&request), [ld(1), ld(2), ld(3)]);
    let response = RecordResponse {
        accepted: Some(accepted()),
        rules_version: "1.4.2".into(),
    };
    round_trip(&response);
    assert_eq!(tags(&response), [ld(1), ld(2)]);
}

/// One event-handler interface (decision 14.118): React takes one stream's
/// book of one or more events, and each output names the event that caused
/// it, so a batch keeps its derived ids and its refusal callbacks.
#[test]
fn react_takes_one_streams_events_and_each_output_names_its_cause() {
    round_trip(&ReactRequest {
        events: Some(events()),
    });
    let cause = Some(Sequence::at(4));
    let command = Output {
        cover: Some(cover()),
        expected_sequence: Some(Sequence::at(6)),
        body: Some(output::Body::Command(any("/table.v1.SitDown"))),
        cause,
    };
    let fact = Output {
        cover: Some(cover()),
        body: Some(output::Body::Fact(any("/table.v1.Seated"))),
        cause,
        expected_sequence: None,
    };
    // cover 1, command 2, fact 3, cause 4, expected_sequence 5 (a
    // command's alone).
    assert_eq!(tags(&command), [ld(1), ld(2), ld(4), ld(5)]);
    assert_eq!(tags(&fact), [ld(1), ld(3), ld(4)]);
    round_trip(&ReactResponse {
        outputs: vec![command, fact],
    });
}

/// Decisions 14.140, 14.151 and 14.196: HandleRefusal is handed core's
/// RefusedCommand, the trigger, the command and one of what came back (the
/// refusal, or that its target moved past the sequence it stated), and
/// answers its outputs with the state a reactor keeps.
#[test]
fn handle_refusal_takes_a_refusal_or_a_moved_target_and_answers_outputs_and_state() {
    let refused = RefusedCommand {
        trigger: Some(events()),
        command: Some(command()),
        answer: Some(Answer::Refusal(any("/table.v1.AlreadyBet"))),
    };
    round_trip(&refused);
    assert_eq!(tags(&refused), [ld(1), ld(2), ld(3)]);
    let moved = RefusedCommand {
        answer: Some(Answer::Moved(TargetMoved {
            expected: Some(Sequence::at(4)),
            actual: Some(Sequence::at(6)),
        })),
        ..refused
    };
    round_trip(&moved);
    assert_eq!(tags(&moved), [ld(1), ld(2), ld(4)]);
    let answer = HandleRefusalResponse {
        outputs: vec![Output {
            body: Some(output::Body::Fact(any("/player.v1.MoveRefused"))),
            cause: Some(Sequence::at(3)),
            ..Output::default()
        }],
        state: Some(any("/player.v1.Kept")),
    };
    round_trip(&answer);
    assert_eq!(tags(&answer), [ld(1), ld(2)]);
}

/// A projector is handed its entry with the event, and answers a new one, or
/// what it publishes.
#[test]
fn project_takes_an_event_and_its_entry_and_answers_an_entry_or_what_it_publishes() {
    let request = ProjectRequest {
        events: Some(events()),
        state: Some(Snapshot::default()),
    };
    round_trip(&request);
    assert_eq!(tags(&request), [ld(1), ld(2)]);
    let kept = ProjectResponse {
        state: Some(any("/ledger.v1.WalletLedger")),
        ..ProjectResponse::default()
    };
    assert_eq!(tags(&kept), [ld(1)]);
    let published = ProjectResponse {
        publish: vec![any("/io.cloudevents.v1.CloudEvent")],
        ..ProjectResponse::default()
    };
    assert_eq!(tags(&published), [ld(2)]);
}

/// Decisions 14.96 and 14.97: a stream's pages are answered by
/// their sequence, a lone payload by NoSequence; never by position.
#[test]
fn an_upcast_is_keyed_by_sequence_or_no_sequence() {
    let pages = UpcastRequest {
        aggregate: "table".into(),
        input: Some(upcast_request::Input::Pages(UpcastPages {
            events: vec![EventPage::default()],
        })),
    };
    let lone = UpcastRequest {
        aggregate: "table".into(),
        input: Some(upcast_request::Input::LonePayload(any(
            "/table.v1.PlaceBet",
        ))),
    };
    round_trip(&pages);
    round_trip(&lone);
    // aggregate 1, pages 2, lone_payload 3.
    assert_eq!(tags(&pages), [ld(1), ld(2)]);
    assert_eq!(tags(&lone), [ld(1), ld(3)]);
    let response = UpcastResponse {
        pages: vec![
            Upcasted {
                key: Some(upcasted::Key::Sequence(Sequence::at(4))),
                payload: Some(any("/table.v2.BetPlaced")),
            },
            Upcasted {
                key: Some(upcasted::Key::NoSequence(NoSequence {})),
                payload: Some(any("/table.v2.PlaceBet")),
            },
        ],
    };
    round_trip(&response);
    // sequence 1, no_sequence 2, payload 3.
    let keyed = |key| Upcasted {
        key: Some(key),
        payload: None,
    };
    assert_eq!(
        tags(&keyed(upcasted::Key::Sequence(Sequence::at(4)))),
        [ld(1)]
    );
    assert_eq!(
        keyed(upcasted::Key::NoSequence(NoSequence {})).encode_to_vec(),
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

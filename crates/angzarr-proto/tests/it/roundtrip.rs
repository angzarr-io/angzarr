//! Core's messages as the spec shapes them (decisions 14.78 to 14.135):
//! each round-trips, and the field numbers the rewrite assigned
//! (contiguous from 1, in declaration order, oneof members included;
//! decision 14.100) are the ones on the wire.

use std::collections::HashSet;
use std::hash::Hash;

use angzarr_proto::ids::{external_fact_id, reaction_id};
use angzarr_proto::v1::{
    angzarr_dead_letter, command_cause, command_page, component_descriptor, event_meta, event_page,
    fact_cause, fact_page, meta_event, AggregateDescriptor, AngzarrDeadLetter, CallShape,
    ClientCause, ClientProvenance, CommandBook, CommandCause, CommandDescriptor, CommandOptions,
    CommandPage, ComponentDescriptor, ComponentKind, ConflictMode, Cover, DeliveryOutcome,
    Diagnostic, EditionCreated, EditionEnded, EventDescriptor, EventMeta, EventPage, EventRef,
    FactCause, FactDescriptor, FactOptions, FactOrigin, FactPage, Handling, MetaEvent,
    PolicyDescriptor, ProcessManagerDescriptor, Produced, ProjectorDescriptor, ReferenceBook,
    Sequence, Snapshot, StateDescriptor, Uuid,
};
use prost::{Message, Name};

fn uuid(byte: u8) -> Uuid {
    Uuid {
        value: vec![byte; 16].into(),
    }
}

fn any(type_url: &str, value: &[u8]) -> angzarr_proto::Any {
    angzarr_proto::Any {
        type_url: type_url.into(),
        value: value.to_vec().into(),
    }
}

/// An event in a non-main edition, so the nested Cover's edition is on the wire.
fn trigger() -> EventRef {
    EventRef {
        stream: Some(Cover {
            aggregate: "lists".into(),
            root: Some(uuid(0xab)),
            edition: Some("what-if".into()),
        }),
        sequence: Some(Sequence {
            sequence: u64::MAX,
            sub: 1,
            sub_count: None,
        }),
    }
}

fn fact_origin() -> FactOrigin {
    FactOrigin {
        external_id: "pi_1234".into(),
        description: "Stripe webhook".into(),
    }
}

fn round_trip<M: Message + Default>(m: &M) -> M {
    M::decode(m.encode_to_vec().as_slice()).expect("decode")
}

/// The tags of a message's top-level fields, in wire order: each value
/// here is length-delimited and under 128 bytes, so a field is its tag,
/// one length byte and the value.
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

/// Length-delimited tag of field `n`.
const fn ld(n: u8) -> u8 {
    (n << 3) | 2
}

fn handling() -> Handling {
    Handling {
        expected_sequence: Some(Sequence::at(u64::from(u32::MAX) + 1)),
    }
}

fn produced() -> Produced {
    Produced {
        causation: Some(trigger()),
        component: "list-to-draw".into(),
        depth: 3,
    }
}

fn client_command() -> CommandPage {
    CommandPage {
        payload: Some(any("/draws.v1.Draw", &[9])),
        provenance: Some(command_page::Provenance::Client(ClientProvenance {
            handling: Some(handling()),
        })),
        command_id: Some(uuid(0x5e)),
        correlation_id: Some(uuid(0xc0)),
        expected_sequence: None,
    }
}

/// A produced command states its expected sequence on its page: it has no
/// client's Handling to state it in (decision 14.196).
fn produced_command() -> CommandPage {
    CommandPage {
        expected_sequence: Some(Sequence::at(4)),
        provenance: Some(command_page::Provenance::Produced(produced())),
        command_id: Some(reaction_id(&trigger(), "list-to-draw", 2).unwrap()),
        ..client_command()
    }
}

fn external_fact() -> FactPage {
    FactPage {
        payload: Some(any("/payments.v1.PaymentReceived", &[7])),
        provenance: Some(fact_page::Provenance::External(fact_origin())),
        fact_id: Some(external_fact_id("pi_1234")),
        correlation_id: Some(uuid(0xc0)),
    }
}

fn produced_fact() -> FactPage {
    FactPage {
        provenance: Some(fact_page::Provenance::Produced(produced())),
        fact_id: Some(reaction_id(&trigger(), "list-to-draw", 0).unwrap()),
        ..external_fact()
    }
}

fn cover() -> Cover {
    Cover {
        aggregate: "draws".into(),
        root: Some(uuid(0xcd)),
        edition: None, // main timeline (unset)
    }
}

fn book(page: CommandPage) -> CommandBook {
    CommandBook {
        cover: Some(cover()),
        page: Some(page),
    }
}

fn reference(page: FactPage) -> ReferenceBook {
    ReferenceBook {
        cover: Some(cover()),
        page: Some(page),
    }
}

// Decisions 14.119 and 14.121: a command travels in a CommandBook and a fact
// in a ReferenceBook; each page names who sent it, a client's command
// carrying its Handling and an external fact its origin.
#[test]
fn a_command_and_a_fact_each_travel_in_their_own_book_with_their_provenance() {
    for page in [client_command(), produced_command()] {
        let original = book(page);
        assert_eq!(round_trip(&original), original);
    }
    for page in [external_fact(), produced_fact()] {
        let original = reference(page);
        assert_eq!(round_trip(&original), original);
    }
    match round_trip(&client_command()).provenance {
        Some(command_page::Provenance::Client(c)) => assert_eq!(c.handling, Some(handling())),
        other => panic!("expected the client arm, got {other:?}"),
    }
    match round_trip(&produced_fact()).provenance {
        Some(fact_page::Provenance::Produced(p)) => assert_eq!(p, produced()),
        other => panic!("expected the produced arm, got {other:?}"),
    }
    // An external fact's id is derived from its external id.
    assert_eq!(
        external_fact().fact_id.unwrap().to_string(),
        "917f26ae-ea2e-58af-86de-77013a69617e"
    );
}

#[test]
fn page_fields_are_numbered_from_one_in_declaration_order() {
    // CommandPage: payload 1; provenance client 2, produced 3; command_id
    // 4, correlation_id 5, expected_sequence 6 (a produced command's).
    assert_eq!(tags(&client_command()), [ld(1), ld(2), ld(4), ld(5)]);
    assert_eq!(
        tags(&produced_command()),
        [ld(1), ld(3), ld(4), ld(5), ld(6)]
    );
    // FactPage: payload 1; provenance external 2, produced 3; fact_id 4,
    // correlation_id 5.
    assert_eq!(tags(&external_fact()), [ld(1), ld(2), ld(4), ld(5)]);
    assert_eq!(tags(&produced_fact()), [ld(1), ld(3), ld(4), ld(5)]);
    // Produced: causation 1, component 2, depth 3 (a varint).
    let produced = Produced {
        depth: 0,
        ..produced()
    };
    assert_eq!(tags(&produced), [ld(1), ld(2)]);
    assert_eq!(
        Produced {
            depth: 4,
            ..Produced::default()
        }
        .encode_to_vec(),
        [3 << 3, 4]
    );
    // The books: cover 1, page 2, and nothing else.
    assert_eq!(tags(&book(CommandPage::default())), [ld(1), ld(2)]);
    assert_eq!(tags(&reference(FactPage::default())), [ld(1), ld(2)]);
}

#[test]
fn an_absent_expected_sequence_is_distinct_from_zero() {
    assert_eq!(round_trip(&Handling::default()).expected_sequence, None);
    let zero = Handling {
        expected_sequence: Some(Sequence::at(0)),
    };
    assert_eq!(round_trip(&zero).expected_sequence, Some(Sequence::at(0)));
    assert_eq!(zero.encode_to_vec(), [ld(1), 0], "field 1, present at 0");
}

// Decision 14.123: a part of a split event is (sequence, sub); only part
// (n, 0) carries the count, and an unsplit event is its sequence alone.
#[test]
fn a_sequence_is_numbered_sequence_sub_and_count() {
    let head = Sequence {
        sequence: 9,
        sub: 0,
        sub_count: Some(2),
    };
    let second = Sequence {
        sequence: 9,
        sub: 1,
        sub_count: None,
    };
    for part in [&head, &second] {
        assert_eq!(&round_trip(part), part);
    }
    assert_eq!(head.encode_to_vec(), [1 << 3, 9, 3 << 3, 2]);
    assert_eq!(second.encode_to_vec(), [1 << 3, 9, 2 << 3, 1]);
    assert_eq!(Sequence::at(9).encode_to_vec(), [1 << 3, 9]);
}

// Decisions 14.102 and 14.127: an event's causation mirrors its input, the
// command arm or the fact arm, each with the input's id and provenance.
#[test]
fn event_meta_causation_is_a_oneof_of_command_and_fact() {
    let command = EventMeta {
        causation: Some(event_meta::Causation::Command(CommandCause {
            command_id: Some(uuid(1)),
            provenance: Some(command_cause::Provenance::Client(ClientCause {})),
        })),
        correlation_id: Some(uuid(2)),
        recorded_at: Some(prost_types::Timestamp {
            seconds: 1_700_000_001,
            nanos: 0,
        }),
        rules_version: "1.4.2".into(),
    };
    let fact = EventMeta {
        causation: Some(event_meta::Causation::Fact(FactCause {
            fact_id: Some(external_fact_id("pi_1234")),
            provenance: Some(fact_cause::Provenance::External(fact_origin())),
        })),
        ..command.clone()
    };
    let reaction = EventMeta {
        causation: Some(event_meta::Causation::Command(CommandCause {
            command_id: Some(uuid(1)),
            provenance: Some(command_cause::Provenance::Produced(produced())),
        })),
        ..command.clone()
    };
    for meta in [&command, &fact, &reaction] {
        assert_eq!(&round_trip(meta), meta);
    }
    // command 1, fact 2, correlation_id 3, recorded_at 4, rules_version 5.
    assert_eq!(tags(&command), [ld(1), ld(3), ld(4), ld(5)]);
    assert_eq!(tags(&fact), [ld(2), ld(3), ld(4), ld(5)]);
    // CommandCause: command_id 1, client 2, produced 3; FactCause: fact_id
    // 1, external 2, produced 3.
    let cause = |provenance| CommandCause {
        command_id: Some(uuid(1)),
        provenance: Some(provenance),
    };
    assert_eq!(
        tags(&cause(command_cause::Provenance::Client(ClientCause {}))),
        [ld(1), ld(2)]
    );
    assert_eq!(
        tags(&cause(command_cause::Provenance::Produced(
            Produced::default()
        ))),
        [ld(1), ld(3)]
    );
    let fact_cause = |provenance| FactCause {
        fact_id: Some(uuid(1)),
        provenance: Some(provenance),
    };
    assert_eq!(
        tags(&fact_cause(fact_cause::Provenance::External(
            FactOrigin::default()
        ))),
        [ld(1), ld(2)]
    );
    assert_eq!(
        tags(&fact_cause(fact_cause::Provenance::Produced(
            Produced::default()
        ))),
        [ld(1), ld(3)]
    );
}

// Decision 14.106: a page's body is an aggregate's event or a framework
// meta-event, by type, never by type URL.
#[test]
fn an_event_page_body_is_an_event_or_a_meta_event() {
    let event = EventPage {
        body: Some(event_page::Body::Event(any("/orders.v1.OrderPlaced", &[1]))),
        meta: Some(EventMeta::default()),
        // Above u32::MAX: the widened sequence survives the wire.
        sequence: Some(Sequence::at(u64::from(u32::MAX) + 7)),
    };
    let fork = EventPage {
        body: Some(event_page::Body::MetaEvent(MetaEvent {
            kind: Some(meta_event::Kind::Created(EditionCreated { parent: None })),
        })),
        ..event.clone()
    };
    let end = EventPage {
        body: Some(event_page::Body::MetaEvent(MetaEvent {
            kind: Some(meta_event::Kind::Ended(EditionEnded {})),
        })),
        ..event.clone()
    };
    for page in [&event, &fork, &end] {
        assert_eq!(&round_trip(page), page);
    }
    // MetaEvent: created 1, ended 2 (decision 14.129).
    assert_eq!(
        tags(&MetaEvent {
            kind: Some(meta_event::Kind::Ended(EditionEnded {}))
        }),
        [ld(2)]
    );
    // event 1, meta 2, sequence 3 (a Sequence), meta_event 4.
    assert_eq!(
        tags(&EventPage {
            sequence: Some(Sequence::default()),
            ..EventPage::default()
        }),
        [ld(3)]
    );
    let bare = |body| EventPage {
        body: Some(body),
        meta: None,
        sequence: None,
    };
    assert_eq!(
        tags(&bare(event_page::Body::Event(any("/a", &[])))),
        [ld(1)]
    );
    assert_eq!(
        tags(&bare(event_page::Body::MetaEvent(MetaEvent::default()))),
        [ld(4)]
    );
    assert_eq!(
        EventPage {
            meta: Some(EventMeta::default()),
            ..EventPage::default()
        }
        .encode_to_vec(),
        [ld(2), 0]
    );
    // EditionCreated and EditionEnded are empty (decisions 14.107 and
    // 14.129): the page's sequence and cover say where and which edition.
    assert!(EditionCreated { parent: None }.encode_to_vec().is_empty());
    assert!(EditionEnded {}.encode_to_vec().is_empty());
}

#[test]
fn a_snapshot_records_its_state_and_rules_version_in_fields_one_to_three() {
    let original = Snapshot {
        sequence: Some(Sequence::at(u64::from(u32::MAX) + 9)),
        state: Some(any("/draws.v1.DrawState", &[1, 1])),
        rules_version: "1.4.2".into(),
    };
    assert_eq!(round_trip(&original), original);
    assert_eq!(
        Snapshot {
            rules_version: "r".into(),
            ..Snapshot::default()
        }
        .encode_to_vec(),
        [ld(3), 1, b'r']
    );
    assert_eq!(
        Snapshot {
            state: Some(angzarr_proto::Any::default()),
            ..Snapshot::default()
        }
        .encode_to_vec(),
        [ld(2), 0]
    );
}

#[test]
fn a_delivery_outcome_is_applied_or_duplicate() {
    // Decision 14.100: PARKED is gone; a fact that could not be recorded is
    // dead-lettered, never an outcome.
    for (value, number, name) in [
        (
            DeliveryOutcome::Unspecified,
            0,
            "DELIVERY_OUTCOME_UNSPECIFIED",
        ),
        (DeliveryOutcome::Applied, 1, "DELIVERY_OUTCOME_APPLIED"),
        (DeliveryOutcome::Duplicate, 2, "DELIVERY_OUTCOME_DUPLICATE"),
    ] {
        assert_eq!(value as i32, number);
        assert_eq!(value.as_str_name(), name);
    }
    assert_eq!(DeliveryOutcome::try_from(3).ok(), None);
}

// Decisions 14.78 and 14.101: a descriptor's kind is a oneof, each arm
// carrying what that kind has; type identities are names.
#[test]
fn a_component_descriptor_names_its_kind_by_arm() {
    let state = StateDescriptor {
        type_name: "hatpick.v1.ListState".into(),
    };
    let kinds = [
        component_descriptor::Kind::Aggregate(AggregateDescriptor {
            aggregate: "lists".into(),
            state: Some(state.clone()),
            commands: vec![CommandDescriptor {
                type_name: "hatpick.v1.AddItem".into(),
                conflict: ConflictMode::Commutative as i32,
                refuses: vec!["hatpick.v1.ListFull".into()],
                ..Default::default()
            }],
            events: vec![EventDescriptor {
                type_name: "hatpick.v1.ItemAdded".into(),
                commutes_with: vec!["hatpick.v1.NoteAdded".into()],
            }],
            ..Default::default()
        }),
        component_descriptor::Kind::ProcessManager(ProcessManagerDescriptor {
            aggregate: "buy-in".into(),
            state: Some(state),
            input_aggregates: vec!["table".into()],
            starting_types: vec!["io.angzarr.examples.v1.SeatReserved".into()],
            sends: vec!["io.angzarr.examples.v1.HoldFunds".into()],
            ..Default::default()
        }),
        component_descriptor::Kind::Policy(PolicyDescriptor {
            input_aggregates: vec!["order".into()],
            sends: vec!["inventory.v1.ReserveStock".into()],
            per_call: CallShape::Book as i32,
        }),
        component_descriptor::Kind::Projector(ProjectorDescriptor {
            input_aggregates: vec!["wallet".into()],
            accepts_resequenced: true,
            keeps_position: false,
            per_call: CallShape::Event as i32,
        }),
    ];
    for (kind, tag) in kinds.into_iter().zip([ld(3), ld(4), ld(5), ld(6)]) {
        let original = ComponentDescriptor {
            name: "c".into(),
            rules_version: "1.4.2+build.7".into(),
            kind: Some(kind),
        };
        assert_eq!(round_trip(&original), original);
        // name 1, rules_version 2, then the kind's arm.
        assert_eq!(tags(&original), [ld(1), ld(2), tag]);
    }
    assert_eq!(
        StateDescriptor {
            type_name: "a".into()
        }
        .encode_to_vec(),
        [ld(1), 1, b'a']
    );
    // AggregateDescriptor: aggregate 1, state 2, commands 3, events 4,
    // facts 5; CommandDescriptor: type_name 1, conflict 2 (a varint),
    // refuses 3, emits 4.
    assert_eq!(
        tags(&AggregateDescriptor {
            aggregate: "d".into(),
            state: Some(StateDescriptor::default()),
            commands: vec![CommandDescriptor::default()],
            events: vec![EventDescriptor::default()],
            facts: vec![FactDescriptor::default()],
        }),
        [ld(1), ld(2), ld(3), ld(4), ld(5)]
    );
    assert_eq!(
        CommandDescriptor {
            conflict: ConflictMode::AggregateHandles as i32,
            ..CommandDescriptor::default()
        }
        .encode_to_vec(),
        [2 << 3, 1]
    );
    // ComponentKind stays the bare tag dead letters store.
    for (kind, number) in [
        (ComponentKind::Unspecified, 0),
        (ComponentKind::Aggregate, 1),
        (ComponentKind::Policy, 2),
        (ComponentKind::ProcessManager, 3),
        (ComponentKind::Projector, 4),
    ] {
        assert_eq!(kind as i32, number);
    }
}

// Decisions 14.101 and 14.107: a dead letter's why is exactly one of a
// typed refusal, a reason or a transport's own why.
#[test]
fn a_dead_letter_has_one_payload_and_one_why() {
    let reason = Diagnostic::with_text_args(
        "ANGZARR_REASON_HANDLER_UNAVAILABLE",
        [("aggregate".to_string(), "draws".to_string())],
    );
    let whys = [
        angzarr_dead_letter::Why::Refusal(any("/draws.v1.DrawClosed", &[8, 3])),
        angzarr_dead_letter::Why::Reason(reason),
        angzarr_dead_letter::Why::Transport(any(
            "/io.angzarr.transport.distributed.v1.PayloadRetrievalFailed",
            &[],
        )),
    ];
    for (why, tag) in whys.into_iter().zip([ld(3), ld(4), ld(5)]) {
        let original = AngzarrDeadLetter {
            payload: Some(angzarr_dead_letter::Payload::RejectedCommand(book(
                client_command(),
            ))),
            why: Some(why),
            retry_count: 0,
            occurred_at: None,
            source_component: "list-to-draw".into(),
            source_component_kind: ComponentKind::Policy as i32,
        };
        assert_eq!(round_trip(&original), original);
        assert_eq!(original.encode_to_vec()[0], ld(1));
        assert!(original.encode_to_vec().contains(&tag));
    }
    // The payloads: rejected_command 1, rejected_events 2 (a fact is never
    // dead-lettered, decision 14.120).
    let events = AngzarrDeadLetter {
        payload: Some(angzarr_dead_letter::Payload::RejectedEvents(
            angzarr_proto::v1::EventBook::default(),
        )),
        ..AngzarrDeadLetter::default()
    };
    assert_eq!(events.encode_to_vec(), [ld(2), 0]);
    // retry_count 6 (a varint), occurred_at 7, source_component 8, its kind 9.
    let counted = AngzarrDeadLetter {
        retry_count: 2,
        ..AngzarrDeadLetter::default()
    };
    assert_eq!(counted.encode_to_vec(), [6 << 3, 2]);
    let named = AngzarrDeadLetter {
        source_component: "c".into(),
        source_component_kind: ComponentKind::Projector as i32,
        ..AngzarrDeadLetter::default()
    };
    assert_eq!(named.encode_to_vec(), [ld(8), 1, b'c', 9 << 3, 4]);
}

/// Main is unset, not a magic name: an unset edition is absent from the wire
/// and decodes as None (main); a set empty string is a different value on the
/// wire (explicit presence), so a server can refuse it as malformed rather
/// than read it as main; a named edition round-trips.
#[test]
fn edition_unset_is_main_and_a_set_empty_string_is_distinguishable() {
    let cover = |edition: Option<&str>| Cover {
        aggregate: "draws".into(),
        root: Some(uuid(0xcd)),
        edition: edition.map(Into::into),
    };
    let main = cover(None);
    assert_eq!(round_trip(&main).edition, None);
    assert_eq!(Cover::default().edition, None, "the default cover is main");
    let empty = cover(Some(""));
    // Field 3, wire type 2, length 0: present on the wire though empty.
    assert!(empty.encode_to_vec().ends_with(&[ld(3), 0x00]));
    assert_ne!(empty.encode_to_vec(), main.encode_to_vec());
    assert_eq!(round_trip(&empty).edition.as_deref(), Some(""));
    let named = cover(Some("what-if"));
    assert_eq!(round_trip(&named), named);
}

#[test]
fn key_types_are_eq_and_hash_and_bytes_are_shared() {
    // Compile-time: each key type is Eq + Hash (prost derives both for
    // float-free messages). A float added to one fails this build.
    fn key<T: Eq + Hash + Clone>(value: T) -> usize {
        HashSet::from([value.clone(), value]).len()
    }
    assert_eq!(key(uuid(1)), 1);
    assert_eq!(key(trigger()), 1);
    assert_eq!(key(trigger().stream.unwrap()), 1);
    assert_eq!(key(fact_origin()), 1);
    assert_eq!(key(StateDescriptor::default()), 1);

    // `bytes` fields are bytes::Bytes: a clone shares the buffer.
    let id = uuid(7);
    let copy = id.clone();
    let _: &bytes::Bytes = &id.value;
    assert_eq!(id.value.as_ptr(), copy.value.as_ptr());
}

#[test]
fn type_names_are_io_angzarr_v1() {
    assert_eq!(EventPage::full_name(), "io.angzarr.v1.EventPage");
    assert_eq!(EventMeta::full_name(), "io.angzarr.v1.EventMeta");
    assert_eq!(MetaEvent::full_name(), "io.angzarr.v1.MetaEvent");
    assert_eq!(EditionCreated::full_name(), "io.angzarr.v1.EditionCreated");
    assert_eq!(CommandPage::full_name(), "io.angzarr.v1.CommandPage");
    assert_eq!(ReferenceBook::full_name(), "io.angzarr.v1.ReferenceBook");
    // angzarr's type URL prefix is "/" (identity-and-streams.md §1), which
    // is prost's default when no type-name aggregate is configured.
    assert_eq!(EventPage::type_url(), "/io.angzarr.v1.EventPage");
    let b = book(produced_command());
    let packed = angzarr_proto::Any::from_msg(&b).expect("pack");
    assert_eq!(packed.type_url, "/io.angzarr.v1.CommandBook");
    assert_eq!(CommandBook::decode(packed.value).expect("unpack"), b);
}

// Decision 14.91: a fact is declared by its own option, never by a flag on
// a command's.
#[test]
fn a_command_and_a_fact_are_declared_by_their_own_options() {
    let command = CommandOptions {
        component: "io.angzarr.examples.v1.TableState".into(),
        emits: vec!["io.angzarr.examples.v1.BetPlaced".into()],
        refuses: vec!["io.angzarr.examples.v1.AlreadyBet".into()],
        conflict: ConflictMode::Unspecified as i32,
    };
    assert_eq!(round_trip(&command), command);
    assert_eq!(tags(&command)[..], [ld(1), ld(2), ld(3)]);
    // conflict 4, a varint; unset is STRICT (decision 14.122).
    let commutative = CommandOptions {
        conflict: ConflictMode::Commutative as i32,
        ..CommandOptions::default()
    };
    assert_eq!(commutative.encode_to_vec(), [4 << 3, 2]);
    let fact = FactOptions {
        component: "io.angzarr.examples.v1.BuyInState".into(),
        emits: vec!["io.angzarr.examples.v1.FundsHeld".into()],
    };
    assert_eq!(round_trip(&fact), fact);
    assert_eq!(tags(&fact)[..], [ld(1), ld(2)]);
    // The two share component and emits by number.
    let converted = FactOptions::decode(&*command.encode_to_vec()).unwrap();
    assert_eq!(converted.component, command.component);
    assert_eq!(converted.emits, command.emits);
}

use angzarr_proto::v1::angzarr_dead_letter::Payload;
use angzarr_proto::v1::{
    command_page, fact_page, AngzarrDeadLetter, ClientProvenance, CommandBook, CommandPage,
    ComponentKind, Cover, EventBook, FactOrigin, FactPage, Produced, ReadinessCondition,
    ReferenceBook, UndecodablePayload,
};

use super::{Against, CountsAgainst, LetterCount, LetterCounts};

/// A letter holding `payload`, kept by `source`.
fn letter(source: &str, payload: Payload) -> AngzarrDeadLetter {
    AngzarrDeadLetter {
        payload: Some(payload),
        source_component: source.to_string(),
        ..AngzarrDeadLetter::default()
    }
}

fn produced(by: &str) -> Produced {
    Produced {
        component: by.to_string(),
        ..Produced::default()
    }
}

fn command(provenance: command_page::Provenance) -> Payload {
    Payload::RejectedCommand(CommandBook {
        page: Some(CommandPage {
            provenance: Some(provenance),
            ..CommandPage::default()
        }),
        ..CommandBook::default()
    })
}

fn fact(provenance: fact_page::Provenance) -> Payload {
    Payload::RejectedFact(ReferenceBook {
        page: Some(FactPage {
            provenance: Some(provenance),
            ..FactPage::default()
        }),
        ..ReferenceBook::default()
    })
}

/// Why: DEGRADED is failing as a receiver: an event or a refusal a
/// handler failed on counts against the handler that kept it.
#[test]
fn a_receivers_letter_counts_against_its_source_component() {
    let events = letter("summary", Payload::RejectedEvents(EventBook::default()));
    let refusal = letter("fulfil", Payload::RejectedRefusal(Box::default()));
    assert_eq!(events.counts_against(), Some(Against::Receiver("summary")));
    assert_eq!(refusal.counts_against(), Some(Against::Receiver("fulfil")));
}

/// Why: UNDELIVERED is the sender's, never the destination's: a produced
/// command or fact counts against `Produced.component`, though the letter
/// names the aggregate that could not take it.
#[test]
fn a_produced_command_or_fact_counts_against_its_sender_not_its_destination() {
    let sent = command_page::Provenance::Produced(produced("to-inventory"));
    let parked = fact_page::Provenance::Produced(produced("to-ledger"));
    let command = letter("inventory", command(sent));
    let fact = letter("ledger", fact(parked));
    assert_eq!(
        command.counts_against(),
        Some(Against::Sender("to-inventory"))
    );
    assert_eq!(fact.counts_against(), Some(Against::Sender("to-ledger")));
}

/// Why: an outbox entry whose bytes do not decode is its producer's
/// undelivered output (decision 14.160): it counts against
/// `undecodable.component`, whatever the letter's source_component, and
/// one naming no component counts against none.
#[test]
fn an_undecodable_outbox_entry_counts_against_its_producer_as_sender() {
    let undecodable = |component: &str| {
        Payload::Undecodable(UndecodablePayload {
            component: component.to_string(),
            ..UndecodablePayload::default()
        })
    };
    let entry = letter("someone-else", undecodable("to-inventory"));
    assert_eq!(
        entry.counts_against(),
        Some(Against::Sender("to-inventory"))
    );
    assert_eq!(
        letter("to-inventory", undecodable("")).counts_against(),
        None
    );
    let counts = LetterCounts::tally([&entry]);
    assert_eq!(counts.of("to-inventory").undelivered_outputs, 1);
}

/// Why: a client's command and an external fact were sent by no
/// component: their letters count against none.
#[test]
fn a_clients_command_or_an_external_fact_counts_against_no_component() {
    let client = command_page::Provenance::Client(ClientProvenance::default());
    let external = fact_page::Provenance::External(FactOrigin::default());
    assert_eq!(letter("order", command(client)).counts_against(), None);
    assert_eq!(letter("order", fact(external)).counts_against(), None);
    assert_eq!(AngzarrDeadLetter::default().counts_against(), None);
}

/// Why: the counts are per component and per role: one handler's letters
/// as receiver and as sender are kept apart, and another's are its own.
#[test]
fn letters_are_tallied_per_component_as_receiver_and_as_sender() {
    let sent = || command_page::Provenance::Produced(produced("policy"));
    let letters = [
        letter("policy", Payload::RejectedEvents(EventBook::default())),
        letter("inventory", command(sent())),
        letter("inventory", command(sent())),
        letter("summary", Payload::RejectedEvents(EventBook::default())),
    ];
    let counts = LetterCounts::tally(&letters);
    let policy = LetterCount {
        unreplayed_letters: 1,
        undelivered_outputs: 2,
    };
    assert_eq!(counts.of("policy"), policy);
    assert_eq!(counts.of("summary").unreplayed_letters, 1);
    assert_eq!(counts.of("inventory"), LetterCount::default());
}

fn stream() -> Cover {
    Cover {
        aggregate: "order".to_string(),
        ..Cover::default()
    }
}

fn conditions(readiness: &angzarr_proto::v1::ComponentReadiness) -> Vec<ReadinessCondition> {
    readiness.conditions().collect()
}

/// Why: no condition hides another (decision 14.159): behind and holding
/// letters both ways, a handler reports all three, with its counts and its
/// held streams.
#[test]
fn every_condition_that_holds_is_reported_with_the_counts_and_held_streams() {
    let count = LetterCount {
        unreplayed_letters: 2,
        undelivered_outputs: 1,
    };
    let readiness = count.readiness("policy", ComponentKind::Policy, true, vec![stream()]);
    use ReadinessCondition::{Behind, Degraded, Undelivered};
    assert_eq!(conditions(&readiness), [Behind, Degraded, Undelivered]);
    assert_eq!(readiness.component, "policy");
    assert_eq!(readiness.component_kind(), ComponentKind::Policy);
    assert_eq!(
        (readiness.unreplayed_letters, readiness.undelivered_outputs),
        (2, 1)
    );
    assert_eq!(readiness.held_streams, [stream()]);
}

/// Why: an empty set is caught up; a held stream alone makes a handler
/// behind, though its pass finished.
#[test]
fn no_condition_is_caught_up_and_a_held_stream_is_behind() {
    let none = LetterCount::default();
    let caught = none.readiness("summary", ComponentKind::Projector, false, Vec::new());
    assert_eq!(conditions(&caught), []);
    let held = none.readiness("summary", ComponentKind::Projector, false, vec![stream()]);
    assert_eq!(conditions(&held), [ReadinessCondition::Behind]);
}

/// Why: an aggregate reports no condition whatever letters name it: a
/// refusal is an answer, and a command's bug is its sender's.
#[test]
fn an_aggregate_reports_no_condition_and_no_count() {
    let count = LetterCount {
        unreplayed_letters: 3,
        undelivered_outputs: 3,
    };
    let readiness = count.readiness("inventory", ComponentKind::Aggregate, true, vec![stream()]);
    assert_eq!(conditions(&readiness), []);
    assert_eq!(
        (readiness.unreplayed_letters, readiness.undelivered_outputs),
        (0, 0)
    );
    assert_eq!(readiness.held_streams, []);
}

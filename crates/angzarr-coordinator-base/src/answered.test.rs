use angzarr_proto::v1::{Cover, DeliveryOutcome, EventBook, Sequence, Serialization};

use angzarr_proto::Any;

use super::*;

fn book() -> EventBook {
    EventBook {
        cover: Some(Cover {
            aggregate: "player".to_string(),
            ..Cover::default()
        }),
        next_sequence: Some(Sequence::at(3)),
        ..EventBook::default()
    }
}

/// An answer is the events and what the coordinator did with the delivery,
/// the two fields of the distributed transport's `CommandResult`.
#[test]
fn answered_carries_events_and_delivery_outcome() {
    let applied = Answered::applied(book());
    assert_eq!(applied.events, Some(book()));
    assert_eq!(applied.delivery, DeliveryOutcome::Applied);
    assert!(!applied.is_duplicate());

    let duplicate = Answered::duplicate(book());
    assert_eq!(duplicate.events, Some(book()));
    assert_eq!(duplicate.delivery, DeliveryOutcome::Duplicate);
    assert!(duplicate.is_duplicate());
}

/// Nothing reported is no events and UNSPECIFIED, and not a duplicate.
#[test]
fn an_unreported_answer_is_unspecified() {
    let none = Answered::default();
    assert_eq!(none.events, None);
    assert_eq!(none.delivery, DeliveryOutcome::Unspecified);
    assert!(!none.is_duplicate());
    // The wire's names, as the spec writes them.
    assert_eq!(
        DeliveryOutcome::Applied.as_str_name(),
        "DELIVERY_OUTCOME_APPLIED"
    );
    assert_eq!(
        DeliveryOutcome::Duplicate.as_str_name(),
        "DELIVERY_OUTCOME_DUPLICATE"
    );
}

fn refusal() -> Written {
    Written {
        payload: Any {
            type_url: "type.googleapis.com/test.v1.InsufficientFunds".to_string(),
            value: vec![1].into(),
        },
        serialization: Some(Serialization {
            format: "a-format".to_string(),
        }),
    }
}

/// A business answer is accepted or refused, both OK (decision 14.124): a
/// refusal is the typed refusal, packed, and carries no events, no delivery
/// and no status; an accepted answer is what the coordinator did.
#[test]
fn a_business_answer_is_accepted_or_its_typed_refusal() {
    let accepted: Answer = Answer::Accepted(Answered::applied(book()));
    assert_eq!(accepted.accepted(), Some(&Answered::applied(book())));
    assert_eq!(accepted.refused(), None);

    let refused: Answer = Answer::Refused(refusal());
    assert_eq!(refused.accepted(), None);
    assert_eq!(refused.refused(), Some(&refusal()));
}

/// The sync forms answer the same two arms around what they accepted: the
/// refusal passes through as it is, the accepted arm is mapped.
#[test]
fn map_changes_the_accepted_arm_alone() {
    let accepted = Answer::Accepted(Answered::applied(book())).map(|answered| answered.delivery);
    assert_eq!(accepted, Answer::Accepted(DeliveryOutcome::Applied));
    let refused = Answer::<Answered>::Refused(refusal()).map(|answered| answered.delivery);
    assert_eq!(refused, Answer::Refused(refusal()));
}

//! What Delivery answers each of the scheduler's events with.

use angzarr_embedded::angzarr_router::cpb::output::Body;
use angzarr_embedded::v1::{Cover, EventRef, Sequence, StreamDeleted, StreamEnded, Uuid};
use angzarr_embedded::{Any, Timestamp, pack};

use super::*;
use crate::domain::AlarmCancelled;
use crate::wire::alarm_delivery_policy::Follows;

const AT: Timestamp = Timestamp {
    seconds: 900,
    nanos: 7,
};

fn cover(aggregate: &str, root: u8) -> Cover {
    Cover {
        aggregate: aggregate.to_string(),
        root: Some(Uuid::from_bytes([root; 16])),
        edition: None,
    }
}

/// What Delivery answers `event` with.
fn answered(event: &Any) -> Option<Vec<Output>> {
    let trigger = EventRef {
        stream: Some(cover("scheduler", 1)),
        sequence: Some(Sequence::at(3)),
    };
    let ctx = PolicyContext::new(trigger, Uuid::from_bytes([0xcc; 16]), AT);
    let answered = Delivery.on_event(&Received::packed(event), &ctx);
    answered.expect("an answer")
}

fn fired(target: Cover) -> Any {
    pack_message(AlarmFired {
        target,
        alarm_id: "payment".to_string(),
        at: AT,
    })
}

/// Why (C-1920): one policy tells every target, of whichever aggregate, so whom
/// it tells is what the event says, and the fact names the alarm and the instant
/// that it was set for.
#[test]
fn an_alarm_that_fired_is_told_to_its_target() {
    let told = RecordAlarm {
        alarm_id: "payment".to_string(),
        at: AT,
    };
    for target in [cover("order", 2), cover("payment", 3)] {
        let outputs = answered(&fired(target.clone())).expect("handled");
        let [output] = &outputs[..] else {
            panic!("one fact: {outputs:?}");
        };
        assert_eq!(output.cover, Some(target));
        assert_eq!(output.body, Some(Body::Fact(pack_message(told.clone()))));
    }
}

/// Why: a scheduler's stream that is over has nobody left to tell, and an answer
/// left unwritten would be a dead letter for each; of its other events it follows
/// none.
#[test]
fn an_end_tells_nobody() {
    for over in [
        pack(&StreamDeleted::default()),
        pack(&StreamEnded::default()),
    ] {
        assert_eq!(answered(&over), Some(Vec::new()));
    }
    let alarm_id = "payment".to_string();
    assert_eq!(answered(&pack_message(AlarmCancelled { alarm_id })), None);
}

/// Why: an event that does not decode is a defect, and is kept as a dead letter:
/// passed over, its target would never be told.
#[test]
fn an_undecodable_event_is_a_failure() {
    let mut broken = fired(cover("order", 2));
    broken.value = vec![0x08].into();
    let ctx = PolicyContext::new(EventRef::default(), Uuid::default(), AT);
    let answered = Delivery.on_event(&Received::packed(&broken), &ctx);
    assert!(answered.is_err());
}

/// Why: Delivery is written by hand, so what it answers is held to what the
/// specification declares that it follows. An event added there stops this from
/// compiling; one that Delivery does not answer would be passed over in silence.
#[test]
fn every_event_that_its_declaration_follows_is_answered() {
    let fired = AlarmFired {
        target: cover("order", 2),
        alarm_id: "payment".to_string(),
        at: AT,
    };
    let declared = Follows {
        alarm_fired: Some(fired.into()),
    };
    let followed = declared.alarm_fired.as_ref().map(pack).expect("an event");
    assert!(answered(&followed).is_some());
}

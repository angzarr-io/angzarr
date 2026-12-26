//! The scheduler that an application adds (policy_addressing.feature): its own
//! components, those of the package angzarr-scheduler, on the scenario's App,
//! the list in its file.

use angzarr_embedded::markup::AggregateRoot as _;
use angzarr_embedded::v1::Cover;
use angzarr_embedded::Timestamp;
use angzarr_scheduler::scheduler_of;
use angzarr_scheduler::wire::ArmAlarm;
use prost::Message as _;

use crate::tests::bind::{done, given, then, Binding, Captures as _};
use crate::tests::failed_messages::from_orders;
use crate::tests::policies::{reaction, Header};
use crate::tests::policy::{locked, Reaction, Root};
use crate::tests::policy_facts::{alerted, the_events_letter};
use crate::tests::world::Coordinator;

/// The scheduler's aggregate.
const SCHEDULER: &str = "scheduler";

/// This module's steps, bound.
pub(crate) const STEPS: &[Binding<Coordinator>] = &[
    // C-2264
    given(
        r#"^an application that contains the scheduler, and a policy "(\w+)" from "order" that answers (\w+) with an ArmAlarm (.+)$"#,
        |w, c| {
            let header = Header {
                output: SCHEDULER.to_string(),
                ..from_orders(c.arg(0))
            };
            let faulty = faulty(&w.cover("order", "order-1"), c.text(2));
            arms(w, &header, c.text(1), &faulty);
            done()
        },
    ),
    then(
        r#"^a dead letter holds that event for "(\w+)", and an alert is raised$"#,
        |w, c| {
            let why = w.row["fault"].clone();
            the_events_letter(w, "OrderPlaced", refusal(&why));
            assert_eq!(w.letters()[0].handler, c.text(0));
            alerted(w);
            done()
        },
    ),
    then(r"^no alarm is set$", |w, _| {
        assert_eq!(w.store_covers(SCHEDULER), []);
        done()
    }),
];

/// The alarm of `target` with the fault that `words` say.
fn faulty(target: &Cover, words: &str) -> ArmAlarm {
    let sound = ArmAlarm {
        target: Some(target.clone()),
        alarm_id: "payment".to_string(),
        at: Some(Timestamp {
            seconds: 1_700_000_900,
            nanos: 0,
        }),
    };
    match words {
        "that has no instant" => ArmAlarm { at: None, ..sound },
        "that has no name" => ArmAlarm {
            alarm_id: String::new(),
            ..sound
        },
        "whose target names no stream" => ArmAlarm {
            target: Some(Cover {
                root: None,
                ..target.clone()
            }),
            ..sound
        },
        other => panic!("a fault: {other}"),
    }
}

/// The code or the arg that the scheduler refuses that alarm with: of an instant
/// it is the decoder that says so, before the scheduler is asked.
fn refusal(words: &str) -> &'static str {
    match words {
        "that has no instant" => "io.angzarr.scheduler.v1.ArmAlarm",
        "that has no name" => "angzarr-scheduler-alarm-without-name",
        "whose target names no stream" => "angzarr-scheduler-alarm-without-target",
        other => panic!("a fault: {other}"),
    }
}

/// The policy answers `event` with `alarm`, sent to the scheduler's stream for
/// its target, in an application that contains the scheduler.
fn arms(w: &mut Coordinator, header: &Header, event: &str, alarm: &ArmAlarm) {
    let script = w.policy(&header.name, &header.input, &header.output);
    // The scheduler is the package's own, not one that a scenario scripts.
    w.absent.insert(SCHEDULER.to_string());
    w.hosted().scheduled = true;
    let target = alarm.target.as_ref().expect("a target");
    let stream = scheduler_of(target).uuid().to_string();
    locked(&script).reactions.push(Reaction {
        holding: alarm.encode_to_vec(),
        ..reaction(event, SCHEDULER, "ArmAlarm", Root::Named(stream))
    });
}

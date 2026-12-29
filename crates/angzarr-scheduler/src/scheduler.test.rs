//! What the scheduler decides, one target's stream at a time, on the kernel in
//! memory. Every test names an alarm by a constant, as an author does.

use angzarr_embedded::testing::{Attended, Harness, Ready as _};
use angzarr_embedded::v1::{FactOrigin, ReferenceBook, Uuid};
use angzarr_embedded::{Failure, Kernel, Recovery, ReferenceBookExt as _, Settings, WireError};

use super::*;

const PAYMENT: &str = "payment";
const REMINDER: &str = "reminder";

/// The stream that is told: one order.
fn order() -> Cover {
    Cover {
        aggregate: "order".to_string(),
        root: Some(Uuid::from_bytes([0x11; 16])),
        edition: None,
    }
}

fn at(seconds: i64) -> Timestamp {
    Timestamp::constant(seconds, 0)
}

/// The scheduler's stream for [`order`], empty.
fn scheduler() -> Harness<Scheduler> {
    let mut registry = Registry::new();
    register(&mut registry).expect("registered");
    let stream = Cover {
        aggregate: "scheduler".to_string(),
        root: Some(scheduler_of(&order()).uuid().clone()),
        edition: None,
    };
    Harness::new(registry, stream)
}

fn arm(name: &str, seconds: i64) -> ArmAlarm {
    ArmAlarm {
        target: order(),
        alarm_id: name.to_string(),
        at: at(seconds),
    }
}

fn cancel(name: &str) -> CancelAlarm {
    CancelAlarm {
        target: order(),
        alarm_id: name.to_string(),
    }
}

fn armed(name: &str, seconds: i64) -> SchedulerAggregateEvent {
    let armed = AlarmArmed {
        target: order(),
        alarm_id: name.to_string(),
        at: at(seconds),
    };
    armed.into()
}

fn fired(name: &str, seconds: i64) -> SchedulerAggregateEvent {
    let fired = AlarmFired {
        target: order(),
        alarm_id: name.to_string(),
        at: at(seconds),
    };
    fired.into()
}

fn cancelled(name: &str) -> SchedulerAggregateEvent {
    let cancelled = AlarmCancelled {
        alarm_id: name.to_string(),
    };
    cancelled.into()
}

/// What the scheduler records when it is told that the alarm `name`, set by the
/// event at `sequence`, is due: as the clock tells it, its id the sequence.
fn on_due(on: &Harness<Scheduler>, name: &str, sequence: u64) -> Vec<SchedulerAggregateEvent> {
    let due = RecordAlarmDue {
        alarm_id: name.to_string(),
        armed_at_sequence: Sequence::at(sequence),
    };
    let origin = FactOrigin {
        external_id: sequence.to_string(),
        ..FactOrigin::default()
    };
    let before = on.pages().len();
    let book = ReferenceBook::fact(on.cover().clone(), pack_message(due), origin);
    let kernel = Attended::new(Kernel::new(Settings::new(std::sync::Arc::new({
        let mut registry = Registry::new();
        register(&mut registry).expect("registered");
        registry
    }))));
    let told = kernel.record::<Scheduler, _>(on.store(), book, at(1_000));
    told.ready().expect("a due alarm is never refused");
    let recorded = on.pages().split_off(before);
    let events = recorded
        .iter()
        .filter_map(angzarr_embedded::angzarr_router::page_event);
    events
        .map(|event| angzarr_embedded::Payload::from_any(event).expect("the scheduler's event"))
        .collect()
}

/// What `command` failed with, for good: its key and args.
#[track_caller]
fn failed(on: &mut Harness<Scheduler>, command: impl Into<SchedulerAggregateCommand>) -> String {
    let handled = on.when(command).handled();
    let Err(Failure::Kernel(error)) = handled else {
        panic!("its sender's failure, not {handled:?}");
    };
    assert_eq!(error.recovery(), Recovery::Bug, "{error}");
    error.to_string()
}

/// Why: every language's scheduler computes the same stream for a target, or an
/// alarm set by one is cancelled on another's stream (scheduler.md, section 2).
/// The value is the UUIDv5 of "scheduler:order/11111111-...", computed apart from
/// this code.
#[test]
fn a_target_has_one_scheduler_stream() {
    let root = scheduler_of(&order()).uuid().to_string();
    assert_eq!(root, "18ce60c5-7346-503c-b0c5-ca84f9b3263a");
    let payment = Cover {
        aggregate: "payment".to_string(),
        ..order()
    };
    assert_ne!(scheduler_of(&payment), scheduler_of(&order()));
}

/// Why: setting an alarm records whom to tell, of what and when: all that the
/// list and the firing have to go by.
#[test]
fn an_alarm_is_set() {
    let events = scheduler().when(arm(PAYMENT, 900)).events();
    assert_eq!(events, [armed(PAYMENT, 900)]);
}

/// Why (C-1921, C-2265): an alarm that moved is set anew, so that the old
/// instant counts no more; one set for the instant that it has already is left
/// as it is, or each repeat would change the event that a due alarm is known by.
#[test]
fn an_alarm_set_again_moves_and_for_the_same_instant_stays() {
    let mut on = scheduler();
    on.given([armed(PAYMENT, 900)]);
    assert_eq!(on.when(arm(PAYMENT, 900)).events(), []);
    assert_eq!(on.when(arm(PAYMENT, 600)).events(), [armed(PAYMENT, 600)]);
}

/// Why (C-1923): an alarm that fired is no longer set, so the same instant is a
/// new wish, and the target would otherwise wait for ever.
#[test]
fn an_alarm_that_fired_is_set_again_for_the_same_instant() {
    let mut on = scheduler();
    on.given([armed(PAYMENT, 900), fired(PAYMENT, 900)]);
    assert_eq!(on.when(arm(PAYMENT, 900)).events(), [armed(PAYMENT, 900)]);
}

/// Why (C-1924, C-1925): a cancel withdraws the alarm that it names and no other,
/// and one that is not set, whether never, fired or cancelled, is no error: the
/// sender cannot know which came first.
#[test]
fn a_cancel_withdraws_its_alarm_or_records_nothing() {
    let mut on = scheduler();
    on.given([armed(PAYMENT, 900), armed(REMINDER, 900)]);
    assert_eq!(on.when(cancel(PAYMENT)).events(), [cancelled(PAYMENT)]);
    assert_eq!(on.when(cancel(PAYMENT)).events(), []);
    assert_eq!(on_due(&on, REMINDER, 1), [fired(REMINDER, 900)]);
    assert_eq!(on.when(cancel(REMINDER)).events(), []);
    assert_eq!(scheduler().when(cancel(PAYMENT)).events(), []);
}

/// Why (C-1920): the event names the target and the instant that the alarm was
/// set for, since who tells the target sees nothing else.
#[test]
fn a_due_alarm_fires() {
    let mut on = scheduler();
    on.given([armed(PAYMENT, 900)]);
    assert_eq!(on_due(&on, PAYMENT, 0), [fired(PAYMENT, 900)]);
}

/// Why (C-1921, C-1928): the clock reads a list that may be behind, so it may
/// say that an alarm is due which has moved, fired or been cancelled. Only the
/// setting that stands may fire, and only once.
#[test]
fn a_due_that_names_another_setting_is_passed_over() {
    let mut on = scheduler();
    on.given([armed(PAYMENT, 900), armed(PAYMENT, 1_200)]);
    assert_eq!(on_due(&on, PAYMENT, 0), [], "it moved");
    assert_eq!(on_due(&on, REMINDER, 1), [], "it was never set");
    assert_eq!(on_due(&on, PAYMENT, 1), [fired(PAYMENT, 1_200)]);
    on.given([armed(PAYMENT, 1_200)]);
    assert_eq!(on_due(&on, PAYMENT, 2), [], "that event set none");
    assert_eq!(on.when(cancel(PAYMENT)).events(), [cancelled(PAYMENT)]);
    assert_eq!(on_due(&on, PAYMENT, 3), [], "it was cancelled");
}

/// Why (C-1926, C-2264, C-2309): an alarm without its name or its target is a
/// mistake in the policy that sent it. Refused, it would look like a business
/// answer; accepted, it would never reach anybody: so it fails for good, says
/// which, and sets nothing.
#[test]
fn an_alarm_without_its_name_or_target_is_its_senders_failure() {
    let mut on = scheduler();
    let nameless = "angzarr-scheduler-alarm-without-name";
    let homeless = "angzarr-scheduler-alarm-without-target";
    assert!(failed(&mut on, arm("", 900)).contains(nameless));
    assert!(failed(&mut on, cancel("")).contains(nameless));
    let no_aggregate = Cover {
        aggregate: String::new(),
        ..order()
    };
    let no_root = Cover {
        root: None,
        ..order()
    };
    let short_root = Cover {
        root: Some(Uuid {
            value: vec![1].into(),
        }),
        ..order()
    };
    let nul_aggregate = Cover {
        aggregate: "or\0der".to_string(),
        ..order()
    };
    for target in [no_aggregate, nul_aggregate, no_root, short_root] {
        let lost = ArmAlarm {
            target,
            ..arm(PAYMENT, 900)
        };
        assert!(failed(&mut on, lost).contains(homeless));
    }
    assert_eq!(on.pages(), []);
}

/// Why: the list keeps the name in a key of its table. Postgres takes neither a NUL nor
/// a very long one, and the row that it refuses keeps every later alarm of the same
/// target out of the list too. So it fails for its sender, on every database alike. The
/// cancel of such a name finds nothing set, as any other would.
#[test]
fn an_alarm_whose_name_a_database_cannot_keep_is_its_senders_failure() {
    let mut on = scheduler();
    let longest = "n".repeat(LONGEST_NAME);
    for name in ["pay\0ment", &format!("{longest}n")] {
        let unfit = failed(&mut on, arm(name, 900));
        assert!(
            unfit.contains("angzarr-scheduler-alarm-name-unfit"),
            "{unfit}"
        );
        assert_eq!(on.when(cancel(name)).events(), []);
    }
    assert_eq!(on.pages(), []);
    assert_eq!(on.when(arm(&longest, 900)).events(), [armed(&longest, 900)]);
}

/// Why (SCHED-FIRE-001, C-1069): the list sorts an instant by its seconds, then its
/// nanos, so one whose nanos make up a second or more would come before instants
/// that it is after, and its alarm would fire early. It is no instant (Timestamp's
/// own definition): its sender's failure (ruling 543), and the refusal names the
/// field, since "it is absent" sends its reader looking for an `at` that is there.
#[test]
fn an_alarm_whose_nanos_are_out_of_range_is_refused_naming_its_instant() {
    let of = |nanos| crate::wire::ArmAlarm {
        target: Some(order()),
        alarm_id: PAYMENT.to_string(),
        at: Some(prost_types::Timestamp {
            seconds: 900,
            nanos,
        }),
    };
    for nanos in [-1, 1_000_000_000, i32::MIN, i32::MAX] {
        let refused = ArmAlarm::try_from(of(nanos));
        let impossible = WireError::NotATime {
            message: "io.angzarr.scheduler.v1.ArmAlarm",
            field: "at",
        };
        assert_eq!(refused.unwrap_err(), impossible, "{nanos}");
    }
    let mut on = scheduler();
    for nanos in [0, 999_999_999] {
        let armed = ArmAlarm::try_from(of(nanos)).expect("an instant");
        assert_eq!(on.when(armed).events().len(), 1, "{nanos}");
    }
}

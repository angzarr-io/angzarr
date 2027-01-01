//! The scheduler that an application adds (scheduler.feature, policy_addressing.feature
//! and component_admission.feature): its own components, those of the package
//! angzarr-scheduler, on the scenario's App, the list in its file, and its clock,
//! run as a host runs it ([`crate::tests::ticking`]).
//!
//! The time is moved by hand, a minute at most at once, which is the longest that
//! the clock waits, and each move ends when the clock has looked and the App has
//! done what came of it: so what did not happen by then does not.

use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use angzarr_embedded::angzarr_bus::Failed;
use angzarr_embedded::angzarr_ports::faulty::At;
use angzarr_embedded::log;
use angzarr_embedded::markup::AggregateRoot as _;
use angzarr_embedded::v1::{fact_page, CommandBook, Cover, Uuid};
use angzarr_embedded::{
    pack, Accepted, CommandBookExt as _, Input, KernelError, Time as _, TimeLimit, Timestamp,
    WireTime,
};
use angzarr_proto_status::from_status;
use angzarr_proto_transport_distributed::v1::subscribe_request::Target;
use angzarr_proto_transport_distributed::v1::AggregateFrom;
use angzarr_scheduler::domain::{SchedulerAggregateClient, SchedulerAggregateEvent};
use angzarr_scheduler::scheduler_of;
use angzarr_scheduler::wire::{ArmAlarm, CancelAlarm, RecordAlarm};
use angzarr_scheduler::SchedulerError;
use prost::Message;
use tonic::Status;

use crate::tests::bind::{done, given, then, when, Binding, Captures as _};
use crate::tests::failed_messages::away;
use crate::tests::hosted::{until, Running};
use crate::tests::messages::sends;
use crate::tests::policies::reaction;
use crate::tests::policy::{bare, locked, Reaction, Root};
use crate::tests::policy_facts::{alerted, the_events_letter};
use crate::tests::world::{root, Coordinator};

/// The scheduler's streams, and its list and its policy by name.
const SCHEDULER: &str = "scheduler";
const LIST: &str = "projector-scheduler-list";
const DELIVERY: &str = "policy-scheduler-delivery";

/// The fact that an aggregate that takes alarms has a handler for.
pub(crate) const RECORD_ALARM: &str = "io.angzarr.scheduler.v1.RecordAlarm";

/// The midnight before the hours that the scenarios name, since the epoch.
const MIDNIGHT: Duration = Duration::from_secs(1_699_920_000);

/// The longest that the clock waits, unless its platform says otherwise.
const MINUTE: Duration = Duration::from_secs(60);

/// Longer than any pause between two tries that the scenarios here let pass, and shorter than
/// the time of a step.
const A_PAUSE: Duration = Duration::from_secs(30);

/// What a scenario of alarms keeps between its steps.
#[derive(Default)]
pub(crate) struct Schedule {
    /// The alarm that the steps speak of, by its target and its name, and the
    /// target that they spoke of first.
    spoken: Option<(Cover, String)>,
    target: Option<Cover>,
    /// How many messages the steps sent to the scheduler.
    sent: u32,
    /// How many events the scheduler recorded for the last of them.
    recorded: usize,
    /// What a policy's message to the scheduler is refused for.
    refusal: &'static str,
    /// The aggregate that is retired once its alarm is set.
    retires: Option<String>,
    /// Another copy of the application, on the same file.
    copy: Option<Running>,
    /// How many facts were given by the first of the moments that a When names.
    first: usize,
    /// What a subscriber was told as its subscription ended.
    last_word: Option<Status>,
}

/// A `RecordAlarm` that an aggregate was given.
#[derive(Clone, Debug, PartialEq)]
struct Told {
    target: Cover,
    alarm: String,
    at: Option<Timestamp>,
    id: Option<Uuid>,
    correlation: Option<Uuid>,
}

/// This module's steps, bound.
pub(crate) const STEPS: &[Binding<Coordinator>] = &[
    // C-2264
    given(
        r#"^an application that contains the scheduler, and a policy "(\w+)" from "order" that answers (\w+) with an ArmAlarm (.+)$"#,
        |w, c| {
            // The scheduler is the package's own, not one that a scenario scripts.
            w.absent.insert(SCHEDULER.to_string());
            w.hosted().scheduled = true;
            let faulty = faulty(&w.cover("order", "order-1"), c.text(2));
            let arm = answered(c.text(1), "ArmAlarm", &faulty.target, &faulty);
            answers(w, c.text(0), arm);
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
    // C-1069
    when(
        r"^a client sends an ArmAlarm command for an instant that does not exist, of two billion nanoseconds$",
        |w, _| {
            Box::pin(async move {
                w.absent.insert(SCHEDULER.to_string());
                w.hosted().scheduled = true;
                let target = w.cover("order", "order-1");
                let arm = ArmAlarm {
                    target: Some(target.clone()),
                    alarm_id: "payment".to_string(),
                    at: Some(prost_types::Timestamp {
                        seconds: 0,
                        nanos: 2_000_000_000,
                    }),
                };
                let (_, id) = w.next_sample();
                let arm = CommandBook::command(schedule(&target), pack(&arm)).with_id(id);
                sends(w, arm.into()).await;
            })
        },
    ),
    then(r"^no alarm is set$", |w, _| {
        assert_eq!(w.store_covers(SCHEDULER), []);
        done()
    }),
    // scheduler.feature
    given(
        r"^an application that contains the scheduler, whose platform says that it is (\d\d:\d\d)$",
        |w, c| {
            w.absent.insert(SCHEDULER.to_string());
            w.hosted().scheduled = true;
            w.hosted().says(hour(c.text(0)));
            done()
        },
    ),
    given(
        r#"^an "(\w+)" aggregate and a "(\w+)" aggregate, which both take alarms$"#,
        |w, c| {
            for aggregate in [c.text(0), c.text(1)] {
                w.business(aggregate).declare_fact(RECORD_ALARM);
            }
            done()
        },
    ),
    given(
        r#"^the alarm "(\w+)" of (\w+) "([\w-]+)" is set for (\d\d:\d\d)(?:, and the scheduler waits for it)?$"#,
        |w, c| {
            let target = w.cover(c.text(1), c.text(2));
            sets(w, &target, c.text(0), c.text(3));
            done()
        },
    ),
    when(
        r#"^the alarm "(\w+)" of (\w+) "([\w-]+)" is set for (\d\d:\d\d)$"#,
        |w, c| {
            let target = w.cover(c.text(1), c.text(2));
            sets(w, &target, c.text(0), c.text(3));
            done()
        },
    ),
    given(
        r#"^the alarm "(\w+)" of order "([\w-]+)" was set for (\d\d:\d\d), and then set again for (.+)$"#,
        |w, c| {
            let target = w.cover("order", c.text(1));
            let new_time = w.resolve(c.text(3));
            sets(w, &target, c.text(0), c.text(2));
            sets(w, &target, c.text(0), &new_time);
            done()
        },
    ),
    given(
        r#"^the alarm "(\w+)" of order "([\w-]+)" was set for (\d\d:\d\d) and has fired$"#,
        |w, c| {
            let target = w.cover("order", c.text(1));
            sets(w, &target, c.text(0), c.text(2));
            reaches(w, c.text(2));
            assert_eq!(told(w).len(), 1);
            done()
        },
    ),
    given(
        r#"^the alarms "(\w+)" and "(\w+)" of order "([\w-]+)" are both set for (\d\d:\d\d)$"#,
        |w, c| {
            let target = w.cover("order", c.text(2));
            for alarm in [c.text(0), c.text(1)] {
                sets(w, &target, alarm, c.text(3));
            }
            done()
        },
    ),
    given(
        r#"^the alarms "(\w+)" of order "([\w-]+)", set for (\d\d:\d\d), and "(\w+)" of order "([\w-]+)", set for (\d\d:\d\d)$"#,
        |w, c| {
            for (alarm, order, at) in [(0, 1, 2), (3, 4, 5)] {
                let target = w.cover("order", c.text(order));
                sets(w, &target, c.text(alarm), c.text(at));
            }
            done()
        },
    ),
    given(
        r#"^the alarm "(\w+)" of (\w+) "([\w-]+)" is set for (\d\d:\d\d), and the alarm "(\w+)" of order "([\w-]+)" for (\d\d:\d\d)$"#,
        |w, c| {
            let first = w.cover(c.text(1), c.text(2));
            sets(w, &first, c.text(0), c.text(3));
            let second = w.cover("order", c.text(5));
            sets(w, &second, c.text(4), c.text(6));
            if let Some(retired) = w.apps.alarms.retires.take() {
                w.hosted().stops();
                w.absent.insert(retired);
            }
            done()
        },
    ),
    given(
        r#"^the alarm "(\w+)" of order "([\w-]+)" (was never set|has fired|was cancelled a moment ago)$"#,
        |w, c| {
            let target = w.cover("order", c.text(1));
            match c.text(2) {
                "was never set" => speaks_of(w, &target, c.text(0)),
                "has fired" => {
                    sets(w, &target, c.text(0), "10:15");
                    reaches(w, "10:15");
                }
                _ => {
                    sets(w, &target, c.text(0), "10:15");
                    cancels(w, c.text(0));
                }
            }
            done()
        },
    ),
    given(r#"^"(\w+)" was cancelled at (\d\d:\d\d)$"#, |w, c| {
        reaches(w, c.text(1));
        cancels(w, c.text(0));
        assert_eq!(w.apps.alarms.recorded, 1);
        done()
    }),
    given(r"^the application was stopped at (\d\d:\d\d)$", |w, c| {
        reaches(w, c.text(0));
        w.hosted().stops();
        done()
    }),
    given(
        r#"^a policy "(\w+)" from "order" answers OrderPlaced with an alarm (.+)$"#,
        |w, c| {
            let words = match c.text(1) {
                r#""remind" for order "order-1" that names no time"# => "that has no instant",
                r#"for order "order-1" and 10:30 that has no name"# => "that has no name",
                r#""remind" for 10:30 whose target names no stream"# => {
                    "whose target names no stream"
                }
                other => panic!("what it lacks: {other}"),
            };
            let faulty = faulty(&w.cover("order", "order-1"), words);
            w.apps.alarms.refusal = refusal(words);
            let arm = answered("OrderPlaced", "ArmAlarm", &faulty.target, &faulty);
            answers(w, c.text(0), arm);
            done()
        },
    ),
    given(
        r#"^a policy "(\w+)" from "order" answers OrderPaid with a cancel that names no alarm$"#,
        |w, c| {
            let nameless = CancelAlarm {
                target: Some(w.cover("order", "order-1")),
                alarm_id: String::new(),
            };
            w.apps.alarms.refusal = refusal("that has no name");
            let cancel = answered("OrderPaid", "CancelAlarm", &nameless.target, &nameless);
            answers(w, c.text(0), cancel);
            done()
        },
    ),
    given(
        r#"^a policy "(\w+)" from "order" that answers OrderPlaced with an alarm for that order$"#,
        |w, c| {
            let script = w.policy(c.text(0), "order", SCHEDULER);
            locked(&script).sends = Some(vec!["ArmAlarm".to_string()]);
            w.business("order").sent("RecordOrderPlaced");
            done()
        },
    ),
    given(
        r#"^order "([\w-]+)" recorded OrderPlaced under correlation "([^"]+)", and order "([\w-]+)" under correlation "([^"]+)"$"#,
        |w, c| {
            Box::pin(async move {
                placed_under(w, c.text(0), c.text(1)).await;
                placed_under(w, c.text(2), c.text(3)).await;
            })
        },
    ),
    given(r#"^the "(\w+)" aggregate cannot be reached$"#, |w, c| {
        let target = w.apps.alarms.target.clone().expect("an alarm");
        assert_eq!(target.aggregate, c.text(0));
        let unreached = (target.root.expect("a root"), away());
        w.business(c.text(0)).turns_away(Some(unreached));
        // What tells it waits for as long as it takes.
        w.hosted().settles = false;
        done()
    }),
    given(
        r#"^the scheduler fails each time it is told that "(\w+)" is due$"#,
        |w, c| {
            w.hosted().stops();
            w.hosted().runs.fails = Some(c.arg(0));
            done()
        },
    ),
    given(r#"^a "(\w+)" aggregate that <takes none>$"#, |w, c| {
        w.aggregate(c.text(0));
        match &*w.resolve("<takes none>") {
            "does not take alarms" => {}
            "was retired after the alarm had been set" => {
                w.apps.alarms.retires = Some(c.arg(0));
            }
            other => panic!("it takes none: {other}"),
        }
        done()
    }),
    given(
        r"^the platform (?:names no longest pause|names a longest pause of (\d+) seconds)$",
        |w, c| {
            if !c.text(0).is_empty() {
                w.hosted().stops();
                w.hosted().runs.pause = Some(Duration::from_secs(c.arg(0)));
            }
            w.started();
            rests(w);
            done()
        },
    ),
    given(
        r#"^the alarms of a thousand orders were set, and all but that of order "([\w-]+)" have fired or been cancelled$"#,
        |w, c| {
            a_thousand(w, c.text(0));
            done()
        },
    ),
    when(r"^the scheduler finds it due at (\d\d:\d\d)$", |w, c| {
        w.hosted().says(hour(c.text(0)) - MINUTE);
        passes(w, MINUTE);
        done()
    }),
    when(r"^the time goes from 10:00 to (\d\d:\d\d)$", |w, c| {
        reaches(w, c.text(0));
        done()
    }),
    when(r"^(\d\d:\d\d) is reached$", |w, c| {
        if !w.hosted().settles {
            // Before the clock goes on, or the call would run out of its time.
            reaches(w, "10:15");
            until("the one that is away is tried", || is_tried(w));
        }
        reaches(w, c.text(0));
        done()
    }),
    when(
        r"^it is set again for (\d\d:\d\d)(, and that time is reached)?$",
        |w, c| {
            let (target, alarm) = w.apps.alarms.spoken.clone().expect("an alarm");
            sets(w, &target, &alarm, c.text(0));
            if !c.text(1).is_empty() {
                reaches(w, c.text(0));
            }
            done()
        },
    ),
    when(r#"^"(\w+)" is cancelled$"#, |w, c| {
        cancels(w, c.text(0));
        done()
    }),
    when(
        r"^the scheduler looks at one second before (\d\d:\d\d), and again at \d\d:\d\d$",
        |w, c| {
            let second = Duration::from_secs(1);
            w.hosted().says(hour(c.text(0)) - second - MINUTE);
            passes(w, MINUTE);
            w.apps.alarms.first = told(w).len();
            passes(w, second);
            done()
        },
    ),
    when(r"^(\d\d:\d\d) is reached, and (.+)$", |w, c| {
        match &*w.resolve(c.text(1)) {
            "two copies of the application both find the alarm due" => {
                two_copies_find_it(w, c.text(0));
            }
            "the scheduler finds it due again, its own list being behind" => {
                found_again(w, c.text(0));
            }
            why if why.starts_with("the application crashes just after the fact was given") => {
                crashed_once_given(w, c.text(0));
            }
            why if why
                .starts_with("the application crashes after the alarm was recorded as fired") =>
            {
                crashed_once_fired(w, c.text(0));
                w.started();
                rests(w);
            }
            other => panic!("why twice: {other}"),
        }
        done()
    }),
    when(
        r"^it is started again at (\d\d:\d\d), and once more at (\d\d:\d\d)$",
        |w, c| {
            for at in [c.text(0), c.text(1)] {
                w.hosted().stops();
                w.hosted().says(hour(at));
                w.started();
                rests(w);
                if at == c.text(0) {
                    w.apps.alarms.first = told(w).len();
                }
            }
            done()
        },
    ),
    when(r"^both alarms fire$", |w, _| {
        reaches(w, "10:15");
        done()
    }),
    when(
        r"^the computer's own clock passes (\d\d:\d\d) while the platform still says (\d\d:\d\d)$",
        |w, c| {
            let computers = SystemTime::now().duration_since(UNIX_EPOCH);
            assert!(computers.expect("after the epoch") > hour(c.text(0)));
            w.hosted().says(hour(c.text(1)) - MINUTE);
            passes(w, MINUTE);
            done()
        },
    ),
    when(r"^the platform says that it is (\d\d:\d\d)$", |w, c| {
        w.hosted().says(hour(c.text(0)));
        passes(w, MINUTE);
        done()
    }),
    when(
        r"^the platform's time is changed from \d\d:\d\d to (\d\d:\d\d)$",
        |w, c| {
            w.hosted().says(hour(c.text(0)));
            done()
        },
    ),
    when(
        r"^the computer sleeps from (\d\d:\d\d) to (\d\d:\d\d), and wakes$",
        |w, c| {
            reaches(w, c.text(0));
            w.hosted().says(hour(c.text(1)));
            done()
        },
    ),
    when(
        r#"^the application is started again, and the scheduler finds the alarm of order "([\w-]+)" due$"#,
        |w, _| {
            found_with_no_event(w);
            done()
        },
    ),
    then(
        r#"^(?:once (\d\d:\d\d) is reached, )?order "([\w-]+)" is given one RecordAlarm fact(?:, which names| for) "(\w+)"(?: and (\d\d:\d\d)|, which names (.+), and none that names another time)?$"#,
        |w, c| {
            if !c.text(0).is_empty() {
                reaches(w, c.text(0));
            }
            let at = w.resolve(&[c.text(0), c.text(3), c.text(4)].concat());
            given_once(w, c.text(1), c.text(2), &at);
            done()
        },
    ),
    then(r"^no other stream is given one$", |w, _| {
        assert_eq!(told(w).len(), 1);
        done()
    }),
    then(
        r#"^"(\w+)" has a dead letter for that event( at once)?, and an alert is raised$"#,
        |w, c| {
            let recorded = bare(w.last_book().payload().expect("a payload"));
            let event = recorded.strip_prefix("Record").expect("a recording");
            the_events_letter(w, event, w.apps.alarms.refusal);
            let letter = w.letters().remove(0);
            assert_eq!(letter.handler, c.text(0));
            alerted(w);
            done()
        },
    ),
    then(
        r#"^the scheduler records nothing for it, and "(\w+)" still fires at (\d\d:\d\d)$"#,
        |w, c| {
            let (target, _) = w.apps.alarms.spoken.clone().expect("an alarm");
            let stream = schedule(&target);
            assert_eq!(w.store_covers(SCHEDULER), std::slice::from_ref(&stream));
            assert_eq!(w.pages(&stream).len(), 1);
            still_fires(w, c.text(0), c.text(1));
            done()
        },
    ),
    then(
        r#"^(?:the scheduler records nothing for that|the cancel is accepted, and the scheduler records nothing)$"#,
        |w, _| {
            assert_eq!(w.apps.alarms.recorded, 0);
            done()
        },
    ),
    then(
        r#"^order "([\w-]+)" is given a RecordAlarm fact that names "(\w+)" and (\d\d:\d\d), though it is still (\d\d:\d\d)$"#,
        |w, c| {
            given_once(w, c.text(0), c.text(1), c.text(2));
            assert_eq!(reading(w), hour(c.text(3)));
            done()
        },
    ),
    then(
        r#"^order "([\w-]+)" is given a second RecordAlarm fact, which names "(\w+)" and (\d\d:\d\d), and is not taken for a repeat of the first$"#,
        |w, c| {
            let given = told_of(w, c.text(0), c.text(1));
            let [first, second] = &given[..] else {
                panic!("two: {given:?}");
            };
            assert_eq!(second.at, Some(instant(c.text(2))));
            assert_ne!(first.id, second.id);
            assert_eq!(alarms_on(w, c.text(0)).len(), 2);
            done()
        },
    ),
    then(
        r#"^order "([\w-]+)" is given a RecordAlarm fact for "(\w+)", and none for "(\w+)"$"#,
        |w, c| {
            assert_eq!(told_of(w, c.text(0), c.text(1)).len(), 1);
            assert_eq!(told_of(w, c.text(0), c.text(2)), []);
            done()
        },
    ),
    then(r#"^"(\w+)" still fires at (\d\d:\d\d)$"#, |w, c| {
        still_fires(w, c.text(0), c.text(1));
        done()
    }),
    then(
        r#"^the first look gives order "([\w-]+)" nothing, and the second gives it the RecordAlarm fact$"#,
        |w, c| {
            assert_eq!(w.apps.alarms.first, 0);
            assert_eq!(told_of(w, c.text(0), "pay").len(), 1);
            done()
        },
    ),
    then(
        r#"^every RecordAlarm fact that order "([\w-]+)" is given for it has the same id$"#,
        |w, c| {
            let given = told_of(w, c.text(0), "pay");
            let first = given.first().expect("one at least");
            assert!(first.id.is_some());
            assert!(given.iter().all(|told| told.id == first.id), "{given:?}");
            done()
        },
    ),
    then(r#"^order "([\w-]+)" records it once$"#, |w, c| {
        let recorded = alarms_on(w, c.text(0));
        assert_eq!(recorded.iter().filter(|alarm| *alarm == "pay").count(), 1);
        done()
    }),
    then(
        r#"^order "([\w-]+)" and order "([\w-]+)" are each given their RecordAlarm fact once, after the first of these starts, with no other event needed$"#,
        |w, c| {
            assert_eq!(w.apps.alarms.first, 2);
            for order in [c.text(0), c.text(1)] {
                assert_eq!(told_of(w, order, "pay").len(), 1);
            }
            done()
        },
    ),
    then(
        r#"^order "([\w-]+)" is given its RecordAlarm fact(?: within (?:(a minute)|(\d+) seconds))?$"#,
        |w, c| {
            let within = match (c.text(1), c.text(2)) {
                ("", "") => None,
                ("", seconds) => Some(Duration::from_secs(seconds.parse().expect("a number"))),
                _ => Some(MINUTE),
            };
            if let Some(within) = within {
                assert_eq!(told(w), [], "it is noticed by the pause's end");
                passes(w, within);
            }
            until("it is told", || !told_of(w, c.text(0), "pay").is_empty());
            assert_eq!(told_of(w, c.text(0), "pay").len(), 1);
            if let Some(trouble) = w.row.get("trouble").cloned() {
                was_in_trouble(w, &trouble);
            }
            done()
        },
    ),
    then(
        r#"^an alert names returns "([\w-]+)", and nothing is recorded there$"#,
        |w, c| {
            let target = w.cover("returns", c.text(0));
            alert_of(w, &target);
            assert_eq!(w.pages(&target), []);
            done()
        },
    ),
    then(
        r"^no dead letter is kept, that alarm counts as handled, and it is not tried again$",
        |w, _| {
            assert_eq!(w.letters(), []);
            let target = w.cover("returns", "ret-1");
            let stream = schedule(&target);
            let fired = w.pages(&stream).len();
            assert_eq!(fired, 2, "it was set, and it fired");
            assert_eq!(w.position(DELIVERY, &stream), 2);
            reaches(w, "10:25");
            alert_of(w, &target);
            let line = &ticking(w).line;
            let told = line.told();
            assert_eq!(told.iter().filter(|alarm| *alarm == "expire").count(), 1);
            done()
        },
    ),
    then(
        r#"^order "([\w-]+)" is given its RecordAlarm fact under correlation "([^"]+)", and order "([\w-]+)" under "([^"]+)"$"#,
        |w, c| {
            for (order, correlation) in [(0, 1), (2, 3)] {
                let given = told_of(w, c.text(order), "pay");
                let given: Vec<_> = given.into_iter().map(|told| told.correlation).collect();
                assert_eq!(given, [Some(root(c.text(correlation)))]);
            }
            done()
        },
    ),
    then(r#"^order "([\w-]+)" is given nothing$"#, |w, c| {
        assert_eq!(told_of(w, c.text(0), "pay"), []);
        done()
    }),
    then(
        r"^no event was read, and no stream listed, to start the scheduler or to find that alarm$",
        |w, _| {
            let store = &w.hosted().running().store;
            assert!(!store.ran(At::Read) && !store.ran(At::UnitRead));
            w.hosted().changes(SHOWN);
            ticking(w).line.opens();
            rests(w);
            given_once(w, "order-1", "pay", "10:15");
            done()
        },
    ),
    // C-2467
    given(
        r#"^an application whose events are carried by <event bus>, and a policy that sets the alarm "(\w+)" for (\d\d:\d\d) once order "([\w-]+)" is placed$"#,
        |w, c| {
            w.holds_for("event bus", "the in-process bus");
            let target = w.cover("order", c.text(2));
            speaks_of(w, &target, c.text(0));
            let alarm = ArmAlarm {
                target: Some(target),
                alarm_id: c.arg(0),
                at: Some(WireTime::of(instant(c.text(1)))),
            };
            let arm = answered("OrderPlaced", "ArmAlarm", &alarm.target, &alarm);
            answers(w, "PaymentDeadline", arm);
            done()
        },
    ),
    given(r"^the application crashed (just after .+)$", |w, c| {
        Box::pin(async move { crashes(w, c.text(0)).await })
    }),
    when(
        r"^it is started again, and nobody does anything more$",
        |w, _| {
            w.started();
            rests(w);
            done()
        },
    ),
    then(
        r#"^order "([\w-]+)" is given the RecordAlarm fact of "(\w+)", not before (\d\d:\d\d), and records it once$"#,
        |w, c| {
            if reading(w) < hour(c.text(2)) {
                assert_eq!(told(w), []);
            }
            reaches(w, c.text(2));
            given_once(w, c.text(0), c.text(1), c.text(2));
            assert_eq!(alarms_on(w, c.text(0)), [c.text(1)]);
            done()
        },
    ),
    // C-2615
    given(
        r#"^the alarm "(\w+)" of order "([\w-]+)" is set for (\d\d:\d\d), and the scheduler's list did not take it in the time that a step may last$"#,
        |w, c| {
            let target = w.cover("order", c.text(1));
            is_set_in_vain(w, &target, c.text(0), c.text(2));
            done()
        },
    ),
    when(
        r"^the list can be written again, and nobody does anything more$",
        |w, _| {
            w.hosted().keeps_busy_no_more();
            let list = given_up_by_the_list(w).expect("it failed");
            pauses_pass(w);
            assert_eq!(w.position(&list.subscription, &list.stream), 1);
            w.hosted().settles = true;
            done()
        },
    ),
    // C-2272
    given(
        r#"^a client that is subscribed to aggregate "(\w+)"$"#,
        |w, c| {
            w.absent.insert(SCHEDULER.to_string());
            w.hosted().scheduled = true;
            w.business(c.text(0)).declare_fact(RECORD_ALARM);
            w.apps.subscription = Some(w.subscribes(Target::Aggregate(AggregateFrom {
                aggregate: c.arg(0),
            })));
            done()
        },
    ),
    given(
        r#"^the application contains the scheduler, and the alarm "(\w+)" of order "([\w-]+)" is due in five seconds$"#,
        |w, c| {
            let target = w.cover("order", c.text(1));
            let at = reading(w) + FIVE_SECONDS;
            sets_at(w, &target, c.text(0), since_epoch(at));
            done()
        },
    ),
    when(
        r"^the platform stops the application within ten seconds$",
        |w, _| {
            let subscription = w.apps.subscription.take().expect("subscribed");
            let hosted = w.hosted();
            hosted.stops_its_clock();
            hosted.clock.advance(FIVE_SECONDS);
            let last_word = subscription.stopped(hosted.running());
            hosted.stops();
            w.apps.alarms.last_word = Some(last_word);
            done()
        },
    ),
    then(
        r"^the client's subscription ends, and the client is told that the application is stopping$",
        |w, _| {
            let told = w.apps.alarms.last_word.take().expect("told");
            assert_eq!(from_status(&told).key, "ANGZARR_REASON_COMPONENT_STOPPED");
            done()
        },
    ),
    then(r"^the alarm does not fire during the stop$", |w, _| {
        assert_eq!(told(w), []);
        let target = w.apps.alarms.target.clone().expect("an alarm");
        assert_eq!(w.pages(&schedule(&target)).len(), 1);
        done()
    }),
    when(r"^the application is started again$", |w, _| {
        w.started();
        rests(w);
        done()
    }),
    then(r"^the alarm fires once$", |w, _| {
        assert_eq!(told(w).len(), 1);
        done()
    }),
];

const FIVE_SECONDS: Duration = Duration::from_secs(5);

/// The events of the store's file, and with them every stream, out of reach of
/// whoever would read or list them, and back.
const HIDDEN: &str = "ALTER TABLE events RENAME TO events_out_of_reach";
const SHOWN: &str = "ALTER TABLE events_out_of_reach RENAME TO events";

/// The hour that `text` names (`10:15`), since the epoch.
pub(crate) fn hour(text: &str) -> Duration {
    let (hours, minutes) = text.split_once(':').expect("an hour");
    let number = |text: &str| text.parse::<u64>().expect("a number");
    MIDNIGHT
        + MINUTE * 60 * u32::try_from(number(hours)).expect("small")
        + Duration::from_secs(60 * number(minutes))
}

pub(crate) fn since_epoch(at: Duration) -> Timestamp {
    Timestamp::constant(i64::try_from(at.as_secs()).expect("an instant"), 0)
}

fn instant(text: &str) -> Timestamp {
    since_epoch(hour(text))
}

/// What the platform says that it is.
fn reading(w: &mut Coordinator) -> Duration {
    let now = w.hosted().clock.now();
    TimeLimit::from(now.duration_since(Timestamp::UNIX_EPOCH)).into()
}

/// The scheduler's stream for `target`.
fn schedule(target: &Cover) -> Cover {
    Cover {
        aggregate: SCHEDULER.to_string(),
        root: Some(scheduler_of(target).uuid().clone()),
        edition: None,
    }
}

// -------------------------------------------------- the clock and the time

/// The scheduler's clock in the run in hand.
fn ticking(w: &mut Coordinator) -> &crate::tests::ticking::Ticking {
    let running = w.hosted().running();
    running.ticking.as_ref().expect("the scheduler's clock")
}

/// The clock of each copy of the application has looked and waits, and what came
/// of its look is done.
fn rests(w: &mut Coordinator) {
    let copy = w.apps.alarms.copy.take();
    let settles = w.hosted().settles;
    for running in copy.iter().chain([w.started()]) {
        let ticking = running.ticking.as_ref().expect("the scheduler's clock");
        ticking.rests();
        if settles {
            running.block_on("the handlers' work", running.app.quiet());
        }
    }
    w.apps.alarms.copy = copy;
}

/// `by` passes, a pause of the clock at most.
fn passes(w: &mut Coordinator, by: Duration) {
    w.started();
    rests(w);
    w.hosted().clock.advance(by);
    rests(w);
}

/// The time goes on until `text`.
pub(crate) fn reaches(w: &mut Coordinator, text: &str) {
    let at = hour(text);
    while reading(w) < at {
        let left = at - reading(w);
        passes(w, left.min(MINUTE));
    }
}

/// The time goes on until `text`, at which each copy of the application tells the
/// scheduler that the alarm is due, and is held at that.
fn finds_and_holds(w: &mut Coordinator, text: &str) {
    let at = hour(text);
    while reading(w) < at - MINUTE {
        passes(w, MINUTE);
    }
    let copy = w.apps.alarms.copy.take();
    let clock = Arc::clone(&w.hosted().clock);
    let lines: Vec<_> = (copy.iter().chain([w.hosted().running()]))
        .map(|running| Arc::clone(&running.ticking.as_ref().expect("a clock").line))
        .collect();
    lines.iter().for_each(|line| line.holds());
    clock.advance(at - reading(w));
    for line in &lines {
        until("the alarm is found due", || line.told() == ["pay"]);
    }
    w.apps.alarms.copy = copy;
}

// --------------------------------------------- what the scheduler is asked

/// The steps speak of `alarm` of `target` from here on.
fn speaks_of(w: &mut Coordinator, target: &Cover, alarm: &str) {
    let alarms = &mut w.apps.alarms;
    alarms.spoken = Some((target.clone(), alarm.to_string()));
    alarms.target.get_or_insert_with(|| target.clone());
}

/// A client's `call` to the scheduler, accepted, and what came of it done: how
/// many events the scheduler recorded.
fn asks<F>(w: &mut Coordinator, call: impl FnOnce(SchedulerAggregateClient, Uuid) -> F) -> usize
where
    F: std::future::Future<Output = Result<Accepted<SchedulerAggregateEvent>, KernelError>>,
{
    w.apps.alarms.sent += 1;
    let mut id = [0x5c; 16];
    id[12..].copy_from_slice(&w.apps.alarms.sent.to_be_bytes());
    let id = Uuid::from_bytes(id);
    let running = w.started();
    let client = SchedulerAggregateClient::new(Arc::clone(&running.app));
    let answered = running.block_on("the scheduler's answer", call(client, id));
    let events = answered.expect("accepted").events();
    w.settled();
    w.apps.alarms.recorded = events.expect("the scheduler's").len();
    w.apps.alarms.recorded
}

/// The alarm `alarm` of `target` set for `text`, and the clock has looked since.
fn sets(w: &mut Coordinator, target: &Cover, alarm: &str, text: &str) {
    sets_at(w, target, alarm, instant(text));
}

fn sets_at(w: &mut Coordinator, target: &Cover, alarm: &str, at: Timestamp) {
    speaks_of(w, target, alarm);
    w.started();
    rests(w);
    let looks = ticking(w).looks.many();
    let set = asks(w, |scheduler, id| {
        let arm = (scheduler.arm_alarm(scheduler_of(target)))
            .target(target.clone())
            .alarm_id(alarm)
            .at(at);
        arm.send(id)
    });
    if set > 0 {
        ticking(w).looked_since(looks);
        rests(w);
    }
}

/// The alarm `alarm` of `target` set for `text`, another writer having the list from the
/// moment that the scheduler has recorded it until the call that puts it there is given up.
fn is_set_in_vain(w: &mut Coordinator, target: &Cover, alarm: &str, text: &str) {
    speaks_of(w, target, alarm);
    w.hosted().settles = false;
    w.hosted().logic_within = Some(MINUTE);
    w.started();
    rests(w);
    let (target, alarm, at) = (target.clone(), alarm.to_string(), instant(text));
    let running = w.hosted().running();
    let goes_on = Arc::new(tokio::sync::Notify::new());
    let held = Arc::clone(&goes_on);
    (running.store).answer_late(async move { held.notified().await });
    let client = SchedulerAggregateClient::new(Arc::clone(&running.app));
    let call = running.begin(async move {
        let arm = client.arm_alarm(scheduler_of(&target)).target(target);
        arm.alarm_id(&alarm).at(at).send(root("arm")).await
    });
    until("it is recorded", || !w.store_covers("scheduler").is_empty());
    w.hosted().keep_busy();
    goes_on.notify_one();
    let set = w.hosted().running().block_on("the call", call);
    set.expect("the call ends").expect("accepted");
    let clock = Arc::clone(&w.hosted().clock);
    let ends = clock.elapsed() + MINUTE;
    until("the list is being written", || {
        clock.wakes().contains(&ends)
    });
    clock.advance(MINUTE);
    until("it is given up", || given_up_by_the_list(w).is_some());
}

/// What the scheduler's list failed on last. The busy store may fail its delivery too, before
/// the list or after it.
fn given_up_by_the_list(w: &Coordinator) -> Option<Failed> {
    let failed = locked(&w.failed);
    let of_it = failed.iter().rfind(|one| one.subscription == LIST);
    of_it.cloned()
}

/// Every handler goes on with what it waits at once its pause is over, until none waits. The
/// time stands still between two pauses, so no alarm comes due.
fn pauses_pass(w: &mut Coordinator) {
    let clock = Arc::clone(&w.hosted().clock);
    let running = w.hosted().running();
    let app = Arc::clone(&running.app);
    let quiet = running.begin(async move { app.quiet().await });
    until("what waited is handled", || {
        let soon = clock.elapsed() + A_PAUSE;
        if let Some(ends) = clock.wakes().first().filter(|ends| **ends <= soon) {
            clock.advance(ends.saturating_sub(clock.elapsed()));
        }
        quiet.is_finished()
    });
}

/// `alarm`, of the target that the steps speak of, cancelled.
fn cancels(w: &mut Coordinator, alarm: &str) {
    let (target, _) = w.apps.alarms.spoken.clone().expect("a target");
    asks(w, |scheduler, id| {
        let cancel = (scheduler.cancel_alarm(scheduler_of(&target)))
            .target(target.clone())
            .alarm_id(alarm);
        cancel.send(id)
    });
}

/// The alarm of `target` with the fault that `words` say.
fn faulty(target: &Cover, words: &str) -> ArmAlarm {
    let sound = ArmAlarm {
        target: Some(target.clone()),
        alarm_id: "payment".to_string(),
        at: Some(WireTime::of(Timestamp::constant(1_700_000_900, 0))),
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

/// On an event `on`, a policy's message `kind` to the scheduler, holding
/// `message`, for the stream of its `target`.
fn answered(on: &str, kind: &str, target: &Option<Cover>, message: &impl Message) -> Reaction {
    let target = target.as_ref().expect("a target");
    let stream = scheduler_of(target).uuid().to_string();
    Reaction {
        holding: message.encode_to_vec(),
        ..reaction(on, SCHEDULER, kind, Root::Named(stream))
    }
}

/// The policy `name` of the application answers an order's event so. An App that
/// runs is stopped, and the next one has it.
fn answers(w: &mut Coordinator, name: &str, reaction: Reaction) {
    w.business("order").sent(&format!("Record{}", reaction.on));
    let script = w.policy(name, "order", SCHEDULER);
    locked(&script).reactions.push(reaction);
    w.hosted().stops();
}

/// Order `order` records OrderPlaced under `correlation`, which the scenario's
/// policy answers with an alarm for that order.
pub(crate) async fn placed_under(w: &mut Coordinator, order: &str, correlation: &str) {
    let target = w.cover("order", order);
    let alarm = ArmAlarm {
        target: Some(target.clone()),
        alarm_id: "pay".to_string(),
        at: Some(WireTime::of(instant("10:15"))),
    };
    let arm = answered("OrderPlaced", "ArmAlarm", &alarm.target, &alarm);
    let script = &w.policies.last().expect("the policy").script;
    locked(script).reactions = vec![arm];
    w.started();
    rests(w);
    let looks = ticking(w).looks.many();
    w.record(&target, "OrderPlaced", Some(correlation)).await;
    ticking(w).looked_since(looks);
}

// ------------------------------------------------------- what came of it

/// Every `RecordAlarm` that an aggregate was given, each aggregate's in order.
fn told(w: &Coordinator) -> Vec<Told> {
    let given = (w.aggregates.values()).flat_map(|aggregate| aggregate.business.delivered());
    let facts = given.filter_map(|given| match given.input()? {
        Input::Fact(book) => Some(book),
        Input::Command(_) => None,
    });
    let told = facts.filter_map(|book| {
        let page = book.page?;
        let payload = page.payload.filter(|any| bare(any) == "RecordAlarm")?;
        let alarm = RecordAlarm::decode(payload.value).expect("a RecordAlarm");
        assert!(matches!(
            page.provenance,
            Some(fact_page::Provenance::Produced(_))
        ));
        Some(Told {
            target: book.cover?,
            alarm: alarm.alarm_id,
            at: alarm.at.and_then(|at| at.time()),
            id: page.fact_id,
            correlation: page.correlation_id,
        })
    });
    told.collect()
}

/// Those that order `order` was given for `alarm`.
fn told_of(w: &Coordinator, order: &str, alarm: &str) -> Vec<Told> {
    let target = w.cover("order", order);
    let mut told = told(w);
    told.retain(|told| told.target == target && told.alarm == alarm);
    told
}

/// Order `order` was given one for `alarm`, which names `text`.
#[track_caller]
pub(crate) fn given_once(w: &Coordinator, order: &str, alarm: &str, text: &str) {
    let given = told_of(w, order, alarm);
    let times: Vec<_> = given.iter().map(|told| told.at).collect();
    assert_eq!(times, [Some(instant(text))]);
}

/// Once it is `text`, `alarm` of the target that the steps speak of has fired.
fn still_fires(w: &mut Coordinator, alarm: &str, text: &str) {
    assert_eq!(told_of(w, "order-1", alarm), []);
    reaches(w, text);
    given_once(w, "order-1", alarm, text);
}

/// The alarms whose facts order `order` recorded, by name.
fn alarms_on(w: &Coordinator, order: &str) -> Vec<String> {
    let pages = w.pages(&w.cover("order", order));
    let events = (pages.iter()).filter_map(angzarr_embedded::angzarr_router::page_event);
    let alarms = events.filter(|event| bare(event) != "OrderPlaced");
    let recorded = alarms.map(|event| {
        let alarm = RecordAlarm::decode(event.value.clone()).expect("as it was given");
        alarm.alarm_id
    });
    recorded.collect()
}

/// The one alert that names `target`.
fn alert_of(w: &Coordinator, target: &Cover) {
    let root = target.root.as_ref().expect("a root").to_string();
    let mut lines = w.logged.of(log::FACT);
    lines.retain(|line| {
        let stream = line.field(log::STREAM).unwrap_or_default();
        line.level.to_string() == "ERROR" && stream.contains(&root)
    });
    assert_eq!(lines.len(), 1, "{lines:?}");
}

/// The trouble that the scenario's row names was met, and told of.
fn was_in_trouble(w: &mut Coordinator, trouble: &str) {
    let line = ticking(w).line.told();
    assert!(line.contains(&"settle".to_string()), "{line:?}");
    let reported = locked(&ticking(w).reported).clone();
    if trouble.starts_with("the scheduler fails") {
        let of_settle = |error: &SchedulerError| matches!(error, SchedulerError::NotFired { alarm_id, .. } if alarm_id == "settle");
        assert!(reported.len() > 1, "each time: {reported:?}");
        assert!(reported.iter().all(of_settle), "{reported:?}");
        return;
    }
    assert_eq!(reported, []);
    assert!(is_tried(w));
    let target = w.apps.alarms.target.clone().expect("an alarm");
    assert_eq!(w.pages(&target), []);
}

/// Whether the target of the alarm last set was sent its fact.
fn is_tried(w: &Coordinator) -> bool {
    let target = w.apps.alarms.target.as_ref().expect("an alarm");
    told(w).iter().any(|told| told.target == *target)
}

// ------------------------------------------------- why an alarm is due twice

/// Two copies of the application run on one file, and both have found the alarm
/// due before the scheduler has heard of it from either.
fn two_copies_find_it(w: &mut Coordinator, text: &str) {
    let copy = w.copy();
    w.apps.alarms.copy = Some(copy);
    rests(w);
    finds_and_holds(w, text);
    let copy = w.apps.alarms.copy.as_ref().expect("the copy");
    for running in [copy, w.hosted.as_ref().expect("an App").running()] {
        let ticking = running.ticking.as_ref().expect("a clock");
        ticking.line.opens();
    }
    rests(w);
    let copy = w.apps.alarms.copy.take().expect("the copy");
    copy.stops();
}

/// The alarm fires, and its row is in the list again as if that had not followed:
/// the clock finds it due until the list has.
fn found_again(w: &mut Coordinator, text: &str) {
    w.hosted()
        .changes("CREATE TABLE behind AS SELECT * FROM \"projector-scheduler-list\"");
    reaches(w, text);
    assert_eq!(told(w).len(), 1);
    w.hosted()
        .changes("INSERT INTO \"projector-scheduler-list\" SELECT * FROM behind");
    passes(w, MINUTE);
    assert_eq!(ticking(w).line.told(), ["pay", "pay"]);
}

/// Order "order-1" has recorded the fact, and the application crashes before
/// Delivery's position is saved, and is started again.
fn crashed_once_given(w: &mut Coordinator, text: &str) {
    let stream = schedule(&w.cover("order", "order-1"));
    let hold = w.business("order").hangs_on(vec![root("order-1")]);
    while reading(w) < hour(text) - MINUTE {
        passes(w, MINUTE);
    }
    w.hosted().clock.advance(MINUTE);
    hold.blocks(1);
    // Set and fired: the list has followed, so what is written from here on is
    // the order's event, and then Delivery's position.
    until("the list has followed", || w.position(LIST, &stream) == 2);
    w.hosted().halts_before_write(2);
    hold.let_go();
    until("the fact is given", || w.hosted().running().has_halted());
    w.hosted().crash();
    assert_eq!(alarms_on(w, "order-1"), ["pay"]);
    assert!(w.position(DELIVERY, &stream) < 2, "it is not saved");
    w.started();
    rests(w);
    assert_eq!(w.position(DELIVERY, &stream), 2, "with no further alarm");
}

/// The alarm of order "order-1" is recorded as fired at `text`, and the
/// application crashes before anybody is told of that.
fn crashed_once_fired(w: &mut Coordinator, text: &str) {
    let stream = schedule(&w.cover("order", "order-1"));
    while reading(w) < hour(text) - MINUTE {
        passes(w, MINUTE);
    }
    w.hosted().halts_once_recorded();
    w.hosted().clock.advance(MINUTE);
    until("it is recorded as fired", || w.pages(&stream).len() == 2);
    w.hosted().crash();
    assert_eq!(told(w), []);
}

/// The application crashes at the moment that the scenario's row names, order
/// "order-1" being placed at 10:00 and its alarm "pay" set for 10:15 by a policy.
async fn crashes(w: &mut Coordinator, moment: &str) {
    let order = w.cover("order", "order-1");
    let stream = schedule(&order);
    w.started();
    rests(w);
    match moment {
        "just after the order was placed, before the policy heard of it" => {
            w.hosted().halts_once_recorded();
            w.record(&order, "OrderPlaced", None).await;
            w.hosted().crash();
            assert_eq!(w.pages(&stream), []);
        }
        "just after the alarm was recorded as set, before the list had it" => {
            // The order's event is one write, and the alarm's the next.
            w.hosted().halts_before_write(3);
            w.record(&order, "OrderPlaced", None).await;
            until("the alarm is set", || w.hosted().running().has_halted());
            w.hosted().crash();
            assert_eq!(w.pages(&stream).len(), 1);
            assert_eq!(w.position(LIST, &stream), 0);
            // The list's own table is written before its position is.
            w.hosted()
                .changes("DELETE FROM \"projector-scheduler-list\"");
        }
        "just after the alarm was recorded as fired, before anybody was told" => {
            let looks = ticking(w).looks.many();
            w.record(&order, "OrderPlaced", None).await;
            ticking(w).looked_since(looks);
            rests(w);
            crashed_once_fired(w, "10:15");
        }
        other => panic!("no such moment: {other}"),
    }
}

// ------------------------------------------------------- a long history

/// How many orders have an alarm. Not the scenario's thousand, which take a
/// quarter of a minute to set: what it says is that none of their events is read,
/// and one that is read shows as well among a hundred.
const ORDERS: u32 = 100;

/// The alarms of as many orders set, and those of all but `order` fired or
/// cancelled, by turns.
fn a_thousand(w: &mut Coordinator, order: &str) {
    let kept = w.cover("order", order);
    sets(w, &kept, "pay", "10:15");
    let others = (2..=ORDERS).map(|n| w.cover("order", &format!("order-{n}")));
    for (n, target) in others.collect::<Vec<_>>().iter().enumerate() {
        sets(w, target, "pay", "10:05");
        if n % 2 == 0 {
            cancels(w, "pay");
        }
    }
    reaches(w, "10:05");
    assert_eq!(told(w).len(), 49);
    assert_eq!(w.store_covers(SCHEDULER).len(), 100);
}

/// The application is started again, and the scheduler's clock finds the one alarm
/// due, with the events of the store out of reach the while.
fn found_with_no_event(w: &mut Coordinator) {
    w.hosted().stops();
    w.hosted().once_opened = Some(HIDDEN);
    w.started();
    rests(w);
    let store = Arc::clone(&w.hosted().running().store);
    store.before(At::Read, |_| {});
    store.before(At::UnitRead, |_| {});
    finds_and_holds(w, "10:15");
}

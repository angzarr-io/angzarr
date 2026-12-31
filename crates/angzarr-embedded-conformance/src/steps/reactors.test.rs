//! reactor_delivery.feature (decision 14.173): a reactor, the event
//! handler that may do I/O, registered by its descriptor
//! (`Registry::reactor`, `Registry::idempotent_reactor`) beside the
//! scenario's aggregates and run on a policy's step. Its outside world is
//! [`Outside`]: the carrier bookings and receipts its effects make, each
//! under the trigger's key, and every verdict it was asked. A delivery is
//! the running reactor told of the trigger's stream.
//!
//! The order's events before the trigger are not the scenario's: a reactor
//! delivered the trigger is past them (its position at the trigger),
//! unless a given put it elsewhere.

use std::sync::{Arc, Mutex};
use std::time::Duration;

use angzarr_embedded::angzarr_router::cpb;
use angzarr_embedded::angzarr_router::cpb::ReactorService;
use angzarr_embedded::angzarr_router::error::{AngzarrReason, Code, CodedError};
use angzarr_embedded::angzarr_router::send::BoxFuture;
use angzarr_embedded::angzarr_router::Deadline;
use angzarr_embedded::ids::{callback_key, reaction_id, trigger_key};
use angzarr_embedded::v1::{
    command_page, component_descriptor, fact_page, ComponentDescriptor, Cover, EventBook, EventRef,
    FactPage, Produced, ReactorDescriptor, ReferenceBook, Sequence, Uuid,
};
use angzarr_embedded::{Any, Registry, StreamRef};

use angzarr_proto_transport_distributed::v1::replay_dead_letters_request::Which;

use crate::tests::apps::records_each;
use crate::tests::away_targets::SOON;
use crate::tests::bind::{done, given, then, when, Binding, Captures as _};
use crate::tests::business::{rejection, Business};
use crate::tests::dead_letter_queue::puts_back;
use crate::tests::failed_messages::away;
use crate::tests::hosted::{until, until_passing};
use crate::tests::policies::quoted;
use crate::tests::policy::{bare, locked, payload, Arm};
use crate::tests::processed::Midway;
use crate::tests::told_broker::Said;
use crate::tests::world::{package, placed, root, Coordinator};

/// The order of a scenario that names none.
const ORDER: &str = "order-1";

/// The order's event after the one that its reactor acts for.
const LATER: &str = "OrderShipped";

/// How long a start of an effect holds, by the limits that these Apps have: twice the
/// call's, and ten seconds.
const HOLDS: Duration = Duration::from_secs(70);

/// What kept an effect's messages from all being handled, in C-1709's rows, and
/// the one of them that no crash is.
const STOPPED: &str = "what stopped it";
const UNREACHED: &str = "shipping could not be reached for \"ShipmentBooked\", so the event waited";

/// This module's steps, bound.
pub(crate) const STEPS: &[Binding<Coordinator>] = &[
    // C-2426
    given(
        r#"^"(\w+)" runs in one program with its aggregate, its events carried by <event bus>$"#,
        |w, c| {
            assert!(!reactor(w, c.text(0)).idempotent);
            assert_eq!(w.row["event bus"], "the in-process bus");
            // One App, on its own bus.
            w.hosted();
            done()
        },
    ),
    given(
        r#"^the program crashed while "(\w+)" was at work on the order's "(\w+)"$"#,
        |w, c| Box::pin(async move { crashed_at_work(w, c.text(0), c.text(1)).await }),
    ),
    when(r"^the program has started again$", |w, _| {
        w.hosted().settles = true;
        w.started();
        w.settled();
        done()
    }),
    then(
        r#"^"(\w+)" is asked for its verdict on "OrderPlaced" at once$"#,
        |w, c| {
            let asked: Vec<_> = (locked(&reactor(w, c.text(0)).outside).asked.iter())
                .map(|(at, _, answer)| (*at, answer.clone()))
                .collect();
            let both = [0, 0].map(|at| (at, Answered::Deliver));
            assert_eq!(asked, both, "before the crash, and again");
            assert_eq!(w.hosted().clock.elapsed(), Duration::ZERO, "nothing waited");
            done()
        },
    ),
    // C-2438
    given(
        r#"^"(\w+)", fed over <event bus>, a broker, got no answer from its last try to book for the order's "(\w+)", and the event left a dead letter at once$"#,
        |w, c| Box::pin(async move { unanswered(w, c.text(0), c.text(1)).await }),
    ),
    when(
        r"^<something new> while that booking may still be going on$",
        |w, _| Box::pin(async move { is_new(w).await }),
    ),
    then(
        r#"^"\w+" is asked nothing, no try is counted, and the dead letter stays as it was$"#,
        |w, _| {
            brought_again_after(w, HOLDS / 2);
            let world = &w.apart().world;
            let letters = world.letters();
            let [letter] = &letters[..] else {
                panic!("one dead letter: {letters:?}");
            };
            // Which counts the tries, too.
            assert_eq!(*letter, world.dlq.before[0]);
            assert_eq!(letter.failures, 1);
            assert_eq!(locked(&the_one(w).outside).asked.len(), 1);
            done()
        },
    ),
    when(r"^the booking can no longer be going on$", |w, _| {
        w.hosted().clock.advance(HOLDS);
        done()
    }),
    then(
        r#"^"(\w+)" is asked for its verdict on "OrderPlaced", with nothing more for the operator to do$"#,
        |w, c| {
            let outside = Arc::clone(&reactor(w, c.text(0)).outside);
            let clock = Arc::clone(&w.hosted().clock);
            until_passing(&clock, "it is asked", || locked(&outside).asked.len() > 1);
            let asked = locked(&outside).asked[1].clone();
            assert_eq!(asked, (0, key(w, c.text(0)), Answered::Deliver));
            done()
        },
    ),
    then(
        r"^once the event is handled, its dead letter is gone$",
        |w, _| {
            let clock = Arc::clone(&w.hosted().clock);
            let (order, name) = (w.cover("order", ORDER), the_one(w).name.clone());
            let head = w.pages(&order).len() as u64;
            until_passing(&clock, "the order's events are handled", || {
                w.apart().world.position(&name, &order) == head
            });
            assert_eq!(w.apart().world.letters(), []);
            let seen = locked(&the_one(w).outside);
            assert_eq!(seen.records.len(), 1, "booked once");
            done()
        },
    ),
    given(
        r#"^a reactor "(\w+)" that books a carrier for each "(\w+)" of aggregate "([\w-]+)" and records "(\w+)" on aggregate "([\w-]+)"$"#,
        |w, c| {
            let effect = Effect {
                on: c.arg(1),
                output_aggregate: c.arg(4),
                output: c.arg(3),
                arm: Arm::Fact,
                to: To::ItsTriggers,
            };
            declared(w, c.arg(0), c.arg(2), effect, false);
            done()
        },
    ),
    given(
        r#"^a reactor "(\w+)" declared idempotent, that sends a receipt for each "(\w+)" with the trigger's key and records "(\w+)" on aggregate "([\w-]+)"$"#,
        |w, c| {
            let effect = Effect {
                on: c.arg(1),
                output_aggregate: c.arg(3),
                output: c.arg(2),
                arm: Arm::Fact,
                to: To::Another,
            };
            declared(w, c.arg(0), "order".to_string(), effect, true);
            done()
        },
    ),
    given(r#"^a reactor "(\w+)" subscribed to "([\w-]+)"$"#, |w, c| {
        let effect = Effect {
            on: "OrderShipped".to_string(),
            output_aggregate: "shipping".to_string(),
            output: "ShipmentBooked".to_string(),
            arm: Arm::Fact,
            to: To::ItsTriggers,
        };
        declared(w, c.arg(0), c.arg(1), effect, false);
        done()
    }),
    given(r#"^"(\w+)" is not declared idempotent$"#, |w, c| {
        not_idempotent(w, c.arg(0));
        done()
    }),
    given(
        r#"^order "([\w-]+)" recorded "(\w+)" at sequence (\d+)$"#,
        |w, c| Box::pin(async move { recorded_trigger(w, c.arg(0), c.arg(1), c.arg(2)).await }),
    ),
    given(r#"^"(\w+)" holds no booking for that order$"#, |w, c| {
        holds_no_booking(w, c.arg(0));
        done()
    }),
    given(
        r#"^a carrier booking for the trigger's key exists outside, naming carrier "(\w+)"$"#,
        |w, c| {
            let key = key(w, &the_one(w).name);
            let mut seen = locked(&the_one(w).outside);
            seen.records.push(key);
            seen.carrier = c.arg(0);
            done()
        },
    ),
    given(
        r#"^"(\w+)" crashed after making it, and shipping recorded nothing$"#,
        |_, _| done(),
    ),
    given(
        r#"^"(\w+)" made it (?:and|with "(\w+)", which) shipping recorded(?: "\w+")?, and (?:it )?crashed before its position moved(?:; it was moved outside since)?$"#,
        |w, c| {
            Box::pin(async move {
                let now = locked(&the_one(w).outside).carrier.clone();
                let then = if c.text(1).is_empty() {
                    now.clone()
                } else {
                    c.arg(1)
                };
                locked(&the_one(w).outside).carrier = then;
                records_output(w, c.text(0)).await;
                locked(&the_one(w).outside).carrier = now;
            })
        },
    ),
    given(r#"^every verdict of "(\w+)" fails INTERNAL$"#, |w, c| {
        the_reactor(w, &c.arg::<String>(0)).verdict = Verdict::Fails;
        done()
    }),
    given(r#"^"(\w+)" answers its verdict unset$"#, |w, c| {
        the_reactor(w, &c.arg::<String>(0)).verdict = Verdict::Unset;
        done()
    }),
    given(
        r#"^"(\w+)" answers DELIVER with a message, which only its effect may answer$"#,
        |w, c| {
            the_reactor(w, &c.arg::<String>(0)).verdict = Verdict::Oversteps;
            done()
        },
    ),
    given(
        r#"^the carrier cannot be reached, so every verdict of "(\w+)" fails UNAVAILABLE$"#,
        |w, c| {
            the_reactor(w, &c.arg::<String>(0)).verdict = Verdict::Away;
            done()
        },
    ),
    // C-1709
    given(
        r#"^"(\w+)" booked a carrier for the order's "\w+", and answered "(\w+)" for "([\w-]+)" "inv-7" and then "(\w+)"$"#,
        |w, c| {
            answers_first(w, c.text(0), (c.text(2), c.text(1)));
            assert_eq!(the_one(w).effect.output, c.text(3));
            done()
        },
    ),
    given(
        r#"^"inventory" "inv-7" handled "(\w+)", and <what stopped it>$"#,
        |w, c| {
            Box::pin(async move {
                let first = the_one(w).first.clone().expect("what it answers first");
                assert_eq!(first.output, c.text(0));
                if w.row[STOPPED] == UNREACHED {
                    return waited(w).await;
                }
                let name = the_one(w).name.clone();
                booked(w, &name);
                sent_before(w, &name, &first).await;
            })
        },
    ),
    when(
        r#"^<it comes back>, and "(\w+)" answers SKIP, carrying (.+)$"#,
        |w, c| {
            Box::pin(async move {
                let name = c.text(0);
                the_reactor(w, name).answers = Some(quoted(c.text(1)));
                locked(&the_one(w).outside).asked.clear();
                begin(w);
                w.business("shipping").turns_away(None);
                deliver(w, name).await;
            })
        },
    ),
    then(
        r#"^"(\w+)" was asked for its verdict before anything was sent again, and no carrier booking is made$"#,
        |w, c| {
            let carried = the_one(w).answers.clone().expect("what it carries");
            answered(w, c.arg(0), Answered::Skip(carried));
            let then = locked(&the_one(w).outside).handed_by_then.last().copied();
            assert_eq!(then, Some(0), "handed anything since it came back");
            made(w, "no".to_string());
            done()
        },
    ),
    then(
        r#"^"inventory" "([\w-]+)" holds what it recorded for "(\w+)" once, and shipping holds "(\w+)" once$"#,
        |w, c| {
            let stock = w.cover("inventory", c.text(0));
            let to = output_stream(w, the_one(w));
            for (stream, holds) in [(stock, c.text(1)), (to, c.text(2))] {
                let pages = w.pages(&stream);
                let events = pages.iter();
                let events = events.filter_map(angzarr_embedded::angzarr_router::page_event);
                let names: Vec<String> = events.map(bare).collect();
                assert_eq!(names, [crate::tests::business::recorded(holds)]);
            }
            done()
        },
    ),
    // C-2262
    given(
        r#"^"(\w+)" booked a carrier for the order's "\w+" and answered "(\w+)", and answers a refusal by cancelling the booking$"#,
        |w, c| {
            answers_first(w, c.text(0), ("inventory", c.text(1)));
            the_reactor(w, c.text(0)).answers = Some(vec![c.arg(1)]);
            booked(w, c.text(0));
            done()
        },
    ),
    given(
        r#"^"inventory" refuses "(\w+)" with (\w+), and (the booking still stands|"\w+" cancelled the booking and crashed before it answered)$"#,
        |w, c| {
            let inventory = w.business("inventory");
            inventory.declare_refusal(c.text(0), c.text(1));
            let refusal = rejection("/inventory.v1.", c.text(1));
            inventory.every(|answer| answer.refuse = Some(refusal));
            if c.text(2) != "the booking still stands" {
                let key = refusal_key(w);
                locked(&the_one(w).outside).cancelled.push(key);
            }
            done()
        },
    ),
    when(r#"^the refusal is to be handed to "(\w+)"$"#, |w, c| {
        Box::pin(async move { delivered(w, c.arg(0)).await })
    }),
    then(
        r"^it is first asked for its verdict on that refusal, and answers (DELIVER|SKIP)$",
        |w, c| {
            let answer = match c.text(0) {
                "DELIVER" => Answered::Deliver,
                _ => Answered::Skip(Vec::new()),
            };
            let key = refusal_key(w);
            let seen = locked(&the_one(w).outside);
            assert_eq!(seen.asked_of_refusals, [(key, answer)]);
            done()
        },
    ),
    then(
        r#"^"(\w+)" is handed the refusal, and cancels the booking once$"#,
        |w, c| {
            cancels(w, c.text(0), 1);
            done()
        },
    ),
    then(
        r"^it is not handed the refusal, and cancels nothing$",
        |w, _| {
            let name = the_one(w).name.clone();
            cancels(w, &name, 0);
            done()
        },
    ),
    given(
        r#"^"(\w+)" sent the receipt for the order's "(\w+)" and its position did not move past sequence (\d+)$"#,
        |w, c| {
            Box::pin(async move {
                let (name, at) = (c.arg::<String>(0), c.arg(2));
                applied_before(w, name.clone()).await;
                not_past(w, name, at).await;
            })
        },
    ),
    when(
        r#"^the order's "(\w+)" is delivered to "(\w+)"(?: again)?$"#,
        |w, c| Box::pin(async move { delivered(w, c.arg(1)).await }),
    ),
    then(
        r#"^"(\w+)" was asked for its verdict on it, with the trigger's key, and answered DELIVER$"#,
        |w, c| {
            answered(w, c.arg(0), Answered::Deliver);
            done()
        },
    ),
    then(
        r#"^"(\w+)" answers SKIP, carrying "(\w+)" naming carrier "(\w+)"$"#,
        |w, c| {
            answered(w, c.arg(0), Answered::Skip(vec![c.arg(1)]));
            assert_eq!(locked(&the_one(w).outside).carried, [c.text(2)]);
            done()
        },
    ),
    then(
        r#"^shipping holds "(\w+)" for the order once, naming carrier "(\w+)"$"#,
        |w, c| {
            let to = output_stream(w, the_one(w));
            let pages = w.pages(&to);
            let named: Vec<(String, Vec<u8>)> = (pages.iter())
                .filter_map(angzarr_embedded::angzarr_router::page_event)
                .map(|event| (bare(event), event.value.to_vec()))
                .collect();
            assert_eq!(named, [(c.arg(0), c.text(1).as_bytes().to_vec())]);
            done()
        },
    ),
    then(
        r#"^shipping records "(\w+)" once, under the reaction id of the trigger, "(\w+)", that stream, its type and rank 0$"#,
        |w, c| {
            let to = output_stream(w, the_one(w));
            assert_eq!(facts_on(w, &to, c.text(0)), [Some(reaction(w, c.text(1)))]);
            done()
        },
    ),
    then(r"^(one|no) carrier booking is made$", |w, c| {
        made(w, c.arg(0));
        done()
    }),
    then(
        r#"^(?:shipping|the order) answers "(\w+)" DUPLICATE and holds it once$"#,
        |w, c| {
            duplicate(w, c.arg(0));
            done()
        },
    ),
    then(
        r#"^(?:the trigger is handled: )?"(\w+)" is past sequence (\d+) of the order$"#,
        |w, c| {
            past(w, c.arg(0), c.arg(1));
            done()
        },
    ),
    then(r"^the trigger is dead-lettered and alerted$", |w, _| {
        lettered(w, None);
        done()
    }),
    then(
        r"^no carrier booking is made, and nothing is sent$",
        |w, _| {
            made(w, "no".to_string());
            sent_nothing(w);
            done()
        },
    ),
    then(
        r#"^the position of "(\w+)" on the order does not pass sequence (\d+)$"#,
        |w, c| {
            let (cover, _) = trigger(w);
            assert_eq!(w.position(c.text(0), &cover), c.arg::<u64>(1));
            done()
        },
    ),
    then(r"^<what follows>$", |w, _| {
        Box::pin(async move {
            let words = w.row["what follows"].clone();
            match &*words {
                "the trigger is dead-lettered and alerted" => lettered(w, None),
                "the trigger is dead-lettered with INTERNAL ANGZARR_REASON_REACTOR_VERDICT_INVALID, and alerted" => {
                    let invalid = ["INTERNAL", "ANGZARR_REASON_REACTOR_VERDICT_INVALID"];
                    let [status, reason] = invalid.map(str::to_string);
                    lettered(w, Some((status, reason)));
                }
                "the trigger is dead-lettered after a few tries, and alerted, and once the carrier can be reached and the dead letter is put back the booking is made once" => {
                    booked_once_reached(w).await;
                }
                other => panic!("nothing follows so: {other}"),
            }
        })
    }),
    then(r#"^"(\w+)" is never asked for a verdict$"#, |w, c| {
        never_asked(w, c.arg(0));
        done()
    }),
    then(
        r"^its effect runs again, with the same key as the first delivery$",
        |w, _| {
            runs_again(w);
            done()
        },
    ),
];

/// The scenario's reactors, its trigger, and the cursor its delivery
/// reads from.
#[derive(Clone, Default)]
pub(crate) struct Reactors {
    reactors: Vec<Def>,
    /// The trigger: its stream and sequence.
    trigger: Option<(Cover, u64)>,
}

impl Reactors {
    /// Whether the scenario declared a reactor.
    pub(crate) fn declared(&self) -> bool {
        !self.reactors.is_empty()
    }

    /// Each of them, with the aggregates that it follows.
    pub(crate) fn followed(&self) -> impl Iterator<Item = (String, Vec<String>)> + '_ {
        let followed = |def: &Def| (def.name.clone(), vec![def.source.clone()]);
        self.reactors.iter().map(followed)
    }

    /// The facts that they send, by full name.
    pub(crate) fn sends(&self) -> impl Iterator<Item = String> + '_ {
        let sent = |def: &Def| full_name(&def.effect.output_aggregate, &def.effect.output);
        self.reactors.iter().map(sent)
    }

    /// The reactor `name` taken back: a step declares it anew, as its scenario
    /// has it act.
    pub(crate) fn forget(&mut self, name: &str) {
        self.reactors.retain(|def| def.name != name);
    }

    /// Every reactor of the scenario registered into `registry` by its
    /// descriptor: its effects its instance's, its verdict its own unless
    /// it is declared idempotent.
    pub(crate) fn register(&self, registry: &mut Registry) {
        for def in &self.reactors {
            let instance = def.instance();
            let registered = match def.idempotent {
                true => registry.idempotent_reactor(def.descriptor(), Effects(instance)),
                false => registry.reactor(def.descriptor(), instance),
            };
            registered.unwrap_or_else(|e| panic!("{} registers: {e}", def.name));
        }
    }
}

/// What a reactor's effect does for each trigger of its type: makes its
/// outside record under the trigger's key, and answers one `output` on
/// `output_aggregate`, in its arm.
#[derive(Clone)]
struct Effect {
    on: String,
    output_aggregate: String,
    output: String,
    arm: Arm,
    to: To,
}

/// The stream an output is for.
#[derive(Clone, Copy)]
enum To {
    /// The one at the trigger's root: its trigger's own, for an effect that
    /// reports back to it.
    ItsTriggers,
    /// One at a root of its own.
    Another,
    Named(&'static str),
}

/// How a reactor's verdict answers.
#[derive(Clone, Debug)]
enum Verdict {
    /// As one that knows its outside record: SKIP carrying the effect's
    /// outputs when the trigger's key has a record, else DELIVER.
    Knows,
    /// It fails with a bug of its own.
    Fails,
    /// Unset, which is no verdict.
    Unset,
    /// DELIVER, with what only the effect may answer.
    Oversteps,
    /// It cannot reach the outside world to look.
    Away,
}

/// What a verdict answered.
#[derive(Clone, Debug, PartialEq)]
enum Answered {
    Deliver,
    /// SKIP, carrying outputs of these types, by bare name.
    Skip(Vec<String>),
    Failed,
    Unset,
}

/// What the outside world saw of a reactor.
#[derive(Default)]
struct Seen {
    /// Each verdict asked: the trigger's sequence, its key, the answer.
    asked: Vec<(u64, Option<Uuid>, Answered)>,
    /// The keys of the outside records (bookings, receipts), in the order
    /// made.
    records: Vec<Option<Uuid>>,
    /// The keys of every effect run on a trigger of its type, its record
    /// made or not.
    effects: Vec<Option<Uuid>>,
    /// The carrier the booking names, outside.
    carrier: String,
    /// Where the next effect stays before it has done anything, if it does.
    stays: Option<Arc<Midway>>,
    /// Whether the next effect breaks off, its caller told nothing of what it did.
    breaks_off: bool,
    /// The carrier each SKIP's output named.
    carried: Vec<String>,
    /// How many records existed when the scenario's when began.
    records_before: usize,
    /// How many effects had run when the scenario's when began.
    effects_before: usize,
    /// How many messages business logic had been handed at each verdict.
    handed_by_then: Vec<usize>,
    /// Each verdict asked on a refusal: its key, and the answer.
    asked_of_refusals: Vec<(Option<Uuid>, Answered)>,
    /// How many refusals it was handed, and the keys of the records it
    /// cancelled for them.
    refusals: usize,
    cancelled: Vec<Option<Uuid>>,
}

/// A reactor as declared, and its outside world.
#[derive(Clone)]
struct Def {
    name: String,
    source: String,
    effect: Effect,
    /// What it answers before its effect's output.
    first: Option<Effect>,
    /// What it answers of the two, in its order, by name: both where a
    /// scenario says nothing else.
    answers: Option<Vec<String>>,
    /// The business logic it sends to.
    told: Vec<Arc<Business>>,
    idempotent: bool,
    verdict: Verdict,
    outside: Arc<Mutex<Seen>>,
    /// The sequences each instance was handed, the latest instance last:
    /// its private state, rebuilt afresh at a restart.
    handed: Vec<Arc<Mutex<Vec<u64>>>>,
}

impl Def {
    fn descriptor(&self) -> ComponentDescriptor {
        let sends = std::iter::once(&self.effect).chain(&self.first);
        ComponentDescriptor {
            name: self.name.clone(),
            program_version: "conformance".to_string(),
            kind: Some(component_descriptor::Kind::Reactor(ReactorDescriptor {
                input_aggregates: vec![self.source.clone()],
                sends: sends
                    .map(|effect| full_name(&effect.output_aggregate, &effect.output))
                    .collect(),
                idempotent: self.idempotent,
                shared_facts: Vec::new(),
            })),
        }
    }

    /// Its latest instance, as the registry runs it.
    fn instance(&self) -> Instance {
        let handed = self.handed.last().cloned().unwrap_or_default();
        Instance {
            effect: self.effect.clone(),
            first: self.first.clone(),
            answers: self.answers.clone(),
            told: self.told.clone(),
            verdict: self.verdict.clone(),
            outside: Arc::clone(&self.outside),
            handed,
        }
    }
}

/// `name` in `aggregate`'s package, by full name.
fn full_name(aggregate: &str, name: &str) -> String {
    format!("{}{name}", package(aggregate))
}

/// One instance of a reactor: its effects and its verdict.
#[derive(Clone)]
struct Instance {
    effect: Effect,
    first: Option<Effect>,
    answers: Option<Vec<String>>,
    told: Vec<Arc<Business>>,
    verdict: Verdict,
    outside: Arc<Mutex<Seen>>,
    handed: Arc<Mutex<Vec<u64>>>,
}

/// The stored event a trigger's book holds: its stream, sequence and bare
/// type name.
fn trigger_of(book: &EventBook) -> (Cover, u64, String) {
    let page = book.pages.first().cloned().unwrap_or_default();
    let name = angzarr_embedded::angzarr_router::page_event(&page)
        .map(bare)
        .unwrap_or_default();
    (
        book.cover.clone().unwrap_or_default(),
        page.plain_sequence(),
        name,
    )
}

impl Instance {
    /// The outputs its effect answers for `book`'s trigger, caused by the
    /// trigger, for a trigger of its type.
    fn outputs(&self, book: &EventBook) -> Vec<cpb::Output> {
        let (stream, at, name) = trigger_of(book);
        if name != self.effect.on {
            return Vec::new();
        }
        let both: Vec<&Effect> = self.first.iter().chain([&self.effect]).collect();
        let answered = match &self.answers {
            None => both,
            Some(names) => (names.iter())
                .flat_map(|name| both.iter().filter(move |one| one.output == *name))
                .copied()
                .collect(),
        };
        let outputs = answered.into_iter();
        outputs
            .map(|effect| self.output(&stream, at, effect))
            .collect()
    }

    /// How it answers a verdict asked on a refusal whose key is `key`: SKIP when
    /// its record is cancelled, else DELIVER.
    fn on_refusal(&self, key: &Option<Uuid>) -> cpb::VerdictResponse {
        let mut seen = self.seen();
        let (answer, response) = match seen.cancelled.contains(key) {
            true => (Answered::Skip(Vec::new()), cpb::ReactorVerdict::Skip),
            false => (Answered::Deliver, cpb::ReactorVerdict::Deliver),
        };
        seen.asked_of_refusals.push((key.clone(), answer));
        verdict(response)
    }

    /// `effect`'s output, naming the carrier booked, for the trigger at `at` of
    /// `stream`.
    fn output(&self, stream: &Cover, at: u64, effect: &Effect) -> cpb::Output {
        let trigger_root = stream.root.clone().unwrap_or_default();
        let root = match effect.to {
            To::Another => root(&format!("{trigger_root}+receipt")),
            To::ItsTriggers => trigger_root,
            To::Named(name) => root(name),
        };
        let any = Any {
            value: self.seen().carrier.clone().into_bytes().into(),
            ..payload(&effect.output_aggregate, &effect.output)
        };
        cpb::Output {
            cover: Some(angzarr_embedded::v1::Cover {
                aggregate: effect.output_aggregate.clone(),
                root: Some(root),
                ..Default::default()
            }),
            cause: Some(Sequence::at(at)),
            body: Some(match effect.arm {
                Arm::Fact => cpb::output::Body::Fact(any),
                Arm::Command => cpb::output::Body::Command(any),
            }),
            serialization: None,
        }
    }

    fn seen(&self) -> std::sync::MutexGuard<'_, Seen> {
        locked(&self.outside)
    }
}

impl ReactorService for Instance {
    fn react<'a>(
        &'a self,
        req: &'a cpb::ReactorTrigger,
        _deadline: Deadline,
    ) -> BoxFuture<'a, Result<cpb::ReactorResponse, CodedError>> {
        Box::pin(async move {
            let book = req.trigger.clone().unwrap_or_default();
            let (_, at, name) = trigger_of(&book);
            locked(&self.handed).push(at);
            let key = req.key.clone();
            let stays = self.seen().stays.take();
            if let Some(midway) = stays {
                midway.reached.notify_one();
                midway.goes_on.notified().await;
            }
            if std::mem::take(&mut self.seen().breaks_off) {
                let away = [("component", "ShipmentBooker"), ("cause", "broken-off")];
                let away = away.map(|(name, value)| (name.to_string(), value.to_string()));
                return Err(CodedError::spec(AngzarrReason::HandlerUnavailable, away));
            }
            let outputs = self.outputs(&book);
            let mut seen = self.seen();
            if name == self.effect.on {
                seen.effects.push(key.clone());
                if !seen.records.contains(&key) {
                    seen.records.push(key.clone());
                }
            }
            Ok(cpb::ReactorResponse { outputs })
        })
    }

    fn verdict<'a>(
        &'a self,
        req: &'a cpb::VerdictRequest,
        _deadline: Deadline,
    ) -> BoxFuture<'a, Result<cpb::VerdictResponse, CodedError>> {
        Box::pin(async move {
            use cpb::verdict_request::Cause;
            let trigger = match &req.cause {
                Some(Cause::Trigger(trigger)) => trigger,
                Some(Cause::Refusal(refusal)) => return Ok(self.on_refusal(&refusal.key)),
                None => panic!("a verdict on something: {req:?}"),
            };
            let book = trigger.trigger.clone().unwrap_or_default();
            let (_, at, _) = trigger_of(&book);
            let key = trigger.key.clone();
            let applied = self.seen().records.contains(&key);
            let (answer, response) = match &self.verdict {
                Verdict::Knows if applied => {
                    let outputs = self.outputs(&book);
                    (Answered::Skip(names(&outputs)), skip(outputs))
                }
                Verdict::Knows => (Answered::Deliver, Ok(verdict(cpb::ReactorVerdict::Deliver))),
                Verdict::Fails => {
                    let error = CodedError::bug("BOOKINGS_UNREADABLE", []);
                    (Answered::Failed, Err(error))
                }
                Verdict::Unset => (
                    Answered::Unset,
                    Ok(verdict(cpb::ReactorVerdict::Unspecified)),
                ),
                Verdict::Oversteps => {
                    let response = cpb::VerdictResponse {
                        outputs: self.outputs(&book),
                        ..verdict(cpb::ReactorVerdict::Deliver)
                    };
                    (Answered::Deliver, Ok(response))
                }
                Verdict::Away => {
                    let error = CodedError {
                        code: Code::Unavailable,
                        ..CodedError::bug("CARRIER_AWAY", [])
                    };
                    (Answered::Failed, Err(error))
                }
            };
            let handed = self.told.iter().map(|to| to.delivered().len()).sum();
            let mut seen = self.seen();
            if let Ok(response) = &response {
                seen.carried.extend(carriers(&response.outputs));
            }
            seen.asked.push((at, key, answer));
            seen.handed_by_then.push(handed);
            drop(seen);
            response
        })
    }

    fn handle_refusal<'a>(
        &'a self,
        request: &'a cpb::ReactorRefusal,
        _deadline: Deadline,
    ) -> BoxFuture<'a, Result<cpb::HandleRefusalResponse, CodedError>> {
        let mut seen = self.seen();
        seen.refusals += 1;
        seen.cancelled.push(request.key.clone());
        Box::pin(std::future::ready(
            Ok(cpb::HandleRefusalResponse::default()),
        ))
    }
}

/// A reactor declared idempotent: its instance's effects, and no verdict.
struct Effects(Instance);

impl ReactorService for Effects {
    fn react<'a>(
        &'a self,
        req: &'a cpb::ReactorTrigger,
        _deadline: Deadline,
    ) -> BoxFuture<'a, Result<cpb::ReactorResponse, CodedError>> {
        Box::pin(async move { self.0.react(req, Deadline::NONE).await })
    }
}

/// The verdict `verdict`, carrying nothing.
fn verdict(verdict: cpb::ReactorVerdict) -> cpb::VerdictResponse {
    cpb::VerdictResponse {
        verdict: verdict.into(),
        outputs: Vec::new(),
    }
}

/// SKIP, carrying `outputs`.
fn skip(outputs: Vec<cpb::Output>) -> Result<cpb::VerdictResponse, CodedError> {
    Ok(cpb::VerdictResponse {
        verdict: cpb::ReactorVerdict::Skip.into(),
        outputs,
    })
}

/// The payloads of `outputs`, either arm.
fn payloads(outputs: &[cpb::Output]) -> impl Iterator<Item = &Any> {
    outputs.iter().filter_map(|output| match &output.body {
        Some(cpb::output::Body::Fact(any) | cpb::output::Body::Command(any)) => Some(any),
        None => None,
    })
}

/// The bare type names of `outputs`.
fn names(outputs: &[cpb::Output]) -> Vec<String> {
    payloads(outputs).map(bare).collect()
}

/// The carrier each of `outputs` names.
fn carriers(outputs: &[cpb::Output]) -> Vec<String> {
    payloads(outputs)
        .map(|any| String::from_utf8_lossy(&any.value).into_owned())
        .collect()
}

// ------------------------------------------------------------------ lookups

/// The reactor `name`.
fn the_reactor<'w>(w: &'w mut Coordinator, name: &str) -> &'w mut Def {
    let found = w.reactors.reactors.iter_mut().find(|def| def.name == name);
    found.unwrap_or_else(|| panic!("a reactor {name}"))
}

/// The reactor `name`, read.
fn reactor<'w>(w: &'w Coordinator, name: &str) -> &'w Def {
    let found = w.reactors.reactors.iter().find(|def| def.name == name);
    found.unwrap_or_else(|| panic!("a reactor {name}"))
}

/// The reactor the scenario declared last: the one a step that names
/// none speaks of.
fn the_one(w: &Coordinator) -> &Def {
    let last = w.reactors.reactors.last();
    last.expect("a reactor")
}

/// The trigger: its stream and sequence.
fn trigger(w: &Coordinator) -> (Cover, u64) {
    w.reactors.trigger.clone().expect("a trigger recorded")
}

/// The trigger as an event reference.
fn trigger_ref(w: &Coordinator) -> EventRef {
    let (stream, at) = trigger(w);
    EventRef {
        stream: Some(stream),
        sequence: Some(Sequence::at(at)),
    }
}

/// The trigger's stable key for reactor `name`.
fn key(w: &Coordinator, name: &str) -> Option<Uuid> {
    trigger_key(&trigger_ref(w), name).ok()
}

/// The reaction id of reactor `name`'s output on the trigger.
fn reaction(w: &Coordinator, name: &str) -> Uuid {
    let def = reactor(w, name);
    let to = output_stream(w, def);
    let output = full_name(&def.effect.output_aggregate, &def.effect.output);
    reaction_id(&trigger_ref(w), name, placed(&to, &output)).expect("a reaction id")
}

/// The id of `sent`, one of reactor `name`'s outputs on the trigger.
fn sent_id(w: &Coordinator, name: &str, sent: &Effect) -> Uuid {
    let (stream, at) = trigger(w);
    let to = reactor(w, name).instance().output(&stream, at, sent);
    let output = full_name(&sent.output_aggregate, &sent.output);
    let to = placed(to.cover.as_ref().expect("its stream"), &output);
    reaction_id(&trigger_ref(w), name, to).expect("a reaction id")
}

/// The key of the refusal of what the scenario's reactor answers first.
fn refusal_key(w: &Coordinator) -> Option<Uuid> {
    let def = the_one(w);
    let refused = def.first.as_ref().expect("a command");
    callback_key(&sent_id(w, &def.name, refused), &def.name).ok()
}

/// The stream `def`'s output on the trigger lands on.
fn output_stream(w: &Coordinator, def: &Def) -> Cover {
    let (stream, at) = trigger(w);
    let output = def.instance().output(&stream, at, &def.effect);
    output.cover.expect("its stream")
}

/// The events of type `name` on `cover`'s stream, each with its fact id.
fn facts_on(w: &Coordinator, cover: &Cover, name: &str) -> Vec<Option<Uuid>> {
    let of_type = w.pages(cover).into_iter().filter(|page| {
        angzarr_embedded::angzarr_router::page_event(page).is_some_and(|any| bare(any) == name)
    });
    let ids = of_type.map(|page| {
        let meta = page.meta.unwrap_or_default();
        crate::tests::world::cause_of(&meta).0
    });
    ids.collect()
}

// ------------------------------------------------------------------ givens

fn declared(w: &mut Coordinator, name: String, source: String, effect: Effect, idempotent: bool) {
    w.aggregate(&source);
    w.business(&effect.output_aggregate)
        .declare_fact(&effect.output);
    let told = vec![w.business(&effect.output_aggregate)];
    w.reactors.reactors.push(Def {
        name,
        source,
        effect,
        first: None,
        answers: None,
        told,
        idempotent,
        verdict: Verdict::Knows,
        outside: Arc::default(),
        handed: vec![Arc::default()],
    });
}

fn not_idempotent(w: &mut Coordinator, name: String) {
    let def = reactor(w, &name);
    assert!(!def.idempotent, "{name} is declared idempotent");
    assert!(def.descriptor().kind.is_some_and(|kind| matches!(
        kind,
        component_descriptor::Kind::Reactor(declared) if !declared.idempotent
    )));
}

/// The order's stream holds events to `event` at `at`: those before it
/// written as another writer's, then the trigger.
async fn recorded_trigger(w: &mut Coordinator, order: String, event: String, at: u64) {
    let cover = w.cover("order", &order);
    w.speak_of(&order);
    let before = vec!["OrderCreated"; usize::try_from(at).expect("a sequence")];
    w.write(&cover, &before);
    w.write(&cover, &[event.as_str()]);
    w.reactors.trigger = Some((cover, at));
}

fn holds_no_booking(w: &mut Coordinator, name: String) {
    let seen = locked(&reactor(w, &name).outside);
    assert!(seen.records.is_empty(), "{name} holds a booking");
}

/// `name`'s effect applied on the trigger before: its outside record
/// under the trigger's key, and its output recorded at its destination
/// under its reaction id, as its delivery sent it.
async fn applied_before(w: &mut Coordinator, name: String) {
    let key = key(w, &name);
    {
        let mut seen = locked(&reactor(w, &name).outside);
        seen.records.push(key.clone());
        seen.effects.push(key);
    }
    records_output(w, &name).await;
}

/// `name` answers `command`, one of `aggregate`, before its effect's output.
fn answers_first(w: &mut Coordinator, name: &str, (aggregate, command): (&str, &str)) {
    let business = w.business(aggregate);
    business.sent(command);
    let on = the_one(w).effect.on.clone();
    let def = the_reactor(w, name);
    def.told.push(business);
    def.first = Some(Effect {
        on,
        output_aggregate: aggregate.to_string(),
        output: command.to_string(),
        arm: Arm::Command,
        to: To::Named("inv-7"),
    });
}

/// `name`'s booking for the trigger made outside, and nothing sent.
fn booked(w: &Coordinator, name: &str) {
    let key = key(w, name);
    locked(&reactor(w, name).outside).records.push(key);
}

/// The trigger handed to the scenario's reactor for the first time, while
/// shipping cannot be reached.
async fn waited(w: &mut Coordinator) {
    let to = output_stream(w, the_one(w)).root.expect("a root");
    w.business("shipping").turns_away(Some((to, away())));
    let name = the_one(w).name.clone();
    deliver(w, &name).await;
    assert_eq!(w.business("shipping").delivered().len(), 3, "a few tries");
    assert_eq!(w.letters(), []);
    assert_eq!(locked(&the_one(w).outside).records.len(), 1, "booked once");
}

/// The carrier was asked for a few times; once it can be reached, the letter put
/// back has the booking made.
async fn booked_once_reached(w: &mut Coordinator) {
    lettered(w, None);
    assert_eq!(locked(&the_one(w).outside).asked.len(), 3, "a few tries");
    let name = the_one(w).name.clone();
    the_reactor(w, &name).verdict = Verdict::Knows;
    puts_back(w, Some(Which::Handler(name.clone()))).await;
    made(w, "one".to_string());
    assert_eq!(w.letters(), []);
    past(w, name, trigger(w).1);
}

/// `name` was handed `times` refusals, and cancelled its booking for each.
fn cancels(w: &Coordinator, name: &str, times: usize) {
    let key = refusal_key(w);
    let seen = locked(&reactor(w, name).outside);
    assert_eq!(seen.refusals, times);
    assert_eq!(seen.cancelled, [key], "cancelled once in all");
}

/// `sent`, one of `name`'s outputs on the trigger, handled at its destination
/// under its reaction id, as `name`'s delivery sent it.
async fn sent_before(w: &mut Coordinator, name: &str, sent: &Effect) {
    let (stream, at) = trigger(w);
    let to = reactor(w, name).instance().output(&stream, at, sent);
    let cover = to.cover.expect("its stream");
    let mut book = w.command(&cover, &sent.output);
    let id = sent_id(w, name, sent);
    let page = book.page.as_mut().expect("a page");
    page.command_id = Some(id);
    page.provenance = Some(command_page::Provenance::Produced(Produced {
        causation: Some(trigger_ref(w)),
        component: name.to_string(),
        depth: 1,
    }));
    w.handle(book).await;
    assert_eq!(w.pages(&cover).len(), 1, "{} handled", sent.output);
}

/// `name`'s output on the trigger recorded at its destination, as its
/// delivery sent it.
async fn records_output(w: &mut Coordinator, name: &str) {
    let def = reactor(w, name);
    let (cover, output) = (output_stream(w, def), def.effect.output.clone());
    let carrier = locked(&def.outside).carrier.clone();
    let payload = Some(Any {
        value: carrier.into_bytes().into(),
        ..payload(&cover.aggregate, &output)
    });
    let book = ReferenceBook {
        cover: Some(cover.clone()),
        page: Some(FactPage {
            payload,
            provenance: Some(fact_page::Provenance::Produced(Produced {
                causation: Some(trigger_ref(w)),
                component: name.to_string(),
                depth: 1,
            })),
            fact_id: Some(reaction(w, name)),
            correlation_id: None,
            serialization: None,
        }),
    };
    w.handle(book).await;
    assert_eq!(facts_on(w, &cover, &output).len(), 1, "{output} recorded");
}

/// `name`'s position at the trigger's sequence `at`, the trigger owed.
async fn not_past(w: &mut Coordinator, name: String, at: u64) {
    let (cover, trigger_at) = trigger(w);
    assert_eq!(at, trigger_at, "the trigger's sequence");
    marked_at(w, &name, &cover, at).await;
}

/// `name`'s position on `cover` moved to `at`.
async fn marked_at(w: &Coordinator, name: &str, cover: &Cover, at: u64) {
    let stream = StreamRef::try_from(cover).expect("a stream");
    let marked = angzarr_embedded::testing::mark(&w.store, name, stream, at);
    marked.await.expect("the position is written");
}

// ------------------------------------------------------------------- whens

/// The trigger handed to `name`: its position moved to the trigger unless
/// it holds one, then the running reactor told of it.
async fn deliver(w: &mut Coordinator, name: &str) {
    let (cover, at) = trigger(w);
    if w.position(name, &cover) < at {
        marked_at(w, name, &cover, at).await;
    }
    w.hears_of(&[cover]).await;
}

/// The scenario's when begins: what the givens did is behind it.
fn begin(w: &mut Coordinator) {
    w.begin();
    for def in &w.reactors.reactors {
        let mut seen = locked(&def.outside);
        seen.records_before = seen.records.len();
        seen.effects_before = seen.effects.len();
    }
}

/// The program of the reactor `name` ends in the middle of its effect for the `event`
/// that the order recorded, nothing booked yet.
async fn crashed_at_work(w: &mut Coordinator, name: &str, event: &str) {
    let midway = Arc::<Midway>::default();
    locked(&reactor(w, name).outside).stays = Some(Arc::clone(&midway));
    let command = format!("Record{event}");
    w.business("order").sent(&command);
    w.started();
    w.hosted().settles = false;
    records_each(w, &[(ORDER, &command)]).await;
    let running = w.hosted().running();
    running.block_on("the reactor is at work", midway.reached.notified());
    w.hosted().crash();
    let seen = locked(&reactor(w, name).outside);
    assert_eq!((seen.asked.len(), seen.records.len()), (1, 0));
}

/// The reactor `name`, in a process of its own that the row's broker feeds, begins its
/// effect for the `event` that the order recorded, and its call breaks off: the one try
/// that it has.
async fn unanswered(w: &mut Coordinator, name: &str, event: &str) {
    locked(&reactor(w, name).outside).breaks_off = true;
    w.retry.max_retries = 0;
    let commands = [event, LATER].map(|event| format!("Record{event}"));
    let order = w.business("order");
    commands.iter().for_each(|command| order.sent(command));
    let bus = w.row["event bus"].clone();
    w.configured_as("in another process", &bus);
    let apart = w.apart();
    apart.watches_its_broker();
    // The broker's time is its own, and no step moves it.
    apart.world.hosted().retry_on = Some(SOON);
    w.hosted().settles = false;
    records_each(w, &[(ORDER, &commands[0])]).await;
    let clock = Arc::clone(&w.hosted().clock);
    until("the event is on the DLQ", || {
        // The effect's start holds by this clock.
        clock.advance(Duration::from_millis(5));
        w.apart().world.letters().len() == 1
    });
    let world = &mut w.apart().world;
    world.dlq.before = world.letters();
    let stream = w.cover("order", ORDER);
    w.reactors.trigger = Some((stream, 0));
}

/// What the row says is new to the event on the DLQ, and the broker's answer to it.
async fn is_new(w: &mut Coordinator) {
    let clock = Arc::clone(&w.hosted().clock);
    if w.row["something new"] == "the order records its next event" {
        records_each(w, &[(ORDER, &format!("Record{LATER}"))]).await;
        let again = Said::Again(w.cover("order", ORDER), 1);
        let noted = Arc::clone(&w.apart().noted);
        return until("the broker is to bring it again", || {
            clock.advance(Duration::from_millis(5));
            locked(&noted).contains(&again)
        });
    }
    assert_eq!(
        w.row["something new"],
        "an operator puts the dead letter back"
    );
    let which = Which::Handler(the_one(w).name.clone());
    let running = w.apart().world.hosted().running();
    let app = Arc::clone(&running.app);
    let told = running.block_on("the operator is answered", async move {
        let mut asked = app.put_back(Some(which)).await.expect("begun");
        asked.next().await.expect("one").expect_err("not now")
    });
    assert_eq!(told.key, "angzarr-embedded-another-copy-at-work");
}

/// `span` passes, and then the broker brings what waits once more, which it is asked to
/// bring again. A little time goes on passing until then, a tenth of `span` at most: two
/// events that are brought at once wait for each other by this clock.
fn brought_again_after(w: &mut Coordinator, span: Duration) {
    let clock = Arc::clone(&w.hosted().clock);
    clock.advance(span);
    let latest = clock.elapsed() + span / 10;
    let noted = Arc::clone(&w.apart().noted);
    let again = || {
        let noted = locked(&noted);
        noted
            .iter()
            .filter(|said| matches!(said, Said::Again(..)))
            .count()
    };
    let before = again();
    until("the broker brings it again", || {
        if clock.elapsed() < latest {
            clock.advance(Duration::from_millis(5));
        }
        again() > before
    });
}

async fn delivered(w: &mut Coordinator, name: String) {
    begin(w);
    deliver(w, &name).await;
}

// ------------------------------------------------------------------- thens

fn answered(w: &mut Coordinator, name: String, answer: Answered) {
    let key = key(w, &name);
    let at = trigger(w).1;
    let seen = locked(&reactor(w, &name).outside);
    let on_trigger: Vec<&(u64, Option<Uuid>, Answered)> = (seen.asked.iter())
        .filter(|(asked, ..)| *asked == at)
        .collect();
    assert_eq!(
        on_trigger,
        [&(at, key, answer)],
        "asked once, with the trigger's key"
    );
}

/// Bookings made since the when.
fn made(w: &mut Coordinator, count: String) {
    let seen = locked(&the_one(w).outside);
    let made = seen.records.len() - seen.records_before;
    let expected = match count.as_str() {
        "one" => 1,
        _ => 0,
    };
    assert_eq!(made, expected, "bookings made");
    if expected == 1 {
        let key = key(w, &the_one(w).name);
        assert_eq!(seen.records.last(), Some(&key), "under the trigger's key");
    }
}

/// The output sent again under its reaction id: answered DUPLICATE, its
/// events found under its id, so its destination's business code is
/// handed nothing and the trigger is handled; the destination holds it
/// once.
fn duplicate(w: &mut Coordinator, output: String) {
    let def = (w.reactors.reactors.iter())
        .find(|def| def.effect.output == output)
        .unwrap_or_else(|| panic!("a reactor recording {output}"));
    let name = def.name.clone();
    let cover = output_stream(w, def);
    let (resent, skipped) = {
        let seen = locked(&def.outside);
        let skip = Answered::Skip(vec![output.clone()]);
        let skipped = (seen.asked.iter()).any(|(_, _, answer)| *answer == skip);
        (seen.effects.len() > seen.effects_before, skipped)
    };
    assert!(resent || skipped, "{output} sent again");
    let handed = w.business(&cover.aggregate).delivered();
    assert!(handed.is_empty(), "handed to business code: {handed:?}");
    assert_eq!(
        facts_on(w, &cover, &output),
        [Some(reaction(w, &name))],
        "held once"
    );
    let (order, at) = trigger(w);
    assert_eq!(w.position(&name, &order), at + 1, "the trigger handled");
}

/// `name` is past `at` and what the order recorded after it.
fn past(w: &mut Coordinator, name: String, at: u64) {
    let (cover, _) = trigger(w);
    let head = w.pages(&cover).len() as u64;
    assert!(head > at, "the order holds {at}");
    assert_eq!(w.position(&name, &cover), head, "past {at}");
}

/// The trigger dead-lettered by the scenario's reactor, and alerted;
/// `reason`, when named, its status and key.
fn lettered(w: &mut Coordinator, reason: Option<(String, String)>) {
    let name = the_one(w).name.clone();
    let (cover, at) = trigger(w);
    let letters = w.letters();
    let of_trigger = letters.iter().find(|letter| {
        let at_it = letter.event.plain_sequence() == at;
        letter.handler == name && letter.stream == cover && at_it
    });
    let letter = of_trigger.unwrap_or_else(|| panic!("the trigger's letter: {letters:?}"));
    assert!(!w.alerts().is_empty(), "an alert");
    let Some((status, key)) = reason else {
        return;
    };
    let why = crate::tests::outcomes::reason_of(letter).expect("a reason");
    assert_eq!(why.code, key, "{letter:?}");
    let failed = w.last_failed();
    let code = angzarr_embedded::angzarr_proto::google::rpc::Code::from_str_name(&status);
    assert_eq!(failed.status, code, "{failed:?}");
}

fn never_asked(w: &mut Coordinator, name: String) {
    let seen = locked(&reactor(w, &name).outside);
    assert_eq!(seen.asked, [], "never asked");
}

/// The idempotent reactor's effect ran on this delivery, with the key of
/// the one before.
fn runs_again(w: &mut Coordinator) {
    let def = (w.reactors.reactors.iter())
        .find(|def| def.idempotent)
        .expect("a reactor declared idempotent");
    let key = key(w, &def.name);
    let seen = locked(&def.outside);
    let first = seen.effects[..seen.effects_before].to_vec();
    let again = seen.effects[seen.effects_before..].to_vec();
    assert_eq!(
        first,
        std::slice::from_ref(&key),
        "the first delivery's key"
    );
    assert_eq!(again, [key], "run again, with the same key");
}

/// The scenario's reactor sent nothing: no output reached any aggregate.
/// streams.feature's "nothing is sent" binding reads this for a scenario
/// that declares a reactor ([`Reactors::declared`]).
pub(crate) fn sent_nothing(w: &mut Coordinator) {
    let def = the_one(w);
    let cover = output_stream(w, def);
    assert_eq!(w.pages(&cover), [], "nothing recorded at its destination");
    let handed = w.business(&cover.aggregate).delivered();
    assert!(handed.is_empty(), "handed {handed:?}");
}

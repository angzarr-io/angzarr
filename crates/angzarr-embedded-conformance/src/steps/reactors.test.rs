//! reactor_delivery.feature (decision 14.173): a reactor, the event
//! handler that may do I/O, registered by its descriptor
//! (`Registry::reactor`, `Registry::idempotent_reactor`) beside the
//! scenario's aggregates and run on a policy's step. Its outside world is
//! [`Outside`]: the carrier bookings and receipts its effects make, each
//! under the trigger's key, and every verdict it was asked. A delivery is
//! the bus driven from the change-feed cursor taken before the trigger was
//! recorded, with a served bus's semantics (the feature is one of
//! [`crate::SERVED`]): retries, then the failure setting.
//!
//! The order's events before the trigger are not the scenario's: a reactor
//! delivered the trigger is past them (its position at the trigger),
//! unless a given put it elsewhere.

use std::sync::{Arc, Mutex};

use angzarr_embedded::angzarr_ports::{ChangeCursor, Changes as _, SnapshotStore as _};
use angzarr_embedded::angzarr_router::cpb;
use angzarr_embedded::angzarr_router::cpb::ReactorService;
use angzarr_embedded::angzarr_router::error::CodedError;
use angzarr_embedded::angzarr_router::send::BoxFuture;
use angzarr_embedded::angzarr_router::Deadline;
use angzarr_embedded::ids::{reaction_id, trigger_fact_id};
use angzarr_embedded::v1::{
    component_descriptor, fact_page, ComponentDescriptor, Cover, EventBook, EventRef, FactPage,
    Produced, ReactorDescriptor, ReferenceBook, Sequence, StateDescriptor, Uuid,
};
use angzarr_embedded::{Any, EventStore as _, Registry, StreamRef};

use crate::tests::bind::{done, given, then, when, Binding, Captures as _};
use crate::tests::handler_failure::{mode, own};
use crate::tests::policy::{bare, locked, payload, Arm};
use crate::tests::world::{package, root, Coordinator};

/// This module's steps, bound.
pub(crate) const STEPS: &[Binding<Coordinator>] = &[
    given(
        r#"^a reactor "(\w+)" that books a carrier for each "(\w+)" of aggregate "([\w-]+)" and records "(\w+)" on aggregate "([\w-]+)"$"#,
        |w, c| {
            let effect = Effect {
                on: c.arg(1),
                output_aggregate: c.arg(4),
                output: c.arg(3),
                arm: Arm::Fact,
                another_root: false,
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
                another_root: true,
            };
            declared(w, c.arg(0), "order".to_string(), effect, true);
            done()
        },
    ),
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
        r"^a carrier booking for the trigger's key already exists outside$",
        |w, _| {
            booking_exists(w);
            done()
        },
    ),
    given(r#"^every verdict of "(\w+)" fails INTERNAL$"#, |w, c| {
        the_reactor(w, &c.arg::<String>(0)).verdict = Verdict::Fails;
        done()
    }),
    given(r#"^"(\w+)"'s failure setting is (PARK|HALT)$"#, |w, c| {
        has_setting(w, c.arg(0), c.arg(1));
        done()
    }),
    given(r#"^"(\w+)" answers its verdict unset$"#, |w, c| {
        the_reactor(w, &c.arg::<String>(0)).verdict = Verdict::Unset;
        done()
    }),
    given(
        r#"^"(\w+)" answers SKIP carrying "(\w+)", which its sends do not list$"#,
        |w, c| {
            skips_carrying(w, c.arg(0), c.arg(1));
            done()
        },
    ),
    given(
        r#"^"(\w+)" booked a carrier for the order's "(\w+)" and (\w+) recorded "(\w+)"$"#,
        |w, c| Box::pin(async move { applied_before(w, c.arg(0)).await }),
    ),
    given(
        r#"^"(\w+)" booked a carrier for the order's "(\w+)" and shipping recorded "(\w+)" naming that carrier$"#,
        |w, c| {
            Box::pin(async move {
                locked(&the_one(w).outside).carrier = FIRST_CARRIER;
                applied_before(w, c.arg(0)).await;
            })
        },
    ),
    given(
        r"^the booking has since been moved to another carrier outside$",
        |w, _| {
            locked(&the_one(w).outside).carrier = OTHER_CARRIER;
            done()
        },
    ),
    given(
        r#"^"(\w+)" may also send the (fact|command) (\w+) to aggregate "([\w-]+)"$"#,
        |w, c| {
            may_also_send(w, c.arg(0), c.arg(1), c.arg(2), c.arg(3));
            done()
        },
    ),
    given(
        r#"^"(\w+)" declares a kept state: the carriers it has booked for an order$"#,
        |w, c| {
            the_reactor(w, &c.arg::<String>(0)).keeps_state = true;
            done()
        },
    ),
    given(
        r#"^"(\w+)"'s position did not move past sequence (\d+)$"#,
        |w, c| Box::pin(async move { not_past(w, c.arg(0), c.arg(1)).await }),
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
    given(
        r#"^"(\w+)" handled the order's events to sequence (\d+), booking one carrier$"#,
        |w, c| Box::pin(async move { handled_to(w, c.arg(0), c.arg(1)).await }),
    ),
    when(
        r#"^the order's "(\w+)" is delivered to "(\w+)"(?: again)?$"#,
        |w, c| Box::pin(async move { delivered(w, c.arg(1)).await }),
    ),
    when(
        r#"^the order's "\w+" is delivered to "(\w+)", which (runs its effect and answers|answers SKIP, carrying) (\w+) for that same order$"#,
        |w, c| Box::pin(async move { reports_back(w, c.arg(0), c.arg(1), c.arg(2)).await }),
    ),
    when(
        r#"^"(\w+)" answers DELIVER for the order's "\w+", with a state$"#,
        |w, c| {
            Box::pin(async move {
                let name: String = c.arg(0);
                the_reactor(w, &name).verdict = Verdict::DeliverWithState;
                delivered(w, name).await;
            })
        },
    ),
    when(
        r#"^"(\w+)" restarts and rebuilds its private state$"#,
        |w, c| Box::pin(async move { restarted(w, c.arg(0)).await }),
    ),
    then(
        r#"^"(\w+)" was asked for its verdict on it, with the trigger's key, and answered DELIVER$"#,
        |w, c| {
            answered(w, c.arg(0), Answered::Deliver);
            done()
        },
    ),
    then(r#"^"(\w+)" answers SKIP, carrying "(\w+)"$"#, |w, c| {
        let carrying = vec![c.arg::<String>(1)];
        answered(w, c.arg(0), Answered::Skip(carrying));
        done()
    }),
    then(
        r#"^"(\w+)" answers SKIP, carrying "(\w+)" naming the other carrier$"#,
        |w, c| {
            let carrying = vec![c.arg::<String>(1)];
            answered(w, c.arg(0), Answered::Skip(carrying));
            let carried = locked(&the_one(w).outside).carried.clone();
            assert_eq!(carried, [OTHER_CARRIER], "the carrier it names");
            done()
        },
    ),
    then(r"^shipping answers it DUPLICATE$", |w, _| {
        let output = the_one(w).effect.output.clone();
        duplicate(w, output);
        done()
    }),
    then(
        r#"^(\w+) holds "(\w+)" once, naming the carrier first booked$"#,
        |w, c| {
            holds_once(w, c.arg(0), c.arg(1));
            names_first_carrier(w);
            done()
        },
    ),
    then(
        r"^the order handles (\w+) once, what it decides recorded after sequence (\d+)$",
        |w, c| {
            handled_after(w, c.arg(0), c.arg(1));
            done()
        },
    ),
    then(r"^no state is kept for the order$", |w, _| {
        Box::pin(no_state_kept(w))
    }),
    then(r"^(one|no) carrier booking is made$", |w, c| {
        made(w, c.arg(0));
        done()
    }),
    then(r"^one carrier booking exists$", |w, _| {
        exists_once(w);
        done()
    }),
    then(
        r#"^(\w+) records "(\w+)" once, under the reaction id of the trigger, "(\w+)" and index (\d+)$"#,
        |w, c| {
            recorded_under(w, c.arg(0), c.arg(1), c.arg(2), c.arg(3));
            done()
        },
    ),
    then(r#"^(\w+) holds "(\w+)" for the order once$"#, |w, c| {
        holds_once(w, c.arg(0), c.arg(1));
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
        r"^the trigger is dead-lettered with (\w+) (ANGZARR_REASON_\w+)$",
        |w, c| {
            let status: String = c.arg(0);
            lettered(w, Some((status, c.arg(1))));
            done()
        },
    ),
    then(
        r#"^the order's stream is parked for "(\w+)" at sequence (\d+)$"#,
        |w, c| Box::pin(async move { parked(w, c.arg(0), c.arg(1), false).await }),
    ),
    then(
        r#"^"(\w+)" is halted, the order's stream parked at sequence (\d+)$"#,
        |w, c| Box::pin(async move { parked(w, c.arg(0), c.arg(1), true).await }),
    ),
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
    then(
        r#"^"(\w+)" is handed nothing of the order below sequence (\d+)$"#,
        |w, c| {
            handed_nothing_below(w, c.arg(0), c.arg(1));
            done()
        },
    ),
];

/// The scenario's reactors, its trigger, and the cursor its delivery
/// reads from.
#[derive(Default)]
pub(crate) struct Reactors {
    reactors: Vec<Def>,
    /// The trigger: its stream and sequence.
    trigger: Option<(Cover, u64)>,
    /// The change-feed cursor taken before the trigger was recorded.
    since: Option<ChangeCursor>,
}

impl Reactors {
    /// Whether the scenario declared a reactor.
    pub(crate) fn declared(&self) -> bool {
        !self.reactors.is_empty()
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
/// `output_aggregate`, in its arm, at the trigger's root (its trigger's own
/// stream, for one reporting back to it), or at a root of its own.
#[derive(Clone)]
struct Effect {
    on: String,
    output_aggregate: String,
    output: String,
    arm: Arm,
    another_root: bool,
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
    /// On a trigger of the effect's type, SKIP, carrying an output of this
    /// type on the effect's output aggregate; on any other, DELIVER.
    SkipCarrying(String),
    /// DELIVER, with a state, which only a SKIP may return.
    DeliverWithState,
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
    carrier: &'static str,
    /// The carrier each SKIP's output named.
    carried: Vec<String>,
    /// How many records existed when the scenario's when began.
    records_before: usize,
    /// How many effects had run when the scenario's when began.
    effects_before: usize,
}

/// The carrier a booking was made with.
const FIRST_CARRIER: &str = "the first carrier";

/// The carrier a booking is moved to, outside, after it was made.
const OTHER_CARRIER: &str = "another carrier";

/// The state a reactor that keeps one declares.
const KEPT_STATE: &str = "shipping.v1.CarriersBooked";

/// A reactor as declared, and its outside world.
struct Def {
    name: String,
    source: String,
    effect: Effect,
    /// What it may send beside its effect's output.
    also: Option<Effect>,
    keeps_state: bool,
    idempotent: bool,
    verdict: Verdict,
    outside: Arc<Mutex<Seen>>,
    /// The sequences each instance was handed, the latest instance last:
    /// its private state, rebuilt afresh at a restart.
    handed: Vec<Arc<Mutex<Vec<u64>>>>,
}

impl Def {
    fn descriptor(&self) -> ComponentDescriptor {
        let sends = std::iter::once(&self.effect).chain(&self.also);
        let state = self.keeps_state.then(|| StateDescriptor {
            type_name: KEPT_STATE.to_string(),
        });
        ComponentDescriptor {
            name: self.name.clone(),
            rules_version: "conformance".to_string(),
            kind: Some(component_descriptor::Kind::Reactor(ReactorDescriptor {
                input_aggregates: vec![self.source.clone()],
                sends: sends
                    .map(|effect| full_name(&effect.output_aggregate, &effect.output))
                    .collect(),
                idempotent: self.idempotent,
                per_call: 0,
                state,
            })),
        }
    }

    /// Its latest instance, as the registry runs it.
    fn instance(&self) -> Instance {
        let handed = self.handed.last().cloned().unwrap_or_default();
        Instance {
            effect: self.effect.clone(),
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
    /// The outputs its effect answers for `book`'s trigger: one of its
    /// output type, caused by the trigger, for a trigger of its type.
    fn outputs(&self, book: &EventBook) -> Vec<cpb::Output> {
        let (stream, at, name) = trigger_of(book);
        if name != self.effect.on {
            return Vec::new();
        }
        vec![self.output(&stream, at, &self.effect.output)]
    }

    /// An output of type `name` on the output aggregate, in the effect's
    /// arm, naming the carrier booked, for the trigger at `at` of `stream`.
    fn output(&self, stream: &Cover, at: u64, name: &str) -> cpb::Output {
        let trigger_root = stream.root.clone().unwrap_or_default();
        let root = match self.effect.another_root {
            true => root(&format!("{trigger_root}+receipt")),
            false => trigger_root,
        };
        let any = Any {
            value: self.seen().carrier.as_bytes().into(),
            ..payload(&self.effect.output_aggregate, name)
        };
        cpb::Output {
            cover: Some(angzarr_embedded::v1::Cover {
                root: Some(root),
                ..Default::default()
            }),
            cause: Some(Sequence::at(at)),
            body: Some(match self.effect.arm {
                Arm::Fact => cpb::output::Body::Fact(any),
                Arm::Command => cpb::output::Body::Command(any),
            }),
            expected_sequence: None,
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
            let key = req.keys.first().cloned();
            let outputs = self.outputs(&book);
            let mut seen = self.seen();
            if name == self.effect.on {
                seen.effects.push(key.clone());
                if !seen.records.contains(&key) {
                    seen.records.push(key.clone());
                }
            }
            Ok(cpb::ReactorResponse {
                state: None,
                outputs,
            })
        })
    }

    fn verdict<'a>(
        &'a self,
        req: &'a cpb::VerdictRequest,
        _deadline: Deadline,
    ) -> BoxFuture<'a, Result<cpb::VerdictResponse, CodedError>> {
        Box::pin(async move {
            use cpb::verdict_request::Cause;
            let Some(Cause::Trigger(trigger)) = &req.cause else {
                panic!("a verdict on a trigger, not {req:?}");
            };
            let book = trigger.trigger.clone().unwrap_or_default();
            let (stream, at, name) = trigger_of(&book);
            let key = trigger.keys.first().cloned();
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
                Verdict::SkipCarrying(output) if name == self.effect.on => {
                    let outputs = vec![self.output(&stream, at, output)];
                    (Answered::Skip(names(&outputs)), skip(outputs))
                }
                Verdict::SkipCarrying(_) => {
                    (Answered::Deliver, Ok(verdict(cpb::ReactorVerdict::Deliver)))
                }
                Verdict::DeliverWithState => {
                    let state = Any {
                        type_url: format!("/{KEPT_STATE}"),
                        value: Default::default(),
                    };
                    let deliver = verdict(cpb::ReactorVerdict::Deliver);
                    let response = cpb::VerdictResponse {
                        state: Some(state),
                        ..deliver
                    };
                    (Answered::Deliver, Ok(response))
                }
            };
            let mut seen = self.seen();
            if let Ok(response) = &response {
                seen.carried.extend(carriers(&response.outputs));
            }
            seen.asked.push((at, key, answer));
            drop(seen);
            response
        })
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
        verdicts: vec![verdict.into()],
        outputs: Vec::new(),
        state: None,
    }
}

/// SKIP, carrying `outputs`.
fn skip(outputs: Vec<cpb::Output>) -> Result<cpb::VerdictResponse, CodedError> {
    Ok(cpb::VerdictResponse {
        verdicts: vec![cpb::ReactorVerdict::Skip.into()],
        outputs,
        state: None,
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
    trigger_fact_id(&trigger_ref(w), name).ok()
}

/// Reactor `name`'s output `index` on the trigger: its reaction id.
fn reaction(w: &Coordinator, name: &str, index: u32) -> Uuid {
    reaction_id(&trigger_ref(w), name, index).expect("a reaction id")
}

/// The stream `def`'s output on the trigger lands on.
fn output_stream(w: &Coordinator, def: &Def) -> Cover {
    let (stream, at) = trigger(w);
    let output = def.instance().output(&stream, at, &def.effect.output);
    Cover {
        aggregate: def.effect.output_aggregate.clone(),
        root: output.cover.and_then(|cover| cover.root),
        edition: None,
    }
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
    w.reactors.reactors.push(Def {
        name,
        source,
        effect,
        also: None,
        keeps_state: false,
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
/// written as another writer's, then the cursor taken, then the trigger.
async fn recorded_trigger(w: &mut Coordinator, order: String, event: String, at: u64) {
    let cover = w.cover("order", &order);
    w.speak_of(&order);
    let before = vec!["OrderCreated"; usize::try_from(at).expect("a sequence")];
    w.write(&cover, &before);
    let cursor = w.store.changes_cursor().await.expect("the feed's cursor");
    w.write(&cover, &[event.as_str()]);
    w.reactors.since = Some(cursor);
    w.reactors.trigger = Some((cover, at));
}

fn holds_no_booking(w: &mut Coordinator, name: String) {
    let seen = locked(&reactor(w, &name).outside);
    assert!(seen.records.is_empty(), "{name} holds a booking");
}

fn booking_exists(w: &mut Coordinator) {
    let name = the_one(w).name.clone();
    let key = key(w, &name);
    locked(&the_one(w).outside).records.push(key);
}

fn has_setting(w: &mut Coordinator, name: String, setting: String) {
    own(w, &name, mode(&setting), None);
}

fn skips_carrying(w: &mut Coordinator, name: String, carrying: String) {
    let def = the_reactor(w, &name);
    let sends = def.descriptor();
    let listed = full_name(&def.effect.output_aggregate, &carrying);
    assert!(
        !format!("{sends:?}").contains(&listed),
        "its sends list {carrying}"
    );
    def.verdict = Verdict::SkipCarrying(carrying);
}

/// `name`'s effect applied on the trigger before: its outside record
/// under the trigger's key, and its output recorded at its destination
/// under its reaction id, as its delivery sent it.
async fn applied_before(w: &mut Coordinator, name: String) {
    let key = key(w, &name);
    let def = reactor(w, &name);
    let (cover, output) = (output_stream(w, def), def.effect.output.clone());
    {
        let mut seen = locked(&def.outside);
        seen.records.push(key.clone());
        seen.effects.push(key);
    }
    let carrier = locked(&def.outside).carrier;
    let payload = Some(Any {
        value: carrier.as_bytes().into(),
        ..payload(&cover.aggregate, &output)
    });
    let book = ReferenceBook {
        cover: Some(cover.clone()),
        page: Some(FactPage {
            payload,
            provenance: Some(fact_page::Provenance::Produced(Produced {
                causation: Some(trigger_ref(w)),
                component: name.clone(),
                depth: 1,
            })),
            fact_id: Some(reaction(w, &name, 0)),
            correlation_id: None,
        }),
    };
    w.handle(book).await;
    assert_eq!(facts_on(w, &cover, &output).len(), 1, "{output} recorded");
}

/// `name`'s sends list `output` of `aggregate` too, which takes it.
fn may_also_send(
    w: &mut Coordinator,
    name: String,
    arm: String,
    output: String,
    aggregate: String,
) {
    let business = w.business(&aggregate);
    let arm = match arm.as_str() {
        "fact" => {
            business.declare_fact(&output);
            Arm::Fact
        }
        _ => {
            business.sent(&output);
            Arm::Command
        }
    };
    let def = the_reactor(w, &name);
    def.also = Some(Effect {
        output_aggregate: aggregate,
        output,
        arm,
        ..def.effect.clone()
    });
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

async fn handled_to(w: &mut Coordinator, name: String, at: u64) {
    assert_eq!(trigger(w).1, at, "the trigger's sequence");
    deliver(w, &name).await;
    let seen = locked(&reactor(w, &name).outside);
    assert_eq!(seen.records.len(), 1, "one carrier booked");
}

// ------------------------------------------------------------------- whens

/// The trigger handed to `name`: its position moved to the trigger unless
/// it holds one, then the bus driven from the cursor taken before the
/// trigger was recorded.
async fn deliver(w: &mut Coordinator, name: &str) {
    let (cover, at) = trigger(w);
    if w.position(name, &cover) < at {
        marked_at(w, name, &cover, at).await;
    }
    let since = w.reactors.since.clone();
    drive(w, since).await;
}

/// The bus driven from `since` (the restart read, for `None`).
async fn drive(w: &mut Coordinator, since: Option<ChangeCursor>) {
    let registry = Arc::new(w.registry());
    let store = w.store.clone();
    let kernel = w.kernel(&registry);
    let driven = w
        .logged
        .during(kernel.drive(&store, since.as_ref(), None))
        .await;
    driven.expect("the drive ends");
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

async fn delivered(w: &mut Coordinator, name: String) {
    begin(w);
    deliver(w, &name).await;
}

/// The trigger delivered to `name`, whose effect, or whose verdict, SKIP,
/// answers `output` for the order the trigger is of.
async fn reports_back(w: &mut Coordinator, name: String, how: String, output: String) {
    let def = the_reactor(w, &name);
    let reporting = def.also.take().expect("what it may also send");
    assert_eq!(reporting.output, output);
    def.also = Some(std::mem::replace(&mut def.effect, reporting));
    if how.starts_with("answers SKIP") {
        def.verdict = Verdict::SkipCarrying(output);
    }
    delivered(w, name).await;
}

/// A restart: a new instance of `name`, its private state rebuilt afresh
/// (it was handed nothing), then a start, which sends what a crash left
/// unsent and reads the restart cursor.
async fn restarted(w: &mut Coordinator, name: String) {
    begin(w);
    the_reactor(w, &name).handed.push(Arc::default());
    w.resume().await.expect("the start resumes");
    drive(w, None).await;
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

fn exists_once(w: &mut Coordinator) {
    let name = the_one(w).name.clone();
    let key = key(w, &name);
    let seen = locked(&the_one(w).outside);
    assert_eq!(seen.records, [key], "one booking, under the trigger's key");
}

fn recorded_under(
    w: &mut Coordinator,
    aggregate: String,
    output: String,
    name: String,
    index: u32,
) {
    let def = reactor(w, &name);
    let cover = output_stream(w, def);
    assert_eq!(cover.aggregate, aggregate);
    let reaction = reaction(w, &name, index);
    assert_eq!(facts_on(w, &cover, &output), [Some(reaction)]);
}

fn holds_once(w: &mut Coordinator, aggregate: String, output: String) {
    let cover = output_stream(w, the_one(w));
    assert_eq!(cover.aggregate, aggregate);
    let held = facts_on(w, &cover, &output);
    let name = the_one(w).name.clone();
    assert_eq!(held, [Some(reaction(w, &name, 0))], "held once");
}

/// The recorded output names the carrier booked first, not the other.
fn names_first_carrier(w: &mut Coordinator) {
    let cover = output_stream(w, the_one(w));
    let named: Vec<String> = (w.pages(&cover).iter())
        .filter_map(angzarr_embedded::angzarr_router::page_event)
        .map(|any| String::from_utf8_lossy(&any.value).into_owned())
        .collect();
    assert_eq!(named, [FIRST_CARRIER]);
}

/// The order's business code was handed `input` once, for the order the
/// trigger is of, and what it decided is its stream's one event past `at`.
fn handled_after(w: &mut Coordinator, input: String, at: u64) {
    let (order, _) = trigger(w);
    let handed: Vec<_> = (w.business(&order.aggregate).delivered().iter())
        .map(|d| (d.cover(), d.payload().map(|any| bare(&any))))
        .collect();
    assert_eq!(handed, [(Some(order.clone()), Some(input.clone()))]);
    let after: Vec<(u64, String)> = (w.pages(&order).iter())
        .filter(|page| page.plain_sequence() > at)
        .filter_map(|page| {
            let event = angzarr_embedded::angzarr_router::page_event(page)?;
            Some((page.plain_sequence(), bare(event)))
        })
        .collect();
    let decided = crate::tests::business::recorded(&input).to_string();
    assert_eq!(after, [(at + 1, decided)]);
}

/// The store keeps no state of the reactor's for the order.
async fn no_state_kept(w: &mut Coordinator) {
    let (order, _) = trigger(w);
    let key = angzarr_embedded::angzarr_ports::PositionKey {
        handler: &the_one(w).name,
        stream: StreamRef::try_from(&order).expect("a stream"),
    };
    let kept = w.store.read_reactor_state(key).await.expect("read");
    assert_eq!(kept.state, None, "a state kept");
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
        [Some(reaction(w, &name, 0))],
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
    let letters = w.log.letters();
    let of_trigger = letters.iter().find(|letter| {
        let Some(angzarr_embedded::v1::angzarr_dead_letter::Payload::RejectedEvents(book)) =
            &letter.payload
        else {
            return false;
        };
        let first = book.pages.first().map(|page| page.plain_sequence());
        letter.source_component == name && book.cover.as_ref() == Some(&cover) && first == Some(at)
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

/// The trigger's stream parked for `name` at `at`: its position held
/// there by its park mark; `halted`, whether `name` is halted, as a host
/// reads it (the streams its marks hold, against the runtime's memory).
async fn parked(w: &mut Coordinator, name: String, at: u64, halted: bool) {
    let (cover, _) = trigger(w);
    assert_eq!(w.position(&name, &cover), at, "held at {at}");
    let stream = StreamRef::try_from(&cover).expect("a stream");
    let letters = (w.store.letter_reads()).expect("the store keeps letters");
    let parked = angzarr_embedded::angzarr_ports::parked(letters, &name, stream);
    assert!(parked.await.expect("read"), "parked by its park mark");
    let source = reactor(w, &name).source.clone();
    let letters = (w.store.letter_reads()).expect("the store keeps letters");
    let held = angzarr_embedded::angzarr_ports::held_by_marks(letters, &name, [source.as_str()]);
    let held = held.await.expect("the letters are read");
    let registry = Arc::new(w.registry());
    let is_halted = w.kernel(&registry).halted(&name, held.len());
    assert_eq!(is_halted, halted, "{name} halted");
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

fn handed_nothing_below(w: &mut Coordinator, name: String, below: u64) {
    let def = reactor(w, &name);
    let latest = def.handed.last().expect("an instance");
    let handed = locked(latest).clone();
    assert!(
        handed.iter().all(|at| *at >= below),
        "handed {handed:?} below {below}"
    );
    let (cover, _) = trigger(w);
    assert_eq!(w.position(&name, &cover), below, "past what it handled");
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

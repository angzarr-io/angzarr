//! readiness.feature (decision 14.159): each component's second status
//! beside health, read as an embedded application's host reads it,
//! `App::readiness` (angzarr-embedded-host) over the scenario's store and
//! registry. A projector is served on the App's bus (its held streams are
//! the bus's, `angzarr_bus::Standing`) unless a Given runs it inline; a
//! policy and a process manager run inline, in their trigger's chain, but
//! for a policy a Given serves on the bus. A stream a handler holds at a
//! failure, served or inline (PARK, `OnHandlerFailure::Park`), is
//! degraded and named (decision 14.166). Every letter is counted from the
//! store (`DeadLetterStore::letter_counts`).
//!
//! The App is started at the When and read once the bus has come to what
//! the Givens set up (its letters kept, its streams held), woken by each
//! change (`App::readiness_change`), never by
//! polling; then every stream a Given kept from finishing is let go and
//! the App shut down. Embedded's health is its serve's: "still serving" is
//! the bus's serve still running after the read, ended only by the
//! shutdown, and well.

use angzarr_embedded::angzarr_ports::HeldCovers as _;
use std::future::Future;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use angzarr_embedded::angzarr_ports::{DeadLetter, EventStore, OutboxEntry, Write};
use angzarr_embedded::angzarr_router::cpb::{ProjectRequest, ProjectResponse};
use angzarr_embedded::angzarr_router::error::{Code, CodedError};
use angzarr_embedded::angzarr_router::router::ProjectorHandler;
use angzarr_embedded::v1::{
    command_page, component_descriptor, CommandBook, CommandPage, ComponentDescriptor,
    ComponentReadiness, Cover, EventRef, Produced, ProjectorDescriptor, ReadinessCondition,
    Sequence,
};
use angzarr_embedded::{
    DeadLetterLog, DeadLetterStore, FailureSetting, OnHandlerFailure, OnRetryable, StreamRef,
};
use angzarr_embedded_host::{App, TokioSpawn};
use prost::{Message as _, Name as _};
use tokio::sync::Notify;

use crate::tests::bind::{done, given, then, when, Binding, Captures as _};
use crate::tests::policy::{internal, locked, Arm, Reaction, Root};
use crate::tests::world::Coordinator;

/// The event a scenario's stream holds.
const EVENT: &str = "OrderCreated";

/// How often the App's bus polls the store, beside the commits that wake
/// it.
const EVERY: Duration = Duration::from_millis(5);

/// How long a scenario waits for the bus before it is a hang.
const PATIENCE: Duration = Duration::from_secs(20);

/// Streams a projector does not finish until they are let go.
#[derive(Default)]
struct Gate {
    held: Mutex<Vec<Cover>>,
    open: AtomicBool,
    opened: Notify,
}

impl Gate {
    /// Whether `stream` waits for the gate.
    fn holds(&self, stream: Option<&Cover>) -> bool {
        stream.is_some_and(|s| self.held.lock().unwrap().contains(s))
    }

    /// Waits until the gate is open.
    async fn passed(&self) {
        loop {
            let opened = self.opened.notified();
            if self.open.load(Ordering::SeqCst) {
                return;
            }
            opened.await;
        }
    }

    fn open(&self) {
        self.open.store(true, Ordering::SeqCst);
        self.opened.notify_waiters();
    }
}

/// A projector the App's bus serves, or the kernel runs inline: it fails
/// each stream a Given made it fail on, and each book holding an event a
/// Given made it fail on there, waits at its gate on each stream a Given
/// kept from finishing, and handles the rest, keeping the events it
/// projected.
#[derive(Clone)]
pub(crate) struct Projecting {
    pub(crate) name: String,
    pub(crate) source: String,
    pub(crate) failing: Arc<Mutex<Vec<(Cover, CodedError)>>>,
    /// The events, by stream and bare type name, it fails on with its bug.
    pub(crate) fails_on: Arc<Mutex<Vec<(Cover, String)>>>,
    /// The events it projected, by stream and bare type name, in order.
    pub(crate) projected: Arc<Mutex<Vec<(Cover, String)>>>,
    /// The events it projected, by stream and sequence, in order.
    pub(crate) sequences: Arc<Mutex<Vec<(Cover, u64)>>>,
    /// How many books it was handed.
    pub(crate) attempts: Arc<Mutex<usize>>,
    /// Its failure on every book, when a Given makes it fail so.
    pub(crate) every: Arc<Mutex<Option<CodedError>>>,
    gate: Arc<Gate>,
}

impl Projecting {
    fn new(name: &str, source: &str) -> Projecting {
        Projecting {
            name: name.to_string(),
            source: source.to_string(),
            failing: Arc::default(),
            fails_on: Arc::default(),
            projected: Arc::default(),
            sequences: Arc::default(),
            attempts: Arc::default(),
            every: Arc::default(),
            gate: Arc::default(),
        }
    }

    /// Its failure on `book`, if a Given made it fail there.
    fn failure(&self, book: &angzarr_embedded::v1::EventBook) -> Option<CodedError> {
        use angzarr_embedded::angzarr_router::error::PayloadKind;
        if let Some(every) = self.every.lock().unwrap().clone() {
            return Some(every);
        }
        let events = || {
            book.pages
                .iter()
                .filter_map(angzarr_embedded::angzarr_router::page_event)
        };
        // A payload whose bytes are not its type's, as its router answers
        // one: a scenario's events otherwise carry none.
        if let Some(bad) = events().find(|any| !any.value.is_empty()) {
            let full = bad.type_url.rsplit('/').next().unwrap_or_default();
            let text = "the bytes are not the type's";
            return Some(CodedError::undecodable(
                PayloadKind::Event,
                &bad.type_url,
                full,
                text,
            ));
        }
        let stream = book.cover.as_ref()?;
        let failing = self.failing.lock().unwrap();
        if let Some((_, failure)) = failing.iter().find(|(s, _)| s == stream) {
            return Some(failure.clone());
        }
        let names = event_names(book);
        let fails_on = self.fails_on.lock().unwrap();
        (fails_on.iter())
            .any(|(s, event)| s == stream && names.contains(event))
            .then(|| internal("ANGZARR_REASON_UNHANDLED_HANDLER_ERROR"))
    }
}

/// The bare type names of `book`'s events.
pub(crate) fn event_names(book: &angzarr_embedded::v1::EventBook) -> Vec<String> {
    (book.pages.iter())
        .filter_map(angzarr_embedded::angzarr_router::page_event)
        .map(crate::tests::policy::bare)
        .collect()
}

impl ProjectorHandler for Projecting {
    fn name(&self) -> &str {
        &self.name
    }

    async fn dispatch(&self, request: &ProjectRequest) -> Result<ProjectResponse, CodedError> {
        let book = request.events.clone().unwrap_or_default();
        if self.gate.holds(book.cover.as_ref()) {
            self.gate.passed().await;
        }
        *self.attempts.lock().unwrap() += 1;
        if let Some(failure) = self.failure(&book) {
            return Err(failure);
        }
        let stream = book.cover.clone().unwrap_or_default();
        let mut projected = self.projected.lock().unwrap();
        for event in event_names(&book) {
            projected.push((stream.clone(), event));
        }
        let mut sequences = self.sequences.lock().unwrap();
        for page in &book.pages {
            sequences.push((stream.clone(), page.plain_sequence()));
        }
        Ok(ProjectResponse::default())
    }
}

/// What a readiness scenario set up, and what its read came to.
#[derive(Default)]
pub(crate) struct Readied {
    /// The projectors on the App's bus.
    projectors: Vec<Projecting>,
    /// The projectors the kernel runs inline, in the registry.
    pub(crate) inline: Vec<Projecting>,
    /// The policies served on the App's bus, not the registry.
    pub(crate) bus_policies: Vec<String>,
    /// The policies run inline whose failed trigger stays owed: held in
    /// the memory of the runtime that ran it (decision 14.165).
    inline_owed: Vec<String>,
    /// Whether the kernel keeps a policy's position at a failed trigger.
    stay: bool,
    /// The letters the bus is to have kept before the read.
    letters: u64,
    /// The streams the bus is to hold before the read.
    held: Vec<Cover>,
    /// The readiness read, and whether the bus served on after it.
    read: Option<(ComponentReadiness, bool)>,
    /// The outbox entry a served policy owes, put in the store when the
    /// outbox is relayed.
    pub(crate) owed: Option<OutboxEntry>,
    /// The letter kept first, before its key was raised again.
    first_kept: Option<DeadLetter>,
}

impl Readied {
    /// Register the projectors run inline in `registry`, as the kernel
    /// runs them: in their trigger's chain.
    pub(crate) fn register_inline(&self, registry: &mut angzarr_embedded::Registry) {
        for projector in &self.inline {
            let descriptor = ComponentDescriptor {
                name: projector.name.clone(),
                rules_version: "conformance".to_string(),
                kind: Some(component_descriptor::Kind::Projector(ProjectorDescriptor {
                    input_aggregates: vec![projector.source.clone()],
                    accepts_resequenced: false,
                    keeps_position: false,
                    per_call: 0,
                })),
            };
            registry
                .described_projector(descriptor, projector.clone())
                .unwrap_or_else(|e| panic!("{} registers: {e}", projector.name));
        }
    }

    /// Whether the policy `name` is served on the App's bus, not the
    /// registry.
    pub(crate) fn on_bus(&self, name: &str) -> bool {
        self.bus_policies.iter().any(|policy| policy == name)
    }

    /// Whether `readiness` shows what the Givens set up.
    fn come_to(&self, readiness: &ComponentReadiness) -> bool {
        let letters = readiness.unreplayed_letters + readiness.undelivered_outputs;
        let held = (self.held.iter()).all(|s| readiness.held_covers().contains(s));
        letters >= self.letters && held
    }
}

/// The projector `name` of `source`, on the App's bus.
pub(crate) fn projector<'w>(w: &'w mut Coordinator, name: &str, source: &str) -> &'w Projecting {
    w.aggregate(source);
    let readied = &mut w.readied;
    if !readied.projectors.iter().any(|p| p.name == name) {
        readied.projectors.push(Projecting::new(name, source));
    }
    (readied.projectors.iter())
        .find(|p| p.name == name)
        .expect("just added")
}

/// The projector `name` on the App's bus, if the scenario has one.
pub(crate) fn projector_named<'w>(w: &'w Coordinator, name: &str) -> Option<&'w Projecting> {
    w.readied.projectors.iter().find(|p| p.name == name)
}

/// This module's steps, bound.
pub(crate) const STEPS: &[Binding<Coordinator>] = &[
    given(
        r#"^a projector "(\w+)" of aggregate "([\w-]+)" that is caught up$"#,
        |w, c| {
            caught_up_projector(w, c.arg(0), c.arg(1));
            done()
        },
    ),
    given(
        r#"^a projector "(\w+)" of aggregate "([\w-]+)" that is served, whose retry policy has no cap$"#,
        |w, c| {
            uncapped_projector(w, c.arg(0), c.arg(1));
            done()
        },
    ),
    given(
        r#"^a projector "(\w+)" that reports degraded with (\d+) unreplayed letter$"#,
        |w, c| {
            degraded_projector(w, c.arg(0), c.arg(1));
            done()
        },
    ),
    given(
        r#"^"(\w+)" failed (?:during its catch-up )?on an event of order "([\w-]+)", which was dead-lettered( and passed)?(?: and its stream parked)?$"#,
        |w, c| Box::pin(async move { failed_on_an_event(w, c.arg(0), c.arg(1), c.arg(2)).await }),
    ),
    given(
        r#"^"(\w+)" keeps failing with a retryable status on an event of order "([\w-]+)"$"#,
        |w, c| {
            keeps_failing(w, c.arg(0), c.arg(1));
            done()
        },
    ),
    given(
        r#"^a policy "(\w+)" from aggregate "([\w-]+)" to aggregate "([\w-]+)" that is caught up$"#,
        |w, c| {
            policy(w, c.arg(0), c.arg(1), c.arg(2));
            done()
        },
    ),
    given(
        r#"^a policy "(\w+)" from aggregate "([\w-]+)" to aggregate "([\w-]+)" that is served, whose failure setting is PARK$"#,
        |w, c| {
            staying_policy(w, c.arg(0), c.arg(1), c.arg(2));
            done()
        },
    ),
    given(
        r#"^a projector "(\w+)" of aggregate "([\w-]+)" that is (served|run inline), whose failure setting is (PARK|HALT)$"#,
        |w, c| {
            projector_with_setting(w, c.arg(0), c.arg(1), c.arg(2), c.arg(3));
            done()
        },
    ),
    given(
        r#"^"(\w+)" failed on an event of order "([\w-]+)", which was dead-lettered and halted it$"#,
        |w, c| Box::pin(async move { failed_and_halted(w, c.arg(0), c.arg(1)).await }),
    ),
    then(
        r#"^"(\w+)" reports degraded and not halted, with order "([\w-]+)" among its held streams$"#,
        |w, c| {
            reports_parked(w, c.arg(0), c.arg(1));
            done()
        },
    ),
    given(
        r#"^a projector "(\w+)" of aggregate "([\w-]+)" that is run inline, whose retryable failures are not retried$"#,
        |w, c| {
            inline_unretried(w, c.arg(0), c.arg(1));
            done()
        },
    ),
    given(
        r#"^"(\w+)" failed with a retryable status on an event of order "([\w-]+)", and its position stayed$"#,
        |w, c| Box::pin(async move { failed_retryable(w, c.arg(0), c.arg(1)).await }),
    ),
    given(
        r#"^the runtime stopped, with no later event of order "[\w-]+" committed$"#,
        |w, _| {
            stopped(w);
            done()
        },
    ),
    when(r"^the runtime starts$", |w, _| Box::pin(starts(w))),
    then(r#"^"(\w+)" projects the event it failed on$"#, |w, c| {
        projects_the_failed(w, c.arg(0));
        done()
    }),
    given(
        r#"^a policy "(\w+)" from aggregate "([\w-]+)" to aggregate "([\w-]+)" that is run inline$"#,
        |w, c| {
            policy(w, c.arg(0), c.arg(1), c.arg(2));
            done()
        },
    ),
    given(
        r#"^"(\w+)"'s reaction failed INTERNAL on an event of order "([\w-]+)", which was dead-lettered, and its position stayed$"#,
        |w, c| {
            Box::pin(async move {
                failed_on_an_event(w, c.arg(0), c.arg(1), String::new()).await;
            })
        },
    ),
    given(r"^the runtime has restarted$", |w, _| {
        Box::pin(crate::tests::handler_failure::restarts(w))
    }),
    when(
        r#"^a command to order "([\w-]+)" writes its next event$"#,
        |w, c| {
            Box::pin(async move {
                let cover = w.cover("order", &c.arg::<String>(0));
                w.begin();
                w.record(&cover, EVENT, None).await;
            })
        },
    ),
    then(
        r#"^"(\w+)" projects the event it failed on, then the new event, in sequence order$"#,
        |w, c| {
            projects_both(w, c.arg(0));
            done()
        },
    ),
    given(r#"^"(\w+)"'s business code no longer fails$"#, |w, c| {
        no_longer_fails(w, c.arg(0));
        done()
    }),
    then(
        r#"^"(\w+)" projects the event of order "([\w-]+)"$"#,
        |w, c| {
            projects_the_event(w, c.arg(0), c.arg(1));
            done()
        },
    ),
    then(
        r#"^no dead letter was written for it, and "(\w+)" reports no condition$"#,
        |w, c| {
            no_letter_no_condition(w, c.arg(0));
            done()
        },
    ),
    given(
        r#"^a projector "(\w+)" of aggregate "([\w-]+)" that is run inline$"#,
        |w, c| {
            inline_projector(w, c.arg(0), c.arg(1));
            done()
        },
    ),
    given(
        r#"^a command to order "([\w-]+)" was handled, and "(\w+)" projected the events it wrote$"#,
        |w, c| Box::pin(async move { handled_and_projected(w, c.arg(0), c.arg(1)).await }),
    ),
    then(
        r#"^"(\w+)" reports no condition, with 0 unreplayed letters and no held streams$"#,
        |w, c| {
            reports_nothing(w, c.arg(0));
            done()
        },
    ),
    given(
        r#"^a policy "(\w+)" from aggregate "([\w-]+)" to aggregate "([\w-]+)" that is run inline, whose failure setting is PARK$"#,
        |w, c| {
            inline_parking_policy(w, c.arg(0), c.arg(1), c.arg(2));
            done()
        },
    ),
    given(
        r#"^a policy "(\w+)" whose failure setting is PARK$"#,
        |w, c| {
            parking_policy(w, c.arg(0));
            done()
        },
    ),
    when(r#"^that event is delivered to "(\w+)" again$"#, |w, c| {
        Box::pin(async move { delivered_again(w, c.arg(0)).await })
    }),
    then(
        r#"^exactly one dead letter is kept for "(\w+)" at that event$"#,
        |w, c| {
            one_kept(w, c.arg(0));
            done()
        },
    ),
    then(
        r"^it is the letter first kept: its why, its retry count and its time unchanged$",
        |w, _| {
            first_kept(w);
            done()
        },
    ),
    given(
        r#"^a policy "(\w+)" translating from "([\w-]+)" to "([\w-]+)" whose outbox holds a command it produced for the \w+ event at sequence (\d+) of order "([\w-]+)"$"#,
        |w, c| {
            owing_policy(w, c.arg(0), c.arg(1), c.arg(2), c.arg(3), c.arg(4));
            done()
        },
    ),
    given(r"^the outbox entry's bytes do not decode$", |w, _| {
        entry_undecodable(w);
        done()
    }),
    when(r"^the outbox is relayed$", |w, _| {
        outbox_relayed(w);
        done()
    }),
    given(
        r#"^an outbox entry "(\w+)" produced did not decode, and was dead-lettered and cleared$"#,
        |w, c| {
            entry_dead_lettered(w, c.arg(0));
            done()
        },
    ),
    given(
        r#"^a policy "(\w+)" that reports undelivered for (\d+) outbox entry that did not decode$"#,
        |w, c| {
            undelivered_policy(w, c.arg(0), c.arg(1));
            done()
        },
    ),
    then(
        r#"^the dead letter carries the entry's bytes as undecodable, its origin order "([\w-]+)" at sequence (\d+) and its component "(\w+)"$"#,
        |w, c| {
            carries_undecodable(w, c.arg(0), c.arg(1), c.arg(2));
            done()
        },
    ),
    then(r"^the outbox no longer holds the entry$", |w, _| {
        outbox_cleared(w);
        done()
    }),
    given(
        r#"^a process manager "(\w+)" handling events of aggregates "([\w-]+)" and "([\w-]+)" that is caught up$"#,
        |w, c| {
            caught_up_manager(w, c.arg(0), c.arg(1), c.arg(2));
            done()
        },
    ),
    given(
        r#"^the refusal callback of "(\w+)" failed on a refused command, which was dead-lettered$"#,
        |w, c| Box::pin(async move { callback_failed(w, c.arg(0)).await }),
    ),
    given(
        r#"^a command "(\w+)" sent to inventory "([\w-]+)" was dead-lettered for the destination's bug$"#,
        |w, c| Box::pin(async move { command_dead_lettered(w, c.arg(0), c.arg(1)).await }),
    ),
    when(
        r#"^the readiness of (?:the )?"([\w-]+)"(?: aggregate)? is asked$"#,
        |w, c| {
            asked(w, c.arg(0));
            done()
        },
    ),
    then(
        r#"^(?:"(\w+)"|it) reports (\w+(?: and \w+)?)(?: condition)?(?: and no other condition| and not halted)?, with (\d+) unreplayed letters?(?: and (\d+) undelivered outputs?)?(?: and order "([\w-]+)" among its held streams)?$"#,
        |w, c| {
            reports(w, c.arg(0), c.arg(1), c.arg(2), c.arg(3), c.arg(4));
            done()
        },
    ),
    then(
        r#"^"(\w+)" reports no condition, with (\d+) undelivered outputs?$"#,
        |w, c| {
            reports_none_undelivered(w, c.arg(0), c.arg(1));
            done()
        },
    ),
    then(r"^its health is still serving$", |w, _| {
        still_serving(w);
        done()
    }),
    when(r"^the letter is deleted$", |w, _| {
        letter_deleted(w);
        done()
    }),
    given(
        r#"^a projector "(\w+)" of aggregate "([\w-]+)" that is served, with no unreplayed letter$"#,
        |w, c| {
            served_with_no_letter(w, c.arg(0), c.arg(1));
            done()
        },
    ),
    given(
        r#"^order "([\w-]+)" holds events at sequences 0 to (\d+), and "(\w+)" has processed it to next_sequence (\d+)$"#,
        |w, c| {
            processed_part(w, c.arg(0), c.arg(1), c.arg(2), c.arg(3));
            done()
        },
    ),
    given(
        r#"^"(\w+)" reports no condition and its health is serving$"#,
        |w, c| {
            no_condition_serving(w, c.arg(0));
            done()
        },
    ),
    then(r#"^"(\w+)" still reports no condition$"#, |w, c| {
        still_no_condition(w, c.arg(0));
        done()
    }),
];

fn caught_up_projector(w: &mut Coordinator, name: String, source: String) {
    projector(w, &name, &source);
}

fn uncapped_projector(w: &mut Coordinator, name: String, source: String) {
    projector(w, &name, &source);
    // The bus's cap is the kernel's retries: none given up short of
    // the most there are.
    w.retry = OnRetryable {
        max_retries: u32::MAX,
        backoff: angzarr_embedded::Backoff {
            initial: Duration::from_millis(1),
            max: Duration::from_millis(1),
            ..w.retry.backoff
        },
        ..w.retry
    };
}

fn degraded_projector(w: &mut Coordinator, name: String, letters: u64) {
    caught_up_projector(w, name.clone(), "order".to_string());
    skipping(w, &name);
    for n in 0..letters {
        let order = format!("0192a6b0-0000-7000-8000-0000000001{n:02}");
        projector_fails(
            w,
            &name,
            &order,
            internal("ANGZARR_REASON_UNHANDLED_HANDLER_ERROR"),
        );
    }
    read(w, &name);
    let (readiness, _) = w.readied.read.take().expect("read");
    assert_eq!(conditions(&readiness), [ReadinessCondition::Degraded]);
    assert_eq!(readiness.unreplayed_letters, letters);
}

/// `name` set to SKIP (decision 14.163): a failure it dead-letters is
/// passed, where PARK, the default, would hold the stream at it.
fn skipping(w: &mut Coordinator, name: &str) {
    let skip = FailureSetting {
        mode: OnHandlerFailure::Skip,
        ..FailureSetting::default()
    };
    w.failures = std::mem::take(&mut w.failures).component(name, skip);
}

/// `name` fails on order `order`'s event with `failure`: one more letter,
/// at the cap of a capped retry policy.
fn projector_fails(w: &mut Coordinator, name: &str, order: &str, failure: CodedError) {
    let cover = w.cover("order", order);
    w.write(&cover, &[EVENT]);
    let failing = Arc::clone(&projector_named(w, name).expect("the projector").failing);
    failing.lock().unwrap().push((cover, failure));
    w.retry = OnRetryable {
        max_retries: 1,
        backoff: angzarr_embedded::Backoff {
            initial: Duration::from_millis(1),
            max: Duration::from_millis(1),
            ..w.retry.backoff
        },
        ..w.retry
    };
    w.readied.letters += 1;
}

async fn failed_on_an_event(w: &mut Coordinator, name: String, order: String, passed: String) {
    let bug = internal("ANGZARR_REASON_UNHANDLED_HANDLER_ERROR");
    if projector_named(w, &name).is_some() {
        projector_fails(w, &name, &order, bug);
        match passed.is_empty() {
            true => w.readied.held.push(w.cover("order", &order)),
            false => skipping(w, &name),
        }
        return;
    }
    locked(&named_policy(w, &name)).fails = Some(bug);
    let cover = w.cover("order", &order);
    if passed.is_empty() && w.readied.on_bus(&name) {
        // Kept at the trigger: the policy is the bus's, its held stream
        // named.
        w.write(&cover, &[EVENT]);
        w.readied.letters += 1;
        w.readied.held.push(cover);
        return;
    }
    if passed.is_empty() {
        w.readied.inline_owed.push(name);
    }
    w.speak_of(&order);
    w.begin();
    w.record(&cover, EVENT, None).await;
}

/// The script of the policy `name`.
fn named_policy(w: &Coordinator, name: &str) -> Arc<Mutex<crate::tests::policy::Script>> {
    let def = (w.policies.iter()).find(|def| def.name == name);
    Arc::clone(&def.unwrap_or_else(|| panic!("a policy {name}")).script)
}

fn keeps_failing(w: &mut Coordinator, name: String, order: String) {
    let mut unavailable = internal("ANGZARR_REASON_HANDLER_UNAVAILABLE");
    unavailable.code = Code::Unavailable;
    let cover = w.cover("order", &order);
    w.write(&cover, &[EVENT]);
    let failing = Arc::clone(&projector_named(w, &name).expect("the projector").failing);
    failing.lock().unwrap().push((cover.clone(), unavailable));
    w.readied.held.push(cover);
}

fn policy(w: &mut Coordinator, name: String, from: String, to: String) {
    w.policy(&name, &from, &to);
}

/// Served on the App's bus, so the stream its trigger holds is the bus's
/// to name. PARK, `OnHandlerFailure::Park`: the stream held at the dead-lettered
/// trigger (decision 14.163).
fn staying_policy(w: &mut Coordinator, name: String, from: String, to: String) {
    w.policy(&name, &from, &to);
    w.readied.stay = true;
    w.readied.bus_policies.push(name);
}

// ------------------------------------------- a halt (decisions 14.163, 14.165)

/// Served on the App's bus, or run inline, under its own setting.
fn projector_with_setting(
    w: &mut Coordinator,
    name: String,
    source: String,
    mode: String,
    said: String,
) {
    match mode.as_str() {
        "served" => drop(projector(w, &name, &source)),
        _ => drop(run_inline(w, &name, &source)),
    }
    let mode = match said.as_str() {
        "HALT" => OnHandlerFailure::Halt,
        _ => OnHandlerFailure::Park,
    };
    let setting = FailureSetting {
        mode,
        ..FailureSetting::default()
    };
    w.failures = std::mem::take(&mut w.failures).component(&name, setting);
}

/// Served, it fails on the bus at its retry cap; inline, the command that
/// recorded the event ran it. Either way its letter halts it, the stream
/// held at it.
async fn failed_and_halted(w: &mut Coordinator, name: String, order: String) {
    let bug = internal("ANGZARR_REASON_UNHANDLED_HANDLER_ERROR");
    let cover = w.cover("order", &order);
    w.readied.held.push(cover.clone());
    if projector_named(w, &name).is_some() {
        projector_fails(w, &name, &order, bug);
        return;
    }
    let inline = inline_named(w, &name).expect("the projector");
    inline.failing.lock().unwrap().push((cover.clone(), bug));
    w.readied.letters += 1;
    w.begin();
    w.record(&cover, EVENT, None).await;
}

fn reports_parked(w: &mut Coordinator, name: String, order: String) {
    let read = the_read(w);
    assert_eq!(read.component, name);
    let expected = [ReadinessCondition::Degraded];
    assert_eq!(conditions(read), expected, "{read:?}");
    assert!(
        read.held_covers().contains(&w.cover("order", &order)),
        "{read:?}"
    );
}

// ------------------------------------------- an unlettered hold (decision 14.165)

fn inline_unretried(w: &mut Coordinator, name: String, source: String) {
    run_inline(w, &name, &source);
    w.retry = OnRetryable {
        max_retries: 0,
        ..w.retry
    };
}

/// Its failure wrote no letter: the stream is held in the runtime's
/// memory, the App's own once it starts and runs what is owed.
async fn failed_retryable(w: &mut Coordinator, name: String, order: String) {
    let mut unavailable = internal("ANGZARR_REASON_HANDLER_UNAVAILABLE");
    unavailable.code = Code::Unavailable;
    let cover = w.cover("order", &order);
    let inline = inline_named(w, &name).expect("the projector");
    inline
        .failing
        .lock()
        .unwrap()
        .push((cover.clone(), unavailable));
    // The runtime had started: its start's read keeps each receiver's
    // place in the change feed, which a later start reads from.
    let store = crate::tests::catch_up::Counted::over(w.store.clone());
    crate::tests::catch_up::restart_read(w, &store).await;
    w.begin();
    w.record(&cover, EVENT, None).await;
    assert_eq!(w.position(&name, &cover), 0, "its position stayed");
    assert!(w.log.letters().is_empty(), "no letter");
    w.readied.held.push(cover);
}

/// The event the projector failed on, owed after the restart (the hold
/// was the runtime's memory), handed in the new event's catch-up, first.
fn projects_both(w: &mut Coordinator, name: String) {
    let inline = inline_named(w, &name).expect("the projector");
    let held = w
        .readied
        .held
        .first()
        .expect("the stream it failed on")
        .clone();
    let projected: Vec<_> = (inline.projected.lock().unwrap().iter())
        .filter(|(stream, _)| *stream == held)
        .map(|(_, event)| event.clone())
        .collect();
    assert_eq!(
        projected,
        [EVENT, EVENT],
        "the held event, then the new one"
    );
}

/// `name`'s business code fixed: an inline projector's, or a policy's
/// (delivery_configurations.feature's).
fn no_longer_fails(w: &mut Coordinator, name: String) {
    match inline_named(w, &name) {
        Some(inline) => inline.failing.lock().unwrap().clear(),
        None => crate::tests::delivery_configurations::mended(w, &name),
    }
}

fn projects_the_event(w: &mut Coordinator, name: String, order: String) {
    let cover = w.cover("order", &order);
    let inline = inline_named(w, &name).expect("the projector");
    let projected = inline.projected.lock().unwrap().clone();
    assert!(
        projected.contains(&(cover, EVENT.to_string())),
        "{projected:?}"
    );
}

fn no_letter_no_condition(w: &mut Coordinator, name: String) {
    assert!(w.log.letters().is_empty(), "{:?}", w.log.letters());
    w.readied.held.clear();
    read(w, &name);
    let read = the_read(w);
    assert_eq!(conditions(read), [], "{read:?}");
}

// ------------------------------------------- run inline (decision 14.161)

/// Registered in the kernel's registry: run inline, in its trigger's
/// chain, with no subscription.
/// Run inline, nothing is retried within the call (decision 14.171).
fn inline_projector(w: &mut Coordinator, name: String, source: String) {
    inline_unretried(w, name, source);
}

/// The runtime stopped: its memory, and the holds it kept, gone with it.
fn stopped(w: &mut Coordinator) {
    w.memory = std::sync::Arc::default();
}

/// The runtime started (decision 14.171): a handler run inline gets the
/// restart cursor as a served one does, its start reading what changed.
async fn starts(w: &mut Coordinator) {
    w.caught.restarting = true;
    crate::tests::handler_failure::restarts(w).await;
}

/// The held stream's event, projected after its failure.
fn projects_the_failed(w: &mut Coordinator, name: String) {
    let inline = inline_named(w, &name).expect("the projector");
    let held = (w.readied.held.first())
        .expect("the stream it failed on")
        .clone();
    let projected: Vec<_> = (inline.projected.lock().unwrap().iter())
        .filter(|(stream, _)| *stream == held)
        .map(|(_, event)| event.clone())
        .collect();
    assert_eq!(projected, [EVENT], "the event it failed on, once");
}

/// The projector `name` of `source`, run inline: registered in the
/// kernel's registry.
pub(crate) fn run_inline<'w>(w: &'w mut Coordinator, name: &str, source: &str) -> &'w Projecting {
    w.aggregate(source);
    if !w.readied.inline.iter().any(|p| p.name == name) {
        w.readied.inline.push(Projecting::new(name, source));
    }
    inline_named(w, name).expect("just added")
}

/// The projector `name` run inline, if the scenario has one.
pub(crate) fn inline_named<'w>(w: &'w Coordinator, name: &str) -> Option<&'w Projecting> {
    w.readied.inline.iter().find(|p| p.name == name)
}

/// A command whose events the inline projector was handed in its chain:
/// the call answered, the projection with it.
async fn handled_and_projected(w: &mut Coordinator, order: String, _name: String) {
    let cover = w.cover("order", &order);
    w.begin();
    w.record(&cover, EVENT, None).await;
    let (_, answer) = w.handled.last().expect("the command's answer");
    assert!(answer.is_ok(), "handled and projected: {answer:?}");
}

fn reports_nothing(w: &mut Coordinator, name: String) {
    let read = the_read(w);
    assert_eq!(read.component, name);
    assert_eq!(conditions(read), [], "{read:?}");
    assert_eq!(read.unreplayed_letters, 0, "{read:?}");
    assert_eq!(read.held, [], "{read:?}");
}

/// Run inline under PARK, `OnHandlerFailure::Park`: its position kept at the trigger it dead-lettered, the stream
/// held at its failure.
fn inline_parking_policy(w: &mut Coordinator, name: String, from: String, to: String) {
    w.policy(&name, &from, &to);
    w.failure_setting = OnHandlerFailure::Park;
    w.readied.stay = true;
}

// ------------------------------------------------- keep-first (decision 14.162)

/// Run inline under PARK, `OnHandlerFailure::Park`: its position held at a dead-lettered trigger, which a resume
/// hands it again.
fn parking_policy(w: &mut Coordinator, name: String) {
    w.policy(&name, "order", "inventory");
    w.failure_setting = OnHandlerFailure::Park;
}

/// The letters `name` keeps about order `order`, as the store keeps them.
pub(crate) fn kept_for(w: &Coordinator, name: &str, order: &Cover) -> Vec<DeadLetter> {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .build()
        .expect("a runtime");
    let kept = w
        .store
        .dead_letters(StreamRef::try_from(order).expect("a stream"));
    let kept = runtime.block_on(kept).expect("the letters");
    kept.into_iter()
        .filter(|letter| letter.letter.source_component == name)
        .collect()
}

/// The held trigger handed again, as a broker's redelivery hands it: its
/// stream is parked, so the coordinator drops it (decision 14.168) and
/// nothing is raised. What `name` was handed is cleared first, so the
/// Then sees what the redelivery handed it alone.
async fn delivered_again(w: &mut Coordinator, name: String) {
    let order = w.order();
    let first = kept_for(w, &name, &order);
    assert_eq!(first.len(), 1, "one letter kept first: {first:?}");
    w.readied.first_kept = first.into_iter().next();
    let raised = w.log.letters().len();
    crate::tests::catch_up::forget_handed(w, &name);
    w.catch_up_all().await;
    assert_eq!(w.log.letters().len(), raised, "nothing raised again");
}

fn one_kept(w: &mut Coordinator, name: String) {
    let kept = kept_for(w, &name, &w.order());
    assert_eq!(kept.len(), 1, "{kept:?}");
}

fn first_kept(w: &mut Coordinator) {
    let first = w.readied.first_kept.clone().expect("the letter kept first");
    let name = first.letter.source_component.clone();
    let kept = kept_for(w, &name, &w.order());
    assert_eq!(kept, [first], "the letter kept first, whole");
}

// ------------------------------------------- an outbox entry that does not decode

/// The policy `name`, served on the App's bus (only a policy a bus serves
/// writes an outbox entry), owing the command it produced for the event
/// at `sequence` of `trigger`'s stream to `to`: its entry, as the kernel
/// writes one, put in the store when the outbox is relayed.
fn owes(w: &mut Coordinator, name: &str, to: &str, trigger: Cover, sequence: u64) {
    w.readied.bus_policies.push(name.to_string());
    let trigger = EventRef {
        stream: Some(trigger),
        sequence: Some(Sequence::at(sequence)),
    };
    let id = angzarr_embedded::angzarr_ports::Uuid::from_bytes([0xa5; 16]);
    let produced = Produced {
        component: name.to_string(),
        causation: Some(trigger.clone()),
        ..Produced::default()
    };
    let book = CommandBook {
        cover: Some(w.cover(to, "0192a6b0-0000-7000-8000-0000000000b0")),
        page: Some(CommandPage {
            command_id: Some(id.into()),
            provenance: Some(command_page::Provenance::Produced(produced)),
            ..CommandPage::default()
        }),
    };
    w.readied.owed = Some(OutboxEntry {
        id,
        origin: name.to_string(),
        message: angzarr_embedded::Any {
            type_url: format!("/{}", CommandBook::full_name()),
            value: book.encode_to_vec().into(),
        },
        edition: None,
        trigger,
    });
}

/// The owed entry's bytes, made not to decode as its book.
fn undecodable(w: &mut Coordinator) {
    let entry = w.readied.owed.as_mut().expect("an owed entry");
    entry.message.value = vec![0xff, 0xff, 0xff].into();
}

fn owing_policy(
    w: &mut Coordinator,
    name: String,
    from: String,
    to: String,
    sequence: u64,
    order: String,
) {
    w.policy(&name, &from, &to);
    let trigger = w.cover(&from, &order);
    owes(w, &name, &to, trigger, sequence);
}

fn entry_undecodable(w: &mut Coordinator) {
    undecodable(w);
}

/// The owed entry put in the store, as its policy's step wrote it, then
/// the App started: opening the policy's subscription relays what it
/// owes. Read once the entry's letter counts.
fn outbox_relayed(w: &mut Coordinator) {
    let entry = w.readied.owed.clone().expect("an owed entry");
    let runtime = tokio::runtime::Builder::new_current_thread()
        .build()
        .expect("a runtime");
    let write = Write {
        outbox: std::slice::from_ref(&entry),
        ..Write::by(&entry.origin)
    };
    runtime
        .block_on(w.store.write(write))
        .expect("the entry is written");
    w.readied.letters += 1;
    read(w, &entry.origin);
}

fn entry_dead_lettered(w: &mut Coordinator, name: String) {
    let trigger = w.cover("order", "0192a6b0-0000-7000-8000-0000000000b1");
    owes(w, &name, "inventory", trigger, 0);
    undecodable(w);
    outbox_relayed(w);
}

fn undelivered_policy(w: &mut Coordinator, name: String, entries: u64) {
    w.policy(&name, "order", "inventory");
    entry_dead_lettered(w, name);
    let read = the_read(w);
    assert_eq!(conditions(read), [ReadinessCondition::Undelivered]);
    assert_eq!(read.undelivered_outputs, entries, "{read:?}");
}

fn carries_undecodable(w: &mut Coordinator, order: String, sequence: u64, component: String) {
    use angzarr_embedded::v1::angzarr_dead_letter::Payload;
    let letters = w.log.letters();
    let [letter] = letters.as_slice() else {
        panic!("one letter: {letters:?}");
    };
    let Some(Payload::Undecodable(entry)) = &letter.payload else {
        panic!("the undecodable arm: {letter:?}");
    };
    let owed = w.readied.owed.as_ref().expect("the owed entry");
    assert_eq!(entry.payload.as_ref(), Some(&owed.message), "as held");
    let origin = entry.origin.as_ref().expect("an origin");
    assert_eq!(origin.stream, Some(w.cover("order", &order)));
    assert_eq!(origin.sequence.unwrap_or_default().sequence, sequence);
    assert_eq!(entry.component, component);
}

fn outbox_cleared(w: &mut Coordinator) {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .build()
        .expect("a runtime");
    let pending = angzarr_embedded::angzarr_ports::Outbox::pending(&w.store, usize::MAX);
    let pending = runtime.block_on(pending).expect("the outbox");
    assert!(pending.is_empty(), "{pending:?}");
}

fn caught_up_manager(w: &mut Coordinator, name: String, first: String, second: String) {
    crate::tests::pm_events::handling_aggregates(w, name, first, second);
}

async fn callback_failed(w: &mut Coordinator, name: String) {
    let sent = crate::tests::pm_events::command_for("inventory", "ReserveStock", "inventory-1");
    crate::tests::pm_events::answers(w, &name, "Happened", Vec::new(), vec![sent]);
    crate::tests::refusals::callback_fails(w, name);
    let refuses = (
        "inventory".to_string(),
        "ReserveStock".to_string(),
        "StockShort".to_string(),
    );
    crate::tests::pm_events::aggregate_refuses_with(w, refuses.0, refuses.1, refuses.2);
    w.begin();
    let cover = w.cover("order", "order-1");
    w.record(
        &cover,
        "Happened",
        Some("0192a6b0-0000-7000-8000-000000000098"),
    )
    .await;
}

async fn command_dead_lettered(w: &mut Coordinator, name: String, inventory: String) {
    let script = w.policy(&name, "order", "inventory");
    locked(&script).reactions.push(Reaction {
        on: EVENT.to_string(),
        aggregate: "inventory".to_string(),
        command: "ReserveStock".to_string(),
        arm: Arm::Command,
        root: Root::Named(inventory),
    });
    let bug = internal("ANGZARR_REASON_UNHANDLED_HANDLER_ERROR");
    let refusal = crate::tests::business::Refusal::Error(bug);
    w.business("inventory").every(|a| a.refuse = Some(refusal));
    w.begin();
    let cover = w.cover("order", "0192a6b0-0000-7000-8000-000000000099");
    w.record(&cover, EVENT, None).await;
}

/// The scenario's registry: the world's, with every projector and bus
/// policy on the bus. Whether the App serves a bus.
fn on_bus(w: &Coordinator) -> (angzarr_embedded::Registry, bool) {
    let mut registry = w.registry();
    for p in &w.readied.projectors {
        crate::tests::bus_delivery::projected(&mut registry, p.clone(), &p.source);
    }
    for name in &w.readied.bus_policies {
        let (descriptor, policy) = w.policy_parts(name);
        (registry.described_policy(descriptor, policy))
            .unwrap_or_else(|e| panic!("{name} registers: {e}"));
    }
    let served = !(w.readied.projectors.is_empty() && w.readied.bus_policies.is_empty());
    (registry, served)
}

fn asked(w: &mut Coordinator, name: String) {
    read(w, &name);
}

/// `name`'s readiness, read from the scenario's App once its bus has come
/// to what the Givens set up; then every gate opened and the App shut
/// down.
pub(crate) fn read(w: &mut Coordinator, name: &str) {
    let runtime = runtime();
    let builder = app_of(w, &runtime);
    // A stream a driven receiver holds is in the memory of the runtime
    // that ran it (decision 14.165), which a start does not rebuild: an
    // inline projector's failing event, committed after the Givens'
    // restart read, is handed again by the App's start drive, which holds
    // it as the Givens' runtime did; an inline policy's failed trigger,
    // its letter written, is caught up by the App, as an operator
    // triggers it.
    let failing: Vec<String> = w.readied.inline_owed.clone();
    // A served handler's start catches nothing up either (decision
    // 14.166): what the Givens wrote for it to fail on (the letters and
    // held streams the read waits for) is handed by a catch-up the App is
    // asked for, as an operator triggers it, beside the read: a gated
    // projector's answer waits on its gate, opened after the read.
    let owed = w.readied.letters > 0 || !w.readied.held.is_empty();
    let served: Vec<String> = (w.readied.projectors.iter())
        .map(|p| p.name.clone())
        .chain(w.readied.bus_policies.iter().cloned())
        .filter(|_| owed)
        .collect();
    let sampled = w.next_sample();
    let readied = &w.readied;
    let read = runtime.block_on(async {
        let app = builder.start().await.expect("the app starts");
        for name in &failing {
            let behind = angzarr_proto_transport_distributed::v1::catch_up_request::Scope::Behind(
                angzarr_proto_transport_distributed::v1::CatchUpBehind { aggregate: None },
            );
            let caught = app.catch_up(&(), name, behind, &sampled).await;
            caught.expect("the catch-up is answered");
        }
        let mut catching: Vec<_> = (served.iter())
            .map(|name| {
                let behind =
                    angzarr_proto_transport_distributed::v1::catch_up_request::Scope::Behind(
                        angzarr_proto_transport_distributed::v1::CatchUpBehind { aggregate: None },
                    );
                Box::pin(app.catch_up(&(), name, behind, &sampled))
            })
            .collect();
        let caught_up = std::future::poll_fn(move |cx| {
            catching.retain_mut(|caught| caught.as_mut().poll(cx).is_pending());
            std::task::Poll::<()>::Pending
        });
        let read = tokio::time::timeout(
            PATIENCE,
            beside(caught_up, async {
                let mut now = app
                    .readiness(name)
                    .await
                    .expect("read")
                    .expect("a component");
                while !readied.come_to(&now) {
                    let next = app.readiness_change(name, &now).await.expect("read");
                    now = next.expect("a component");
                }
                now
            }),
        );
        let read = read.await.expect("the bus came to the Givens in time");
        for projector in &readied.projectors {
            projector.gate.open();
        }
        let stopped = app.shutdown().await;
        let serving = stopped.bus.is_none_or(|served| served.is_ok());
        (read, serving)
    });
    w.readied.read = Some(read);
}

/// The runtime a scenario's App runs on.
fn runtime() -> tokio::runtime::Runtime {
    let built = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(1)
        .enable_all()
        .build();
    built.expect("a runtime")
}

/// The scenario's App, its tasks on `runtime`: the Givens' failure
/// settings, its bus serving the Givens' projectors and policies.
fn app_of(
    w: &Coordinator,
    runtime: &tokio::runtime::Runtime,
) -> angzarr_embedded_host::AppBuilder<Arc<angzarr_embedded::testing::MemoryStore>> {
    let log: Arc<dyn DeadLetterLog> = w.log.clone();
    let (registry, served) = on_bus(w);
    let mut builder = App::builder(Arc::new(w.store.clone()), registry)
        .spawn_on(Arc::new(TokioSpawn::new(runtime.handle().clone())))
        .dead_letter_log(log)
        .on_retryable(w.retry);
    if w.readied.stay {
        builder = builder.on_handler_failure(OnHandlerFailure::Park);
    }
    builder = builder.handler_failures(w.failures.clone());
    if served {
        builder = builder.bus_from_store(EVERY);
    }
    builder
}

// ------------------------------------------- behind is no condition (decision 14.166)

fn served_with_no_letter(w: &mut Coordinator, name: String, source: String) {
    projector(w, &name, &source);
}

/// Order `order` written to `last`, and `name`'s position on it put at
/// `at`, as if it had handled the events below.
fn processed_part(w: &mut Coordinator, order: String, last: u64, name: String, at: u64) {
    let cover = w.cover("order", &order);
    let events = vec![EVENT; last as usize + 1];
    w.write(&cover, &events);
    let sref = angzarr_embedded::StreamRef::try_from(&cover).expect("a stream");
    let marked = angzarr_embedded::testing::mark(&w.store, &name, sref, at);
    angzarr_embedded::testing::block_on_ready(marked).expect("the in-memory store");
}

/// Read as a host reads it: no condition, and its health serving.
fn no_condition_serving(w: &mut Coordinator, name: String) {
    read(w, &name);
    let (read, serving) = w.readied.read.as_ref().expect("a readiness read");
    assert_eq!(conditions(read), [], "{read:?}");
    assert!(*serving, "its health is serving");
}

/// The event at `sequence` of order `order` committed while the App serves
/// `name`, on its bus: the App started, the event recorded once `name` is
/// served, then waited for until `name` has projected it; its readiness
/// read then, and the App shut down.
pub(crate) async fn arrives_served(w: &mut Coordinator, name: &str, sequence: u64, order: &str) {
    let cover = w.cover("order", order);
    assert_eq!(w.pages(&cover).len() as u64, sequence, "the stream's next");
    let runtime = runtime();
    let builder = app_of(w, &runtime);
    let projected = Arc::clone(&projector_named(w, name).expect("served").sequences);
    let read = runtime.block_on(async {
        let app = builder.start().await.expect("the app starts");
        let standing = app.standing().expect("the App serves a bus");
        let waited = tokio::time::timeout(PATIENCE, standing.wait(name));
        waited.await.expect("served in time");
        w.begin();
        w.record(&cover, EVENT, None).await;
        let handed = || {
            projected
                .lock()
                .unwrap()
                .contains(&(cover.clone(), sequence))
        };
        let arrived = tokio::time::timeout(PATIENCE, async {
            while !handed() {
                tokio::time::sleep(EVERY).await;
            }
        });
        arrived.await.expect("handed in time");
        let read = app
            .readiness(name)
            .await
            .expect("read")
            .expect("a component");
        let stopped = app.shutdown().await;
        (read, stopped.bus.is_none_or(|served| served.is_ok()))
    });
    w.readied.read = Some(read);
}

/// The sequences of order `order` the served projector `name` projected,
/// in order.
pub(crate) fn served_sequences(w: &Coordinator, name: &str, order: &str) -> Option<Vec<u64>> {
    let cover = w.cover("order", order);
    let projector = projector_named(w, name)?;
    let sequences = projector.sequences.lock().unwrap();
    let of: Vec<u64> = (sequences.iter())
        .filter(|(stream, _)| *stream == cover)
        .map(|(_, sequence)| *sequence)
        .collect();
    Some(of)
}

fn still_no_condition(w: &mut Coordinator, name: String) {
    let read = the_read(w);
    assert_eq!(read.component, name);
    assert_eq!(conditions(read), [], "{read:?}");
}

/// `read` to its end, `beside` polled with it until then.
async fn beside<T>(beside: impl Future<Output = ()>, read: impl Future<Output = T>) -> T {
    let (mut beside, mut read) = (std::pin::pin!(beside), std::pin::pin!(read));
    std::future::poll_fn(|cx| {
        let _pending = beside.as_mut().poll(cx);
        read.as_mut().poll(cx)
    })
    .await
}

/// What the last read reported.
pub(crate) fn the_read(w: &Coordinator) -> &ComponentReadiness {
    &w.readied.read.as_ref().expect("a readiness read").0
}

fn conditions(readiness: &ComponentReadiness) -> Vec<ReadinessCondition> {
    readiness.conditions().collect()
}

/// `said`, "degraded", "degraded and halted" or "no", as conditions.
fn named_conditions(said: &str) -> Vec<ReadinessCondition> {
    (said.split(" and ").filter(|word| *word != "no"))
        .map(|word| match word {
            "degraded" => ReadinessCondition::Degraded,
            "undelivered" => ReadinessCondition::Undelivered,
            "halted" => ReadinessCondition::Halted,
            other => panic!("no condition {other}"),
        })
        .collect()
}

fn reports(
    w: &mut Coordinator,
    name: String,
    said: String,
    letters: u64,
    outputs: String,
    held: String,
) {
    let read = the_read(w);
    if !name.is_empty() {
        assert_eq!(read.component, name);
    }
    assert_eq!(conditions(read), named_conditions(&said), "{read:?}");
    assert_eq!(read.unreplayed_letters, letters, "{read:?}");
    if !outputs.is_empty() {
        assert_eq!(read.undelivered_outputs.to_string(), outputs, "{read:?}");
    }
    if !held.is_empty() {
        assert!(
            read.held_covers().contains(&w.cover("order", &held)),
            "{read:?}"
        );
    }
}

fn reports_none_undelivered(w: &mut Coordinator, name: String, outputs: u64) {
    let read = the_read(w);
    assert_eq!(read.component, name);
    assert_eq!(conditions(read), [], "{read:?}");
    assert_eq!(read.undelivered_outputs, outputs, "{read:?}");
}

fn still_serving(w: &mut Coordinator) {
    let (_, serving) = w.readied.read.as_ref().expect("a readiness read");
    assert!(serving, "the bus served on after the read, to its shutdown");
}

/// The component a scenario's letters are deleted for, and the streams
/// they are about: its projector's failing streams, or the origin of its
/// served policy's undecodable entry; `None` for a scenario with neither
/// (handler_failure's, whose handler runs in the registry).
fn lettered(w: &Coordinator) -> Option<(String, Vec<Cover>)> {
    if let Some(projector) = w.readied.projectors.first() {
        let streams = (projector.failing.lock().unwrap().iter())
            .map(|(stream, _)| stream.clone())
            .collect();
        return Some((projector.name.clone(), streams));
    }
    let owed = w.readied.owed.as_ref()?;
    let origin = owed.trigger.stream.clone().expect("the entry's origin");
    Some((owed.origin.clone(), vec![origin]))
}

/// Deleted through the DLQ admin (`Kernel::delete_dead_letter`), as an
/// operator's call deletes one; a handler_failure scenario's handler's
/// letter on order-1 likewise.
fn letter_deleted(w: &mut Coordinator) {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .build()
        .expect("a runtime");
    let Some((component, streams)) = lettered(w) else {
        let name = crate::tests::handler_failure::the_handler(w);
        let cover = w.cover("order", "order-1");
        let removed = runtime.block_on(crate::tests::handler_failure::deleted(
            w,
            &name,
            Some(std::slice::from_ref(&cover)),
        ));
        assert_eq!(removed, 1, "its letter, once");
        return;
    };
    let removed = runtime.block_on(crate::tests::handler_failure::deleted(
        w,
        &component,
        Some(&streams),
    ));
    assert_eq!(removed as u64, w.readied.letters, "its letters, each once");
    w.readied.letters = 0;
    read(w, &component);
}

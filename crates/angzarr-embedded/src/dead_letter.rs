//! Dead letters: what the kernel gives up on, as angzarr's
//! `AngzarrDeadLetter`.
//!
//! angzarr dead-letters what it cannot deliver and has no caller to
//! answer: a policy's command given up on, a reactor's malformed output, a
//! projector's or a policy's own failure, a policy's refusal callback that
//! fails or answers what its checks refuse (the request it was handed,
//! whole, as `rejected_refusal`: the trigger's book, the refused command
//! as sent and its refusal; decision 14.151), and a policy's fact its
//! destination's own bug keeps from being recorded, parked at the retry
//! cap (decision 14.147), and an outbox entry whose bytes do not decode
//! (`undecodable`, at its origin; decision 14.160). Any other fact is not:
//! its sender is answered, and retries (decision 14.120). angzarr-embedded is in
//! process, so there is no queue and no relay. Every letter goes three
//! ways:
//!
//! - **to the application's [`DeadLetterLog`]**, at once, as one line;
//! - **into the store, durably** (owner ruling Q5, 2026-10-31), when the
//!   step that raised it has no caller left: a policy's step, kept in the
//!   SAME write as the position it moves past (or in a write of its own
//!   when the position stays), a projector's. A store
//!   that keeps them is an angzarr-ports
//!   [`DeadLetterStore`](super::DeadLetterStore); one that does not drops
//!   them. A letter is keyed by the stream it is about and its place there
//!   (its events' first sequence, its command's id, or else its step's
//!   trigger) and its component, so a step given up on again leaves the
//!   letter kept first unchanged (keep-first, decision 14.162);
//! - **back to the caller**, in the call's answer
//!   ([`Handled::dead_letters`](super::Handled::dead_letters),
//!   [`Failure::dead_letters`](super::Failure::dead_letters)): every letter
//!   it kept.
//!
//! A command its caller waits for is the caller's (owner ruling,
//! 2026-10-31): its own failure is answered and its line logged, never
//! kept nor answered as a letter.
//!
//! A letter's why is exactly one of a typed refusal, a reason or a
//! transport's own why (`AngzarrDeadLetter.why`; decision 14.101), never
//! English (decision 14.37), and the kernel never sets the transport arm:
//!
//! - a reaction its destination refused with a typed refusal, which never
//!   reaches its policy's ReactToRefusal, or a client's asynchronous one: the
//!   `refusal` arm, the object whole, keyed by its type;
//! - every other failure, the `reason` arm, the key the spec spells and its
//!   args as they were answered (decision 14.48, as amended), never
//!   angzarr-embedded's own code where the spec has one:
//!   - a policy's command given up at the race re-run cap
//!     ([`KernelError::RetryCapExhausted`](super::KernelError::RetryCapExhausted)):
//!     `ANGZARR_REASON_RETRY_CAP_EXHAUSTED` with its attempts and the cap,
//!     `retry_count` the retries (the runs after the first);
//!   - a fatal bug: a handler's ([`KernelError::Router`](super::KernelError::Router)
//!     under INTERNAL, UNKNOWN or DATA_LOSS), the router's
//!     `ANGZARR_REASON_UNHANDLED_HANDLER_ERROR` with the handler's own code
//!     and args its `cause`, or whatever key a remote handler answered; a
//!     policy's own error ([`StepError::PolicyFailed`](super::StepError::PolicyFailed));
//!     the kernel's refusal of a policy's output
//!     (`ANGZARR_REASON_POLICY_COMMAND_NO_ROOT`,
//!     `ANGZARR_REASON_POLICY_COMMAND_UNKNOWN_AGGREGATE`,
//!     `ANGZARR_REASON_POLICY_TARGETS_ITS_TRIGGER`); a projector's failure;
//!   - the framework's own refusal of a reaction: its edition stream not
//!     forked (`ANGZARR_REASON_EDITION_NOT_FORKED`);
//!   - a step whose retryable failure outlasted its retries
//!     ([`OnRetryable`](super::OnRetryable)): the failure's own key as last
//!     answered (`ANGZARR_REASON_HANDLER_UNAVAILABLE`,
//!     `ANGZARR_REASON_STORE_UNAVAILABLE`,
//!     `ANGZARR_REASON_UPCASTER_UNAVAILABLE`, a handler's retryable bug;
//!     every retryable failure carries a key,
//!     decision 14.51), `retry_count` its retries.
//!
//! Every letter names the component that could not take its payload and
//! its kind ([`Component`]: `source_component`, `source_component_kind`):
//! a policy, a projector, or an aggregate of the kind the registry holds it as,
//! UNSPECIFIED for an aggregate handled by a coordinator elsewhere.
//!
//! Every line starts with [`DEAD_LETTER_PREFIX`]: **anything arriving there
//! almost certainly indicates a problem**, never business as usual, so an
//! operator should alert on the prefix.

use std::sync::Mutex;

use angzarr_proto::v1::angzarr_dead_letter::{Payload, Why};
use angzarr_proto::v1::{AngzarrDeadLetter, ComponentKind, Cover};
use angzarr_router::error::CodedError;
use prost_types::Timestamp;

use super::catalog::Catalog;
use super::check::{Identified, Malformed};
use super::diagnostic::DiagnosticToWire;
use super::error::{cover_text, KernelError};
use super::payload::type_name;
use super::route;
use super::store::{DeadLetter, DeadLetterAt, StreamRef};
use angzarr_ports::NO_ORIGIN;
use angzarr_proto::v1::{reason_args as args, AngzarrReason};

/// The start of every dead-letter line: a key to alert on.
pub const DEAD_LETTER_PREFIX: &str = "DEAD_LETTER";

/// Where dead letters go: the application's log. `&self`, so a shared
/// logger needs no lock of the kernel's.
pub trait DeadLetterLog: Send + Sync {
    /// One dead letter as its line ([`dead_letter_line`]).
    fn write(&self, line: &str);

    /// One dead letter, whole, as angzarr's `AngzarrDeadLetter`: its
    /// payload and its why. Written as its line unless a log keeps more.
    fn letter(&self, letter: &AngzarrDeadLetter) {
        self.write(&dead_letter_line(letter));
    }
}

/// A dead letter as one line, keys and values only: [`DEAD_LETTER_PREFIX`],
/// the component that produced it, its why (a reason's code and its args
/// as `name=value` in name order, a value quoted where it would not parse
/// back, `coded_diagnostic::quote`; a typed refusal's type name), then a
/// retried step's `retry_count`, and the command's
/// `command_id` and `stream`, the events' first `sequence` and `stream`,
/// or a refusal callback's refused `command_id` and its trigger's
/// `stream`, as the letter holds. Built from angzarr's own
/// `AngzarrDeadLetter`, so a line and an angzarr DLQ entry say the same
/// things.
pub fn dead_letter_line(letter: &AngzarrDeadLetter) -> String {
    let mut line = format!("{DEAD_LETTER_PREFIX} {}:", letter.source_component);
    let mut fields = Vec::new();
    match &letter.why {
        Some(Why::Reason(reason)) => {
            line.push_str(&format!(" {}", reason.code));
            let mut pairs = reason.flat_args();
            pairs.sort();
            fields.extend(pairs);
        }
        Some(Why::Refusal(refusal)) => {
            line.push_str(&format!(" {}", type_name(&refusal.type_url)));
        }
        Some(Why::Transport(transport)) => {
            line.push_str(&format!(" {}", type_name(&transport.type_url)));
        }
        None => {}
    }
    if letter.retry_count > 0 {
        fields.push(("retry_count".to_string(), letter.retry_count.to_string()));
    }
    match &letter.payload {
        Some(Payload::RejectedEvents(book)) => {
            if let (Some(page), Some(cover)) = (book.pages.first(), &book.cover) {
                fields.push(("sequence".to_string(), page.plain_sequence().to_string()));
                fields.push(("stream".to_string(), cover_text(cover)));
            }
        }
        Some(Payload::RejectedCommand(book)) => {
            if let Some(id) = book.page.as_ref().and_then(|p| p.command_id.as_ref()) {
                fields.push(("command_id".to_string(), id.to_string()));
            }
            if let Some(cover) = &book.cover {
                fields.push(("stream".to_string(), cover_text(cover)));
            }
        }
        // A policy's fact parked at its destination (decision 14.147).
        Some(Payload::RejectedFact(book)) => {
            if let Some(id) = book.page.as_ref().and_then(|p| p.fact_id.as_ref()) {
                fields.push(("fact_id".to_string(), id.to_string()));
            }
            if let Some(cover) = &book.cover {
                fields.push(("stream".to_string(), cover_text(cover)));
            }
        }
        // A failing refusal callback's request (decision 14.151): the
        // refused command's id, on its trigger's stream.
        Some(Payload::RejectedRefusal(request)) => {
            if let Some(id) = refused_id(request) {
                fields.push(("command_id".to_string(), id.to_string()));
            }
            if let Some(cover) = request.trigger.as_ref().and_then(|t| t.cover.as_ref()) {
                fields.push(("stream".to_string(), cover_text(cover)));
            }
        }
        // An outbox entry that does not decode (decision 14.160): its
        // origin, the trigger it was written past.
        Some(Payload::Undecodable(entry)) => {
            if let Some((cover, sequence)) = origin(entry) {
                fields.push(("sequence".to_string(), sequence.to_string()));
                fields.push(("stream".to_string(), cover_text(cover)));
            }
        }
        None => {}
    }
    let mut named = std::collections::BTreeSet::new();
    for (name, value) in fields {
        // The payload's stream, where the reason names it already, once.
        if named.insert(name.clone()) {
            line.push_str(&format!(" {name}={}", coded_diagnostic::quote(&value)));
        }
    }
    line
}

/// The component a letter is from (`AngzarrDeadLetter.source_component`
/// and `source_component_kind`): the one that could not take its payload.
#[derive(Clone, Copy, PartialEq, Debug)]
pub(crate) struct Component<'a> {
    pub(crate) name: &'a str,
    pub(crate) kind: ComponentKind,
}

impl<'a> Component<'a> {
    /// The projector `name`.
    pub(crate) fn projector(name: &'a str) -> Self {
        Component {
            name,
            kind: ComponentKind::Projector,
        }
    }

    /// The ingester `name` (decision 14.173).
    pub(crate) fn ingester(name: &'a str) -> Self {
        Component {
            name,
            kind: ComponentKind::Ingester,
        }
    }

    /// The aggregate `name`, of the kind `registry` holds it as
    /// ([`Catalog::kind`]).
    pub(crate) fn aggregate(catalog: &Catalog, name: &'a str) -> Self {
        Component {
            name,
            kind: catalog.kind(name),
        }
    }
}

/// Why the kernel dead-letters a payload, as it holds it.
pub(crate) enum Cause<'a> {
    /// A kernel error: a bug, a conflict, a cap.
    Kernel(&'a KernelError),
    /// A policy's output its check refused, the answer refused with it: a
    /// bug, whose letter's payload is the event it answered
    /// (`rejected_events`), the output never delivered (C-0736): `named`,
    /// its destination aggregate and its payload's type.
    MalformedReaction {
        malformed: &'a Malformed,
        named: (&'a str, &'a str),
    },
}

/// Write the dead letter for `payload`, which `component` could not take
/// for `cause` ([`letter`]).
pub(crate) fn write(log: &dyn DeadLetterLog, payload: Payload, component: Component, cause: Cause) {
    log.letter(&letter(payload, component, cause));
}

/// Write the dead letter for `command`, which its aggregate could not take
/// for the kernel's `error`: none for a fact, which is parked only at its
/// retry cap ([`write_at_cap`]; decisions 14.120 and 14.147).
pub(crate) fn write_command(
    log: &dyn DeadLetterLog,
    catalog: &Catalog,
    command: &Identified,
    error: &KernelError,
) {
    if let Some(payload) = rejected(command) {
        write(
            log,
            payload,
            Component::aggregate(catalog, command.aggregate()),
            Cause::Kernel(error),
        );
    }
}

/// The payload of a letter about `command`: a command's
/// `rejected_command`, a client's or a produced one, its ids assigned and
/// a client's Handling as sent. `None` for a fact: angzarr never
/// dead-letters one (decision 14.120); its sender is answered and retries.
pub(crate) fn rejected(command: &Identified) -> Option<Payload> {
    command.to_command().map(Payload::RejectedCommand)
}

/// Write the dead letter for `payload` (a command, a projector's events,
/// or a parked fact), whose step at `component` failed for the retried
/// `cause` after `retries` retries ([`at_cap`]).
pub(crate) fn write_at_cap(
    log: &dyn DeadLetterLog,
    payload: Payload,
    component: Component,
    cause: Cause,
    retries: u32,
) {
    log.letter(&at_cap(payload, component, cause, retries));
}

/// The dead letter for `payload`, which `component` could not take for
/// `cause`: its one why ([`why`]), and, for a command given up at the race
/// re-run cap, its retries (the runs after the first). It names
/// `component` and its kind.
pub(crate) fn letter(payload: Payload, component: Component, cause: Cause) -> AngzarrDeadLetter {
    let retries = match cause {
        Cause::Kernel(KernelError::RetryCapExhausted { attempts, .. }) => {
            attempts.saturating_sub(1)
        }
        _ => 0,
    };
    at_cap(payload, component, cause, retries)
}

/// The dead letter for `payload` (a command, a projector's events, or a
/// parked fact), whose step at `component` failed for the retried `cause`
/// after `retries` retries: its reason the failure's own key and args as last
/// answered, never the retry cap's (decision 14.48, as amended), with its
/// retry count. It names `component` and its kind.
pub(crate) fn at_cap(
    payload: Payload,
    component: Component,
    cause: Cause,
    retries: u32,
) -> AngzarrDeadLetter {
    AngzarrDeadLetter {
        why: Some(why(&cause, &payload)),
        payload: Some(payload),
        retry_count: retries,
        source_component: component.name.to_string(),
        source_component_kind: component.kind as i32,
        ..AngzarrDeadLetter::default()
    }
}

/// Why a letter for `cause` is kept, its one arm: a typed refusal's
/// object whole, or a reason: the key the spec spells and its args, as the
/// wire carries them (decision 14.48). A kernel error is its key on the
/// wire ([`KernelError::as_coded`]); the router's error, and a remote
/// handler's, the key it answered; a policy's own error the router's key
/// for a handler's bug, its code and args the `cause`. An error the spec
/// has no key for keeps angzarr-embedded's code.
pub(crate) fn why(cause: &Cause, payload: &Payload) -> Why {
    Why::Reason(match cause {
        Cause::Kernel(KernelError::Malformed(malformed)) => {
            malformed_reason(malformed, named(payload))
        }
        Cause::MalformedReaction { malformed, named } => malformed_reason(malformed, *named),
        Cause::Kernel(KernelError::Router(error)) => coded(error),
        Cause::Kernel(error) => error
            .as_coded()
            .map_or_else(|| error.to_wire(), |error| coded(&error)),
    })
}

/// The aggregate and payload type a letter's payload names, if it holds a
/// command or a reaction.
fn named(payload: &Payload) -> (&str, &str) {
    fn aggregate(cover: Option<&Cover>) -> &str {
        cover.map_or("", |c| c.aggregate.as_str())
    }
    match payload {
        Payload::RejectedCommand(book) => (
            aggregate(book.cover.as_ref()),
            book.page
                .as_ref()
                .and_then(|p| p.payload.as_ref())
                .map_or("", |p| type_name(&p.type_url)),
        ),
        _ => ("", ""),
    }
}

/// A reaction the kernel built that its check refused, by the
/// coordinator's key where the spec has one, naming the reaction's
/// destination `aggregate` and its payload's type (`named`): a policy's
/// output with no root (`ANGZARR_REASON_POLICY_COMMAND_NO_ROOT`) or to an
/// aggregate the kernel cannot route
/// (`ANGZARR_REASON_POLICY_COMMAND_UNKNOWN_AGGREGATE`); any other under
/// angzarr-embedded's code.
fn malformed_reason(malformed: &Malformed, named: (&str, &str)) -> angzarr_proto::v1::Diagnostic {
    let (aggregate, command_type) = named;
    let naming = |reason: AngzarrReason| {
        coded(&route::spec_coded(
            reason,
            [
                (args::AGGREGATE.to_string(), aggregate.to_string()),
                (args::COMMAND_TYPE.to_string(), command_type.to_string()),
            ],
        ))
    };
    match malformed {
        Malformed::NoRoot | Malformed::BadRoot { .. } => naming(AngzarrReason::PolicyCommandNoRoot),
        Malformed::UnknownAggregate { .. } => naming(AngzarrReason::PolicyCommandUnknownAggregate),
        other => other.to_wire(),
    }
}

/// `error` as angzarr's wire `Diagnostic`: its key and its extras as text args.
fn coded(error: &CodedError) -> angzarr_proto::v1::Diagnostic {
    angzarr_proto::v1::Diagnostic::with_text_args(error.code.clone(), error.extras.clone())
}

/// Dead letters kept in memory, whole and as their lines: for tests.
#[derive(Default)]
pub struct MemoryDeadLetters {
    lines: Mutex<Vec<String>>,
    letters: Mutex<Vec<AngzarrDeadLetter>>,
}

impl MemoryDeadLetters {
    pub fn new() -> Self {
        Self::default()
    }

    /// Every line written so far.
    pub fn lines(&self) -> Vec<String> {
        self.lines.lock().map(|l| l.clone()).unwrap_or_default()
    }

    /// Every letter written so far, whole ([`DeadLetterLog::letter`]); a
    /// bare line ([`DeadLetterLog::write`]) is in [`Self::lines`] only.
    pub fn letters(&self) -> Vec<AngzarrDeadLetter> {
        self.letters.lock().map(|l| l.clone()).unwrap_or_default()
    }

    /// Every letter written since the last drain, taken, with every line:
    /// a test's per-call read.
    pub fn drain(&self) -> Vec<AngzarrDeadLetter> {
        if let Ok(mut lines) = self.lines.lock() {
            lines.clear();
        }
        self.letters
            .lock()
            .map(|mut l| std::mem::take(&mut *l))
            .unwrap_or_default()
    }
}

impl DeadLetterLog for MemoryDeadLetters {
    fn write(&self, line: &str) {
        if let Ok(mut lines) = self.lines.lock() {
            lines.push(line.to_string());
        }
    }

    fn letter(&self, letter: &AngzarrDeadLetter) {
        if let Ok(mut letters) = self.letters.lock() {
            letters.push(letter.clone());
        }
        self.write(&dead_letter_line(letter));
    }
}

/// One call's dead letters (owner ruling Q5, 2026-10-31: durable, and
/// answered by the call). Each letter raised goes to the kernel's log at
/// once, as its line, and is held until it is placed: with the position
/// the step that raised it moves (a policy's step, written in that one
/// write), or in a write of its own at the step's end. The originating
/// command's own letters are never placed: they come only with its
/// failure, which ends the call (answered to its caller, never kept).
/// Every letter
/// placed is the call's, whether its write lands or not (a step whose
/// write fails holds its position, so it runs again and raises the letter
/// again).
pub(crate) struct CallLetters<'k> {
    log: &'k dyn DeadLetterLog,
    held: Mutex<Held>,
    /// The kernel's clock for the call, `Sampled::now` (what its events'
    /// `recorded_at` reads): every letter raised occurs at it.
    occurred_at: Option<Timestamp>,
}

#[derive(Default)]
struct Held {
    /// Raised since the last placement.
    raised: Vec<AngzarrDeadLetter>,
    /// Placed: the call's.
    placed: Vec<DeadLetter>,
    /// Every letter raised in the call, placed or not.
    count: usize,
}

impl<'k> CallLetters<'k> {
    /// The letters of a call sampled at `now`: each raised is stamped
    /// `occurred_at` with it, a UTC instant (decision 14.66). A call that
    /// samples no instant (a load) raises none, and stamps none.
    pub(crate) fn new(log: &'k dyn DeadLetterLog, now: Option<Timestamp>) -> CallLetters<'k> {
        CallLetters {
            log,
            held: Mutex::default(),
            occurred_at: now,
        }
    }

    fn held(&self) -> std::sync::MutexGuard<'_, Held> {
        self.held
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// The letters raised since the last placement, each keyed
    /// ([`keyed`], `trigger` the step's trigger event), now the call's:
    /// what the step's write keeps.
    pub(crate) fn place(&self, trigger: Option<(&Cover, u64)>) -> Vec<DeadLetter> {
        self.place_entry(trigger, None)
    }

    /// [`CallLetters::place`], the letters of outbox entry `entry` among
    /// them: an entry that does not decode is lettered at its id
    /// ([`keyed`]).
    pub(crate) fn place_entry(
        &self,
        trigger: Option<(&Cover, u64)>,
        entry: Option<angzarr_ports::Uuid>,
    ) -> Vec<DeadLetter> {
        let mut held = self.held();
        let placed: Vec<DeadLetter> = std::mem::take(&mut held.raised)
            .into_iter()
            .filter_map(|letter| keyed(letter, trigger, entry))
            .collect();
        held.placed.extend(placed.iter().cloned());
        placed
    }

    /// How many letters the call has raised so far, placed or not: a step
    /// raised one when the count has grown past what it read before.
    pub(crate) fn count(&self) -> usize {
        self.held().count
    }

    /// Every letter placed so far, taken: what the call answers.
    pub(crate) fn take(&self) -> Vec<DeadLetter> {
        std::mem::take(&mut self.held().placed)
    }
}

impl DeadLetterLog for CallLetters<'_> {
    fn write(&self, line: &str) {
        self.log.write(line);
    }

    fn letter(&self, letter: &AngzarrDeadLetter) {
        let letter = AngzarrDeadLetter {
            occurred_at: self.occurred_at.or(letter.occurred_at),
            ..letter.clone()
        };
        let mut held = self.held();
        held.raised.push(letter.clone());
        held.count += 1;
        drop(held);
        self.log.letter(&letter);
    }
}

/// `letter`, keyed as the store keeps it, by its failure's identity: about
/// the stream and place its payload names (events: their stream and first
/// sequence; a command: its stream and id; a refusal callback's request:
/// its trigger's stream and the refused command's id; outbox entry
/// `entry` that does not decode: its origin's stream, or the no-origin
/// place ([`NO_ORIGIN`]) for an entry kept with no trigger, at the entry's
/// id, so two entries of one trigger are two letters), or else
/// `trigger`'s, the event its step ran on (a policy's command the kernel
/// booked malformed has neither stream nor id), or else, for a fact that
/// names no stream and was raised on no trigger (an ingester's fact with
/// no root), the no-origin place at its fact id. `None` for one about
/// nothing it can name, which only the log keeps.
fn keyed(
    letter: AngzarrDeadLetter,
    trigger: Option<(&Cover, u64)>,
    entry: Option<angzarr_ports::Uuid>,
) -> Option<DeadLetter> {
    let named = match &letter.payload {
        Some(Payload::RejectedEvents(book)) => book.cover.clone().zip(
            book.pages
                .first()
                .map(|p| DeadLetterAt::Sequence(p.plain_sequence())),
        ),
        Some(Payload::RejectedCommand(book)) => book.cover.clone().zip(
            book.page
                .as_ref()
                .and_then(|p| p.command_id.as_ref())
                .and_then(|id| angzarr_ports::Uuid::try_from(id).ok())
                .map(DeadLetterAt::Command),
        ),
        // A parked fact, by its id on the stream it was sent to.
        Some(Payload::RejectedFact(book)) => book.cover.clone().zip(
            book.page
                .as_ref()
                .and_then(|p| p.fact_id.as_ref())
                .and_then(|id| angzarr_ports::Uuid::try_from(id).ok())
                .map(DeadLetterAt::Command),
        ),
        // A failing refusal callback's request, on its trigger's stream
        // (dead-letters.md: the stream concerned is the trigger's) at the
        // refused command's id: each refused command of one trigger keeps
        // its own letter.
        Some(Payload::RejectedRefusal(request)) => (request.trigger.as_ref())
            .and_then(|trigger| trigger.cover.clone())
            .zip(
                refused_id(request)
                    .and_then(|id| angzarr_ports::Uuid::try_from(id).ok())
                    .map(DeadLetterAt::Command),
            ),
        // An outbox entry that does not decode, on its origin's stream
        // (decision 14.160: it has no cover of its own), at its id.
        Some(Payload::Undecodable(undecodable)) => entry.map(|id| {
            let stream = origin(undecodable).map_or_else(no_origin, |(cover, _)| cover.clone());
            (stream, DeadLetterAt::Command(id))
        }),
        None => None,
    };
    let (stream, at) = named
        .filter(|(cover, _)| StreamRef::try_from(cover).is_ok())
        .or_else(|| {
            trigger.map(|(cover, sequence)| (cover.clone(), DeadLetterAt::Sequence(sequence)))
        })
        .or_else(|| unplaced_fact(&letter))?;
    Some(DeadLetter { stream, at, letter })
}

/// A fact's letter that names no stream, at the no-origin place
/// ([`NO_ORIGIN`]) by its fact id: none for any other letter, or a fact
/// with no id.
fn unplaced_fact(letter: &AngzarrDeadLetter) -> Option<(Cover, DeadLetterAt)> {
    let Some(Payload::RejectedFact(book)) = &letter.payload else {
        return None;
    };
    let id = book.page.as_ref()?.fact_id.as_ref()?;
    let id = angzarr_ports::Uuid::try_from(id).ok()?;
    Some((no_origin(), DeadLetterAt::Command(id)))
}

/// The no-origin place ([`NO_ORIGIN`]), as a cover: where the letter of an
/// entry kept with no trigger is kept.
fn no_origin() -> Cover {
    NO_ORIGIN.to_cover()
}

/// The origin an undecodable outbox entry's letter names: the stream and
/// sequence of the trigger it was written past.
fn origin(entry: &angzarr_proto::v1::UndecodablePayload) -> Option<(&Cover, u64)> {
    let origin = entry.origin.as_ref()?;
    let sequence = origin.sequence.unwrap_or_default().sequence;
    origin.stream.as_ref().map(|stream| (stream, sequence))
}

/// A failing refusal callback's payload: the request it was handed, whole
/// (rejected_refusal; decision 14.151), so a redrive re-runs that callback.
pub(crate) fn refusal(request: angzarr_proto::v1::RefusedCommand) -> Payload {
    Payload::RejectedRefusal(Box::new(request))
}

/// The id of the command a refusal callback's request holds.
fn refused_id(request: &angzarr_proto::v1::RefusedCommand) -> Option<&angzarr_proto::v1::Uuid> {
    (request.command.as_ref())
        .and_then(|book| book.page.as_ref())
        .and_then(|page| page.command_id.as_ref())
}

#[cfg(test)]
#[path = "dead_letter.test.rs"]
mod tests;

// Dead letters kept in the store, and answered by every call (Q5).
#[cfg(test)]
#[path = "durable.test.rs"]
mod durable_tests;

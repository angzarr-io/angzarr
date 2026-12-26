//! The kernel's log seam: what it accepts, or fails with nobody to be
//! answered, as a `tracing` event, for whatever subscriber the application
//! installs (none, no output). An alert is an event at error:
//!
//! - an aggregate's handler that failed for good or crashed, the call's tries
//!   over (C-1714): under [`HANDLER`], naming the aggregate ([`COMPONENT`]),
//!   the stream, the command's or fact's type and id, and the failure. Its
//!   caller is answered, and nothing is kept.
//! - a stale COMMUTATIVE command accepted at the head (conflict-modes
//!   review f5): recorded in traces and logs only, never on its events,
//!   under [`CONFLICT`], naming the mode, the expected sequence, the head
//!   and the pairs matched;
//! - a fact not recorded (decision 14.120),
//!   under [`FACT`], at each failure, naming its stream, its type, its
//!   `fact_id` and the reason: a client's fact its sender retries, and an
//!   event handler's, which is sent again.
//!
//! - an event handler's command to a stream that ended or was deleted
//!   (BUS-ORDER-003): nobody will take it, and its event is handled all the
//!   same, so it is told at error under [`COMMAND`], naming the stream, the
//!   command's type, its id and the reason. A fact to such a stream is only
//!   logged, under [`FACT`], but for a refusal's compensation, told at error
//!   there too: what it was to undo stands (policies.md §4).
//!
//! - an event handler's fact that any aggregate may take, and that the one it
//!   was sent to does not, or that is sent to one that runs nowhere (C-2146):
//!   nobody records it, and its event is handled all the same, so it is told at
//!   error under [`FACT`], once its event is handled and in this one line,
//!   naming the handler ([`SUBSCRIPTION`]), the event it was sent for (`event`:
//!   its stream, `#` and its sequence), the stream, the fact's type, its
//!   `fact_id` and the reason.
//!
//! - an upcaster sidecar's description refused (decision 14.155): a
//!   readiness refusal, logged at error under [`UPCASTER`], naming the
//!   sidecar, its aggregate and the reason; the sidecar counts as
//!   unreachable until a description passes.
//!
//! - a store write refused for contention: another write moved the
//!   stream's length ([`StoreError::Conflict`]), the reader's position
//!   ([`StoreError::PositionMoved`]) or the reactor's state
//!   ([`StoreError::ReactorStateMoved`]) between the step's read and its
//!   write, as when two processes run the same component on one store.
//!   Logged under [`CONTENTION`] at each refusal, naming the component that
//!   lost, the stream, the sequence it expected (of a state, the version),
//!   the one the store holds, the refusal's code and what became of the
//!   step (`covered`: another
//!   instance did it and this one's result is discarded; `rerun`: run again
//!   on what the store holds now; `given_up`: at the race re-run cap): at
//!   warn, `given_up` at error.
//!
//! - a publish of a step's committed events given up (the owner's ruling,
//!   2026-12-13): tried again as the kernel retries a step, it failed at
//!   its last attempt too ([`crate::Publishes`]). The commit stands and
//!   nothing is dead-lettered, so it is logged at error under [`PUBLISH`],
//!   once, naming the stream, the first and last sequence not published
//!   ([`FIRST`], [`LAST`]), the attempts, the first included
//!   ([`ATTEMPTS`]), and the broker's error: its code ([`REASON`]) and its
//!   code and args ([`ERROR`]). The kernel's metrics count it too
//!   (`angzarr_ports::metrics::Metrics::publish_failed`).
//!
//! - damage found in the store while running (decision 14.164): the alert,
//!   at error under [`STORE`], naming the store's failure: its code
//!   ([`REASON`]) and its code and args ([`ERROR`]). The runtime's
//!   readiness reports STORE_DAMAGED beside it (`crate::Observed`).
//!
//! - a snapshot too large for the store, left out of the write of its events
//!   (ruling 271): at warn under [`STORE`], naming the stream ([`STREAM`]) and
//!   the store's refusal: its code ([`REASON`]) and its code and args
//!   ([`ERROR`]).
//!
//! - a snapshot that could not be read, its bytes damaged or its state one
//!   that the aggregate refuses, so that the stream is read from its events
//!   (AGG-STATE-002): at warn under [`STORE`], naming the stream ([`STREAM`])
//!   and why: the code ([`REASON`]) and its code and args ([`ERROR`]). One of
//!   another rules version or state type is not used either, and is not told.
//!
//! - what an event handler tells of an event that failed
//!   (`angzarr_bus::Report`), whatever the host's report callback does with
//!   it: under [`BUS`], naming the handler ([`SUBSCRIPTION`]), the failure's
//!   code ([`REASON`]) and its code and args ([`ERROR`]), the stream
//!   ([`STREAM`]), the sequence ([`SEQUENCE`], when it has one) and what
//!   became of it ([`OUTCOME`]: `tried`, one try of it failed, at warn;
//!   `dead_lettered`, its tries over and its letter kept, at error; `held`,
//!   what the handler needs is away and it is handed again after its retry
//!   delay, at warn for the few quick tries and at error from then on).
//!
//! - an event handler suspended for the streams it stopped at
//!   (`angzarr_bus::Report::Suspended`), whatever the host's report callback
//!   does with it: at error under [`BUS`], naming the handler
//!   ([`SUBSCRIPTION`]) and the store, by the host's name for it
//!   ([`STORE_NAME`]). It is handed nothing there until an operator resumes it.
//!
//! - an operator's act, a catch-up, dead letters put back or a
//!   stream's delete, once it has ended
//!   (MANAGE-ANSWER-001),
//!   done or not: one line, at info under [`ACTS`], naming the act ([`ACT`]),
//!   what it was asked for ([`ASKED`]) and what it came to ([`OUTCOME`]): how
//!   many ended how, `not_done` those its caller left undone, `none` where
//!   there was nothing to do; or the code it failed with. Who asked is the
//!   host's to log.
//!
//! - a host's child that breaks the child protocol once it is up (its
//!   health answers a named status NOT_FOUND or UNIMPLEMENTED; decision
//!   14.164): at error under [`CHILD`], naming the component
//!   ([`COMPONENT`]) and the failure: its code ([`REASON`]) and its code
//!   and args ([`ERROR`]). The host stops it and launches none.
//!
//! - a copy of a host's child's output into the host's writer that
//!   failed (decision 14.164's child supervision): the copy ends, closing
//!   the child's pipe, so its next write may end it. At error under
//!   [`CHILD`], naming the component ([`COMPONENT`]), the stream
//!   ([`OUTPUT`]: `stdout` or `stderr`) and the writer's text
//!   (`ext_err_txt`).
//!
//! - a host's child whose kill, the last step of its stop, failed (an
//!   orphan may be left holding its socket): its stop still ends
//!   `Killed`. At error under [`CHILD`], naming the component
//!   ([`COMPONENT`]) and the kill's text (`ext_err_txt`).
//!
//! Each event's fields are named by the constants here, so a subscriber
//! reads them by name.

use angzarr_bus::{Failed, Outcome};
use angzarr_ports::StoreError;
use angzarr_proto::v1::{AngzarrReason, Cover, EventRef};
use coded_diagnostic::Diagnostic;

use super::check::{Arm, Identified, Input};
use super::error::{cover_text, crashed, Failure, KernelError};
use super::payload::type_name;
use super::route::is_handler_fault;

/// The target of an aggregate's handler that failed for good or crashed.
pub const HANDLER: &str = "angzarr_embedded::handler";
/// The target of a conflict mode's acceptance.
pub const CONFLICT: &str = "angzarr_embedded::conflict";
/// The target of a fact not recorded.
pub const FACT: &str = "angzarr_embedded::fact";
/// The target of an event handler's command that nobody took.
pub const COMMAND: &str = "angzarr_embedded::command";
/// The target of an upcaster sidecar's description refused.
pub const UPCASTER: &str = "angzarr_embedded::upcaster";
/// The target of a store write refused for contention.
pub const CONTENTION: &str = "angzarr_embedded::contention";
/// The target of a publish of committed events given up.
pub const PUBLISH: &str = "angzarr_embedded::publish";
/// The target of damage found in the store while running, and of a snapshot
/// that it does not take.
pub const STORE: &str = "angzarr_embedded::store";
/// The target of what an event handler tells: of an event that failed, and that
/// it is suspended.
pub const BUS: &str = "angzarr_embedded::bus";
/// The target of an operator's act.
pub const ACTS: &str = "angzarr_embedded::acts";
/// The target of a host's child that breaks the child protocol.
pub const CHILD: &str = "angzarr_embedded::child";
/// The event handler that tells of it, by name.
pub const SUBSCRIPTION: &str = "subscription";
/// The field naming the store a handler is suspended in, as the host names it.
pub const STORE_NAME: &str = "store";

/// The field naming an operator's act: [`CATCH_UP`], [`PUT_BACK`],
/// [`DELETE_STREAM`], [`RESUME`].
pub const ACT: &str = "act";
/// The field naming what an act was asked for.
pub const ASKED: &str = "asked";
/// A handler's catch-up, asked for ([`Kernel::catch_up`](crate::Kernel::catch_up)).
pub const CATCH_UP: &str = "catch_up";
/// Dead letters put back ([`Kernel::put_back`](crate::Kernel::put_back)).
pub const PUT_BACK: &str = "put_back";
/// A stream deleted ([`Kernel::delete_stream`](crate::Kernel::delete_stream)).
pub const DELETE_STREAM: &str = "delete_stream";
/// A suspension lifted ([`Kernel::resume`](crate::Kernel::resume)).
pub const RESUME: &str = "resume";

/// The field naming a stream: `aggregate/root`, `@edition` after it in an
/// edition.
pub const STREAM: &str = "stream";
/// The field naming a command's conflict mode.
pub const MODE: &str = "mode";
/// The field naming a stale command's expected sequence, or what a refused
/// write expected.
pub const EXPECTED: &str = "expected";
/// The field naming the stream's head the command was accepted at.
pub const HEAD: &str = "head";
/// The field naming the commuting pairs matched: `window~answered`, each
/// pair once, `, ` between them.
pub const PAIRS: &str = "pairs";
/// The field naming an event's sequence in its stream.
pub const SEQUENCE: &str = "sequence";
/// The field naming a fact's full type name.
pub const FACT_TYPE: &str = "fact_type";
/// The field naming a command's full type name.
pub const COMMAND_TYPE: &str = "command_type";
/// The field naming a command's id.
pub const COMMAND_ID: &str = "command_id";
/// The field naming a fact's id.
pub const FACT_ID: &str = "fact_id";
/// The field naming a child's output stream: `stdout` or `stderr`.
pub const OUTPUT: &str = "output";
/// The field naming why: the failure's code.
pub const REASON: &str = "reason";
/// The field naming a component.
pub const COMPONENT: &str = "component";
/// The field naming an upcaster sidecar, as its coordinator configured it.
pub const SIDECAR: &str = "sidecar";
/// The field naming an aggregate.
pub const AGGREGATE: &str = "aggregate";
/// The field naming what the store held where a refused write expected
/// [`EXPECTED`]: the stream's length, the reader's position, or the
/// version of the reactor's state.
pub const ACTUAL: &str = "actual";
/// The field naming what became of a step whose write was refused
/// (`covered`, `rerun` or `given_up`), or of an event
/// its handler failed on (`tried`, `dead_lettered` or `held`).
pub const OUTCOME: &str = "outcome";
/// The field naming the first sequence of the events a publish given up
/// carried.
pub const FIRST: &str = "first";
/// The field naming the last sequence of the events a publish given up
/// carried.
pub const LAST: &str = "last";
/// The field naming how many times a publish was tried, the first
/// included.
pub const ATTEMPTS: &str = "attempts";
/// The field naming a failure whole: its code then its args, as its
/// `Display` writes them (`coded_diagnostic::display`).
pub const ERROR: &str = "error";

/// What became of a step whose write another write beat ([`contention`]).
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) enum Lost {
    /// Another instance did the step: this one's result is discarded
    /// (`covered`).
    Covered,
    /// The step runs again on the new head (`rerun`).
    Rerun,
    /// The step is given up at the race re-run cap (`given_up`).
    GivenUp,
}

impl Lost {
    /// The [`OUTCOME`] field's value.
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Lost::Covered => "covered",
            Lost::Rerun => "rerun",
            Lost::GivenUp => "given_up",
        }
    }
}

/// A stale COMMUTATIVE command on `stream`, expecting `expected`, accepted
/// at `head` because each of `pairs` (a window event's type and an
/// answered event's) is declared commuting.
pub(crate) fn commutative_accepted(
    stream: &Cover,
    expected: u64,
    head: u64,
    pairs: &[(String, String)],
) {
    let pairs: Vec<String> = pairs.iter().map(|(w, a)| format!("{w}~{a}")).collect();
    tracing::info!(
        target: CONFLICT,
        stream = %cover_text(stream),
        mode = "COMMUTATIVE",
        expected,
        head,
        pairs = %pairs.join(", "),
        "a stale command accepted at the head",
    );
}

/// `input`, whose caller waits, failed with `failure`, its tries over: a fact's
/// only record ([`fact_not_recorded`]), and the alert where its aggregate's
/// handler has a bug or crashed ([`HANDLER`]), but of one that a component sent:
/// its sender's letter is the alert.
pub(crate) fn input_failed<R>(input: &Identified, failure: &Failure<R>)
where
    Failure<R>: Diagnostic,
{
    if input.arm() == Arm::Fact {
        fact_not_recorded(input, failure);
    }
    let Failure::Kernel(error) = failure else {
        return;
    };
    if input.is_reaction() || !handlers_fault(error) {
        return;
    }
    tracing::error!(
        target: HANDLER,
        component = %input.aggregate(),
        stream = %cover_text(input.cover()),
        command_type = %type_name(&input.payload().type_url),
        command_id = %input.command_id(),
        reason = %error.code(),
        error = %error,
        "an aggregate's handler failed",
    );
}

/// Whether `error` is an aggregate's handler's bug, or a crash of it.
fn handlers_fault(error: &KernelError) -> bool {
    match error {
        KernelError::Router(coded) => crashed(error) || is_handler_fault(coded),
        KernelError::RulesVersionMismatch { .. } | KernelError::StateTypeMismatch { .. } => true,
        _ => false,
    }
}

/// `fact` not recorded, failing with `failure`.
pub(crate) fn fact_not_recorded(fact: &Identified, failure: &dyn Diagnostic) {
    tracing::warn!(
        target: FACT,
        stream = %cover_text(fact.cover()),
        fact_type = %type_name(&fact.payload().type_url),
        fact_id = %fact.command_id(),
        reason = %failure.code(),
        "a fact not recorded",
    );
}

/// `fact`, a refusal's compensation, that nobody will record: the stream of the
/// event that caused the refused command is, for `failure`, over.
pub(crate) fn compensation_not_recorded(fact: &Identified, failure: &dyn Diagnostic) {
    tracing::error!(
        target: FACT,
        stream = %cover_text(fact.cover()),
        fact_type = %type_name(&fact.payload().type_url),
        fact_id = %fact.command_id(),
        reason = %failure.code(),
        "a compensation to a stream that is over",
    );
}

/// `fact`, one that any aggregate may take, which `handler` sent for `event` to
/// an aggregate that does not, for `reason`: nobody records it, and its event
/// counts as handled.
pub(crate) fn fact_not_taken(
    (handler, event): (&str, &EventRef),
    fact: &Input,
    reason: AngzarrReason,
) {
    let of = |cover: Option<&Cover>| cover.map(cover_text).unwrap_or_default();
    let sequence = event.sequence.unwrap_or_default().sequence;
    let id = match fact {
        Input::Fact(book) => book.page.as_ref().and_then(|page| page.fact_id.as_ref()),
        Input::Command(_) => None,
    };
    tracing::error!(
        target: FACT,
        subscription = %handler,
        event = %format_args!("{}#{sequence}", of(event.stream.as_ref())),
        stream = %of(fact.cover()),
        fact_type = %type_name(fact.payload().map_or("", |fact| &fact.type_url)),
        fact_id = %id.map(ToString::to_string).unwrap_or_default(),
        reason = reason.as_str_name(),
        "a fact to an aggregate that does not take it",
    );
}

/// An event handler's `command` that nobody will take: its target, for
/// `failure`, is over.
pub(crate) fn command_not_taken(command: &Identified, failure: &dyn Diagnostic) {
    tracing::error!(
        target: COMMAND,
        stream = %cover_text(command.cover()),
        command_type = %type_name(&command.payload().type_url),
        command_id = %command.command_id(),
        reason = %failure.code(),
        "a command to a stream that is over",
    );
}

/// `delete`, an event handler's, that this build is not made to do.
pub(crate) fn delete_not_sent(delete: &Identified) {
    let reason = angzarr_proto::v1::AngzarrReason::PurgeNotEnabled.as_str_name();
    tracing::warn!(
        target: COMMAND,
        stream = %cover_text(delete.cover()),
        command_type = %type_name(&delete.payload().type_url),
        command_id = %delete.command_id(),
        reason,
        "a delete, in a build that deletes nothing",
    );
}

/// `sidecar`, the upcaster of `aggregate`, refused for `refusal`: its
/// description failed a check (decision 14.155), so it upcasts nothing until
/// one passes.
pub(crate) fn upcaster_refused(sidecar: &str, aggregate: &str, refusal: &dyn Diagnostic) {
    tracing::error!(
        target: UPCASTER,
        sidecar = %sidecar,
        aggregate = %aggregate,
        reason = %refusal.code(),
        "an upcaster sidecar's description refused",
    );
}

/// `stream`'s events from sequence `first` to `last`, committed and not
/// published: their publish given up after `attempts`, the first
/// included, the last failing with `failure`, the broker's error.
pub(crate) fn publish_given_up(
    stream: &Cover,
    (first, last): (u64, u64),
    attempts: u32,
    failure: &dyn Diagnostic,
) {
    tracing::error!(
        target: PUBLISH,
        stream = %cover_text(stream),
        first,
        last,
        attempts,
        reason = %failure.code(),
        error = %failure,
        "a publish of committed events given up",
    );
}

/// The snapshot due with `stream`'s events, which landed without it: the store
/// `refused` it for its size.
pub(crate) fn snapshot_left_out(stream: &Cover, refused: &StoreError) {
    tracing::warn!(
        target: STORE,
        stream = %cover_text(stream),
        reason = %refused.code(),
        error = %refused,
        "a snapshot too large for the store is left out",
    );
}

/// The stored snapshot of `stream` that could not be read, for `why`: the
/// stream is read from its events.
pub(crate) fn snapshot_unread(stream: &Cover, why: &dyn Diagnostic) {
    tracing::warn!(
        target: STORE,
        stream = %cover_text(stream),
        reason = %why.code(),
        error = %why,
        "a snapshot could not be read, and the events are read in its place",
    );
}

/// `component`'s write `refused` for contention (a [`StoreError::Conflict`],
/// a [`StoreError::PositionMoved`] or a [`StoreError::ReactorStateMoved`],
/// or a cascade that is one first; any other refusal logs nothing), its step
/// come to `lost`: at error when given up, at warn otherwise.
pub(crate) fn contention(component: &str, refused: &StoreError, lost: Lost) {
    let (stream, expected, actual) = match refused.first() {
        StoreError::Conflict {
            stream,
            expected,
            actual,
        }
        | StoreError::PositionMoved {
            stream,
            expected,
            actual,
            ..
        }
        | StoreError::ReactorStateMoved {
            stream,
            expected,
            actual,
            ..
        } => (cover_text(stream), *expected, *actual),
        _ => return,
    };
    if lost == Lost::GivenUp {
        tracing::error!(
            target: CONTENTION,
            component = %component,
            stream = %stream,
            expected,
            actual,
            reason = %refused.code(),
            outcome = lost.as_str(),
            "a store write refused for contention",
        );
        return;
    }
    tracing::warn!(
        target: CONTENTION,
        component = %component,
        stream = %stream,
        expected,
        actual,
        reason = %refused.code(),
        outcome = lost.as_str(),
        "a store write refused for contention",
    );
}

/// An operator's act, told under [`ACTS`] once it has ended, however it does:
/// its caller's leaving, which drops it, is an end too.
pub(crate) struct Act {
    act: &'static str,
    asked: String,
    /// How many were to be done and are not.
    left: usize,
    /// How many ended how, in the order each way was first met.
    ended: Vec<(&'static str, usize)>,
    failed: Option<String>,
    told: bool,
}

impl Act {
    /// `act`, asked for `asked`.
    pub(crate) fn asked(act: &'static str, asked: String) -> Act {
        Act {
            act,
            asked,
            left: 0,
            ended: Vec::new(),
            failed: None,
            told: false,
        }
    }

    /// It has `many` to do.
    pub(crate) fn of(&mut self, many: usize) {
        self.left = many;
    }

    /// One of them ended `how`.
    pub(crate) fn one(&mut self, how: &'static str) {
        self.left = self.left.saturating_sub(1);
        match self.ended.iter_mut().find(|(ended, _)| *ended == how) {
            Some((_, many)) => *many += 1,
            None => self.ended.push((how, 1)),
        }
    }

    /// It ended with the error of the code `code`.
    pub(crate) fn failed(&mut self, code: &str) {
        self.failed = Some(code.to_string());
        self.end();
    }

    /// It has ended: told, unless it was.
    pub(crate) fn end(&mut self) {
        if std::mem::replace(&mut self.told, true) {
            return;
        }
        tracing::info!(
            target: ACTS,
            act = self.act,
            asked = %self.asked,
            outcome = %self.outcome(),
            "an operator's act",
        );
    }

    fn outcome(&self) -> String {
        let left = (self.left > 0).then_some(("not_done", self.left));
        let ended = self.ended.iter().copied().chain(left);
        let ended = ended.map(|(how, many)| format!("{how}: {many}"));
        let all: Vec<String> = self.failed.clone().into_iter().chain(ended).collect();
        match all.is_empty() {
            true => "none".to_string(),
            false => all.join(", "),
        }
    }
}

impl Drop for Act {
    fn drop(&mut self) {
        self.end();
    }
}

/// The alert for damage found in the store while running (decision
/// 14.164): `failure`, the store's, at error under [`STORE`].
pub fn store_damaged(failure: &StoreError) {
    tracing::error!(
        target: STORE,
        reason = %failure.code(),
        error = %failure,
        "the store is damaged",
    );
}

/// A host's child of `component` that breaks the child protocol once it is
/// up (decision 14.164), `failure` the host's, at error under [`CHILD`]:
/// it is stopped, and none launched again.
pub fn child_not_serving(component: &str, failure: &dyn Diagnostic) {
    tracing::error!(
        target: CHILD,
        component = %component,
        reason = %failure.code(),
        error = %failure,
        "a child's health does not serve its named statuses: it is stopped, and none launched",
    );
}

/// A host's child of `component` launched again (once its first came up)
/// that did not come up or was refused, `failure` the host's, the
/// `failed`th in a row, at error under [`CHILD`]: it is stopped, and
/// another launched after the restart backoff's delay.
pub fn child_relaunch_failed(component: &str, failed: u32, failure: &dyn Diagnostic) {
    tracing::error!(
        target: CHILD,
        component = %component,
        failed_in_a_row = failed,
        reason = %failure.code(),
        error = %failure,
        "a child launched again did not come up: it is stopped, and another launched after the restart backoff",
    );
}

/// `failed`, an event a handler failed on, under [`BUS`]: at error, an alert,
/// when it was dead-lettered, or is held and its quick tries are spent; at warn
/// otherwise.
pub fn item_failed(failed: &Failed) {
    let (outcome, level) = match failed.outcome {
        Outcome::Tried => ("tried", tracing::Level::WARN),
        Outcome::Held { alert: false } => ("held", tracing::Level::WARN),
        Outcome::Held { alert: true } => ("held", tracing::Level::ERROR),
        Outcome::DeadLettered => ("dead_lettered", tracing::Level::ERROR),
    };
    let stream = cover_text(&failed.stream);
    let sequence = failed.sequence.map(|n| n.to_string()).unwrap_or_default();
    if level == tracing::Level::ERROR {
        tracing::error!(
            target: BUS,
            subscription = %failed.subscription,
            stream = %stream,
            sequence = %sequence,
            outcome,
            reason = %failed.cause.code(),
            error = %failed.cause,
            "an event failed at its handler",
        );
        return;
    }
    tracing::warn!(
        target: BUS,
        subscription = %failed.subscription,
        stream = %stream,
        sequence = %sequence,
        outcome,
        reason = %failed.cause.code(),
        error = %failed.cause,
        "an event failed at its handler",
    );
}

/// Event handler `name` suspended for the streams it stopped at in the store the
/// host names `store`, at error under [`BUS`]: an alert.
pub fn handler_suspended(store: &str, name: &str) {
    tracing::error!(
        target: BUS,
        store = %store,
        subscription = %name,
        "a handler failed on too many streams: it is suspended until an operator resumes it",
    );
}

/// A copy of the `output` (`stdout` or `stderr`) of the host's child of
/// `component` that failed, the writer's text `ext_err_txt`, at error under
/// [`CHILD`]: the copy ends, closing the child's pipe.
pub fn child_output_failed(component: &str, output: &str, ext_err_txt: &str) {
    tracing::error!(
        target: CHILD,
        component = %component,
        output = %output,
        ext_err_txt = %ext_err_txt,
        "a copy of a child's output failed: the child's pipe is closed",
    );
}

/// The kill of the host's child of `component` that failed, the kill's
/// text `ext_err_txt`, at error under [`CHILD`]: the stop ends `Killed`,
/// and the child may be left running.
pub fn child_kill_failed(component: &str, ext_err_txt: &str) {
    tracing::error!(
        target: CHILD,
        component = %component,
        ext_err_txt = %ext_err_txt,
        "a child's kill failed: it may be left running",
    );
}

//! The kernel's log seam: what it accepts, or fails without a dead letter,
//! as a `tracing` event, for whatever subscriber the application installs
//! (none, no output). A dead letter is its own record (the dead letter
//! log); these are the outcomes nothing else records:
//!
//! - a stale COMMUTATIVE command accepted at the head (conflict-modes
//!   review f5): recorded in traces and logs only, never on its events,
//!   under [`CONFLICT`], naming the mode, the expected sequence, the head
//!   and the pairs matched;
//! - a fact not recorded (decision 14.120; one is parked only at its retry
//!   cap, for its destination's own bug, decision 14.147),
//!   under [`FACT`], at each failure, naming its stream, its type, its
//!   `fact_id` and the reason: a client's fact its sender retries, a
//!   policy's fact held and sent again, and one refused because its
//!   edition ended, skipped (the owner's ruling Q4).
//!
//! - an event a process manager skipped for want of an instance (the
//!   owner's ruling Q2, 2026-12-09): never dead-lettered, logged at debug
//!   under [`PROCESS_MANAGER`] with the reason
//!   `ANGZARR_REASON_PM_NO_INSTANCE`, naming the process manager, the
//!   instance's stream and the event's type.
//!
//! - an upcaster sidecar's description refused (decision 14.155): a
//!   readiness refusal, logged at error under [`UPCASTER`], naming the
//!   sidecar, its aggregate and the reason; the sidecar counts as
//!   unreachable until a description passes.
//!
//! - a store write refused for contention: another write moved the
//!   stream's length ([`StoreError::Conflict`]) or the reader's position
//!   ([`StoreError::PositionMoved`]) between the step's read and its write,
//!   as when two processes run the same component on one store. Logged
//!   under [`CONTENTION`] at each refusal, naming the component that lost,
//!   the stream, the sequence it expected, the one the store holds, the
//!   refusal's code and what became of the step (`covered`: another
//!   instance did it and this one's result is discarded; `answered`: handed
//!   to the step's caller, which runs it again under the race re-run cap
//!   or answers it; `rerun`: run again on the new head; `given_up`: at the
//!   race re-run cap): at warn, `given_up` at error.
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
//! - an event handler halted by its failure setting (decision 14.163):
//!   under HALT at its first failure that holds a stream, under PARK at a
//!   failure that would park a stream past its park bound. Its letter is
//!   the failure's record; the halt is logged at error under [`HANDLER`],
//!   naming the handler, the park bound ([`PARK_BOUND`]) and the streams
//!   it has parked ([`PARKED`]).
//!
//! - damage found in the store while running (decision 14.164): the alert,
//!   at error under [`STORE`], naming the store's failure: its code
//!   ([`REASON`]) and its code and args ([`ERROR`]). The runtime's
//!   readiness reports STORE_DAMAGED beside it (`crate::Observed`).
//!
//! - a bus serve that ended on a failure (decision 14.164): at error under
//!   [`SERVE`], naming the subscriptions it served ([`SUBSCRIPTION`]) and
//!   the failure: its code ([`REASON`]) and its code and args ([`ERROR`]).
//!   It rejoins by itself; the failure is never discarded.
//!
//! - what a bus serve or drive reports of an item that failed, or of a
//!   subscription it could not start (`angzarr_bus::Report`), whatever the
//!   host's report callback does with it: under [`BUS`], naming the
//!   subscription ([`SUBSCRIPTION`]) and the failure: its code
//!   ([`REASON`]) and its code and args ([`ERROR`]). An item failed names
//!   its stream ([`STREAM`]), its sequence ([`SEQUENCE`], when it has one)
//!   and what became of it ([`OUTCOME`]: `held`, handed again after its
//!   retry delay, and `passed`, its position past it, not handed again,
//!   at warn (its failure dead-lettered, or a policy's or process
//!   manager's output owed in the outbox, logged under [`RELAY`]);
//!   `dead_lettered`, dead-lettered with its stream held, at error). A
//!   subscription not started (its marks unread, or its restart cursor
//!   one the change feed no longer keeps, its start's catch-up skipped)
//!   is at error: its handler's chain waits on it.
//!
//! - a sequencing anomaly a bus serve or drive reports
//!   (`angzarr_bus::Anomaly`; decision 14.172 as amended): a mark its
//!   handler's commit did not move past an event it answered handled, a
//!   mark read behind where the bus recorded it, or one past its stream's
//!   head. At error under [`SEQUENCING`], whatever the host's report
//!   callback does with it, naming the subscription ([`SUBSCRIPTION`]),
//!   the stream ([`STREAM`]) and the anomaly: its code ([`REASON`]) and
//!   its code and args ([`ERROR`]).
//!
//! - a write the medium refused, kept for its retry (decision 14.164),
//!   that its retry abandoned: the store refused it for good (neither
//!   unavailable, lost nor damaged). Its caller was answered at its first
//!   failure; at warn under [`RETENTION`], naming the store's failure:
//!   its code ([`REASON`]) and its code and args ([`ERROR`]).
//!
//! - a snapshot write the store refused: a snapshot is a cache, so the
//!   step stands, but a refusal that recurs makes every load replay the
//!   stream's whole history. At warn under [`SNAPSHOT`], naming the
//!   stream ([`STREAM`]) and the store's failure: its code ([`REASON`])
//!   and its code and args ([`ERROR`]).
//!
//! - a relayed step's own failure (not the store's, nor an upcaster
//!   unreached, which are answered): opening a subscription, as each
//!   serve and each drive does, relays what its policy or process manager
//!   left owed in the outbox, and a step's own failure is answered `Ok`,
//!   dead-lettered or left owed again. At warn under [`RELAY`], naming the
//!   owner ([`COMPONENT`]) and the failure: its code ([`REASON`]) and its
//!   code and args ([`ERROR`]).
//!
//! - an output left owed in the outbox (never dead-lettered): a policy's
//!   or a process manager's output whose step failed past the kernel's
//!   retries and is held to send again (a fact not recorded, a failure
//!   the kernel would run again), or one owed behind an earlier owed
//!   output to the same target, unsent. It holds only its target: its
//!   owner's later outputs to that target wait behind it, its source
//!   stream and its other targets go on. It is resent at its owner's next
//!   step, first, when its subscription is next opened, and at each
//!   resend its host drives on its own clock. At warn under
//!   [`RELAY`], naming the owner ([`COMPONENT`]), the target ([`STREAM`])
//!   and, for a failed one, its code ([`REASON`]) and its code and args
//!   ([`ERROR`]).
//!
//! - a self-positioned projector's letters a crash left unsettled (a
//!   replay it applied, its record lost; decision 14.172) that a
//!   readiness read could not settle: the store failed, or the projector
//!   could not say where it is. The letters stay, settled at the next
//!   ask. At warn under [`LETTER`], naming the projector ([`COMPONENT`])
//!   and the failure's code ([`REASON`]).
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
//! - a dead letter the store refused to keep where no caller is left to
//!   answer the refusal (a self-positioned projector's, decision 14.172:
//!   its position is its own, already past the event, so the letter is
//!   the event's one record): at error under [`LETTER`], naming the
//!   component ([`COMPONENT`]), the stream ([`STREAM`]), the letter's
//!   place ([`SEQUENCE`], or the command's id under `command_id`) and the
//!   store's failure: its code ([`REASON`]) and its code and args
//!   ([`ERROR`]). The host's dead-letter log, when it has one, has the
//!   letter too.
//!
//! - a host's child whose kill, the last step of its stop, failed (an
//!   orphan may be left holding its socket): its stop still ends
//!   `Killed`. At error under [`CHILD`], naming the component
//!   ([`COMPONENT`]) and the kill's text (`ext_err_txt`).
//!
//! Each event's fields are named by the constants here, so a subscriber
//! reads them by name.

use angzarr_bus::{Anomaly, Failed, Outcome, Unstarted};
use angzarr_ports::StoreError;
use angzarr_proto::v1::Cover;
use coded_diagnostic::Diagnostic;

use super::check::Identified;
use super::error::cover_text;
use super::payload::type_name;

/// The target of a conflict mode's acceptance.
pub const CONFLICT: &str = "angzarr_embedded::conflict";
/// The target of a fact not recorded.
pub const FACT: &str = "angzarr_embedded::fact";
/// The target of an event a process manager skipped.
pub const PROCESS_MANAGER: &str = "angzarr_embedded::process_manager";
/// The target of an upcaster sidecar's description refused.
pub const UPCASTER: &str = "angzarr_embedded::upcaster";
/// The target of a store write refused for contention.
pub const CONTENTION: &str = "angzarr_embedded::contention";
/// The target of a publish of committed events given up.
pub const PUBLISH: &str = "angzarr_embedded::publish";
/// The target of damage found in the store while running.
pub const STORE: &str = "angzarr_embedded::store";
/// The target of a bus serve that ended on a failure.
pub const SERVE: &str = "angzarr_embedded::serve";
/// The target of what a bus reports of an item that failed, or of a
/// subscription it could not start.
pub const BUS: &str = "angzarr_embedded::bus";
/// The target of a sequencing anomaly a bus reports.
pub const SEQUENCING: &str = "angzarr_embedded::sequencing";
/// The target of a kept write its retry abandoned.
pub const RETENTION: &str = "angzarr_embedded::retention";
/// The target of a snapshot write the store refused.
pub const SNAPSHOT: &str = "angzarr_embedded::snapshot";
/// The target of a relayed owed step's own failure.
pub const RELAY: &str = "angzarr_embedded::relay";
/// The target of a dead letter the store refused to keep, with no
/// caller to answer it.
pub const LETTER: &str = "angzarr_embedded::letter";
/// The target of a host's child that breaks the child protocol.
pub const CHILD: &str = "angzarr_embedded::child";
/// The subscriptions a serve that failed served, a [`SERVE`] field.
pub const SUBSCRIPTION: &str = "subscription";
/// The target of an event handler's halt.
pub const HANDLER: &str = "angzarr_embedded::handler";
/// A halted handler's park bound.
pub const PARK_BOUND: &str = "park_bound";
/// How many streams a halted handler has parked.
pub const PARKED: &str = "parked";

/// The field naming a stream: `aggregate/root`, `@edition` after it in an
/// edition.
pub const STREAM: &str = "stream";
/// The field naming a command's conflict mode.
pub const MODE: &str = "mode";
/// The field naming a stale command's expected sequence.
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
/// The field naming a fact's id.
pub const FACT_ID: &str = "fact_id";
/// The field naming a child's output stream: `stdout` or `stderr`.
pub const OUTPUT: &str = "output";
/// The field naming why: the failure's code.
pub const REASON: &str = "reason";
/// The field naming a process manager.
pub const COMPONENT: &str = "component";
/// The field naming an event's full type name.
pub const EVENT_TYPE: &str = "event_type";
/// The field naming an upcaster sidecar, as its coordinator configured it.
pub const SIDECAR: &str = "sidecar";
/// The field naming an aggregate.
pub const AGGREGATE: &str = "aggregate";
/// The field naming what the store held where a refused write expected
/// [`EXPECTED`]: the stream's length, or the reader's position.
pub const ACTUAL: &str = "actual";
/// The field naming what became of a step whose write was refused
/// (`covered`, `answered`, `rerun` or `given_up`), or of an item a bus
/// reports failed (`held`, `passed` or `dead_lettered`).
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
    /// The refusal is handed to the step's caller, which re-reads and runs
    /// the step again under the race re-run cap, or answers it
    /// (`answered`).
    Answered,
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
            Lost::Answered => "answered",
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

/// `handler` halted by its failure setting, `parked` streams parked
/// against its park bound `bound`.
pub(crate) fn halted(handler: &str, bound: u32, parked: usize) {
    tracing::error!(
        target: HANDLER,
        component = %handler,
        park_bound = bound,
        parked = parked,
        "an event handler halted by its failure setting",
    );
}

/// `handler`'s letters a crash left unsettled (a replay it applied, its
/// record lost) not settled now, failing with `failure`: they stay as
/// they are, settled at the next ask.
pub(crate) fn replays_unsettled(handler: &str, failure: &dyn Diagnostic) {
    tracing::warn!(
        target: LETTER,
        component = %handler,
        reason = %failure.code(),
        "a replay a crash interrupted not settled",
    );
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

/// An event of `event_type` that `process_manager` skipped: the instance
/// `stream` its correlation names has no event, and the type may not
/// start one.
pub(crate) fn pm_no_instance(process_manager: &str, stream: &Cover, event_type: &str) {
    tracing::debug!(
        target: PROCESS_MANAGER,
        component = %process_manager,
        stream = %cover_text(stream),
        event_type = %event_type,
        reason = "ANGZARR_REASON_PM_NO_INSTANCE",
        "an event skipped for want of an instance",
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

/// `component`'s write `refused` for contention (a [`StoreError::Conflict`]
/// or a [`StoreError::PositionMoved`], or a cascade that is one first; any
/// other refusal logs nothing), its step come to `lost`: at error when
/// given up, at warn otherwise.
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

/// A bus serve of `subscriptions` that ended on `failure` (decision
/// 14.164), at error under [`SERVE`]: it rejoins by itself.
pub fn serve_failed(subscriptions: &str, failure: &dyn Diagnostic) {
    tracing::error!(
        target: SERVE,
        subscription = %subscriptions,
        reason = %failure.code(),
        error = %failure,
        "a bus serve ended on a failure, and rejoins",
    );
}

/// `failed`, an item a bus reported failed, under [`BUS`]: at error when
/// it was dead-lettered with its stream held, at warn otherwise.
pub fn item_failed(failed: &Failed) {
    let (outcome, level) = match failed.outcome {
        Outcome::Held => ("held", tracing::Level::WARN),
        Outcome::Passed => ("passed", tracing::Level::WARN),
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
            "a bus item failed",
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
        "a bus item failed",
    );
}

/// `unstarted`, a subscription a bus reported it could not start, at
/// error under [`BUS`]: the bus goes on trying.
pub fn unstarted(unstarted: &Unstarted) {
    let subscription = match unstarted {
        Unstarted::MarksUnread { subscription, .. }
        | Unstarted::CursorOverflowed { subscription } => subscription,
    };
    tracing::error!(
        target: BUS,
        subscription = %subscription,
        reason = %unstarted.code(),
        error = %unstarted,
        "a bus subscription not started",
    );
}

/// `anomaly`, a sequencing anomaly a bus reported, at error under
/// [`SEQUENCING`]: a position that cannot be trusted, never absorbed.
pub fn anomaly(anomaly: &Anomaly) {
    tracing::error!(
        target: SEQUENCING,
        subscription = %anomaly.subscription,
        stream = %cover_text(&anomaly.stream),
        reason = %anomaly.code(),
        error = %anomaly,
        "a bus sequencing anomaly",
    );
}

/// A relayed step of `owner`'s owed output that failed, `failure`, at
/// warn under [`RELAY`]: on its own, answered `Ok`, dead-lettered or left
/// owed again; or, in the host's resend
/// ([`crate::Kernel::resend_owed`]), whatever failed (the store's too),
/// what it owes left owed.
pub(crate) fn relay_failed(owner: &str, failure: &dyn Diagnostic) {
    tracing::warn!(
        target: RELAY,
        component = %owner,
        reason = %failure.code(),
        error = %failure,
        "a relayed step of owed output failed",
    );
}

/// An output of `owner`'s to `target` left owed in the outbox, until it is
/// resent, at warn under [`RELAY`]: its step's `failure` (the kernel ran
/// it to its retries and holds it to send again), or none for one owed
/// behind an earlier output to the same target, unsent. It is not
/// dead-lettered: it is resent at `owner`'s next step, before anything of
/// that step's, when its subscription is next opened (a serve's
/// start, each drive), and at each resend the host drives
/// ([`crate::Kernel::resend_owed`]).
pub(crate) fn output_owed(owner: &str, target: &Cover, failure: Option<&dyn Diagnostic>) {
    let target = cover_text(target);
    match failure {
        Some(failure) => tracing::warn!(
            target: RELAY,
            component = %owner,
            stream = %target,
            reason = %failure.code(),
            error = %failure,
            "an output owed until it is resent",
        ),
        None => tracing::warn!(
            target: RELAY,
            component = %owner,
            stream = %target,
            "an output owed behind an earlier owed output to its target",
        ),
    }
}

/// A snapshot of `stream` the store refused to write, `refused`, at warn
/// under [`SNAPSHOT`]: the step stands, and the next load replays from
/// the snapshot it finds.
pub(crate) fn snapshot_refused(stream: &Cover, refused: &StoreError) {
    tracing::warn!(
        target: SNAPSHOT,
        stream = %cover_text(stream),
        reason = %refused.code(),
        error = %refused,
        "a snapshot write refused by the store",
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

/// A kept write its retry abandoned, the store refusing it with `refused`,
/// at warn under [`RETENTION`].
pub(crate) fn kept_write_abandoned(refused: &StoreError) {
    tracing::warn!(
        target: RETENTION,
        reason = %refused.code(),
        error = %refused,
        "a kept write abandoned: the store refused its retry",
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

/// `letter`, a dead letter the store refused to keep with `refused`, at
/// error under [`LETTER`]: no caller is left to answer the refusal.
pub(crate) fn letter_not_kept(letter: &angzarr_ports::DeadLetter, refused: &StoreError) {
    let (sequence, command_id) = match letter.at {
        angzarr_ports::DeadLetterAt::Sequence(at) => (at.to_string(), String::new()),
        angzarr_ports::DeadLetterAt::Command(id) => (String::new(), id.to_string()),
    };
    tracing::error!(
        target: LETTER,
        component = %letter.letter.source_component,
        stream = %cover_text(&letter.stream),
        sequence = %sequence,
        command_id = %command_id,
        reason = %refused.code(),
        error = %refused,
        "a dead letter the store refused to keep",
    );
}

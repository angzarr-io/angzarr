//! The kernel's log seam: what it accepts, or fails with nobody to be
//! answered, as a `tracing` event, for whatever subscriber the application
//! installs (none, no output). An alert is an event at error:
//!
//! - what became of each command and fact that arrived (AGG-RECORD-002): one
//!   line for each arrival, under [`COMMAND`] or [`FACT`], naming the stream,
//!   the message's type and its id, and saying what became of it ([`OUTCOME`]:
//!   `accepted`, `repeated`, `refused`, `sequence_error` or `failed`; or
//!   `unanswered`, its caller gone first). One that was taken names the first
//!   and the last sequence recorded ([`FIRST`], [`LAST`]; neither, nothing was);
//!   one that was not, why ([`REASON`]): a refusal's type, and nothing else of
//!   it, or a failure's code, with its code and args ([`ERROR`]). A malformed one
//!   is `failed`, and names what could be read. A command that the kernel shapes
//!   and sends again ([`Kernel::handle_shaped`](crate::Kernel::handle_shaped)) is
//!   one arrival.
//!
//!   Nothing out of a payload is named: of an error's args, here and wherever an
//!   event handler's failure or a snapshot is told of, the key that a root field
//!   holds and an enum's unknown number are left out. Every other stands as it is,
//!   another party's text (`ext_err_txt`) word for word, and so does what a client
//!   named: a type, an aggregate, an edition, a handler.
//!
//!   No line of the log is part of a step of a trace ([`crate::trace_steps`]): a text
//!   that quotes a message may be in the log, which stays with the application, and not
//!   in a trace, which goes to a tracing system (MANAGE-TRACE-003). The two are joined
//!   by the ids that both name.
//!
//!   No line is left by a message that never reaches the kernel: one refused at
//!   the edge (not exposed, not decoded, no longer taken in), and one whose store
//!   could not be opened.
//!
//!   A failure, or one unanswered, is at warn, any other at info, and these are
//!   alerts:
//!
//!   - an aggregate's handler that failed for good or crashed, the call's tries
//!     over (C-1714), or a rule of its upcaster that failed (C-1003): the line is under [`HANDLER`] then, and names the
//!     aggregate ([`COMPONENT`]). Not one that a component sent: its sender's
//!     dead letter is the alert. Nor a message that does not decode: its sender is
//!     told, whose mistake it is.
//!   - an event handler's command to its event's own stream, deleted meanwhile, and a
//!     refusal's compensation there: what it was to undo stands (policies.md §4), and
//!     no dead letter is kept of an event that is deleted. A message to any other
//!     stream that is over is told of by its event's dead letter (BUS-STUCK-008).
//!
//!   A message for an aggregate that runs elsewhere, once answered there, is
//!   told of by the coordinator that it arrived at, and here only where it
//!   failed.
//!
//! - a stale COMMUTATIVE command accepted at the head (conflict-modes
//!   review f5): recorded in traces and logs only, never on its events,
//!   under [`CONFLICT`], naming the mode, the expected sequence, the head
//!   and the pairs matched.
//!
//! - an event handler's fact that any aggregate may take, and that the one it
//!   was sent to does not, or that is sent to one that runs nowhere (C-2146):
//!   nobody records it, and its event is handled all the same, so it is told at
//!   error under [`FACT`], once its event is handled and in this one line,
//!   naming the handler ([`SUBSCRIPTION`]), the event it was sent for (`event`:
//!   its stream, `#` and its sequence), the stream, the fact's type, its
//!   `fact_id` and the reason.
//!
//! - an ingester's fact lost for good, its only copy, a dead letter, thrown out: at warn under
//!   [`FACT`], beside the act's own line, `lost`, naming the act ([`ACT`]), the ingester
//!   ([`COMPONENT`]), the feed ([`FEED`]), the stream, the fact's type and its `fact_id`.
//!
//! - an upcaster sidecar's description refused (decision 14.155): a
//!   readiness refusal, logged at error under [`UPCASTER`], naming the
//!   sidecar, what it upcasts for and the reason; the sidecar counts as
//!   unreachable until a description passes.
//!
//! - an upcaster sidecar that stays away once the few quick tries are spent: at
//!   error under [`UPCASTER`], once for one outage, naming the sidecar, what
//!   it upcasts for and why ([`REASON`], [`ERROR`]).
//!
//! - a store write refused for contention: another write moved the
//!   stream's length ([`StoreError::Conflict`]) or the reader's position
//!   ([`StoreError::PositionMoved`]) between the step's read and its
//!   write, as when two processes run the same component on one store.
//!   Logged under [`CONTENTION`] at each refusal, naming the component that
//!   lost, the stream, the sequence it expected,
//!   the one the store holds, the refusal's code and what became of the
//!   step (`covered`: another
//!   instance did it and this one's result is discarded; `rerun`: run again
//!   on what the store holds now; `given_up`: at the race re-run cap): at
//!   warn, `given_up` at error.
//!
//! - damage found in the store while running (decision 14.164): the alert,
//!   at error under [`STORE`], naming the store's failure: its code
//!   ([`REASON`]) and its code and args ([`ERROR`]). The runtime's
//!   readiness reports STORE_DAMAGED beside it (`crate::Observed`).
//!
//! - a store that cannot be written, at each write that its medium refuses, a
//!   test write too (STORE-FAIL-001); one that is lost, at each call that finds
//!   it so (STORE-FAIL-002); and a write that hangs past the wedge bound, once
//!   as it is found out (C-2268): the alert, at error under [`STORE`], naming the
//!   store, by the host's name for it ([`STORE_NAME`]), and its failure: its code
//!   ([`REASON`]) and its code and args ([`ERROR`]). It says who holds a store
//!   whose write hangs, and whether a restart is needed.
//!
//! - what waits for the handlers of a store, which their measures tell, could not be read
//!   (MANAGE-MEASURE-003): at warn under [`STORE`], once until a read has succeeded, naming
//!   the store, by the host's name for it ([`STORE_NAME`]), and its failure: its code
//!   ([`REASON`]) and its code and args ([`ERROR`]).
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
//!   another program version or state type is not used either, and is not told.
//!
//! - a program of business logic that ended with several events open
//!   (BUS-STUCK-007): the alert, once, at error under [`HANDLER`], naming whose
//!   program it is ([`COMPONENT`]), why ([`REASON`]) and the streams of all of them
//!   ([`STREAM`]).
//!
//! - what an event handler tells of an event that failed
//!   (`angzarr_bus::Report`), whatever the host's report callback does with
//!   it: under [`BUS`], naming the handler ([`SUBSCRIPTION`]), the failure's
//!   code ([`REASON`]) and its code and args ([`ERROR`]), the stream
//!   ([`STREAM`]), the sequence ([`SEQUENCE`], when it has one) and what
//!   became of it ([`OUTCOME`]: `tried`, one try of it failed, at warn;
//!   `dead_lettered`, its tries over and its dead letter kept, at error; `held`,
//!   what the handler needs is away and it is handed again after its retry
//!   delay, at warn for the few quick tries and at error from then on).
//!
//! - an event handler suspended for the streams it stopped at
//!   (`angzarr_bus::Report::Suspended`), whatever the host's report callback
//!   does with it: at error under [`BUS`], naming the handler
//!   ([`SUBSCRIPTION`]) and the store, by the host's name for it
//!   ([`STORE_NAME`]). It is handed nothing there until an operator resumes it.
//!
//! - a stop that ran out of time with events not handled, or not sent to the host's broker:
//!   at warn under [`BUS`], once, naming the store ([`STORE_NAME`]), on how many streams
//!   (`streams`, as far as this copy knew) and at which handlers (`handlers`). They are not
//!   lost: the next start goes on with them, or another copy that uses the same store, and
//!   any copy with what a broker brings.
//!
//! - the connection an event handler's events come over, down
//!   (`angzarr_bus::Report::Disconnected`): under [`BUS`], naming the handler
//!   ([`SUBSCRIPTION`]), the store ([`STORE_NAME`]) and why ([`REASON`], [`ERROR`]);
//!   at warn for the few quick tries to make it again, and at error from then on.
//!
//! - the facts that wait for an aggregate that the program does not have, nor knows to be
//!   elsewhere, or that takes them no more (angzarr-project's `ingesters.md` §5): at warn
//!   under [`BUS`], once at a start, naming the ingester ([`SUBSCRIPTION`]), the store
//!   ([`STORE_NAME`]), the aggregate (`aggregate`) and how many wait for it (`waiting`).
//!
//! - an event that raised an alert since what it needs was away, and waits no more
//!   (`angzarr_bus::Report::Released`; BUS-AWAY-002), whatever the host's report
//!   callback does with it: at info under [`BUS`], naming the handler
//!   ([`SUBSCRIPTION`]), the stream ([`STREAM`]), the sequence ([`SEQUENCE`]) and what
//!   became of it ([`OUTCOME`]: `released`).
//!
//! - a dead letter that the host's timer put back by its age
//!   ([`Kernel::put_back_by_age`](crate::Kernel::put_back_by_age)), once its event
//!   was handed out: at info under [`BUS`], naming the handler ([`SUBSCRIPTION`]),
//!   the stream ([`STREAM`]), the sequence ([`SEQUENCE`]) and what became of it
//!   ([`OUTCOME`]: `handled` or `failed_again`). One passed over, its handler
//!   suspended or not running, is not told: it comes due again and again.
//!
//! - an operator's act, a catch-up, dead letters put back, one thrown out or a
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
//! - a host's child launched, at info under [`CHILD`]; one that ended, at info too, with
//!   how ([`REASON`], a reason of `angzarr.component.lost`, or `stopped` where the host
//!   asked for it); and one that was unhealthy again after each restart its platform
//!   allows, once, at error, for none is launched again: each naming the component
//!   ([`COMPONENT`]).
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
//! - an application that has started, at info under [`RUNNING`], naming each port that it
//!   answers on (`listen`, `management_listen`), or saying that none is open.
//!
//! - environment variables that begin as angzarr's do and that name no setting: at warn
//!   under [`CONFIG`], in one line that has their names (`variables`), and not what they
//!   hold.
//!
//! Each event's fields are named by the constants here, so a subscriber
//! reads them by name.

use std::borrow::Cow;
use std::net::SocketAddr;

use angzarr_bus::{Failed, Outcome};
use angzarr_ports::trace::Traces;
use angzarr_ports::StoreError;
use angzarr_proto::v1::{fact_page, reason_args as args, AngzarrReason, Cover, EventRef, Uuid};
use angzarr_proto::Any;
use angzarr_router::error::{CodedError, PayloadKind};
use coded_diagnostic::{code, Arg, Diagnostic, Report};
use tracing::Span;

use super::answer::undeclared;
use super::catalog::Catalog;
use super::check::{Arm, Identified, Input};
use super::dead_letters::FactNamed;
use super::error::{cover_text, crashed, told_as, Failure, KernelError, UpcastError};
use super::handle::is_mismatch;
use super::payload::type_name;
use super::route::{is_handler_fault, Rejected};
use super::trace_steps;

/// The target of an aggregate's handler that failed for good or crashed: what
/// became of the message that it failed on.
pub const HANDLER: &str = "angzarr_embedded::handler";
/// The target of a conflict mode's acceptance.
pub const CONFLICT: &str = "angzarr_embedded::conflict";
/// The target of what became of a fact.
pub const FACT: &str = "angzarr_embedded::fact";
/// The target of what became of a command.
pub const COMMAND: &str = "angzarr_embedded::command";
/// The target of an upcaster sidecar's description refused.
pub const UPCASTER: &str = "angzarr_embedded::upcaster";
/// The target of a store write refused for contention.
pub const CONTENTION: &str = "angzarr_embedded::contention";
/// The target of damage found in the store while running, and of a snapshot
/// that it does not take.
pub const STORE: &str = "angzarr_embedded::store";
/// The target of what an event handler tells: of an event that failed or no longer
/// waits, that it is suspended, of a dead letter put back by its age, and of facts that
/// nobody takes.
pub const BUS: &str = "angzarr_embedded::bus";
/// The target of an operator's act.
pub const ACTS: &str = "angzarr_embedded::acts";
/// The target of a host's child that breaks the child protocol.
pub const CHILD: &str = "angzarr_embedded::child";
/// The target of an application's word that it runs.
pub const RUNNING: &str = "angzarr_embedded::running";
/// The target of what an application's settings were read from.
pub const CONFIG: &str = "angzarr_embedded::config";
/// The event handler that tells of it, by name.
pub const SUBSCRIPTION: &str = "subscription";
/// The field naming the store a handler is suspended in, as the host names it.
pub const STORE_NAME: &str = "store";

/// The field naming an operator's act: [`CATCH_UP`], [`PUT_BACK`], [`THROW_OUT`],
/// [`DELETE_STREAM`], [`END_STREAM`], [`RESUME`].
pub const ACT: &str = "act";
/// The field naming what an act was asked for.
pub const ASKED: &str = "asked";
/// A handler's catch-up, asked for ([`Kernel::catch_up`](crate::Kernel::catch_up)).
pub const CATCH_UP: &str = "catch_up";
/// Dead letters put back ([`Kernel::put_back`](crate::Kernel::put_back)).
pub const PUT_BACK: &str = "put_back";
/// A dead letter thrown out
/// ([`Kernel::discard_dead_letter`](crate::Kernel::discard_dead_letter)).
pub const THROW_OUT: &str = "throw_out";
/// A stream deleted ([`Kernel::delete_stream`](crate::Kernel::delete_stream)).
pub const DELETE_STREAM: &str = "delete_stream";
/// A stream ended ([`Kernel::end_stream`](crate::Kernel::end_stream)).
pub const END_STREAM: &str = "end_stream";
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
/// The field naming an ingester's feed; empty, of a source that keeps its own place.
pub const FEED: &str = "feed";
/// The field naming a command's full type name.
pub const COMMAND_TYPE: &str = "command_type";
/// The field naming a command's id.
pub const COMMAND_ID: &str = "command_id";
/// The field naming a fact's id.
pub const FACT_ID: &str = "fact_id";
/// The field naming a child's output stream: `stdout` or `stderr`.
pub const OUTPUT: &str = "output";
/// The field naming why: the failure's code, or a refusal's type.
pub const REASON: &str = "reason";
/// The field naming a component.
pub const COMPONENT: &str = "component";
/// The field naming an upcaster sidecar, as its coordinator configured it.
pub const SIDECAR: &str = "sidecar";
/// The field naming an aggregate.
pub const AGGREGATE: &str = "aggregate";
/// The field naming what the store held where a refused write expected
/// [`EXPECTED`]: the stream's length or the reader's position.
pub const ACTUAL: &str = "actual";
/// The field naming what became of a step whose write was refused
/// (`covered`, `rerun` or `given_up`), of an event
/// its handler failed on (`tried`, `dead_lettered`, `held` or `released`), or of a command
/// or fact that arrived (`accepted`, `repeated`, `refused`, `sequence_error`,
/// `failed` or `unanswered`), or of an ingester's fact whose only copy was thrown out
/// (`lost`).
pub const OUTCOME: &str = "outcome";
/// The field naming the first sequence of the events that a message recorded.
pub const FIRST: &str = "first";
/// The field naming the last sequence of the events that a message recorded.
pub const LAST: &str = "last";
/// The field naming a failure: its code then its args, as its `Display` writes
/// them (`coded_diagnostic::display`); of a message or an event that failed, and
/// of a snapshot, without a value out of a payload.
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
        parent: None,
        stream = %cover_text(stream),
        mode = "COMMUTATIVE",
        expected,
        head,
        pairs = %pairs.join(", "),
        "a stale command accepted at the head",
    );
}

/// What became of a message that was taken: whether it had been before, and the
/// first and the last sequence that it recorded; none, it recorded nothing.
#[derive(Clone, Copy)]
pub(crate) struct Taken {
    pub(crate) before: bool,
    pub(crate) recorded: Option<(u64, u64)>,
}

/// One command or fact that arrived, told of once: when it is known what became
/// of it, or when its caller leaves first, which drops this.
pub(crate) struct Arrival<'a> {
    input: Cow<'a, Identified>,
    /// Its aggregate runs elsewhere: what its coordinator answered is told there.
    elsewhere: bool,
    /// One that the stream has moved on from is shaped and sent again
    /// ([`Arrival::shaped`]).
    shaped: bool,
    told: bool,
}

impl<'a> Arrival<'a> {
    pub(crate) fn of(input: &'a Identified, catalog: &Catalog) -> Arrival<'a> {
        Arrival {
            input: Cow::Borrowed(input),
            elsewhere: catalog.is_remote(input.aggregate()),
            shaped: false,
            told: false,
        }
    }

    /// One command that the kernel shapes and sends until it is not overtaken: it
    /// is told of when that ends ([`Arrival::ended`]).
    pub(crate) fn shaped(input: Identified, catalog: &Catalog) -> Arrival<'a> {
        Arrival {
            elsewhere: catalog.is_remote(input.aggregate()),
            input: Cow::Owned(input),
            shaped: true,
            told: false,
        }
    }

    /// It is sent again, as `input`.
    pub(crate) fn again(&mut self, input: Identified) {
        self.input = Cow::Owned(input);
    }

    /// The kernel shapes and sends it no more, for `failure` if there is one:
    /// told, unless what became of it was.
    pub(crate) fn ended(&mut self, failure: Option<&Failure<Rejected>>) {
        self.shaped = false;
        if std::mem::replace(&mut self.told, true) {
            return;
        }
        match failure {
            Some(failure) => self.not_taken(failure, false),
            None => self.answered(Line {
                reason: Some(AngzarrReason::ExpectedSequenceMismatch.as_str_name()),
                ..self.line("sequence_error")
            }),
        }
    }

    /// It was taken.
    pub(crate) fn taken(&mut self, taken: Taken) {
        self.told = true;
        self.answered(Line {
            recorded: taken.recorded,
            ..self.line(if taken.before { "repeated" } else { "accepted" })
        });
    }

    /// It was not, for `failure`; `over`, a person is to be told that its stream
    /// is over.
    pub(crate) fn not_taken(&mut self, failure: &Failure<Rejected>, over: bool) {
        if self.shaped && is_mismatch(failure) {
            return;
        }
        self.told = true;
        match failure {
            Failure::Rejected(refused) if self.input.arm() == Arm::Command => {
                self.answered(Line {
                    reason: Some(type_name(&refused.refusal_object().type_url)),
                    ..self.line("refused")
                });
            }
            Failure::Rejected(refused) => self.failed(&undeclared(refused.refusal_object()), over),
            Failure::Kernel(error) => self.failed(error, over),
        }
    }

    fn failed(&self, error: &KernelError, over: bool) {
        let line = |outcome| Line {
            reason: Some(error.code()),
            error: Some(error),
            ..self.line(outcome)
        };
        if error.code() == AngzarrReason::ExpectedSequenceMismatch.as_str_name() {
            self.answered(line("sequence_error"));
            return;
        }
        let line = line("failed");
        match !self.input.is_reaction() && handlers_fault(error, self.input.payload()) {
            true => line.of_a_handler(self.input.aggregate()),
            false if over => line.of_a_stream_that_is_over(),
            false => line.warned(),
        }
    }

    /// It is told of otherwise ([`fact_not_taken`]).
    pub(crate) fn passed_over(&mut self) {
        self.told = true;
    }

    fn answered(&self, line: Line<'_>) {
        if !self.elsewhere {
            line.informed();
        }
    }

    fn line(&self, outcome: &'static str) -> Line<'_> {
        Line {
            arm: self.input.arm(),
            stream: Some(self.input.cover()),
            payload: Some(self.input.payload()),
            // Empty, it is made elsewhere.
            id: Some(self.input.command_id())
                .filter(|id| id.is_well_formed())
                .map(Cow::Borrowed),
            outcome,
            recorded: None,
            reason: None,
            error: None,
        }
    }
}

impl Drop for Arrival<'_> {
    fn drop(&mut self) {
        if !self.told {
            self.line("unanswered").warned();
        }
    }
}

/// `input`, refused with `error` before it was looked at further, told of with
/// what could be read of it: an id that is none is not, and an outside fact with
/// none is known by the one that its external id gives it.
pub(crate) fn not_admitted(input: &Input, error: &KernelError) {
    let id = match input {
        Input::Command(book) => book.page.as_ref().and_then(|page| page.command_id.as_ref()),
        Input::Fact(book) => book.page.as_ref().and_then(|page| page.fact_id.as_ref()),
    };
    let id = id.filter(|id| id.is_well_formed()).map(Cow::Borrowed);
    let stream = input.cover().map(|cover| Cover {
        root: cover.root.clone().filter(Uuid::is_well_formed),
        ..cover.clone()
    });
    Line {
        arm: input.arm(),
        stream: stream.as_ref(),
        payload: input.payload(),
        id: id.or_else(|| outside_id(input).map(Cow::Owned)),
        outcome: "failed",
        recorded: None,
        reason: Some(error.code()),
        error: Some(error),
    }
    .warned();
}

/// The id that an outside fact's external id gives it.
fn outside_id(input: &Input) -> Option<Uuid> {
    let Input::Fact(book) = input else {
        return None;
    };
    match book.page.as_ref()?.provenance.as_ref()? {
        fact_page::Provenance::External(origin) if !origin.external_id.is_empty() => {
            Some(super::ids::external_fact_id(&origin.external_id))
        }
        _ => None,
    }
}

/// How `taken`, of a command or a fact, ended, in the words of [`OUTCOME`], and why it
/// was not taken: a refusal's type or a failure's code ([`told_as`]), never a text.
pub(crate) fn became<T>(
    arm: Arm,
    taken: Result<&T, &Failure<Rejected>>,
    before: impl FnOnce(&T) -> bool,
) -> (&'static str, Option<String>) {
    let failure = match taken {
        Ok(taken) if before(taken) => return ("repeated", None),
        Ok(_) => return ("accepted", None),
        Err(failure) => failure,
    };
    match failure {
        Failure::Rejected(refused) if arm == Arm::Command => {
            let refusal = type_name(&refused.refusal_object().type_url);
            ("refused", Some(refusal.to_string()))
        }
        Failure::Rejected(refused) => (
            "failed",
            Some(undeclared(refused.refusal_object()).code().to_string()),
        ),
        Failure::Kernel(error) => {
            let stale = error.code() == AngzarrReason::ExpectedSequenceMismatch.as_str_name();
            let outcome = if stale { "sequence_error" } else { "failed" };
            (outcome, Some(told_as(error)))
        }
    }
}

/// What the log says of one arrival.
struct Line<'a> {
    arm: Arm,
    stream: Option<&'a Cover>,
    payload: Option<&'a Any>,
    id: Option<Cow<'a, Uuid>>,
    outcome: &'static str,
    recorded: Option<(u64, u64)>,
    reason: Option<&'a str>,
    error: Option<&'a KernelError>,
}

/// A [`Line`] at `$level` under `$target`: its fields are made only for a
/// subscriber that wants it.
macro_rules! arrived {
    ($level:ident, $target:expr, $line:expr, $component:expr, $said:literal) => {
        tracing::$level!(
            target: $target,
            parent: None,
            component = $component,
            stream = $line.stream.map(cover_text),
            command_type = $line.type_of(Arm::Command),
            command_id = $line.id_of(Arm::Command),
            fact_type = $line.type_of(Arm::Fact),
            fact_id = $line.id_of(Arm::Fact),
            outcome = $line.outcome,
            first = $line.recorded.map(|(first, _)| first),
            last = $line.recorded.map(|(_, last)| last),
            reason = $line.reason,
            error = $line.error.map(|error| without_payload(error).to_string()),
            $said,
        )
    };
}

impl Line<'_> {
    fn type_of(&self, arm: Arm) -> Option<&str> {
        let payload = self.payload.filter(|_| self.arm == arm);
        payload.map(|payload| type_name(&payload.type_url))
    }

    fn id_of(&self, arm: Arm) -> Option<String> {
        let id = self.id.as_ref().filter(|_| self.arm == arm);
        id.map(ToString::to_string)
    }

    fn informed(&self) {
        match self.arm {
            Arm::Command => arrived!(info, COMMAND, self, NOBODY, "a command arrived"),
            Arm::Fact => arrived!(info, FACT, self, NOBODY, "a fact arrived"),
        }
    }

    fn warned(&self) {
        match self.arm {
            Arm::Command => arrived!(warn, COMMAND, self, NOBODY, "a command arrived"),
            Arm::Fact => arrived!(warn, FACT, self, NOBODY, "a fact arrived"),
        }
    }

    fn of_a_stream_that_is_over(&self) {
        match self.arm {
            Arm::Command => arrived!(
                error,
                COMMAND,
                self,
                NOBODY,
                "a command to a stream that is over"
            ),
            // Any other fact to such a stream is no alert.
            Arm::Fact => arrived!(
                error,
                FACT,
                self,
                NOBODY,
                "a compensation to a stream that is over"
            ),
        }
    }

    fn of_a_handler(&self, aggregate: &str) {
        let component = Some(aggregate);
        arrived!(
            error,
            HANDLER,
            self,
            component,
            "an aggregate's handler failed"
        );
    }
}

/// No component is at fault.
const NOBODY: Option<&str> = None;

/// The args that hold a value out of a message's payload, each with the code that
/// it is an arg of: the key that a root field holds, and a number that no variant
/// of an enum defines.
const OF_A_PAYLOAD: [(&str, &str); 2] = [
    ("ANGZARR_REASON_NOT_ITS_STREAM", args::KEY),
    (code!("wire-unknown-enum"), "value"),
];

/// `error` as the log has it: its code and its args as they are, another party's
/// text and business logic's own among them, but for those that hold a value out
/// of a payload ([`OF_A_PAYLOAD`]). The caller's answer and the dead letter hold
/// those too.
pub(crate) fn without_payload(error: &dyn Diagnostic) -> Report {
    let args = error.args();
    let of_a_payload = |name: &str| {
        // One of a cause's, flattened: `cause.<arg>`, the cause's code `cause`.
        let (code, leaf) = match name.rsplit_once('.') {
            None => (Some(error.code()), name),
            Some((cause, leaf)) => (text_of(&args, cause), leaf),
        };
        code.is_some_and(|code| OF_A_PAYLOAD.contains(&(code, leaf)))
    };
    let mut kept = Report::new(error.code().to_string());
    for (name, arg) in args.iter().filter(|(name, _)| !of_a_payload(name)) {
        kept = kept.arg(
            name.to_string(),
            match arg {
                Arg::Int(number) => Arg::Int(*number),
                Arg::Uint(number) => Arg::Uint(*number),
                Arg::Str(text) => Arg::Str(text.clone()),
                Arg::Nested(cause) => Arg::Nested(Box::new(without_payload(&**cause))),
                Arg::List(errors) => {
                    let errors = errors.iter().map(|error| without_payload(&**error));
                    Arg::list(&errors.collect::<Vec<_>>())
                }
            },
        );
    }
    kept
}

/// The text of the arg `name` among `args`.
fn text_of<'a>(args: &'a [(&str, Arg)], name: &str) -> Option<&'a str> {
    args.iter().find_map(|(called, arg)| match arg {
        Arg::Str(text) if *called == name => Some(&**text),
        _ => None,
    })
}

/// Whether `error` is a bug of an aggregate's handler or of its upcaster, a crash
/// of the handler, or damage to what is stored: whatever a person is to hear of.
/// Not that the message `sent` does not decode, which is its sender's mistake
/// (AGG-FAIL-001).
fn handlers_fault(error: &KernelError, sent: &Any) -> bool {
    match error {
        KernelError::Router(coded) => {
            crashed(error) || (is_handler_fault(coded) && !is_message_unread(coded))
        }
        KernelError::ProgramVersionMismatch { .. } | KernelError::StateTypeMismatch { .. } => true,
        // Its program ended, or it is only away.
        KernelError::HandlerUnavailable { .. } => crashed(error),
        KernelError::Upcast { error, .. } => is_upcasters_fault(error, &sent.type_url),
        _ => false,
    }
}

/// Whether `error` is an upcaster's bug, or damage to what it was to read: a rule
/// that failed, or that answered what it must not. Not an upcaster that is away,
/// nor `sent`, the message's own type, whose content does not decode.
fn is_upcasters_fault(error: &UpcastError, sent: &str) -> bool {
    match error {
        UpcastError::Unavailable { .. } => false,
        UpcastError::Rule { source, error } => {
            error.code() != code!("payload-decode") || type_name(source) != type_name(sent)
        }
        UpcastError::Payload(_)
        | UpcastError::AnswerKeys
        | UpcastError::AnswerType { .. }
        | UpcastError::OfEvent { .. } => true,
    }
}

/// Whether `error` says that the command or fact sent does not decode.
fn is_message_unread(error: &CodedError) -> bool {
    let sent = [PayloadKind::Command, PayloadKind::Fact].map(PayloadKind::as_str);
    let kind = error.args.get(args::KIND);
    error.key == AngzarrReason::PayloadUndecodable.as_str_name()
        && kind.is_some_and(|kind| sent.contains(&&**kind))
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
        parent: None,
        subscription = %handler,
        event = %format_args!("{}#{sequence}", of(event.stream.as_ref())),
        stream = %of(fact.cover()),
        fact_type = %type_name(fact.payload().map_or("", |fact| &fact.type_url)),
        fact_id = %id.map(ToString::to_string).unwrap_or_default(),
        reason = reason.as_str_name(),
        "a fact to an aggregate that does not take it",
    );
}

/// `fact` of `ingester`'s, whose only copy an operator threw out: this line is all that is
/// left of it.
pub(crate) fn only_copy_lost(ingester: &str, fact: &FactNamed) {
    tracing::warn!(
        target: FACT,
        parent: None,
        act = THROW_OUT,
        component = %ingester,
        feed = %fact.feed,
        fact_type = %fact.of_type,
        stream = %fact.stream,
        fact_id = %fact.id,
        outcome = "lost",
        "the only copy of a fact was thrown out",
    );
}

/// `program` ended while the events of `streams` were open there: none of them loses
/// a try, and each is given again alone.
pub(crate) fn ended_with_several(program: &str, streams: &[Cover]) {
    let open: Vec<String> = streams.iter().map(cover_text).collect();
    tracing::error!(
        target: HANDLER,
        parent: None,
        component = program,
        reason = angzarr_proto::unreachable::BROKEN_OFF,
        stream = open.join(", "),
        "business logic ended while several events were open: each is given again alone",
    );
}

/// `sidecar`, the upcaster of `component`, refused for `refusal`: its
/// description failed a check (decision 14.155), so it upcasts nothing until
/// one passes.
pub(crate) fn upcaster_refused(sidecar: &str, component: &str, refusal: &dyn Diagnostic) {
    tracing::error!(
        target: UPCASTER,
        parent: None,
        sidecar = %sidecar,
        component = %component,
        reason = %refusal.code(),
        "an upcaster sidecar's description refused",
    );
}

/// `sidecar`, the upcaster of `component`, away for `why` longer than the few quick
/// tries: an alert, once for one outage.
pub(crate) fn upcaster_away(sidecar: &str, component: &str, why: &dyn Diagnostic) {
    tracing::error!(
        target: UPCASTER,
        parent: None,
        sidecar = %sidecar,
        component = %component,
        reason = %why.code(),
        error = %why,
        "an upcaster is away: what is of an old type waits for it, and all else goes on",
    );
}

/// The snapshot due with `stream`'s events, which landed without it: the store
/// `refused` it for its size.
pub(crate) fn snapshot_left_out(stream: &Cover, refused: &StoreError) {
    tracing::warn!(
        target: STORE,
        parent: None,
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
        parent: None,
        stream = %cover_text(stream),
        reason = %why.code(),
        error = %without_payload(why),
        "a snapshot could not be read, and the events are read in its place",
    );
}

/// `component`'s write `refused` for contention (a [`StoreError::Conflict`]
/// or a [`StoreError::PositionMoved`],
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
        } => (cover_text(stream), *expected, *actual),
        _ => return,
    };
    if lost == Lost::GivenUp {
        tracing::error!(
            target: CONTENTION,
            parent: None,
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
        parent: None,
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
    step: Span,
}

impl Act {
    /// `act`, asked for `asked`.
    pub(crate) fn asked(traces: &dyn Traces, act: &'static str, asked: String) -> Act {
        Act {
            step: trace_steps::acting(traces, act),
            act,
            asked,
            left: 0,
            ended: Vec::new(),
            failed: None,
            told: false,
        }
    }

    /// Its step in a trace, which ends with it.
    pub(crate) fn step(&self) -> Span {
        self.step.clone()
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
            parent: None,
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

/// What an operator is alerted of a store.
#[derive(Clone, Copy)]
pub(crate) enum InTrouble {
    /// Its medium refuses writes.
    Unwritable,
    /// It is lost until a restart.
    Lost,
    /// Damage was found in it (decision 14.164).
    Damaged,
    /// Another process holds its write lock past the wedge bound.
    Locked,
    /// A write of this process holds its write lock past the wedge bound.
    Wedged,
}

impl InTrouble {
    fn text(self) -> &'static str {
        match self {
            InTrouble::Unwritable => "the store cannot be written",
            InTrouble::Lost => "the store is lost: a restart is needed",
            InTrouble::Damaged => "the store is damaged: a repair is needed",
            InTrouble::Locked => {
                "a write to the store hangs, which another process holds: \
                 no restart of this one helps"
            }
            InTrouble::Wedged => {
                "a write to the store hangs, which another write of this application holds: \
                 a restart is needed"
            }
        }
    }
}

/// The alert for the store that the host names `store`, in `trouble`:
/// `failure`, its last, of the code `reason`, at error under [`STORE`].
pub(crate) fn store_in_trouble(
    store: &str,
    trouble: InTrouble,
    reason: &str,
    failure: &dyn std::fmt::Display,
) {
    tracing::error!(
        target: STORE,
        parent: None,
        store = %store,
        reason = %reason,
        error = %failure,
        "{}",
        trouble.text(),
    );
}

/// The store that the host names `store` cannot be read, for `failure`, for what the
/// measures tell of its handlers, at warn under [`STORE`]: told once until it can.
pub(crate) fn measures_unread(store: &str, failure: &StoreError) {
    tracing::warn!(
        target: STORE,
        parent: None,
        store = %store,
        reason = %failure.code(),
        error = %failure,
        "the measures of what waits for the handlers cannot be read: the last ones are told for an hour",
    );
}

/// `waiting` facts of `ingester`'s, in the store that the host names `store`, are for
/// `aggregate`, which nobody here has, or which takes them no more: at warn under [`BUS`],
/// once at each start.
pub(crate) fn taken_by_none(store: &str, ingester: &str, (aggregate, waiting): (&str, u64)) {
    tracing::warn!(
        target: BUS,
        parent: None,
        subscription = %ingester,
        store = %store,
        aggregate = %aggregate,
        waiting,
        "facts wait for an aggregate that is neither in this program nor known to be elsewhere, or takes them no more: bring it back",
    );
}

/// The store that the host names `store` cannot be asked, for `failure`, what waits for
/// `handler` since before the start, at error under [`STORE`]: it is asked again until
/// it answers, and the handler has what is new meanwhile.
pub(crate) fn start_waits(store: &str, handler: &str, failure: &StoreError) {
    tracing::error!(
        target: STORE,
        store = %store,
        component = %handler,
        reason = %failure.code(),
        error = %failure,
        "what waited for the handler at the start cannot be read: it is tried again",
    );
}

/// A host's child of `component` that breaks the child protocol once it is
/// up (decision 14.164), `failure` the host's, at error under [`CHILD`]:
/// it is stopped, and none launched again.
pub fn child_not_serving(component: &str, failure: &dyn Diagnostic) {
    tracing::error!(
        target: CHILD,
        parent: None,
        component = %component,
        reason = %failure.code(),
        error = %failure,
        "a child's health does not serve its named statuses: it is stopped, and none launched",
    );
}

/// Environment `variables` that begin as angzarr's do and that nothing of angzarr's knows,
/// under [`CONFIG`]: by their names, never with what they hold, which may be a secret.
pub fn variables_strange(variables: &[String]) {
    tracing::warn!(
        target: CONFIG,
        parent: None,
        variables = %variables.join(", "),
        "environment variables that begin as angzarr's do, and that name no setting",
    );
}

/// The ports that an application answers on, under [`CONFIG`]: a client's calls on
/// `listen`, an operator's on `management_listen`, each where it is bound. A warning, since
/// whoever reaches one may do all that can be done there.
pub fn ports_open(listen: Option<SocketAddr>, management_listen: Option<SocketAddr>) {
    tracing::warn!(
        target: CONFIG,
        parent: None,
        listen = listen.map(tracing::field::display),
        management_listen = management_listen.map(tracing::field::display),
        "listening: nothing on these ports is encrypted, and nobody is asked who they are; \
         a client sends facts too, which nothing refuses, such as that an alarm went off",
    );
}

/// The application has started, under [`RUNNING`], and answers on the ports of
/// [`ports_open`], or on none.
pub fn running(listen: Option<SocketAddr>, management_listen: Option<SocketAddr>) {
    let said = match listen.or(management_listen) {
        Some(_) => "running, and answering on its ports",
        None => "running, with no port open: neither `listen` nor `management_listen` is set",
    };
    tracing::info!(
        target: RUNNING,
        parent: None,
        listen = listen.map(tracing::field::display),
        management_listen = management_listen.map(tracing::field::display),
        "{said}",
    );
}

/// A process of `component`'s child was launched, under [`CHILD`].
pub fn child_launched(component: &str) {
    tracing::info!(
        target: CHILD,
        parent: None,
        component = %component,
        "a child process was launched",
    );
}

/// A running child of `component` ended, for `reason`, under [`CHILD`].
pub fn child_ended(component: &str, reason: &str) {
    tracing::info!(
        target: CHILD,
        parent: None,
        component = %component,
        reason = %reason,
        "a child process ended",
    );
}

/// `component`'s child ended for `reason` as often as its restart limit allows, at error
/// under [`CHILD`]: none is launched again, and only a person can mend it.
pub fn child_given_up(component: &str, reason: &str) {
    tracing::error!(
        target: CHILD,
        parent: None,
        component = %component,
        reason = %reason,
        "a child was unhealthy again after each restart allowed: none is launched again",
    );
}

/// A host's child of `component` launched again (once its first came up)
/// that did not come up or was refused, `failure` the host's, the
/// `failed`th in a row, at error under [`CHILD`]: it is stopped, and
/// another launched after the restart backoff's delay.
pub fn child_relaunch_failed(component: &str, failed: u32, failure: &dyn Diagnostic) {
    tracing::error!(
        target: CHILD,
        parent: None,
        component = %component,
        failed_in_a_row = failed,
        reason = %failure.code(),
        error = %failure,
        "a child launched again did not come up: it is stopped, and another launched after the restart backoff",
    );
}

/// How [`not_described`] is told.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum NotDescribed {
    /// Nothing serves there yet, and nothing has: how every pod starts, whose sidecar
    /// comes first. At info.
    StillToCome,
    /// One of the quick tries: at warn.
    Away,
    /// The quick tries are spent: at error, an alert.
    Alert,
}

/// The business process at `place`, of `component`, that something else runs: the
/// `failed`th try in a row to have it described, `failure` the host's, at `level`
/// under [`CHILD`].
pub fn not_described(
    (component, place): (&str, &str),
    failed: u32,
    level: NotDescribed,
    failure: &dyn Diagnostic,
) {
    let reason = failure.code();
    let said = "a process did not describe itself: it is given no work, and asked again";
    macro_rules! say {
        ($at:ident) => {
            tracing::$at!(
                target: CHILD,
                component = %component,
                process = %place,
                failed_in_a_row = failed,
                reason = %reason,
                error = %failure,
                "{said}",
            )
        };
    }
    match level {
        NotDescribed::StillToCome => say!(info),
        NotDescribed::Away => say!(warn),
        NotDescribed::Alert => say!(error),
    }
}

/// The business process at `place`, which was to be `component`: its description
/// refused, `failure` the host's, at error, an alert, under [`CHILD`].
pub fn descriptor_refused((component, place): (&str, &str), failure: &dyn Diagnostic) {
    tracing::error!(
        target: CHILD,
        component = %component,
        process = %place,
        reason = %failure.code(),
        error = %failure,
        "a business process's description is refused: it is given no work until it is replaced",
    );
}

/// The business process at `place`, of `component`, that something else runs, and that
/// does not say that it is alive, `failure` the host's: at error, an alert, under
/// [`CHILD`].
pub fn not_alive((component, place): (&str, &str), failure: &dyn Diagnostic) {
    tracing::error!(
        target: CHILD,
        component = %component,
        process = %place,
        reason = %failure.code(),
        error = %failure,
        "a business process does not answer its health check that it is alive: it is given no work until it does, or is replaced",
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
        Outcome::DeadLettered { .. } => ("dead_lettered", tracing::Level::ERROR),
    };
    let stream = cover_text(&failed.stream);
    let sequence = failed.sequence.map(|n| n.to_string()).unwrap_or_default();
    if level == tracing::Level::ERROR {
        tracing::error!(
            target: BUS,
            parent: None,
            subscription = %failed.subscription,
            stream = %stream,
            sequence = %sequence,
            outcome,
            reason = %failed.cause.code(),
            error = %without_payload(&failed.cause),
            "an event failed at its handler",
        );
        return;
    }
    tracing::warn!(
        target: BUS,
        parent: None,
        subscription = %failed.subscription,
        stream = %stream,
        sequence = %sequence,
        outcome,
        reason = %failed.cause.code(),
        error = %without_payload(&failed.cause),
        "an event failed at its handler",
    );
}

/// The dead letter that `handler` had for the event `sequence` of `stream`, put back
/// by its age and come to `outcome`, at info under [`BUS`].
pub(crate) fn put_back_by_age(handler: &str, stream: &Cover, sequence: u64, outcome: &str) {
    tracing::info!(
        target: BUS,
        parent: None,
        subscription = %handler,
        stream = %cover_text(stream),
        sequence,
        outcome,
        "a dead letter was put back by its age",
    );
}

/// Event handler `name` suspended for the streams it stopped at in the store the
/// host names `store`, at error under [`BUS`]: an alert.
pub fn handler_suspended(store: &str, name: &str) {
    tracing::error!(
        target: BUS,
        parent: None,
        store = %store,
        subscription = %name,
        "a handler failed on too many streams: it is suspended until an operator resumes it",
    );
}

/// A stop left something on `streams` streams of the store that the host names `store`, for
/// `handlers`, by name: at warn under [`BUS`]. `[proposed]`
pub(crate) fn left_at_stop(store: &str, streams: usize, handlers: &str) {
    tracing::warn!(
        target: BUS,
        parent: None,
        store = %store,
        streams,
        handlers = %handlers,
        "stopped with events that wait yet: the next start goes on with them, or another copy",
    );
}

/// The connection that event handler `name`'s events come over to the store the host
/// names `store` is down for `cause`, and is made again: under [`BUS`], at error, an
/// `alert`, once the quick tries are spent, else at warn.
pub fn handler_disconnected((store, name): (&str, &str), cause: &Report, alert: bool) {
    if alert {
        tracing::error!(
            target: BUS,
            store = %store,
            subscription = %name,
            reason = %cause.code(),
            error = %cause,
            "a handler's events do not come: its connection is made again",
        );
        return;
    }
    tracing::warn!(
        target: BUS,
        store = %store,
        subscription = %name,
        reason = %cause.code(),
        error = %cause,
        "a handler's events do not come: its connection is made again",
    );
}

/// The event of `stream` at `sequence`, whose waiting at `handler` raised an alert,
/// waits no more, at info under [`BUS`].
pub fn event_released(handler: &str, stream: &Cover, sequence: u64) {
    tracing::info!(
        target: BUS,
        parent: None,
        subscription = %handler,
        stream = %cover_text(stream),
        sequence = %sequence,
        outcome = "released",
        "an event that waited for something that was away waits no more",
    );
}

/// A copy of the `output` (`stdout` or `stderr`) of the host's child of
/// `component` that failed, the writer's text `ext_err_txt`, at error under
/// [`CHILD`]: the copy ends, closing the child's pipe.
pub fn child_output_failed(component: &str, output: &str, ext_err_txt: &str) {
    tracing::error!(
        target: CHILD,
        parent: None,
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
        parent: None,
        component = %component,
        ext_err_txt = %ext_err_txt,
        "a child's kill failed: it may be left running",
    );
}

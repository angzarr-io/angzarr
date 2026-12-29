//! The context every command or fact handler is handed beside its input and
//! rebuilt state ([`CommandContext`]), from the request the coordinator
//! delivered: a command's `HandleCall` ([`command_context`]) or a fact's
//! `RecordCall` ([`fact_context`]); and the context a policy's one refusal
//! callback is handed beside the refused command and its refusal
//! ([`RefusalContext`]), from a HandleRefusal request's trigger book and
//! command. Each is the full angzarr context, read-only (decision 46, Q1),
//! withholding nothing but what is truly internal. Kernel: the component
//! dispatchers read them, and a coordinator stamps a decision's events with its
//! [`CommandContext::event_meta`].

use crate::cpb;
use crate::pb;
use crate::PageContext;
use angzarr_proto::time::{StoredInstant, Timestamp, WireTime};

/// The input's kind, by the verb that delivered it (decision 14.121), with
/// its provenance as delivered (decision 14.119): exactly one arm, unset
/// only on a malformed page, which the coordinator never delivers.
#[derive(Debug, Clone, PartialEq)]
pub enum InputArm {
    /// A command (Handle): a client's (its Handling, the expected sequence
    /// it decided against, which the coordinator has already judged; its
    /// conflict mode is the command's, decision 14.122) or an event
    /// handler's (Produced: the event that caused it, the sending
    /// component and the causation depth; the sequence it expected is
    /// judged alike).
    Command {
        provenance: Option<pb::command_page::Provenance>,
    },
    /// A fact (Record): where it came from, an outside system
    /// (`FactOrigin`) or an event handler (Produced).
    Fact {
        provenance: Option<pb::fact_page::Provenance>,
    },
}

impl Default for InputArm {
    fn default() -> Self {
        InputArm::Command { provenance: None }
    }
}

/// Per-dispatch facts the business method may need beyond its typed
/// input and rebuilt state.
#[derive(Debug, Clone, Default)]
pub struct CommandContext {
    /// The stream's next event sequence: the history's head
    /// (`EventBook.next_sequence`), computed by the coordinator on load.
    pub next_sequence: u64,
    /// The "does this stream exist" signal: true when the history carried
    /// any (pages or a starting state). Exposed because state factories
    /// produce non-default zero states, so business code cannot infer
    /// existence from state.
    pub had_prior_events: bool,
    /// The cover of the input being handled: the stream's aggregate, root and
    /// edition.
    pub cover: Option<pb::Cover>,
    /// The input's kind and its provenance.
    pub arm: InputArm,
    /// The input's id (types.proto): a command's `command_id` (a client's,
    /// or derived for a produced one) or a fact's `fact_id` (derived from
    /// its provenance); as delivered.
    pub input_id: Option<pb::Uuid>,
    /// The input's correlation, as delivered.
    pub correlation_id: Option<pb::Uuid>,
    /// When the input was accepted (`recorded_at`; decision 14.37): stamped
    /// by the coordinator, or the angzarr-embedded kernel, as delivered.
    /// Business code reads it rather than a clock of its own.
    pub recorded_at: Option<Timestamp>,
    /// An AGGREGATE_HANDLES command's window (`HandleCall.window`;
    /// decision 14.122): the stream's events after the expected sequence
    /// its client decided against, which the handler resolves. Empty at
    /// the head, for any other command and for a fact.
    pub window: Vec<pb::EventPage>,
}

impl CommandContext {
    /// The metadata every event of this decision is stamped with
    /// (types.proto, EventMeta), under `rules_version`: its causation, the
    /// input's arm with its id (the deduplication key) and its provenance,
    /// a client's without its Handling, which is never persisted (decisions
    /// 14.102 and 14.127); its correlation; and the instant it is recorded
    /// at (the request's `recorded_at`). No actor: who did it belongs in a
    /// security log.
    ///
    /// The ONE builder of it: a coordinator stamps the events it keeps with
    /// it, from the request it handed the handler, and the router folds the
    /// decision's own events with it
    /// ([`crate::rebuild::Rebuilder::apply_emitted`]), so an applier reads
    /// at decide time exactly what replay will hand it.
    pub fn event_meta(&self, rules_version: &str) -> pb::EventMeta {
        let causation = match &self.arm {
            InputArm::Command { provenance } => {
                pb::event_meta::Causation::Command(pb::CommandCause {
                    command_id: self.input_id.clone(),
                    provenance: provenance.as_ref().map(command_cause),
                })
            }
            InputArm::Fact { provenance } => pb::event_meta::Causation::Fact(pb::FactCause {
                fact_id: self.input_id.clone(),
                provenance: provenance.as_ref().map(fact_cause),
            }),
        };
        pb::EventMeta {
            causation: Some(causation),
            correlation_id: self.correlation_id.clone(),
            recorded_at: self.recorded_at.map(WireTime::of),
            rules_version: rules_version.to_string(),
        }
    }
}

/// A command's provenance as its events record it: a client's is its id
/// alone (its Handling is never persisted), a produced one's is copied.
fn command_cause(provenance: &pb::command_page::Provenance) -> pb::command_cause::Provenance {
    match provenance {
        pb::command_page::Provenance::Client(_) => {
            pb::command_cause::Provenance::Client(pb::ClientCause {})
        }
        pb::command_page::Provenance::Produced(produced) => {
            pb::command_cause::Provenance::Produced(produced.clone())
        }
    }
}

/// A fact's provenance as its events record it: copied.
fn fact_cause(provenance: &pb::fact_page::Provenance) -> pb::fact_cause::Provenance {
    match provenance {
        pb::fact_page::Provenance::External(origin) => {
            pb::fact_cause::Provenance::External(origin.clone())
        }
        pb::fact_page::Provenance::Produced(produced) => {
            pb::fact_cause::Provenance::Produced(produced.clone())
        }
    }
}

/// The context of a delivery whose stream is `history`: the next sequence
/// and whether the stream has history (pages or a starting state).
fn over(history: &pb::EventBook) -> CommandContext {
    CommandContext {
        next_sequence: crate::next_sequence(Some(history)),
        had_prior_events: crate::rebuild::Live::of(history).had_events(),
        ..CommandContext::default()
    }
}

/// The context a command handler of `req` is handed, from the
/// `HandleCall` alone, whole: its stream's head and history evidence,
/// the command's cover, provenance and identity as delivered, when it was
/// accepted, and its window.
pub fn command_context(req: &cpb::HandleCall) -> CommandContext {
    let page = req.command.page.as_ref();
    CommandContext {
        cover: req.command.cover.clone(),
        arm: InputArm::Command {
            provenance: page.and_then(|p| p.provenance.clone()),
        },
        input_id: page.and_then(|p| p.command_id.clone()),
        correlation_id: page.and_then(|p| p.correlation_id.clone()),
        recorded_at: req.recorded_at.map(|at| at.nearest()),
        window: req.window.clone(),
        ..over(&req.history)
    }
}

/// The context a fact handler of `req` is handed, from the `RecordCall`
/// alone, whole: as [`command_context`], with the fact's provenance and
/// `fact_id`, and no window.
pub fn fact_context(req: &cpb::RecordCall) -> CommandContext {
    let page = req.fact.page.as_ref();
    CommandContext {
        cover: req.fact.cover.clone(),
        arm: InputArm::Fact {
            provenance: page.and_then(|p| p.provenance.clone()),
        },
        input_id: page.and_then(|p| p.fact_id.clone()),
        correlation_id: page.and_then(|p| p.correlation_id.clone()),
        recorded_at: req.recorded_at.map(|at| at.nearest()),
        ..over(&req.history)
    }
}

/// What a policy's one refusal callback is handed beside the refused command's
/// payload and its refusal: the full context, read-only (decision 46, Q1).
#[derive(Debug, Clone, Copy)]
pub struct RefusalContext<'a> {
    /// The triggering event the handler reacted to: its cover, sequence and
    /// metadata (the event the refused command's provenance names).
    pub trigger: PageContext<'a>,
    /// What it holds, packed: the event, or the stream's `StreamDeleted` where
    /// the stream was deleted meanwhile.
    pub event: Option<&'a angzarr_proto::Any>,
    /// The refused command exactly as it was sent: its cover (the
    /// destination and root), its provenance and the identity the
    /// coordinator stamped.
    pub command: &'a pb::CommandBook,
}

/// The page of `trigger` that caused `command`: the one at the sequence its
/// produced provenance names, else the book's first. The coordinator hands
/// a book holding it (policies.md §6).
pub(crate) fn trigger_page<'a>(
    trigger: &'a pb::EventBook,
    command: &pb::CommandBook,
) -> Option<&'a pb::EventPage> {
    let cause = command
        .page
        .as_ref()
        .and_then(|page| match &page.provenance {
            Some(pb::command_page::Provenance::Produced(produced)) => produced.causation.as_ref(),
            _ => None,
        })
        .and_then(|causation| causation.sequence);
    trigger
        .pages
        .iter()
        .find(|page| cause.is_some() && page.sequence == cause)
        .or_else(|| trigger.pages.first())
}

/// The [`RefusalContext`] of a HandleRefusal request's trigger book and
/// command (either may be absent: the router guards no envelope).
pub(crate) fn refusal_context<'a>(
    trigger: Option<&'a pb::EventBook>,
    command: &'a pb::CommandBook,
) -> RefusalContext<'a> {
    let page = trigger.and_then(|book| trigger_page(book, command));
    let cover = trigger.and_then(|book| book.cover.as_ref());
    RefusalContext {
        trigger: match page {
            Some(page) => PageContext::of(cover, page),
            None => PageContext {
                cover,
                sequence: pb::Sequence::default(),
                meta: None,
            },
        },
        event: page.and_then(crate::page_event),
        command,
    }
}

#[cfg(test)]
#[path = "context.test.rs"]
mod context_tests;

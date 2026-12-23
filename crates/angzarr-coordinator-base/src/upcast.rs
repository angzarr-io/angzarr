//! The upcast port, on core's messages, and its two drivers.
//!
//! Every payload a coordinator hands on is upcast first, through its
//! aggregate's [`Upcast`]: its upcaster sidecar, or an in-process table called
//! directly under the same contract. The port speaks core's messages, not a
//! transport's: pages (`EventPage`) or one lone payload (`Any`) in, payloads
//! keyed by the page's `Sequence` (or by nothing, for the lone one) out.
//! [`upcast_pages`] and [`upcast_input`] are the two uses, the one place a
//! port that cannot be reached becomes `ANGZARR_REASON_UPCASTER_UNAVAILABLE`,
//! and the one place an answer is held to the contract (upcasting.md §5 to
//! §7): every requested event answered once, whole or split into parts
//! `0..count` with the count on part 0 alone, and nothing else answered.
//! Anything else is the upcaster's rule bug ([`UpcastError::Rule`]).

use std::fmt;

use angzarr_ports::{BoxFuture, MaybeSend, MaybeSync};
use angzarr_proto::v1::{reason_args, AngzarrReason, EventPage, Sequence};
use angzarr_proto::Any;
use coded_diagnostic::{code, Arg, Diagnostic, Report};

use crate::{flat_args, Code, CodedError};

/// What an [`Upcast`] is asked to upcast.
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Input<'a> {
    /// Stored pages of one stream, read back.
    Pages(&'a [EventPage]),
    /// One command's or fact's payload, before it is decoded.
    Lone(&'a Any),
}

/// What an upcast payload is keyed by: the identity of the page it is, or
/// is a part of (the stored page's sequence; for a split, the part and, on
/// part 0, the part count), or nothing (the lone payload's).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Key {
    Sequence(Sequence),
    NoSequence,
}

impl Key {
    /// As an arg: the stored event's plain sequence, or `no_sequence`.
    fn arg(&self) -> String {
        match self {
            Key::Sequence(at) => at.sequence.to_string(),
            Key::NoSequence => "no_sequence".to_string(),
        }
    }
}

/// How an upcaster's answer breaks the contract (upcasting.md §5, §6):
/// angzarr-proto's, which splices for every runtime.
pub use angzarr_proto::split::RuleProblem;

/// One upcast payload and its key.
#[derive(Clone, Debug, PartialEq)]
pub struct Upcasted {
    pub key: Key,
    pub payload: Any,
}

/// What an aggregate's payloads are upcast through. Object-safe: the future is
/// boxed, `Send` on every target but wasm32.
pub trait Upcast: MaybeSend + MaybeSync {
    /// `input`, for `aggregate`, upcast.
    fn upcast<'a>(
        &'a self,
        aggregate: &'a str,
        input: Input<'a>,
    ) -> BoxFuture<'a, Result<Vec<Upcasted>, UpcastError>>;
}

/// Why a port could not upcast.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum UpcastError {
    /// The upcaster could not be reached, or answered a retryable status:
    /// its failure as a report (code and args). Retry.
    Unavailable { cause: Report },
    /// The upcaster refused, under its own key and status: passed on as it
    /// is.
    Refused(CodedError),
    /// The upcaster answered, but not as the contract says: a rule bug, the
    /// upcaster's (decision 14.37's bug, INTERNAL, with no spec key of its
    /// own), `at` the answer or request it is about.
    Rule { at: Key, problem: RuleProblem },
}

impl UpcastError {
    /// This failure for `aggregate`, as the coordinator answers it: an
    /// unreachable upcaster `ANGZARR_REASON_UPCASTER_UNAVAILABLE` (`aggregate`,
    /// and its failure as `cause` and `cause.<arg>`), a refusal as it is, a
    /// rule bug INTERNAL under this crate's code with `aggregate`.
    pub fn coded(&self, aggregate: &str) -> CodedError {
        let with_aggregate =
            || std::iter::once((reason_args::AGGREGATE.to_string(), aggregate.to_string()));
        match self {
            UpcastError::Unavailable { .. } => CodedError::spec(
                AngzarrReason::UpcasterUnavailable,
                with_aggregate().chain(flat_args(self)),
            ),
            UpcastError::Refused(coded) => coded.clone(),
            UpcastError::Rule { .. } => CodedError::new(
                Code::Internal,
                self.code(),
                with_aggregate().chain(flat_args(self)),
            ),
        }
    }
}

impl fmt::Display for UpcastError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        coded_diagnostic::display(self, f)
    }
}

impl Diagnostic for UpcastError {
    fn code(&self) -> &str {
        match self {
            UpcastError::Unavailable { .. } => code!("upcast-unavailable"),
            UpcastError::Refused(_) => code!("upcast-refused"),
            UpcastError::Rule { .. } => code!("upcast-rule"),
        }
    }

    fn args(&self) -> Vec<(&str, Arg)> {
        match self {
            UpcastError::Unavailable { cause } => vec![("cause", Arg::nested(cause))],
            UpcastError::Refused(coded) => vec![("reason", Arg::Str(coded.key.clone()))],
            UpcastError::Rule { at, problem } => vec![
                ("at", Arg::Str(at.arg())),
                ("problem", problem.as_str().into()),
            ],
        }
    }
}

impl std::error::Error for UpcastError {}

/// One of every variant, each once: [`crate::diagnostic_samples`].
pub(crate) fn samples() -> Vec<UpcastError> {
    vec![
        UpcastError::Unavailable {
            cause: Report::new("annals-upcaster-io").arg("errno", 111u64),
        },
        UpcastError::Refused(CodedError::new(
            Code::InvalidArgument,
            "player-upcast-bad-version",
            [],
        )),
        UpcastError::Rule {
            at: Key::NoSequence,
            problem: RuleProblem::Unanswered,
        },
    ]
}

/// `pages` of an `aggregate` stream, read from the store, upcast through
/// `port`: sent as one request, and each event page replaced by its answer,
/// or by its split's parts, consecutive and in part order, in its place
/// (each part keeping the page's meta; upcasting.md §7). A framework
/// meta-event or an empty page stays as it was, and an answer under its
/// sequence is passed over. No pages, no request. A port that fails, or an
/// answer that breaks the contract, is [`UpcastError::coded`] for `aggregate`.
pub async fn upcast_pages(
    port: &dyn Upcast,
    aggregate: &str,
    pages: &[EventPage],
) -> Result<Vec<EventPage>, CodedError> {
    if pages.is_empty() {
        return Ok(Vec::new());
    }
    let answers = port
        .upcast(aggregate, Input::Pages(pages))
        .await
        .map_err(|error| error.coded(aggregate))?;
    splice(pages, answers).map_err(|error| error.coded(aggregate))
}

/// `payload`, an incoming command's or fact's, upcast through `port` for
/// `aggregate`: sent as a lone payload, and answered by exactly one entry keyed
/// no sequence. A port that fails, or any other answer, is
/// [`UpcastError::coded`] for `aggregate`.
pub async fn upcast_input(
    port: &dyn Upcast,
    aggregate: &str,
    payload: &Any,
) -> Result<Any, CodedError> {
    let answers = port
        .upcast(aggregate, Input::Lone(payload))
        .await
        .map_err(|error| error.coded(aggregate))?;
    lone(answers).map_err(|error| error.coded(aggregate))
}

/// The one answer of a lone payload.
fn lone(answers: Vec<Upcasted>) -> Result<Any, UpcastError> {
    let mut lone = None;
    for answer in answers {
        match (answer.key, &lone) {
            (Key::NoSequence, None) => lone = Some(answer.payload),
            (Key::NoSequence, Some(_)) => return Err(rule(Key::NoSequence, RuleProblem::Repeated)),
            (key, _) => return Err(rule(key, RuleProblem::Unrequested)),
        }
    }
    lone.ok_or(rule(Key::NoSequence, RuleProblem::Unanswered))
}

fn rule(at: Key, problem: RuleProblem) -> UpcastError {
    UpcastError::Rule { at, problem }
}

/// `answers` put in the place of the event pages of `pages`, held to the
/// contract (angzarr-proto's [`splice`](angzarr_proto::split::splice)).
fn splice(pages: &[EventPage], answers: Vec<Upcasted>) -> Result<Vec<EventPage>, UpcastError> {
    let keyed = answers
        .into_iter()
        .map(|answer| match answer.key {
            Key::Sequence(at) => Ok((at, answer.payload)),
            Key::NoSequence => Err(rule(Key::NoSequence, RuleProblem::Unrequested)),
        })
        .collect::<Result<Vec<_>, _>>()?;
    angzarr_proto::split::splice(pages, keyed)
        .map_err(|unspliced| rule(Key::Sequence(unspliced.at), unspliced.problem))
}

#[cfg(test)]
#[path = "upcast.test.rs"]
mod tests;

//! The upcast port, on core's messages, and its two drivers.
//!
//! Every payload a coordinator hands on is upcast first, through its
//! domain's [`Upcast`]: its upcaster sidecar, or an in-process table called
//! directly under the same contract. The port speaks core's messages, not a
//! transport's: pages (`EventPage`) or one lone payload (`Any`) in, payloads
//! keyed by the page's `Sequence` (or by nothing, for the lone one) out.
//! [`upcast_pages`] and [`upcast_input`] are the two uses, the one place a
//! port that cannot be reached becomes `ANGZARR_REASON_UPCASTER_UNAVAILABLE`,
//! and the one place an answer is held to the contract (upcasting.md §5 to
//! §7): every requested event answered once, whole or split into parts
//! `0..count` with the count on part 0 alone, and nothing else answered.
//! Anything else is the upcaster's rule bug ([`UpcastError::Rule`]).

use std::collections::BTreeMap;
use std::fmt;

use angzarr_ports::{BoxFuture, MaybeSend, MaybeSync};
use angzarr_proto::v1::event_page::Body;
use angzarr_proto::v1::{reason_args, AngzarrReason, EventPage, Sequence};
use coded_diagnostic::{code, Arg, Diagnostic, Report};
use prost_types::Any;

use crate::{flat_args, Code, Coded};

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

/// How an upcaster's answer breaks the contract (upcasting.md §5, §6).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RuleProblem {
    /// A requested event (or the lone payload) has no answer.
    Unanswered,
    /// An answer for something not requested.
    Unrequested,
    /// The same part answered twice.
    Repeated,
    /// A split's parts are not 0, 1, ... with none missing.
    PartsNotContiguous,
    /// The part count is not on part 0 alone, or not the number of parts
    /// (an unsplit event carries none).
    CountMismatch,
}

impl RuleProblem {
    /// As an arg.
    pub fn as_str(&self) -> &'static str {
        match self {
            RuleProblem::Unanswered => "unanswered",
            RuleProblem::Unrequested => "unrequested",
            RuleProblem::Repeated => "repeated",
            RuleProblem::PartsNotContiguous => "parts-not-contiguous",
            RuleProblem::CountMismatch => "count-mismatch",
        }
    }
}

/// One upcast payload and its key.
#[derive(Clone, Debug, PartialEq)]
pub struct Upcasted {
    pub key: Key,
    pub payload: Any,
}

/// What a domain's payloads are upcast through. Object-safe: the future is
/// boxed, `Send` on every target but wasm32.
pub trait Upcast: MaybeSend + MaybeSync {
    /// `input`, for `domain`, upcast.
    fn upcast<'a>(
        &'a self,
        domain: &'a str,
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
    Refused(Coded),
    /// The upcaster answered, but not as the contract says: a rule bug, the
    /// upcaster's (decision 14.37's bug, INTERNAL, with no spec key of its
    /// own), `at` the answer or request it is about.
    Rule { at: Key, problem: RuleProblem },
}

impl UpcastError {
    /// This failure for `domain`, as the coordinator answers it: an
    /// unreachable upcaster `ANGZARR_REASON_UPCASTER_UNAVAILABLE` (`domain`,
    /// and its failure as `cause` and `cause.<arg>`), a refusal as it is, a
    /// rule bug INTERNAL under this crate's code with `domain`.
    pub fn coded(&self, domain: &str) -> Coded {
        let with_domain = || std::iter::once((reason_args::DOMAIN.to_string(), domain.to_string()));
        match self {
            UpcastError::Unavailable { .. } => Coded::spec(
                AngzarrReason::UpcasterUnavailable,
                with_domain().chain(flat_args(self)),
            ),
            UpcastError::Refused(coded) => coded.clone(),
            UpcastError::Rule { .. } => Coded::new(
                Code::Internal,
                self.code(),
                with_domain().chain(flat_args(self)),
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
        UpcastError::Refused(Coded::new(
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

/// `pages` of a `domain` stream, read from the store, upcast through
/// `port`: sent as one request, and each event page replaced by its answer,
/// or by its split's parts, consecutive and in part order, in its place
/// (each part keeping the page's meta; upcasting.md §7). A framework
/// meta-event or an empty page stays as it was, and an answer under its
/// sequence is passed over. No pages, no request. A port that fails, or an
/// answer that breaks the contract, is [`UpcastError::coded`] for `domain`.
pub async fn upcast_pages(
    port: &dyn Upcast,
    domain: &str,
    pages: &[EventPage],
) -> Result<Vec<EventPage>, Coded> {
    if pages.is_empty() {
        return Ok(Vec::new());
    }
    let answers = port
        .upcast(domain, Input::Pages(pages))
        .await
        .map_err(|error| error.coded(domain))?;
    splice(pages, answers).map_err(|error| error.coded(domain))
}

/// `payload`, an incoming command's or fact's, upcast through `port` for
/// `domain`: sent as a lone payload, and answered by exactly one entry keyed
/// no sequence. A port that fails, or any other answer, is
/// [`UpcastError::coded`] for `domain`.
pub async fn upcast_input(port: &dyn Upcast, domain: &str, payload: &Any) -> Result<Any, Coded> {
    let answers = port
        .upcast(domain, Input::Lone(payload))
        .await
        .map_err(|error| error.coded(domain))?;
    lone(answers).map_err(|error| error.coded(domain))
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

/// One stored event's answer: its parts by part number, the count part 0
/// carries, and whether a part other than 0 carries one.
#[derive(Default)]
struct Parts {
    by_sub: BTreeMap<u32, Any>,
    count: Option<u32>,
    stray_count: bool,
}

/// `answers` put in the place of the event pages of `pages`, held to the
/// contract.
fn splice(pages: &[EventPage], answers: Vec<Upcasted>) -> Result<Vec<EventPage>, UpcastError> {
    let events: BTreeMap<u64, &EventPage> = pages
        .iter()
        .filter(|page| matches!(page.body, Some(Body::Event(_))))
        .map(|page| (page.plain_sequence(), page))
        .collect();
    let mut answered: BTreeMap<u64, Parts> = BTreeMap::new();
    for answer in answers {
        let Key::Sequence(at) = answer.key else {
            return Err(rule(Key::NoSequence, RuleProblem::Unrequested));
        };
        if !events.contains_key(&at.sequence) {
            if pages
                .iter()
                .any(|page| page.plain_sequence() == at.sequence)
            {
                continue;
            }
            return Err(rule(answer.key, RuleProblem::Unrequested));
        }
        add_part(answered.entry(at.sequence).or_default(), at, answer.payload)?;
    }
    let mut out = Vec::with_capacity(pages.len());
    for page in pages {
        match events.get(&page.plain_sequence()) {
            Some(_) => out.extend(parts_of(page, answered.remove(&page.plain_sequence()))?),
            None => out.push(page.clone()),
        }
    }
    Ok(out)
}

/// `payload`, part `at` of its stored event, added to `parts`.
fn add_part(parts: &mut Parts, at: Sequence, payload: Any) -> Result<(), UpcastError> {
    if parts.by_sub.insert(at.sub, payload).is_some() {
        return Err(rule(Key::Sequence(at), RuleProblem::Repeated));
    }
    match (at.sub, at.sub_count) {
        (0, count) => parts.count = count,
        (_, Some(_)) => parts.stray_count = true,
        (_, None) => {}
    }
    Ok(())
}

/// `page` as its answered parts: one page per part, in part order, each
/// with the page's meta.
fn parts_of(page: &EventPage, parts: Option<Parts>) -> Result<Vec<EventPage>, UpcastError> {
    let sequence = page.plain_sequence();
    let at = Key::Sequence(Sequence::at(sequence));
    let parts = parts.ok_or(rule(at, RuleProblem::Unanswered))?;
    let len = parts.by_sub.len() as u32;
    if parts.by_sub.keys().copied().ne(0..len) {
        return Err(rule(at, RuleProblem::PartsNotContiguous));
    }
    let count_agrees = match parts.count {
        None => len == 1,
        Some(count) => count == len && len > 1,
    };
    if !count_agrees || parts.stray_count {
        return Err(rule(at, RuleProblem::CountMismatch));
    }
    Ok(parts
        .by_sub
        .into_iter()
        .map(|(sub, payload)| EventPage {
            sequence: Some(Sequence {
                sequence,
                sub,
                sub_count: (sub == 0).then_some(parts.count).flatten(),
            }),
            body: Some(Body::Event(payload)),
            ..page.clone()
        })
        .collect())
}

#[cfg(test)]
#[path = "upcast.test.rs"]
mod tests;

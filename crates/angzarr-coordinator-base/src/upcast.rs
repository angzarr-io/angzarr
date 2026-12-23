//! Asking an upcaster and checking what it answers, the one place for every
//! runtime.
//!
//! Every payload a coordinator hands on is upcast first, through its
//! aggregate's one upcaster: an [`UpcasterService`], in process or over
//! gRPC. [`upcast_pages`] asks it for a stream's pages and [`upcast_input`]
//! for one command's or fact's payload. Both send only the payloads a rule
//! of its description takes ([`Routes`], decision 14.155), and hold the
//! answer to the contract (upcasting.md sections 5 to 8): every
//! requested event answered once, whole or split into parts `0..count` with
//! the count on part 0 alone, nothing else answered, each of a type the
//! rules produce from the type sent. Anything else is the upcaster's rule
//! bug.
//!
//! [`UpcastPages`] is what a reader outside the coordinator (the read engine)
//! holds: whoever holds the upcasters and their descriptions answers it.

use std::borrow::Cow;
use std::collections::BTreeSet;
use std::fmt;

use angzarr_ports::tombstone;
use angzarr_proto::v1::{event_page, EventPage, UpcastRule};
use angzarr_proto::{Any, BoxFuture, Deadline, MaybeSend, MaybeSync};
use angzarr_proto_component::v1::{
    upcast_request, upcasted, UpcastPages as SentPages, UpcastRequest, UpcastResponse, Upcasted,
    UpcasterService,
};
use coded_diagnostic::{code, Arg, Diagnostic, Report};

use crate::{class, Class, CodedError};

/// How an upcaster's answer breaks the contract (upcasting.md, sections 5
/// and 6): angzarr-proto's, which splices for every runtime.
pub use angzarr_proto::split::RuleProblem;

/// Stored pages in the shapes their aggregate declares now: the pages of an
/// `aggregate` stream in, each upcast as [`upcast_pages`] upcasts it, a
/// split's parts in its place. Object-safe.
pub trait UpcastPages: MaybeSend + MaybeSync {
    /// `pages` of an `aggregate` stream, upcast; an upcaster that cannot be
    /// reached is `ANGZARR_REASON_UPCASTER_UNAVAILABLE`.
    fn upcast_pages<'a>(
        &'a self,
        aggregate: &'a str,
        pages: Vec<EventPage>,
    ) -> BoxFuture<'a, Result<Vec<EventPage>, CodedError>>;
}

/// The rules an upcaster is described by, as a coordinator routes by them.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Routes {
    rules: Vec<UpcastRule>,
}

impl Routes {
    /// `rules`, as described.
    pub fn of(rules: Vec<UpcastRule>) -> Routes {
        Routes { rules }
    }

    /// Every rule, in the order described.
    pub fn rules(&self) -> &[UpcastRule] {
        &self.rules
    }

    /// The first rule taking the type `name`.
    pub fn rule(&self, name: &str) -> Option<&UpcastRule> {
        self.rules.iter().find(|rule| rule.from_type == name)
    }

    /// Whether a rule takes the type `name` (a full name): only such a
    /// payload is sent to the upcaster.
    pub fn takes(&self, name: &str) -> bool {
        self.rule(name).is_some()
    }

    /// The types `from`'s chain ends in: each type reached from it through
    /// the rules that no rule takes. An answer to a payload of `from` of any
    /// other type (`from` itself among them) is the upcaster's rule bug.
    pub fn ends(&self, from: &str) -> BTreeSet<String> {
        let mut ends = BTreeSet::new();
        let mut seen = BTreeSet::from([from.to_string()]);
        let mut next: Vec<&str> = self.rule(from).map_or(Vec::new(), to_types);
        while let Some(at) = next.pop() {
            match self.rule(at) {
                None => {
                    ends.insert(at.to_string());
                }
                Some(rule) if seen.insert(at.to_string()) => next.extend(to_types(rule)),
                Some(_) => {}
            }
        }
        ends
    }
}

/// `rule`'s produced types.
fn to_types(rule: &UpcastRule) -> Vec<&str> {
    rule.to_types.iter().map(String::as_str).collect()
}

/// Why a payload could not be upcast.
#[derive(Clone, Debug, PartialEq)]
pub enum UpcastError {
    /// The upcaster could not be reached, or answered a retryable status
    /// ([`class`]): its failure as a report (code and args). Retry.
    Unavailable { cause: Report },
    /// The upcaster refused under any other status: the failure of the rule
    /// it ran, a bug. `source` is the first payload's type sent.
    Failed { source: String, error: CodedError },
    /// The upcaster answered, but not the payloads asked: its rule bug, `at`
    /// the plain sequence it is about, `None` for the lone payload's.
    Keys {
        at: Option<u64>,
        problem: RuleProblem,
    },
    /// The upcaster answered a payload of type `from_type` with one of type
    /// `answered`, which its rules do not produce from it: its rule bug
    /// (decision 14.155).
    Type { from_type: String, answered: String },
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
            UpcastError::Failed { .. } => code!("upcast-failed"),
            UpcastError::Keys { .. } => code!("upcast-keys"),
            UpcastError::Type { .. } => code!("upcast-type"),
        }
    }

    fn args(&self) -> Vec<(&str, Arg)> {
        match self {
            UpcastError::Unavailable { cause } => vec![("cause", Arg::nested(cause))],
            UpcastError::Failed { source, error } => vec![
                ("source", source.as_str().into()),
                ("reason", error.key.as_str().into()),
            ],
            UpcastError::Keys { at, problem } => vec![
                (
                    "at",
                    Arg::Str(at.map_or_else(|| "no_sequence".to_string(), |at| at.to_string())),
                ),
                ("problem", problem.as_str().into()),
            ],
            UpcastError::Type {
                from_type,
                answered,
            } => vec![
                ("from_type", from_type.as_str().into()),
                ("answered", answered.as_str().into()),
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
        UpcastError::Failed {
            source: "player.v0.Seated".to_string(),
            error: CodedError::new(crate::Code::Internal, "player-upcast-bad-version", []),
        },
        UpcastError::Keys {
            at: None,
            problem: RuleProblem::Unanswered,
        },
        UpcastError::Type {
            from_type: "player.v0.Seated".to_string(),
            answered: "player.v0.Seated".to_string(),
        },
    ]
}

/// `payload`, an incoming command's or fact's, upcast through `upcaster` for
/// `aggregate` (decision 14.39) when a rule of `routes` takes its type, else
/// as sent, with no call (decision 14.155): sent alone, with no page and no
/// sequence, and answered as one payload keyed `NoSequence` (C-0820;
/// decision 14.97) of a type its chain ends in.
pub async fn upcast_input(
    upcaster: &dyn UpcasterService,
    routes: &Routes,
    aggregate: &str,
    payload: &Any,
) -> Result<Any, UpcastError> {
    let from = type_name(payload);
    if !routes.takes(from) {
        return Ok(payload.clone());
    }
    let input = upcast_request::Input::LonePayload(payload.clone());
    let answer = ask(upcaster, aggregate, from, input).await?.0;
    let payload = lone(answer.pages)?;
    produced(routes, from, &payload)?;
    Ok(payload)
}

/// `pages` of an `aggregate` stream, read from the store, upcast through
/// `upcaster` (decision 14.39): only the pages whose type a rule of `routes`
/// takes are sent, as one request (decision 14.155), the answer keyed by
/// sequence, never by position (C-0819; decision 14.96), held to the types
/// the rules produce, and spliced in their places; every other page is
/// kept, moved when owned, lent back when lent. No page to send, no
/// request, and `pages` back as they came.
pub async fn upcast_pages<'p>(
    upcaster: &dyn UpcasterService,
    routes: &Routes,
    aggregate: &str,
    pages: Cow<'p, [EventPage]>,
) -> Result<Cow<'p, [EventPage]>, UpcastError> {
    let events: Vec<EventPage> = (pages.iter())
        .filter(|page| routed(routes, page).is_some())
        .cloned()
        .collect();
    let Some(from) = (events.first()).and_then(|page| routed(routes, page)) else {
        return Ok(pages);
    };
    let from = from.to_string();
    let input = upcast_request::Input::Pages(SentPages { events });
    let (answer, input) = ask(upcaster, aggregate, &from, input).await?;
    let sent = match input {
        Some(upcast_request::Input::Pages(sent)) => sent.events,
        _ => Vec::new(),
    };
    let upcast = spliced(routes, &sent, answer)?;
    let kept: Vec<Cow<'_, EventPage>> = match pages {
        Cow::Borrowed(lent) => lent.iter().map(Cow::Borrowed).collect(),
        Cow::Owned(owned) => owned.into_iter().map(Cow::Owned).collect(),
    };
    Ok(Cow::Owned(in_place(
        kept,
        |page| routed(routes, page).is_some(),
        upcast,
    )))
}

/// `upcaster`'s answer to `input`, whose first payload is of type `from`,
/// and `input` back. Its error is retried where its status is retryable,
/// else the failure of the rule it ran.
async fn ask(
    upcaster: &dyn UpcasterService,
    aggregate: &str,
    from: &str,
    input: upcast_request::Input,
) -> Result<(UpcastResponse, Option<upcast_request::Input>), UpcastError> {
    let request = UpcastRequest {
        aggregate: aggregate.to_string(),
        input: Some(input),
    };
    match upcaster.upcast(&request, Deadline::NONE).await {
        Ok(answer) => Ok((answer, request.input)),
        Err(error) => Err(match class(error.code as i32) {
            Class::BugRetryable => UpcastError::Unavailable {
                cause: report(error),
            },
            // ABORTED among them: it is the runtime's alone to answer
            // (decision 14.163), so a component's is its bug.
            Class::BugFatal | Class::BusinessFatal | Class::BusinessImmediate => {
                UpcastError::Failed {
                    source: from.to_string(),
                    error,
                }
            }
        }),
    }
}

/// `error`'s key and args as a report.
fn report(error: CodedError) -> Report {
    (error.args.into_iter()).fold(Report::new(error.key), |report, (name, value)| {
        report.arg(name, value)
    })
}

/// The fully-qualified name of `payload`'s type.
fn type_name(payload: &Any) -> &str {
    (payload.type_url.rsplit('/').next()).unwrap_or(&payload.type_url)
}

/// The type of `page`'s event where `page` is sent to be upcast: an event a
/// rule of `routes` takes, never a meta-event or a purge's tombstone.
fn routed<'p>(routes: &Routes, page: &'p EventPage) -> Option<&'p str> {
    match &page.body {
        Some(event_page::Body::Event(event)) if !tombstone::is(page) => {
            Some(type_name(event)).filter(|name| routes.takes(name))
        }
        _ => None,
    }
}

/// Refused unless `answered`, the upcaster's answer to a payload of type
/// `from`, is of a type `from`'s chain ends in (decision 14.155): any other
/// (`from` unchanged among them) is the rule's bug.
fn produced(routes: &Routes, from: &str, answered: &Any) -> Result<(), UpcastError> {
    let answered = type_name(answered);
    match routes.ends(from).contains(answered) {
        true => Ok(()),
        false => Err(UpcastError::Type {
            from_type: from.to_string(),
            answered: answered.to_string(),
        }),
    }
}

/// The one answer of a lone payload.
fn lone(answers: Vec<Upcasted>) -> Result<Any, UpcastError> {
    let mut lone = None;
    for answer in answers {
        match (answer.key, answer.payload) {
            (Some(upcasted::Key::NoSequence(_)), Some(_)) if lone.is_some() => {
                return Err(keys(None, RuleProblem::Repeated));
            }
            (Some(upcasted::Key::NoSequence(_)), Some(payload)) => lone = Some(payload),
            (Some(upcasted::Key::Sequence(at)), _) => {
                return Err(keys(Some(at.sequence), RuleProblem::Unrequested));
            }
            _ => return Err(keys(None, RuleProblem::Unanswered)),
        }
    }
    lone.ok_or(keys(None, RuleProblem::Unanswered))
}

fn keys(at: Option<u64>, problem: RuleProblem) -> UpcastError {
    UpcastError::Keys { at, problem }
}

/// `answer` put in the place of `events`, the pages sent, through
/// angzarr-proto's [`splice`](angzarr_proto::split::splice): each page keeps
/// its sequence and its `EventMeta`, its event replaced by the payload its
/// sequence is answered with, or by its split's parts, (n, 0) carrying the
/// count, consecutive and in part order (decision 14.123). An answer whose
/// keys are not exactly the sent pages' (each once, a split whole) is the
/// rule's bug (C-0821), as is a payload of a type its page's chain does not
/// end in.
fn spliced(
    routes: &Routes,
    events: &[EventPage],
    answer: UpcastResponse,
) -> Result<Vec<EventPage>, UpcastError> {
    let sent_type = |at: u64| {
        (events.iter())
            .find(|page| page.plain_sequence() == at)
            .and_then(|page| routed(routes, page))
    };
    let keyed = (answer.pages.into_iter())
        .map(|answer| match (answer.key, answer.payload) {
            (Some(upcasted::Key::Sequence(at)), Some(payload)) => {
                if let Some(from) = sent_type(at.sequence) {
                    produced(routes, from, &payload)?;
                }
                Ok((at, payload))
            }
            (Some(upcasted::Key::Sequence(at)), None) => {
                Err(keys(Some(at.sequence), RuleProblem::Unanswered))
            }
            _ => Err(keys(None, RuleProblem::Unrequested)),
        })
        .collect::<Result<Vec<_>, _>>()?;
    angzarr_proto::split::splice(events, keyed)
        .map_err(|unspliced| keys(Some(unspliced.at.sequence), unspliced.problem))
}

/// `pages` in order, each page `was_sent` replaced by `upcast`'s pages of
/// its sequence (its parts, in order), every other page kept: moved when
/// owned, copied only when borrowed.
fn in_place<'p>(
    pages: impl IntoIterator<Item = Cow<'p, EventPage>>,
    was_sent: impl Fn(&EventPage) -> bool,
    upcast: Vec<EventPage>,
) -> Vec<EventPage> {
    let mut parts = upcast.into_iter().peekable();
    let mut out = Vec::new();
    for page in pages {
        if !was_sent(&page) {
            out.push(page.into_owned());
            continue;
        }
        let at = page.plain_sequence();
        while let Some(part) = parts.next_if(|part| part.plain_sequence() == at) {
            out.push(part);
        }
    }
    out
}

#[cfg(test)]
#[path = "upcast.test.rs"]
mod tests;

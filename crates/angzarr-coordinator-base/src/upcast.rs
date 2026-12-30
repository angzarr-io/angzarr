//! Asking an upcaster and checking what it answers, the one place for every
//! runtime.
//!
//! Every payload a coordinator hands on is [upcast] first, through its
//! aggregate's one upcaster: an [`UpcasterService`], in process or over
//! gRPC. [`upcast_pages`] asks it for a stream's pages, one call for each load,
//! and [`upcast_input`] for one command's or fact's payload. Both send only the payloads a rule
//! of its description takes ([`Routes`], decision 14.155), and hold the
//! answer to the contract (upcasting.md sections 5 to 8): every
//! requested event answered with exactly one, nothing else answered, each
//! of the type the rules produce from the type sent. Anything else is the
//! upcaster's rule bug.
//!
//! [`UpcastPages`] is what a reader outside the coordinator (the read engine)
//! holds: whoever holds the upcasters and their descriptions answers it.
//!
//! [upcast]: https://github.com/angzarr-io/angzarr/blob/main/docs/prior-art.md#upcasting

use std::borrow::Cow;
use std::collections::{BTreeMap, BTreeSet};
use std::fmt;

use angzarr_ports::tombstone;
use angzarr_proto::v1::{event_page, AngzarrReason, EventPage, Serialization, UpcastRule};
use angzarr_proto::{Any, BoxFuture, Deadline, MaybeSend, MaybeSync};
use angzarr_proto_component::v1::{
    upcast_request, upcast_response, UpcastCall, UpcastRequest, UpcastResponse, UpcasterService,
};
use coded_diagnostic::{code, Arg, Diagnostic, Report};

use crate::CodedError;

/// How an upcaster's answer breaks the contract (upcasting.md, sections 5
/// and 6).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum RuleProblem {
    /// A requested event (or the lone payload) has no answer.
    Unanswered,
    /// An answer for something not requested.
    Unrequested,
    /// The same event answered twice.
    Repeated,
}

impl RuleProblem {
    /// As an arg.
    pub fn as_str(&self) -> &'static str {
        match self {
            RuleProblem::Unanswered => "unanswered",
            RuleProblem::Unrequested => "unrequested",
            RuleProblem::Repeated => "repeated",
        }
    }
}

/// Stored pages in the shapes their aggregate declares now: the pages of an
/// `aggregate` stream in, each upcast as [`upcast_pages`] upcasts it.
/// Object-safe.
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

    /// Whether a rule takes any of `pages`: only then is the upcaster asked.
    pub fn takes_any(&self, pages: &[EventPage]) -> bool {
        pages.iter().any(|page| routed(self, page).is_some())
    }

    /// The type `from`'s chain ends in: the one reached from it through the
    /// rules that no rule takes. An answer to a payload of `from` of any other
    /// type (`from` itself among them) is the upcaster's rule bug. `None` for a
    /// type no rule takes, and for a chain that never ends.
    pub fn end(&self, from: &str) -> Option<&str> {
        let mut seen = BTreeSet::new();
        let mut rule = self.rule(from)?;
        while seen.insert(rule.from_type.as_str()) {
            match self.rule(&rule.to_type) {
                None => return Some(&rule.to_type),
                Some(next) => rule = next,
            }
        }
        None
    }
}

/// Why a payload could not be upcast.
#[derive(Clone, Debug, PartialEq)]
pub enum UpcastError {
    /// The upcaster did not answer: it was not reached, it ended or broke off
    /// before the end, it ran out of its time, or it crashed. Its failure as a
    /// report (code and args). Retry.
    Unavailable { cause: Report },
    /// The upcaster answered a status, whichever: the failure of the rule it
    /// ran, a bug. `at` is the sequence of the event that it fails on, and
    /// `source` the type it was sent. `at` is `None` for a lone payload, and where it
    /// failed on several events and on none of them alone (a request over the size
    /// that the transport takes, a rule that failed once): `source` is then only the
    /// type that the request began with.
    Failed {
        at: Option<u64>,
        source: String,
        error: CodedError,
    },
    /// The upcaster answered, but not the payloads asked: its rule bug, `at`
    /// the plain sequence it is about, `None` for the lone payload's.
    Keys {
        at: Option<u64>,
        problem: RuleProblem,
    },
    /// The upcaster answered a payload of type `from_type` with one of type
    /// `answered`, which its rules do not produce from it: its rule bug
    /// (decision 14.155). `at` is the event's sequence, `None` for a lone
    /// payload.
    Type {
        at: Option<u64>,
        from_type: String,
        answered: String,
    },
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
            UpcastError::Failed { at, source, error } => vec![
                ("at", place(*at)),
                ("source", source.as_str().into()),
                ("reason", error.key.as_str().into()),
            ],
            UpcastError::Keys { at, problem } => {
                vec![("at", place(*at)), ("problem", problem.as_str().into())]
            }
            UpcastError::Type {
                at,
                from_type,
                answered,
            } => vec![
                ("at", place(*at)),
                ("from_type", from_type.as_str().into()),
                ("answered", answered.as_str().into()),
            ],
        }
    }
}

/// The sequence `at` as an arg; `no_sequence` for a lone payload's.
fn place(at: Option<u64>) -> Arg {
    Arg::Str(at.map_or_else(|| "no_sequence".to_string(), |at| at.to_string()))
}

impl std::error::Error for UpcastError {}

/// One of every variant, each once: [`crate::diagnostic_samples`].
pub(crate) fn samples() -> Vec<UpcastError> {
    vec![
        UpcastError::Unavailable {
            cause: Report::new("annals-upcaster-io").arg("errno", 111u64),
        },
        UpcastError::Failed {
            at: Some(6),
            source: "player.v0.Seated".to_string(),
            error: CodedError::new(crate::Code::Internal, "player-upcast-bad-version", []),
        },
        UpcastError::Keys {
            at: None,
            problem: RuleProblem::Unanswered,
        },
        UpcastError::Type {
            at: None,
            from_type: "player.v0.Seated".to_string(),
            answered: "player.v0.Seated".to_string(),
        },
    ]
}

/// A business message, and how its bytes were made.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct Written {
    /// The message, packed.
    pub payload: Any,
    /// Its format, as its page carries it.
    pub serialization: Option<Serialization>,
}

/// `input`, an incoming command's or fact's payload, upcast through `upcaster`
/// (decision 14.39) when a rule of `routes` takes its type, else
/// as sent, with no call (decision 14.155): sent alone, with no page and no
/// sequence, and answered as one payload keyed `NoSequence` (C-0820;
/// decision 14.97) of the type its chain ends in.
pub async fn upcast_input(
    upcaster: &dyn UpcasterService,
    routes: &Routes,
    input: Written,
) -> Result<Written, UpcastError> {
    let from = type_name(&input.payload).to_string();
    if !routes.takes(&from) {
        return Ok(input);
    }
    let sent = UpcastRequest {
        input: Some(upcast_request::Input::LonePayload(input.payload)),
        serialization: input.serialization,
    };
    let answer = ask(upcaster, (None, &from), vec![sent]).await?;
    let written = lone(answer)?;
    produced(routes, (None, &from), &written.payload)?;
    Ok(written)
}

/// `pages` of a stream, read from the store, upcast through
/// `upcaster` (decision 14.39): only the pages whose type a rule of `routes`
/// takes are sent, in one call (decision 14.155), the answer keyed by
/// sequence, never by position (C-0819; decision 14.96), held to the types
/// the rules produce, each payload put in the page of its sequence, which
/// keeps its sequence and its `EventMeta`; every other page is kept. No page
/// to send, no call, and `pages` back as they came.
pub async fn upcast_pages<'p>(
    upcaster: &dyn UpcasterService,
    routes: &Routes,
    pages: Cow<'p, [EventPage]>,
) -> Result<Cow<'p, [EventPage]>, UpcastError> {
    let events: Vec<EventPage> = (pages.iter())
        .filter(|page| routed(routes, page).is_some())
        .cloned()
        .collect();
    if events.is_empty() {
        return Ok(pages);
    }
    let answer = match ask_pages(upcaster, routes, &events).await {
        Err(failed @ UpcastError::Failed { .. }) if events.len() > 1 => {
            return Err(failed_on(upcaster, routes, (&events, failed)).await)
        }
        answer => answer?,
    };
    let mut answered = answered(routes, &pages, answer)?;
    let mut pages = pages.into_owned();
    for page in &mut pages {
        if let Some(written) = answered.remove(&page.plain_sequence()) {
            page.body = Some(event_page::Body::Event(written.payload));
            page.serialization = written.serialization;
        }
    }
    Ok(Cow::Owned(pages))
}

/// `upcaster`'s answer to `events`, which its rules take ([`ask`]).
async fn ask_pages(
    upcaster: &dyn UpcasterService,
    routes: &Routes,
    events: &[EventPage],
) -> Result<Vec<UpcastResponse>, UpcastError> {
    let first = events.first();
    let at = first.map(EventPage::plain_sequence);
    let from = first.and_then(|page| routed(routes, page));
    let sent = events.iter().map(|page| UpcastRequest {
        input: Some(upcast_request::Input::Event(page.clone())),
        serialization: None,
    });
    ask(upcaster, (at, from.unwrap_or_default()), sent.collect()).await
}

/// `failed`, a rule's failure on one of `events`, as it is on that event alone: an
/// upcaster refuses a call as a whole and does not say for which event, so it is
/// asked again for half of them, and half of those, a dozen times for thousands. The
/// search is made at each load of such a stream: nothing remembers what it found.
/// A failure that comes with no event alone names none.
async fn failed_on(
    upcaster: &dyn UpcasterService,
    routes: &Routes,
    (mut events, mut failed): (&[EventPage], UpcastError),
) -> UpcastError {
    while events.len() > 1 {
        let (first, rest) = events.split_at(events.len() / 2);
        events = match ask_pages(upcaster, routes, first).await {
            Ok(_) => rest,
            Err(UpcastError::Failed { .. }) => first,
            Err(away) => return away,
        };
    }
    if let Err(alone) = ask_pages(upcaster, routes, events).await {
        return alone;
    }
    if let UpcastError::Failed { at, .. } = &mut failed {
        *at = None;
    }
    failed
}

/// `upcaster`'s answer to `payloads`, the first of type `from`, at the
/// sequence `at` if it is an event. A status that it answers itself is the failure
/// of the rule it ran, whatever its code (upcasting.md section 5): only a call
/// that it did not answer is made again.
async fn ask(
    upcaster: &dyn UpcasterService,
    (at, from): (Option<u64>, &str),
    payloads: Vec<UpcastRequest>,
) -> Result<Vec<UpcastResponse>, UpcastError> {
    let call = UpcastCall { payloads };
    match upcaster.upcast(&call, Deadline::NONE).await {
        Ok(answer) => Ok(answer),
        Err(error) if is_unanswered(&error) => Err(UpcastError::Unavailable {
            cause: report(error),
        }),
        Err(error) => Err(UpcastError::Failed {
            at,
            source: from.to_string(),
            error,
        }),
    }
}

/// Whether `error` says that the upcaster gave no answer, as whoever called it
/// says it, or that it crashed; or that it has not the format of what it was sent.
fn is_unanswered(error: &CodedError) -> bool {
    let of_the_caller = [
        AngzarrReason::HandlerUnavailable,
        AngzarrReason::FormatUnsupported,
    ];
    of_the_caller
        .iter()
        .any(|key| error.key == key.as_str_name())
        || error.is_crash()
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
/// rule of `routes` takes, never a meta-event or a delete's tombstone.
fn routed<'p>(routes: &Routes, page: &'p EventPage) -> Option<&'p str> {
    match &page.body {
        Some(event_page::Body::Event(event)) if !tombstone::is(page) => {
            Some(type_name(event)).filter(|name| routes.takes(name))
        }
        _ => None,
    }
}

/// Refused unless `answered`, the upcaster's answer to a payload of type
/// `from`, at the sequence `at` if it is an event, is of the type `from`'s chain ends in (decision 14.155): any other
/// (`from` unchanged among them) is the rule's bug.
fn produced(
    routes: &Routes,
    (at, from): (Option<u64>, &str),
    answered: &Any,
) -> Result<(), UpcastError> {
    let answered = type_name(answered);
    match routes.end(from) == Some(answered) {
        true => Ok(()),
        false => Err(UpcastError::Type {
            at,
            from_type: from.to_string(),
            answered: answered.to_string(),
        }),
    }
}

/// The one answer of a lone payload.
fn lone(answers: Vec<UpcastResponse>) -> Result<Written, UpcastError> {
    use upcast_response::Key;
    let mut lone = None;
    for answer in answers {
        match (answer.key, answer.payload) {
            (Some(Key::NoSequence(_)), Some(_)) if lone.is_some() => {
                return Err(keys(None, RuleProblem::Repeated));
            }
            (Some(Key::NoSequence(_)), Some(payload)) => {
                lone = Some(Written {
                    payload,
                    serialization: answer.serialization,
                });
            }
            (Some(Key::Sequence(at)), _) => {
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

/// The payload `answer` gives for each of `pages` that was sent, by its
/// sequence. An answer whose keys are not exactly the sent pages', each
/// once, is the rule's bug (C-0821, C-1003), as is a payload of a type its
/// page's chain does not end in.
fn answered(
    routes: &Routes,
    pages: &[EventPage],
    answer: Vec<UpcastResponse>,
) -> Result<BTreeMap<u64, Written>, UpcastError> {
    let mut owed: BTreeMap<u64, &str> = (pages.iter())
        .filter_map(|page| Some((page.plain_sequence(), routed(routes, page)?)))
        .collect();
    let mut answered = BTreeMap::new();
    for entry in answer {
        let Some(upcast_response::Key::Sequence(at)) = entry.key else {
            return Err(keys(None, RuleProblem::Unrequested));
        };
        let at = at.sequence;
        let payload = (entry.payload).ok_or(keys(Some(at), RuleProblem::Unanswered))?;
        let from = owed.remove(&at).ok_or_else(|| {
            let problem = match answered.contains_key(&at) {
                true => RuleProblem::Repeated,
                false => RuleProblem::Unrequested,
            };
            keys(Some(at), problem)
        })?;
        produced(routes, (Some(at), from), &payload)?;
        let serialization = entry.serialization;
        answered.insert(
            at,
            Written {
                payload,
                serialization,
            },
        );
    }
    match owed.first_key_value() {
        Some((at, _)) => Err(keys(Some(*at), RuleProblem::Unanswered)),
        None => Ok(answered),
    }
}

#[cfg(test)]
#[path = "upcast.test.rs"]
mod tests;

//! Upcasting by type URL (decision 14.39): the kernel's own, the router
//! has none. Every payload the kernel hands on is upcast first, through
//! the aggregate's [`UpcastPort`]: its upcaster sidecar, or an in-process
//! [`Upcaster`], called directly under the same contract.
//!
//! **The chain.** Rules are kept in registration order. Every rule whose
//! source type matches the payload's *current* type applies, and its output
//! is the next rule's input, so V1 → V2 → V3 composes; the chain stops when
//! no later rule matches. Other types pass through unchanged.
//!
//! **Splits** (decision 14.123, upcasting.md §7). A split rule
//! ([`Upcaster::split`]) answers a stored event's parts; each part goes on
//! through the rules after it, so a part may be split again. The parts take
//! the stored event's place, (n, 0) carrying the count, consecutive and in
//! part order, in one book, each with the stored meta: whatever the port,
//! the kernel splices its answer through angzarr-proto's
//! [`splice`](angzarr_proto::split::splice). A policy is handed a split's
//! parts in one book, each output's trigger the part it names; every
//! position passes the stored event once, after all its parts. A rule's
//! source is a fully-qualified type name (`pkg.v1.Foo`), compared with the
//! type URL's name ([`type_name`](super::type_name)).
//!
//! **Events and commands, one chain.** The same rules run on a stored
//! event's payload at read time and on a command's (or fact's) payload
//! before it is decoded. Upcasting commands is **discouraged**: it hides
//! stale clients, which keep working so nobody upgrades them, and it is
//! machinery for data that is never stored. Prefer evolving a command
//! compatibly (add fields), or decoding both versions in the aggregate for a
//! transition; upcast a command only as a migration aid with a planned
//! removal. Event upcasters are permanent; stored events never go away.
//!
//! **Strict.** The chain passes an unknown type through and leaves the
//! consequence to whoever decodes, and the decode is strict: after
//! upcasting, a type the aggregate does not decode is refused naming its type
//! URL ([`KernelError::UnknownType`](super::KernelError::UnknownType) for a
//! command, [`KernelError::Unreadable`](super::KernelError::Unreadable) for
//! an event), never skipped. Typed rules ([`Upcaster::rule`]) record their
//! target type too, so [`Registry::check`](super::Registry::check) can
//! refuse a chain that cannot finish (a duplicate source, rules out of
//! order, a dead end) before anything is read.

use std::any::Any as AnyType;
use std::borrow::Cow;
use std::sync::Arc;

use angzarr_ports::tombstone;
use angzarr_proto::v1::EventPage;
use angzarr_proto::Any;
use angzarr_router::cpb::{self, upcast_request, upcasted, UpcastRequest, UpcastResponse};
use angzarr_router::send::BoxFuture;
use coded_diagnostic::Report;
use prost::{Message, Name};

use super::error::{ChainProblem, PayloadError, UpcastChainError, UpcastError};
use super::payload::{pack, type_name};

/// Transforms one payload to its next schema version.
pub type UpcastFn = Box<dyn Fn(&Any) -> Result<Any, UpcastError> + Send + Sync>;

/// What the kernel upcasts an incoming payload through (decision 14.39):
/// its component's upcaster sidecar, `UpcasterService.Upcast`'s body. An
/// in-process [`Upcaster`] is one, called directly under the same
/// contract, answering at once; angzarr-embedded-host's
/// `kind = "upcaster"` child is another, whose answer the kernel awaits.
/// Object-safe: the future is boxed ([`BoxFuture`]), `Send` on every target
/// but `wasm32`, as the router's dispatch twins' are.
pub trait UpcastPort: Send + Sync {
    /// Every page of `request` through the chain, for `request.aggregate`.
    fn upcast<'a>(
        &'a self,
        request: &'a UpcastRequest,
    ) -> BoxFuture<'a, Result<UpcastResponse, UpcastError>>;
}

impl UpcastPort for Upcaster {
    fn upcast<'a>(
        &'a self,
        request: &'a UpcastRequest,
    ) -> BoxFuture<'a, Result<UpcastResponse, UpcastError>> {
        Box::pin(std::future::ready(self.dispatch(request)))
    }
}

/// `payload`, an incoming command's or fact's, upcast through `port` for
/// `aggregate` (decision 14.39): sent alone, as a lone payload with no page
/// and no sequence, and answered as one payload keyed `NoSequence`
/// (C-0820; decision 14.97). Any other answer is the rule's bug
/// ([`UpcastError::AnswerKeys`]).
pub(crate) async fn upcast_input(
    port: &dyn UpcastPort,
    aggregate: &str,
    payload: &Any,
) -> Result<Any, UpcastError> {
    let request = UpcastRequest {
        aggregate: aggregate.to_string(),
        input: Some(upcast_request::Input::LonePayload(payload.clone())),
    };
    let mut answered = port.upcast(&request).await?.pages.into_iter();
    match (answered.next(), answered.next()) {
        (
            Some(cpb::Upcasted {
                key: Some(upcasted::Key::NoSequence(_)),
                payload: Some(payload),
            }),
            None,
        ) => Ok(payload),
        _ => Err(UpcastError::AnswerKeys),
    }
}

/// `pages` of an `aggregate` stream, read from the store, upcast through
/// `port` (decision 14.39): sent as one request, the answer keyed by
/// sequence, never by position (C-0819; decision 14.96), and spliced
/// ([`spliced`]). No pages to send, no request.
pub(crate) async fn upcast_pages(
    port: &dyn UpcastPort,
    aggregate: &str,
    pages: &[EventPage],
) -> Result<Vec<EventPage>, UpcastError> {
    let Some(request) = pages_request(aggregate, pages) else {
        return Ok(pages.to_vec());
    };
    let answer = port.upcast(&request).await?;
    let events = match request.input {
        Some(upcast_request::Input::Pages(sent)) => sent.events,
        _ => Vec::new(),
    };
    let upcast = spliced(&events, answer)?;
    Ok(in_place(pages.iter().map(Cow::Borrowed), sent, upcast))
}

/// What an aggregate's payloads are upcast through, as the kernel holds it:
/// the port, and, when the port is an in-process [`Upcaster`], its rules,
/// so a page no rule names is never copied to be sent.
#[derive(Clone)]
pub(crate) struct Upcasting {
    port: Arc<dyn UpcastPort>,
    rules: Option<Arc<Upcaster>>,
}

impl Upcasting {
    /// Through `port`; its rules are known when it is an [`Upcaster`].
    pub(crate) fn of<P: UpcastPort + 'static>(port: Arc<P>) -> Upcasting {
        let shared: Arc<dyn AnyType + Send + Sync> = port.clone();
        Upcasting {
            port,
            rules: shared.downcast::<Upcaster>().ok(),
        }
    }

    /// The port, as [`UpcastPort`] answers it.
    pub(crate) fn port(&self) -> &dyn UpcastPort {
        &*self.port
    }

    /// `pages` of an `aggregate` stream, lent, upcast as
    /// [`Upcasting::pages`] upcasts them: lent back as they are when an
    /// in-process upcaster's rules name none of them.
    pub(crate) async fn lent<'p>(
        &self,
        aggregate: &str,
        pages: &'p [EventPage],
    ) -> Result<Cow<'p, [EventPage]>, UpcastError> {
        match &self.rules {
            Some(rules) => rules.upcast_stored(pages),
            None => upcast_pages(self.port(), aggregate, pages)
                .await
                .map(Cow::Owned),
        }
    }

    /// The port when it is an in-process [`Upcaster`].
    pub(crate) fn in_process(&self) -> Option<&Upcaster> {
        self.rules.as_deref()
    }

    /// `pages` of an `aggregate` stream upcast, as [`upcast_pages`] answers
    /// them. Through an in-process [`Upcaster`], only the pages its rules
    /// name are copied and run; every other page is handed back as it came,
    /// moved, and `pages` whole when no rule names any of them (an upcaster
    /// of another aggregate names none of its pages, as its
    /// [`dispatch`](Upcaster::dispatch) answers them unchanged).
    pub(crate) async fn pages(
        &self,
        aggregate: &str,
        pages: Vec<EventPage>,
    ) -> Result<Vec<EventPage>, UpcastError> {
        match &self.rules {
            Some(rules) if rules.aggregate() == aggregate => rules.upcast_owned(pages),
            Some(_) => Ok(pages),
            None => upcast_pages(self.port(), aggregate, &pages).await,
        }
    }
}

/// Whether `page` is sent to be upcast: an event, never a meta-event or a
/// purge's tombstone.
fn sent(page: &EventPage) -> bool {
    angzarr_router::page_event(page).is_some() && !tombstone::is(page)
}

/// The request upcasting the event pages of `pages`; `None` when there
/// are none.
fn pages_request(aggregate: &str, pages: &[EventPage]) -> Option<UpcastRequest> {
    let events: Vec<EventPage> = pages.iter().filter(|page| sent(page)).cloned().collect();
    (!events.is_empty()).then(|| UpcastRequest {
        aggregate: aggregate.to_string(),
        input: Some(upcast_request::Input::Pages(cpb::UpcastPages { events })),
    })
}

/// `answer` put in the place of `events`, the pages sent, through
/// angzarr-proto's [`splice`](angzarr_proto::split::splice): each page
/// keeps its sequence and its `EventMeta`, its event replaced by the
/// payload its sequence is answered with, or by its split's parts, (n, 0)
/// carrying the count, consecutive and in part order (decision 14.123). An
/// answer whose keys are not exactly the sent pages' (each once, a split
/// whole) is the rule's bug (C-0821, [`UpcastError::AnswerKeys`]).
fn spliced(events: &[EventPage], answer: UpcastResponse) -> Result<Vec<EventPage>, UpcastError> {
    let keyed = (answer.pages.into_iter())
        .map(|answer| match (answer.key, answer.payload) {
            (Some(upcasted::Key::Sequence(at)), Some(payload)) => Ok((at, payload)),
            _ => Err(UpcastError::AnswerKeys),
        })
        .collect::<Result<Vec<_>, _>>()?;
    angzarr_proto::split::splice(events, keyed).map_err(|_| UpcastError::AnswerKeys)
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

/// One split: a stored event's payload to its parts, in order (decision
/// 14.123).
pub type SplitFn = Box<dyn Fn(&Any) -> Result<Vec<Any>, UpcastError> + Send + Sync>;

/// What a rule does with a payload of its source type: brings it to one
/// newer shape, or splits it into parts.
enum Transform {
    One(UpcastFn),
    Split(SplitFn),
}

/// One rule: its source type's full name, its target's when known (typed
/// rules), and the transform.
struct Rule {
    source: String,
    target: Option<String>,
    transform: Transform,
}

/// The rule table for one aggregate.
pub struct Upcaster {
    name: String,
    aggregate: String,
    rules: Vec<Rule>,
}

impl Upcaster {
    /// An empty upcaster named `name`, for `aggregate`: what an aggregate with
    /// nothing to upcast registers.
    pub fn new(name: impl Into<String>, aggregate: impl Into<String>) -> Self {
        Upcaster {
            name: name.into(),
            aggregate: aggregate.into(),
            rules: Vec::new(),
        }
    }

    /// Registers a rule transforming payloads of the fully-qualified
    /// `source_type`. Its target is not known, so
    /// [`Registry::check`](super::Registry::check) cannot follow it.
    pub fn on_event(
        mut self,
        source_type: &str,
        thunk: impl Fn(&Any) -> Result<Any, UpcastError> + Send + Sync + 'static,
    ) -> Self {
        self.rules.push(Rule {
            source: source_type.to_string(),
            target: None,
            transform: Transform::One(Box::new(thunk)),
        });
        self
    }

    /// Registers a typed rule from `From` to `To`: unpack `From`, run
    /// `step`, pack `To` ([`pack`](super::pack)). A step that cannot convert
    /// returns the aggregate's own error as a report.
    pub fn rule<From, To>(self, step: fn(From) -> Result<To, Report>) -> Self
    where
        From: Message + Name + Default + 'static,
        To: Message + Name + 'static,
    {
        let source = From::full_name();
        let transform = {
            let source = source.clone();
            move |any: &Any| {
                let from = decoded::<From>(any)?;
                let to = step(from).map_err(|error| UpcastError::Rule {
                    source: source.clone(),
                    error,
                })?;
                Ok(pack(&to))
            }
        };
        let mut upcaster = self;
        upcaster.rules.push(Rule {
            source,
            target: Some(To::full_name()),
            transform: Transform::One(Box::new(transform)),
        });
        upcaster
    }

    /// Registers a split rule from `From` (decision 14.123): unpack
    /// `From`, run `step`, and answer its parts, in order, each in a newer
    /// shape. Each part goes on through the rules registered after this
    /// one, so a part may be split again. A stored event is answered as its
    /// parts, keyed (n, 0), (n, 1), ...; a lone command or fact payload
    /// cannot split ([`UpcastError::LoneSplit`]). Its target is not one
    /// type, so [`Registry::check`](super::Registry::check) does not follow
    /// it.
    pub fn split<From>(mut self, step: fn(From) -> Result<Vec<Any>, Report>) -> Self
    where
        From: Message + Name + Default + 'static,
    {
        let source = From::full_name();
        let transform = {
            let source = source.clone();
            move |any: &Any| {
                let from = decoded::<From>(any)?;
                step(from).map_err(|error| UpcastError::Rule {
                    source: source.clone(),
                    error,
                })
            }
        };
        self.rules.push(Rule {
            source,
            target: None,
            transform: Transform::Split(Box::new(transform)),
        });
        self
    }

    /// The component name.
    pub fn name(&self) -> &str {
        &self.name
    }

    /// The aggregate whose payloads this upcaster transforms.
    pub fn aggregate(&self) -> &str {
        &self.aggregate
    }

    /// The registered source types, in registration order.
    pub fn source_types(&self) -> Vec<&str> {
        self.rules.iter().map(|r| r.source.as_str()).collect()
    }

    /// Runs one payload (a command's or fact's, or an unsplit stored
    /// event's) through the rule chain. A split is [`UpcastError::LoneSplit`]:
    /// a lone payload has no sequence to split under (decision 14.97).
    pub fn upcast_event(&self, event: &Any) -> Result<Any, UpcastError> {
        let mut parts = self.upcast_parts(event)?;
        match parts.len() {
            1 => Ok(parts.remove(0)),
            parts => Err(UpcastError::LoneSplit {
                source: type_name(&event.type_url).to_string(),
                parts,
            }),
        }
    }

    /// One stored event's payload through the rule chain: its parts in
    /// order, one unless a split rule applies.
    pub fn upcast_parts(&self, event: &Any) -> Result<Vec<Any>, UpcastError> {
        self.bring_on(event.clone(), 0)
    }

    /// `current` through the rules from the `from`-th on, in registration
    /// order: each rule whose source is its type then applies. A split's
    /// parts each go on from the rule after it.
    fn bring_on(&self, mut current: Any, from: usize) -> Result<Vec<Any>, UpcastError> {
        for (index, rule) in self.rules.iter().enumerate().skip(from) {
            if type_name(&current.type_url) != rule.source {
                continue;
            }
            match &rule.transform {
                Transform::One(transform) => current = transform(&current)?,
                Transform::Split(split) => {
                    let mut parts = Vec::new();
                    for part in split(&current)? {
                        parts.extend(self.bring_on(part, index + 1)?);
                    }
                    return Ok(parts);
                }
            }
        }
        Ok(vec![current])
    }

    /// `pages` of a stream of its aggregate through the rule chain, as
    /// [`upcast_pages`] has a port's answer: each page's event replaced by
    /// its payload, or by its split's parts in its place. `pages` as they
    /// are, borrowed, when no rule names any of them.
    pub(crate) fn upcast_stored<'p>(
        &self,
        pages: &'p [EventPage],
    ) -> Result<Cow<'p, [EventPage]>, UpcastError> {
        match pages.iter().any(|page| self.names(page)) {
            false => Ok(Cow::Borrowed(pages)),
            true => self.upcast_owned(pages.to_vec()).map(Cow::Owned),
        }
    }

    /// `pages` of a stream of its aggregate through the rule chain, as
    /// [`upcast_stored`](Upcaster::upcast_stored): only the pages a rule
    /// names are copied and run, every other page moved through as it came.
    pub(crate) fn upcast_owned(
        &self,
        pages: Vec<EventPage>,
    ) -> Result<Vec<EventPage>, UpcastError> {
        let named: Vec<EventPage> = (pages.iter())
            .filter(|page| self.names(page))
            .cloned()
            .collect();
        if named.is_empty() {
            return Ok(pages);
        }
        let answer = UpcastResponse {
            pages: self.answered(true, &named)?,
        };
        let upcast = spliced(&named, answer)?;
        Ok(in_place(
            pages.into_iter().map(Cow::Owned),
            |page| self.names(page),
            upcast,
        ))
    }

    /// Whether a rule names `page`'s event: a page sent to be upcast whose
    /// type is some rule's source. A page no rule names comes through the
    /// chain unchanged.
    fn names(&self, page: &EventPage) -> bool {
        let Some(event) = angzarr_router::page_event(page).filter(|_| sent(page)) else {
            return false;
        };
        let name = type_name(&event.type_url);
        self.rules.iter().any(|rule| rule.source == name)
    }

    /// Each of `events`' event through the rule chain when `mine`, else as
    /// it is, keyed by its sequence ([`keyed_parts`]).
    fn answered(
        &self,
        mine: bool,
        events: &[EventPage],
    ) -> Result<Vec<cpb::Upcasted>, UpcastError> {
        let mut answered = Vec::with_capacity(events.len());
        for page in events {
            let Some(event) = angzarr_router::page_event(page) else {
                continue;
            };
            let parts = match mine {
                true => self.upcast_parts(event)?,
                false => vec![event.clone()],
            };
            answered.extend(keyed_parts(page.plain_sequence(), parts));
        }
        Ok(answered)
    }

    /// `UpcasterService.Upcast`'s body: each page's event through the rule
    /// chain, answered keyed by its sequence, a split's parts keyed (n, 0),
    /// (n, 1), ... with the count on (n, 0) (decision 14.123), or a lone
    /// payload keyed `NoSequence` (decisions 14.96 and 14.97); a request
    /// for another aggregate unchanged.
    pub fn dispatch(&self, request: &UpcastRequest) -> Result<UpcastResponse, UpcastError> {
        let mine = request.aggregate == self.aggregate;
        let pages = match &request.input {
            None => Vec::new(),
            Some(upcast_request::Input::LonePayload(payload)) => vec![cpb::Upcasted {
                key: Some(upcasted::Key::NoSequence(cpb::NoSequence {})),
                payload: Some(match mine {
                    true => self.upcast_event(payload)?,
                    false => payload.clone(),
                }),
            }],
            Some(upcast_request::Input::Pages(pages)) => self.answered(mine, &pages.events)?,
        };
        Ok(UpcastResponse { pages })
    }

    /// Check the typed rules can all run, given the type URLs the aggregate
    /// decodes: no two from one source, none registered before the rule
    /// producing its source, and every chain ending at a decodable type.
    /// Untyped rules ([`Upcaster::on_event`]) are not followed. Every
    /// problem is listed.
    pub fn check(&self, current: &[String]) -> Result<(), Vec<UpcastChainError>> {
        let problem = |problem| UpcastChainError {
            aggregate: self.aggregate.clone(),
            problem,
        };
        let typed: Vec<(usize, &str, &str)> = (self.rules.iter().enumerate())
            .filter_map(|(i, r)| Some((i, r.source.as_str(), r.target.as_deref()?)))
            .collect();
        let mut problems = Vec::new();
        for (n, &(i, source, _)) in typed.iter().enumerate() {
            if typed[..n].iter().any(|&(_, s, _)| s == source) {
                problems.push(problem(ChainProblem::Duplicate {
                    source: source.to_string(),
                }));
            }
            if let Some(&(_, produced_by, _)) =
                typed.iter().find(|&&(j, _, t)| j > i && t == source)
            {
                problems.push(problem(ChainProblem::OutOfOrder {
                    source: source.to_string(),
                    produced_by: produced_by.to_string(),
                }));
            }
        }
        // Each chain from its head (a source no typed rule produces), as a
        // payload of that type runs through the rules.
        let mut heads: Vec<&str> = Vec::new();
        for &(_, source, _) in &typed {
            if typed.iter().any(|&(_, _, t)| t == source) || heads.contains(&source) {
                continue;
            }
            heads.push(source);
            let mut at = source;
            let mut followed = true;
            for rule in &self.rules {
                if rule.source != at {
                    continue;
                }
                match &rule.target {
                    Some(target) => at = target,
                    None => {
                        followed = false;
                        break;
                    }
                }
            }
            if followed && !current.iter().any(|url| type_name(url) == at) {
                problems.push(problem(ChainProblem::DeadEnd {
                    source: source.to_string(),
                    ends_at: at.to_string(),
                }));
            }
        }
        if problems.is_empty() {
            Ok(())
        } else {
            Err(problems)
        }
    }
}

/// `parts` of the stored event at `sequence`, keyed: the plain sequence
/// for one, else (n, 0), (n, 1), ... with the count on (n, 0).
fn keyed_parts(sequence: u64, parts: Vec<Any>) -> Vec<cpb::Upcasted> {
    let count = match parts.len() {
        1 => None,
        n => u32::try_from(n).ok(),
    };
    (0u32..)
        .zip(parts)
        .map(|(sub, payload)| cpb::Upcasted {
            key: Some(upcasted::Key::Sequence(angzarr_proto::v1::Sequence {
                sequence,
                sub,
                sub_count: (sub == 0).then_some(count).flatten(),
            })),
            payload: Some(payload),
        })
        .collect()
}

/// `any` decoded as `From`, a rule's input.
fn decoded<From: Message + Default>(any: &Any) -> Result<From, UpcastError> {
    From::decode(&any.value[..]).map_err(|error| {
        UpcastError::Payload(PayloadError::Decode {
            type_url: any.type_url.clone(),
            error,
        })
    })
}

#[cfg(test)]
#[path = "upcast.test.rs"]
mod tests;

//! Upcasting by type URL (decision 14.39): the kernel's, on the rules of
//! angzarr-router's [`UpcasterDispatch`] (the component's router upcasts
//! nothing). Every payload the kernel hands on is upcast first, through
//! the aggregate's ONE upcaster, which every reader reads through: its
//! [`UpcastPort`], a sidecar, or an in-process [`Upcaster`], called
//! directly under the same contract.
//!
//! **Described, and routed by its description** (decision 14.155;
//! docs/design/upcasting.md §8). Each rule states the type it casts from
//! and the types it casts to, and the kernel sends the upcaster only the
//! payloads a rule takes: a page or input of any other type passes as
//! stored or sent, with no call, and a read whose pages are all current
//! calls nothing. Each answer is held to the types the rules produce from
//! the type sent ([`UpcastError::AnswerType`]). An in-process upcaster is
//! described by the rules registered with it; a sidecar by its answer to
//! `Describe` ([`super::upcast_rules`]).
//!
//! **The chain.** A payload is brought through the rule its type is taken
//! by, then the rule its new type is taken by, and so on (V1 to V2 to V3
//! composes); the chain stops at a type no rule takes, which is one of the
//! component's current types. A rule taking a current type, two rules
//! taking one type, and a chain not ending in current types (a rule onto
//! its own type, a cycle) are refused before anything is read (decision
//! 14.155): an in-process upcaster when it is registered
//! ([`Registry::upcast_with`](super::Registry::upcast_with)), a sidecar
//! when it is described.
//!
//! **Splits** (decision 14.123, upcasting.md §7). A split rule
//! ([`Upcaster::split`]) answers a stored event's parts; each part goes on
//! through the rule its own type is taken by, so a part may be split again.
//! The parts take the stored event's place, (n, 0) carrying the count,
//! consecutive and in part order, in one book, each with the stored meta:
//! whatever the port, the kernel splices its answer through angzarr-proto's
//! [`splice`](angzarr_proto::split::splice). A policy is handed a split's
//! parts in one book, each output's trigger the part it names; every
//! position passes the stored event once, after all its parts. A rule's
//! types are fully-qualified type names (`pkg.v1.Foo`), compared with the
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
//! **Strict.** After upcasting, a type the aggregate does not decode is
//! refused naming its type URL
//! ([`KernelError::UnknownType`](super::KernelError::UnknownType) for a
//! command, [`KernelError::Unreadable`](super::KernelError::Unreadable) for
//! an event), never skipped. A chain that cannot finish is refused at
//! registration (above), and [`Registry::check`](super::Registry::check)
//! checks every upcaster again against its aggregate's current types as
//! they are then.

use std::borrow::Cow;

use angzarr_ports::tombstone;
use angzarr_proto::v1::{EventPage, UpcasterDescriptor};
use angzarr_proto::Any;
use angzarr_router::cpb::{self, upcast_request, upcasted, UpcastRequest, UpcastResponse};
use angzarr_router::send::BoxFuture;
use angzarr_router::upcaster::{Rule, RuleFn, SplitBug, UpcasterDispatch};
use coded_diagnostic::Report;
use prost::{Message, Name};

use super::error::{PayloadError, UpcastError};
use super::payload::{pack, type_name};
use super::upcast_rules::Routes;

/// Transforms one payload to its next schema version.
pub type UpcastFn = RuleFn<UpcastError>;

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
/// `aggregate` (decision 14.39) when a rule of `routes` takes its type, else
/// as sent, with no call (decision 14.155): sent alone, as a lone payload
/// with no page and no sequence, and answered as one payload keyed
/// `NoSequence` (C-0820; decision 14.97) of a type its chain ends in. Any
/// other answer is the rule's bug ([`UpcastError::AnswerKeys`],
/// [`UpcastError::AnswerType`]).
pub(crate) async fn upcast_input(
    port: &dyn UpcastPort,
    routes: &Routes,
    aggregate: &str,
    payload: &Any,
) -> Result<Any, UpcastError> {
    let from = type_name(&payload.type_url);
    if !routes.takes(from) {
        return Ok(payload.clone());
    }
    let request = UpcastRequest {
        aggregate: aggregate.to_string(),
        input: Some(upcast_request::Input::LonePayload(payload.clone())),
    };
    let mut answered = port.upcast(&request).await?.pages.into_iter();
    let payload = match (answered.next(), answered.next()) {
        (
            Some(cpb::Upcasted {
                key: Some(upcasted::Key::NoSequence(_)),
                payload: Some(payload),
            }),
            None,
        ) => payload,
        _ => return Err(UpcastError::AnswerKeys),
    };
    produced(routes, from, &payload)?;
    Ok(payload)
}

/// `pages` of an `aggregate` stream, read from the store, upcast through
/// `port` (decision 14.39): only the pages whose type a rule of `routes`
/// takes are sent, as one request (decision 14.155), the answer keyed by
/// sequence, never by position (C-0819; decision 14.96), held to the types
/// the rules produce, and spliced in their places ([`spliced`]); every
/// other page is kept, moved when owned, lent back when lent. No page to
/// send, no request, and `pages` back as they came.
pub(crate) async fn upcast_pages<'p>(
    port: &dyn UpcastPort,
    routes: &Routes,
    aggregate: &str,
    pages: Cow<'p, [EventPage]>,
) -> Result<Cow<'p, [EventPage]>, UpcastError> {
    let events: Vec<EventPage> = (pages.iter())
        .filter(|page| routed(routes, page))
        .cloned()
        .collect();
    if events.is_empty() {
        return Ok(pages);
    }
    let request = UpcastRequest {
        aggregate: aggregate.to_string(),
        input: Some(upcast_request::Input::Pages(cpb::UpcastPages { events })),
    };
    let answer = port.upcast(&request).await?;
    let Some(upcast_request::Input::Pages(sent)) = request.input else {
        return Err(UpcastError::AnswerKeys);
    };
    let upcast = spliced(routes, &sent.events, answer)?;
    let kept: Vec<Cow<'_, EventPage>> = match pages {
        Cow::Borrowed(lent) => lent.iter().map(Cow::Borrowed).collect(),
        Cow::Owned(owned) => owned.into_iter().map(Cow::Owned).collect(),
    };
    Ok(Cow::Owned(in_place(
        kept,
        |page| routed(routes, page),
        upcast,
    )))
}

/// Whether `page` is sent to be upcast: an event ([`sent`]) whose type a
/// rule of `routes` takes.
fn routed(routes: &Routes, page: &EventPage) -> bool {
    sent(page)
        && angzarr_router::page_event(page)
            .is_some_and(|event| routes.takes(type_name(&event.type_url)))
}

/// Refused unless `answered`, the upcaster's answer to a payload of type
/// `from`, is of a type `from`'s chain ends in (decision 14.155): any other
/// (`from` unchanged among them) is the rule's bug.
fn produced(routes: &Routes, from: &str, answered: &Any) -> Result<(), UpcastError> {
    let answered = type_name(&answered.type_url);
    match routes.ends(from).contains(answered) {
        true => Ok(()),
        false => Err(UpcastError::AnswerType {
            from_type: from.to_string(),
            answered: answered.to_string(),
        }),
    }
}

/// Whether `page` is sent to be upcast: an event, never a meta-event or a
/// purge's tombstone.
fn sent(page: &EventPage) -> bool {
    angzarr_router::page_event(page).is_some() && !tombstone::is(page)
}

/// `answer` put in the place of `events`, the pages sent, through
/// angzarr-proto's [`splice`](angzarr_proto::split::splice): each page
/// keeps its sequence and its `EventMeta`, its event replaced by the
/// payload its sequence is answered with, or by its split's parts, (n, 0)
/// carrying the count, consecutive and in part order (decision 14.123). An
/// answer whose keys are not exactly the sent pages' (each once, a split
/// whole) is the rule's bug (C-0821, [`UpcastError::AnswerKeys`]), as is
/// a payload of a type its page's chain does not end in
/// ([`UpcastError::AnswerType`]).
fn spliced(
    routes: &Routes,
    events: &[EventPage],
    answer: UpcastResponse,
) -> Result<Vec<EventPage>, UpcastError> {
    let sent_type = |at: u64| {
        (events.iter())
            .find(|page| page.plain_sequence() == at)
            .and_then(angzarr_router::page_event)
            .map(|event| type_name(&event.type_url))
    };
    let keyed = (answer.pages.into_iter())
        .map(|answer| match (answer.key, answer.payload) {
            (Some(upcasted::Key::Sequence(at)), Some(payload)) => {
                if let Some(from) = sent_type(at.sequence) {
                    produced(routes, from, &payload)?;
                }
                Ok((at, payload))
            }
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

impl From<SplitBug> for UpcastError {
    /// [`UpcastError::LoneSplit`]: a split into no parts, or a lone
    /// payload's into several.
    fn from(bug: SplitBug) -> Self {
        UpcastError::LoneSplit {
            source: bug.source,
            parts: bug.parts,
        }
    }
}

/// The rule table for one aggregate: angzarr-router's [`UpcasterDispatch`],
/// the one implementation of an upcaster's rules, failing with
/// [`UpcastError`], with typed rules ([`Upcaster::rule`],
/// [`Upcaster::split`]). A rule's own failure is answered as it is.
pub struct Upcaster {
    rules: UpcasterDispatch<UpcastError>,
}

impl Upcaster {
    /// An empty upcaster named `name`, for `aggregate`: what an aggregate with
    /// nothing to upcast registers.
    pub fn new(name: impl Into<String>, aggregate: impl Into<String>) -> Self {
        Upcaster {
            rules: UpcasterDispatch::new(name, aggregate),
        }
    }

    /// `rule` registered for `source_type`, producing `to_types`.
    fn declare(self, source_type: &str, to_types: &[&str], rule: Rule<UpcastError>) -> Self {
        Upcaster {
            rules: self.rules.declare(source_type, to_types, rule),
        }
    }

    /// Registers a rule transforming payloads of the fully-qualified
    /// `source_type` into one of the fully-qualified `to_types`: what it
    /// is described as casting to (decision 14.155), which its every answer
    /// is held to.
    pub fn on_event(
        self,
        source_type: &str,
        to_types: &[&str],
        thunk: impl Fn(&Any) -> Result<Any, UpcastError> + Send + Sync + 'static,
    ) -> Self {
        self.declare(source_type, to_types, Rule::One(Box::new(thunk)))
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
        let to = To::full_name();
        self.declare(&source, &[&to], Rule::One(Box::new(transform)))
    }

    /// Registers a split rule from `From` (decision 14.123): unpack
    /// `From`, run `step`, and answer its parts, in order, each in a newer
    /// shape, at least one. Each part goes on through the rule its own type
    /// is taken by, so a part may be split again. A stored event is
    /// answered as its parts, keyed (n, 0), (n, 1), ...; a split into no
    /// parts, and a split of a lone command or fact payload, are the rule's
    /// bug ([`UpcastError::LoneSplit`]). `to_types` are the fully-qualified
    /// types of its parts: what it is described as casting to (decision
    /// 14.155).
    pub fn split<From>(self, to_types: &[&str], step: fn(From) -> Result<Vec<Any>, Report>) -> Self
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
        self.declare(&source, to_types, Rule::Split(Box::new(transform)))
    }

    /// The component name.
    pub fn name(&self) -> &str {
        self.rules.name()
    }

    /// The aggregate whose payloads this upcaster transforms.
    pub fn aggregate(&self) -> &str {
        self.rules.aggregate()
    }

    /// The registered source types, in registration order.
    pub fn source_types(&self) -> Vec<&str> {
        self.rules.source_types().collect()
    }

    /// Runs one payload (a command's or fact's, or an unsplit stored
    /// event's) through the rule chain. A split is [`UpcastError::LoneSplit`]:
    /// a lone payload has no sequence to split under (decision 14.97).
    pub fn upcast_event(&self, event: &Any) -> Result<Any, UpcastError> {
        self.rules.upcast(event)
    }

    /// Its description (decision 14.155): the aggregate it upcasts for and
    /// each rule, the type it casts from and the types it casts to, in
    /// registration order. What the kernel routes by and checks.
    pub fn descriptor(&self) -> UpcasterDescriptor {
        self.rules.described()
    }

    /// One stored event's payload through the rule chain: its parts in
    /// order, one unless a split rule applies.
    pub fn upcast_parts(&self, event: &Any) -> Result<Vec<Any>, UpcastError> {
        self.rules.upcast_parts(event)
    }

    /// `UpcasterService.Upcast`'s body ([`UpcasterDispatch::dispatch`]):
    /// each page's event through the rule chain, answered keyed by its
    /// sequence, a split's parts keyed (n, 0), (n, 1), ... with the count on
    /// (n, 0) (decision 14.123), or a lone payload keyed `NoSequence`
    /// (decisions 14.96 and 14.97); a request for another aggregate
    /// unchanged, by a table with no rules.
    pub fn dispatch(&self, request: &UpcastRequest) -> Result<UpcastResponse, UpcastError> {
        match request.aggregate == self.aggregate() {
            true => self.rules.dispatch(request),
            false => UpcasterDispatch::new(self.name(), &request.aggregate).dispatch(request),
        }
    }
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

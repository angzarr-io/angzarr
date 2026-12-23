//! Upcasting by type URL (decision 14.39): the kernel's, on the rules of
//! angzarr-router's [`UpcasterDispatch`] (the component's router upcasts
//! nothing). Every payload the kernel hands on is upcast first, through
//! the aggregate's ONE upcaster, which every reader reads through: its
//! [`UpcasterService`], a sidecar, or an in-process [`Upcaster`], called
//! directly under the same contract; angzarr-coordinator-base asks it and
//! checks its answer ([`angzarr_coordinator_base::upcast_pages`]).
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

use angzarr_coordinator_base::DiagnosticToWire as _;
use angzarr_proto::v1::UpcasterDescriptor;
use angzarr_proto::Any;
use angzarr_router::cpb::{UpcastRequest, UpcastResponse, UpcasterService};
use angzarr_router::error::{Code, CodedError};
use angzarr_router::send::BoxFuture;
use angzarr_router::upcaster::{Rule, RuleFn, SplitBug, UpcasterDispatch};
use angzarr_router::Deadline;
use coded_diagnostic::Report;
use prost::{Message, Name};

use super::error::{KernelError, PayloadError, UpcastError};
use super::payload::pack;

/// Transforms one payload to its next schema version.
pub type UpcastFn = RuleFn<UpcastError>;

impl UpcasterService for Upcaster {
    /// [`Upcaster::dispatch`], at once; a failure INTERNAL under its own
    /// code, one to retry ([`UpcastError::Unavailable`]) UNAVAILABLE.
    fn upcast<'a>(
        &'a self,
        request: &'a UpcastRequest,
        _deadline: Deadline,
    ) -> BoxFuture<'a, Result<UpcastResponse, CodedError>> {
        let answer = self.dispatch(request).map_err(|error| {
            let code = match error {
                UpcastError::Unavailable { .. } => Code::Unavailable,
                _ => Code::Internal,
            };
            CodedError::from_diagnostic(code, &error.to_wire())
        });
        Box::pin(std::future::ready(answer))
    }
}

impl From<angzarr_coordinator_base::UpcastError> for UpcastError {
    fn from(error: angzarr_coordinator_base::UpcastError) -> UpcastError {
        use angzarr_coordinator_base::UpcastError as Asked;
        match error {
            Asked::Unavailable { cause } => UpcastError::Unavailable { cause },
            Asked::Failed { source, error } => UpcastError::Rule {
                source,
                error: Report::of(&KernelError::Router(error)),
            },
            Asked::Keys { .. } => UpcastError::AnswerKeys,
            Asked::Type {
                from_type,
                answered,
            } => UpcastError::AnswerType {
                from_type,
                answered,
            },
        }
    }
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

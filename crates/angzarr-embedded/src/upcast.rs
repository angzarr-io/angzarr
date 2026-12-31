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
//! and the type it casts to, and the kernel sends the upcaster only the
//! payloads a rule takes: a page or input of any other type passes as
//! stored or sent, with no call, and a read whose pages are all current
//! calls nothing. Each answer is held to the type the rules produce from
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
//! One event is answered with exactly one, in its place and with its
//! stored meta. A rule's types are fully-qualified type names
//! (`pkg.v1.Foo`), compared with the type URL's name
//! ([`type_name`](super::type_name)).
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

use std::panic::{catch_unwind, AssertUnwindSafe};

use angzarr_coordinator_base::DiagnosticToWire as _;
use angzarr_proto::v1::UpcastRule;
use angzarr_proto::Any;
use angzarr_router::cpb::{UpcastCall, UpcastResponse, UpcasterService};
use angzarr_router::error::{Code, CodedError};
use angzarr_router::send::BoxFuture;
use angzarr_router::upcaster::{RuleFn, UpcasterDispatch};
use angzarr_router::Deadline;
use coded_diagnostic::Report;
use prost::{Message, Name};

use super::error::{KernelError, PayloadError, UpcastError};
use super::payload::pack;

/// Transforms one payload to its next schema version.
pub type UpcastFn = RuleFn<UpcastError>;

impl UpcasterService for Upcaster {
    /// [`Upcaster::dispatch`], at once; a failure INTERNAL under its own
    /// code, one to retry ([`UpcastError::Unavailable`]) UNAVAILABLE; a panic of a
    /// rule a crash ([`CodedError::panicked`]), as of one in another process.
    fn upcast<'a>(
        &'a self,
        call: &'a UpcastCall,
        _deadline: Deadline,
    ) -> BoxFuture<'a, Result<Vec<UpcastResponse>, CodedError>> {
        let answered = catch_unwind(AssertUnwindSafe(|| self.dispatch(call)));
        let Ok(answered) = answered else {
            return Box::pin(std::future::ready(Err(CodedError::panicked())));
        };
        let answer = answered.map_err(|error| {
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
        use angzarr_coordinator_base::{RuleProblem, UpcastError as Asked};
        let (at, error) = match error {
            Asked::Unavailable { cause } => {
                let handler = None;
                (None, UpcastError::Unavailable { handler, cause })
            }
            Asked::Failed { at, source, error } => {
                let error = Report::of(&KernelError::Router(error));
                (at, UpcastError::Rule { source, error })
            }
            // The event that it names is none that it was asked about.
            Asked::Keys {
                problem: RuleProblem::Unrequested,
                ..
            } => (None, UpcastError::AnswerKeys),
            Asked::Keys { at, .. } => (at, UpcastError::AnswerKeys),
            Asked::Type {
                at,
                from_type,
                answered,
            } => {
                let error = UpcastError::AnswerType {
                    from_type,
                    answered,
                };
                (at, error)
            }
        };
        match at {
            None => error,
            Some(sequence) => UpcastError::OfEvent {
                sequence,
                error: Box::new(error),
            },
        }
    }
}

/// The rule table for one aggregate: angzarr-router's [`UpcasterDispatch`],
/// the one implementation of an upcaster's rules, failing with
/// [`UpcastError`], with typed rules
/// ([`Upcaster::rule`]). A rule's own failure is answered as it is.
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

    /// `rule` registered for `source_type`, producing `to_type`.
    fn declare(self, source_type: &str, to_type: &str, rule: UpcastFn) -> Self {
        Upcaster {
            rules: self.rules.declare(source_type, to_type, rule),
        }
    }

    /// Registers a rule transforming payloads of the fully-qualified
    /// `source_type` into the fully-qualified `to_type`: what it
    /// is described as casting to (decision 14.155), which its every answer
    /// is held to.
    pub fn on_event(
        self,
        source_type: &str,
        to_type: &str,
        thunk: impl Fn(&Any) -> Result<Any, UpcastError> + Send + Sync + 'static,
    ) -> Self {
        self.declare(source_type, to_type, Box::new(thunk))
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
        self.declare(&source, &to, Box::new(transform))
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

    /// Runs one payload (a command's, a fact's or a stored event's)
    /// through the rule chain.
    pub fn upcast_event(&self, event: &Any) -> Result<Any, UpcastError> {
        self.rules.upcast(event)
    }

    /// Its rules (decision 14.155): the type each casts from and the type it
    /// casts to, in registration order. What the kernel routes by and checks.
    pub fn rules(&self) -> Vec<UpcastRule> {
        self.rules.rules()
    }

    /// `UpcasterService.Upcast`'s body ([`UpcasterDispatch::dispatch`]):
    /// each page's event through the rule chain, answered keyed by its
    /// sequence, or a lone payload keyed `NoSequence`
    /// (decisions 14.96 and 14.97).
    pub fn dispatch(&self, call: &UpcastCall) -> Result<Vec<UpcastResponse>, UpcastError> {
        self.rules.dispatch(call)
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

// What each path by which an event leaves the kernel sends to an upcaster.
#[cfg(test)]
#[path = "upcast_paths.test.rs"]
mod paths_tests;

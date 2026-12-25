//! UpcasterDispatch — an upcaster's rules: the client library's side of the
//! upcaster sidecar's `UpcasterService.Upcast` (decisions 14.39, 14.96 and
//! 14.97; docs/design/upcasting.md §6), and the one implementation of
//! them: angzarr-embedded's `Upcaster` is this table with typed rules. An
//! upcaster is part of the component whose streams it upcasts, never a
//! component of its own, and a business process hosting it hosts nothing
//! else (ANGZARR_REASON_UPCASTER_WITH_COMPONENT is the host's). It
//! describes its rules ([`UpcasterDispatch::descriptor`], decision 14.155):
//! what the sidecar answers `ComponentService.Describe` with, the upcaster
//! arm naming its component and aggregate, and each rule, in the order it
//! was registered, the type it takes and the types it produces. The
//! coordinator checks that description against its component's current
//! types (two rules taking one type are both described, and refused
//! ANGZARR_REASON_UPCAST_RULE_DUPLICATE) and sends the sidecar only the
//! payloads a rule takes.
//!
//! A rule brings one old payload type to a newer shape, one of the types
//! it declares it produces. Each payload is brought through the rule its
//! type is taken by (the first registered), then the rule its new type is
//! taken by, in turn (a v1 to v2 rule, then v2 to v3), and is answered as
//! is when no rule applies. A rule never takes one of its component's
//! current types, and every chain ends in current types (decision 14.155):
//! the coordinator refuses a description with a rule taking a current type
//! (ANGZARR_REASON_UPCAST_FROM_CURRENT_TYPE) or a chain that does not end
//! in current types, a rule onto its own type or a cycle among them
//! (ANGZARR_REASON_UPCAST_CHAIN_NOT_CURRENT). This table, which does not
//! know the current types, does not check them: it describes its rules as
//! registered, and runs each rule at most once along a payload's path, so
//! that even such a refused rule, called directly, ends. The answer is
//! keyed, never positional: a stream page by its plain sequence, a lone
//! command or fact payload by `NoSequence` (decision 14.97); a page with no
//! event (a meta-event, which no rule takes) is not answered. A page's
//! sequence and EventMeta are the coordinator's and stay as stored, so a
//! rule sees and answers the payload alone.
//!
//! A rule's failure is its own error, `E`, answered as it is: the router's
//! rules ([`UpcasterDispatch::rule`]) fail with a [`CodedError`], a panic
//! or a [`HandlerError`] mapped as every handler's is; another table's
//! rules fail with that table's error ([`UpcasterDispatch::declare`]).

use angzarr_proto::Any;

use crate::cpb;
use crate::error::{call_handler, CodedError, HandlerError};
use crate::pb;

/// One rule: an old payload, of the type the rule takes, to a newer shape,
/// a type other than the one it takes (decision 14.155), or the rule's
/// error `E`.
pub type RuleFn<E> = Box<dyn Fn(&Any) -> Result<Any, E> + Send + Sync>;

/// A registered rule: the type it takes, the types it declares it
/// produces, and what it does.
struct Declared<E> {
    from_type: String,
    to_types: Vec<String>,
    rule: RuleFn<E>,
}

/// The rules of one aggregate's upcaster, failing with `E`: the router's
/// own rules' [`CodedError`] unless another table names its own.
pub struct UpcasterDispatch<E = CodedError> {
    name: String,
    aggregate: String,
    rules: Vec<Declared<E>>,
}

impl UpcasterDispatch {
    /// Registers the rule for payloads of the fully-qualified type
    /// `full_name`, answering a payload of one of `to_types` (fully
    /// qualified): what its description declares it produces. Its error,
    /// or its panic, is answered as a handler's is.
    pub fn rule(
        self,
        full_name: &str,
        to_types: &[&str],
        thunk: impl Fn(&Any) -> Result<Any, HandlerError> + Send + Sync + 'static,
    ) -> Self {
        let rule = move |payload: &Any| call_handler(|| thunk(payload));
        self.declare(full_name, to_types, Box::new(rule))
    }
}

impl<E> UpcasterDispatch<E> {
    /// An upcaster with no rules for `aggregate`'s streams, commands and facts.
    pub fn new(name: impl Into<String>, aggregate: impl Into<String>) -> Self {
        UpcasterDispatch {
            name: name.into(),
            aggregate: aggregate.into(),
            rules: Vec::new(),
        }
    }

    /// Registers `rule` for payloads of the fully-qualified type
    /// `from_type`, producing payloads of `to_types` (fully qualified),
    /// failing with `E` as it is. A second rule for one type is described
    /// beside the first and never runs.
    pub fn declare(mut self, from_type: &str, to_types: &[&str], rule: RuleFn<E>) -> Self {
        self.rules.push(Declared {
            from_type: from_type.to_string(),
            to_types: to_types.iter().map(|t| t.to_string()).collect(),
            rule,
        });
        self
    }

    /// The upcaster's name.
    pub fn name(&self) -> &str {
        &self.name
    }

    /// The aggregate it upcasts.
    pub fn aggregate(&self) -> &str {
        &self.aggregate
    }

    /// The type each rule takes, in registration order.
    pub fn source_types(&self) -> impl Iterator<Item = &str> {
        self.rules
            .iter()
            .map(|declared| declared.from_type.as_str())
    }

    /// Its rules as described (decision 14.155): its aggregate, and each
    /// rule's type and produced types, in registration order.
    pub fn described(&self) -> pb::UpcasterDescriptor {
        pb::UpcasterDescriptor {
            aggregate: self.aggregate.clone(),
            rules: (self.rules.iter())
                .map(|declared| pb::UpcastRule {
                    from_type: declared.from_type.clone(),
                    to_types: declared.to_types.clone(),
                })
                .collect(),
        }
    }

    /// Its description (decision 14.155), as the sidecar answers
    /// `ComponentService.Describe`: the upcaster arm of `component`, the
    /// business process it is part of, under `rules_version`
    /// ([`Self::described`]).
    pub fn descriptor(&self, component: &str, rules_version: &str) -> pb::ComponentDescriptor {
        pb::ComponentDescriptor {
            name: component.to_string(),
            rules_version: rules_version.to_string(),
            kind: Some(pb::component_descriptor::Kind::Upcaster(self.described())),
        }
    }

    /// `payload` brought through the first rule taking its type, then the
    /// first taking its new type, in turn, each rule at most once: as is
    /// when none applies.
    pub fn upcast(&self, payload: &Any) -> Result<Any, E> {
        let mut current = payload.clone();
        let mut applied = Vec::new();
        while let Some(index) = self.taking(&current).filter(|i| !applied.contains(i)) {
            current = (self.rules[index].rule)(&current)?;
            applied.push(index);
        }
        Ok(current)
    }

    /// The index of the first rule taking `payload`'s type.
    fn taking(&self, payload: &Any) -> Option<usize> {
        let name = crate::type_name_from_url(&payload.type_url);
        (self.rules.iter()).position(|declared| declared.from_type == name)
    }

    /// `UpcasterService.Upcast`: each requested payload in its current
    /// shape, keyed by its page's plain sequence, in the request's order,
    /// or by `NoSequence` for a lone payload (decisions 14.96 and 14.97).
    /// A page with no event is not answered, and a request with no input
    /// answers none. The first failing rule fails the request.
    pub fn dispatch(&self, req: &cpb::UpcastRequest) -> Result<cpb::UpcastResponse, E> {
        let pages = match &req.input {
            None => Vec::new(),
            Some(cpb::upcast_request::Input::LonePayload(payload)) => vec![cpb::Upcasted {
                key: Some(cpb::upcasted::Key::NoSequence(cpb::NoSequence {})),
                payload: Some(self.upcast(payload)?),
            }],
            Some(cpb::upcast_request::Input::Pages(pages)) => {
                let mut answered = Vec::with_capacity(pages.events.len());
                for page in &pages.events {
                    if let Some(event) = crate::page_event(page) {
                        let at = pb::Sequence::at(page.plain_sequence());
                        answered.push(cpb::Upcasted {
                            key: Some(cpb::upcasted::Key::Sequence(at)),
                            payload: Some(self.upcast(event)?),
                        });
                    }
                }
                answered
            }
        };
        Ok(cpb::UpcastResponse { pages })
    }
}

#[cfg(test)]
#[path = "upcaster.test.rs"]
mod upcaster_tests;

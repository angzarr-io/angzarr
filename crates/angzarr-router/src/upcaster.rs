//! UpcasterDispatch — an upcaster's rules: the client library's side of the
//! upcaster sidecar's `UpcasterService.Upcast` (decisions 14.39, 14.96 and
//! 14.97; docs/design/upcasting.md §6). An upcaster is part of the
//! component whose streams it upcasts, never a component of its own, and a
//! business process hosting it hosts nothing else
//! (ANGZARR_REASON_UPCASTER_WITH_COMPONENT is the host's). It describes its
//! rules ([`UpcasterDispatch::descriptor`], decision 14.155): what the
//! sidecar answers `ComponentService.Describe` with, the upcaster arm
//! naming its component and aggregate, and each rule the type it takes and
//! the types it produces. The coordinator checks that description against
//! its component's current types and sends the sidecar only the payloads a
//! rule takes.
//!
//! A rule brings one payload type to a newer shape, one of the types it
//! declares it produces. Each payload is
//! brought through every rule its type reaches, in turn, each rule at most
//! once (a v1 to v2 rule, then v2 to v3; a rule re-encoding its own type
//! runs once), and is answered as is when no rule applies. A split rule
//! ([`UpcasterDispatch::split_rule`]) answers several payloads for one
//! stored event (decision 14.123, docs/design/upcasting.md §7): each part
//! is brought on through the rules its own type reaches, and the parts are
//! answered (n, 0), (n, 1), ..., consecutive and in order, part (n, 0)
//! carrying the count. A split into one part is no split (the plain key).
//! The answer is keyed, never positional: a stream page by its sequence
//! (with its part), a lone command or fact payload by `NoSequence` (decision
//! 14.97), which cannot split. A page's sequence and EventMeta are the
//! coordinator's and stay as stored, so a rule sees and answers the payload
//! alone. A rule that fails, a split into no parts and a split of a lone
//! payload are rule bugs (decision 14.37), with no key of their own: the
//! cause is the rule's source type.

use std::collections::{BTreeMap, HashSet};

use angzarr_proto::Any;

use crate::cpb;
use crate::error::{call_handler, CodedError, HandlerError};
use crate::pb;

/// One rule: an old payload, its type named by the rule's key, to a newer
/// shape (another type, or the same type re-encoded).
pub type RuleFn = Box<dyn Fn(&Any) -> Result<Any, HandlerError> + Send + Sync>;

/// One split rule: an old payload to its parts, in order, each in a newer
/// shape.
pub type SplitFn = Box<dyn Fn(&Any) -> Result<Vec<Any>, HandlerError> + Send + Sync>;

/// A registered rule: one payload for one, or a split.
enum Rule {
    One(RuleFn),
    Split(SplitFn),
}

/// A registered rule and the types it declares it produces.
struct Declared {
    to_types: Vec<String>,
    rule: Rule,
}

impl Rule {
    /// The rule run on `payload`: its parts, a one-for-one rule's always
    /// one. A split into no parts is a rule bug whose cause is `source`.
    fn run(&self, source: &str, payload: &Any) -> Result<Vec<Any>, CodedError> {
        match self {
            Rule::One(rule) => Ok(vec![call_handler(|| rule(payload))?]),
            Rule::Split(rule) => {
                let parts = call_handler(|| rule(payload))?;
                if parts.is_empty() {
                    return Err(split_bug(source, 0));
                }
                Ok(parts)
            }
        }
    }
}

/// A split rule's bug: its cause the rule's source type, with the parts it
/// answered (upcasting.md §5: a rule bug has no key of its own).
fn split_bug(source: &str, parts: usize) -> CodedError {
    CodedError::bug(source, [("parts".to_string(), parts.to_string())])
}

/// The rules of one aggregate's upcaster.
pub struct UpcasterDispatch {
    name: String,
    aggregate: String,
    rules: BTreeMap<String, Declared>,
}

impl UpcasterDispatch {
    /// An upcaster with no rules for `aggregate`'s streams, commands and facts.
    pub fn new(name: impl Into<String>, aggregate: impl Into<String>) -> Self {
        UpcasterDispatch {
            name: name.into(),
            aggregate: aggregate.into(),
            rules: BTreeMap::new(),
        }
    }

    /// Registers the rule for payloads of the fully-qualified type
    /// `full_name`, answering a payload of one of `to_types` (fully
    /// qualified): what its description declares it produces.
    pub fn rule(
        self,
        full_name: &str,
        to_types: &[&str],
        thunk: impl Fn(&Any) -> Result<Any, HandlerError> + Send + Sync + 'static,
    ) -> Self {
        self.declared(full_name, to_types, Rule::One(Box::new(thunk)))
    }

    /// Registers the split rule for stored events of the fully-qualified
    /// type `full_name`: one event to its parts, in order (decision
    /// 14.123), each of one of `to_types` (fully qualified). It answers at
    /// least one part.
    pub fn split_rule(
        self,
        full_name: &str,
        to_types: &[&str],
        thunk: impl Fn(&Any) -> Result<Vec<Any>, HandlerError> + Send + Sync + 'static,
    ) -> Self {
        self.declared(full_name, to_types, Rule::Split(Box::new(thunk)))
    }

    /// `rule` registered for `full_name`, producing `to_types`.
    fn declared(mut self, full_name: &str, to_types: &[&str], rule: Rule) -> Self {
        let to_types = to_types.iter().map(|t| t.to_string()).collect();
        self.rules
            .insert(full_name.to_string(), Declared { to_types, rule });
        self
    }

    /// Its description (decision 14.155), as the sidecar answers
    /// `ComponentService.Describe`: the upcaster arm of `component`, the
    /// business process it is part of, under `rules_version`, its
    /// aggregate and each rule's type and produced types, by type.
    pub fn descriptor(&self, component: &str, rules_version: &str) -> pb::ComponentDescriptor {
        let rules = (self.rules.iter())
            .map(|(from_type, declared)| pb::UpcastRule {
                from_type: from_type.clone(),
                to_types: declared.to_types.clone(),
            })
            .collect();
        pb::ComponentDescriptor {
            name: component.to_string(),
            rules_version: rules_version.to_string(),
            kind: Some(pb::component_descriptor::Kind::Upcaster(
                pb::UpcasterDescriptor {
                    aggregate: self.aggregate.clone(),
                    rules,
                },
            )),
        }
    }

    /// The upcaster's name.
    pub fn name(&self) -> &str {
        &self.name
    }

    /// The aggregate it upcasts.
    pub fn aggregate(&self) -> &str {
        &self.aggregate
    }

    /// `payload` brought through every rule its type reaches, in turn,
    /// each rule at most once: as is when none applies. A lone payload
    /// cannot split: a split into more than one part is a rule bug.
    pub fn upcast(&self, payload: &Any) -> Result<Any, CodedError> {
        let mut parts = self.upcast_parts(payload)?;
        match parts.len() {
            1 => Ok(parts.remove(0)),
            n => Err(split_bug(crate::type_name_from_url(&payload.type_url), n)),
        }
    }

    /// `payload`'s parts in their current shape, in order: one unless a
    /// split rule applies. Each part goes on through the rules its own type
    /// reaches, each rule at most once along its path.
    pub fn upcast_parts(&self, payload: &Any) -> Result<Vec<Any>, CodedError> {
        self.bring_on(payload.clone(), HashSet::new())
    }

    /// `current` through the rules not yet `applied` on its path.
    fn bring_on<'a>(
        &'a self,
        current: Any,
        mut applied: HashSet<&'a str>,
    ) -> Result<Vec<Any>, CodedError> {
        let Some((name, Declared { rule, .. })) = self
            .rules
            .get_key_value(crate::type_name_from_url(&current.type_url))
        else {
            return Ok(vec![current]);
        };
        if !applied.insert(name.as_str()) {
            return Ok(vec![current]);
        }
        let mut out = Vec::new();
        for part in rule.run(name, &current)? {
            out.extend(self.bring_on(part, applied.clone())?);
        }
        Ok(out)
    }

    /// One stream page answered: its parts keyed (n, 0..k), part (n, 0)
    /// carrying the count, or the page's own key when it does not split. A
    /// page whose body is no aggregate event (a framework meta-event, never
    /// upcast) is answered keyed by its sequence with no payload.
    fn page_answer(&self, page: &pb::EventPage) -> Result<Vec<cpb::Upcasted>, CodedError> {
        let at = page.sequence.unwrap_or_default();
        let Some(event) = crate::page_event(page) else {
            return Ok(vec![keyed(at, None)]);
        };
        let mut parts = self.upcast_parts(event)?;
        if parts.len() == 1 {
            return Ok(vec![keyed(at, parts.pop())]);
        }
        let count = u32::try_from(parts.len()).ok();
        Ok(parts
            .into_iter()
            .zip(0u32..)
            .map(|(payload, sub)| {
                let sequence = pb::Sequence {
                    sequence: at.sequence,
                    sub,
                    sub_count: if sub == 0 { count } else { None },
                };
                keyed(sequence, Some(payload))
            })
            .collect())
    }

    /// `UpcasterService.Upcast`: each requested payload in its current
    /// shape, keyed by its page's sequence (with its part when split), in
    /// the request's order, or by `NoSequence` for a lone payload
    /// (decisions 14.96, 14.97 and 14.123). Every requested sequence has
    /// its entry. A request with no input answers none. The first failing
    /// rule fails the request.
    pub fn dispatch(&self, req: &cpb::UpcastRequest) -> Result<cpb::UpcastResponse, CodedError> {
        let pages = match &req.input {
            None => Vec::new(),
            Some(cpb::upcast_request::Input::LonePayload(payload)) => vec![cpb::Upcasted {
                key: Some(cpb::upcasted::Key::NoSequence(cpb::NoSequence {})),
                payload: Some(self.upcast(payload)?),
            }],
            Some(cpb::upcast_request::Input::Pages(pages)) => {
                let mut answered = Vec::with_capacity(pages.events.len());
                for page in &pages.events {
                    answered.extend(self.page_answer(page)?);
                }
                answered
            }
        };
        Ok(cpb::UpcastResponse { pages })
    }
}

/// An answer keyed by `sequence`.
fn keyed(sequence: pb::Sequence, payload: Option<Any>) -> cpb::Upcasted {
    cpb::Upcasted {
        key: Some(cpb::upcasted::Key::Sequence(sequence)),
        payload,
    }
}

#[cfg(test)]
#[path = "upcaster.test.rs"]
mod upcaster_tests;

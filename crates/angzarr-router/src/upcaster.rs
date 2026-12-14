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
//! that even such a refused rule, called directly, ends. A split rule ([`UpcasterDispatch::split_rule`]) answers
//! several payloads for one stored event (decision 14.123,
//! docs/design/upcasting.md §7): each part is brought on through the rules
//! its own type reaches, and the parts are answered (n, 0), (n, 1), ...,
//! consecutive and in order, part (n, 0) carrying the count. A split into
//! one part is no split (the plain key). The answer is keyed, never
//! positional: a stream page by its plain sequence (with its part), a lone
//! command or fact payload by `NoSequence` (decision 14.97), which cannot
//! split; a page with no event (a meta-event, which no rule takes) is not
//! answered. A page's sequence and EventMeta are the coordinator's and stay
//! as stored, so a rule sees and answers the payload alone.
//!
//! A rule's failure is its own error, `E`, answered as it is: the router's
//! rules ([`UpcasterDispatch::rule`]) fail with a [`CodedError`], a panic
//! or a [`HandlerError`] mapped as every handler's is; another table's
//! rules fail with that table's error ([`UpcasterDispatch::declare`]). A
//! split into no parts and a split of a lone payload are rule bugs
//! ([`SplitBug`], decision 14.37), with no key of their own: the cause is
//! the source type.

use angzarr_proto::Any;

use crate::cpb;
use crate::error::{call_handler, CodedError, HandlerError};
use crate::pb;

/// One rule: an old payload, of the type the rule takes, to a newer shape,
/// a type other than the one it takes (decision 14.155), or the rule's
/// error `E`.
pub type RuleFn<E> = Box<dyn Fn(&Any) -> Result<Any, E> + Send + Sync>;

/// One split rule: an old payload to its parts, in order, each in a newer
/// shape, or the rule's error `E`.
pub type SplitFn<E> = Box<dyn Fn(&Any) -> Result<Vec<Any>, E> + Send + Sync>;

/// What a rule does with a payload of the type it takes: brings it to one
/// newer shape, or splits it into parts (decision 14.123).
pub enum Rule<E> {
    One(RuleFn<E>),
    Split(SplitFn<E>),
}

/// A split where none can be (upcasting.md §5 and §7): a payload of
/// `source` split into no parts, which would drop a stored event (a merge,
/// which is deferred), or a lone payload, which has no sequence to split
/// under (decision 14.97), into more than one. A rule bug, with no key of
/// its own: its cause is `source`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SplitBug {
    /// The type split: the rule's, or the lone payload's.
    pub source: String,
    /// The parts it was split into.
    pub parts: usize,
}

impl From<SplitBug> for CodedError {
    /// A bug whose cause is the source type, with the parts answered.
    fn from(bug: SplitBug) -> Self {
        CodedError::bug(&bug.source, [("parts".to_string(), bug.parts.to_string())])
    }
}

/// A registered rule: the type it takes, the types it declares it
/// produces, and what it does.
struct Declared<E> {
    from_type: String,
    to_types: Vec<String>,
    rule: Rule<E>,
}

impl<E: From<SplitBug>> Declared<E> {
    /// The rule run on `payload`: its parts, a one-for-one rule's always
    /// one. A split into no parts is a rule bug whose cause is the type the
    /// rule takes.
    fn run(&self, payload: &Any) -> Result<Vec<Any>, E> {
        match &self.rule {
            Rule::One(rule) => Ok(vec![rule(payload)?]),
            Rule::Split(rule) => match rule(payload)? {
                parts if parts.is_empty() => Err(SplitBug {
                    source: self.from_type.clone(),
                    parts: 0,
                }
                .into()),
                parts => Ok(parts),
            },
        }
    }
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
        self.declare(full_name, to_types, Rule::One(Box::new(rule)))
    }

    /// Registers the split rule for stored events of the fully-qualified
    /// type `full_name`: one event to its parts, in order (decision
    /// 14.123), each of one of `to_types` (fully qualified). It answers at
    /// least one part. Its error, or its panic, is answered as a handler's
    /// is.
    pub fn split_rule(
        self,
        full_name: &str,
        to_types: &[&str],
        thunk: impl Fn(&Any) -> Result<Vec<Any>, HandlerError> + Send + Sync + 'static,
    ) -> Self {
        let rule = move |payload: &Any| call_handler(|| thunk(payload));
        self.declare(full_name, to_types, Rule::Split(Box::new(rule)))
    }
}

impl<E: From<SplitBug>> UpcasterDispatch<E> {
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
    pub fn declare(mut self, from_type: &str, to_types: &[&str], rule: Rule<E>) -> Self {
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

    /// `payload` brought through every rule its type reaches, in turn,
    /// each rule at most once: as is when none applies. A lone payload
    /// cannot split: a split into more than one part is a rule bug.
    pub fn upcast(&self, payload: &Any) -> Result<Any, E> {
        let mut parts = self.upcast_parts(payload)?;
        match parts.len() {
            1 => Ok(parts.remove(0)),
            parts => Err(SplitBug {
                source: crate::type_name_from_url(&payload.type_url).to_string(),
                parts,
            }
            .into()),
        }
    }

    /// `payload`'s parts in their current shape, in order: one unless a
    /// split rule applies. Each part goes on through the rules its own type
    /// reaches, each rule at most once along its path.
    pub fn upcast_parts(&self, payload: &Any) -> Result<Vec<Any>, E> {
        self.bring_on(payload.clone(), &[])
    }

    /// `current` through the first rule taking its type, unless that rule
    /// is `applied` (by index) on its path already, then on from there.
    fn bring_on(&self, current: Any, applied: &[usize]) -> Result<Vec<Any>, E> {
        let name = crate::type_name_from_url(&current.type_url);
        let Some(index) = (self.rules.iter()).position(|declared| declared.from_type == name)
        else {
            return Ok(vec![current]);
        };
        if applied.contains(&index) {
            return Ok(vec![current]);
        }
        let path: Vec<usize> = applied.iter().copied().chain([index]).collect();
        let mut out = Vec::new();
        for part in self.rules[index].run(&current)? {
            out.extend(self.bring_on(part, &path)?);
        }
        Ok(out)
    }

    /// `UpcasterService.Upcast`: each requested payload in its current
    /// shape, keyed by its page's plain sequence (with its part when
    /// split, the count on part 0), in the request's order, or by
    /// `NoSequence` for a lone payload (decisions 14.96, 14.97 and 14.123).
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
                        let parts = self.upcast_parts(event)?;
                        answered.extend(keyed_parts(page.plain_sequence(), parts));
                    }
                }
                answered
            }
        };
        Ok(cpb::UpcastResponse { pages })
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
            key: Some(cpb::upcasted::Key::Sequence(pb::Sequence {
                sequence,
                sub,
                sub_count: (sub == 0).then_some(count).flatten(),
            })),
            payload: Some(payload),
        })
        .collect()
}

#[cfg(test)]
#[path = "upcaster.test.rs"]
mod upcaster_tests;

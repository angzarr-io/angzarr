//! Where the coordinators of other aggregates answer: a pattern, which Kubernetes'
//! names of services fill, and any aggregate's own address in its place.

use std::collections::BTreeMap;

use tonic::transport::Endpoint;

use crate::error::{Asked, Wrong};
use crate::settings::name;

/// What an aggregate's name stands for in the pattern.
pub const AGGREGATE: &str = "{aggregate}";

/// The service of the aggregate whose streams are named `aggregate`, by which the others
/// find its pod, and as which the pod is told of: `agg-` before their name. Its component's
/// name may be another, which the others do not know.
pub fn service(aggregate: &str) -> String {
    format!("agg-{aggregate}")
}

/// The pattern, unless it is set: each aggregate's own [`service`].
pub fn pattern() -> String {
    format!("http://{}:50051", service(AGGREGATE))
}

/// The pattern, and what stands in its place for single aggregates, by what a
/// variable's name says of them.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Addresses {
    pattern: String,
    own: BTreeMap<String, String>,
}

/// `aggregate` as the name of a variable has it.
fn in_a_variable(aggregate: &str) -> String {
    aggregate.replace('-', "_").to_ascii_uppercase()
}

/// `address` as a channel's; none with a login, which no coordinator asks for.
fn endpoint(address: &str) -> Option<Endpoint> {
    let endpoint = Endpoint::from_shared(address.to_string()).ok()?;
    let uri = endpoint.uri();
    let bare = (uri.authority()).is_some_and(|authority| !authority.as_str().contains('@'));
    let plain = uri.scheme_str() == Some("http") && bare;
    plain.then_some(endpoint)
}

impl Addresses {
    /// What `told`, the environment, says, and what is wrong in it.
    pub fn told(told: &BTreeMap<String, String>) -> (Addresses, Vec<Wrong>) {
        let own = format!("{}_", name::COORDINATOR_ADDRESS);
        let set = told.iter().map(|(name, value)| (name, value.trim()));
        let set = set.filter(|(_, value)| !value.is_empty());
        let mut addresses = Addresses {
            pattern: pattern(),
            own: BTreeMap::new(),
        };
        let mut wrong = Vec::new();
        for (variable, value) in set {
            if variable == name::COORDINATOR_ADDRESS {
                let filled = value.replace(AGGREGATE, "order");
                if filled == value || endpoint(&filled).is_none() {
                    wrong.push(Wrong::new(variable, Some(value), Asked::Pattern));
                }
                addresses.pattern = value.to_string();
            } else if let Some(aggregate) = variable.strip_prefix(&own) {
                if endpoint(value).is_none() {
                    wrong.push(Wrong::new(variable, Some(value), Asked::Address));
                }
                (addresses.own).insert(aggregate.to_string(), value.to_string());
            }
        }
        (addresses, wrong)
    }

    /// Where `aggregate`'s coordinator answers; none for a name that no address can
    /// hold.
    pub fn of(&self, aggregate: &str) -> Option<Endpoint> {
        match self.own.get(&in_a_variable(aggregate)) {
            Some(address) => endpoint(address),
            None => endpoint(&self.pattern.replace(AGGREGATE, aggregate)),
        }
    }
}

#[cfg(test)]
#[path = "addresses.test.rs"]
mod tests;

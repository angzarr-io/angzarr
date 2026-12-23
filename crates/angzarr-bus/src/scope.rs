//! What a feed carries ([`Scope`]).

/// Every stream of a set of aggregates, at least one, every edition's streams
/// as main's. A stream that appears later is in it from its start.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct Scope {
    aggregates: Vec<String>,
}

impl Scope {
    /// `first` and `rest`, in order, each once.
    pub fn of(first: &str, rest: &[&str]) -> Scope {
        let mut aggregates = vec![first.to_string()];
        for aggregate in rest {
            if !aggregates.iter().any(|held| held == aggregate) {
                aggregates.push(aggregate.to_string());
            }
        }
        Scope { aggregates }
    }

    /// `aggregate` alone.
    pub fn aggregate(aggregate: &str) -> Scope {
        Scope::of(aggregate, &[])
    }

    /// Its aggregates, in order.
    pub fn aggregates(&self) -> &[String] {
        &self.aggregates
    }
}

#[cfg(test)]
#[path = "scope.test.rs"]
mod tests;

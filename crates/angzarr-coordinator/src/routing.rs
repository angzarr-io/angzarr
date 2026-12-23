//! Routing and reach: where a request arrived from, how far an aggregate is
//! served, and why an aggregate was answered as an unknown one.

use std::collections::BTreeMap;
use std::fmt;

use coded_diagnostic::{code, Arg, Diagnostic};

/// Where a request arrived from.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Arrival {
    /// This machine: a loopback address, or a socket only this machine can
    /// open.
    Loopback,
    /// The network: any other address.
    Ip,
}

impl Arrival {
    /// As an arg: `"loopback"` or `"ip"`.
    pub fn as_str(&self) -> &'static str {
        match self {
            Arrival::Loopback => "loopback",
            Arrival::Ip => "ip",
        }
    }

    /// Whether an aggregate reached as far as `reach` is served to a request
    /// from here: loopback is admitted by `Loopback` and `Ip`, the network
    /// by `Ip` alone, and `None` admits nothing.
    fn admitted_by(&self, reach: Reach) -> bool {
        match self {
            Arrival::Loopback => reach >= Reach::Loopback,
            Arrival::Ip => reach == Reach::Ip,
        }
    }
}

/// How far an aggregate is served, as an [`Exposure`] says of each.
/// Ordered by reach, `None` the least.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord)]
pub enum Reach {
    /// Served to no request.
    #[default]
    None,
    /// Served to requests from this machine.
    Loopback,
    /// Served to requests from the network too.
    Ip,
}

impl Reach {
    /// As an arg: `"none"`, `"loopback"` or `"ip"`.
    pub fn as_str(&self) -> &'static str {
        match self {
            Reach::None => "none",
            Reach::Loopback => "loopback",
            Reach::Ip => "ip",
        }
    }
}

/// Who may reach which aggregate: how far each is served. One value the
/// host builds from its configuration, which every edge asks before a call
/// goes further. An aggregate it does not name is served to nobody.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Exposure(BTreeMap<String, Reach>);

impl Exposure {
    /// Each of `served` as far as its reach; every other aggregate, and
    /// one given [`Reach::None`], to nobody.
    pub fn new<A: Into<String>>(served: impl IntoIterator<Item = (A, Reach)>) -> Exposure {
        let served = served.into_iter();
        Exposure(
            served
                .filter(|(_, reach)| *reach != Reach::None)
                .map(|(aggregate, reach)| (aggregate.into(), reach))
                .collect(),
        )
    }

    /// Every aggregate to nobody: the exposure of what serves nothing.
    pub fn to_nobody() -> &'static Exposure {
        static TO_NOBODY: Exposure = Exposure(BTreeMap::new());
        &TO_NOBODY
    }

    /// Whether a call to `aggregate` that arrived from `arrival` may go
    /// further, or why not: the [`Hidden`] an edge logs, answering its
    /// caller as it answers for an aggregate that is not there.
    pub fn admits(&self, aggregate: &str, arrival: Arrival) -> Result<(), Hidden> {
        let reach = self.0.get(aggregate).copied().unwrap_or_default();
        if arrival.admitted_by(reach) {
            return Ok(());
        }
        Err(Hidden {
            aggregate: aggregate.to_string(),
            arrival,
            reach,
        })
    }
}

/// What says who may reach the aggregates it serves: each half of a
/// coordinator, by the one [`Exposure`] it was built with.
pub trait Served {
    /// Who may reach which aggregate.
    fn exposure(&self) -> &Exposure;
}

/// Why a request for `aggregate` was answered as an unknown aggregate: it is
/// served as far as `reach`, which does not admit `arrival`. The
/// frontend's local log line, never the caller's answer.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Hidden {
    pub aggregate: String,
    pub arrival: Arrival,
    pub reach: Reach,
}

impl fmt::Display for Hidden {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        coded_diagnostic::display(self, f)
    }
}

impl Diagnostic for Hidden {
    fn code(&self) -> &str {
        code!("hidden")
    }

    fn args(&self) -> Vec<(&str, Arg)> {
        vec![
            ("aggregate", self.aggregate.as_str().into()),
            ("arrival", self.arrival.as_str().into()),
            ("reach", self.reach.as_str().into()),
        ]
    }
}

impl std::error::Error for Hidden {}

/// One value of every error this module defines, for the catalog parity
/// test.
pub(crate) fn samples() -> Vec<Box<dyn Diagnostic>> {
    vec![Box::new(Hidden {
        aggregate: "player".to_string(),
        arrival: Arrival::Ip,
        reach: Reach::Loopback,
    })]
}

#[cfg(test)]
#[path = "routing.test.rs"]
mod tests;

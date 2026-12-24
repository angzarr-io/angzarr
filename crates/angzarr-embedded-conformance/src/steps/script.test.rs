//! Givens scripting the business process and the coordinator's caps: what
//! the business process answers each delivery, what it reports with it,
//! what lands on the stream while it decides, and how often the
//! coordinator tries again.

use crate::tests::bind::{done, given, Binding, Captures as _};
use crate::tests::world::Coordinator;

/// This module's steps, bound.
pub(crate) const STEPS: &[Binding<Coordinator>] = &[given(
    r"^the (\w+) aggregate declares (?:facts? )?(\w+)(?: and (\w+))?(?: (?:an? )?facts?)?(?:,? (?:each )?with the \(fact\) option)?$",
    |w, c| {
        declares_facts(w, c.arg(0), c.arg(1), c.arg(2));
        done()
    },
)];

fn declares_facts(w: &mut Coordinator, aggregate: String, first: String, second: String) {
    let business = w.business(&aggregate);
    business.declare_fact(&first);
    if !second.is_empty() {
        business.declare_fact(&second);
    }
}

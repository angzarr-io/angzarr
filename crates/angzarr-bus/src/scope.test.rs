//! What a feed carries: its aggregates.

use super::*;

/// Why: a broker is given one filter per aggregate, and JetStream refuses a
/// consumer whose filters overlap, so an aggregate named twice is named once.
#[test]
fn a_scope_is_its_aggregates_in_order_each_once() {
    let scope = Scope::of("mutant", &["run", "mutant", "plan"]);
    assert_eq!(scope.aggregates(), ["mutant", "run", "plan"]);
    assert_eq!(Scope::aggregate("run").aggregates(), ["run"]);
    assert_eq!(Scope::of("run", &[]), Scope::aggregate("run"));
}

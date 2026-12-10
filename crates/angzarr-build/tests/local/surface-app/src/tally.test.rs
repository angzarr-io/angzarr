//! The tally, written by hand, beside the generated components.

use angzarr_embedded::{Aggregate, Registry, pack};

use super::*;
use crate::adapters;
use crate::domain::{Deposited, Open, Opened};
use crate::fixtures::*;

/// One registry holds the generated components (`register()`) and the
/// tally, written by hand on the untyped traits and registered by its
/// proto name; each decides and folds as its own code says, and the
/// tally's declarations are its generated descriptor's (its rules version
/// the build's, never its Rust's).
#[test]
fn a_hand_written_aggregate_works_beside_a_generated_one() {
    let mut registry = Registry::new();
    crate::register_all(&mut registry).unwrap();
    let mut tally = stream::<Tally>();
    let mut wallet = stream::<adapters::WalletState>();

    let counted = run(&mut tally, &registry, 1, pack(&Count {}));
    let opened = run(&mut wallet, &registry, 1, any(Open { bonus: 0 }));
    let counted_again = run(&mut tally, &registry, 2, pack(&Count {}));

    assert_eq!(counted, Ok(vec![pack(&Counted {})]));
    assert_eq!(
        opened,
        Ok(vec![
            any(Opened {}),
            any(Deposited {
                cents: 0,
                at: at(1)
            })
        ])
    );
    assert_eq!(counted_again, Ok(vec![pack(&Counted {})]));
    assert_eq!(tally.state().count, 2);
    assert!(wallet.state().open);
    assert_eq!(
        registry.catalog().rules_version("tally").as_deref(),
        Some(env!("CARGO_PKG_VERSION"))
    );
    assert_ne!(Tally::RULES_VERSION, env!("CARGO_PKG_VERSION"));
}

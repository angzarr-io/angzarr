//! A policy and a reactor with nothing to compensate a refusal with, run as an
//! application runs them.

use std::sync::Arc;

use angzarr_embedded::Registry;
use angzarr_embedded::v1::Cover;

use crate::adapters;
use crate::domain::surface::v1::*;
use crate::fixtures::*;

/// Why: a refused command still comes back to its sender's callback where the
/// aggregate it follows takes no fact, and the callback then has nothing to
/// answer. No other component here is so, and code generated wrong for one is seen
/// only when it is compiled. The refusal is not a failure either: it leaves no
/// letter.
#[test]
fn a_refusal_that_nothing_compensates_is_handled() {
    let mut policy = Registry::new();
    policy
        .with(crate::adapters::PotWalletPolicy(
            super::DefaultPotWalletPolicy,
        ))
        .unwrap();
    let mut reactor = Registry::new();
    let collector = crate::default_pot_collector::DefaultPotCollector;
    reactor
        .with(crate::adapters::PotCollector(collector))
        .unwrap();
    for mut registry in [policy, reactor] {
        registry
            .with(crate::adapters::Pot(
                crate::default_pot::DefaultPot::default(),
            ))
            .unwrap();
        registry
            .with(crate::adapters::Wallet(
                crate::default_wallet::DefaultWallet::default(),
            ))
            .unwrap();
        let (store, registry) = (Mem::new(), Arc::new(registry));
        // The wallet was never opened.
        let stake = any(Stake { cents: 5 });
        accept::<adapters::Pot>(&store, &registry, 1, stake, root()).unwrap();
        let wallet = Cover {
            aggregate: "wallet".to_string(),
            root: Some(root()),
            edition: None,
        };
        assert_eq!(pages(&store, &wallet), None, "it is refused");
        assert_eq!(letters(&store), []);
    }
}

//! The pot's AGGREGATE_HANDLES settle on the generated surface.

use angzarr_embedded::{Answer, CommandBookExt as _, MemoryDeadLetters};

use std::sync::Arc;

use crate::adapters;
use crate::domain::*;
use crate::fixtures::*;

/// An AGGREGATE_HANDLES command (declared in the proto) behind the head is
/// decided at the head, its interface method handed the window, every
/// event after the expected sequence, and its resolved answer recorded; at
/// the head the window is empty (decision 14.122; C-1013, C-1014, C-1048).
#[test]
fn an_aggregate_handles_command_is_handed_its_window() {
    let registry = Arc::new(registry());
    let (store, log) = (Mem::new(), Arc::new(MemoryDeadLetters::new()));
    for n in 1..=3 {
        let stake = send("pot", n, any(Stake { cents: 1 }), None);
        let staked = handle::<adapters::Pot>(&store, &registry, &log, n, stake);
        assert!(matches!(staked, Ok(Answer::Accepted(_))), "{staked:?}");
    }
    let settle = |n: u8, expected: u64| send("pot", n, any(Settle {}), None).at(expected);
    for (n, expected, seen) in [(4, 1, 2), (5, 4, 0)] {
        let answer = handle::<adapters::Pot>(&store, &registry, &log, n, settle(n, expected));
        assert!(matches!(answer, Ok(Answer::Accepted(_))), "{answer:?}");
        let cover = send("pot", n, any(Settle {}), None).cover.unwrap();
        let last = pages(&store, &cover).unwrap().pop().unwrap();
        let recorded = angzarr_embedded::angzarr_router::page_event(&last).cloned();
        assert_eq!(
            recorded,
            Some(any(Staked {
                cents: 0,
                window: seen
            })),
            "at {expected}"
        );
    }
}

/// An AGGREGATE_HANDLES handler is pure: a test hands it the window it
/// means, built by `testing::window`, and reads what it resolved, with no
/// kernel or store (the owner's ruling R8). Its answer here names how many
/// events the window held, so a window built empty or short shows.
#[test]
fn a_test_calls_an_aggregate_handles_handler_with_a_window_of_its_own() {
    let staked = |cents| PotEvent::from(Staked { cents, window: 0 });
    let window = angzarr_embedded::testing::window(vec![staked(1), staked(2)]);
    let ctx = Context::new(angzarr_embedded::Timestamp::default());
    let resolved = super::DefaultPot::default()
        .settle(&Settle {}, window, &ctx)
        .unwrap_or_else(|_| panic!("settled"));
    let mut answered = None;
    let _ = resolved.map(|answer| answered = Some(answer));
    assert!(
        matches!(
            answered,
            Some(SettleEmits::Staked(Staked {
                cents: 0,
                window: 2
            }))
        ),
        "{answered:?}"
    );
}

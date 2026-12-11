//! The pot's AGGREGATE_HANDLES settle on the generated surface.

use angzarr_embedded::{Answer, CommandBookExt as _, MemoryDeadLetters};

use crate::adapters;
use crate::domain::*;
use crate::fixtures::*;

/// An AGGREGATE_HANDLES command (declared in the proto) behind the head is
/// decided at the head, its interface method handed the window, every
/// event after the expected sequence, and its resolved answer recorded; at
/// the head the window is empty (decision 14.122; C-1013, C-1014, C-1048).
#[test]
fn an_aggregate_handles_command_is_handed_its_window() {
    let registry = registry();
    let (store, log) = (Mem::new(), MemoryDeadLetters::new());
    for n in 1..=3 {
        let stake = send("pot", n, any(Stake { cents: 1 }), None);
        let staked = handle::<adapters::PotState>(&store, &registry, &log, n, stake);
        assert!(matches!(staked, Ok(Answer::Accepted(_))), "{staked:?}");
    }
    let settle = |n: u8, expected: u64| send("pot", n, any(Settle {}), None).at(expected);
    for (n, expected, seen) in [(4, 1, 2), (5, 4, 0)] {
        let answer = handle::<adapters::PotState>(&store, &registry, &log, n, settle(n, expected));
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

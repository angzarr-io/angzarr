//! A chain of reactions without end is stopped, and one that ends in time is not.

use super::*;

fn at(depth: u32) -> Produced {
    Produced {
        component: "ring".to_string(),
        depth,
        ..Produced::default()
    }
}

/// Ruling 595: the limit an operator reads about, and what a chain is stopped at
/// where nobody set one.
#[test]
fn the_default_limit_is_a_hundred_hops() {
    assert_eq!(DEFAULT_MAX_HOPS.get(), 100);
}

/// Why (HANDLER-SEND-003): the limit is the last hop that is allowed, not the first
/// that is refused, and the refusal names what an operator needs to find the ring or
/// to raise the limit.
#[test]
fn a_message_past_the_limit_is_its_handlers_bug() {
    let limit = NonZeroU32::new(3).expect("not 0");
    assert_eq!(hops(&at(3), "Cmd", limit), Ok(()));
    let past = Verdict::of(
        AngzarrReason::HopCountExceeded,
        [
            (args::COMPONENT, "ring".to_string()),
            (args::OUTPUT_TYPE, "Cmd".to_string()),
            (args::LIMIT, "3".to_string()),
        ],
    );
    assert_eq!(hops(&at(4), "Cmd", limit), Err(past.clone()));
    assert_eq!(hops(&at(u32::MAX), "Cmd", limit), Err(past));
}

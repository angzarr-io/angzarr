//! The one jitter every backoff takes (C-1205): either side of the delay,
//! as gRPC's connection backoff jitters, never only down. A jitter only
//! down shortens every wait on average and, at a backoff's cap, bunches
//! every retry just under it; a draw read the wrong way round would make
//! a host's fixed draw give other delays than the ones it asserts.

use angzarr_proto::time::SignedDuration;
use std::time::Duration;

use super::*;

fn ms(millis: i64) -> SignedDuration {
    SignedDuration::from_millis(millis)
}

#[test]
fn a_draw_moves_the_delay_either_side_by_up_to_its_jitter() {
    let base = ms(1_000);
    assert_eq!(jittered(base, 0.2, 0.0), ms(800), "the least");
    assert_eq!(jittered(base, 0.2, 0.25), ms(900));
    assert_eq!(jittered(base, 0.2, 0.5), ms(1_000), "none");
    assert_eq!(jittered(base, 0.2, 0.75), ms(1_100));
    assert_eq!(jittered(base, 0.2, 1.0), ms(1_200), "the most");
    assert_eq!(jittered(base, 0.0, 0.0), base, "no jitter, no move");
}

/// Why: the jitter and the draw are the host's (from configuration, from
/// its own randomness): one out of range, or NaN, must neither panic (in a
/// release build, `panic = "abort"`, it would end the process) nor take a
/// delay below zero or past twice itself.
#[test]
fn a_jitter_or_draw_out_of_range_or_nan_is_held_to_its_range() {
    let base = ms(1_000);
    assert_eq!(
        jittered(base, 7.0, 0.0),
        SignedDuration::ZERO,
        "a jitter past 1 is 1"
    );
    assert_eq!(jittered(base, 7.0, 1.0), ms(2_000));
    assert_eq!(jittered(base, -1.0, 0.0), base, "a jitter below 0 is 0");
    assert_eq!(jittered(base, 0.2, 7.0), ms(1_200), "a draw past 1 is 1");
    assert_eq!(jittered(base, 0.2, -7.0), ms(800), "a draw below 0 is 0");
    assert_eq!(jittered(base, f64::NAN, 0.0), base, "a NaN jitter is none");
    assert_eq!(
        jittered(base, 0.2, f64::NAN),
        base,
        "a NaN draw moves nothing"
    );
    assert_eq!(
        jittered(Duration::MAX, 0.2, 1.0),
        SignedDuration::MAX,
        "past a Duration is the longest"
    );
}

/// Why: the default randomness must be a fraction the jitter can read: one
/// outside `[0, 1)` would be clamped to an end, every delay the least or
/// the most, the jitter lost. Draws that never differ would be no
/// randomness at all.
#[test]
fn the_hasher_draw_is_a_fraction_and_varies() {
    let draws: Vec<f64> = (0..64).map(|_| hasher_draw()).collect();
    assert!(
        draws.iter().all(|draw| (0.0..1.0).contains(draw)),
        "{draws:?}"
    );
    assert!(
        draws.iter().any(|draw| *draw != draws[0]),
        "64 draws all alike: {draws:?}"
    );
}

#[test]
fn a_fraction_is_held_to_zero_to_one_and_nan_is_none() {
    assert_eq!(fraction(0.3), 0.3);
    assert_eq!(fraction(-0.3), 0.0);
    assert_eq!(fraction(1.3), 1.0);
    assert_eq!(fraction(f64::NAN), 0.0);
}

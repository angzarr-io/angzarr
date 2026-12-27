//! Which store failure is a lost store: the one class nothing is tried again on
//! (decision 14.164). A transient or unwritable store, or a
//! damaged one, taken for lost would give up what should have waited;
//! a lost one taken for any other would be retried on a connection that
//! can no longer be trusted.

use angzarr_ports::{Cause, StoreError};

use super::*;

fn cause() -> Cause {
    Cause::new("angzarr-bus-test-cause", [])
}

#[test]
fn only_a_store_lost_for_good_is_lost() {
    let lost = StoreError::Lost { cause: cause() };
    assert!(lost.is_lost());
    assert!(StoreError::FormatChanged.is_lost());
    let others = [
        StoreError::transient(cause()),
        StoreError::unwritable(cause()),
        StoreError::Damaged { cause: cause() },
    ];
    for other in others {
        assert!(!other.is_lost(), "{other:?} is not lost");
    }
}

/// A cascade is lost as its first error is: a store lost whose rollback
/// then failed is still lost, and a contention whose rollback was lost is
/// still contention (the first is the cause).
#[test]
fn a_cascade_is_lost_as_its_first_error_is() {
    let lost = StoreError::Lost { cause: cause() }.then(StoreError::transient(cause()));
    assert!(lost.is_lost());
    let contended = StoreError::transient(cause()).then(StoreError::Lost { cause: cause() });
    assert!(!contended.is_lost());
}

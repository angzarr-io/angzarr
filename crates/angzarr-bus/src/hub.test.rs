//! A handler's step that met a store failure answers by its class
//! (decision 14.164): a store lost for good must answer lost, so the serve
//! ends on it rather than hand it again on a connection that can no longer
//! be trusted; any other must answer held, for a store that passes would
//! otherwise end a serve that should have waited.

use angzarr_ports::{Cause as StoreCause, StoreError};

use super::*;

fn cause() -> StoreCause {
    StoreCause::new("angzarr-bus-test-cause", [])
}

#[test]
fn a_lost_store_under_a_step_answers_lost_with_its_cause() {
    let answer = Answer::held_or_lost(StoreError::Lost { cause: cause() });
    assert_eq!(answer, Answer::Lost(cause()));
}

#[test]
fn any_other_store_failure_under_a_step_answers_held() {
    let transient = StoreError::transient(cause());
    let answer = Answer::held_or_lost(transient.clone());
    assert_eq!(answer, Answer::Held(Cause::of(&transient).into()));
}

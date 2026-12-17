use std::future::Future;
use std::pin::pin;
use std::task::{Context, Poll, Waker};

use angzarr_proto::v1::{Diagnostic, RuntimeCondition, RuntimeFailure, RuntimeReadiness};

use super::{is_liveness, RuntimeConditions, Statuses};

fn failure(code: &str) -> Diagnostic {
    Diagnostic {
        code: code.to_string(),
        typed_args: Vec::new(),
    }
}

/// `future` polled once, with a waker that does nothing.
fn poll_once<F: Future>(future: F) -> Poll<F::Output> {
    let mut future = pin!(future);
    future
        .as_mut()
        .poll(&mut Context::from_waker(Waker::noop()))
}

/// Decision 14.164 (`health.md` §1): an empty set is ready, so a runtime
/// with no condition serves all three statuses.
#[test]
fn a_runtime_with_no_condition_serves_every_status() {
    let conditions = RuntimeConditions::new();
    assert_eq!(conditions.readiness(), RuntimeReadiness::default());
    assert_eq!(
        conditions.statuses(),
        Statuses {
            liveness: true,
            readiness: true,
            overall: true
        }
    );
}

/// `health.md` §2: a runtime registers its names before it starts, its
/// readiness NOT_SERVING (STARTING, with no failure) and its liveness
/// SERVING, so a probe never meets NOT_FOUND and never restarts a runtime
/// still starting.
#[test]
fn a_starting_runtime_is_alive_and_not_ready() {
    let conditions = RuntimeConditions::starting();
    assert_eq!(
        conditions.readiness(),
        RuntimeReadiness {
            conditions: vec![RuntimeCondition::Starting as i32],
            failures: Vec::new(),
        }
    );
    assert_eq!(
        conditions.statuses(),
        Statuses {
            liveness: true,
            readiness: false,
            overall: false
        }
    );
}

/// `health.md` §3: only STORE_LOST and WRITER_WEDGED take liveness down; a
/// restart mends neither UNWRITABLE nor STORE_DAMAGED nor any other, so
/// each of those drains and never restarts. Liveness down is readiness
/// down too.
#[test]
fn only_a_lost_store_or_a_wedged_writer_takes_liveness_down() {
    for condition in [
        RuntimeCondition::Starting,
        RuntimeCondition::Stopping,
        RuntimeCondition::Unwritable,
        RuntimeCondition::StoreUnreadable,
        RuntimeCondition::StoreDamaged,
        RuntimeCondition::StoreLocked,
        RuntimeCondition::StoreLost,
        RuntimeCondition::WriterWedged,
        RuntimeCondition::Unregistered,
        RuntimeCondition::UpcasterUnavailable,
    ] {
        let conditions = RuntimeConditions::new();
        conditions.set(condition, Some(failure("x-down")));
        let live = !matches!(
            condition,
            RuntimeCondition::StoreLost | RuntimeCondition::WriterWedged
        );
        assert_eq!(is_liveness(condition), !live, "{condition:?}");
        assert_eq!(
            conditions.statuses(),
            Statuses {
                liveness: live,
                readiness: false,
                overall: false
            },
            "{condition:?}"
        );
    }
}

/// `health.md` §3: each condition reports the last failure seen that set
/// or kept it, and clearing it clears its failure with it.
#[test]
fn a_condition_reports_its_last_failure_until_cleared() {
    let conditions = RuntimeConditions::new();
    conditions.set(RuntimeCondition::Unwritable, Some(failure("first")));
    conditions.set(RuntimeCondition::Unwritable, Some(failure("second")));
    conditions.set(RuntimeCondition::Stopping, None);
    assert_eq!(
        conditions.readiness(),
        RuntimeReadiness {
            conditions: vec![
                RuntimeCondition::Stopping as i32,
                RuntimeCondition::Unwritable as i32
            ],
            failures: vec![RuntimeFailure {
                condition: RuntimeCondition::Unwritable as i32,
                cause: Some(failure("second")),
                store: String::new(),
            }],
        }
    );
    conditions.clear(RuntimeCondition::Unwritable);
    assert!(!conditions.holds(RuntimeCondition::Unwritable));
    assert!(conditions.holds(RuntimeCondition::Stopping));
    assert!(conditions.readiness().failures.is_empty());
}

/// A watch (Health/Watch, WatchRuntimeReadiness) is woken at each change
/// and only then: setting what already holds as it is, or clearing what
/// does not hold, is no change, so a watcher never streams a repeat.
#[test]
fn a_watcher_is_woken_at_a_change_and_never_without_one() {
    let conditions = RuntimeConditions::new();
    let seen = conditions.version();
    assert_eq!(poll_once(conditions.changed(seen)), Poll::Pending);
    conditions.clear(RuntimeCondition::Unwritable);
    assert_eq!(poll_once(conditions.changed(seen)), Poll::Pending);
    conditions.set(RuntimeCondition::Unwritable, Some(failure("full")));
    let Poll::Ready(now) = poll_once(conditions.changed(seen)) else {
        panic!("a change resolves a watch");
    };
    conditions.set(RuntimeCondition::Unwritable, Some(failure("full")));
    assert_eq!(poll_once(conditions.changed(now)), Poll::Pending);
    conditions.set(RuntimeCondition::Unwritable, Some(failure("io")));
    assert!(
        poll_once(conditions.changed(now)).is_ready(),
        "a new failure is a change"
    );
}

/// The handle is shared: a clone sees and wakes what the original does,
/// so the runtime that sets a condition and the server that serves it
/// hold one state.
#[test]
fn a_clone_shares_the_conditions() {
    let conditions = RuntimeConditions::new();
    let served = conditions.clone();
    let seen = served.version();
    conditions.set(RuntimeCondition::StoreLost, Some(failure("moved")));
    assert!(poll_once(served.changed(seen)).is_ready());
    assert!(!served.statuses().liveness);
}

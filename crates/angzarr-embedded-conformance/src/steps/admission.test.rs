//! component_admission.feature's call cut short before its write begins
//! (C-1124, its dropped call): a call is its caller's own future, the
//! kernel's `handle_any`, so a caller that gives it up while business code
//! is still deciding drops the whole step with it, and nothing it would
//! have written is written. The same command id resent is decided afresh.
//! The inbox, the stop and the caller's deadline are tagged
//! (`unbound_component_tasks`).

use std::future::Future as _;
use std::pin::pin;
use std::sync::Arc;
use std::task::{Context, Waker};

use angzarr_embedded::Input;

use crate::tests::bind::{done, given, when, Binding, Captures as _};
use crate::tests::world::Coordinator;

/// The events a stream holds before the scenario, at its head: one created,
/// the rest added.
fn history(next_sequence: usize) -> Vec<&'static str> {
    let added = std::iter::repeat_n("ItemAdded", next_sequence.saturating_sub(1));
    std::iter::once("OrderCreated")
        .chain(added)
        .take(next_sequence)
        .collect()
}

/// This module's steps, bound.
pub(crate) const STEPS: &[Binding<Coordinator>] = &[
    given(
        r#"^an "(\w+)" aggregate "([\w-]+)" at next_sequence (\d+)$"#,
        |w, c| {
            aggregate_at(w, c.arg(0), c.arg(1), c.arg(2));
            done()
        },
    ),
    when(r"^the caller drops the call$", |w, _| {
        drops_the_call(w);
        done()
    }),
];

fn aggregate_at(w: &mut Coordinator, aggregate: String, name: String, next_sequence: usize) {
    w.aggregate(&aggregate);
    let cover = w.cover(&aggregate, &name);
    w.write(&cover, &history(next_sequence));
    w.speak_of_stream(cover);
}

/// The caller's call, its first poll run to where it waits on business
/// code, then dropped by its caller.
fn drops_the_call(w: &mut Coordinator) {
    w.begin();
    let input = w.pending.pop().expect("a call to drop");
    let Input::Command(book) = input.clone() else {
        panic!("a command, not {input:?}");
    };
    let aggregate = book.cover.as_ref().expect("a cover").aggregate.clone();
    let registry = Arc::new(w.registry());
    let sampled = w.next_sample();
    let store = w.store.clone();
    {
        let kernel = w.kernel(&registry);
        let mut call = pin!(kernel.handle_any(&store, book, &sampled));
        let mut context = Context::from_waker(Waker::noop());
        let polled = call.as_mut().poll(&mut context);
        assert!(
            polled.is_pending(),
            "answered before business code: {polled:?}"
        );
    }
    let delivered = w.business(&aggregate).delivered();
    assert_eq!(
        delivered.len(),
        1,
        "business code still deciding: {delivered:?}"
    );
    w.dropped.push(input);
}

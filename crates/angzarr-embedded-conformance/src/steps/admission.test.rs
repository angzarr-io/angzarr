//! fact_flow.feature's call cut short before its write begins (C-1124, its
//! dropped call): a call is its caller's own future, the kernel's
//! `handle_any`, so a client that gives it up while business code is still
//! deciding drops the whole step with it, and nothing it would have written
//! is written. The same command id sent again is decided afresh. The client's
//! deadline is tagged (`unbound_component_tasks`).

use std::future::Future as _;
use std::pin::pin;
use std::sync::Arc;
use std::task::{Context, Waker};

use angzarr_embedded::Input;

use crate::tests::bind::{done, then, when, Binding};
use crate::tests::messages::{marked, message, nothing_recorded, sends, since_sent};
use crate::tests::world::Coordinator;

/// This module's steps, bound.
pub(crate) const STEPS: &[Binding<Coordinator>] = &[
    when(r"^the client drops the call$", |w, _| {
        drops_the_call(w);
        done()
    }),
    then(r"^the client is answered nothing$", |w, _| {
        assert!(w.handled.is_empty(), "{:?}", w.handled);
        done()
    }),
    then(
        r"^the command records nothing, even when business logic then answers it$",
        |w, _| {
            w.business("order").every(|answer| answer.stall = false);
            nothing_recorded(w);
            done()
        },
    ),
    then(
        r"^sent again with the same id, it is decided afresh, its ItemAdded event recorded at sequence 3 with delivery APPLIED$",
        |w, _| {
            Box::pin(async move {
                let message = w.said.message.clone().expect("the message");
                sends(w, message).await;
                assert_eq!(w.answer().delivery(), Some("APPLIED"), "{:?}", w.answer());
                assert_eq!(since_sent(w), [("ItemAdded".to_string(), 3)]);
            })
        },
    ),
];

/// The client's call, its first poll run to where it waits on business
/// code, then dropped by its client.
fn drops_the_call(w: &mut Coordinator) {
    let cover = w.order();
    let input = message(w, "a client's AddItem command", &cover, None);
    marked(w, &input);
    let Input::Command(book) = input else {
        panic!("a command, not {input:?}");
    };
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
    let delivered = w.business("order").delivered();
    assert_eq!(delivered.len(), 1, "business code decides: {delivered:?}");
}

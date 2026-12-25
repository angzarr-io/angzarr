//! per_call_delivery.feature's deleted stream (C-1317), as a policy that
//! follows it is told: the store's own purge, by `Kernel::purge`, and the mark
//! it leaves handed as each event is.

use angzarr_embedded::angzarr_router::page_event;

use crate::tests::bind::{done, given, then, when, Binding, Captures as _};
use crate::tests::policies::last_policy;
use crate::tests::policy::{bare, locked};
use crate::tests::world::{sref, Coordinator};

/// This module's steps, bound.
pub(crate) const STEPS: &[Binding<Coordinator>] = &[
    given(
        r#"^a policy "(\w+)", which has nothing to do then, follows "order" events and has processed order "([\w-]+)" to sequence (\d+), its last event$"#,
        |w, c| {
            Box::pin(async move {
                w.policy(c.text(0), "order", "inventory");
                let order = w.cover("order", c.text(1));
                w.speak_of(c.text(1));
                let last: usize = c.arg(2);
                w.write(&order, &vec!["OrderNoteAdded"; last + 1]);
                w.hears_of(std::slice::from_ref(&order)).await;
                assert_eq!(handed(w).len(), last + 1);
            })
        },
    ),
    when(r#"^order "([\w-]+)" is deleted$"#, |w, c| {
        Box::pin(async move {
            let order = w.cover("order", c.text(0));
            let head = w.pages(&order).len() as u64;
            let registry = std::sync::Arc::new(w.registry());
            let sampled = w.next_sample();
            let (kernel, store) = (w.kernel(&registry), w.store.clone());
            let purged = kernel.purge(&store, sref(&order), head, &sampled).await;
            purged.expect("the order is deleted");
        })
    }),
    then(
        r"^the handler is handed the order's delete at sequence (\d+), once, and answers nothing$",
        |w, c| {
            let handed = handed(w);
            let deletes = handed.iter().filter(|(event, _)| event == "StreamDeleted");
            let deletes: Vec<u64> = deletes.map(|(_, at)| *at).collect();
            assert_eq!(deletes, [c.arg::<u64>(0)]);
            assert!(w.business("inventory").delivered().is_empty());
            done()
        },
    ),
    then(
        r"^its position on the stream is past it, nothing else of the stream is in its record, and nothing is dead-lettered$",
        |w, _| {
            let name = last_policy(w).name;
            let (_, at) = handed(w).pop().expect("the delete");
            assert_eq!(w.position(&name, &w.order()), at + 1);
            assert_eq!(w.letters(), []);
            done()
        },
    ),
    then(
        r"^a late copy of an event of the stream delivered to it afterwards is not handed to it$",
        |w, _| {
            Box::pin(async move {
                let before = handed(w);
                let order = w.order();
                w.hears_of(&[order]).await;
                assert_eq!(handed(w), before);
            })
        },
    ),
];

/// The events the policy was handed, by bare type and sequence, in order.
fn handed(w: &Coordinator) -> Vec<(String, u64)> {
    let script = &w.policies.last().expect("a policy").script;
    let sources = locked(script).sources.clone();
    let pages = sources.into_iter().flat_map(|book| book.pages);
    pages
        .map(|page| {
            let event = page_event(&page).map(bare).unwrap_or_default();
            (event, page.plain_sequence())
        })
        .collect()
}

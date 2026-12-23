//! The runtime store's conformance checks: what every
//! [`RuntimeStore`] must do, so a runtime can rely on its suspensions
//! (decisions 14.163 and 14.165; `bus-interface.md` §6.1). A backend that
//! keeps the runtime's operational state runs them with
//! [`runtime_store_contract!`](crate::runtime_store_contract), one test
//! per check, each on a fresh, EMPTY store (or, in `shared_handles`, two
//! handles on one fresh store). A store that keeps none runs
//! `store_contract!`'s `import_keeps_no_runtime_state` instead.
//!
//! Every check is proven able to fail: `tests/runtime_store_meta.rs` runs
//! it on a store broken on purpose and requires it to catch the bug.
//!
//! | Arm | Needs | Takes |
//! |---|---|---|
//! | (none) | [`RuntimeStore`], [`EventStore`] | a store |
//! | `shared_handles` | [`RuntimeStore`] | two handles |
//! | `export` | [`RuntimeStore`], [`Export`], [`Store`] | a store |
//! | `import` | [`RuntimeStore`], [`Import`], [`Store`] | a store |
//! | `follow` | [`RuntimeStore`], [`CommitNotify`], [`Store`] | a store |

use angzarr_proto::uuid::Uuid;

use super::{
    append, assert_handed, export_of, fork, main_stream, page, page_rows, pages_of, pages_read,
    Exported,
};
use crate::error::StoreError;
use crate::notify::CommitNotify;
use crate::runtime_store::{RuntimeStore, Suspension};
use crate::store::{EventStore, Export, Import, ImportRow, Store};
use crate::stream::StreamRef;

/// Every check's name, in [`runtime_store_contract!`](crate::runtime_store_contract)'s
/// arms.
pub const CHECKS: &[&str] = &[
    "a_suspension_put_twice_is_in_place_once",
    "a_stream_suspension_holds_its_stream_in_its_edition_alone",
    "an_aggregate_suspension_holds_every_stream_of_it",
    "a_suspension_for_every_handler_holds_each_handler",
    "a_resume_lifts_exactly_the_suspension_it_names",
    "a_resume_of_a_suspension_not_in_place_is_refused_naming_it",
    "a_components_suspensions_are_its_own_and_every_handlers_in_order",
    "a_store_keeping_runtime_state_offers_it",
    "a_suspension_through_one_handle_holds_on_another",
    "an_export_carries_every_suspension_after_the_streams_in_order",
    "an_imported_suspension_is_in_place",
    "an_import_into_a_store_holding_only_a_suspension_is_refused",
    "a_lifted_suspension_hands_over_its_stream_alone",
];

/// Root `n`.
fn root(n: u8) -> Uuid {
    Uuid::from_bytes([n; 16])
}

/// `aggregate`'s stream `n` in `edition`.
fn in_edition(aggregate: &'static str, n: u8, edition: &'static str) -> StreamRef<'static> {
    StreamRef::in_edition(aggregate, edition, root(n))
}

/// Put `suspension` in place, which must be answered.
async fn suspend<S: RuntimeStore>(store: &S, suspension: &Suspension) {
    if let Err(e) = store.suspend(suspension).await {
        panic!("{suspension:?} is not put in place: {e}");
    }
}

/// Whether `component` is suspended on `stream`, which must be answered.
async fn held<S: RuntimeStore>(store: &S, component: &str, stream: StreamRef<'_>) -> bool {
    match store.is_suspended(component, stream).await {
        Ok(held) => held,
        Err(e) => panic!("whether {component} is suspended on {stream:?} is not answered: {e}"),
    }
}

/// `component`'s suspensions, which must be answered.
async fn listed<S: RuntimeStore>(store: &S, component: &str) -> Vec<Suspension> {
    match store.suspensions(component).await {
        Ok(listed) => listed,
        Err(e) => panic!("{component}'s suspensions are not listed: {e}"),
    }
}

/// The spec: "A suspension already in place is answered success,
/// unchanged." Put twice, it is one suspension: one resume lifts it.
pub async fn a_suspension_put_twice_is_in_place_once<S: RuntimeStore>(store: S) {
    let s = main_stream("order", 1);
    let one = Suspension::of_stream(s).for_component("summary");
    assert!(
        !held(&store, "summary", s).await,
        "nothing is suspended yet"
    );
    suspend(&store, &one).await;
    assert!(held(&store, "summary", s).await, "it is in place");
    assert_eq!(store.suspend(&one).await, Ok(()), "again is no error");
    assert_eq!(
        listed(&store, "summary").await,
        std::slice::from_ref(&one),
        "kept once"
    );
    assert_eq!(store.resume_suspension(&one).await, Ok(()), "lifted");
    assert!(
        !held(&store, "summary", s).await,
        "one resume lifts a suspension put twice"
    );
}

/// SuspendStream holds one stream, in its edition alone, for the one
/// handler it names (C-1446, decision 14.180): not the root in another
/// edition, nor another root, aggregate or handler.
pub async fn a_stream_suspension_holds_its_stream_in_its_edition_alone<S>(store: S)
where
    S: RuntimeStore,
{
    let main = main_stream("order", 1);
    let forked = in_edition("order", 2, "what-if");
    for stream in [main, forked] {
        let suspension = Suspension::of_stream(stream).for_component("summary");
        suspend(&store, &suspension).await;
        assert!(held(&store, "summary", stream).await, "{stream:?}, named");
        assert!(!held(&store, "audit", stream).await, "another handler");
    }
    for (runs, what) in [
        (
            in_edition("order", 1, "what-if"),
            "main's root in an edition",
        ),
        (main_stream("order", 2), "an edition's root in main"),
        (in_edition("order", 2, "other"), "it in another edition"),
        (main_stream("order", 3), "another root"),
        (main_stream("payment", 1), "another aggregate's same root"),
    ] {
        assert!(!held(&store, "summary", runs).await, "{what}");
    }
}

/// SuspendAggregate holds every stream of the domain, and no other
/// aggregate's.
pub async fn an_aggregate_suspension_holds_every_stream_of_it<S: RuntimeStore>(store: S) {
    suspend(
        &store,
        &Suspension::of_aggregate("order").for_component("audit"),
    )
    .await;
    for (stream, what) in [
        (main_stream("order", 1), "a root"),
        (main_stream("order", 2), "another root"),
        (in_edition("order", 3, "what-if"), "a root in an edition"),
    ] {
        assert!(held(&store, "audit", stream).await, "{what}");
    }
    assert!(
        !held(&store, "audit", main_stream("payment", 1)).await,
        "another aggregate flows"
    );
    assert!(
        !held(&store, "summary", main_stream("order", 1)).await,
        "another handler"
    );
}

/// With no component, a suspension holds every event handler reading the
/// scope: one command freezes a domain for all its readers.
pub async fn a_suspension_for_every_handler_holds_each_handler<S: RuntimeStore>(store: S) {
    let s = main_stream("order", 1);
    suspend(&store, &Suspension::of_stream(s)).await;
    suspend(&store, &Suspension::of_aggregate("cart")).await;
    for handler in ["summary", "order-to-inventory"] {
        assert!(held(&store, handler, s).await, "{handler} on the root");
        assert!(
            held(&store, handler, main_stream("cart", 4)).await,
            "{handler} on the aggregate"
        );
        assert!(
            !held(&store, handler, main_stream("order", 2)).await,
            "{handler} on another root"
        );
    }
}

/// ResumeSuspension "lifts exactly the suspension it names ... and
/// nothing else: a stream another suspension covers stays suspended".
pub async fn a_resume_lifts_exactly_the_suspension_it_names<S: RuntimeStore>(store: S) {
    let s = main_stream("order", 1);
    let named = Suspension::of_stream(s).for_component("summary");
    let every = Suspension::of_stream(s);
    let aggregate = Suspension::of_aggregate("order").for_component("summary");
    let forked = Suspension::of_stream(in_edition("order", 1, "what-if")).for_component("summary");
    for suspension in [&named, &every, &aggregate, &forked] {
        suspend(&store, suspension).await;
    }
    assert_eq!(store.resume_suspension(&named).await, Ok(()));
    let mut left = vec![aggregate.clone(), every.clone(), forked.clone()];
    left.sort();
    assert_eq!(listed(&store, "summary").await, left, "the others stay");
    assert!(
        held(&store, "summary", s).await,
        "still covered by the others"
    );
    assert_eq!(store.resume_suspension(&every).await, Ok(()));
    assert!(
        held(&store, "summary", s).await,
        "the aggregate's still covers the root"
    );
    assert_eq!(store.resume_suspension(&aggregate).await, Ok(()));
    assert!(!held(&store, "summary", s).await, "every one of it lifted");
    assert_eq!(
        listed(&store, "summary").await,
        std::slice::from_ref(&forked),
        "its root's in an edition stays"
    );
    assert_eq!(store.resume_suspension(&forked).await, Ok(()));
    assert_eq!(listed(&store, "summary").await, [], "none is left");
}

/// A resume of one not in place is NOT_FOUND
/// `ANGZARR_REASON_SUSPENSION_NOT_FOUND`, naming it, and changes nothing:
/// not even one that would cover the same streams.
pub async fn a_resume_of_a_suspension_not_in_place_is_refused_naming_it<S>(store: S)
where
    S: RuntimeStore,
{
    let s = main_stream("order", 1);
    let named = Suspension::of_stream(s).for_component("summary");
    assert_eq!(
        store.resume_suspension(&named).await,
        Err(named.not_found()),
        "none is in place"
    );
    let aggregate = Suspension::of_aggregate("order");
    suspend(&store, &aggregate).await;
    for absent in [
        named.clone(),
        Suspension::of_stream(s),
        Suspension::of_aggregate("order").for_component("summary"),
        Suspension::of_stream(in_edition("order", 1, "what-if")),
    ] {
        assert_eq!(
            store.resume_suspension(&absent).await,
            Err(absent.not_found()),
            "{absent:?} is not the one in place"
        );
    }
    assert_eq!(listed(&store, "summary").await, [aggregate], "unchanged");
    assert!(held(&store, "summary", s).await, "still suspended");
}

/// A component's suspensions are those naming it and those for every
/// handler, never another component's, in their order: what its
/// readiness reports as SUSPENDED.
pub async fn a_components_suspensions_are_its_own_and_every_handlers_in_order<S>(store: S)
where
    S: RuntimeStore,
{
    let mine = [
        Suspension::of_stream(main_stream("payment", 2)).for_component("summary"),
        Suspension::of_stream(in_edition("order", 1, "what-if")).for_component("summary"),
        Suspension::of_stream(main_stream("order", 9)),
        Suspension::of_aggregate("order").for_component("summary"),
        Suspension::of_stream(main_stream("order", 1)).for_component("summary"),
        Suspension::of_aggregate("order"),
    ];
    let theirs = [
        Suspension::of_aggregate("order").for_component("audit"),
        Suspension::of_stream(main_stream("order", 1)).for_component("audit"),
    ];
    for suspension in mine.iter().chain(&theirs) {
        suspend(&store, suspension).await;
    }
    let mut want = mine.to_vec();
    want.sort();
    assert_eq!(listed(&store, "summary").await, want);
    assert_eq!(
        listed(&store, "billing").await,
        [
            Suspension::of_aggregate("order"),
            Suspension::of_stream(main_stream("order", 9)),
        ],
        "a component named by none has every handler's alone"
    );
}

/// A runtime holds the store as a plain [`Store`]: it finds the
/// suspensions through [`EventStore::runtime_store`], and what it puts in
/// place there is the store's own.
pub async fn a_store_keeping_runtime_state_offers_it<S>(store: S)
where
    S: EventStore + RuntimeStore,
{
    let s = main_stream("order", 1);
    let suspension = Suspension::of_stream(s).for_component("summary");
    let offered = store
        .runtime_store()
        .expect("a store keeping runtime state offers it");
    assert_eq!(offered.suspend(&suspension).await, Ok(()));
    assert!(held(&store, "summary", s).await, "the store's own");
    assert_eq!(offered.is_suspended("summary", s).await, Ok(true));
    assert_eq!(
        offered.suspensions("summary").await,
        Ok(vec![suspension.clone()])
    );
    assert_eq!(offered.resume_suspension(&suspension).await, Ok(()));
    assert!(!held(&store, "summary", s).await, "lifted through it");
}

/// Durable where the store is: what one handle (one process) puts in
/// place holds on another, and what one lifts is lifted for the other.
pub async fn a_suspension_through_one_handle_holds_on_another<S: RuntimeStore>((a, b): (S, S)) {
    let s = main_stream("order", 1);
    let suspension = Suspension::of_aggregate("order").for_component("summary");
    suspend(&a, &suspension).await;
    assert!(held(&b, "summary", s).await, "the other handle sees it");
    assert_eq!(
        listed(&b, "summary").await,
        std::slice::from_ref(&suspension)
    );
    assert_eq!(b.resume_suspension(&suspension).await, Ok(()));
    assert!(!held(&a, "summary", s).await, "lifted for the first");
}

/// Decision 14.165: an export carries the suspensions with the positions
/// and the letters: after every stream's rows, each once, in their order.
pub async fn an_export_carries_every_suspension_after_the_streams_in_order<S>(store: S)
where
    S: Store + Export + RuntimeStore,
{
    let s = main_stream("order", 1);
    let pages = [page(0, 1)];
    super::append(&store, s, 0, &pages).await.unwrap();
    let mut suspensions = [
        Suspension::of_stream(in_edition("order", 1, "what-if")),
        Suspension::of_stream(main_stream("order", 1)).for_component("summary"),
        Suspension::of_aggregate("payment"),
        Suspension::of_aggregate("order").for_component("audit"),
    ];
    for suspension in &suspensions {
        suspend(&store, suspension).await;
    }
    suspensions.sort();
    let mut want = pages_of(s, &pages);
    want.extend(suspensions.into_iter().map(Exported::Suspension));
    assert_eq!(export_of(&store, "pages and suspensions").await, want);
}

/// Decision 14.165: an import restores the suspensions, so a store moved
/// keeps what suspended it.
pub async fn an_imported_suspension_is_in_place<S>(store: S)
where
    S: Store + Import + RuntimeStore,
{
    let s = main_stream("order", 1);
    let forked = in_edition("order", 2, "what-if");
    let suspensions = [
        Suspension::of_stream(forked).for_component("summary"),
        Suspension::of_stream(s).for_component("summary"),
        Suspension::of_aggregate("payment"),
    ];
    let mut rows = page_rows(s, &[page(0, 1)]);
    rows.extend(suspensions.iter().cloned().map(ImportRow::Suspension));
    let imported = store
        .import(&rows)
        .await
        .unwrap_or_else(|e| panic!("the import is not landed: {e}"));
    assert_eq!(imported.suspensions, 3, "each counted");
    assert!(held(&store, "summary", s).await, "the stream's");
    assert!(held(&store, "summary", forked).await, "an edition's");
    assert!(
        held(&store, "audit", main_stream("payment", 3)).await,
        "every handler's"
    );
    let mut want = suspensions.to_vec();
    want.sort();
    assert_eq!(listed(&store, "summary").await, want);
}

/// A suspension alone makes a store not empty: an import over it would
/// land beside state it never exported.
pub async fn an_import_into_a_store_holding_only_a_suspension_is_refused<S>(store: S)
where
    S: Store + Import + RuntimeStore,
{
    suspend(&store, &Suspension::of_aggregate("order")).await;
    let s = main_stream("ledger", 9);
    assert_eq!(
        store.import(&page_rows(s, &[page(0, 1)])).await,
        Err(StoreError::ImportTargetNotEmpty),
        "an import into a store holding a suspension is refused"
    );
    assert_eq!(pages_read(&store, s).await, [], "nothing of it landed");
}

/// Why: a suspended stream's events wait, and no event need come after
/// them: once the suspension is lifted, nothing but this hand-over starts
/// them. A suspension holds one stream in its edition (decision 14.180), so
/// lifting it hands over that stream and no other: the root in another
/// edition may still be suspended there.
pub async fn a_lifted_suspension_hands_over_its_stream_alone<S>(store: S)
where
    S: Store + CommitNotify + RuntimeStore,
{
    let (main, other) = (main_stream("order", 1), main_stream("order", 2));
    let forked = in_edition("order", 1, "what-if");
    append(&store, main, 0, &[page(0, 1), page(1, 1)])
        .await
        .unwrap();
    append(&store, other, 0, &[page(0, 1)]).await.unwrap();
    fork(&store, forked).await;
    let of = |stream| Suspension::of_stream(stream).for_component("summary");
    for stream in [main, forked] {
        suspend(&store, &of(stream)).await;
    }
    let mut follower = store.follow();
    for (stream, head) in [(forked, 3), (main, 2)] {
        store.resume_suspension(&of(stream)).await.unwrap();
        assert_handed(&mut follower, &[(stream, head..head)], "lifted");
    }
}

/// One test per check of an arm, under the caller's test attribute, each
/// on a fresh store (or pair) from the last argument, evaluated once per
/// test inside its `async fn`. `runtime_store_contract!(#[tokio::test],
/// $fresh)` runs the checks every [`RuntimeStore`] passes; the
/// `shared_handles`, `export` and `import` arms (see the module's table)
/// are run by a store with those capabilities.
#[macro_export]
macro_rules! runtime_store_contract {
    ($(#[$t:meta])+, $f:expr) => {
        $crate::runtime_store_contract!(@each [$(#[$t])+], $f;
            a_suspension_put_twice_is_in_place_once,
            a_stream_suspension_holds_its_stream_in_its_edition_alone,
            an_aggregate_suspension_holds_every_stream_of_it,
            a_suspension_for_every_handler_holds_each_handler,
            a_resume_lifts_exactly_the_suspension_it_names,
            a_resume_of_a_suspension_not_in_place_is_refused_naming_it,
            a_components_suspensions_are_its_own_and_every_handlers_in_order,
            a_store_keeping_runtime_state_offers_it,
        );
    };
    (shared_handles, $(#[$t:meta])+, $f:expr) => {
        $crate::runtime_store_contract!(@each [$(#[$t])+], $f;
            a_suspension_through_one_handle_holds_on_another,
        );
    };
    (export, $(#[$t:meta])+, $f:expr) => {
        $crate::runtime_store_contract!(@each [$(#[$t])+], $f;
            an_export_carries_every_suspension_after_the_streams_in_order,
        );
    };
    (import, $(#[$t:meta])+, $f:expr) => {
        $crate::runtime_store_contract!(@each [$(#[$t])+], $f;
            an_imported_suspension_is_in_place,
            an_import_into_a_store_holding_only_a_suspension_is_refused,
        );
    };
    (follow, $(#[$t:meta])+, $f:expr) => {
        $crate::runtime_store_contract!(@each [$(#[$t])+], $f;
            a_lifted_suspension_hands_over_its_stream_alone,
        );
    };
    (@each [$($a:tt)*], $f:expr; $check:ident, $($rest:ident,)*) => {
        $($a)*
        async fn $check() {
            $crate::contract::runtime_store::$check($f).await;
        }
        $crate::runtime_store_contract!(@each [$($a)*], $f; $($rest,)*);
    };
    (@each [$($a:tt)*], $f:expr;) => {};
}

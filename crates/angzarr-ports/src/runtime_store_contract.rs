//! The runtime store's conformance checks: what every
//! [`RuntimeStore`] must do, so a runtime can rely on its suspensions
//! (decisions 14.163 and 14.165; `bus-interface.md` §6.1). A backend that
//! keeps the runtime's operational state runs them with
//! [`runtime_store_contract!`](crate::runtime_store_contract), one test
//! per check, each on a fresh, EMPTY store (or, in `shared_handles`, two
//! handles on one fresh store).
//!
//! Every check is proven able to fail: `tests/it/runtime_store.rs` runs
//! it on a store broken on purpose and requires it to catch the bug.
//!
//! | Arm | Needs | Takes |
//! |---|---|---|
//! | (none) | [`RuntimeStore`], [`Store`] | a store |
//! | `shared_handles` | [`RuntimeStore`], [`DeadLetterStore`], [`Store`] | two handles |
//! | `export` | [`RuntimeStore`], [`Export`], [`Store`] | a store |
//! | `import` | [`RuntimeStore`], [`Import`], [`Store`] | a store |
//! | `follow` | [`RuntimeStore`], [`CommitNotify`], [`Store`] | a store |
//! | `counted` | [`RuntimeStore`], [`DeadLetterStore`], [`Store`] | a store |
//! | `counted_import` | [`RuntimeStore`], [`DeadLetterStore`], [`Import`], [`Store`] | a store |
//! | `counted_delete` | [`RuntimeStore`], [`DeadLetterStore`], [`Delete`], [`Store`] | a store |

use angzarr_proto::uuid::Uuid;

use super::{
    append, assert_handed, at, every_letter, export_of, fails, futures_join, key, main_stream,
    mark, page, page_rows, pages_of, pages_read, put, put_failure, Exported, Fails,
};
use crate::error::StoreError;
use crate::notify::CommitNotify;
use crate::runtime_store::{RuntimeStore, Suspended, Suspension};
use crate::store::{DeadLetterStore, Delete, Export, Import, ImportRow, Store, Write};
use crate::stream::StreamRef;

/// Every check's name, in [`runtime_store_contract!`](crate::runtime_store_contract)'s
/// arms.
pub const CHECKS: &[&str] = &[
    "a_suspension_put_twice_is_in_place_once",
    "a_stream_suspension_holds_its_stream_in_its_edition_alone",
    "an_aggregate_suspension_holds_every_stream_of_it",
    "a_handlers_suspension_holds_every_stream_of_every_aggregate",
    "a_resume_lifts_exactly_the_suspension_it_names",
    "a_handlers_resume_leaves_every_narrower_suspension",
    "a_resume_of_a_suspension_not_in_place_is_refused_naming_it",
    "a_components_suspensions_are_its_own_in_order",
    "a_store_keeping_runtime_state_offers_it",
    "a_suspension_through_one_handle_holds_on_another",
    "an_export_carries_every_suspension_after_the_streams_in_order",
    "an_imported_suspension_is_in_place",
    "an_import_into_a_store_holding_only_a_suspension_is_refused",
    "a_resume_is_handed_to_nobody",
    "the_failure_that_reaches_the_limit_suspends_its_whole_handler",
    "a_stream_that_fails_again_counts_once",
    "a_letter_counts_while_it_rests",
    "a_refused_failure_suspends_nobody",
    "after_a_handlers_resume_only_newly_stopped_streams_count",
    "two_handles_at_the_last_stream_suspend_once",
    "an_imported_letter_counts_as_it_did",
    "a_deleted_stream_counts_no_more_and_lifts_nothing",
];

/// Root `n`.
fn root(n: u8) -> Uuid {
    Uuid::from_bytes([n; 16])
}

/// `aggregate`'s stream `n` in `edition`.
fn in_edition(aggregate: &'static str, n: u8, edition: &'static str) -> StreamRef<'static> {
    StreamRef::in_edition(aggregate, edition, root(n))
}

/// `suspension`, in place since instant `n`.
fn since(suspension: &Suspension, n: u64) -> Suspended {
    Suspended {
        suspension: suspension.clone(),
        since: at(n),
    }
}

/// Put `suspension` in place, which must be answered.
async fn suspend<S: RuntimeStore>(store: &S, suspension: &Suspension) {
    if let Err(e) = store.suspend(&since(suspension, 1)).await {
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

/// `component`'s suspensions and since when each is, which must be answered.
async fn in_place<S: RuntimeStore>(store: &S, component: &str) -> Vec<Suspended> {
    match store.suspensions(component).await {
        Ok(listed) => listed,
        Err(e) => panic!("{component}'s suspensions are not listed: {e}"),
    }
}

/// `component`'s suspensions, which must be answered.
async fn listed<S: RuntimeStore>(store: &S, component: &str) -> Vec<Suspension> {
    let in_place = in_place(store, component).await;
    in_place.into_iter().map(|held| held.suspension).collect()
}

/// The spec: "A suspension already in place is answered success,
/// unchanged." Put twice, it is one suspension, since it was first put: one
/// resume lifts it.
pub async fn a_suspension_put_twice_is_in_place_once<S: RuntimeStore>(store: S) {
    let s = main_stream("order", 1);
    let one = Suspension::of_stream(s, "summary");
    assert!(
        !held(&store, "summary", s).await,
        "nothing is suspended yet"
    );
    suspend(&store, &one).await;
    assert!(held(&store, "summary", s).await, "it is in place");
    let again = store.suspend(&since(&one, 2)).await;
    assert_eq!(again, Ok(()), "again is no error");
    assert_eq!(
        in_place(&store, "summary").await,
        [since(&one, 1)],
        "kept once, since the first"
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
    let what_if = in_edition("order", 2, "what-if");
    for stream in [main, what_if] {
        let suspension = Suspension::of_stream(stream, "summary");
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
    suspend(&store, &Suspension::of_aggregate("order", "audit")).await;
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

/// Why (C-1716): a handler suspended whole is handed nothing of any aggregate
/// it follows, in main or in an edition, while another goes on. It is lifted
/// by its own resume alone, never by an aggregate's.
pub async fn a_handlers_suspension_holds_every_stream_of_every_aggregate<S>(store: S)
where
    S: RuntimeStore,
{
    let whole = Suspension::of_handler("summary");
    suspend(&store, &whole).await;
    let streams = [
        main_stream("order", 1),
        main_stream("payment", 2),
        in_edition("order", 3, "what-if"),
    ];
    for stream in streams {
        assert!(held(&store, "summary", stream).await, "{stream:?}");
        assert!(!held(&store, "audit", stream).await, "another handler");
    }
    let order = Suspension::of_aggregate("order", "summary");
    let not_it = store.resume_suspension(&order).await;
    assert_eq!(not_it, Err(order.not_found()), "the aggregate has none");
    assert_eq!(store.resume_suspension(&whole).await, Ok(()));
    for stream in streams {
        assert!(!held(&store, "summary", stream).await, "{stream:?}, lifted");
    }
}

/// ResumeSuspension "lifts exactly the suspension it names ... and
/// nothing else: a stream another suspension covers stays suspended".
pub async fn a_resume_lifts_exactly_the_suspension_it_names<S: RuntimeStore>(store: S) {
    let s = main_stream("order", 1);
    let named = Suspension::of_stream(s, "summary");
    let other = Suspension::of_stream(s, "audit");
    let aggregate = Suspension::of_aggregate("order", "summary");
    let what_if = Suspension::of_stream(in_edition("order", 1, "what-if"), "summary");
    for suspension in [&named, &other, &aggregate, &what_if] {
        suspend(&store, suspension).await;
    }
    assert_eq!(store.resume_suspension(&named).await, Ok(()));
    let mut left = vec![aggregate.clone(), what_if.clone()];
    left.sort();
    assert_eq!(listed(&store, "summary").await, left, "the others stay");
    assert!(
        held(&store, "audit", s).await,
        "another handler's on the same stream stays"
    );
    assert!(
        held(&store, "summary", s).await,
        "the aggregate's still covers the root"
    );
    assert_eq!(store.resume_suspension(&aggregate).await, Ok(()));
    assert!(!held(&store, "summary", s).await, "every one of it lifted");
    assert_eq!(
        listed(&store, "summary").await,
        std::slice::from_ref(&what_if),
        "its root's in an edition stays"
    );
    assert_eq!(store.resume_suspension(&what_if).await, Ok(()));
    assert_eq!(listed(&store, "summary").await, [], "none is left");
}

/// Why (C-1716, MANAGE-RESUME-001): an operator suspends one stream, or one
/// aggregate, for a reason of its own, which angzarr's suspension of the whole
/// handler and its resume know nothing of. It stays, and holds.
pub async fn a_handlers_resume_leaves_every_narrower_suspension<S>(store: S)
where
    S: RuntimeStore,
{
    let (order, payment) = (main_stream("order", 1), main_stream("payment", 2));
    let whole = Suspension::of_handler("summary");
    let mut narrower = [
        Suspension::of_stream(order, "summary"),
        Suspension::of_stream(in_edition("order", 1, "what-if"), "summary"),
        Suspension::of_aggregate("payment", "summary"),
    ];
    narrower.sort();
    for suspension in narrower.iter().chain([&whole]) {
        suspend(&store, suspension).await;
    }
    assert_eq!(store.resume_suspension(&whole).await, Ok(()));
    assert_eq!(listed(&store, "summary").await, narrower);
    for stream in [order, payment] {
        assert!(held(&store, "summary", stream).await, "{stream:?}");
    }
    let other = main_stream("order", 2);
    assert!(!held(&store, "summary", other).await, "no other");
}

/// A resume of one not in place is NOT_FOUND
/// `ANGZARR_REASON_SUSPENSION_NOT_FOUND`, naming it, and changes nothing:
/// not even one that would cover the same streams.
pub async fn a_resume_of_a_suspension_not_in_place_is_refused_naming_it<S>(store: S)
where
    S: RuntimeStore,
{
    let s = main_stream("order", 1);
    let named = Suspension::of_stream(s, "summary");
    assert_eq!(
        store.resume_suspension(&named).await,
        Err(named.not_found()),
        "none is in place"
    );
    let aggregate = Suspension::of_aggregate("order", "summary");
    suspend(&store, &aggregate).await;
    for absent in [
        named.clone(),
        Suspension::of_aggregate("order", "audit"),
        Suspension::of_stream(in_edition("order", 1, "what-if"), "summary"),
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

/// A component's suspensions are those naming it, never another
/// component's, in their order: what its readiness reports as SUSPENDED.
pub async fn a_components_suspensions_are_its_own_in_order<S>(store: S)
where
    S: RuntimeStore,
{
    let mine = [
        Suspension::of_stream(main_stream("payment", 2), "summary"),
        Suspension::of_stream(in_edition("order", 1, "what-if"), "summary"),
        Suspension::of_aggregate("order", "summary"),
        Suspension::of_stream(main_stream("order", 1), "summary"),
    ];
    let theirs = [
        Suspension::of_aggregate("order", "audit"),
        Suspension::of_stream(main_stream("order", 1), "audit"),
    ];
    for suspension in mine.iter().chain(&theirs) {
        suspend(&store, suspension).await;
    }
    let mut want = mine.to_vec();
    want.sort();
    assert_eq!(listed(&store, "summary").await, want);
    assert_eq!(listed(&store, "billing").await, [], "named by none");
}

/// A runtime holds the store as a plain [`Store`]: it finds the
/// suspensions through [`Store::runtime_store`], and what it puts in
/// place there is the store's own.
pub async fn a_store_keeping_runtime_state_offers_it<S>(store: S)
where
    S: Store + RuntimeStore,
{
    let s = main_stream("order", 1);
    let suspension = Suspension::of_stream(s, "summary");
    let offered = store.runtime_store();
    assert_eq!(offered.suspend(&since(&suspension, 1)).await, Ok(()));
    assert!(held(&store, "summary", s).await, "the store's own");
    assert_eq!(offered.is_suspended("summary", s).await, Ok(true));
    assert_eq!(
        offered.suspensions("summary").await,
        Ok(vec![since(&suspension, 1)])
    );
    assert_eq!(offered.resume_suspension(&suspension).await, Ok(()));
    assert!(!held(&store, "summary", s).await, "lifted through it");
}

/// Durable where the store is: what one handle (one process) puts in
/// place holds on another, and what one lifts is lifted for the other.
pub async fn a_suspension_through_one_handle_holds_on_another<S: RuntimeStore>((a, b): (S, S)) {
    let s = main_stream("order", 1);
    let suspension = Suspension::of_aggregate("order", "summary");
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
/// and the dead letters, each since when it is: after every stream's rows, each once,
/// in their order.
pub async fn an_export_carries_every_suspension_after_the_streams_in_order<S>(store: S)
where
    S: Store + Export + RuntimeStore,
{
    let s = main_stream("order", 1);
    let pages = [page(0, 1)];
    super::append(&store, s, 0, &pages).await.unwrap();
    let mut suspensions = [
        Suspension::of_handler("summary"),
        Suspension::of_stream(in_edition("order", 1, "what-if"), "summary"),
        Suspension::of_stream(main_stream("order", 1), "summary"),
        Suspension::of_aggregate("payment", "summary"),
        Suspension::of_aggregate("order", "audit"),
    ];
    for suspension in &suspensions {
        suspend(&store, suspension).await;
    }
    suspensions.sort();
    let mut want = pages_of(s, &pages);
    want.extend((suspensions.iter()).map(|held| Exported::Suspension(since(held, 1))));
    assert_eq!(export_of(&store, "pages and suspensions").await, want);
}

/// Decision 14.165: an import restores the suspensions, so a store moved
/// keeps what suspended it, and since when.
pub async fn an_imported_suspension_is_in_place<S>(store: S)
where
    S: Store + Import + RuntimeStore,
{
    let s = main_stream("order", 1);
    let what_if = in_edition("order", 2, "what-if");
    let suspensions = [
        Suspension::of_stream(what_if, "summary"),
        Suspension::of_stream(s, "summary"),
        Suspension::of_aggregate("payment", "summary"),
    ];
    let mut rows = page_rows(s, &[page(0, 1)]);
    rows.extend((suspensions.iter()).map(|held| ImportRow::Suspension(since(held, 7))));
    let imported = store
        .import(&rows)
        .await
        .unwrap_or_else(|e| panic!("the import is not landed: {e}"));
    assert_eq!(imported.suspensions, 3, "each counted");
    assert!(held(&store, "summary", s).await, "the stream's");
    assert!(held(&store, "summary", what_if).await, "an edition's");
    assert!(
        held(&store, "summary", main_stream("payment", 3)).await,
        "an aggregate's"
    );
    let mut want = suspensions.to_vec();
    want.sort();
    let want: Vec<Suspended> = want.iter().map(|held| since(held, 7)).collect();
    assert_eq!(in_place(&store, "summary").await, want);
}

/// A suspension alone makes a store not empty: an import over it would
/// land beside state it never exported.
pub async fn an_import_into_a_store_holding_only_a_suspension_is_refused<S>(store: S)
where
    S: Store + Import + RuntimeStore,
{
    suspend(&store, &Suspension::of_aggregate("order", "summary")).await;
    let s = main_stream("ledger", 9);
    assert_eq!(
        store.import(&page_rows(s, &[page(0, 1)])).await,
        Err(StoreError::ImportTargetNotEmpty),
        "an import into a store holding a suspension is refused"
    );
    assert_eq!(pages_read(&store, s).await, [], "nothing of it landed");
}

/// Why (ruling 420, C-2287): a resume starts nothing. Were a stream handed
/// over as its suspension is lifted, every stream a handler was suspended with
/// would be read at once, and each failure met again before anybody asked.
pub async fn a_resume_is_handed_to_nobody<S>(store: S)
where
    S: Store + CommitNotify + RuntimeStore,
{
    let s = main_stream("order", 1);
    append(&store, s, 0, &[page(0, 1)]).await.unwrap();
    let suspensions = [
        Suspension::of_stream(s, "summary"),
        Suspension::of_aggregate("order", "summary"),
        Suspension::of_handler("summary"),
    ];
    let mut follower = store.follow();
    for suspension in &suspensions {
        suspend(&store, suspension).await;
        assert_handed(&mut follower, &[], "put in place");
        store.resume_suspension(suspension).await.unwrap();
        assert_handed(&mut follower, &[], "lifted");
    }
}

/// Stream `n` of `order` failing at its first event, for good, a handler being
/// suspended at `limit` of them.
fn stops(n: u8, limit: u32) -> Fails {
    fails(main_stream("order", n), 0, n).counting(limit)
}

/// `handler`'s dead letter on stream `n` of `order` is given again.
async fn gives_again<S: DeadLetterStore>(store: &S, handler: &str, n: u8) {
    let stream = Some(main_stream("order", n));
    let letters = store.letters(Some(handler), stream, None, 1).await;
    let id = letters.expect("the store answers")[0].id;
    assert_eq!(store.give_again(id, at(50)).await, Ok(true));
}

/// `failure` written for `handler`: whether that suspended it.
async fn suspends<S: Store>(store: &S, handler: &str, failure: &Fails) -> bool {
    match put_failure(store, handler, failure).await {
        Ok(written) => written.suspended,
        Err(e) => panic!("{handler}'s failure is not kept: {e}"),
    }
}

/// Why (C-1716, ruling 315): a handler that stops at stream after stream is
/// broken, and goes on breaking until a person looks. The failure that is one
/// too many suspends it in its own write, and says so once, for the one alert:
/// a store that suspended early stops a handler over a few bad events, one
/// that suspended late or said it again alerts for each. Only its own failures
/// count, and only those that say they do.
pub async fn the_failure_that_reaches_the_limit_suspends_its_whole_handler<S>(store: S)
where
    S: Store + DeadLetterStore + RuntimeStore,
{
    let in_passing = fails(main_stream("order", 8), 0, 1);
    assert!(!suspends(&store, "summary", &in_passing).await, "no count");
    for n in 1..=2 {
        assert!(!suspends(&store, "summary", &stops(n, 3)).await, "{n} of 3");
        assert!(!suspends(&store, "audit", &stops(n, 3)).await, "another's");
    }
    assert_eq!(listed(&store, "summary").await, [], "2 of 3");
    let elsewhere = fails(in_edition("payment", 1, "what-if"), 0, 40).counting(3);
    assert!(suspends(&store, "summary", &elsewhere).await, "3 of 3");
    let whole = [since(&Suspension::of_handler("summary"), 40)];
    assert_eq!(in_place(&store, "summary").await, whole, "since it failed");
    assert_eq!(listed(&store, "audit").await, [], "another at 2 of 3");
    assert!(
        !suspends(&store, "summary", &stops(4, 3)).await,
        "said once"
    );
    assert_eq!(in_place(&store, "summary").await, whole, "as it was");
    let letters = every_letter(&store).await;
    let mine = letters.iter().filter(|letter| letter.handler == "summary");
    assert_eq!(mine.count(), 5, "each failure's letter is kept");
}

/// Why (C-1717): what counts is the streams stopped, not the failures: one bad
/// event tried again by an operator, or by each of its stream's callers, would
/// suspend the handler on every stream.
pub async fn a_stream_that_fails_again_counts_once<S>(store: S)
where
    S: Store + DeadLetterStore + RuntimeStore,
{
    for _ in 0..4 {
        assert!(!suspends(&store, "summary", &stops(1, 2)).await);
        gives_again(&store, "summary", 1).await;
    }
    assert!(!suspends(&store, "summary", &stops(1, 2)).await);
    assert!(suspends(&store, "summary", &stops(2, 2)).await);
}

/// Why (C-1717, BUS-STUCK-006): a stream that failed for good is stopped until its event
/// is given again: from then on nobody knows that the event cannot be handled, and it
/// counts again if it fails for good again. One whose failure is no fault of the handler
/// never counts, and one whose event has since been handled is not stopped at all.
pub async fn a_letter_counts_while_it_rests<S>(store: S)
where
    S: Store + DeadLetterStore + RuntimeStore,
{
    let handled = main_stream("order", 2);
    let away = |n| fails(main_stream("order", n), 0, 5);
    let counts = |letters: Vec<crate::Letter>| -> Vec<bool> {
        letters.iter().map(|letter| letter.counts).collect()
    };
    for n in [1, 2] {
        assert!(!suspends(&store, "summary", &stops(n, 3)).await);
    }
    assert!(!suspends(&store, "summary", &away(3)).await);
    let counting = counts(every_letter(&store).await);
    assert_eq!(counting, [true, true, false], "3 does not");
    gives_again(&store, "summary", 1).await;
    put(&store, key("summary", handled), 1).await.unwrap();
    for n in [4, 5] {
        assert!(!suspends(&store, "summary", &stops(n, 3)).await, "{n}");
    }
    assert!(suspends(&store, "summary", &stops(1, 3)).await, "3 of 3");
}

/// Why: the dead letter, the count and the suspension are one write: whole, or
/// nothing of it. A write refused because another copy handled the event first
/// stopped nothing, and a handler suspended by it would be stopped by an event
/// it handled.
pub async fn a_refused_failure_suspends_nobody<S>(store: S)
where
    S: Store + DeadLetterStore + RuntimeStore,
{
    suspends(&store, "summary", &stops(1, 2)).await;
    let (late, other) = (stops(2, 2), main_stream("payment", 1));
    let stale = [mark(key("summary", other), 4, 5)];
    let write = Write {
        failure: Some(late.failed()),
        ..Write::marks("summary", &stale)
    };
    let refused = store.write(write).await;
    let moved = StoreError::position_moved("summary", other, 4, 0);
    assert_eq!(refused, Err(moved), "a stale position");
    assert_eq!(listed(&store, "summary").await, [], "none in place");
    assert_eq!(every_letter(&store).await.len(), 1, "no letter of it");
}

/// Why (ruling 429, C-1718): a handler resumed after a repair still has a
/// dead letter on each stream that stopped it. Were they to count, its first
/// failure would suspend it again; after a resume only the streams stopped
/// since count, and the dead letters stay, each trying again as its stream is next
/// read. Lifting an operator's suspension of one stream repairs nothing, and
/// clears no count.
pub async fn after_a_handlers_resume_only_newly_stopped_streams_count<S>(store: S)
where
    S: Store + DeadLetterStore + RuntimeStore,
{
    suspends(&store, "audit", &stops(1, 2)).await;
    suspends(&store, "summary", &stops(1, 2)).await;
    assert!(suspends(&store, "summary", &stops(2, 2)).await);
    let whole = Suspension::of_handler("summary");
    assert_eq!(store.resume_suspension(&whole).await, Ok(()));
    let letters = every_letter(&store).await;
    let counting: Vec<_> = letters.iter().map(|l| (&*l.handler, l.counts)).collect();
    let want = [("audit", true), ("summary", false), ("summary", false)];
    assert_eq!(counting, want, "every letter kept");
    gives_again(&store, "summary", 2).await;
    assert!(!suspends(&store, "summary", &stops(2, 2)).await, "1 of 2");
    let one = Suspension::of_stream(main_stream("order", 2), "summary");
    suspend(&store, &one).await;
    assert_eq!(store.resume_suspension(&one).await, Ok(()));
    assert!(suspends(&store, "summary", &stops(3, 2)).await, "2 of 2");
}

/// Why: two copies of a handler run where a release rolls over, and each may
/// fail on a stream of its own at the same moment. The one alert is by the one
/// write that suspended: said by both, it is raised twice; by neither, never.
pub async fn two_handles_at_the_last_stream_suspend_once<S>((a, b): (S, S))
where
    S: Store + DeadLetterStore + RuntimeStore,
{
    suspends(&a, "summary", &stops(1, 2)).await;
    let (second, third) = (stops(2, 2), stops(3, 2));
    let (by_a, by_b) = futures_join(
        suspends(&a, "summary", &second),
        suspends(&b, "summary", &third),
    )
    .await;
    assert!(by_a != by_b, "said by one: {by_a} and {by_b}");
    assert_eq!(
        listed(&b, "summary").await,
        [Suspension::of_handler("summary")]
    );
    assert_eq!(every_letter(&a).await.len(), 3, "each letter kept");
}

/// Why: a store moved goes on where it was: a dead letter that counted counts, one
/// that did not does not, and an import by itself suspends nobody.
pub async fn an_imported_letter_counts_as_it_did<S>(store: S)
where
    S: Store + Import + DeadLetterStore + RuntimeStore,
{
    let letters = [
        stops(1, 2).letter("summary", 1),
        stops(2, 2).letter("summary", 2),
        fails(main_stream("order", 3), 0, 3).letter("summary", 3),
    ];
    let rows = (letters.clone()).map(|letter| ImportRow::DeadLetter(Box::new(letter)));
    store.import(&rows).await.expect("the import lands");
    assert_eq!(every_letter(&store).await, letters);
    assert_eq!(
        listed(&store, "summary").await,
        [],
        "an import is no failure"
    );
    assert!(!suspends(&store, "summary", &stops(4, 4)).await, "3 of 4");
    assert!(suspends(&store, "summary", &stops(5, 4)).await, "4 of 4");
}

/// Why (ruling 431b, C-1717, C-1905): a deleted stream is stopped no more, so
/// it does not count; but a handler suspended stays so until somebody resumes it,
/// however many of the streams that stopped it are deleted.
pub async fn a_deleted_stream_counts_no_more_and_lifts_nothing<S>(store: S)
where
    S: Store + Delete + DeadLetterStore + RuntimeStore,
{
    for n in [1, 2] {
        append(&store, main_stream("order", n), 0, &[page(0, 1)])
            .await
            .unwrap();
    }
    suspends(&store, "summary", &stops(1, 2)).await;
    store
        .delete(main_stream("order", 1), 1, &super::deleting(), &[])
        .await
        .unwrap();
    assert!(!suspends(&store, "summary", &stops(2, 2)).await, "1 of 2");
    assert!(suspends(&store, "summary", &stops(3, 2)).await, "2 of 2");
    store
        .delete(main_stream("order", 2), 1, &super::deleting(), &[])
        .await
        .unwrap();
    assert!(held(&store, "summary", main_stream("order", 3)).await);
}

/// One test per check of an arm, under the caller's test attribute, each
/// on a fresh store (or pair) from the last argument, evaluated once per
/// test inside its `async fn`. `runtime_store_contract!(#[tokio::test],
/// $fresh)` runs the checks every [`RuntimeStore`] passes; the
/// other arms (see the module's table) are run by a store with their
/// capabilities.
#[macro_export]
macro_rules! runtime_store_contract {
    ($(#[$t:meta])+, $f:expr) => {
        $crate::runtime_store_contract!(@each [$(#[$t])+], $f;
            a_suspension_put_twice_is_in_place_once,
            a_stream_suspension_holds_its_stream_in_its_edition_alone,
            an_aggregate_suspension_holds_every_stream_of_it,
            a_handlers_suspension_holds_every_stream_of_every_aggregate,
            a_resume_lifts_exactly_the_suspension_it_names,
            a_handlers_resume_leaves_every_narrower_suspension,
            a_resume_of_a_suspension_not_in_place_is_refused_naming_it,
            a_components_suspensions_are_its_own_in_order,
            a_store_keeping_runtime_state_offers_it,
        );
    };
    (shared_handles, $(#[$t:meta])+, $f:expr) => {
        $crate::runtime_store_contract!(@each [$(#[$t])+], $f;
            a_suspension_through_one_handle_holds_on_another,
            two_handles_at_the_last_stream_suspend_once,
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
            a_resume_is_handed_to_nobody,
        );
    };
    (counted, $(#[$t:meta])+, $f:expr) => {
        $crate::runtime_store_contract!(@each [$(#[$t])+], $f;
            the_failure_that_reaches_the_limit_suspends_its_whole_handler,
            a_stream_that_fails_again_counts_once,
            a_letter_counts_while_it_rests,
            a_refused_failure_suspends_nobody,
            after_a_handlers_resume_only_newly_stopped_streams_count,
        );
    };
    (counted_import, $(#[$t:meta])+, $f:expr) => {
        $crate::runtime_store_contract!(@each [$(#[$t])+], $f;
            an_imported_letter_counts_as_it_did,
        );
    };
    (counted_delete, $(#[$t:meta])+, $f:expr) => {
        $crate::runtime_store_contract!(@each [$(#[$t])+], $f;
            a_deleted_stream_counts_no_more_and_lifts_nothing,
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

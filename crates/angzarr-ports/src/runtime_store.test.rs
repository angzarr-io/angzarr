//! A suspension's scope and order, on their own.

use super::*;

fn root(n: u8) -> Uuid {
    Uuid::from_bytes([n; 16])
}

/// WHY: the scope is the spec's (C-1446, decision 14.180): one stream in its
/// edition alone, or every stream of the aggregate in every edition; for one
/// handler. A store answering `is_suspended` by any other rule hands
/// a suspended handler its events, or holds one that is not.
#[test]
fn a_suspension_covers_its_scope_and_nothing_else() {
    let main = StreamRef::main("order", root(1));
    let edition = StreamRef::in_edition("order", "what-if", root(1));
    let named = Suspension::of_stream(main, "summary");
    assert!(named.covers("summary", main));
    assert!(!named.covers("summary", edition), "the root in an edition");
    let what_if = Suspension::of_stream(edition, "summary");
    assert!(what_if.covers("summary", edition));
    assert!(!what_if.covers("summary", main), "the root in main");
    let other = StreamRef::in_edition("order", "other", root(1));
    assert!(
        !what_if.covers("summary", other),
        "the root in another edition"
    );
    assert!(!named.covers("audit", main), "another handler");
    assert!(!named.covers("summary", StreamRef::main("order", root(2))));
    assert!(!named.covers("summary", StreamRef::main("payment", root(1))));
    let whole = Suspension::of_aggregate("order", "audit");
    assert!(whole.covers("audit", StreamRef::main("order", root(9))));
    assert!(whole.covers("audit", edition), "in every edition");
    assert!(!whole.covers("audit", StreamRef::main("payment", root(9))));
}

/// WHY: the store suspends a whole handler, whatever aggregates it follows
/// (C-1716): one held on the aggregate of its last failure alone goes on being
/// handed the others' events. An aggregate's or a stream's is no whole
/// handler's: a resume of either clears no count.
#[test]
fn a_handlers_suspension_covers_every_stream_of_it_and_no_other_handler() {
    let handler = Suspension::of_handler("summary");
    let edition = StreamRef::in_edition("payment", "what-if", root(2));
    for stream in [StreamRef::main("order", root(1)), edition] {
        assert!(handler.covers("summary", stream), "{stream:?}");
        assert!(!handler.covers("audit", stream), "another handler");
        assert!(!Suspension::of_stream(stream, "summary").is_of_handler());
    }
    assert!(handler.is_of_handler());
    assert!(!Suspension::of_aggregate("order", "summary").is_of_handler());
}

/// WHY: a store lists suspensions in this order (a whole handler, aggregate, the whole
/// aggregate before each stream, main before an edition whatever the root,
/// then by component), so a listing compares equal across stores and an export of one store is
/// always the same.
#[test]
fn suspensions_order_by_aggregate_then_scope_then_handler() {
    let main = |n, component| Suspension::of_stream(StreamRef::main("order", root(n)), component);
    let edition = StreamRef::in_edition("order", "what-if", root(1));
    let what_if = || Suspension::of_stream(edition, "audit");
    let mut given = vec![
        what_if(),
        main(2, "audit"),
        main(1, "summary"),
        main(1, "audit"),
        Suspension::of_aggregate("payment", "audit"),
        Suspension::of_aggregate("order", "summary"),
        Suspension::of_aggregate("order", "audit"),
        Suspension::of_handler("summary"),
    ];
    given.sort();
    assert_eq!(
        given,
        [
            Suspension::of_handler("summary"),
            Suspension::of_aggregate("order", "audit"),
            Suspension::of_aggregate("order", "summary"),
            main(1, "audit"),
            main(1, "summary"),
            main(2, "audit"),
            what_if(),
            Suspension::of_aggregate("payment", "audit"),
        ]
    );
}

/// WHY: a lift of one not in place is NOT_FOUND
/// `ANGZARR_REASON_SUSPENSION_NOT_FOUND`, naming the suspension asked for.
#[test]
fn not_found_names_the_suspension() {
    let named = Suspension::of_stream(StreamRef::main("order", root(1)), "summary");
    assert_eq!(
        named.not_found(),
        StoreError::SuspensionNotFound {
            suspension: Box::new(named.clone())
        }
    );
}

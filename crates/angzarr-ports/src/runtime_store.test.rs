//! A suspension's scope and order, on their own.

use super::*;

fn root(n: u8) -> Uuid {
    Uuid::from_bytes([n; 16])
}

/// WHY: the scope is the spec's (C-1446, decision 14.180): one stream in its
/// edition alone, or every stream of the aggregate in every edition; one
/// handler, or every handler. A store answering `is_suspended` by any other rule hands
/// a suspended handler its events, or holds one that is not.
#[test]
fn a_suspension_covers_its_scope_and_nothing_else() {
    let main = StreamRef::main("order", root(1));
    let edition = StreamRef::in_edition("order", "what-if", root(1));
    let named = Suspension::of_stream(main).for_component("summary");
    assert!(named.covers("summary", main));
    assert!(!named.covers("summary", edition), "the root in an edition");
    let forked = Suspension::of_stream(edition);
    assert!(forked.covers("summary", edition));
    assert!(!forked.covers("summary", main), "the root in main");
    let other = StreamRef::in_edition("order", "other", root(1));
    assert!(
        !forked.covers("summary", other),
        "the root in another edition"
    );
    assert!(!named.covers("audit", main), "another handler");
    assert!(!named.covers("summary", StreamRef::main("order", root(2))));
    assert!(!named.covers("summary", StreamRef::main("payment", root(1))));
    let every = Suspension::of_aggregate("order");
    assert!(every.covers("audit", StreamRef::main("order", root(9))));
    assert!(every.covers("audit", edition), "in every edition");
    assert!(!every.covers("audit", StreamRef::main("payment", root(9))));
}

/// WHY: a store lists suspensions in this order (aggregate, the whole
/// aggregate before each stream, main before an edition whatever the root,
/// every handler before each component), so
/// a listing compares equal across stores and an export of one store is
/// always the same.
#[test]
fn suspensions_order_by_aggregate_then_scope_then_handler() {
    let main = |n| Suspension::of_stream(StreamRef::main("order", root(n)));
    let forked = || Suspension::of_stream(StreamRef::in_edition("order", "what-if", root(1)));
    let mut given = vec![
        forked(),
        main(2),
        main(1).for_component("audit"),
        main(1),
        Suspension::of_aggregate("payment"),
        Suspension::of_aggregate("order").for_component("audit"),
        Suspension::of_aggregate("order"),
    ];
    given.sort();
    assert_eq!(
        given,
        [
            Suspension::of_aggregate("order"),
            Suspension::of_aggregate("order").for_component("audit"),
            main(1),
            main(1).for_component("audit"),
            main(2),
            forked(),
            Suspension::of_aggregate("payment"),
        ]
    );
}

/// WHY: a lift of one not in place is NOT_FOUND
/// `ANGZARR_REASON_SUSPENSION_NOT_FOUND`, naming the suspension asked for.
#[test]
fn not_found_names_the_suspension() {
    let named = Suspension::of_stream(StreamRef::main("order", root(1))).for_component("summary");
    assert_eq!(
        named.not_found(),
        StoreError::SuspensionNotFound {
            suspension: Box::new(named.clone())
        }
    );
}

//! A suspension's scope and order, on their own.

use super::*;

fn root(n: u8) -> Uuid {
    Uuid::from_bytes([n; 16])
}

/// WHY: the scope is the spec's (`bus-interface.md` §6.1): a root's stream
/// in every edition, or every stream of the aggregate; one handler, or
/// every handler. A store answering `is_suspended` by any other rule hands
/// a suspended handler its events, or holds one that is not.
#[test]
fn a_suspension_covers_its_scope_in_every_edition_and_nothing_else() {
    let main = StreamRef::main("order", root(1));
    let edition = StreamRef::in_edition("order", "what-if", root(1));
    let named = Suspension::of_stream("order", root(1)).for_component("summary");
    assert!(named.covers("summary", main));
    assert!(named.covers("summary", edition), "in every edition");
    assert!(!named.covers("audit", main), "another handler");
    assert!(!named.covers("summary", StreamRef::main("order", root(2))));
    assert!(!named.covers("summary", StreamRef::main("payment", root(1))));
    let every = Suspension::of_aggregate("order");
    assert!(every.covers("audit", StreamRef::main("order", root(9))));
    assert!(!every.covers("audit", StreamRef::main("payment", root(9))));
}

/// WHY: a store lists suspensions in this order (aggregate, the whole
/// aggregate before each root, every handler before each component), so
/// a listing compares equal across stores and an export of one store is
/// always the same.
#[test]
fn suspensions_order_by_aggregate_then_scope_then_handler() {
    let mut given = vec![
        Suspension::of_stream("order", root(1)).for_component("audit"),
        Suspension::of_stream("order", root(1)),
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
            Suspension::of_stream("order", root(1)),
            Suspension::of_stream("order", root(1)).for_component("audit"),
            Suspension::of_aggregate("payment"),
        ]
    );
}

/// WHY: a lift of one not in place is NOT_FOUND
/// `ANGZARR_REASON_SUSPENSION_NOT_FOUND`, naming the suspension asked for.
#[test]
fn not_found_names_the_suspension() {
    let named = Suspension::of_stream("order", root(1)).for_component("summary");
    assert_eq!(
        named.not_found(),
        StoreError::SuspensionNotFound {
            suspension: Box::new(named.clone())
        }
    );
}

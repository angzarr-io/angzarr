//! The generated adapters' snapshots, through the scaffold of the day: the
//! orders declare their state, and their implementation writes its
//! interface's `snapshot` and `restore`; the catalog declares none, has
//! neither and takes none, and registers no state (decision 14.170).

#[cfg(test)]
mod tests {
    use angzarr_embedded::v1::{Sequence, Snapshot, Uuid};
    use angzarr_embedded::{NotSnapshotted, Registry, State, pack};

    use crate::adapters;
    use crate::default_order::DefaultOrder;
    use crate::domain::shapes::order::v1::{CustomerId, OrderState};
    use crate::wire::shapes::common::v1 as common_wire;
    use crate::wire::shapes::order::v1 as order_wire;

    /// The orders after one order of two of `a` and one of `b`.
    fn placed() -> adapters::Order {
        adapters::Order(DefaultOrder {
            state: OrderState {
                placed_at: Some(angzarr_embedded::Timestamp::constant(3, 0)),
                skus: ["a", "b", "a"].map(String::from).to_vec(),
                counts: [("a".to_string(), 2), ("b".to_string(), 1)].into(),
                customer: Some(CustomerId(Uuid::from_bytes([7; 16]))),
            },
        })
    }

    /// The registry with every component.
    fn registered() -> Registry {
        let mut registry = Registry::new();
        let components = crate::Components {
            catalog: crate::default_catalog::DefaultCatalog {},
            order: DefaultOrder::default(),
        };
        registry.with(components).expect("it registers");
        registry
    }

    /// An aggregate is registered with the state it declares; one
    /// declaring none, with none.
    #[test]
    fn each_aggregate_is_registered_with_its_declared_state() {
        let registry = registered();
        let state = |aggregate: &str| registry.catalog().state(aggregate).map(|s| s.type_name);
        assert_eq!(
            state("orders").as_deref(),
            Some("shapes.order.v1.OrderState")
        );
        assert_eq!(state("catalog"), None);
    }

    /// The scaffold of a declared state offers the orders' state as that
    /// state's wire type, and restores it.
    #[test]
    fn the_scaffold_snapshots_a_declared_state_as_its_wire_type() {
        let orders = placed();
        let snapshot: order_wire::OrderState = State::snapshot(&orders).expect("it offers one");
        assert_eq!(snapshot.skus, ["a", "b", "a"]);
        assert_eq!(snapshot.counts.get("a"), Some(&2));
        assert_eq!(
            snapshot.customer.as_ref().map(|c| c.value.to_vec()),
            Some(vec![7; 16])
        );
        let mut onto = placed();
        onto.0.state.skus.clear();
        State::restore(&mut onto, snapshot).expect("it restores");
        assert_eq!(onto.state, orders.state);
    }

    /// The catalog declares no state: it offers no snapshot, and refuses
    /// to restore one.
    #[test]
    fn an_aggregate_declaring_no_state_takes_no_snapshot() {
        let mut catalog = adapters::Catalog(crate::default_catalog::DefaultCatalog {});
        assert_eq!(State::snapshot(&catalog), None);
        assert_eq!(
            State::restore(&mut catalog, ()),
            Err(angzarr_embedded::markup::Report::of(&NotSnapshotted {
                anchor: "google.protobuf.Empty".to_string()
            }))
        );
    }

    /// Registered by its generated code, the orders' snapshot is usable at their
    /// program version, and one of another state type is not.
    #[test]
    fn a_registered_aggregates_snapshot_of_its_anchor_is_usable() {
        let registry = registered();
        let catalog = registry.catalog();
        let snapshot = |state| Snapshot {
            sequence: Some(Sequence {
                sequence: 1,
                ..Sequence::default()
            }),
            state: Some(state),
            program_version: catalog.program_version("orders").expect("registered"),
            ..Snapshot::default()
        };
        let orders = snapshot(pack(&State::snapshot(&placed()).expect("it offers one")));
        assert!(catalog.snapshot_usable("orders", &orders));
        let other = snapshot(pack(&common_wire::Money::default()));
        assert!(!catalog.snapshot_usable("orders", &other));
    }
}

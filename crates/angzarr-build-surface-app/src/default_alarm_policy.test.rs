//! A fact that any aggregate may take, sent by generated code and run as an
//! application runs it.

use std::sync::Arc;

use angzarr_embedded::angzarr_router::page_event;
use angzarr_embedded::testing::{Logged, block_on_ready};
use angzarr_embedded::v1::{AngzarrReason, Cover};
use angzarr_embedded::{Any, Registry, log};

use crate::adapters;
use crate::domain::surface::v1::*;
use crate::fixtures::*;

fn at_root(aggregate: &str) -> Cover {
    Cover {
        aggregate: aggregate.to_string(),
        root: Some(root()),
        edition: None,
    }
}

/// What the `aggregate`'s stream at [`root`] recorded.
fn recorded(store: &Mem, aggregate: &str) -> Vec<Any> {
    let pages = pages(store, &at_root(aggregate)).unwrap_or_default();
    pages.iter().filter_map(page_event).cloned().collect()
}

/// Why (C-2146): only the sender knows whom an alarm is for. Were its type to
/// choose the aggregate, as any other message's does, one aggregate would get
/// them all; and were one that nobody takes a failure, it would hold back what
/// its handler sends beside it, for ever. The generated reaction names each, and
/// the generated descriptor tells the kernel which facts are such.
#[test]
fn an_alarm_goes_to_each_aggregate_that_its_policy_names() {
    let mut registry = Registry::new();
    registry.with(crate::components()).unwrap();
    let (store, registry) = (Mem::new(), Arc::new(registry));
    let logged = Logged::new();
    let address = "1 High Street".to_string();
    let booking = address.clone();
    block_on_ready(logged.during(async {
        let place = any(PlaceOrder { address });
        accept::<adapters::Order>(&store, &registry, 1, place, root()).unwrap();
    }));
    assert_eq!(recorded(&store, "stock"), [any(StockReserved { booking })]);
    assert_eq!(recorded(&store, "buyin"), [any(BuyInFailed { short: 0 })]);
    assert_eq!(recorded(&store, "pot"), []);
    let mut alerts = logged.of(log::FACT);
    alerts.retain(|line| line.level.as_str() == "ERROR");
    let [alert] = &alerts[..] else {
        panic!("one alert: {alerts:?}");
    };
    let reason = AngzarrReason::NoFactHandler.as_str_name();
    assert_eq!(alert.field("reason"), Some(reason));
    assert_eq!(letters(&store), [], "the order's event is handled");
}

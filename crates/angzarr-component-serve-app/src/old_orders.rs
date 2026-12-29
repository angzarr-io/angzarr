//! What an order of an older form is today: the rule of both of the shop's upcasters, the
//! order's own, for what is stored, and the policy's, for what waited in the broker.

use angzarr_embedded::Upcaster;

use crate::wire::shop::{v0, v1};

/// `upcaster`, which makes an order placed before the shop took more than one of an item
/// at a time one of it.
pub fn of_one(upcaster: Upcaster) -> Upcaster {
    upcaster.rule(|old: v0::OrderPlaced| {
        Ok(v1::OrderPlaced {
            item: old.item,
            quantity: 1,
        })
    })
}

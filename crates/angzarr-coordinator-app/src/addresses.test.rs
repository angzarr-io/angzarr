use super::*;

fn addresses(set: &[(&str, &str)]) -> Addresses {
    let told = set.iter();
    let told = told.map(|(name, value)| (name.to_string(), value.to_string()));
    let (addresses, wrong) = Addresses::told(&told.collect());
    assert_eq!(wrong, []);
    addresses
}

fn at(addresses: &Addresses, aggregate: &str) -> Option<String> {
    let endpoint = addresses.of(aggregate)?;
    Some(endpoint.uri().to_string())
}

/// Why (ruling 624): an application whose services are named as angzarr names them
/// says nothing of where they are.
#[test]
fn an_aggregate_is_found_by_its_name() {
    let addresses = addresses(&[]);
    let stock = at(&addresses, "stock");
    assert_eq!(stock.as_deref(), Some("http://agg-stock:50051/"));
}

/// Why: one aggregate may live elsewhere, in another cluster say, and a name with a
/// `-` cannot be a variable's as it is.
#[test]
fn one_aggregate_can_have_an_address_of_its_own() {
    let addresses = addresses(&[
        ("ANGZARR_COORDINATOR_ADDRESS", "http://{aggregate}.shop:1"),
        ("ANGZARR_COORDINATOR_ADDRESS_GIFT_CARD", "http://cards:2"),
        ("ANGZARR_COORDINATOR_ADDRESS_ORDER", ""),
    ]);
    let found = ["gift-card", "order"].map(|aggregate| at(&addresses, aggregate));
    let wanted = ["http://cards:2/", "http://order.shop:1/"];
    assert_eq!(found, wanted.map(|address| Some(address.to_string())));
    assert_eq!(at(&addresses, "no name"), None);
}

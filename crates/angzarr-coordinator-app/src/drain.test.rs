use super::*;

/// Why: a listener on every address is given as none, which nothing can be connected
/// to everywhere, and a coordinator that is not reached would count as stopped.
#[test]
fn a_port_on_every_address_is_reached_on_this_machine() {
    let reached = ["0.0.0.0", "::", "10.1.2.3"].map(|ip| reached(ip.parse().unwrap()));
    assert_eq!(
        reached.map(|ip| ip.to_string()),
        ["127.0.0.1", "::1", "10.1.2.3"]
    );
}

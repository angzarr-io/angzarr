//! The reactors app run as an application runs: its binary composes three
//! crates' generated `Components`, two aggregates' and a projector's, each
//! generated alone, and prints what the projector projected and each
//! stream's events, one line each.

use std::process::Command;

/// A projector over two aggregates of two other crates, generated alone in
/// a crate of its own, projects each crate's events as that crate's own
/// types. Were it skipped, its crate would register nothing; were a
/// reference generated again, or named bare, its crate would not compile.
#[test]
fn test_a_projector_in_a_crate_of_its_own_runs_over_both_aggregates() {
    let out = Command::new(env!("CARGO_BIN_EXE_angzarr-build-reactors-app"))
        .output()
        .expect("the app's binary runs");
    assert!(
        out.status.success(),
        "the app builds and runs:\n{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let printed = String::from_utf8(out.stdout).unwrap();
    assert_eq!(
        printed.lines().collect::<Vec<_>>(),
        [
            "ledger: OrderPlaced 30 from orders (1)",
            "ledger: PaymentTaken 30 from payments (2)",
            "ledger: OrderPaid 30 from orders (3)",
            "orders: reactors.orders.v1.OrderPlaced reactors.orders.v1.OrderPaid",
            "payments: reactors.payments.v1.PaymentTaken",
        ]
    );
}

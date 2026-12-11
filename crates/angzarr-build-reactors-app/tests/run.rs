//! The reactors app run as an application runs: its binary composes four
//! crates' generated `register`s, two aggregates', a process manager's and
//! a projector's, each generated alone, and prints what the projector
//! projected and each stream's events, one line each.

use std::process::{Command, Output};

/// The app's binary, run to its end, its lines.
fn run() -> Vec<String> {
    let out: Output = Command::new(env!("CARGO_BIN_EXE_angzarr-build-reactors-app"))
        .output()
        .expect("the app's binary runs");
    assert!(
        out.status.success(),
        "the app builds and runs:\n{}",
        String::from_utf8_lossy(&out.stderr)
    );
    String::from_utf8(out.stdout)
        .unwrap()
        .lines()
        .map(String::from)
        .collect()
}

/// A process manager over two aggregates of two other crates, generated
/// alone in a crate of its own: an order placed starts it, it takes the
/// payment on the other crate's aggregate and records it paid back on the
/// order. A projector over both, generated alone in a crate of its own,
/// projects each crate's events as that crate's own types. Were either
/// skipped, its crate would register nothing; were a reference generated
/// again, or named bare, its crate would not compile.
#[test]
fn test_a_process_manager_and_a_projector_in_crates_of_their_own_run_over_both_aggregates() {
    let lines = run();
    assert_eq!(
        lines[..6],
        [
            "ledger: OrderPlaced 30 from orders (1)",
            "ledger: PaymentTaken 30 from payments (2)",
            "ledger: OrderPaid 30 from orders (3)",
            "orders: reactors.orders.v1.OrderPlaced reactors.orders.v1.OrderPaid",
            "payments: reactors.payments.v1.PaymentTaken",
            "fulfillment: reactors.fulfillment.v1.FulfillmentStarted \
             reactors.fulfillment.v1.FulfillmentPaid",
        ]
    );
}

/// A command the process manager sends to one crate's aggregate, refused
/// there, is answered by its refusal callback (its choices naming the
/// other crate's command and refusal) with its own failure and a
/// compensation recorded on the order, the other crate's aggregate: the
/// payments stream records nothing (decision 14.140).
#[test]
fn test_a_refusal_across_crates_is_answered_by_the_process_managers_callback() {
    let lines = run();
    assert_eq!(
        lines[6..],
        [
            "ledger: OrderPlaced 0 from orders (4)",
            "orders: reactors.orders.v1.OrderPlaced reactors.orders.v1.OrderDeclined",
            "payments: ",
            "fulfillment: reactors.fulfillment.v1.FulfillmentStarted \
             reactors.fulfillment.v1.FulfillmentFailed",
        ]
    );
}

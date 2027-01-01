//! Why: a policy that sends several things, each to a root, has an answer whose type is
//! longer than a line, and an author reads it in his own file: it is broken where Python's
//! formatters break it, and nowhere else.

use super::head;

#[test]
fn a_type_that_is_longer_than_a_line_is_broken_at_its_brackets_and_unions() {
    let long = "tuple[StreamRoot | UUID, HoldPayment | ReleasePayment | RecordPaymentLost]";
    let returns = format!("list[{long} | Alarm | CancelledAlarm]");
    let refusals = "PaymentRefused | PaymentOutOfReach | PaymentTooLarge | PaymentAlreadyHeld";
    let params = ["self".to_string(), format!("refusal: {refusals} | Other")];
    assert_eq!(
        head(4, "def paid", &params, &returns, " ..."),
        "    def paid(
        self,
        refusal: (
            PaymentRefused
            | PaymentOutOfReach
            | PaymentTooLarge
            | PaymentAlreadyHeld
            | Other
        ),
    ) -> list[
        tuple[StreamRoot | UUID, HoldPayment | ReleasePayment | RecordPaymentLost]
        | Alarm
        | CancelledAlarm
    ]: ..."
    );
}

#[test]
fn what_is_in_brackets_is_broken_too_where_it_is_too_long() {
    let sends = [
        "HoldPayment",
        "ReleasePayment",
        "RecordPaymentLost",
        "RecordPaymentRefused",
    ];
    let returns = format!("list[tuple[StreamRoot | UUID, {}]]", sends.join(" | "));
    assert_eq!(
        head(0, "def paid", &["self".to_string()], &returns, ""),
        "def paid(
    self,
) -> list[
    tuple[
        StreamRoot | UUID,
        HoldPayment | ReleasePayment | RecordPaymentLost | RecordPaymentRefused,
    ]
]:"
    );
}

#[test]
fn a_name_that_is_longer_than_a_line_is_left_whole() {
    let name = "A".repeat(90);
    let broken = head(0, "def f", &["self".to_string()], &name, "");
    assert_eq!(broken, format!("def f(\n    self,\n) -> {name}:"));
}

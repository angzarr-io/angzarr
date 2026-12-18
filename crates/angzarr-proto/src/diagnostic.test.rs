use super::*;

/// A transport's flat metadata and a dead-letter line say one thing for
/// every arg type: numbers as decimal text, a cause as its code with its
/// own args under `<name>.<arg>`, however deep, an argless cause as its
/// code alone.
#[test]
fn flat_args_flattens_every_arg_type_and_nested_causes_recursively() {
    let deep = Diagnostic::with_text_args("deep", [("why".to_string(), "x".to_string())]);
    let mid = Diagnostic {
        code: "mid".into(),
        typed_args: vec![
            DiagnosticArg::nested("root", deep),
            DiagnosticArg::nested("bare", Diagnostic::with_text_args("bare-code", [])),
        ],
    };
    let d = Diagnostic {
        code: "top".into(),
        typed_args: vec![
            DiagnosticArg::text("name", "n"),
            DiagnosticArg {
                name: "delta".into(),
                value: Some(Value::Int(-3)),
            },
            DiagnosticArg {
                name: "count".into(),
                value: Some(Value::Uint(u64::MAX)),
            },
            DiagnosticArg::nested("cause", mid),
            DiagnosticArg {
                name: "empty".into(),
                value: None,
            },
        ],
    };
    assert_eq!(
        d.flat_args(),
        [
            ("name", "n"),
            ("delta", "-3"),
            ("count", "18446744073709551615"),
            ("cause", "mid"),
            ("cause.root", "deep"),
            ("cause.root.why", "x"),
            ("cause.bare", "bare-code"),
        ]
        .map(|(k, v)| (k.to_string(), v.to_string()))
    );
}

/// Where text is all there is (diagnostics.md §5), a list of errors is its
/// length under its name and each error flattened as a wrapped cause under
/// `<name>.<index>`, every error kept in order, as `coded_diagnostic`
/// displays it; in a message it stays the list arm.
#[test]
fn flat_args_flatten_a_list_as_its_length_then_each_error_by_index() {
    let first = Diagnostic::with_text_args("first", [("at".to_string(), "3".to_string())]);
    let d = Diagnostic {
        code: "top".into(),
        typed_args: vec![DiagnosticArg {
            name: "errors".into(),
            value: Some(Value::List(crate::v1::DiagnosticList {
                items: vec![first, Diagnostic::with_text_args("then", [])],
            })),
        }],
    };
    assert_eq!(
        d.flat_args(),
        [
            ("errors", "[2]"),
            ("errors.0", "first"),
            ("errors.0.at", "3"),
            ("errors.1", "then"),
        ]
        .map(|(k, v)| (k.to_string(), v.to_string()))
    );
}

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

/// Why: where text is all there is (a dead-letter line, a wrapped cause's
/// args), a list of errors is one value, every error in order with its
/// code and args, as it would be read; never its length and indexed args,
/// which a reader would have to put back together.
#[test]
fn flat_args_render_a_list_as_one_value_of_its_errors_in_order() {
    let first = Diagnostic::with_text_args("first", [("at".to_string(), "3".to_string())]);
    let d = Diagnostic {
        code: "top".into(),
        typed_args: vec![DiagnosticArg::list(
            "errors",
            [first, Diagnostic::with_text_args("then", [])],
        )],
    };
    assert_eq!(
        d.flat_args(),
        [("errors".to_string(), "[first at=3, then]".to_string())]
    );
}

/// Why: a log line shows a diagnostic as its code and args, each value
/// bare unless it would not parse back, a cause flattened under its name
/// and a list of errors as the errors themselves, in order.
#[test]
fn a_diagnostic_displays_as_its_code_and_args_with_a_list_in_brackets() {
    let cause =
        Diagnostic::with_text_args("io", [("ext_err_txt".to_string(), "disk full".to_string())]);
    let d = Diagnostic {
        code: "top".into(),
        typed_args: vec![
            DiagnosticArg::text("stream", "a/1"),
            DiagnosticArg::list(
                "errors",
                [
                    Diagnostic {
                        code: "first".into(),
                        typed_args: vec![DiagnosticArg::nested("cause", cause)],
                    },
                    Diagnostic::with_text_args("then", []),
                ],
            ),
        ],
    };
    assert_eq!(
        d.to_string(),
        r#"top stream=a/1 errors=[first cause=io cause.ext_err_txt="disk full", then]"#
    );
}

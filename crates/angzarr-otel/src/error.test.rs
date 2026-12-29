use super::*;

/// Why: an error without a message would be told to an operator as a code, and a message
/// whose variable no error gives as a hole.
#[test]
fn every_error_has_its_message() {
    let takes = [
        Takes::Address,
        Takes::Unencrypted,
        Takes::Protocol,
        Takes::Uncompressed,
        Takes::Milliseconds,
        Takes::Headers,
        Takes::Certificate,
        Takes::Sampler,
        Takes::Ratio,
        Takes::Attributes,
        Takes::Text,
    ];
    let samples: Vec<Box<dyn Diagnostic>> = takes
        .map(|takes| {
            let variable = "OTEL_X".to_string();
            Box::new(Unusable { variable, takes }) as Box<dyn Diagnostic>
        })
        .into();
    let (krate, messages) = EN_US;
    let problems = coded_diagnostic::catalog::check(krate, messages, &samples);
    assert!(problems.is_empty(), "{problems:?}");
}

/// Why: the operator mends the variable that he is told of, and by what he is told it takes.
#[test]
fn an_error_names_its_variable_in_words() {
    let wrong = Unusable {
        variable: "OTEL_EXPORTER_OTLP_PROTOCOL".to_string(),
        takes: Takes::Protocol,
    };
    let told = wrong.told();
    assert!(
        told.starts_with("OTEL_EXPORTER_OTLP_PROTOCOL is no "),
        "{told}"
    );
    assert!(told.ends_with("grpc or http/protobuf"), "{told}");
}

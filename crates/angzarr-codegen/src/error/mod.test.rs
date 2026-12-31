//! The four concerns' refusals as their codes and args.

use coded_diagnostic::{Arg, Diagnostic};

use super::{AppError, CodegenError, MarkupError, diagnostic_samples, text};

/// Each text arg of a sample is its own name, or, where two args carry
/// one field (a duplicate component, `registered` and `refused`), the name
/// of an arg of its own: a message showing an arg of another field in
/// one's place reads wrong where it is rendered.
#[test]
fn every_samples_text_args_are_their_own_names() {
    for sample in diagnostic_samples() {
        let args = sample.args();
        let names: Vec<&str> = args.iter().map(|(name, _)| *name).collect();
        for (name, arg) in &args {
            if let Arg::Str(value) = arg {
                assert!(
                    value == name || names.contains(&value.as_str()),
                    "{}: {name}={value}",
                    sample.code()
                );
            }
        }
    }
}

/// Each concern's error displays as its code and args on its own, as
/// it does as a [`CodegenError`].
#[test]
fn every_concern_displays_as_its_code_and_args() {
    fn check<E: Diagnostic + Clone + Into<CodegenError>>(samples: Vec<E>) {
        for concern in samples {
            let shown = concern.to_string();
            assert!(shown.starts_with(concern.code()), "{shown}");
            assert_eq!(
                shown,
                Into::<CodegenError>::into(concern.clone()).to_string()
            );
        }
    }
    check(super::proto::samples());
    check(super::markup::samples());
    check(super::usage::samples());
    check(super::app::samples());
}

/// A refusal displays as its concern's code and args, through the
/// wrapper as on its own.
#[test]
fn a_refusal_is_its_concerns_code_and_args() {
    let concern = MarkupError::Misplaced {
        message: text("message"),
        type_name: text("event"),
    };
    let error = CodegenError::from(concern.clone());
    assert!(matches!(
        error,
        CodegenError::Markup(MarkupError::Misplaced { .. })
    ));
    assert_eq!(error.code(), concern.code());
    assert_eq!(error.to_string(), concern.to_string());
    assert_eq!(
        error.to_string(),
        "ANGZARR_REASON_TYPE_REFERENCE_UNRESOLVED message=message type_name=event"
    );
}

/// Why: a host config with lints is refused as its lints (decision 14.157),
/// never under a code of its own: the first answers its key and args, the
/// rest are its related diagnostics, through the wrapper as on its own.
#[test]
fn a_refused_config_is_its_first_lint_and_relates_the_rest() {
    let first = crate::AppLint::PolicySourceAbsent {
        policy: text("policy"),
        aggregate: text("player"),
    };
    let more = crate::AppLint::EmptyLaunch {
        name: text("table"),
    };
    let refused = AppError::Refused {
        first,
        more: vec![more.clone()],
    };
    let error = CodegenError::from(refused.clone());
    for shown in [&refused as &dyn Diagnostic, &error] {
        assert_eq!(
            shown.to_string(),
            "ANGZARR_REASON_INPUT_AGGREGATE_ABSENT component=policy aggregate=player"
        );
        let related: Vec<String> = shown.related().iter().map(|d| d.to_string()).collect();
        assert_eq!(related, [more.to_string()]);
    }
}

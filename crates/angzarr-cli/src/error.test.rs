//! The failures agree with their messages, and each ends the program with the
//! exit a script reads.

use coded_diagnostic::catalog::check;

use super::*;

/// One of every failure of this crate's own, each text the name of its arg.
fn samples() -> Vec<CliError> {
    let text = str::to_string;
    vec![
        CliError::PackageMalformed {
            value: text("value"),
        },
        CliError::ExposeMalformed {
            value: text("value"),
        },
        CliError::LanguageUnsaid,
        CliError::LanguageUnknown {
            value: text("value"),
        },
        CliError::LanguageTwice,
        CliError::LanguageOfPartTwice {
            name: "counter".to_string(),
        },
        CliError::LanguageMixed { name: text("name") },
        CliError::OptionOfOther {
            option: text("option"),
            language: text("language"),
        },
        CliError::ComponentsNotInPython,
        CliError::ProtosUnsaid,
        CliError::AppNamedInRust { name: text("name") },
        CliError::AppNamedTwice {
            first: text("first"),
            second: text("second"),
        },
        CliError::AppWithoutProtos { path: text("path") },
        CliError::LanguageOfPart { name: text("name") },
        CliError::Lints {
            config: text("config"),
            count: 2,
        },
        CliError::ProbeNotListed {
            component: text("component"),
            config: text("config"),
        },
        CliError::ProbeNoInput {
            component: text("component"),
        },
        CliError::PayloadUnreadable {
            path: text("path"),
            ext_err_txt: text("ext_err_txt"),
        },
        CliError::ProbeFailed {
            component: text("component"),
            step: text("step"),
        },
        CliError::Runtime {
            ext_err_txt: text("ext_err_txt"),
        },
        CliError::WorkingDirectory {
            ext_err_txt: text("ext_err_txt"),
        },
        CliError::Scratch {
            path: text("path"),
            ext_err_txt: text("ext_err_txt"),
        },
        CliError::Unwritten {
            ext_err_txt: text("ext_err_txt"),
        },
    ]
}

/// A message naming an arg that its failure lacks would show the user a hole.
#[test]
fn every_failure_has_a_message_that_uses_exactly_its_args() {
    let fixes = [
        code!("expose-malformed-fix"),
        code!("package-malformed-fix"),
        code!("probe-no-input-fix"),
        code!("options-without-effect-fix"),
        code!("kept-lacks-fix"),
    ];
    let fixes = fixes.map(|fix| Box::new(Report::new(fix)) as Box<dyn Diagnostic>);
    let samples: Vec<Box<dyn Diagnostic>> = (samples().into_iter())
        .map(|error| Box::new(error) as Box<dyn Diagnostic>)
        .chain(fixes)
        .chain([
            Box::new(without_effect(&["options"], "path")) as Box<dyn Diagnostic>,
            Box::new(kept_lacks("path", "main", "lines")),
            Box::new(profiles_left_out("path")),
        ])
        .collect();
    assert_eq!(check(EN_US.0, EN_US.1, &samples), Vec::new());
}

/// A generator's, a host's or the spec's failure is said in its own words: a
/// catalog left out would show the user a bare code.
#[test]
fn the_catalog_says_the_failures_of_the_libraries_under_the_command() {
    let catalog = catalog().unwrap();
    let build = angzarr_build::diagnostic_samples();
    let host = angzarr_embedded_host::diagnostic_samples();
    for diagnostic in build.iter().chain(&host) {
        let said = catalog.message(&**diagnostic);
        assert!(!said.starts_with(diagnostic.code()), "{said}");
    }
}

/// A failure of a library under the command is that library's, whole: its
/// code is what the reader looks up, and its related ones are what it is about.
#[test]
fn a_librarys_failure_keeps_its_code_and_args() {
    let unmarked = BuildError::GeneratedUnmarked {
        path: "build.rs".to_string(),
    };
    let said = CliError::Build(unmarked.clone());
    assert_eq!(said.code(), unmarked.code());
    assert_eq!(format!("{said}"), format!("{unmarked}"));
    let no_runtime = HostError::RuntimeGone;
    let said = CliError::Host(no_runtime.clone());
    assert_eq!(said.code(), no_runtime.code());
    assert_eq!(format!("{said}"), format!("{no_runtime}"));
}

/// A script tells a line to correct (48) from a config to mend (49) and from
/// a thing that broke (32).
#[test]
fn a_refusal_a_finding_and_a_breakage_end_the_program_differently() {
    for error in samples() {
        let expected = match error {
            CliError::ExposeMalformed { .. }
            | CliError::LanguageUnsaid
            | CliError::LanguageUnknown { .. }
            | CliError::LanguageTwice
            | CliError::LanguageOfPartTwice { .. }
            | CliError::LanguageMixed { .. }
            | CliError::OptionOfOther { .. }
            | CliError::ComponentsNotInPython
            | CliError::ProtosUnsaid
            | CliError::AppNamedInRust { .. }
            | CliError::AppNamedTwice { .. }
            | CliError::AppWithoutProtos { .. }
            | CliError::LanguageOfPart { .. }
            | CliError::PackageMalformed { .. }
            | CliError::ProbeNotListed { .. }
            | CliError::ProbeNoInput { .. } => Exit::REFUSED,
            CliError::Lints { .. } => Exit::FATAL_FINDINGS,
            _ => Exit::FAILED,
        };
        assert_eq!(error.exit(), expected, "{error}");
    }
}

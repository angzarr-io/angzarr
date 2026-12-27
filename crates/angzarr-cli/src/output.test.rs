//! How an answer is laid out and how it ends the program.

use coded_diagnostic::Report;

use super::*;
use crate::error::{CliError, catalog};

#[derive(Serialize)]
struct Count(u8);

impl Typed for Count {
    const TYPE: &'static str = "angzarr.cli.test.Count";
}

impl Shown for Count {
    fn text(&self, out: &mut dyn Write) -> io::Result<()> {
        writeln!(out, "count {}", self.0)
    }
}

/// `ended` said in `format`: the exit, stdout and stderr.
fn said(
    ended: Result<Answer<Count>, Failure>,
    format: presentation::Format,
) -> (Exit, String, String) {
    let catalog = catalog().unwrap();
    let voice = Voice::new(PROG, format, &catalog);
    let (mut out, mut err) = (Vec::new(), Vec::new());
    let exit = finish(&voice, ended, &mut out, &mut err).unwrap();
    let text = |bytes| String::from_utf8(bytes).unwrap();
    (exit, text(out), text(err))
}

fn lints() -> CliError {
    CliError::Lints {
        config: "angzarr.yaml".to_string(),
        count: 1,
    }
}

/// A check that found problems still answers what it found, so a script reads
/// both; its exit is the failure's.
#[test]
fn an_answer_that_is_a_failure_shows_its_value_and_ends_as_the_failure() {
    let ended = || {
        Ok(Answer {
            failure: Some(Failure::of(lints())),
            ..Answer::of(Count(3))
        })
    };
    let (exit, out, err) = said(ended(), presentation::Format::Text);
    assert_eq!((exit, out.as_str()), (Exit::FATAL_FINDINGS, "count 3\n"));
    assert!(err.contains("1 problem)"), "{err}");
    let (exit, out, err) = said(ended(), presentation::Format::Json);
    let document: serde_json::Value = serde_json::from_str(&out).unwrap();
    assert_eq!((exit, err.as_str()), (Exit::FATAL_FINDINGS, ""));
    assert_eq!(document["value"], 3);
    assert_eq!(document["error"]["code"], "angzarr-cli-lints");
}

/// What a command noticed does not fail it.
#[test]
fn a_note_goes_beside_the_answer_and_fails_nothing() {
    let note = Report::of(&CliError::ExposeMalformed {
        value: "x".to_string(),
    });
    let ended = Answer {
        notes: vec![Box::new(note)],
        ..Answer::of(Count(3))
    };
    let (exit, out, err) = said(Ok(ended), presentation::Format::Text);
    assert_eq!((exit, out.as_str()), (Exit::OK, "count 3\n"));
    assert!(err.contains("--expose x is not"), "{err}");
}

/// Columns line up by what a terminal shows, and a line is not padded at its
/// end, where a copy would carry the spaces.
#[test]
fn a_table_lines_its_columns_up_and_ends_no_line_in_a_space() {
    let row = |cells: &[&str]| cells.iter().map(|cell| cell.to_string()).collect();
    let mut out = Vec::new();
    let rows = [
        row(&["kept", "a.rs", ""]),
        row(&["regenerated", "b"]),
        row(&["", "", "why"]),
    ];
    table(&mut out, &rows).unwrap();
    let expected = "kept         a.rs\nregenerated  b\n                   why\n";
    assert_eq!(String::from_utf8(out).unwrap(), expected);
}

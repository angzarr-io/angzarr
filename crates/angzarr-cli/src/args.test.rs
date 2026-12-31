//! What the command line takes and refuses. The types are clap's to parse;
//! these hold the rules between arguments that a user meets.

use clap::error::ErrorKind;
use clap::{CommandFactory, Parser};

use super::*;

fn parsed(line: &str) -> Result<Cli, clap::Error> {
    Cli::try_parse_from(line.split(' '))
}

fn refused(line: &str) -> ErrorKind {
    parsed(line).expect_err(line).kind()
}

/// clap checks its own definition only when it runs one (two arguments of one
/// name, say), so a mistake there would be a user's panic.
#[test]
fn the_definition_is_one_that_clap_accepts() {
    Cli::command().debug_assert();
}

/// An aggregate is handed a command and an event handler an event: both at
/// once say nothing about which was meant.
#[test]
fn a_probe_takes_a_command_or_an_event_and_not_both() {
    let both = "angzarr probe player --command /a.B --event /a.C";
    assert_eq!(refused(both), ErrorKind::ArgumentConflict);
}

/// A repository without a commit would be generated from whatever its branch
/// holds that day.
#[test]
fn a_git_source_of_protos_needs_its_commit() {
    let project = "angzarr scaffold python -I protos --component player p.proto";
    assert!(parsed(project).is_ok());
    let git = format!("{project} --proto-git https://example.org/protos");
    assert_eq!(refused(&git), ErrorKind::MissingRequiredArgument);
    let commit = format!("{project} --proto-ref abc");
    assert_eq!(refused(&commit), ErrorKind::MissingRequiredArgument);
    assert!(parsed(&format!("{git} --proto-ref abc")).is_ok());
}

/// The host refuses a command run no times, so no config is written with it.
#[test]
fn a_command_is_run_at_least_once() {
    let none = "angzarr scaffold app --lang rust -I protos --max-race-runs 0 p.proto";
    assert_eq!(refused(none), ErrorKind::ValueValidation);
}

/// The format is the program's, so it is taken before or after the command.
#[test]
fn the_format_is_taken_after_the_command_too() {
    let after = parsed("angzarr probe player --format json").unwrap();
    let before = parsed("angzarr --format json probe player").unwrap();
    assert_eq!(after.format, Some(Format::Json));
    assert_eq!(before.format, Some(Format::Json));
}

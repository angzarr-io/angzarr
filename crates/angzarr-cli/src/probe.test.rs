//! What a probe is made with, from a host config and a line, and how what it
//! found is said. The child itself is tests/it/probe.rs's.

use std::cell::RefCell;
use std::path::{Path, PathBuf};

use coded_diagnostic::{Diagnostic, Report as Why};
use file_system::{Perms, Rooted};
use os::Mode;

use super::*;
use crate::error::catalog;

const CONFIG: &str = "\
schema_version: 7
component:
  - {name: player-aggregate, language: python, kind: aggregate}
  - {name: seats, language: elixir, kind: policy, launch: [seats-serve]}
  - {name: old-players, language: python, kind: upcaster, upcasts: player}
";

/// What the probe of `args` was handed, the child ending as `found`.
struct Ran {
    /// As its `Debug` shows it: the message is the library's.
    input: Option<String>,
    language_known: bool,
    answer: Result<Answer<Report>, Failure>,
}

fn ran(args: &Probe, found: Vec<(Step, Outcome)>) -> Ran {
    let fs = Rooted::temp().unwrap();
    let put = |path: &str, bytes: &[u8]| {
        fs.write_atomic(Path::new(path), bytes, Perms::Exact(Mode::FILE))
            .unwrap();
    };
    put("/angzarr.yaml", CONFIG.as_bytes());
    put("/payload", b"encoded");
    let seen = RefCell::new((None, false));
    let answer = {
        let probe = |launching: Launching<'_>| {
            let language = launching.languages.get(&launching.component.language);
            seen.replace((Some(format!("{:?}", launching.input)), language.is_some()));
            Ok(Probed {
                steps: found.clone(),
            })
        };
        let world = World {
            fs: &fs,
            scratch: PathBuf::from("/scratch"),
            protoc: PathBuf::from("protoc"),
            probe: &probe,
        };
        run(args, &world, &catalog().unwrap())
    };
    let (input, language_known) = seen.into_inner();
    Ran {
        input,
        language_known,
        answer,
    }
}

fn args(component: &str) -> Probe {
    Probe {
        component: component.to_string(),
        config: PathBuf::from("/angzarr.yaml"),
        command: None,
        event: None,
        aggregate: None,
        payload: None,
    }
}

fn code(ran: Ran) -> (String, cli_support::Exit) {
    let failure = ran.answer.err().expect("a failure");
    (failure.cause.code().to_string(), failure.exit)
}

/// The command goes to the aggregate the line names, which need not be named
/// as its component is, with the message the file holds.
#[test]
fn a_component_is_handed_the_message_of_the_line() {
    let line = Probe {
        command: Some("/a.Sit".to_string()),
        aggregate: Some("player".to_string()),
        payload: Some(PathBuf::from("/payload")),
        ..args("player-aggregate")
    };
    let expected = Input::command("player", "/a.Sit", b"encoded".to_vec());
    assert_eq!(ran(&line, Vec::new()).input, Some(format!("{expected:?}")));
    let line = Probe {
        event: Some("/a.Sat".to_string()),
        ..args("seats")
    };
    let expected = Input::event("seats", "/a.Sat", Vec::new());
    assert_eq!(ran(&line, Vec::new()).input, Some(format!("{expected:?}")));
}

/// A language that an application adds is unknown to this program, but the
/// config's `launch` says how to start its child, which is all a probe needs.
#[test]
fn a_component_of_an_applications_own_language_is_probed_by_its_launch() {
    let line = Probe {
        event: Some("/a.Sat".to_string()),
        ..args("seats")
    };
    assert!(ran(&line, Vec::new()).language_known);
}

/// The probe hands an upcaster nothing, so it is asked for nothing.
#[test]
fn an_upcaster_needs_no_message_and_every_other_kind_does() {
    assert!(ran(&args("old-players"), Vec::new()).answer.is_ok());
    let refused = code(ran(&args("seats"), Vec::new()));
    let expected = "angzarr-cli-probe-no-input".to_string();
    assert_eq!(refused, (expected, cli_support::Exit::REFUSED));
}

#[test]
fn a_component_that_the_config_does_not_list_is_refused() {
    let refused = code(ran(&args("nobody"), Vec::new()));
    let expected = "angzarr-cli-probe-not-listed".to_string();
    assert_eq!(refused, (expected, cli_support::Exit::REFUSED));
}

/// A payload that is not there must not be probed as an empty message.
#[test]
fn a_payload_that_cannot_be_read_fails_before_a_child_starts() {
    let line = Probe {
        command: Some("/a.Sit".to_string()),
        payload: Some(PathBuf::from("/nowhere")),
        ..args("player-aggregate")
    };
    let ran = ran(&line, Vec::new());
    assert_eq!(ran.input, None);
    let expected = "angzarr-cli-payload-unreadable".to_string();
    assert_eq!(code(ran), (expected, cli_support::Exit::FAILED));
}

fn text(report: &Report) -> String {
    let mut out = Vec::new();
    report.text(&mut out).unwrap();
    String::from_utf8(out).unwrap()
}

/// The first step that failed is what the author of the child mends; the steps
/// after it did not run, which is not a pass.
#[test]
fn a_failed_step_fails_the_command_and_is_named_with_why() {
    let why = CliError::Unwritten {
        ext_err_txt: "gone".to_string(),
    };
    let found = vec![
        (Step::Launch, Outcome::Passed),
        (Step::Serving, Outcome::Failed(Why::of(&why))),
        (Step::Describe, Outcome::NotRun),
        (Step::Handle, Outcome::NotRun),
        (Step::Shutdown, Outcome::NotRun),
    ];
    let answer = ran(&args("old-players"), found).answer.unwrap();
    let failure = answer.failure.expect("a failure");
    assert_eq!(failure.exit, cli_support::Exit::FAILED);
    let said = failure.cause.to_string();
    assert!(
        said.contains("probe-failed") && said.contains("serving"),
        "{said}"
    );
    let expected = "\
launch    passed
serving   failed   the answer could not be written: gone
describe  not-run
handle    not-run
shutdown  not-run
";
    assert_eq!(text(&answer.value), expected);
    let json = serde_json::to_value(&answer.value).unwrap();
    assert_eq!(json["passed"], false);
    assert_eq!(json["steps"][1]["failure"]["code"], why.code());
    assert_eq!(json["steps"][0].get("failure"), None);
}

/// The exit and the document say one thing: a probe that did not come to a clean
/// shutdown did not pass, whichever step it stopped at.
#[test]
fn a_probe_without_a_clean_shutdown_does_not_pass() {
    let found = vec![
        (Step::Launch, Outcome::Passed),
        (Step::Serving, Outcome::NotRun),
        (Step::Shutdown, Outcome::NotRun),
    ];
    let answer = ran(&args("old-players"), found).answer.unwrap();
    assert!(!answer.value.passed);
    let failure = answer.failure.expect("a failure");
    assert!(failure.cause.to_string().contains("serving"));
}

/// A child that kept the protocol to its end passes, a step it has no part in
/// (an upcaster's `handle`) notwithstanding.
#[test]
fn a_probe_that_ended_in_a_clean_shutdown_passes() {
    let found = vec![
        (Step::Launch, Outcome::Passed),
        (Step::Handle, Outcome::NotRun),
        (Step::Shutdown, Outcome::Passed),
    ];
    let answer = ran(&args("old-players"), found).answer.unwrap();
    assert!(answer.failure.is_none());
    assert!(answer.value.passed);
}

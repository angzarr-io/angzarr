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
components:
  agg-player: {launch: [player-serve], upcaster: {launch: [player-upcasts]}}
  seats: {launch: [seats-serve]}
  seats-upcaster: {launch: [seats-upcasts]}
  agg-table: {}
";

/// What the probe of `args` was handed, the child ending as `found`.
struct Ran {
    /// As its `Debug` shows it: the message is the library's.
    input: Option<String>,
    program: Option<Program>,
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
    let seen = RefCell::new((None, None));
    let answer = {
        let probe = |launching: Launching<'_>| {
            let input = format!("{:?}", launching.input);
            seen.replace((Some(input), Some(launching.program.clone())));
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
    let (input, program) = seen.into_inner();
    Ran {
        input,
        program,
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
/// as its component is, with the message the file holds; without one, to the one that the
/// part itself says.
#[test]
fn a_component_is_handed_the_message_of_the_line() {
    let line = Probe {
        command: Some("/a.Sit".to_string()),
        aggregate: Some("player".to_string()),
        payload: Some(PathBuf::from("/payload")),
        ..args("agg-player")
    };
    let expected = Input::command("player", "/a.Sit", b"encoded".to_vec());
    assert_eq!(ran(&line, Vec::new()).input, Some(format!("{expected:?}")));
    let line = Probe {
        event: Some("/a.Sat".to_string()),
        ..args("seats")
    };
    let expected = Input::event("", "/a.Sat", Vec::new());
    assert_eq!(ran(&line, Vec::new()).input, Some(format!("{expected:?}")));
}

/// Why: a component and its upcaster are two programs of one entry, and each is probed as
/// the application would launch it.
#[test]
fn a_component_and_its_upcaster_are_each_probed_by_its_own_launch() {
    let line = Probe {
        command: Some("/a.Sit".to_string()),
        ..args("agg-player")
    };
    let upcaster = args("agg-player-upcaster");
    for (line, command, upcasts) in [
        (line, "player-serve", None),
        (upcaster, "player-upcasts", Some("agg-player".to_string())),
    ] {
        let program = ran(&line, Vec::new()).program.expect("it is probed");
        assert_eq!(program.launch.command, [command]);
        assert_eq!(program.upcasts, upcasts);
    }
}

/// The probe hands an upcaster nothing, so it is asked for nothing; nor is one that has an
/// entry of its own by mistake, which the probe then tells.
#[test]
fn an_upcaster_needs_no_message_and_every_other_kind_does() {
    for upcaster in ["agg-player-upcaster", "seats-upcaster"] {
        assert!(
            ran(&args(upcaster), Vec::new()).answer.is_ok(),
            "{upcaster}"
        );
    }
    let refused = code(ran(&args("seats"), Vec::new()));
    let expected = "angzarr-cli-probe-no-input".to_string();
    assert_eq!(refused, (expected, cli_support::Exit::REFUSED));
}

#[test]
fn a_component_that_the_config_does_not_launch_is_refused() {
    for name in ["nobody", "agg-table"] {
        let refused = code(ran(&args(name), Vec::new()));
        let expected = "angzarr-cli-probe-not-listed".to_string();
        assert_eq!(refused, (expected, cli_support::Exit::REFUSED), "{name}");
    }
}

/// A payload that is not there must not be probed as an empty message.
#[test]
fn a_payload_that_cannot_be_read_fails_before_a_child_starts() {
    let line = Probe {
        command: Some("/a.Sit".to_string()),
        payload: Some(PathBuf::from("/nowhere")),
        ..args("agg-player")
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
    let answer = ran(&args("agg-player-upcaster"), found).answer.unwrap();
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
    let answer = ran(&args("agg-player-upcaster"), found).answer.unwrap();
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
    let answer = ran(&args("agg-player-upcaster"), found).answer.unwrap();
    assert!(answer.failure.is_none());
    assert!(answer.value.passed);
}

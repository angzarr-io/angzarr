//! The conformance probe, against the fake child in each of its ways of
//! conforming or not, and against client-python's child shim (ignored by
//! default: it needs uv and the Python player's checkout).

use std::path::PathBuf;

use angzarr_proto::v1 as pb;
use angzarr_proto::Any;
use coded_diagnostic::{code, Diagnostic};

use super::*;
use crate::config::ComponentConfig;
use crate::fake_child::{
    aggregate, config, health, kind, mode, with, Entry, CONTROL_ENV, EOF_MARK_ENV, HEALTH_ENV,
    HUNG, IDEMPOTENT_ENV, INPUT_ENV, KIND_ENV, LOG_ENV, SOCKETS,
};

fn any(type_url: &str) -> Any {
    Any {
        type_url: type_url.to_string(),
        value: Default::default(),
    }
}

/// A command to `aggregate`, its payload `payload`.
fn command(aggregate: &str, payload: Any) -> Input {
    Input::command(aggregate, &payload.type_url, payload.value.to_vec())
}

/// One event of `aggregate`, its payload `payload`.
fn events(aggregate: &str, payload: Any) -> Input {
    Input::event(aggregate, &payload.type_url, payload.value.to_vec())
}

/// The one program that `component` has launched.
fn program(component: Entry) -> Program {
    config(vec![component]).programs().remove(0)
}

/// A caller that never gives a probe up.
fn never() -> impl Future<Output = ()> {
    std::future::pending()
}

/// `component` probed with `input` on tokio's clock, as an application
/// probes, under [`generous`] limits. Why: a probe ends as soon as its
/// child serves, answers and exits, so a generous limit costs a test of a
/// conforming child nothing, and a tight one on the wall clock fails it
/// whenever a loaded machine starts the child late. A test that needs a
/// limit to run out runs it out on the host's time ([`probed_on`] with
/// `fake_child::Virtual`), or waits for a child that never ends by itself.
fn probed(component: Entry, input: Input) -> Probed {
    let time = std::sync::Arc::new(crate::TokioTime::new());
    probed_on(component, input, &generous(), time)
}

/// `component` probed with `input` under `supervision`, waiting on `time`.
fn probed_on(
    component: Entry,
    input: Input,
    supervision: &Supervision,
    time: std::sync::Arc<dyn Time>,
) -> Probed {
    let runtime = crate::fake_child::runtime();
    runtime.block_on(probe(
        &program(component),
        supervision,
        Path::new(SOCKETS),
        std::sync::Arc::new(crate::ToStderr),
        (
            crate::disk::given(),
            std::sync::Arc::new(crate::TokioSpawn::new(runtime.handle().clone())),
            time,
        ),
        (input, never()),
    ))
}

/// The fake's supervision, its start limit and stop graces each
/// [`GENEROUS_MS`].
fn generous() -> Supervision {
    let mut supervision = config(vec![]).supervision;
    supervision.handshake_timeout_ms = GENEROUS_MS.try_into().unwrap();
    supervision.shutdown_grace_ms = GENEROUS_MS;
    supervision.terminate_grace_ms = GENEROUS_MS;
    supervision
}

/// A limit, in milliseconds, no child the fake starts on a loaded machine
/// runs into.
const GENEROUS_MS: u64 = 60_000;

/// Each step's outcome, a failure by its code alone.
fn outcomes(probed: &Probed) -> Vec<(Step, Option<String>)> {
    (probed.steps.iter())
        .map(|(step, outcome)| {
            let outcome = match outcome {
                Outcome::Passed => Some("passed".to_string()),
                Outcome::Failed(report) => Some(report.code().to_string()),
                Outcome::NotRun => None,
            };
            (*step, outcome)
        })
        .collect()
}

/// The five steps' outcomes: `passed` for the first `passed`, then
/// `failed` (a code), then not run.
fn expect(passed: usize, failed: Option<&str>) -> Vec<(Step, Option<String>)> {
    let steps = [
        Step::Launch,
        Step::Serving,
        Step::Describe,
        Step::Handle,
        Step::Shutdown,
    ];
    (steps.into_iter().enumerate())
        .map(|(n, step)| match n {
            n if n < passed => (step, Some("passed".to_string())),
            n if n == passed => (step, failed.map(str::to_string)),
            _ => (step, None),
        })
        .collect()
}

/// A child that keeps the protocol passes every step: launched,
/// SERVING, described, its command answered, and exited by
/// itself with status 0 on its stdin's end.
#[test]
fn a_conforming_child_passes_every_step() {
    let probed = probed(
        aggregate("player", "player", mode::SERVE),
        command("player", any("/examples.blackjack.SitDown")),
    );
    assert_eq!(outcomes(&probed), expect(6, None));
    assert!(probed.passed());
}

/// F14: the probe is awaited on its caller's runtime, a tool's async
/// main among them: it builds no runtime of its own, which would panic
/// inside one.
#[tokio::test]
async fn the_probe_runs_on_the_callers_runtime() {
    let mut supervision = config(vec![]).supervision;
    supervision.handshake_timeout_ms = GENEROUS_MS.try_into().unwrap();
    let probed = probe(
        &program(aggregate("player", "player", mode::SERVE)),
        &supervision,
        Path::new(SOCKETS),
        std::sync::Arc::new(crate::ToStderr),
        (
            crate::disk::given(),
            std::sync::Arc::new(crate::TokioSpawn::current()),
            std::sync::Arc::new(crate::TokioTime::new()),
        ),
        (
            command("player", any("/examples.blackjack.SitDown")),
            never(),
        ),
    )
    .await;
    assert!(probed.passed(), "{probed:?}");
}

/// Why: a library waits only on its host's time. The probe brings its
/// child up and stops it on the time its caller gives: a child that never
/// serves fails the serving step once the start limit has passed on that
/// time, however long the limit, never on tokio's. Bounded: a probe
/// waiting on tokio's ten minutes fails the test.
#[test]
fn the_probe_waits_on_its_callers_time() {
    let mut supervision = config(vec![]).supervision;
    supervision.handshake_timeout_ms = 600_000u64.try_into().unwrap();
    let time = std::sync::Arc::new(crate::fake_child::Virtual::new());
    let runtime = crate::fake_child::runtime();
    let silent = program(aggregate("player", "player", mode::SILENT));
    let probing = probe(
        &silent,
        &supervision,
        Path::new(SOCKETS),
        std::sync::Arc::new(crate::ToStderr),
        (
            crate::disk::given(),
            std::sync::Arc::new(crate::TokioSpawn::new(runtime.handle().clone())),
            time.clone(),
        ),
        (
            command("player", any("/examples.blackjack.SitDown")),
            never(),
        ),
    );
    let bounded = async { tokio::time::timeout(std::time::Duration::from_secs(20), probing).await };
    let probed = runtime
        .block_on(bounded)
        .expect("the probe waited on tokio's time");
    assert_eq!(
        outcomes(&probed),
        expect(1, Some("EMBEDDED_REASON_CHILD_NOT_SERVING")),
        "{probed:?}"
    );
}

/// A policy and a projector are handed a book of events, and pass the
/// same way.
#[test]
fn a_conforming_policy_and_projector_pass_every_step() {
    let policy = with(
        aggregate("table-wallet", "table-wallet", mode::SERVE),
        &[(KIND_ENV, kind::POLICY), (INPUT_ENV, "table")],
    );
    let probed_policy = probed(policy, events("table", any("/test.table.v1.Seated")));
    assert_eq!(outcomes(&probed_policy), expect(6, None));
    let projector = with(
        aggregate("ledger", "ledger", mode::SERVE),
        &[(KIND_ENV, kind::PROJECTOR), (INPUT_ENV, "table")],
    );
    let probed_projector = probed(projector, events("table", any("/test.table.v1.Seated")));
    assert_eq!(outcomes(&probed_projector), expect(6, None));
}

/// The probe of a reactor of `table`'s events, handed one of type `event`: what it
/// found, and the calls that the reactor had.
fn reactor_probed(event: &str, more: &[(&str, &str)]) -> (Probed, Vec<String>) {
    let dir = test_dir::TestDir::new("angzarr-embedded-host-probed-reactor");
    let calls = dir.join("calls");
    let mut env = vec![
        (KIND_ENV, kind::REACTOR),
        (INPUT_ENV, "table"),
        (LOG_ENV, calls.to_str().unwrap()),
    ];
    env.extend(more);
    let mailer = with(aggregate("mailer", "reactor-mailer", mode::SERVE), &env);
    let probed = probed(mailer, events("", any(event)));
    let calls = crate::disk::read_to_string(&calls).unwrap_or_default();
    (probed, calls.lines().map(str::to_string).collect())
}

/// Why: a reactor's author checks both halves of it with one event, as the application
/// takes it through them: the verdict first, then the act under the event's key, which is
/// the same however often the event comes. One that finds its act done does not act, and
/// that is an answer too; one declared idempotent has no verdict to give.
#[test]
fn a_reactor_is_asked_for_its_verdict_and_acts_on_deliver() {
    let handed = pb::EventRef {
        stream: Some(probe_cover("table")),
        sequence: Some(pb::Sequence::at(0)),
    };
    let key = angzarr_proto::ids::trigger_key(&handed, "reactor-mailer").ok();
    let act = format!("act /test.table.v1.Seated {key:?}");
    let (probed, calls) = reactor_probed("/test.table.v1.Seated", &[]);
    assert_eq!(outcomes(&probed), expect(6, None));
    assert_eq!(calls, ["verdict /test.table.v1.Seated", &act]);

    let (probed, calls) = reactor_probed("/test.table.v1.Done", &[]);
    assert_eq!(outcomes(&probed), expect(6, None));
    assert_eq!(calls, ["verdict /test.table.v1.Done"]);

    let idempotent = [(IDEMPOTENT_ENV, "1")];
    let (probed, calls) = reactor_probed("/test.table.v1.Seated", &idempotent);
    assert_eq!(outcomes(&probed), expect(6, None));
    assert_eq!(calls, [act]);
}

/// Why: a reactor that gives no verdict, or outputs beside one that has it act, would be
/// refused at its first event in the application: its probe says so, under the same key.
/// So does one whose act fails.
#[test]
fn a_reactor_that_answers_wrongly_fails_the_handle_step() {
    let invalid = "ANGZARR_REASON_REACTOR_VERDICT_INVALID";
    for (event, code, calls) in [
        ("/test.table.v1.Unsure", invalid, 1),
        ("/test.table.v1.Both", invalid, 1),
        ("/test.table.v1.Break", "PLAYER_BROKE", 2),
    ] {
        let (probed, had) = reactor_probed(event, &[]);
        assert_eq!(outcomes(&probed), expect(3, Some(code)), "{event}");
        assert_eq!(had.len(), calls, "{had:?}");
    }
}

/// A program that cannot be started fails the launch, and nothing after
/// it runs.
#[test]
fn a_program_that_cannot_start_fails_the_launch() {
    let mut player = aggregate("player", "player", mode::SERVE);
    player.1.launch = Some(vec!["/nonexistent/angzarr-player".to_string()]);
    let probed = probed(
        player,
        command("player", any("/examples.blackjack.SitDown")),
    );
    assert_eq!(outcomes(&probed), expect(0, Some(code!("spawn"))));
    assert!(!probed.passed());
}

/// Why: whoever probes a part names its input and nothing else that the part says itself.
/// One of no aggregate is of the part's own, and one of a kind that the part does not take
/// is told by what the part is.
#[test]
fn what_a_part_is_handed_is_held_to_what_it_says_it_is() {
    let table = || aggregate("table", "agg-table", mode::SERVE);
    let policy = with(
        aggregate("table-wallet", "table-wallet", mode::SERVE),
        &[(KIND_ENV, kind::POLICY), (INPUT_ENV, "table")],
    );
    let sit_down = || any("/examples.blackjack.SitDown");
    let own = probed(table(), command("", sit_down()));
    assert_eq!(outcomes(&own), expect(6, None));
    let other = probed(table(), events("", sit_down()));
    let wrong = |probed: &Probed| match &probed.steps[3].1 {
        Outcome::Failed(why) => why.to_string(),
        other => panic!("{other:?}"),
    };
    let key = "EMBEDDED_REASON_PROBE_INPUT";
    assert_eq!(
        wrong(&other),
        format!("{key} component=agg-table kind=aggregate")
    );
    let other = probed(policy.clone(), command("", sit_down()));
    assert_eq!(
        wrong(&other),
        format!("{key} component=table-wallet kind=policy")
    );
    let seated = events("", any("/test.table.v1.Seated"));
    assert_eq!(outcomes(&probed(policy, seated)), expect(6, None));

    let mut cover = pb::Cover::default();
    let reads = ["table".to_string(), "wallet".to_string()];
    named(&mut cover, &reads);
    assert_eq!(cover.aggregate, "table", "the first that it reads");
    named(&mut cover, &reads[1..]);
    assert_eq!(cover.aggregate, "table", "what is said is kept");
}

/// A child not SERVING on the host's path within the start limit, one
/// serving no health or never listening included, fails the serving step
/// under the spec's key; so does one exiting first. The limit runs out on
/// the host's time (`Virtual`), at once and whatever the machine's load;
/// the exiting child fails by its exit, on tokio's clock, long before its
/// limit could: bounded, a probe waiting the limit out fails the test.
#[test]
fn a_child_not_serving_fails_the_serving_step() {
    for child in [
        with(
            aggregate("player", "player", mode::SERVE),
            &[(HEALTH_ENV, health::NOT_SERVING)],
        ),
        with(
            aggregate("player", "player", mode::SERVE),
            &[(HEALTH_ENV, health::NONE)],
        ),
        aggregate("player", "player", mode::SILENT),
    ] {
        let time = std::sync::Arc::new(crate::fake_child::Virtual::new());
        let input = command("player", any("/examples.blackjack.SitDown"));
        let probed = probed_on(child, input, &generous(), time);
        assert_eq!(
            outcomes(&probed),
            expect(1, Some("EMBEDDED_REASON_CHILD_NOT_SERVING")),
            "{probed:?}"
        );
    }
    let mut supervision = generous();
    supervision.handshake_timeout_ms = 600_000u64.try_into().unwrap();
    let exits = program(aggregate("player", "player", mode::EXITS));
    let runtime = crate::fake_child::runtime();
    let probing = probe(
        &exits,
        &supervision,
        Path::new(SOCKETS),
        std::sync::Arc::new(crate::ToStderr),
        (
            crate::disk::given(),
            std::sync::Arc::new(crate::TokioSpawn::new(runtime.handle().clone())),
            std::sync::Arc::new(crate::TokioTime::new()),
        ),
        (
            command("player", any("/examples.blackjack.SitDown")),
            never(),
        ),
    );
    let bounded = async { tokio::time::timeout(std::time::Duration::from_secs(60), probing).await };
    let probed = runtime
        .block_on(bounded)
        .expect("the probe waited out the exited child's start limit");
    assert_eq!(
        outcomes(&probed),
        expect(1, Some("EMBEDDED_REASON_CHILD_NOT_SERVING")),
        "{probed:?}"
    );
    // It did not run out of time: it ended, and how is said.
    let Outcome::Failed(why) = &probed.steps[1].1 else {
        panic!("{probed:?}");
    };
    let related: Vec<String> = why.related().iter().map(|d| d.to_string()).collect();
    assert_eq!(
        related,
        [concat!(
            env!("CARGO_PKG_NAME"),
            "-exited-early component=player status=3"
        )]
    );
}

/// Why: a part that says that it is another one than its entry's stops the application
/// at its start, so whoever probes it hears that first.
#[test]
fn a_child_of_another_name_fails_the_describe_step() {
    let (_, player) = aggregate("player", "player", mode::SERVE);
    let misnamed = ("agg-player".to_string(), player);
    let probed = probed(
        misnamed,
        command("player", any("/examples.blackjack.SitDown")),
    );
    let not_its = "ANGZARR_REASON_DESCRIPTOR_NOT_ITS_COMPONENT";
    assert_eq!(outcomes(&probed), expect(2, Some(not_its)));
}

/// An input the child does not answer (it exits mid-call) fails the
/// handle step, keyed as the kernel would carry it; one of another kind
/// than the child's is not handed at all. The child is stopped either way,
/// and the shutdown step is not run.
#[test]
fn an_input_not_answered_fails_the_handle_step() {
    let died = probed(
        aggregate("player", "player", mode::SERVE),
        command("player", any("/examples.blackjack.Die")),
    );
    assert_eq!(
        outcomes(&died),
        expect(3, Some("ANGZARR_REASON_HANDLER_UNAVAILABLE"))
    );
    assert!(!died.passed(), "the steps before it passed; not the probe");
    let other_kind = probed(
        aggregate("player", "player", mode::SERVE),
        events("player", any("/examples.blackjack.SitDown")),
    );
    assert_eq!(
        outcomes(&other_kind),
        expect(3, Some("EMBEDDED_REASON_PROBE_INPUT"))
    );
}

/// Why (review r4 F10): the handle step needs the input handled, not
/// refused: an aggregate that answers the probe's command with its typed
/// refusal fails it, under the host's `probe-refused` naming the refusal's
/// type, so a shim that refuses every command does not pass; the child is
/// stopped, and the shutdown step not run.
#[test]
fn a_refused_command_fails_the_handle_step() {
    let refused = probed(
        aggregate("player", "player", mode::SERVE),
        command("player", any("/examples.blackjack.Refuse")),
    );
    assert_eq!(outcomes(&refused), expect(3, Some(code!("probe-refused"))));
    let Some((_, Outcome::Failed(report))) = refused.steps.get(3) else {
        panic!("the handle step failed: {refused:?}");
    };
    let args: Vec<(&str, String)> = (report.args().into_iter())
        .map(|(name, arg)| (name, format!("{arg:?}")))
        .collect();
    assert!(args.iter().any(|(name, _)| *name == "type_url"), "{args:?}");
}

/// A child that ignores its stdin's end fails the shutdown step: stopped
/// by SIGTERM once its grace passed, not by itself. Its grace is short:
/// the child never ends by itself, so the grace runs out however loaded
/// the machine, and the rest of its limits stay generous.
#[test]
fn a_child_ignoring_its_stdins_end_fails_the_shutdown_step() {
    let mut supervision = generous();
    supervision.shutdown_grace_ms = 500;
    let probed = probed_on(
        aggregate("player", "player", mode::STUBBORN),
        command("player", any("/examples.blackjack.SitDown")),
        &supervision,
        std::sync::Arc::new(crate::TokioTime::new()),
    );
    assert_eq!(
        outcomes(&probed),
        expect(4, Some("EMBEDDED_REASON_CHILD_NOT_EXITED"))
    );
    let Outcome::Failed(report) = &probed.steps[4].1 else {
        panic!("{probed:?}");
    };
    assert_eq!(
        report.to_string(),
        "EMBEDDED_REASON_CHILD_NOT_EXITED component=player ended=terminated"
    );
}

/// An upcaster sidecar is described (decision 14.155), its descriptor the
/// upcaster arm, of the component whose entry has it, and handed no input: that step is not run, and it passes
/// the rest. One with an entry of its own is told where it belongs, as at a start.
#[test]
fn an_upcaster_sidecar_is_described_and_not_handed_an_input() {
    let upcasts = |of: &str| {
        let child = with(
            aggregate("table", "agg-table", mode::SERVE),
            &[(KIND_ENV, kind::UPCASTER)],
        );
        let mut program = program(child);
        program.upcasts = Some(of.to_string());
        program.name = format!("{of}-upcaster");
        program
    };
    let probed = |program: Program| {
        let runtime = crate::fake_child::runtime();
        let time = std::sync::Arc::new(crate::TokioTime::new());
        let spawn = std::sync::Arc::new(crate::TokioSpawn::new(runtime.handle().clone()));
        runtime.block_on(probe(
            &program,
            &generous(),
            Path::new(SOCKETS),
            std::sync::Arc::new(crate::ToStderr),
            (crate::disk::given(), spawn, time),
            (events("table", any("/test.table.v0.Sit")), never()),
        ))
    };
    let another = probed(upcasts("agg-wallet"));
    let not_its = "ANGZARR_REASON_UPCASTER_NOT_ITS_COMPONENT";
    assert_eq!(outcomes(&another), expect(2, Some(not_its)));
    let mut apart = upcasts("agg-table");
    apart.upcasts = None;
    let misplaced = "angzarr-embedded-host-upcaster-apart";
    assert_eq!(outcomes(&probed(apart)), expect(2, Some(misplaced)));
    let probed = probed(upcasts("agg-table"));
    let passed = || Some("passed".to_string());
    assert_eq!(
        outcomes(&probed),
        [
            (Step::Launch, passed()),
            (Step::Serving, passed()),
            (Step::Describe, passed()),
            (Step::Handle, None),
            (Step::Shutdown, passed()),
        ]
    );
    assert!(probed.passed());
}

/// client-python's child shim (`run_child`), as the real Python player
/// runs it (`uv run --locked angzarr-player`),
/// passes every step, its `DecideMove` answered. Ignored by default: it
/// needs uv, the player's checkout and its locked dependencies.
/// `ANGZARR_PLAYER_DIR` names the checkout's `player` directory.
#[test]
#[ignore = "needs uv and the Python player's checkout"]
fn client_pythons_child_shim_passes_every_step() {
    let dir = std::env::var_os("ANGZARR_PLAYER_DIR")
        .map(PathBuf::from)
        .expect("ANGZARR_PLAYER_DIR names the Python player");
    let launch = ["uv", "run", "--locked", "angzarr-player"];
    let player = ComponentConfig {
        launch: Some(launch.map(str::to_string).to_vec()),
        dir: Some(dir),
        ..ComponentConfig::default()
    };
    let player = program(("player".to_string(), player));
    let mut supervision = config(vec![]).supervision;
    supervision.handshake_timeout_ms = 120_000u64.try_into().unwrap();
    let runtime = crate::fake_child::runtime();
    let probed = runtime.block_on(probe(
        &player,
        &supervision,
        Path::new(SOCKETS),
        std::sync::Arc::new(crate::ToStderr),
        (
            crate::disk::given(),
            std::sync::Arc::new(crate::TokioSpawn::new(runtime.handle().clone())),
            std::sync::Arc::new(crate::TokioTime::new()),
        ),
        (
            command(
                "player",
                any("type.googleapis.com/io.angzarr.examples.v1.DecideMove"),
            ),
            never(),
        ),
    ));
    assert_eq!(outcomes(&probed), expect(5, None), "{probed:?}");
}

/// The probe's shutdown and input failures are the spec's keys (decision
/// 14.62), naming the child as `component`.
#[test]
fn the_probes_failures_are_spec_keys() {
    let exit_status = HostError::ExitStatus {
        component: "player".to_string(),
        exit_code: 3,
    };
    assert_eq!(
        exit_status.to_string(),
        "EMBEDDED_REASON_CHILD_EXIT_STATUS component=player exit_code=3"
    );
    let probe_input = HostError::ProbeInput {
        component: "player".to_string(),
        kind: "policy".to_string(),
    };
    assert_eq!(
        probe_input.to_string(),
        "EMBEDDED_REASON_PROBE_INPUT component=player kind=policy"
    );
}

/// A probe's command and event are on the probe's root, their payload
/// of the type and bytes given.
#[test]
fn a_probes_input_is_on_its_root_of_the_type_given() {
    let root = Some(pb::Uuid::from_bytes(PROBE_ROOT));
    let Input::Command(command) = Input::command("player", "/x.SitDown", vec![8, 1]) else {
        panic!("a command");
    };
    let book = command.command;
    let cover = book.cover.unwrap();
    assert_eq!(
        (cover.aggregate.as_str(), cover.root),
        ("player", root.clone())
    );
    let page = book.page.unwrap();
    assert_eq!(
        page.provenance,
        Some(pb::command_page::Provenance::Client(pb::ClientProvenance {
            handling: None
        })),
        "a client's command, at no expected sequence"
    );
    let payload = page.payload.expect("a payload");
    assert_eq!(
        (payload.type_url.as_str(), &payload.value[..]),
        ("/x.SitDown", &[8u8, 1][..])
    );
    let Input::Event(event) = Input::event("table", "/x.Seated", vec![2]) else {
        panic!("an event");
    };
    let cover = event.cover;
    assert_eq!((cover.aggregate.as_str(), cover.root), ("table", root));
    let page = &event.event;
    assert_eq!(page.plain_sequence(), 0);
    let payload = angzarr_router::page_event(page).unwrap();
    assert_eq!(
        (payload.type_url.as_str(), &payload.value[..]),
        ("/x.Seated", &[2u8][..])
    );
}

/// A child that dies as it is described was launched and served: it is the
/// describe step that its author looks at.
#[test]
fn a_child_lost_as_it_is_described_fails_the_describe_step() {
    let lost = HostError::DescribeUnreached {
        aggregate: "player".to_string(),
        ext_err_txt: "transport error".to_string(),
    };
    assert_eq!(failed_at(&lost), Step::Describe);
}

/// A probe that its caller gives up (a program told to end) ends its child as
/// any other does, by its stdin first: a child left behind holds its socket and
/// whatever it opened. The step under way says so; a step not reached did not
/// run.
#[test]
fn a_probe_given_up_ends_its_child_as_at_its_normal_end() {
    let hang = command("player", any("/examples.blackjack.Hang"));
    let cases = [(mode::SILENT, 1, "serving"), (mode::SERVE, 3, "handle")];
    for (mode, passed, step) in cases {
        let dir = test_dir::TestDir::new("angzarr-embedded-host-given-up");
        let (mark, control) = (dir.join("mark"), dir.join("control"));
        let child = program(with(
            aggregate("player", "player", mode),
            &[
                (EOF_MARK_ENV, mark.to_str().unwrap()),
                (CONTROL_ENV, control.to_str().unwrap()),
            ],
        ));
        let runtime = crate::fake_child::runtime();
        let listener = {
            let _in_runtime = runtime.enter();
            tokio::net::UnixListener::bind(&control).unwrap()
        };
        // The word to give up comes once the child has its call: a silent one
        // has none, and is given up at once.
        let given_up = async {
            if mode == mode::SERVE {
                let (mut control, _) = listener.accept().await.unwrap();
                let mut byte = [0];
                tokio::io::AsyncReadExt::read_exact(&mut control, &mut byte)
                    .await
                    .unwrap();
                assert_eq!(byte[0], HUNG);
            }
        };
        let probed = runtime.block_on(probe(
            &child,
            &generous(),
            Path::new(SOCKETS),
            std::sync::Arc::new(crate::ToStderr),
            (
                crate::disk::given(),
                std::sync::Arc::new(crate::TokioSpawn::new(runtime.handle().clone())),
                std::sync::Arc::new(crate::TokioTime::new()),
            ),
            (hang.clone(), given_up),
        ));
        let code = coded_diagnostic::code!("probe-stopped");
        assert_eq!(outcomes(&probed), expect(passed, Some(code)), "{probed:?}");
        let said = format!("{probed:?}");
        assert!(said.contains(step), "{said}");
        let ended = crate::disk::read_to_string(&mark).unwrap();
        assert_eq!(ended.lines().count(), 1, "it ended on its stdin's end");
    }
}

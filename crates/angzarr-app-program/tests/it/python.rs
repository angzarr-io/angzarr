//! One application whose parts are all in Python, as `angzarr scaffold python` writes them,
//! with their logic written: an aggregate, a policy, a projector and two reactors, each
//! launched by the program `angzarr-app`, and the scheduler in that, for the policy's alarm.

use std::path::Path;
use std::time::Duration;

use angzarr_app::TokioTime;
use angzarr_build::{
    AppSeed, Existing, Includes, ProtoInput, Protoc, PythonApp, RetrySeed, lock_python,
    proto_gen_python, python_example_into, scaffold_python_into,
};
use angzarr_embedded::{CommandBookExt as _, Time as _, WireTime as _};
use angzarr_proto::v1::{CommandBook, Cover, FactOrigin, FactPage, ReferenceBook, Uuid, fact_page};
use angzarr_proto_transport_distributed::v1::command_handler_coordinator_service_client::CommandHandlerCoordinatorServiceClient;
use angzarr_proto_transport_distributed::v1::command_result::Answer;
use test_dir::TestDir;

use tonic::transport::Endpoint;

use crate::program::{program, refused};
use crate::running::Program;

/// How long a wait lasts before it fails the test: never the way it passes.
const SAFETY_NET: Duration = Duration::from_secs(60);
/// How long the parcel is there: on the real clock, since the children are asked by it, and
/// enough for its label, which comes first.
const COLLECTED_WITHIN: Duration = Duration::from_secs(5);
const PROTO: &str = "parcel/v1/parcel.proto";
const ROOT: [u8; 16] = [7; 16];

/// Each part, its module that is its author's, and that module as he wrote it.
const PARTS: [(&str, &str, &str); 5] = [
    (
        "agg-parcel",
        "default_parcel.py",
        include_str!("../python/default_parcel.py"),
    ),
    (
        "policy-parcel-deadline",
        "default_parcel_deadline.py",
        include_str!("../python/default_parcel_deadline.py"),
    ),
    (
        "projector-parcel-board",
        "default_parcel_board.py",
        include_str!("../python/default_parcel_board.py"),
    ),
    (
        "reactor-parcel-label",
        "default_parcel_label.py",
        include_str!("../python/default_parcel_label.py"),
    ),
    (
        "reactor-parcel-bell",
        "default_parcel_bell.py",
        include_str!("../python/default_parcel_bell.py"),
    ),
];

/// The project of the part `name` in `folder`, as the command writes, generates and locks
/// it, with its author's `logic` as its `module`.
fn project(folder: &Path, (name, module, logic): (&str, &str, &str)) {
    let fs = file_system::Os::new(os::host(), Path::new(env!("CARGO_MANIFEST_DIR"))).unwrap();
    let root = folder.join(name);
    let fixtures = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../angzarr-codegen/tests/fixtures"
    );
    let own = [fixtures];
    let spec = angzarr_project::proto_dir().display().to_string();
    let protoc = Protoc {
        includes: Includes::vendored(&own, &spec),
        scratch: &folder.join("protoc"),
        program: Path::new("protoc"),
    };
    let app = PythonApp {
        aggregate: name.to_string(),
        protos: ProtoInput::Includes,
        program_version: "0.1.0".to_string(),
    };
    scaffold_python_into(&fs, &root, &[PROTO], &protoc, &app, Existing::Keep).unwrap();
    proto_gen_python(&fs, &root, &[PROTO], &protoc, &app).unwrap();
    lock_python(&fs, &root).unwrap();
    installed(&root);
    let package = format!("src/angzarr_{}", name.replace('-', "_"));
    let written = root.join(package).join(module);
    assert!(written.exists(), "{}", written.display());
    std::fs::write(written, logic).unwrap();
}

/// What the project at `root` needs, installed: its child would take that long to come up.
fn installed(root: &Path) {
    let mut sync = std::process::Command::new("uv");
    let sync = sync.args(["sync", "--locked", "--quiet"]).current_dir(root);
    // The project's own environment, never the caller's.
    let status = sync.env_remove("VIRTUAL_ENV").status();
    assert!(status.expect("uv on PATH").success());
}

/// The parts, their projects in `folder`, as angzarr.yaml has them.
fn listed(folder: &Path) -> String {
    let mut file = "components:\n  agg-scheduler: {}\n".to_string();
    for part in PARTS {
        project(folder, part);
        let name = part.0;
        file += &format!(
            "  {name}:\n    launch: [uv, run, --locked, angzarr-{name}]\n    dir: {name}\n    \
             env: {{BOARD: {0}, LABELS: {0}}}\n",
            folder.join("shown").display()
        );
    }
    file
}

/// The parcel sent over the application's `port`, to be collected at `by`.
async fn sent(port: u16, by: prost_types::Timestamp) {
    let mut value = Vec::new();
    prost::encoding::message::encode(1, &by, &mut value);
    let payload = angzarr_embedded::Any {
        type_url: "/parcel.v1.SendParcel".to_string(),
        value: value.into(),
    };
    let parcel = Cover {
        aggregate: "parcel".to_string(),
        root: Some(Uuid::from(ROOT)),
        edition: None,
    };
    let book = CommandBook::command(parcel, payload).with_id(Uuid::from([1; 16]));
    let endpoint = Endpoint::from_shared(format!("http://127.0.0.1:{port}")).expect("a uri");
    let channel = endpoint.connect().await.expect("it connects");
    let mut client = CommandHandlerCoordinatorServiceClient::new(channel);
    let answered = client.handle(book).await.expect("taken").into_inner();
    let accepted = matches!(answered.answer, Some(Answer::Accepted(_)));
    assert!(accepted, "{answered:?}");
}

/// Why: a client in another language, or of an older proto, may leave a time out. Its alarm
/// would be taken for one of no matter which time: the author's function finds it is none
/// of the parcel's and records nothing, and the sender is told that it was. Rust refuses
/// to read it, and so does Python.
async fn an_alarm_without_its_time_is_refused(port: u16) {
    let cover = Cover {
        aggregate: "parcel".to_string(),
        root: Some(Uuid::from([9; 16])),
        edition: None,
    };
    let payload = angzarr_embedded::Any {
        type_url: "/io.angzarr.scheduler.v1.RecordAlarm".to_string(),
        value: Vec::new().into(),
    };
    let origin = FactOrigin {
        external_id: "test".to_string(),
        ..FactOrigin::default()
    };
    let page = FactPage {
        payload: Some(payload),
        provenance: Some(fact_page::Provenance::External(origin)),
        ..FactPage::default()
    };
    let fact = ReferenceBook {
        cover: Some(cover),
        page: Some(page),
    };
    let endpoint = Endpoint::from_shared(format!("http://127.0.0.1:{port}")).expect("a uri");
    let channel = endpoint.connect().await.expect("it connects");
    let mut client = CommandHandlerCoordinatorServiceClient::new(channel);
    let refused = client.record(fact).await.expect_err("it is refused");
    assert_eq!(refused.message(), "ANGZARR_REASON_PAYLOAD_UNDECODABLE");
}

/// The line that the projector has of the event at `sequence`, once it is there.
async fn shown(board: &Path, sequence: u64) -> String {
    let line = async {
        loop {
            if let Ok(line) = std::fs::read_to_string(board.join(sequence.to_string())) {
                return line;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    };
    let waited = tokio::time::timeout(SAFETY_NET, line).await;
    waited.unwrap_or_else(|_| panic!("nothing is shown of the event {sequence}"))
}

/// What the bell has rung, once the stream ended for it.
async fn rung(board: &Path) -> String {
    let rung = async {
        loop {
            let rung = std::fs::read_to_string(board.join("bell")).unwrap_or_default();
            if rung.ends_with("ended\n") {
                return rung;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    };
    let waited = tokio::time::timeout(SAFETY_NET, rung).await;
    waited.expect("the bell rings for the end")
}

/// Why: each half of the contract is tested where it is made: the generated project on the
/// library, and angzarr on children of its own. That an author's part in Python is started,
/// asked and heard by angzarr, for each kind and with no line but his logic, is seen only
/// here. What the projector shows at the end has come through all of them: the reactor's
/// label, the alarm of the policy, the refusal of the command that it sent then, the fact
/// that answered it, and the end of the stream. The other reactor sends nothing, as most do:
/// what it did it did once.
#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs uv, buf and the network: the angzarr package from GitHub, the rest from PyPI"]
async fn every_kind_of_part_in_python_takes_its_turn_on_one_stream() {
    let folder = TestDir::new("angzarr-app-program-python");
    let board = folder.join("shown");
    std::fs::create_dir(&board).unwrap();
    let file = listed(&folder);
    let written = |text: &str| std::fs::write(folder.join("angzarr.yaml"), text).unwrap();
    let port = ("ANGZARR_LISTEN", "127.0.0.1:0");

    // The line that is forgotten: the policy sets an alarm.
    written(&file.replace("  agg-scheduler: {}\n", ""));
    let told = refused(&mut program(folder.path(), &[port]));
    let last = told.lines().last().unwrap_or_default();
    assert!(last.contains("policy-parcel-deadline"), "{told}");
    assert!(last.contains("`agg-scheduler: {}`"), "{told}");

    written(&file);
    let mut running = Program::run(&mut program(folder.path(), &[port]));
    let by = TokioTime::new().now() + COLLECTED_WITHIN;
    an_alarm_without_its_time_is_refused(running.port()).await;
    sent(running.port(), prost_types::Timestamp::of(by)).await;

    let root = "07070707-0707-0707-0707-070707070707";
    let first = shown(&board, 0).await;
    assert!(first.starts_with(&format!("{root} collect by ")), "{first}");
    assert!(first.ends_with("+00:00"), "{first}");
    assert_eq!(shown(&board, 1).await, format!("{root} labelled to {root}"));
    assert_eq!(shown(&board, 2).await, format!("{root} overdue"));
    assert_eq!(shown(&board, 3).await, format!("{root} lost to {root}"));
    assert_eq!(shown(&board, 4).await, format!("{root} ended"));
    assert_eq!(rung(&board).await, "sent\nended\n");
    running.hears(libc::SIGTERM);
    running.sent(libc::SIGTERM);
    assert_eq!(running.ended(), Some(0), "stopped in order");
}

/// The program that an application's own tests start: this one, before any on the `PATH`.
fn with_this_program(command: &mut std::process::Command) -> &mut std::process::Command {
    let program = Path::new(env!("CARGO_BIN_EXE_angzarr-app"));
    let path = std::env::var_os("PATH").unwrap_or_default();
    let here = std::iter::once(program.parent().expect("a folder").to_path_buf());
    let all = std::env::join_paths(here.chain(std::env::split_paths(&path)));
    command
        .env("PATH", all.expect("a PATH"))
        .env_remove("VIRTUAL_ENV")
}

/// Why: the first thing that an author in Python does is `angzarr scaffold app shop --lang
/// python` and then the tests that it wrote. They start the application whole, send it
/// commands by the generated client, and read what its projector and its reactor made of
/// them, and what the clock did: each part of it is tested alone elsewhere.
#[test]
#[ignore = "needs uv, buf and the network: the angzarr package from GitHub, the rest from PyPI"]
fn the_application_that_the_scaffold_writes_passes_its_own_tests() {
    let folder = TestDir::new("angzarr-app-program-example");
    let fs = file_system::Os::new(os::host(), Path::new(env!("CARGO_MANIFEST_DIR"))).unwrap();
    let root = folder.join("shop");
    let spec = angzarr_project::proto_dir().display().to_string();
    let protoc = Protoc {
        includes: Includes::vendored(&[], &spec),
        scratch: &folder.join("protoc"),
        program: Path::new("protoc"),
    };
    let seed = AppSeed {
        name: "shop".to_string(),
        includes: Vec::new(),
        languages: Vec::new(),
        expose: Vec::new(),
        retry: RetrySeed::default(),
        in_memory: false,
        angzarr_build: None,
        domain: None,
    };
    python_example_into(&fs, &root, &protoc, &seed, "0.1.0").unwrap();
    lock_python(&fs, &root).unwrap();
    installed(&root);
    let mut tests = std::process::Command::new("uv");
    let tests = tests.args(["run", "--locked", "pytest"]).current_dir(&root);
    let told = with_this_program(tests).output().expect("uv on PATH");
    let told = String::from_utf8_lossy(&told.stdout);
    assert!(told.contains("12 passed"), "{told}");
}

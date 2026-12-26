//! Prints each typed refusal's diagnostic as the generated domain layer
//! has it, one line each, `code arg=value ..`, and a refusal's and a bug's
//! `Display`, the same code and args; then runs the app from its
//! angzarr.yaml (the generated register()) and sends a command to each
//! aggregate: the view projects both, the tally the ledger's; then again
//! with the policy and the tally swapped for ones written by hand.

use angzarr_build_kinds_app::default_ledger::DefaultLedger;
use angzarr_build_kinds_app::domain::*;
use angzarr_embedded::coded_diagnostic::{Arg, Diagnostic};
use angzarr_embedded::markup::DomainMessage;
use angzarr_embedded::v1::{CommandBook, Cover, Uuid};
use angzarr_embedded::{Answer, CommandBookExt, Sampled, Timestamp, pack};
use angzarr_embedded_host::App;

fn line(diagnostic: &dyn Diagnostic) -> String {
    let args: Vec<String> = diagnostic
        .args()
        .into_iter()
        .map(|(name, value)| match value {
            Arg::Int(n) => format!("{name}={n}"),
            Arg::Uint(n) => format!("{name}={n}"),
            Arg::Str(s) => format!("{name}={s}"),
            Arg::Nested(_) => format!("{name}=.."),
            Arg::List(errors) => format!("{name}=[{}]", errors.len()),
        })
        .collect();
    format!("{} {}", diagnostic.code(), args.join(" "))
}

/// `command` to `aggregate`'s stream at root `n`, the `n`th command, as
/// `App::handle` answers it: accepted or refused.
async fn handle<C: DomainMessage>(app: &App, n: u8, aggregate: &str, command: C) -> Answer {
    let cover = Cover {
        aggregate: aggregate.to_string(),
        root: Some(Uuid::from_bytes([n; 16])),
        edition: None,
    };
    let book = CommandBook::command(cover, pack(&command.to_wire()))
        .with_id(Uuid::from_bytes([0xc0 | n; 16]));
    let sampled = Sampled {
        now: Timestamp {
            seconds: i64::from(n),
            nanos: 0,
        },
        command_id: Uuid::from_bytes([0x70 | n; 16]),
    };
    app.handle(book, &sampled)
        .await
        .expect("the command is answered")
}

/// `command` to `aggregate`'s stream at root `n`, the `n`th command, which
/// must be handled, and everything its events set off done.
async fn send<C: DomainMessage>(app: &App, n: u8, aggregate: &str, command: C) {
    let Answer::Accepted(_) = handle(app, n, aggregate, command).await else {
        panic!("the command is handled");
    };
    app.quiet().await;
}

/// Where the host puts its children's sockets, as the generated `main.rs`
/// chooses: the runtime directory when it fits a socket's path, else `/tmp`.
fn socket_dir() -> std::path::PathBuf {
    let runtime = std::env::var_os("XDG_RUNTIME_DIR").map(std::path::PathBuf::from);
    angzarr_embedded_host::runtime_socket_dir(runtime).unwrap_or_else(|| "/tmp".into())
}

/// The filesystem the application's files are on: the operating system's, a
/// relative path the working directory's.
fn files() -> std::sync::Arc<dyn angzarr_embedded_host::file_system::Fs> {
    use angzarr_embedded_host::{file_system::Os, os};
    let cwd = std::env::current_dir().expect("a working directory");
    std::sync::Arc::new(Os::new(os::host(), &cwd).expect("an absolute working directory"))
}

#[tokio::main]
async fn main() {
    let ctx = Context::new(Timestamp::default());
    let Err(Failed::Rejected(rejection)) = DefaultLedger.post(&Post {}, &ctx) else {
        panic!("post refuses");
    };
    println!("{}", line(&*rejection));
    println!("{rejection}");
    println!("{}", Bug::new("kinds-bug").arg("seen", 2).arg("why", "a b"));
    println!("{}", line(&Unreasoned { reason: Tone::Loud }));
    println!(
        "{}",
        line(&Listed {
            reason: vec![ListedReason::Full]
        })
    );
    println!(
        "{}",
        line(&Elsewhere {
            why: ElsewhereReason::Away
        })
    );
    println!(
        "{}",
        line(&Mislabeled {
            reason: MislabeledCause::Late
        })
    );

    let config = concat!(env!("CARGO_MANIFEST_DIR"), "/angzarr.yaml");
    let app = angzarr_embedded_host::run(
        config,
        socket_dir(),
        files(),
        std::sync::Arc::new(angzarr_embedded_host::TokioSpawn::current()),
        angzarr_embedded_host::TokioTime::new(),
        angzarr_build_kinds_app::register_all,
    )
    .await
    .expect("the app runs");
    // ONE of two: both recorded, the projectors run once for the book;
    // Noted sets the policy off, auditing the same root.
    send(&app, 1, "ledger", Open {}).await;
    println!("generated policy: {}", audit_command(&app, 1).await);
    // MANY: Noted, then Posted, as the handler ordered them.
    send(&app, 2, "ledger", Batch {}).await;
    send(&app, 3, "audit", RunAudit {}).await;
    // Post refuses OVER_LIMIT: the answer is the refusal, its body the
    // typed refusal object (decision 14.95), no status of its own.
    match handle(&app, 4, "ledger", Post {}).await {
        Answer::Refused(rejected) => {
            println!("post refused: {}", rejected.refusal_object().type_url)
        }
        other => panic!("post refuses: {other:?}"),
    }
    drop(app);

    // The policy and the tally swapped for the hand-written ones, by the
    // generated ones' descriptors: the same trigger derives the same
    // command id.
    println!("swapped");
    let app = angzarr_embedded_host::run(
        config,
        socket_dir(),
        files(),
        std::sync::Arc::new(angzarr_embedded_host::TokioSpawn::current()),
        angzarr_embedded_host::TokioTime::new(),
        angzarr_build_kinds_app::register_swapped,
    )
    .await
    .expect("the swapped app runs");
    send(&app, 1, "ledger", Open {}).await;
    println!("hand-written policy: {}", audit_command(&app, 1).await);
}

/// The id of the command recorded first on the audit stream at root `n`,
/// in hex.
async fn audit_command(app: &App, n: u8) -> String {
    let cover = Cover {
        aggregate: "audit".to_string(),
        root: Some(Uuid::from_bytes([n; 16])),
        edition: None,
    };
    let pages = app.events(&cover).await.expect("the stream reads");
    let meta = pages[0].meta.as_ref().expect("an event records its meta");
    let Some(angzarr_embedded::v1::event_meta::Causation::Command(cause)) = &meta.causation else {
        panic!("the event records its command id");
    };
    let id = cause
        .command_id
        .as_ref()
        .expect("a command cause names its command");
    id.value.iter().map(|b| format!("{b:02x}")).collect()
}

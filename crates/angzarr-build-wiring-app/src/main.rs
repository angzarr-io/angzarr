//! The wiring app: `angzarr_embedded_host::run` reads its angzarr.yaml and
//! the host composes three crates' generated `register`s, each aggregate's
//! and the wiring crate's (angzarr is a library: nothing generated calls
//! another crate's). Prints each stream's events, by type, one line per
//! stream the test checks.

use angzarr_build_wiring_app::{
    default_approvals_scheduler_policy, default_scheduler_approvals_policy, default_slot_renewer,
};
use angzarr_build_wiring_approvals_app::domain::RequestApproval;
use angzarr_embedded::markup::DomainMessage;
use angzarr_embedded::v1::{CommandBook, Cover, Uuid, event_page};
use angzarr_embedded::{CommandBookExt, Misconfigured, Registry, pack, type_name};
use angzarr_embedded_host::App;

fn cover(aggregate: &str, n: u8) -> Cover {
    Cover {
        aggregate: aggregate.to_string(),
        root: Some(Uuid::from_bytes([n; 16])),
        edition: None,
    }
}

/// `command` to `aggregate`'s stream at root `n`, the `n`th command of the
/// run; panics if the command, or a step it sets off, fails.
async fn send<C: DomainMessage>(app: &App, n: u8, aggregate: &str, command: C) {
    let book = CommandBook::command(cover(aggregate, n), pack(&command.to_wire()))
        .with_id(Uuid::from_bytes([0xc0 | n; 16]));
    app.handle(book).await.expect("the command is handled");
    app.quiet().await;
}

/// The events of `aggregate`'s stream at root `n`, by type, as one line.
async fn stream(app: &App, aggregate: &str, n: u8) -> String {
    let pages = app
        .events(&cover(aggregate, n))
        .await
        .expect("the stream reads");
    let types: Vec<&str> = pages
        .iter()
        .filter_map(|page| match page.body.as_ref() {
            Some(event_page::Body::Event(any)) => Some(type_name(&any.type_url)),
            _ => None,
        })
        .collect();
    format!("{aggregate} {n}: {}", types.join(" "))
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

/// The three crates' components, each crate's its own.
fn composed(registry: &mut Registry) -> Result<(), Misconfigured> {
    use angzarr_build_wiring_approvals_app::default_approvals::DefaultApprovals;
    use angzarr_build_wiring_scheduler_app::default_scheduler::DefaultScheduler;
    registry
        .with(angzarr_build_wiring_approvals_app::Components {
            approvals: DefaultApprovals::default(),
        })?
        .with(angzarr_build_wiring_scheduler_app::Components {
            scheduler: DefaultScheduler::default(),
        })?
        .with(angzarr_build_wiring_app::Components {
            approvals_scheduler_policy:
                default_approvals_scheduler_policy::DefaultApprovalsSchedulerPolicy,
            scheduler_approvals_policy:
                default_scheduler_approvals_policy::DefaultSchedulerApprovalsPolicy,
            slot_renewer: default_slot_renewer::DefaultSlotRenewer,
        })?;
    Ok(())
}

#[tokio::main]
async fn main() {
    let config = concat!(env!("CARGO_MANIFEST_DIR"), "/angzarr.yaml");
    let app = angzarr_embedded_host::run(
        config,
        socket_dir(),
        files(),
        std::sync::Arc::new(angzarr_embedded_host::TokioSpawn::current()),
        angzarr_embedded_host::TokioTime::new(),
        composed,
    )
    .await
    .expect("the app runs");

    // Both ways: the approval's request schedules its slot, which fires,
    // and the slot fired is recorded on the approval.
    send(&app, 1, "approvals", RequestApproval { slot: 7 }).await;
    println!("{}", stream(&app, "approvals", 1).await);
    println!("{}", stream(&app, "scheduler", 1).await);

    // Slot 0 is refused by the scheduler; the policy's refusal callback
    // records the refusal back on the approval, across the crates.
    send(&app, 2, "approvals", RequestApproval { slot: 0 }).await;
    println!("{}", stream(&app, "approvals", 2).await);
    println!("{}", stream(&app, "scheduler", 2).await);

    // The last slot fires and is recorded, and the reactor renews it at no
    // slot: refused, and recorded back on the approval by its callback.
    send(&app, 3, "approvals", RequestApproval { slot: 9 }).await;
    println!("{}", stream(&app, "approvals", 3).await);
}

//! The inputs a scenario hands the coordinator: commands and facts, as a
//! caller sends them, and the whens that have them handled. Every caller
//! waits for its answer (angzarr-embedded's one mode), so a command "sent
//! through Handle by a caller waiting for the answer" is any command.

use crate::tests::bind::{done, given, when, Binding, Captures as _};
use crate::tests::world::Coordinator;

/// This module's steps, bound.
pub(crate) const STEPS: &[Binding<Coordinator>] = &[
    given(
        r"^an? (\w+) command with expected sequence (\d+)(?:, sent through \w+ by a caller waiting for the answer)?$",
        |w, c| {
            command_expecting(w, c.arg(0), c.arg(1));
            done()
        },
    ),
    given(
        r"^an? (\w+) command (?:with no expected sequence|with no expected sequence and no Handling)(?:, sent through \w+ by a caller waiting for the answer)?$",
        |w, c| {
            command_unhandled(w, c.arg(0));
            done()
        },
    ),
    given(
        r#"^an AddItem command with command_id "([^"]+)" was applied, its ItemAdded event persisted at sequence (\d+)$"#,
        |w, c| Box::pin(async move { applied_with_id(w, c.arg(0), c.arg(1)).await }),
    ),
    given(
        r"^a retry of that AddItem command, with the same command_id and expected sequence (\d+)$",
        |w, c| {
            retry_of_applied(w, c.arg(0));
            done()
        },
    ),
    given(
        r#"^an? (\w+) (fact|command) for the "order" stream(?: with no expected sequence)?, sent through \w+ by a (?:client|caller) waiting for the answer$"#,
        |w, c| {
            input_for_order(w, c.arg(0), c.arg(1));
            done()
        },
    ),
    when(
        r"^the coordinator processes (?:the command|the fact|the input|the reaction|both commands)$",
        |w, _| Box::pin(processes(w)),
    ),
    when(
        r"^the coordinator processes the same command again$",
        |w, _| Box::pin(processes_again(w)),
    ),
    given(r"^the order aggregate declares command (\w+)$", |w, c| {
        declares_command(w, c.arg(0));
        done()
    }),
];

fn command_expecting(w: &mut Coordinator, name: String, expected: u64) {
    let cover = w.order();
    let book = w.command(&cover, &name);
    w.pending
        .push(Coordinator::handled_as(book, Some(expected)).into());
}

fn command_unhandled(w: &mut Coordinator, name: String) {
    let cover = w.order();
    let book = w.command(&cover, &name);
    w.pending.push(book.into());
}

async fn applied_with_id(w: &mut Coordinator, command_id: String, sequence: u64) {
    let cover = w.order();
    let mut book = w.command(&cover, "AddItem");
    if let Some(page) = book.page.as_mut() {
        page.command_id = Some(command_id.parse().expect("a UUID"));
    }
    w.handle(book).await;
    let pages = w.pages(&cover);
    let page = pages.get(sequence as usize).expect("persisted");
    assert!(angzarr_embedded::angzarr_router::page_event(page)
        .is_some_and(|p| p.type_url.ends_with(".ItemAdded")));
}

fn retry_of_applied(w: &mut Coordinator, expected: u64) {
    let book = Coordinator::handled_as(w.last_command(), Some(expected));
    w.pending.push(book.into());
}

fn input_for_order(w: &mut Coordinator, name: String, kind: String) {
    let cover = w.order();
    let book = match kind.as_str() {
        "fact" => w.fact(&cover, &name, "shipment-S1").into(),
        _ => w.command(&cover, &name).into(),
    };
    w.pending.push(book);
}

async fn processes(w: &mut Coordinator) {
    w.handle_pending().await;
}

async fn processes_again(w: &mut Coordinator) {
    let book = w.last_book();
    w.handle(book).await;
}

fn declares_command(w: &mut Coordinator, name: String) {
    w.business("order").sent(&name);
}

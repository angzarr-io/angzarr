//! fact_flow.feature's failures of the aggregate, its store's among them: what
//! its client is answered, and what a person is told.

use angzarr_coordinator::angzarr_coordinator_base::Refusal as _;
use angzarr_embedded::angzarr_ports::faulty::Fault;
use angzarr_embedded::angzarr_ports::{Arg, Cause};
use angzarr_embedded::angzarr_router::error::{map_handler_error, Code, CodedError, HandlerError};
use angzarr_embedded::log::{COMMAND, COMPONENT, ERROR, HANDLER};
use angzarr_embedded::v1::RuntimeCondition;
use angzarr_embedded::{Input, StoreError};

use crate::tests::answer::Answered;
use crate::tests::bind::{done, given, then, when, Binding, Captures as _};
use crate::tests::hosted::SAFETY_NET;
use crate::tests::messages::{marked, message, sends};
use crate::tests::policies::quoted;
use crate::tests::world::Coordinator;

/// This module's steps, bound.
pub(crate) const STEPS: &[Binding<Coordinator>] = &[
    given(
        r"^business logic, given an? (\w+) (?:command|fact), (fails|answers) (.+)$",
        |w, c| {
            w.business("order").sent("AddItem");
            match c.text(2) {
                "with events larger than the store takes" => too_large(w),
                words => fails_with(w, words),
            }
            done()
        },
    ),
    when(r"^a client sends a RecordShipmentDispatch fact$", |w, _| {
        Box::pin(async move {
            let order = w.order();
            let fact = message(w, "a carrier's RecordShipmentDispatch fact", &order, None);
            sends(w, fact).await;
        })
    }),
    then(
        r"^the answer holds nothing of the text of what went wrong$",
        |w, _| {
            let answer = w.answer();
            let Answered::Failed { args, .. } = &answer else {
                panic!("it failed: {answer:?}");
            };
            // Keys, names and numbers: what a person wrote has spaces.
            assert!(args.values().all(|arg| !arg.contains(' ')), "{answer:?}");
            done()
        },
    ),
    then(r#"^an alert is raised, naming "([\w-]+)"$"#, |w, c| {
        let raised = w.logged.of(HANDLER);
        let [alert] = &raised[..] else {
            panic!("one alert: {raised:?}");
        };
        assert_eq!(alert.level.to_string(), "ERROR");
        assert_eq!(alert.field(COMPONENT), Some(c.text(0)));
        assert_eq!(w.alerts().len(), 1, "no other");
        done()
    }),
    then(
        r"^the runtime reports its store writable, and the next command that business logic can decide is accepted$",
        |w, _| {
            Box::pin(async move {
                let conditions = w.started().conditions();
                assert!(!conditions.holds(RuntimeCondition::Unwritable));
                assert!(conditions.statuses().readiness);
                w.business("order").every(|answer| answer.refuse = None);
                let order = w.order();
                let next = message(w, "a client's AddItem command", &order, None);
                sends(w, next).await;
                assert_eq!(w.answer().delivery(), Some("APPLIED"), "{:?}", w.answer());
            })
        },
    ),
    given(
        r#"^the store of the "order" aggregate fails with an error of another library whose text is longer than an answer may carry$"#,
        |w, _| {
            w.business("order").sent("AddItem");
            let text = Arg::Str(library_text());
            let failed = Cause::new("x-library", [("ext_err_txt", text)]);
            let failed = StoreError::transient(failed);
            let store = &w.started().store;
            store.refuse_writes(Some(failed));
            done()
        },
    ),
    when(
        r#"^an AddItem command for order "([\w-]+)" is sent over <command path>, awaiting the decision$"#,
        |w, c| {
            w.holds_for("command path", "gRPC");
            sends_over_grpc(w, c.text(0));
            done()
        },
    ),
    then(
        r"^the caller is answered with the status and the reason that failure always has, every arg named, the library's text shortened$",
        |w, _| {
            let told = w.said.told.clone().expect("the call failed");
            assert_eq!(told.status(), Some(Code::Unavailable), "{told:?}");
            let reason = "ANGZARR_REASON_STORE_UNAVAILABLE";
            assert_eq!(told.reason(), Some(reason), "{told:?}");
            // As the same failure with a short text is answered, but for it.
            let short = Cause::new("x-library", [("ext_err_txt", Arg::Str("short".into()))]);
            let short = StoreError::transient(short).coded();
            let Answered::Failed { args, .. } = &told else {
                panic!("it failed: {told:?}");
            };
            let names: Vec<_> = args.keys().collect();
            assert_eq!(names, short.args.keys().collect::<Vec<_>>());
            for (name, value) in &short.args {
                if value != "short" {
                    assert_eq!(told.arg(name), Some(value.as_str()));
                    continue;
                }
                let text = told.arg(name).expect("the text");
                let kept = text.strip_suffix("[...]").expect("it is shortened");
                assert!(!kept.is_empty() && library_text().starts_with(kept));
            }
            done()
        },
    ),
    then(r"^the coordinator's log holds that text whole$", |w, _| {
        let whole = library_text();
        let lines = w.logged.of(COMMAND);
        let errors = lines.iter().filter_map(|line| line.field(ERROR));
        let held = errors.filter(|error| error.contains(&whole)).count();
        assert_eq!(held, 1, "of {} lines", lines.len());
        done()
    }),
];

/// What a library says of its error, longer than an answer may carry.
fn library_text() -> String {
    "the library could not write, for a long reason; ".repeat(1000)
}

/// The order's business logic, on every message, `fails` so: as its router
/// answers what a handler returns.
fn fails_with(w: &mut Coordinator, fails: &str) {
    let said = quoted(fails).concat();
    let args = [(name_before(fails), said.clone())];
    let own = |code| CodedError::new(code, "ITEM_REJECTED", args.clone());
    let failure = match fails.split('"').next().unwrap_or_default() {
        "with an error it gave no code, " => HandlerError::Other(said),
        "with its own code LEDGER_OFFLINE and arg ledger " => {
            HandlerError::Coded(CodedError::bug("LEDGER_OFFLINE", args))
        }
        "INVALID_ARGUMENT with its own code ITEM_REJECTED and arg item " => {
            HandlerError::Coded(own(Code::InvalidArgument))
        }
        "ABORTED with its own code ITEM_REJECTED and arg item " => {
            HandlerError::Coded(own(Code::Aborted))
        }
        other => panic!("how it fails: {other}"),
    };
    let refuse = Some(map_handler_error(failure).into());
    w.business("order").every(|answer| answer.refuse = refuse);
}

/// The word before the first quoted one of `words`.
fn name_before(words: &str) -> String {
    let before = words.split('"').next().unwrap_or_default();
    before
        .split(' ')
        .rev()
        .nth(1)
        .unwrap_or_default()
        .to_string()
}

/// The store takes the next write for larger than one may be, without its
/// snapshot too: a third fault, or one left over, would fail a later step.
fn too_large(w: &mut Coordinator) {
    let refused = StoreError::TooLarge {
        cause: Cause::new("x-too-large", []),
    };
    w.started()
        .store
        .fail([refused.clone(), refused].map(Fault::Error));
}

/// A client of the App sends order `order` an AddItem command over gRPC.
fn sends_over_grpc(w: &mut Coordinator, order: &str) {
    let cover = w.cover("order", order);
    let input = message(w, "a client's AddItem command", &cover, None);
    marked(w, &input);
    let Input::Command(book) = input else {
        panic!("a command, not {input:?}");
    };
    let client = w.client("order", "AddItem");
    let call = client.sends(w.hosted().running(), book, SAFETY_NET);
    let answer = w.hosted().running().block_on("the call", call);
    let failed = answer.expect("the call ends").expect_err("it fails");
    w.said.told = Some(Answered::of_status(&failed));
}

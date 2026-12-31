//! What a generated handler does with an event that its proto does not name:
//! the delete and the end of a stream it follows reach functions of its
//! interface, which fail as unimplemented until their author writes them, and
//! any other event is answered with nothing to do. And what a policy sends
//! besides an aggregate's own inputs: a fact that any aggregate may take, and
//! a delete.

use crate::common;

use angzarr_codegen::{
    CodegenError, ProtoInput, PythonApp, ScaffoldFile, UseError, adapters_with, markup_domain_with,
    scaffold_python,
};
use common::*;

use test_dir::TestDir;

const FILES: &[&str] = &["handled/notes/v1/notes.proto", "handled/v1/handled.proto"];
const DOMAIN: &[(&str, &str)] = &[
    ("handled.v1", "crate::domain"),
    ("handled.notes.v1", "crate::domain::notes"),
];
const WIRE: &[(&str, &str)] = &[
    ("handled.v1", "crate::wire"),
    ("handled.notes.v1", "crate::wire::notes"),
];

/// `package`'s domain layer, without spacing.
fn layer(package: &str) -> String {
    let layers = markup_domain_with(&descriptors(FILES), FILES, WIRE, DOMAIN).unwrap();
    let found = layers.into_iter().find(|layer| layer.package == package);
    found.expect(package).source.split_whitespace().collect()
}

fn adapters() -> String {
    let source = adapters_with(&descriptors(FILES), FILES, &[], DOMAIN).unwrap();
    source.split_whitespace().collect()
}

fn python(component: &str) -> Result<Vec<ScaffoldFile>, CodegenError> {
    let app = PythonApp {
        aggregate: component.to_string(),
        protos: ProtoInput::Includes,
        program_version: "0.1.0".to_string(),
    };
    scaffold_python(&descriptors(FILES), &FILES[1..], &app)
}

fn ending<'a>(files: &'a [ScaffoldFile], suffix: &str) -> &'a str {
    let found = files.iter().find(|file| file.path.ends_with(suffix));
    &found.expect(suffix).source
}

/// A handler whose author wrote no answer to a delete must not pass over it:
/// what it made of the stream would stay. The function is there with a default
/// that fails UNIMPLEMENTED, so the delete leaves a dead letter.
#[test]
fn a_rust_handlers_delete_and_end_fail_as_unwritten_until_written() {
    let domain = layer("handled.v1");
    for expected in [
        "fnstream_deleted(&self,ctx:&PolicyContext)->Result<Outputs<OrderJournalPolicySends>,Bug>\
         {let_=ctx;Err(Bug::unwritten(\"io.angzarr.v1.StreamDeleted\"))}",
        "fnstream_ended(&self,ctx:&PolicyContext)->Result<Outputs<OrderJournalPolicySends>,Bug>\
         {let_=ctx;Err(Bug::unwritten(\"io.angzarr.v1.StreamEnded\"))}",
    ] {
        assert!(domain.contains(expected), "{expected}:\n{domain}");
    }
    // The two policies' and the projector's; the aggregates have none.
    let default = "Err(Bug::unwritten(\"io.angzarr.v1.StreamDeleted\"))";
    assert_eq!(domain.matches(default).count(), 3, "{domain}");
    let unimplemented =
        "ifbug.unwritten{return::angzarr_embedded::markup::Bug::unimplemented(bug.key,args);}";
    assert!(domain.contains(unimplemented), "{domain}");
}

/// The adapter hands the delete and the end to those functions, and answers
/// every event left, one its proto does not name (OrderPriced), with nothing
/// to do: a handler that failed on it would dead-letter another author's event.
#[test]
fn a_rust_adapter_answers_an_unnamed_event_with_nothing_to_do() {
    let adapters = adapters();
    assert!(!adapters.contains("event.read::<OrderPriced>()"));
    for expected in [
        // The policy's, after its last arm; then the projector's.
        "Some(\"io.angzarr.v1.StreamEnded\"){return::angzarr_embedded::markup::policy_answer(\
         Self::stream_ended(self,ctx).map_err(::angzarr_embedded::markup::Bug::from),);}\
         ::core::result::Result::Ok(::core::option::Option::None)}",
        "Some(\"io.angzarr.v1.StreamEnded\"){return::core::option::Option::Some(\
         ::angzarr_embedded::markup::projecting(asyncmove{Self::stream_ended(self,ctx).await}),);}\
         ::core::option::Option::None}",
        "Some(\"io.angzarr.v1.StreamDeleted\"){return::angzarr_embedded::markup::policy_answer(\
         Self::stream_deleted(self,ctx)",
    ] {
        assert!(adapters.contains(expected), "{expected}:\n{adapters}");
    }
}

/// The Python logic's delete and end raise `NotImplementedError` until they
/// are written, naming the event, and are not abstract: a class without them
/// still instantiates. The author's first file asks about both, and what is below the
/// one line to delete does nothing (ruling 628).
#[test]
fn a_python_handlers_delete_and_end_fail_as_unwritten_until_written() {
    let policy = python("policy-order-opening").unwrap();
    let logic = ending(&policy, "_gen/logic.py");
    let script = "\
class Written(logic.OrderOpeningPolicy):
    def order_placed(self, event, source, ctx):
        return []
for answer, event in (
    (Written().stream_deleted, 'io.angzarr.v1.StreamDeleted'),
    (Written().stream_ended, 'io.angzarr.v1.StreamEnded'),
):
    try:
        answer(b'', None)
    except NotImplementedError as unwritten:
        assert unwritten.args == (event,), unwritten.args
    else:
        raise AssertionError(event)
";
    run_logic(ending(&policy, "_gen/domain.py"), logic, script);
    let implementation = ending(&policy, "default_order_opening_policy.py");
    // A policy only translates and keeps nothing: it is told of no copies to erase.
    assert!(!implementation.contains("Copies"), "{implementation}");
    let answers = "        \
                   raise NotImplementedError(\"Nothing to do on a delete? Delete this line.\")\n        \
                   return []\n";
    assert!(implementation.contains(answers), "{implementation}");
    let settled = (implementation.lines())
        .filter(|line| !line.contains("Delete this line."))
        .collect::<Vec<_>>()
        .join("\n");
    for left in ["def stream_deleted(", "def stream_ended("] {
        let body = &settled[settled.find(left).unwrap()..];
        assert!(body.contains("        return []"), "{settled}");
    }
    let dispatch = ending(&policy, "order_opening_policy_angzarr.py");
    let board = python("projector-order-board").unwrap();
    let projector = ending(&board, "order_board_angzarr.py");
    for (dispatch, expected) in [
        (
            dispatch,
            "dispatch.on_event(\"order\", \"io.angzarr.v1.StreamDeleted\", _on_stream_deleted)",
        ),
        (
            dispatch,
            "dispatch.on_event(\"order\", \"io.angzarr.v1.StreamEnded\", _on_stream_ended)",
        ),
        (
            projector,
            "dispatch.on_event(\"io.angzarr.v1.StreamDeleted\", _on_stream_deleted)",
        ),
        (
            projector,
            "dispatch.on_event(\"io.angzarr.v1.StreamEnded\", _on_stream_ended)",
        ),
    ] {
        assert!(dispatch.contains(expected), "{expected}:\n{dispatch}");
    }
}

/// A fact that any aggregate may take names no aggregate, so its sender must
/// (`send_to_any`): it is a `SharedFact`, never a `Sendable` of the aggregate
/// that happens to take it here. What it records is the one event that this
/// aggregate declares for it, since another taker records other events.
#[test]
fn a_shared_fact_is_its_senders_to_address() {
    let notes = layer("handled.notes.v1");
    let shared = "impl::angzarr_embedded::markup::SharedFactforRecordNote{}";
    assert!(notes.contains(shared), "{notes}");
    let domain = layer("handled.v1");
    for expected in [
        "impl::angzarr_embedded::markup::Sends<crate::domain::notes::RecordNote>\
         forOrderJournalPolicySends{}",
        "pubenumJournalRecordNoteEmits{NoteRecorded(NoteRecorded),Each(",
    ] {
        assert!(domain.contains(expected), "{expected}:\n{domain}");
    }
    let sendable = "Sendablefor";
    assert_eq!(notes.matches(sendable).count(), 0, "{notes}");
    assert!(!domain.contains("SendableforRecordNote"), "{domain}");
}

/// A policy that lists the delete may delete a stream, and no other may:
/// `Outputs::delete` is bound by this marker.
#[test]
fn a_policy_deletes_only_when_its_sends_lists_the_delete() {
    let domain = layer("handled.v1");
    let deletes = "markup::Sends<::angzarr_embedded::v1::DeleteStreamRequest>for";
    assert!(
        domain.contains(&format!("{deletes}OrderJournalPolicySends")),
        "{domain}"
    );
    let shop = &["shop/v1/shop.proto"];
    let layers = markup_domain_with(&descriptors(shop), shop, &[("shop.v1", "crate::wire")], &[]);
    let none: String = layers.unwrap()[0].source.split_whitespace().collect();
    assert!(!none.contains("DeleteStreamRequest"), "{none}");
}

/// The Python client has no output that names an aggregate, which a fact that
/// any may take and a delete need: a policy that sends either is refused when
/// it is generated, not when it first returns one.
#[test]
fn a_python_policy_sending_what_the_client_cannot_carry_is_refused() {
    let refused = python("policy-order-journal").unwrap_err();
    let first = UseError::PythonUnsendable {
        component: "handled.v1.OrderJournalPolicy".to_string(),
        sends: "handled.notes.v1.RecordNote".to_string(),
    };
    assert_eq!(refused, CodegenError::Use(first));
}

/// Runs `script` over the generated `domain.py` and `logic.py`, the latter as
/// `logic`; it must succeed.
fn run_logic(domain: &str, logic: &str, script: &str) {
    let dir = TestDir::new(concat!(env!("CARGO_PKG_NAME"), "-handled"));
    for package in ["angzarr_client", "handler"] {
        common::create_dir_all(dir.join(package)).unwrap();
        common::write(dir.join(package).join("__init__.py"), "").unwrap();
    }
    let router = "class Bug(Exception): ...\nclass PageContext: ...\n";
    common::write(dir.join("angzarr_client/router.py"), router).unwrap();
    common::write(dir.join("handler/domain.py"), domain).unwrap();
    common::write(dir.join("handler/logic.py"), logic).unwrap();
    let check = dir.join("check.py");
    let path = dir.display().to_string();
    let source = format!("import sys\nsys.path.insert(0, {path:?})\nfrom handler import logic\n");
    common::write(&check, source + script).unwrap();
    let ran = std::process::Command::new("python3")
        .arg("-I")
        .arg(&check)
        .output()
        .expect("python3 on PATH");
    let errors = String::from_utf8_lossy(&ran.stderr);
    assert!(ran.status.success(), "{errors}");
}

use angzarr_proto::v1::{CommandBook, ReferenceBook};

use super::*;
use crate::support::{command, fact, uuid, COMMAND, FACT};

fn allowlist() -> Allowlist {
    Allowlist::none()
        .send(BodyKind::Fact, FACT)
        .send(BodyKind::Command, COMMAND)
        .read(ReadOp::Events)
}

#[test]
fn an_allowlist_is_closed_by_default() {
    let none = Allowlist::none();
    assert_eq!(none, Allowlist::default());
    assert_eq!(
        none.permits_fact(&fact("d", 1, FACT, 1)),
        Err(Denied::BodyKindNotAllowed { kind: "fact" })
    );
    assert_eq!(
        none.permits(&command("d", 1, COMMAND, 1)),
        Err(Denied::BodyKindNotAllowed { kind: "command" })
    );
    for op in [
        ReadOp::Events,
        ReadOp::Correlated,
        ReadOp::ListStreams,
        ReadOp::Subscribe,
    ] {
        assert_eq!(
            none.permits_read(op),
            Err(Denied::SelectionNotAllowed {
                operation: op.as_str()
            })
        );
    }
}

/// A listed (kind, type) is permitted; an unlisted type of a listed kind is
/// the type's refusal; a kind with nothing listed is the kind's.
#[test]
fn a_listed_body_is_permitted_and_nothing_else_is() {
    let list = allowlist();
    assert_eq!(list.permits_fact(&fact("d", 1, FACT, 1)), Ok(()));
    assert_eq!(list.permits(&command("d", 1, COMMAND, 1)), Ok(()));
    let type_not = |url: &str| {
        Err(Denied::TypeNotAllowed {
            type_url: url.to_string(),
        })
    };
    // The command's URL as a fact, and the fact's as a command.
    assert_eq!(
        list.permits_fact(&fact("d", 1, COMMAND, 1)),
        type_not(COMMAND)
    );
    assert_eq!(list.permits(&command("d", 1, FACT, 1)), type_not(FACT));
    // Exact: no case folding, no prefix, no suffix, no scheme, no padding.
    for url in [
        "type.example/joined",
        "type.example/Joine",
        "type.example/Joinedd",
        "type.example/Joined ",
        " type.example/Joined",
        "Joined",
        "type.googleapis.com/type.example/Joined",
        "type.example/*",
        "*",
        "",
    ] {
        assert_eq!(list.permits_fact(&fact("d", 1, url, 1)), type_not(url));
    }
}

#[test]
fn a_kind_with_nothing_listed_is_the_kinds_refusal() {
    let facts = Allowlist::none().send(BodyKind::Fact, FACT);
    assert_eq!(
        facts.permits(&command("d", 1, COMMAND, 1)),
        Err(Denied::BodyKindNotAllowed { kind: "command" })
    );
    let commands = Allowlist::none().send(BodyKind::Command, COMMAND);
    assert_eq!(
        commands.permits_fact(&fact("d", 1, FACT, 1)),
        Err(Denied::BodyKindNotAllowed { kind: "fact" })
    );
}

/// An empty type URL is never allowed, even where the list holds one.
#[test]
fn an_empty_type_url_is_never_allowed() {
    let list = Allowlist::none().send(BodyKind::Fact, "");
    assert_eq!(
        list.permits_fact(&fact("d", 1, "", 1)),
        Err(Denied::TypeNotAllowed {
            type_url: String::new()
        })
    );
    // And a page with no payload, or no page at all, has the empty URL.
    let mut no_payload = fact("d", 1, FACT, 1);
    no_payload.page.as_mut().unwrap().payload = None;
    let empty = Err(Denied::TypeNotAllowed {
        type_url: String::new(),
    });
    assert_eq!(allowlist().permits_fact(&no_payload), empty);
    assert_eq!(allowlist().permits_fact(&ReferenceBook::default()), empty);
    let mut no_command_payload = command("d", 1, COMMAND, 1);
    no_command_payload.page.as_mut().unwrap().payload = None;
    assert_eq!(allowlist().permits(&no_command_payload), empty);
    assert_eq!(allowlist().permits(&CommandBook::default()), empty);
}

/// An administration is permitted only when listed, and lists nothing else.
#[test]
fn an_admin_op_is_permitted_only_when_listed() {
    let denied = Err(Denied::AdminNotAllowed {
        operation: "end_edition",
    });
    assert_eq!(allowlist().permits_admin(AdminOp::EndEdition), denied);
    let admin = Allowlist::none().admin(AdminOp::EndEdition);
    assert_eq!(admin.permits_admin(AdminOp::EndEdition), Ok(()));
    assert_eq!(
        admin.permits(&command("d", 1, COMMAND, 1)),
        Err(Denied::BodyKindNotAllowed { kind: "command" })
    );
    assert!(admin.permits_read(ReadOp::Events).is_err());
}

#[test]
fn a_read_op_is_permitted_only_when_listed() {
    let list = allowlist();
    assert_eq!(list.permits_read(ReadOp::Events), Ok(()));
    for op in [ReadOp::Correlated, ReadOp::ListStreams, ReadOp::Subscribe] {
        assert_eq!(
            list.permits_read(op),
            Err(Denied::SelectionNotAllowed {
                operation: op.as_str()
            })
        );
    }
    let all = list
        .read(ReadOp::Correlated)
        .read(ReadOp::ListStreams)
        .read(ReadOp::Subscribe);
    for op in [
        ReadOp::Events,
        ReadOp::Correlated,
        ReadOp::ListStreams,
        ReadOp::Subscribe,
    ] {
        assert_eq!(all.permits_read(op), Ok(()));
    }
}

/// Only the platform's own `Trusted` mints an open allowlist, and it opens
/// everything, a payloadless request included (the endpoint's check refuses
/// it).
#[test]
fn an_unrestricted_allowlist_permits_everything() {
    let open = Allowlist::unrestricted();
    assert_eq!(open.permits(&command("d", 1, "any/Type", 1)), Ok(()));
    assert_eq!(open.permits_fact(&fact("d", 1, "", 1)), Ok(()));
    assert_eq!(open.permits(&CommandBook::default()), Ok(()));
    assert_eq!(open.permits_fact(&ReferenceBook::default()), Ok(()));
    assert_eq!(open.permits_admin(AdminOp::EndEdition), Ok(()));
    assert_eq!(open.permits_read(ReadOp::Subscribe), Ok(()));
    assert_ne!(open, Allowlist::none());
    let _ = uuid(1);
}

#[test]
fn body_kinds_and_read_ops_have_arg_names() {
    assert_eq!(BodyKind::Command.as_str(), "command");
    assert_eq!(BodyKind::Fact.as_str(), "fact");
    assert_eq!(ReadOp::Events.as_str(), "events");
    assert_eq!(ReadOp::Correlated.as_str(), "correlated");
    assert_eq!(ReadOp::ListStreams.as_str(), "list_streams");
    assert_eq!(ReadOp::Subscribe.as_str(), "subscribe");
    assert_eq!(AdminOp::EndEdition.as_str(), "end_edition");
}

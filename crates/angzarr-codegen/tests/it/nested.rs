//! An event or a refusal declared in the message that names it: the domain
//! layer gives it its enclosing messages' names too (`HoldFundsHeld`), and
//! everything generated beside the layer must name it so, or the generated
//! code does not build.

use crate::common;

use std::collections::BTreeSet;

use angzarr_codegen::{
    ProtoInput, PythonApp, adapters, markup_domain, register, scaffold, scaffold_python,
};
use common::*;

const FILES: &[&str] = &["nested/v1/nested.proto"];

/// The nested messages, each with the message it is declared in.
const NESTED: [(&str, &str); 6] = [
    ("HoldFunds", "Held"),
    ("HoldFunds", "Short"),
    ("TakeFunds", "Taken"),
    ("TakeFunds", "Empty"),
    ("TakeFunds", "Locked"),
    ("RecordCount", "Counted"),
];

/// Every name in `source` once the wire's own for each nested message, its
/// path (`hold_funds::Held`) and its full proto name, are left out.
fn names(source: &str) -> BTreeSet<String> {
    let mut source = source.to_string();
    for (outer, inner) in NESTED {
        for module in ["hold_funds", "take_funds", "record_count"] {
            source = source.replace(&format!("{module}::{inner}"), "");
        }
        for wire in [".", "_pb2."] {
            source = source.replace(&format!("{wire}{outer}.{inner}"), "");
        }
    }
    (source.split(|c: char| !c.is_alphanumeric() && c != '_'))
        .map(str::to_string)
        .collect()
}

/// `source`, of `what`, names no nested message by its own name alone, which
/// no layer declares.
fn names_none_bare(what: &str, source: &str) -> BTreeSet<String> {
    let names = names(source);
    for (_, inner) in NESTED {
        assert!(!names.contains(inner), "{what} names {inner}:\n{source}");
    }
    names
}

#[test]
fn rust_names_a_nested_event_and_refusal_as_the_layer_declares_them() {
    let set = descriptors(FILES);
    let wire = &[("nested.v1", "crate::wire")];
    let domain = markup_domain(&set, FILES, wire).unwrap().remove(0).source;
    let declared = names_none_bare("the domain layer", &domain);
    for (outer, inner) in NESTED {
        assert!(
            declared.contains(&format!("{outer}{inner}")),
            "{outer}{inner}"
        );
    }
    names_none_bare("the adapters", &adapters(&set, FILES, &[]).unwrap());
    names_none_bare("register", &register(&set, FILES, &[], "0.1.0").unwrap());
    for file in scaffold(&set, FILES).unwrap() {
        names_none_bare(&file.path, &file.source);
    }
}

#[test]
fn python_names_a_nested_event_and_refusal_as_the_layer_declares_them() {
    for component in ["vault", "policy-vault", "projector-vault-board"] {
        let app = PythonApp {
            aggregate: component.to_string(),
            protos: ProtoInput::Directory("proto".to_string()),
            rules_version: "0.1.0".to_string(),
        };
        for file in scaffold_python(&descriptors(FILES), FILES, &app).unwrap() {
            if file.path.ends_with(".py") {
                names_none_bare(&file.path, &file.source);
            }
        }
    }
}

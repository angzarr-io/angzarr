//! What is this schema's own: each of its keys has a variable, the page lists them all,
//! and the components of the program stand in for a list that the file has not.

use std::collections::BTreeMap;
use std::ffi::OsString;

use super::*;
use crate::{ComponentConfig, Expose, StoreConfig};

fn variables(given: &[(&str, &str)]) -> BTreeMap<OsString, OsString> {
    let owned = given.iter().map(|(name, held)| (name.into(), held.into()));
    owned.collect()
}

fn read(
    text: &str,
    given: &[(&str, &str)],
    here: &InProgram,
) -> Result<(HostConfig, Taken), Unread> {
    HostConfig::from_yaml_and(text, "angzarr.yaml", &variables(given), here)
}

/// The settings as the page lists them.
fn table() -> String {
    let head = "| In the file | Its variable | Takes |\n|---|---|---|\n".to_string();
    let all = settings().expect("each has a variable");
    all.listed().iter().fold(head, |table, setting| {
        let (key, variable) = (&setting.key, &setting.variable);
        let (more, takes) = match setting.takes.as_str() {
            _ if key.ends_with(".env") => ("_<KEY>", "text, for the variable `<KEY>`".to_string()),
            "integer-from-0" => ("", "a whole number".to_string()),
            words if words.contains(',') => ("", format!("`{}`", words.replace(',', "`, `"))),
            "number" => ("", "a number".to_string()),
            "list" => ("", "a list".to_string()),
            "text" => ("", "text".to_string()),
            "date-and-time" => {
                let such = "a date and time with its zone, as `2027-01-01T00:00:00Z`";
                ("", such.to_string())
            }
            other => panic!("the page has no words for {other}"),
        };
        format!("{table}| `{key}` | `{variable}{more}` | {takes} |\n")
    })
}

/// Why: the page is where an operator looks a variable up. A key that is added to the
/// schema must be there at once, by its variable, and one that no variable can name
/// must not be added at all: `settings` panics then.
#[test]
fn the_page_lists_the_variable_of_every_setting() {
    let page = include_str!("../../../docs/embedded/configuration.md");
    let (_, listed) = page
        .split_once("holds it to that. -->\n")
        .expect("the table");
    assert_eq!(
        listed.trim(),
        table().trim(),
        "write this table:\n{}",
        table()
    );
}

/// Why: these names are the owner's ruling (767), whatever the mapping is made of.
#[test]
fn the_names_are_those_that_were_ruled() {
    let listed = settings().expect("each has a variable").listed();
    for (key, variable) in [
        ("retry.max_retries", "ANGZARR_RETRY_MAX_RETRIES"),
        ("store.snapshots.every", "ANGZARR_STORE_SNAPSHOTS_EVERY"),
        ("components.<name>.dir", "ANGZARR_COMPONENTS_<NAME>_DIR"),
        (super::OF_AGGREGATE, super::OF_AGGREGATE_VARIABLE),
    ] {
        let named = listed.iter().find(|s| s.key == key).expect(key);
        assert_eq!(named.variable, variable);
    }
}

/// Why: an application in Rust alone has no file, and must still be able to open one of
/// its aggregates to the network, or to set how often it is snapshotted, by a variable.
#[test]
fn the_programs_own_components_are_listed_where_the_file_lists_none() {
    let here = InProgram {
        components: vec!["gift-card".to_string(), "policy-card".to_string()],
        aggregates: Some(vec!["card".to_string()]),
    };
    let given = [
        ("ANGZARR_COMPONENTS_GIFT_CARD_EXPOSE", "ip"),
        ("ANGZARR_STORE_SNAPSHOTS_AGGREGATE_CARD_EVERY", "7"),
    ];
    for text in ["", "components: {}\n", "components:\n"] {
        assert!(!HostConfig::lists_components(text));
        let (config, taken) = read(text, &given, &here).expect("read");
        let entry = |name: &str, expose| {
            let entry = ComponentConfig {
                expose,
                ..ComponentConfig::default()
            };
            (name.to_string(), entry)
        };
        assert_eq!(
            config.components,
            [
                entry("gift-card", Some(Expose::Ip)),
                entry("policy-card", None)
            ]
        );
        assert_eq!(config.store.snapshots.aggregate["card"].every.get(), 7);
        assert_eq!(taken.unknown(), [""; 0]);
    }
}

/// Why: a file that lists its components says which there are; one of the program's that
/// it forgot must still be missed, as without variables.
#[test]
fn a_file_that_lists_components_is_not_added_to() {
    let here = InProgram {
        components: vec!["till".to_string()],
        aggregates: None,
    };
    let text = "schema_version: 7\ncomponents: {cart: {}}\n";
    assert!(HostConfig::lists_components(text));
    let (config, _) = read(text, &[], &here).expect("read");
    assert_eq!(config.components.len(), 1);
    assert_eq!(config.components[0].0, "cart");
}

/// Why: with nothing given, an application is what the defaults say, and a wrong file is
/// still told as the file's fault, with its key.
#[test]
fn without_variables_the_file_and_the_defaults_are_what_they_are() {
    let (config, taken) = read("", &[], &InProgram::default()).expect("read");
    assert_eq!(config, HostConfig::default());
    assert_eq!(config.store, StoreConfig::default());
    assert_eq!(taken.set().count(), 0);
    for text in ["retry:\n  retries: 1\n", "schema_version: 99\n", "a: [\n"] {
        let refused = read(text, &[], &InProgram::default()).expect_err(text);
        let alone = HostConfig::from_yaml(text, "angzarr.yaml").expect_err(text);
        assert_eq!(refused, Unread::File(alone));
    }
}

/// Why: a warning that is always there is read by nobody: angzarr's own variables are no
/// slip. One that only begins like them is.
#[test]
fn angzarrs_other_variables_are_not_strange() {
    let given = [
        ("ANGZARR_COORDINATOR_ADDRESS_GIFT_CARD", "x"),
        ("ANGZARR_LOG", "x"),
        ("ANGZARR_LOGS", "x"),
        ("ANGZARR_SOCKET", "x"),
        ("ANGZARR_STORE_FILE", "x"),
    ];
    let (_, taken) = read("", &given, &InProgram::default()).expect("read");
    assert_eq!(
        strange(&taken, &InProgram::default()),
        ["ANGZARR_LOGS", "ANGZARR_STORE_FILE"]
    );
}

/// Why: a component need not have its aggregate's name, and the setting is the aggregate's.
/// Before the aggregates are known no such variable may be called unknown or be refused for
/// what it holds, since it may be nobody's; once they are, one of none of them does nothing,
/// and that must be told, also where the file has the wrong name too.
#[test]
fn an_aggregates_variable_goes_by_the_aggregates_name() {
    let of = |name: &str| format!("ANGZARR_STORE_SNAPSHOTS_AGGREGATE_{name}_EVERY");
    let (right, wrong) = (of("GIFT_CARD"), of("AGG_GIFT_CARD"));
    let given = [(right.as_str(), "7"), (wrong.as_str(), "8")];
    let listed = "components: {agg-gift-card: {}}\n";
    let own =
        "store: {snapshots: {aggregate: {gift-card: {every: 9}, agg-gift-card: {every: 9}}}}\n";
    for (text, in_file) in [
        (listed.to_string(), false),
        (format!("{listed}{own}"), true),
    ] {
        let before = InProgram::default();
        let (_, taken) = read(&text, &given, &before).expect("read");
        assert_eq!(strange(&taken, &before), [""; 0]);
        assert_eq!(
            undecided(&taken, &before).len(),
            if in_file { 0 } else { 2 }
        );
        let zero = [(right.as_str(), "0")];
        let refused = read(&text, &zero, &before);
        assert_eq!(refused.is_err(), in_file, "the file has it: {refused:?}");

        let after = InProgram {
            aggregates: Some(vec!["gift-card".to_string()]),
            ..before
        };
        let (config, taken) = read(&text, &given, &after).expect("read");
        assert_eq!(config.store.snapshots.aggregate["gift-card"].every.get(), 7);
        assert_eq!(strange(&taken, &after), [wrong.as_str()]);
        assert_eq!(undecided(&taken, &after), [""; 0]);
        let refused = read(&text, &zero, &after);
        assert!(matches!(refused, Err(Unread::Variable(_))), "{refused:?}");
    }
}

/// Why: whoever writes a port without an address, as many a program takes it, is told what
/// the variable takes, and what he wrote stands in no log.
#[test]
fn a_variable_that_holds_no_address_is_told_what_it_takes() {
    let given = [("ANGZARR_LISTEN", "50051")];
    let refused = read("", &given, &InProgram::default()).expect_err("no address");
    let Unread::Variable(refused) = refused else {
        panic!("{refused:?}");
    };
    let told = refused.to_string();
    assert!(told.contains("address-and-port"), "{told}");
    assert!(!told.contains("50051"), "{told}");
}

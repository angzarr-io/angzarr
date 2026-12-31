//! What a document's type alone decides: the name of each setting's variable, and what
//! becomes of the variables that are set.

use std::collections::BTreeMap;
use std::ffi::OsString;
use std::num::NonZeroU32;

use coded_diagnostic::Diagnostic as _;
use serde::Deserialize;

use super::{Listed, Settings, Taken, VariableError, VariableProblem};
use crate::decode::Range;
use crate::{from_value, parse, Value};

#[derive(Debug, Default, PartialEq, Deserialize)]
#[serde(default, deny_unknown_fields)]
struct Shop {
    components: BTreeMap<String, Component>,
    store: Store,
    in_memory: bool,
}

#[derive(Debug, Default, PartialEq, Deserialize)]
#[serde(default, deny_unknown_fields)]
struct Store {
    path: Option<String>,
    every: Option<NonZeroU32>,
    each: BTreeMap<String, Each>,
    share: Share,
}

/// A number with a range of its own.
#[derive(Debug, Default, PartialEq)]
struct Share(f64);

impl<'de> Deserialize<'de> for Share {
    fn deserialize<D: serde::Deserializer<'de>>(from: D) -> Result<Share, D::Error> {
        use serde::de::{Error as _, Unexpected};
        let share = f64::deserialize(from)?;
        let range = Range {
            from: 0.0,
            to: Some(1.0),
        };
        match (0.0..=1.0).contains(&share) {
            true => Ok(Share(share)),
            false => Err(D::Error::invalid_value(Unexpected::Float(share), &range)),
        }
    }
}

#[derive(Debug, PartialEq, Deserialize)]
struct Each {
    every: u32,
}

#[derive(Debug, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
struct Component {
    #[serde(default)]
    kind: Kind,
    #[serde(default)]
    launch: Vec<String>,
    #[serde(default)]
    env: BTreeMap<String, String>,
}

#[derive(Debug, Default, PartialEq, Deserialize)]
#[serde(rename_all = "snake_case")]
enum Kind {
    #[default]
    Aggregate,
    Policy,
}

fn settings() -> Settings {
    Settings::of::<Shop>("SHOP").expect("each has a name")
}

/// `document` with `variables` over it, decoded; or the refusal of one.
fn shop(document: &str, variables: &[(&str, &str)]) -> Result<(Shop, Taken), VariableError> {
    let mut document = parse(document).expect("YAML");
    if document == Value::Null {
        document = Value::Map(Vec::new());
    }
    let variables = variables
        .iter()
        .map(|(name, held)| (OsString::from(name), OsString::from(held)))
        .collect();
    let taken = settings().over(
        &mut document,
        &variables,
        ("store.each", &["table".to_string()]),
    )?;
    match from_value::<Shop>(&document) {
        Ok(shop) => Ok((shop, taken)),
        Err(error) => Err(taken.refused(&error).expect("a variable's")),
    }
}

/// Why: this is the whole mapping, and it is made from the type alone: a key that is
/// added to it must be here with no other edit.
#[test]
fn each_key_of_the_type_has_a_variable() {
    let listed: Vec<_> = settings()
        .listed()
        .into_iter()
        .map(
            |Listed {
                 key,
                 variable,
                 takes,
             }| format!("{key} {variable} {takes}"),
        )
        .collect();
    assert_eq!(
        listed,
        [
            "components.<name>.kind SHOP_COMPONENTS_<NAME>_KIND aggregate,policy",
            "components.<name>.launch SHOP_COMPONENTS_<NAME>_LAUNCH list",
            "components.<name>.env SHOP_COMPONENTS_<NAME>_ENV text",
            "store.path SHOP_STORE_PATH text",
            "store.every SHOP_STORE_EVERY integer-from-0",
            "store.each.<name>.every SHOP_STORE_EACH_<NAME>_EVERY integer-from-0",
            "store.share SHOP_STORE_SHARE number",
            "in_memory SHOP_IN_MEMORY true,false",
        ]
    );
}

/// Why: whoever writes the type must learn at once that a setting of it cannot be given
/// by a variable, or that two would share one, and which: not whoever deploys it.
#[test]
fn a_type_with_a_setting_that_has_no_variable_of_its_own_is_refused() {
    #[derive(PartialEq, Deserialize)]
    struct Entries {
        list: Vec<Each>,
    }
    #[derive(PartialEq, Deserialize)]
    struct Nested {
        lists: Vec<Vec<u8>>,
    }
    #[derive(PartialEq, Deserialize)]
    struct Pair {
        both: (u8, u8),
    }
    #[derive(PartialEq, Deserialize)]
    struct Twice {
        store_path: String,
        store: Store,
    }
    #[derive(PartialEq, Deserialize)]
    struct Open {
        env: BTreeMap<String, String>,
        env_file: String,
    }
    let told = |refused: Result<Settings, VariableError>| refused.unwrap_err().to_string();
    for (refused, named) in [
        (Settings::of::<Entries>("SHOP"), "list.<name>.every"),
        (Settings::of::<Nested>("SHOP"), "lists.<name>"),
        (Settings::of::<Pair>("SHOP"), "both"),
        (Settings::of::<Twice>("SHOP"), "SHOP_STORE_PATH"),
        (Settings::of::<Open>("SHOP"), "SHOP_ENV_FILE"),
    ] {
        let told = told(refused);
        assert!(told.contains(named), "{named}: {told}");
    }
}

/// Why: a caller names the keys of one mapping, such as the aggregates of an
/// application. They must not become entries of another, a component that is not there.
#[test]
fn a_callers_keys_are_those_of_their_own_mapping() {
    let (shop, taken) = shop(
        "",
        &[
            ("SHOP_COMPONENTS_TABLE_KIND", "policy"),
            ("SHOP_STORE_EACH_TABLE_EVERY", "7"),
        ],
    )
    .expect("taken");
    assert!(shop.components.is_empty());
    assert_eq!(shop.store.each["table"], Each { every: 7 });
    assert_eq!(taken.unknown(), ["SHOP_COMPONENTS_TABLE_KIND"]);
}

/// Why: a variable goes before the document, whatever kind of setting it is, and leaves
/// the rest of the document as it was.
#[test]
fn a_variable_goes_before_the_document() {
    let document = "components:\n  gift-card: {env: {A: file, B: file}}\n  till: {}\nstore:\n  path: file.db\n  every: 5\n";
    let (shop, taken) = shop(
        document,
        &[
            ("SHOP_COMPONENTS_GIFT_CARD_ENV_A", "a # b: 'c'"),
            ("SHOP_COMPONENTS_GIFT_CARD_ENV_https_proxy", "p"),
            ("SHOP_COMPONENTS_GIFT_CARD_KIND", "policy"),
            ("SHOP_COMPONENTS_GIFT_CARD_LAUNCH", "[uv, run, \"a b\"]"),
            ("SHOP_IN_MEMORY", "true"),
            ("SHOP_STORE_EACH_TABLE_EVERY", "7"),
            ("SHOP_STORE_PATH", "variable.db"),
        ],
    )
    .expect("taken");
    let card = &shop.components["gift-card"];
    let env: Vec<_> = card
        .env
        .iter()
        .map(|(k, v)| (k.as_str(), v.as_str()))
        .collect();
    assert_eq!(
        env,
        [("A", "a # b: 'c'"), ("B", "file"), ("https_proxy", "p")]
    );
    assert_eq!(
        (&card.kind, card.launch.join("|")),
        (&Kind::Policy, "uv|run|a b".to_string())
    );
    assert_eq!(shop.components["till"].kind, Kind::Aggregate);
    assert!(shop.in_memory);
    assert_eq!(shop.store.path.as_deref(), Some("variable.db"));
    assert_eq!(shop.store.every, NonZeroU32::new(5));
    assert_eq!(shop.store.each["table"], Each { every: 7 });
    assert_eq!(taken.set().count(), 7);
}

/// Why: a template often sets every variable, some to nothing, and that must not empty a
/// path; and a platform adds variables that are none of these, which must not stop
/// anything. Those that do not begin with the prefix are nobody's business here.
#[test]
fn an_empty_variable_is_not_set_and_one_that_names_no_setting_is_told_of() {
    let (shop, taken) = shop(
        "store:\n  path: file.db\n",
        &[
            ("PATH", "/bin"),
            ("SHOPPER", "x"),
            ("SHOP_COMPONENTS_TILL_KIND", "policy"),
            ("SHOP_STORE_PATH", ""),
            ("SHOP_STORE_PATHS", "x"),
            ("SHOP_TILL_SERVICE_HOST", ""),
        ],
    )
    .expect("taken");
    assert_eq!(shop.store.path.as_deref(), Some("file.db"));
    assert!(shop.components.is_empty(), "a variable adds no component");
    assert_eq!(
        taken.unknown(),
        ["SHOP_COMPONENTS_TILL_KIND", "SHOP_STORE_PATHS"]
    );
}

/// Why: whoever set it must read which variable is wrong and what it takes. What it held
/// may be a password that was put in the wrong one, and the error goes to a log.
#[test]
fn a_value_that_a_setting_does_not_take_is_told_by_its_variable_and_never_shown() {
    let document = "components: {till: {}}\n";
    for (variable, held, takes) in [
        ("SHOP_IN_MEMORY", "secret", "true,false"),
        ("SHOP_STORE_EVERY", "secret", "integer-from-0"),
        ("SHOP_STORE_EVERY", "0", "integer-from-1"),
        ("SHOP_STORE_EVERY", "-1", "integer-from-0"),
        (
            "SHOP_STORE_EVERY",
            "99999999999",
            "integer-from-0-to-4294967295",
        ),
        ("SHOP_STORE_SHARE", "secret", "number"),
        ("SHOP_STORE_SHARE", "77.5", "number-from-0-to-1"),
        ("SHOP_STORE_SHARE", ".nan", "number-from-0-to-1"),
        ("SHOP_COMPONENTS_TILL_KIND", "secret", "aggregate,policy"),
        ("SHOP_COMPONENTS_TILL_LAUNCH", "secret", "list"),
        ("SHOP_COMPONENTS_TILL_LAUNCH", "[secret", "list"),
        ("SHOP_COMPONENTS_TILL_LAUNCH", "[[secret]]", "list"),
        ("SHOP_COMPONENTS_TILL_LAUNCH", "[secret]\nmore: 1", "list"),
    ] {
        let refused = shop(document, &[(variable, held)]).expect_err(held);
        let expected = takes.to_string();
        assert_eq!(refused.problem, VariableProblem::Refused { expected });
        assert_eq!(refused.variable, variable);
        assert!(
            !format!("{refused} {refused:?}").contains("secret"),
            "{refused:?}"
        );
    }
}

/// Why: on Unix a variable may hold any bytes. One of another program must not matter, and
/// one of these must be refused, not read as something else.
#[cfg(unix)]
#[test]
fn what_is_no_utf_8_is_refused_only_in_a_variable_of_these() {
    use std::os::unix::ffi::OsStringExt as _;
    let bytes = || OsString::from_vec(vec![b'a', 0xff]);
    let over = |name: OsString| {
        let variables = BTreeMap::from([(name, bytes())]);
        settings().over(&mut Value::Map(Vec::new()), &variables, ("store.each", &[]))
    };
    assert_eq!(over("PATH".into()), Ok(Taken::default()));
    assert_eq!(over(bytes()), Ok(Taken::default()));
    let refused = over("SHOP_STORE_PATH".into()).unwrap_err();
    assert_eq!(refused.code(), "angzarr-yaml-variable-refused");
    assert_eq!(refused.variable, "SHOP_STORE_PATH");
}

/// Why: with one variable for two components, a value meant for one would reach the other
/// or both. It is refused before anybody sets it; where only a key of a mapping of texts
/// makes the two alike, when it is set.
#[test]
fn two_settings_that_share_a_variable_are_refused_and_both_are_named() {
    let two = |other: &str| format!("components: {{gift-card: {{}}, {other}: {{}}}}\n");
    let refused = shop(&two("gift_card"), &[]).unwrap_err();
    assert_eq!(refused.variable, "SHOP_COMPONENTS_GIFT_CARD_KIND");
    let (one, other) = ("components.gift-card.kind", "components.gift_card.kind");
    let (one, other) = (one.to_string(), other.to_string());
    assert_eq!(refused.problem, VariableProblem::Shared { one, other });

    let both = ("SHOP_COMPONENTS_GIFT_CARD_ENV_KIND", "policy");
    assert!(shop(&two("gift-card-env"), &[]).is_ok());
    let refused = shop(&two("gift-card-env"), &[both]).unwrap_err();
    assert_eq!(refused.variable, both.0);
    for reading in [
        "components.gift-card.env.KIND",
        "components.gift-card-env.kind",
    ] {
        assert!(refused.to_string().contains(reading), "{refused}");
    }
    let each = "store: {each: {a-b: {every: 1}, a_b: {every: 1}}}\n";
    assert!(shop(each, &[]).is_ok(), "no variable is set");
    let refused = shop(each, &[("SHOP_STORE_EACH_A_B_EVERY", "7")]).unwrap_err();
    assert!(matches!(refused.problem, VariableProblem::Shared { .. }));
}

/// Why: a document that is wrong where no variable is set is its own fault, and its reader
/// says so; a variable must not hide it, nor take the blame.
#[test]
fn a_fault_of_the_document_is_not_a_variables() {
    let mut document = parse("store: 5\nin_memory: perhaps\n").unwrap();
    let variables = BTreeMap::from([("SHOP_STORE_PATH".into(), "a.db".into())]);
    let taken = settings()
        .over(&mut document, &variables, ("store.each", &[]))
        .unwrap();
    assert_eq!(document.get("store"), Some(&Value::scalar("5")));
    assert_eq!(taken.set().count(), 0);
    let error = from_value::<Shop>(&document).unwrap_err();
    assert_eq!(taken.refused(&error), None);
}

/// Why: a caller that refuses a value which the type takes must be able to tell it by its
/// variable too.
#[test]
fn a_setting_refused_later_is_told_by_its_variable() {
    let (_, taken) = shop("", &[("SHOP_STORE_EVERY", "1")]).unwrap();
    let refused = taken.refused_at("store.every", "integer-from-2").unwrap();
    assert_eq!(refused.variable, "SHOP_STORE_EVERY");
    assert_eq!(taken.refused_at("store.path", "text"), None);
}

/// Why: a caller that finds later that a setting is wrong must know which variable gave it;
/// it may print all that it is told, since what the variable held may be a secret.
#[test]
fn what_a_variable_gave_is_known_by_its_key_and_its_value_is_not_told() {
    let document = "components: {gift-card: {}}\n";
    let given = [
        ("SHOP_COMPONENTS_GIFT_CARD_ENV_TOKEN", "secret"),
        ("SHOP_COMPONENTS_GIFT_CARD_LAUNCH", "[run, secret]"),
    ];
    let (_, taken) = shop(document, &given).unwrap();
    let set = taken.set().map(|g| (g.key.as_str(), g.variable.as_str()));
    let expected = [
        ("components.gift-card.env.TOKEN", given[0].0),
        ("components.gift-card.launch", given[1].0),
    ];
    assert_eq!(set.collect::<Vec<_>>(), expected);
    let shown = format!("{taken:?}");
    assert!(
        shown.contains(given[1].0) && !shown.contains("secret"),
        "{shown}"
    );
}

/// Why: whoever wrote a document reads in which range a number must be, not that it is no
/// number.
#[test]
fn a_documents_number_outside_its_range_is_told_the_range() {
    let error = from_value::<Shop>(&parse("store: {share: 77.5}\n").unwrap()).unwrap_err();
    assert_eq!(error.code(), "angzarr-yaml-decode-range");
    let told = error.to_string();
    for part in ["store.share", "number-from-0-to-1", "77.5"] {
        assert!(told.contains(part), "{told}");
    }
    let from_1 = Range {
        from: 1.0,
        to: None,
    };
    assert_eq!(
        (&from_1 as &dyn serde::de::Expected).to_string(),
        "number-from-1"
    );
}

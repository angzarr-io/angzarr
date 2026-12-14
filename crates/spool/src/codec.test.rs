//! The default codec: serde's JSON.

use std::collections::BTreeMap;

use serde_json::json;

use super::*;

/// WHY: a body comes back as it was put, through its one JSON value.
#[test]
fn a_body_round_trips_through_serde_json() {
    let body = BTreeMap::from([("a".to_string(), vec![1u8, 2]), ("b".to_string(), vec![])]);
    let json = Json.encode(&body).expect("writes");
    assert_eq!(json, json!({"a": [1, 2], "b": []}));
    assert_eq!(
        Codec::<BTreeMap<String, Vec<u8>>>::decode(&Json, json),
        Ok(body)
    );
}

/// WHY: a body serde's JSON cannot write (a map keyed by something no
/// string is) is refused at the put, with serde_json's text, nothing put.
#[test]
fn a_body_serde_json_cannot_write_is_refused() {
    let body = BTreeMap::from([(vec![1u8], 1u8)]);
    assert!(matches!(
        Json.encode(&body),
        Err(QueueError::Unencodable { ext_err_txt }) if ext_err_txt.contains("key must be a string")
    ));
}

/// WHY: a stored value that is no `M` (a body of another type, a hand-made
/// file) is told as undecodable, with serde_json's text, to be set aside.
#[test]
fn a_value_that_is_no_body_is_undecodable() {
    assert!(matches!(
        Codec::<String>::decode(&Json, json!(5)),
        Err(Undecoded::Undecodable { ext_err_txt }) if ext_err_txt.contains("expected a string")
    ));
}

//! Why: a message in memory is the value its handler made, shared and
//! read back as its own type; and a codec's failure is a key and args,
//! never English (CLAUDE.md, Errors).

use std::sync::Arc;

use super::*;

/// A payload type no codec knows: in memory, a value needs none.
#[derive(Debug, PartialEq)]
struct Deposited {
    cents: u64,
}

#[test]
fn a_message_is_read_back_as_the_value_it_was_made_with() {
    let message = Message::new("/bank.v1.Deposited", Deposited { cents: 5 });
    assert_eq!(message.type_url(), "/bank.v1.Deposited");
    assert_eq!(
        message.downcast_ref::<Deposited>(),
        Some(&Deposited { cents: 5 })
    );
}

#[test]
fn a_message_of_another_type_is_not_read_as_this_one() {
    let message = Message::new("/bank.v1.Deposited", Deposited { cents: 5 });
    assert!(message.downcast_ref::<String>().is_none());
    assert!(message.downcast::<String>().is_none());
}

#[test]
fn a_cloned_message_shares_its_value_rather_than_copying_it() {
    // Why: a delivery to several handlers hands each the one value.
    let message = Message::new("/bank.v1.Deposited", Deposited { cents: 5 });
    let again = message.clone();
    let (one, two) = (
        message.downcast::<Deposited>().expect("a Deposited"),
        again.downcast::<Deposited>().expect("a Deposited"),
    );
    assert!(Arc::ptr_eq(&one, &two));
}

#[test]
fn a_codec_error_shows_its_code_and_args_never_english() {
    let error = CodecError::Undecodable {
        type_url: "/bank.v1.Deposited".to_string(),
        ext_err_txt: "underflow".to_string(),
    };
    assert_eq!(
        error.to_string(),
        "angzarr-ports-codec-undecodable type_url=/bank.v1.Deposited ext_err_txt=underflow"
    );
}

#[test]
fn every_codec_error_names_the_type_it_is_about() {
    for error in samples() {
        assert_eq!(error.type_url(), "/bank.v1.Deposited", "{error}");
    }
}

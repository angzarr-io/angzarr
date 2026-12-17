//! Why: an application's codec is what turns its payloads' bytes into the
//! domain values its handlers take and back, at the store and inside a byte
//! transport; a payload it cannot read is a coded failure, never a panic or
//! a silent skip.

use angzarr_ports::{Codec, CodecError, Message};

use super::MessageCodec;
use crate::markup::{pack_message, type_url_of, DomainMessage};
use crate::WireError;

mod wire {
    #[derive(Clone, PartialEq, ::prost::Message)]
    pub struct Tallied {
        #[prost(int64, tag = "1")]
        pub by: i64,
    }

    impl ::prost::Name for Tallied {
        const NAME: &'static str = "Tallied";
        const PACKAGE: &'static str = "toy.tally.v1";
    }
}

/// A domain type that holds only a positive tally: its wire form may hold
/// any.
#[derive(Clone, Debug, PartialEq)]
struct Tallied {
    by: i64,
}

impl DomainMessage for Tallied {
    type Wire = wire::Tallied;

    fn to_wire(&self) -> wire::Tallied {
        wire::Tallied { by: self.by }
    }

    fn from_wire(wire: wire::Tallied) -> Result<Self, WireError> {
        match wire.by > 0 {
            true => Ok(Tallied { by: wire.by }),
            false => Err(WireError::Missing {
                message: "toy.tally.v1.Tallied",
                field: "by",
            }),
        }
    }
}

fn codec() -> MessageCodec {
    MessageCodec::new().message::<Tallied>()
}

#[test]
fn a_value_encoded_then_decoded_is_the_domain_value_it_was() {
    let codec = codec();
    let message = Message::new(type_url_of::<Tallied>(), Tallied { by: 3 });
    let any = codec.encode(&message).expect("a Tallied encodes");
    assert_eq!(any, pack_message(&Tallied { by: 3 }));
    let back = codec.decode(&any).expect("its bytes decode");
    assert_eq!(back.type_url(), "/toy.tally.v1.Tallied");
    assert_eq!(back.downcast_ref::<Tallied>(), Some(&Tallied { by: 3 }));
}

#[test]
fn it_lists_the_type_urls_it_knows() {
    assert_eq!(codec().type_urls(), ["/toy.tally.v1.Tallied"]);
}

#[test]
fn a_payload_of_a_type_it_does_not_know_is_refused_by_its_type_url() {
    let any = angzarr_proto::Any {
        type_url: "/toy.tally.v1.Unknown".to_string(),
        value: Default::default(),
    };
    assert_eq!(
        codec().decode(&any).map(|m| m.type_url().to_string()),
        Err(CodecError::UnknownType {
            type_url: "/toy.tally.v1.Unknown".to_string()
        })
    );
}

#[test]
fn bytes_that_do_not_decode_are_refused_with_the_decoders_text() {
    let mut any = pack_message(&Tallied { by: 3 });
    any.value = vec![0xff, 0xff, 0xff].into();
    let refused = codec().decode(&any).map(|m| m.type_url().to_string());
    assert!(
        matches!(&refused, Err(CodecError::Undecodable { type_url, ext_err_txt })
            if type_url == "/toy.tally.v1.Tallied" && !ext_err_txt.is_empty()),
        "{refused:?}"
    );
}

#[test]
fn a_message_its_domain_type_does_not_hold_is_refused_as_invalid() {
    let any = crate::pack(&wire::Tallied { by: -1 });
    let refused = codec().decode(&any).map(|m| m.type_url().to_string());
    assert!(
        matches!(&refused, Err(CodecError::Invalid { reason, .. })
            if reason.contains("wire-missing")),
        "{refused:?}"
    );
}

#[test]
fn a_value_of_another_type_under_a_known_type_url_is_unencodable() {
    let message = Message::new(type_url_of::<Tallied>(), "not a tally");
    assert_eq!(
        codec().encode(&message),
        Err(CodecError::Unencodable {
            type_url: "/toy.tally.v1.Tallied".to_string()
        })
    );
}

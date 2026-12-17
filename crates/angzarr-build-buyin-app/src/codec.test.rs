//! The generated `codec()`: every event the app's components record is
//! known to it as its domain type, so the store's read-back and a byte
//! transport hand handlers the value itself. Without one, an event the
//! codec does not know would reach its handlers as bytes, each decoding.

use angzarr_embedded::Codec as _;
use angzarr_embedded::markup::{message_of, pack_message};

use crate::domain::{BuyInStarted, Deposited, Seated};

/// Each package's event, of every kind of component (an aggregate's, a
/// process manager's), decodes to its domain type and encodes to the
/// bytes it came from: the codec is a faithful bridge, never a re-shaping.
#[test]
fn test_the_generated_codec_knows_every_components_events_as_their_domain_types() {
    let codec = crate::codec();
    let deposited = Deposited { cents: 30 };
    let any = pack_message(&deposited);
    let decoded = codec.decode(&any).expect("a wallet's event is known");
    assert_eq!(decoded.downcast_ref::<Deposited>(), Some(&deposited));
    assert_eq!(codec.encode(&decoded).expect("encodes"), any);
    for any in [
        pack_message(&BuyInStarted::default()),
        pack_message(&Seated::default()),
    ] {
        let decoded = codec.decode(&any).expect("each component's event is known");
        assert_eq!(codec.encode(&decoded).expect("encodes"), any);
    }
    assert_eq!(
        codec.encode(&message_of(&deposited)).expect("encodes"),
        pack_message(&deposited)
    );
}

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

/// The application's codec, counting what goes through it.
#[derive(Clone, Default)]
struct Counted(std::sync::Arc<std::sync::atomic::AtomicUsize>);

impl angzarr_embedded::Codec for Counted {
    fn decode(
        &self,
        any: &angzarr_embedded::Any,
    ) -> Result<angzarr_embedded::Message, angzarr_embedded::CodecError> {
        self.0.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        crate::codec().decode(any)
    }

    fn encode(
        &self,
        message: &angzarr_embedded::Message,
    ) -> Result<angzarr_embedded::Any, angzarr_embedded::CodecError> {
        self.0.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        crate::codec().encode(message)
    }
}

/// Why: a fact's handler makes its events in memory as a command's does;
/// left as bytes, every handler they reach in this process would read
/// them back through the codec, a decode per event. A fact recorded on
/// the wallet (CaptureHeld) hands its event (Captured) to the policy that
/// seats the player, and what that sets off, with nothing through the
/// codec.
#[test]
fn a_facts_events_reach_the_handlers_in_process_without_the_codec() {
    use angzarr_embedded::ReferenceBookExt as _;
    use angzarr_embedded::v1::{FactOrigin, ReferenceBook};

    let counted = Counted::default();
    let mut registry = angzarr_embedded::Registry::new();
    crate::register(&mut registry).expect("the app registers");
    registry.codec(counted.clone());
    let kernel = angzarr_embedded::Kernel::new(&registry);
    let store = angzarr_embedded::testing::MemoryStore::new();
    let wallet = crate::fixtures::cover_of("wallet", crate::fixtures::root(1));
    let origin = FactOrigin {
        external_id: "capture-1".to_string(),
        description: "the payment provider".to_string(),
    };
    let fact = crate::domain::CaptureHeld {
        cents: 30,
        table: crate::fixtures::root(2).value.to_vec(),
    };
    let book = ReferenceBook::fact(wallet, pack_message(&fact), origin);
    let sampled = angzarr_embedded::Sampled {
        now: crate::fixtures::at(10),
        command_id: crate::fixtures::root(9),
    };
    let recorded =
        angzarr_embedded::testing::block_on_ready(kernel.record_any(&store, book, &sampled));
    assert!(recorded.is_ok(), "the fact is recorded");
    assert_eq!(
        counted.0.load(std::sync::atomic::Ordering::SeqCst),
        0,
        "nothing through the codec"
    );
}

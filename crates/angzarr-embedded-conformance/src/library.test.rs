//! What the component library does for a scripted aggregate or its sender: the
//! types whose own fields say where they belong, or which fact they are, as
//! angzarr-build generates them. The scripts of [`crate::tests::business`] read
//! no message; the library does, and here it is angzarr's own
//! ([`markup::run_command`], [`markup::run_fact`], [`markup::marked_fact_id`]).

use std::convert::Infallible;

use angzarr_embedded::angzarr_router::aggregate::AggregateDispatch;
use angzarr_embedded::angzarr_router::error::CodedError;
use angzarr_embedded::angzarr_router::rebuild::Rebuilder;
use angzarr_embedded::markup::{
    self, Bug, Context, DomainMessage, FactEmit, Failed, Named, Routed, TypedRefusal,
};
use angzarr_embedded::v1::{Cover, Uuid};
use angzarr_embedded::{Aggregate, PageContext, State, WireError};

use crate::tests::business::Delivered;

mod wire {
    /// Its stream is the one that `sku` names.
    #[derive(Clone, PartialEq, ::prost::Message)]
    pub struct ReserveStock {
        #[prost(string, tag = "1")]
        pub sku: String,
    }

    /// Its stream is `bin`'s.
    #[derive(Clone, PartialEq, ::prost::Message)]
    pub struct RecordStockCount {
        #[prost(message, optional, tag = "1")]
        pub bin: Option<angzarr_embedded::v1::Uuid>,
    }

    /// Known by its shop and its day.
    #[derive(Clone, PartialEq, ::prost::Message)]
    pub struct PriceSeen {
        #[prost(string, tag = "1")]
        pub shop: String,
        #[prost(uint32, tag = "2")]
        pub day: u32,
        #[prost(uint32, tag = "3")]
        pub hour: u32,
    }

    #[derive(Clone, PartialEq, ::prost::Message)]
    pub struct Stock {}

    impl ::prost::Name for ReserveStock {
        const NAME: &'static str = "ReserveStock";
        const PACKAGE: &'static str = "inventory.v1";
    }

    impl ::prost::Name for RecordStockCount {
        const NAME: &'static str = "RecordStockCount";
        const PACKAGE: &'static str = "inventory.v1";
    }

    impl ::prost::Name for PriceSeen {
        const NAME: &'static str = "RecordPriceSeen";
        const PACKAGE: &'static str = "orders.v1";
    }

    impl ::prost::Name for Stock {
        const NAME: &'static str = "Stock";
        const PACKAGE: &'static str = "inventory.v1";
    }
}

const AGGREGATE: &str = "inventory";

macro_rules! domain {
    ($($message:ident { $($said:tt)* })+) => {$(
        #[derive(Clone, Debug)]
        struct $message(wire::$message);

        impl DomainMessage for $message {
            type Wire = wire::$message;

            fn to_wire(&self) -> wire::$message {
                self.0.clone()
            }

            fn from_wire(wire: wire::$message) -> Result<Self, WireError> {
                Ok($message(wire))
            }

            $($said)*
        }
    )+};
}

domain! {
    ReserveStock {
        fn its_root(&self) -> Option<Named> {
            Some(Named {
                key: self.0.sku.clone(),
                root: markup::natural_root::<Self>(AGGREGATE, "sku", &self.0.sku).ok(),
            })
        }
    }
    RecordStockCount {
        fn its_root(&self) -> Option<Named> {
            let bin = self.0.bin.clone().unwrap_or_default();
            Some(Named {
                key: bin.to_string(),
                root: markup::uuid_root::<Self>("bin", &bin).ok(),
            })
        }
    }
    PriceSeen {
        fn id_parts() -> &'static [u32] {
            &[1, 2]
        }
    }
}

/// An inventory with nothing of its own to say: what comes to it is on its
/// stream.
#[derive(Clone, Debug, Default)]
struct Stock;

impl State for Stock {
    type Anchor = wire::Stock;
}

impl Aggregate for Stock {
    type State = Self;
    type Command = Infallible;
    type Fact = Infallible;
    type Event = Infallible;
    type Rejection = TypedRefusal;

    const NAME: &'static str = AGGREGATE;

    fn apply(_: &mut Self, _: &Infallible, _: &PageContext<'_>) {}
}

/// It records nothing: no message of it is one of its events.
impl From<ReserveStock> for Infallible {
    fn from(command: ReserveStock) -> Infallible {
        unreachable!("{command:?} is no event")
    }
}

fn reserve(
    _: &Stock,
    _: &ReserveStock,
    _: &Context,
) -> Result<Option<ReserveStock>, Failed<TypedRefusal>> {
    Ok(None)
}

fn counted(_: &Stock, _: &RecordStockCount, _: &Context) -> Result<FactEmit<Stock>, Bug> {
    Ok(FactEmit::of([]))
}

impl Routed for Stock {
    fn route(table: AggregateDispatch<Stock>) -> AggregateDispatch<Stock> {
        table
            .on_command("inventory.v1.ReserveStock", |any, state, cctx| {
                markup::run_command::<Stock, ReserveStock, _, _>(any, state, cctx, reserve)
            })
            .on_fact("inventory.v1.RecordStockCount", |any, state, cctx| {
                markup::run_fact::<Stock, RecordStockCount>(any, state, cctx, counted)
            })
    }
}

/// How the library refuses `delivered`, which says itself what its stream is,
/// before its author's code is asked.
pub(crate) fn refused(delivered: &Delivered) -> Option<CodedError> {
    let library = Stock::route(AggregateDispatch::new(
        AGGREGATE,
        AGGREGATE,
        Rebuilder::new(Stock::default),
    ));
    match delivered {
        Delivered::Handle(call) => library.handle(call).err(),
        Delivered::Record(call) => library.record(call).err(),
    }
}

/// A price seen by `shop` on `day`, sent at `hour`, and the id that the library
/// gives it, sent to `stream` without one.
pub(crate) fn price_seen(
    stream: &Cover,
    (shop, day): (&str, u32),
    hour: u32,
) -> (Vec<u8>, Option<Uuid>) {
    let seen = PriceSeen(wire::PriceSeen {
        shop: shop.to_string(),
        day,
        hour,
    });
    let id = markup::marked_fact_id(stream, &seen);
    (prost::Message::encode_to_vec(&seen.0), id)
}

//! The aggregate the benchmarks run: a tally. `Add { n, times }` emits `times`
//! `Added { n }` events, so one command seeds a stream of any length in one
//! write, and `times: 1` is the ordinary one-event command. Its state snapshots
//! itself, so a snapshot costs what a small real one does.
//!
//! Its messages and its adapter are written as angzarr-codegen writes them, each
//! message a clean struct beside the one that it travels as. So a command goes
//! the way that an application's own goes: packed as the object it is, checked
//! by its root field, handed to its handler, and its events encoded once, for
//! the store.

use std::convert::Infallible;
use std::sync::Arc;

use angzarr_embedded::angzarr_router::aggregate::AggregateDispatch;
use angzarr_embedded::coded_diagnostic::Report;
use angzarr_embedded::markup::{
    self, Context, DomainMessage, Failed, Routed, Snapshots, TypeName, TypedRefusal, Unrefusable,
};
use angzarr_embedded::v1::{
    command_page, component_descriptor, AggregateDescriptor, ClientProvenance, CommandBook,
    CommandDescriptor, CommandPage, ComponentDescriptor, Cover, EventDescriptor, RootField,
    RootKind, StateDescriptor, Uuid,
};
use angzarr_embedded::{
    Aggregate, Any, PageContext, Payload, PayloadError, Registry, Sampled, State, Timestamp,
    WireError,
};

pub const AGGREGATE: &str = "tally";

/// The messages on the wire.
mod wire {
    use angzarr_embedded::v1::Uuid;

    #[derive(Clone, PartialEq, prost::Message)]
    pub struct Count {
        #[prost(int64, tag = "1")]
        pub n: i64,
    }

    #[derive(Clone, PartialEq, prost::Message)]
    pub struct Add {
        #[prost(int64, tag = "1")]
        pub n: i64,
        #[prost(uint32, tag = "2")]
        pub times: u32,
        #[prost(message, optional, tag = "3")]
        pub tally: Option<Uuid>,
        #[prost(string, tag = "4")]
        pub memo: String,
    }

    #[derive(Clone, PartialEq, prost::Message)]
    pub struct Added {
        #[prost(int64, tag = "1")]
        pub n: i64,
        #[prost(string, tag = "2")]
        pub memo: String,
    }

    macro_rules! named {
        ($name:ident) => {
            impl prost::Name for $name {
                const NAME: &'static str = stringify!($name);
                const PACKAGE: &'static str = "tally.v1";
            }
        };
    }

    named!(Count);
    named!(Add);
    named!(Added);
}

/// A tally's anchor.
#[derive(Clone, Debug, PartialEq)]
pub struct Count {
    pub n: i64,
}

#[derive(Clone, Debug, PartialEq)]
pub struct Add {
    pub n: i64,
    pub times: u32,
    /// Its stream: the root field.
    pub tally: Uuid,
    pub memo: String,
}

#[derive(Clone, Debug, PartialEq)]
pub struct Added {
    pub n: i64,
    pub memo: String,
}

impl DomainMessage for Count {
    type Wire = wire::Count;

    fn to_wire(&self) -> wire::Count {
        wire::Count { n: self.n }
    }

    fn from_wire(wire: wire::Count) -> Result<Self, WireError> {
        Ok(Count { n: wire.n })
    }
}

impl DomainMessage for Add {
    type Wire = wire::Add;

    fn to_wire(&self) -> wire::Add {
        let Add {
            n,
            times,
            tally,
            memo,
        } = self.clone();
        wire::Add {
            n,
            times,
            tally: Some(tally),
            memo,
        }
    }

    fn from_wire(wire: wire::Add) -> Result<Self, WireError> {
        Ok(Add {
            n: wire.n,
            times: wire.times,
            tally: wire.tally.ok_or(WireError::Missing {
                message: "tally.v1.Add",
                field: "tally",
            })?,
            memo: wire.memo,
        })
    }

    fn its_root(&self) -> Option<(&'static str, Uuid)> {
        let root = markup::uuid_root::<Self>("tally", &self.tally).ok()?;
        Some((AGGREGATE, root))
    }
}

impl DomainMessage for Added {
    type Wire = wire::Added;

    fn to_wire(&self) -> wire::Added {
        let Added { n, memo } = self.clone();
        wire::Added { n, memo }
    }

    fn from_wire(wire: wire::Added) -> Result<Self, WireError> {
        Ok(Added {
            n: wire.n,
            memo: wire.memo,
        })
    }
}

macro_rules! payload {
    ($name:ident, $message:ident) => {
        #[derive(Clone, Debug, PartialEq)]
        pub enum $name {
            $message($message),
        }

        impl From<$message> for $name {
            fn from(value: $message) -> Self {
                $name::$message(value)
            }
        }

        impl Payload for $name {
            fn into_any(self) -> Any {
                let $name::$message(value) = self;
                markup::pack_message(value)
            }

            fn from_any(any: &Any) -> Result<Self, PayloadError> {
                match markup::decode_message::<$message>(any)? {
                    Some(value) => Ok($name::$message(Arc::unwrap_or_clone(value))),
                    None => Err(PayloadError::UnknownType {
                        type_url: any.type_url.clone(),
                    }),
                }
            }

            fn type_urls() -> Vec<String> {
                vec![markup::type_url_of::<$message>()]
            }
        }
    };
}

payload!(TallyCommand, Add);
payload!(TallyEvent, Added);

#[derive(Clone, Debug, Default)]
pub struct Tally {
    pub n: i64,
}

impl Tally {
    /// It refuses nothing.
    fn add(&self, add: &Add, _: &Context) -> Result<Vec<Added>, Failed<Unrefusable>> {
        let added = |_| Added {
            n: add.n,
            memo: add.memo.clone(),
        };
        Ok((0..add.times).map(added).collect())
    }
}

impl Snapshots for Tally {
    type Anchor = Count;

    fn snapshot(&self) -> Option<Count> {
        Some(Count { n: self.n })
    }

    fn restore(&mut self, anchor: Count) -> Result<(), Report> {
        self.n = anchor.n;
        Ok(())
    }
}

impl State for Tally {
    type Anchor = wire::Count;

    fn snapshot(&self) -> Option<wire::Count> {
        markup::snapshot_wire(self)
    }

    fn restore(&mut self, anchor: wire::Count) -> Result<(), Report> {
        markup::restore_wire(self, anchor)
    }
}

impl Aggregate for Tally {
    type State = Self;
    type Command = TallyCommand;
    type Fact = Infallible;
    type Event = TallyEvent;
    type Rejection = TypedRefusal;
    const NAME: &'static str = AGGREGATE;

    fn apply(state: &mut Self, event: &TallyEvent, _: &PageContext<'_>) {
        let TallyEvent::Added(added) = event;
        state.n += added.n;
    }
}

impl Routed for Tally {
    fn route(table: AggregateDispatch<Self>) -> AggregateDispatch<Self> {
        table.on_command("tally.v1.Add", |any, state, cctx| {
            markup::run_command::<Self, Add, _, _>(any, state, cctx, Self::add)
        })
    }
}

/// The tally's descriptor, as angzarr-build generates it from its proto
/// (the tally is written by hand, so its declarations are its
/// descriptor's): Add, emitting Added, which the run-time check holds every
/// answer to.
fn descriptor() -> ComponentDescriptor {
    let (add, added) = (
        TypeName::of::<wire::Add>().full_name(),
        TypeName::of::<wire::Added>().full_name(),
    );
    ComponentDescriptor {
        name: AGGREGATE.to_string(),
        rules_version: "v1".to_string(),
        kind: Some(component_descriptor::Kind::Aggregate(AggregateDescriptor {
            aggregate: AGGREGATE.to_string(),
            state: Some(StateDescriptor {
                type_name: TypeName::of::<wire::Count>().full_name(),
            }),
            commands: vec![CommandDescriptor {
                type_name: add,
                emits: vec![added.clone()],
                root: Some(RootField {
                    number: 3,
                    kind: RootKind::Uuid.into(),
                }),
                ..CommandDescriptor::default()
            }],
            events: vec![EventDescriptor {
                type_name: added,
                ..EventDescriptor::default()
            }],
            facts: Vec::new(),
        })),
    }
}

/// A registry holding the tally.
pub fn registry() -> Registry {
    let mut registry = Registry::new();
    registry
        .aggregate(descriptor(), Tally::default)
        .expect("the tally registers");
    registry
}

/// The tally stream of `root`.
pub fn stream(root: u128) -> Cover {
    Cover {
        aggregate: AGGREGATE.to_string(),
        root: Some(Uuid::from_bytes(root.to_be_bytes())),
        edition: None,
    }
}

/// `n`, `times` times, for the stream of `root`.
pub fn adding(root: u128, n: i64, times: u32) -> Add {
    Add {
        n,
        times,
        tally: Uuid::from_bytes(root.to_be_bytes()),
        memo: "a line of text, as long as a small real message's own is".to_string(),
    }
}

/// Command `id`: add 1, `times` times, to the stream of `root`.
pub fn add(root: u128, id: u128, times: u32) -> CommandBook {
    CommandBook {
        cover: Some(stream(root)),
        page: Some(CommandPage {
            command_id: Some(Uuid::from_bytes(id.to_be_bytes())),
            payload: Some(markup::pack_message(adding(root, 1, times))),
            provenance: Some(command_page::Provenance::Client(ClientProvenance {
                handling: None,
            })),
            ..CommandPage::default()
        }),
    }
}

pub fn sampled() -> Sampled {
    Sampled {
        now: Timestamp {
            seconds: 10,
            nanos: 0,
        },
        command_id: Uuid::from_bytes([0x07; 16]),
    }
}

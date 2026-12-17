//! The aggregate the benchmarks run: a tally. `Add { n, times }` emits `times`
//! `Added { n }` events, so one command seeds a stream of any length in one
//! write, and `times: 1` is the ordinary one-event command. Its state is a
//! prost message that snapshots itself, so a snapshot costs what a small
//! real one does.

use std::convert::Infallible;
use std::fmt;

use angzarr_embedded::angzarr_router::aggregate::{AggregateDispatch, Emit};
use angzarr_embedded::coded_diagnostic::{Arg, Diagnostic, Report};
use angzarr_embedded::v1::{
    command_page, component_descriptor, AggregateDescriptor, ClientProvenance, CommandBook,
    CommandDescriptor, CommandPage, ComponentDescriptor, Cover, EventDescriptor, StateDescriptor,
    Uuid,
};
use angzarr_embedded::{
    pack, Aggregate, Any, PageContext, Payload, PayloadError, Registry, Sampled, State, Timestamp,
    Upcaster,
};

pub const AGGREGATE: &str = "tally";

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
}

#[derive(Clone, PartialEq, prost::Message)]
pub struct Added {
    #[prost(int64, tag = "1")]
    pub n: i64,
}

macro_rules! message {
    ($name:ident) => {
        impl prost::Name for $name {
            const NAME: &'static str = stringify!($name);
            const PACKAGE: &'static str = "tally.v1";
        }
    };
}

macro_rules! payload {
    ($name:ident) => {
        impl Payload for $name {
            fn to_any(&self) -> Any {
                pack(self)
            }

            fn to_message(&self) -> angzarr_embedded::Message {
                angzarr_embedded::Message::new(<$name as prost::Name>::type_url(), self.clone())
            }

            fn from_any(any: &Any) -> Result<Self, PayloadError> {
                if any.type_url != <$name as prost::Name>::type_url() {
                    return Err(PayloadError::UnknownType {
                        type_url: any.type_url.clone(),
                    });
                }
                prost::Message::decode(&any.value[..]).map_err(|error| PayloadError::Decode {
                    type_url: any.type_url.clone(),
                    error,
                })
            }

            fn type_urls() -> Vec<String> {
                vec![<$name as prost::Name>::type_url()]
            }
        }
    };
}

message!(Count);
message!(Add);
message!(Added);
payload!(Add);
payload!(Added);

impl State for Count {
    type Anchor = Self;

    fn snapshot(&self) -> Option<Self> {
        Some(self.clone())
    }

    fn restore(&mut self, anchor: Self) -> Result<(), Report> {
        *self = anchor;
        Ok(())
    }
}

/// A tally refuses nothing.
#[derive(Debug)]
pub struct Never(Infallible);

impl fmt::Display for Never {
    fn fmt(&self, _: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.0 {}
    }
}

impl Diagnostic for Never {
    fn code(&self) -> &str {
        match self.0 {}
    }

    fn args(&self) -> Vec<(&str, Arg)> {
        match self.0 {}
    }
}

pub struct Tally;

impl Aggregate for Tally {
    type State = Count;
    type Command = Add;
    type Fact = Infallible;
    type Event = Added;
    type Rejection = Never;
    const NAME: &'static str = AGGREGATE;

    fn apply(state: &mut Count, event: &Added, _: &PageContext<'_>) {
        state.n += event.n;
    }
}

/// The tally's descriptor, as angzarr-build generates it from its proto
/// (the tally is written by hand, so its declarations are its
/// descriptor's): Add, emitting Added, which the run-time check holds every
/// answer to.
fn descriptor() -> ComponentDescriptor {
    use prost::Name as _;
    ComponentDescriptor {
        name: AGGREGATE.to_string(),
        rules_version: "v1".to_string(),
        kind: Some(component_descriptor::Kind::Aggregate(AggregateDescriptor {
            aggregate: AGGREGATE.to_string(),
            state: Some(StateDescriptor {
                type_name: Count::full_name(),
            }),
            commands: vec![CommandDescriptor {
                type_name: Add::full_name(),
                emits: vec![Added::full_name()],
                ..CommandDescriptor::default()
            }],
            events: vec![EventDescriptor {
                type_name: Added::full_name(),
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
        .register::<Tally>(
            descriptor(),
            Upcaster::new("tally-up", AGGREGATE),
            |table: AggregateDispatch<Count>| {
                table.on_command("tally.v1.Add", |any, _, _| {
                    let cmd = Add::from_any(any).expect("routed by type");
                    Ok(Emit::of(
                        (0..cmd.times).map(|_| Added { n: cmd.n }.to_any()),
                    ))
                })
            },
        )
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

/// Command `id`: add 1, `times` times, to the stream of `root`.
pub fn add(root: u128, id: u128, times: u32) -> CommandBook {
    CommandBook {
        cover: Some(stream(root)),
        page: Some(CommandPage {
            command_id: Some(Uuid::from_bytes(id.to_be_bytes())),
            payload: Some(Add { n: 1, times }.to_any()),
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

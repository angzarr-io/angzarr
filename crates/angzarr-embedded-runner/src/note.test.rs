//! The tests' toy aggregate and fakes: a **note**, written once, rewritten,
//! erased, written by hand on the kernel's untyped traits and registered by
//! its descriptor (the escape hatch), refusing a second write and anything
//! after its erasure with its own typed rejection; and a clock and a delay
//! whose every reading, wait and draw is exact. Any aggregate would do; this
//! one is the smallest that refuses, and whose state a shape can read.

use std::convert::Infallible;
use std::fmt;
use std::time::Duration;

use ::angzarr_embedded::angzarr_router::aggregate::{AggregateDispatch, Emit};
use ::angzarr_embedded::markup::{self, DomainMessage};
use ::angzarr_embedded::v1::{
    component_descriptor, AggregateDescriptor, CommandDescriptor, ComponentDescriptor,
    EventDescriptor, StateDescriptor,
};
use ::angzarr_embedded::{
    Aggregate, Any, PageContext, Payload, PayloadError, Registry, State, Timestamp, Upcaster,
    WireError,
};
use coded_diagnostic::{code, Arg, Diagnostic};

use crate::{Clock, Delay, Jitter};

/// The note's aggregate.
pub const NOTE_AGGREGATE: &str = "note";

// ---------------------------------------------------------------- the wire

/// The prost messages the note's types travel as.
mod wire {
    macro_rules! message {
        ($package:literal, $name:ident { $($(#[$attr:meta])* $field:ident : $ty:ty),* $(,)? }) => {
            #[derive(Clone, PartialEq, ::prost::Message)]
            pub struct $name {
                $($(#[$attr])* pub $field: $ty,)*
            }

            impl ::prost::Name for $name {
                const NAME: &'static str = stringify!($name);
                const PACKAGE: &'static str = $package;
            }
        };
    }

    message!(
        "toy.note.cmd.v1",
        Write {
            #[prost(string, tag = "1")]
            text: String,
        }
    );
    message!(
        "toy.note.cmd.v1",
        Rewrite {
            #[prost(string, tag = "1")]
            text: String,
        }
    );
    message!("toy.note.cmd.v1", Erase {});
    message!(
        "toy.note.v1",
        Written {
            #[prost(string, tag = "1")]
            text: String,
        }
    );
    message!(
        "toy.note.v1",
        Rewritten {
            #[prost(string, tag = "1")]
            text: String,
        }
    );
    message!("toy.note.v1", Erased {});
    // The note's anchor: the state it registers, and never snapshots.
    message!("toy.note.v1", NoteState {});
    // The note's typed refusal object: why, and the text it holds.
    message!(
        "toy.note.v1",
        NoteRefused {
            #[prost(string, tag = "1")]
            kind: String,
            #[prost(string, tag = "2")]
            text: String,
        }
    );
}

// ---------------------------------------------------------------- the types

/// A domain type whose fields are its wire message's, one for one.
macro_rules! domain_type {
    ($name:ident { $($field:ident : $ty:ty),* $(,)? }) => {
        #[derive(Clone, PartialEq, Debug)]
        pub struct $name {
            $(pub $field: $ty,)*
        }

        impl DomainMessage for $name {
            type Wire = wire::$name;

            fn to_wire(&self) -> wire::$name {
                wire::$name { $($field: self.$field.clone(),)* }
            }

            fn from_wire(wire: wire::$name) -> Result<Self, WireError> {
                let _ = &wire;
                Ok($name { $($field: wire.$field,)* })
            }
        }
    };
}

domain_type!(Write { text: String });
domain_type!(Rewrite { text: String });
domain_type!(Erase {});
domain_type!(Written { text: String });
domain_type!(Rewritten { text: String });
domain_type!(Erased {});
domain_type!(NoteState {});

/// An enum of the note's types, one variant per type, with a `From` of
/// each and its `Payload`.
macro_rules! payload {
    ($enum:ident { $($name:ident),* $(,)? }) => {
        #[derive(Clone, PartialEq, Debug)]
        pub enum $enum {
            $($name($name),)*
        }

        $(impl From<$name> for $enum {
            fn from(value: $name) -> Self {
                $enum::$name(value)
            }
        })*

        impl Payload for $enum {
            fn to_any(&self) -> Any {
                match self {
                    $($enum::$name(value) => markup::pack_message(value),)*
                }
            }

            fn from_any(any: &Any) -> Result<Self, PayloadError> {
                $(if let Some(value) = markup::decode_message::<$name>(any)? {
                    return Ok($enum::$name(value));
                })*
                Err(PayloadError::UnknownType {
                    type_url: any.type_url.clone(),
                })
            }

            fn type_urls() -> Vec<String> {
                vec![$(markup::type_url_of::<$name>(),)*]
            }
        }
    };
}

payload!(NoteCommand {
    Write,
    Rewrite,
    Erase
});
payload!(NoteEvent {
    Written,
    Rewritten,
    Erased
});

// ---------------------------------------------------------------- the rejection

/// Why the note refused a command: its typed refusal object, travelling as
/// `toy.note.v1.NoteRefused`.
#[derive(Clone, PartialEq, Eq, Debug)]
pub enum NoteRejection {
    /// A write to a note already written: `text`, what it holds.
    Written { text: String },
    /// A command to an erased note.
    Erased,
}

impl fmt::Display for NoteRejection {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        coded_diagnostic::display(self, f)
    }
}

impl Diagnostic for NoteRejection {
    fn code(&self) -> &str {
        match self {
            NoteRejection::Written { .. } => code!("note-written"),
            NoteRejection::Erased => code!("note-erased"),
        }
    }

    fn args(&self) -> Vec<(&str, Arg)> {
        match self {
            NoteRejection::Written { text } => vec![("text", text.as_str().into())],
            NoteRejection::Erased => Vec::new(),
        }
    }
}

impl DomainMessage for NoteRejection {
    type Wire = wire::NoteRefused;

    fn to_wire(&self) -> wire::NoteRefused {
        let text = match self {
            NoteRejection::Written { text } => text.clone(),
            NoteRejection::Erased => String::new(),
        };
        wire::NoteRefused {
            kind: self.code().to_string(),
            text,
        }
    }

    fn from_wire(wire: wire::NoteRefused) -> Result<Self, WireError> {
        match wire.kind.as_str() {
            code!("note-written") => Ok(NoteRejection::Written { text: wire.text }),
            code!("note-erased") => Ok(NoteRejection::Erased),
            _ => Err(WireError::Missing {
                message: "toy.note.v1.NoteRefused",
                field: "kind",
            }),
        }
    }
}

// ---------------------------------------------------------------- the note

/// One note, folded from its stream.
#[derive(Clone, Debug, Default)]
pub struct Note {
    pub text: String,
    pub erased: bool,
}

impl Note {
    /// Refused once erased.
    fn open(&self) -> Result<(), NoteRejection> {
        match self.erased {
            true => Err(NoteRejection::Erased),
            false => Ok(()),
        }
    }

    /// Write the note: refused on a stream with history.
    fn write(&self, cmd: Write, had_prior_events: bool) -> Result<Written, NoteRejection> {
        match had_prior_events {
            true => Err(NoteRejection::Written {
                text: self.text.clone(),
            }),
            false => Ok(Written { text: cmd.text }),
        }
    }

    fn rewrite(&self, cmd: Rewrite) -> Result<Rewritten, NoteRejection> {
        self.open()?;
        Ok(Rewritten { text: cmd.text })
    }

    fn erase(&self) -> Result<Erased, NoteRejection> {
        self.open()?;
        Ok(Erased {})
    }

    /// Its decision on `cmd`, as the events it records.
    fn decide(&self, cmd: NoteCommand, had_prior_events: bool) -> Result<NoteEvent, NoteRejection> {
        Ok(match cmd {
            NoteCommand::Write(cmd) => self.write(cmd, had_prior_events)?.into(),
            NoteCommand::Rewrite(cmd) => self.rewrite(cmd)?.into(),
            NoteCommand::Erase(_) => self.erase()?.into(),
        })
    }
}

/// Names its anchor and takes no snapshots: every load replays.
impl State for Note {
    type Anchor = wire::NoteState;
}

impl Aggregate for Note {
    type State = Note;
    type Command = NoteCommand;
    type Fact = Infallible;
    type Event = NoteEvent;
    type Rejection = NoteRejection;
    const NAME: &'static str = NOTE_AGGREGATE;
    const RULES_VERSION: &'static str = env!("CARGO_PKG_VERSION");

    fn apply(state: &mut Note, event: &NoteEvent, _: &PageContext<'_>) {
        match event {
            NoteEvent::Written(Written { text }) | NoteEvent::Rewritten(Rewritten { text }) => {
                state.text = text.clone();
            }
            NoteEvent::Erased(_) => state.erased = true,
        }
    }
}

/// The full name of `T`'s wire message.
fn full_name<T: DomainMessage>() -> String {
    markup::TypeName::of::<T::Wire>().full_name()
}

/// The note's descriptor, as angzarr-build generates it from its proto:
/// each command emitting its one event and refusing with `NoteRefused`.
fn descriptor() -> ComponentDescriptor {
    let command = |type_name: String, emits: String| CommandDescriptor {
        type_name,
        emits: vec![emits],
        refuses: vec![full_name::<NoteRejection>()],
        ..CommandDescriptor::default()
    };
    let events = [
        full_name::<Written>(),
        full_name::<Rewritten>(),
        full_name::<Erased>(),
    ];
    ComponentDescriptor {
        name: NOTE_AGGREGATE.to_string(),
        rules_version: Note::RULES_VERSION.to_string(),
        kind: Some(component_descriptor::Kind::Aggregate(AggregateDescriptor {
            aggregate: NOTE_AGGREGATE.to_string(),
            state: Some(StateDescriptor {
                type_name: full_name::<NoteState>(),
            }),
            commands: vec![
                command(full_name::<Write>(), events[0].clone()),
                command(full_name::<Rewrite>(), events[1].clone()),
                command(full_name::<Erase>(), events[2].clone()),
            ],
            events: (events.iter())
                .map(|type_name| EventDescriptor {
                    type_name: type_name.clone(),
                    ..EventDescriptor::default()
                })
                .collect(),
            facts: Vec::new(),
        })),
    }
}

/// The note's handlers, on the router's table: each command decided on the
/// state, a refusal travelling as its typed refusal object.
fn handlers(mut table: AggregateDispatch<Note>) -> AggregateDispatch<Note> {
    for url in NoteCommand::type_urls() {
        table = table.on_command(::angzarr_embedded::type_name(&url), |any, note, ctx| {
            let cmd = NoteCommand::from_any(any).expect("the router routed it by type");
            match note.decide(cmd, ctx.had_prior_events) {
                Ok(event) => Ok(Emit::of([event.to_any()])),
                Err(rejection) => {
                    let refusal = markup::pack_message(&rejection);
                    Err(::angzarr_embedded::rejection(rejection, refusal))
                }
            }
        });
    }
    table
}

/// Register the note, written by hand, by its descriptor.
pub fn register(registry: &mut Registry) {
    registry
        .register::<Note>(
            descriptor(),
            Upcaster::new("note-upcaster", NOTE_AGGREGATE),
            handlers,
        )
        .expect("the note registers");
}

// ---------------------------------------------------------------- the fakes

/// A clock one second on at each reading (from second 1_700_000_001).
#[derive(Default)]
pub struct FakeClock {
    pub seconds: i64,
}

impl Clock for FakeClock {
    fn now(&mut self) -> Timestamp {
        self.seconds += 1;
        Timestamp {
            seconds: 1_700_000_000 + self.seconds,
            nanos: 0,
        }
    }
}

/// Waits recorded, never waited; jitter is a fixed fraction (in
/// thousandths, the whole ceiling by default) of the ceiling, or a fixed
/// duration when `over` is set. Each ceiling asked for is kept.
pub struct FakeDelay {
    pub slept: Vec<Duration>,
    pub ceilings: Vec<Duration>,
    pub permille: u32,
    pub over: Option<Duration>,
}

impl Default for FakeDelay {
    fn default() -> Self {
        FakeDelay {
            slept: Vec::new(),
            ceilings: Vec::new(),
            permille: 1000,
            over: None,
        }
    }
}

impl Delay for FakeDelay {
    async fn sleep(&mut self, duration: Duration) {
        self.slept.push(duration);
    }
}

impl Jitter for FakeDelay {
    fn up_to(&mut self, ceiling: Duration) -> Duration {
        self.ceilings.push(ceiling);
        self.over.unwrap_or(ceiling * self.permille / 1000)
    }
}

//! A fact states the past, so whether a stream that has ended still records
//! it is the aggregate's rule, never the kernel's: a consumer (ctxloom's
//! session runner records a turn outcome that arrives after its run ended)
//! relies on the kernel putting no sequence or stream-state ground of its own
//! between a fact and the aggregate's `ingest`. These tests exist to fail if
//! the kernel ever refuses such a fact before the aggregate has decided.
use crate::toys::prelude::*;
use std::sync::Arc;

use std::convert::Infallible;

use crate::toys::{at, command, cover, fact, handle, payloads, record, Edit, Toy, ToyCtx};
use crate::v1::ReferenceBook;
use crate::{pack, Aggregate, Any, Decoder, Payload, PayloadError, Registry, State, Upcaster};

#[derive(Clone, PartialEq, prost::Message)]
pub struct RunState {
    #[prost(bool, tag = "1")]
    ended: bool,
}

impl prost::Name for RunState {
    const NAME: &'static str = "RunState";
    const PACKAGE: &'static str = "toy.run.v1";
}

impl State for RunState {
    type Anchor = Self;

    fn snapshot(&self) -> Option<Self> {
        Some(self.clone())
    }

    fn restore(&mut self, anchor: Self) -> Result<(), coded_diagnostic::Report> {
        *self = anchor;
        Ok(())
    }
}

#[derive(Clone, PartialEq, prost::Message)]
pub struct Start {}
impl prost::Name for Start {
    const NAME: &'static str = "Start";
    const PACKAGE: &'static str = "toy.run.cmd.v1";
}

#[derive(Clone, PartialEq, prost::Message)]
pub struct End {}
impl prost::Name for End {
    const NAME: &'static str = "End";
    const PACKAGE: &'static str = "toy.run.cmd.v1";
}

#[derive(Clone, PartialEq, prost::Message)]
pub struct Outcome {
    #[prost(string, tag = "1")]
    turn: String,
}
impl prost::Name for Outcome {
    const NAME: &'static str = "Outcome";
    const PACKAGE: &'static str = "toy.run.fact.v1";
}

#[derive(Clone, PartialEq, prost::Message)]
pub struct Started {}
impl prost::Name for Started {
    const NAME: &'static str = "Started";
    const PACKAGE: &'static str = "toy.run.v1";
}

#[derive(Clone, PartialEq, prost::Message)]
pub struct Ended {}
impl prost::Name for Ended {
    const NAME: &'static str = "Ended";
    const PACKAGE: &'static str = "toy.run.v1";
}

/// An outcome the run recorded, and whether the run had ended by then.
#[derive(Clone, PartialEq, prost::Message)]
pub struct Recorded {
    #[prost(string, tag = "1")]
    turn: String,
    #[prost(bool, tag = "2")]
    late: bool,
}
impl prost::Name for Recorded {
    const NAME: &'static str = "Recorded";
    const PACKAGE: &'static str = "toy.run.v1";
}

#[derive(Clone, PartialEq, Debug)]
pub enum RunCmd {
    Start,
    End,
}

#[derive(Clone, PartialEq, Debug)]
pub enum RunEvent {
    Started,
    Ended,
    Recorded(Recorded),
}

impl Payload for RunCmd {
    fn to_message(&self) -> crate::Message {
        crate::Message::new(crate::Payload::to_any(self).type_url, self.clone())
    }

    fn to_any(&self) -> Any {
        match self {
            RunCmd::Start => pack(&Start {}),
            RunCmd::End => pack(&End {}),
        }
    }

    fn from_any(any: &Any) -> Result<Self, PayloadError> {
        Self::decoder().decode(any)
    }

    fn type_urls() -> Vec<String> {
        Self::decoder().type_urls()
    }
}

impl RunCmd {
    fn decoder() -> Decoder<RunCmd> {
        Decoder::new()
            .on::<Start>(|_| RunCmd::Start)
            .on::<End>(|_| RunCmd::End)
    }
}

impl Payload for Outcome {
    fn to_message(&self) -> crate::Message {
        crate::Message::new(crate::Payload::to_any(self).type_url, self.clone())
    }

    fn to_any(&self) -> Any {
        pack(self)
    }

    fn from_any(any: &Any) -> Result<Self, PayloadError> {
        Decoder::new().on::<Outcome>(|o| o).decode(any)
    }

    fn type_urls() -> Vec<String> {
        vec!["/toy.run.fact.v1.Outcome".to_string()]
    }
}

impl Payload for RunEvent {
    fn to_message(&self) -> crate::Message {
        crate::Message::new(crate::Payload::to_any(self).type_url, self.clone())
    }

    fn to_any(&self) -> Any {
        match self {
            RunEvent::Started => pack(&Started {}),
            RunEvent::Ended => pack(&Ended {}),
            RunEvent::Recorded(r) => pack(r),
        }
    }

    fn from_any(any: &Any) -> Result<Self, PayloadError> {
        Self::decoder().decode(any)
    }

    fn type_urls() -> Vec<String> {
        Self::decoder().type_urls()
    }
}

impl RunEvent {
    fn decoder() -> Decoder<RunEvent> {
        Decoder::new()
            .on::<Started>(|_| RunEvent::Started)
            .on::<Ended>(|_| RunEvent::Ended)
            .on::<Recorded>(RunEvent::Recorded)
    }
}

pub struct Run;

impl Aggregate for Run {
    type State = RunState;
    type Command = RunCmd;
    type Fact = Outcome;
    type Event = RunEvent;
    type Rejection = Infallible;
    const NAME: &'static str = "run";

    fn apply(s: &mut RunState, e: &RunEvent, _: &crate::PageContext<'_>) {
        if let RunEvent::Ended = e {
            s.ended = true;
        }
    }
}

impl crate::toys::Declared for Run {
    const RULES_VERSION: &'static str = "r1";
    fn commands() -> Vec<crate::v1::CommandDescriptor> {
        crate::toys::toy_commands::<Self>()
    }
    fn facts() -> Vec<crate::v1::FactDescriptor> {
        crate::toys::toy_facts::<Self>()
    }
}

impl Toy for Run {
    fn decide(
        cmd: &RunCmd,
        _: &RunState,
        _: &ToyCtx<'_, Self>,
    ) -> Result<Vec<RunEvent>, Infallible> {
        Ok(vec![match cmd {
            RunCmd::Start => RunEvent::Started,
            RunCmd::End => RunEvent::Ended,
        }])
    }

    /// The aggregate's own rule: an outcome is recorded on an ended run too,
    /// marked late.
    fn ingest(s: &RunState, fact: &Outcome, _: &ToyCtx<'_, Self>) -> Vec<RunEvent> {
        vec![RunEvent::Recorded(Recorded {
            turn: fact.turn.clone(),
            late: s.ended,
        })]
    }
}

fn registry() -> Registry {
    let mut registry = Registry::new();
    crate::toys::register::<Run>(&mut registry, Upcaster::new("run-upcaster", "run")).unwrap();
    registry
}

fn outcome(turn: &str) -> ReferenceBook {
    fact(
        cover("run", 1),
        Outcome {
            turn: turn.to_string(),
        }
        .to_any(),
        turn,
    )
}

fn say(store: &MemoryStore, registry: &Arc<Registry>, cmd: RunCmd, id: u128, seconds: i64) {
    handle::<Run>(
        store,
        registry,
        command(cover("run", 1), cmd.to_any()).id(id),
        &at(seconds),
    )
    .unwrap();
}

fn recorded(books: &[crate::v1::EventBook]) -> Vec<Recorded> {
    payloads::<RunEvent>(books)
        .into_iter()
        .filter_map(|e| match e {
            RunEvent::Recorded(r) => Some(r),
            _ => None,
        })
        .collect()
}

#[test]
fn a_fact_on_an_ended_stream_is_recorded_when_the_aggregate_accepts_it() {
    let (registry, store) = (Arc::new(registry()), MemoryStore::new());
    say(&store, &registry, RunCmd::Start, 1, 10);
    say(&store, &registry, RunCmd::End, 2, 11);

    let handled = record::<Run>(&store, &registry, outcome("t1"), &at(12)).unwrap();

    assert_eq!(
        recorded(&handled.books()),
        [Recorded {
            turn: "t1".to_string(),
            late: true
        }],
        "the aggregate saw its ended state and decided"
    );
    assert_eq!(
        handled.books()[0].pages[0].plain_sequence(),
        2,
        "at the head"
    );
}

#[test]
fn a_fact_arriving_after_further_events_and_a_stale_clock_is_still_decided_by_the_aggregate() {
    let (registry, store) = (Arc::new(registry()), MemoryStore::new());
    say(&store, &registry, RunCmd::Start, 1, 10);
    say(&store, &registry, RunCmd::End, 2, 11);
    record::<Run>(&store, &registry, outcome("t1"), &at(40)).unwrap();

    // A fact's book carries no expected sequence (a `ReferenceBook` has no
    // Handling), so no stale one can refuse it; its instant is behind the
    // stream's last.
    let handled = record::<Run>(&store, &registry, outcome("t2"), &at(5)).unwrap();

    assert_eq!(
        recorded(&handled.books()),
        [Recorded {
            turn: "t2".to_string(),
            late: true
        }]
    );
    let page = &handled.books()[0].pages[0];
    assert_eq!(
        page.plain_sequence(),
        3,
        "appended after the earlier late fact"
    );
    assert_eq!(
        page.meta
            .as_ref()
            .and_then(|m| m.recorded_at.as_ref())
            .map(|t| t.seconds),
        Some(40),
        "recorded_at is max(now, the stream's last): a stale clock cannot refuse or reorder it"
    );
}

//! What a program of its own reads back: a stream by the generated client, and the state
//! that the author's own functions make of it. The application is a fixture, run with
//! `tests/python_check/library.py` in the place of the angzarr library; that a running one
//! answers so is proved weekly, by the tests of angzarr-cli's example.

use angzarr_codegen::{AppSeed, RetrySeed, ScaffoldFile, python_app};
use test_dir::TestDir;

use crate::common::{self, descriptors};

const LIBRARY: &str = include_str!("../python_check/library.py");

fn seed() -> AppSeed {
    AppSeed {
        name: "shop".to_string(),
        includes: Vec::new(),
        languages: Vec::new(),
        expose: Vec::new(),
        retry: RetrySeed::default(),
        in_memory: false,
        angzarr_build: None,
        domain: None,
    }
}

/// The application of `files`.
fn app(files: &[&str]) -> Vec<ScaffoldFile> {
    python_app(&descriptors(files), files, &seed(), "0.1.0", None).unwrap()
}

/// `script` in the application `project`, after what each such script begins with: it ends
/// well, saying nothing.
fn run(project: &[ScaffoldFile], script: &str) {
    let dir = TestDir::new(concat!(env!("CARGO_PKG_NAME"), "-python-read"));
    for file in project {
        let path = dir.join(&file.path);
        common::create_dir_all(path.parent().unwrap()).unwrap();
        common::write(path, &file.source).unwrap();
    }
    common::write(dir.join("library.py"), LIBRARY).unwrap();
    let main = dir.join("check.py");
    let begin = format!(
        "import sys\nsys.path.insert(0, {:?})\nimport library\nlibrary.install({:?})\n{BEGIN}{script}",
        dir.display().to_string(),
        dir.join("src").display().to_string(),
    );
    common::write(&main, begin).unwrap();
    let mut python = std::process::Command::new("python3");
    let ran = python.arg("-I").arg(&main).output().expect("python3");
    let said = String::from_utf8_lossy(&ran.stderr);
    assert!(ran.status.success(), "{said}");
}

/// A stream as the application answers it, and the calls that were made for it.
const BEGIN: &str = "\
from datetime import UTC, datetime
from uuid import UUID
from library import Bug, Message, Payload
AT, ID = datetime(2026, 12, 31, tzinfo=UTC), UUID(int=7)
asked = []

def page(sequence, name, command='command', **fields):
    cause = Message(**{f'{command}_id': Message(value=ID.bytes)})
    causation = Message(WhichOneof=lambda _: command, **{command: cause})
    meta = Message(
        WhichOneof=causation.WhichOneof, **{command: cause},
        correlation_id=Message(value=ID.bytes),
        recorded_at=Message(at=AT), program_version='1.2.3',
    )
    at = Message(sequence=sequence)
    return Message(event=Payload(name, **fields), sequence=at, meta=meta)

class Calls:
    def __init__(self, *books):
        self.query, cover = self, Message(aggregate='of', root=ID)
        self.books = [Message(pages=book, cover=cover) for book in books]
    def get_events(self, query, timeout):
        asked.append((query.cover.aggregate, query.cover.root, timeout))
        return self.books

def fails(run, *args):
    try:
        run(*args)
    except Bug as failed:
        return failed.args
    raise AssertionError('it did not fail')
";

const PARCEL: &[&str] = &["parcel/v1/parcel.proto"];

/// `script` beside the logic of a parcel: when it is to be collected, and its label.
fn of_a_parcel(script: &str) -> String {
    format!("{PARCELS}{script}")
}

const PARCELS: &str = "\
from shop._gen.parcel.logic import Parcel
class Mine(Parcel):
    def new_state(self):
        return (None, '')
    def apply_parcel_sent(self, state, event, page):
        return (event.collect_by, state[1])
    def apply_parcel_labelled(self, state, event, page):
        return (state[0], event.label)
Mine.__abstractmethods__ = frozenset()
";

/// Why: a program of its own shows what became of a command, and a projector is a lot to
/// write for that. It has each event as the author's own type, in order and with where
/// and when it was recorded, over all the parts that the answer comes in; and the state is
/// that which the next command is decided on, for the author's own functions make it.
#[test]
fn a_stream_is_read_as_the_authors_types_and_folded_by_his_functions() {
    run(
        &app(PARCEL),
        &of_a_parcel(
            "\
from shop._gen.parcel.client import ParcelClient
from shop._gen.parcel.domain import ParcelLabelled, ParcelSent
sent = page(0, 'parcel.v1.ParcelSent', collect_by=Message(at=AT))
labelled = page(1, 'parcel.v1.ParcelLabelled', 'fact', label='tea')
parcels = ParcelClient(Calls([sent], [labelled]))
events = parcels.read_stream(ID)
assert asked == [('parcel', ID, 30.0)], asked
assert [one.event for one in events] == [
    ParcelSent(collect_by=AT), ParcelLabelled(label='tea')
]
for at, one in enumerate(events):
    assert (one.sequence, one.recorded_at) == (at, AT), one
    assert (one.command_id, one.correlation_id) == (ID, ID), one
    assert one.program_version == '1.2.3' and one.meta.recorded_at.at == AT, one
state = Mine().fold(events)
assert state == (AT, 'tea'), state
assert Mine().fold(events[:1]) == (AT, '')
parcels.read_stream(ID, timeout=2)
assert asked[1][2] == 2
",
        ),
    );
}

/// Why: a stream that nobody wrote to and one that is deleted have no events, which is no
/// error, and neither the mark of a delete nor that of an end is an event of the author's.
#[test]
fn a_stream_without_events_is_read_as_none() {
    run(
        &app(PARCEL),
        &of_a_parcel(
            "\
from shop._gen.parcel.client import ParcelClient
assert ParcelClient(Calls()).read_stream(ID) == ()
deleted = page(2, 'io.angzarr.v1.StreamDeleted', 'request')
assert ParcelClient(Calls([deleted])).read_stream(ID) == ()
ended = page(0, 'parcel.v1.ParcelLabelled')
ended.event = None
assert ParcelClient(Calls([ended])).read_stream(ID) == ()
assert Mine().fold(()) == (None, '')
",
        ),
    );
}

/// Why: a state folded without an event that could not be read would be taken for the
/// stream's own. What this program does not know, and what lacks what every recorded
/// event has, is told with its place.
#[test]
fn an_event_that_cannot_be_read_is_never_left_out() {
    run(
        &app(PARCEL),
        &of_a_parcel(
            "\
from shop._gen._client import Envelope
from shop._gen.parcel.client import ParcelClient
newer = page(3, 'parcel.v2.ParcelLabelled')
told = fails(ParcelClient(Calls([newer])).read_stream, ID)
assert told == ('message-unknown', {'type': 'parcel.v2.ParcelLabelled', 'sequence': 3}), told
none = Message(value=b'')
for lost, left in ('correlation_id', none), ('recorded_at', None):
    half = page(4, 'parcel.v1.ParcelLabelled')
    setattr(half.meta, lost, left)
    told = fails(ParcelClient(Calls([half])).read_stream, ID)
    assert told == ('event-incomplete', {'field': lost, 'sequence': 4}), told
half = page(4, 'parcel.v1.ParcelLabelled', 'command')
half.meta.command.command_id = none
told = fails(ParcelClient(Calls([half])).read_stream, ID)
assert told == ('event-incomplete', {'field': 'causation', 'sequence': 4}), told
told = fails(Mine().fold, [Envelope('no event')])
assert told == ('event-not-declared', {'type': 'str'}), told
",
        ),
    );
}

/// Why: the state that is folded here is to be the one that the next command is decided on,
/// and nothing says so when it is not. A function that asks which stream it folds is told
/// it here too, and one that forgets its `return` fails here as it does when it runs.
#[test]
fn a_state_is_folded_as_the_running_aggregate_folds_it() {
    run(
        &app(&["gauge/v1/gauge.proto"]),
        "\
from shop._gen.reading.client import ReadingClient
from shop._gen.reading.domain import ReadingState, ReadingTaken
from shop._gen.reading.logic import Reading
covers = []
class Mine(Reading):
    def take_reading(self, fact, state, ctx): ...
    def apply_reading_taken(self, state, event, page):
        covers.append(page.cover)
taken = page(0, 'gauge.v1.ReadingTaken')
events = ReadingClient(Calls([taken])).read_stream(ID)
told = fails(Mine().fold, events)
assert told == ('no-answer', {}), told
assert [(cover.aggregate, cover.root) for cover in covers] == [('of', ID)], covers
",
    );
}

/// Why: an event that was stored before its message had a time cannot be read, and a stream
/// is long: what is told without its number is looked for event by event.
#[test]
fn a_stored_event_without_its_time_is_told_with_its_number() {
    run(
        &app(&["parcel/v1/parcel.proto"]),
        "\
from library import CodedError
from shop._gen.parcel.client import ParcelClient
old = page(5, 'parcel.v1.ParcelSent')
try:
    ParcelClient(Calls([old])).read_stream(ID)
except CodedError as failed:
    assert failed.code == 'undecodable', failed
    assert failed.extras['sequence'] == '5', failed
    assert 'collect_by: not set' in failed.extras.values(), failed
else:
    raise AssertionError('it was read')
",
    );
}

/// Why: a state that the protos declare is the author's plain type too, and a stream whose
/// key its commands hold is asked for by that key, as they are sent by it.
#[test]
fn a_declared_state_is_folded_and_a_keyed_stream_is_read_by_its_key() {
    run(
        &app(&["gauge/v1/gauge.proto"]),
        "\
from shop._gen._client import Envelope
from shop._gen.reading.domain import ReadingState, ReadingTaken
from shop._gen.reading.logic import Reading
class Mine(Reading):
    def take_reading(self, fact, state, ctx): ...
    def apply_reading_taken(self, state, event, page):
        return ReadingState(readings=state.readings + 1)
assert Mine().fold([Envelope(ReadingTaken())] * 3) == ReadingState(readings=3)
",
    );
    run(
        &app(&["rooted/v1/rooted.proto"]),
        "\
import shop._gen._client as base
from shop._gen.locker.client import LockerClient
base.compute_root = lambda aggregate, key: (aggregate, key)
lockers = LockerClient(Calls())
lockers.read_stream('12')
lockers.read_stream(ID)
assert [root for _, root, _ in asked] == [('locker', '12'), ID], asked
assert fails(lockers.read_stream, '') == ('root-field-empty', {})
",
    );
}

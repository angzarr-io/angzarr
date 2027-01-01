//! What the generated Python does with an author's functions, run: each dispatch is
//! handed messages and what it answers is looked at. `tests/python_check/library.py`
//! stands in for the angzarr library; that the dispatch fits the library itself is proved
//! by the projects that run on it.

use angzarr_codegen::{Owner, ProtoInput, PythonApp, ScaffoldFile, scaffold_python};
use test_dir::TestDir;

use crate::common::{self, BLACKJACK, descriptors};

const LIBRARY: &str = include_str!("../python_check/library.py");
const BELL: &[&str] = &["bell/v1/bell.proto"];
const OFFER: &[&str] = &["offer/v1/offer.proto"];
const BOOKING: &[&str] = &["booking/v1/booking.proto"];
const DUO: &[&str] = &[
    "duo/v1/left.proto",
    "duo/v1/right.proto",
    "duo/v1/view.proto",
];

fn project(files: &[&str], component: &str) -> Vec<ScaffoldFile> {
    let app = PythonApp {
        aggregate: component.to_string(),
        protos: ProtoInput::Includes,
        program_version: "0.1.0".to_string(),
    };
    scaffold_python(&descriptors(files), files, &app).unwrap_or_else(|e| panic!("{e:?}"))
}

/// The project of `component` of `files` and `script` in it, which has its `domain` as `d`,
/// its interface's module as `logic`, its dispatch's as `dispatch` and `Payload`: it ends
/// well, saying nothing.
fn run(files: &[&str], component: &str, script: &str) {
    let dir = TestDir::new(concat!(env!("CARGO_PKG_NAME"), "-python-handlers"));
    let mut modules = Vec::new();
    for file in project(files, component) {
        if !matches!(file.owner, Owner::User | Owner::Generated) {
            continue;
        }
        let path = dir.join(&file.path);
        common::create_dir_all(path.parent().unwrap()).unwrap();
        common::write(path, &file.source).unwrap();
        if let Some(module) = file.path.strip_suffix("_angzarr.py") {
            modules.push(format!(
                "{}_angzarr",
                module["src/".len()..].replace('/', ".")
            ));
        }
    }
    let [module] = modules.as_slice() else {
        panic!("{modules:?}")
    };
    let gen_dir = format!("angzarr_{}._gen", component.replace('-', "_"));
    common::write(dir.join("library.py"), LIBRARY).unwrap();
    let main = dir.join("check.py");
    common::write(
        &main,
        format!(
            "import importlib, sys\n\
             sys.path.insert(0, {:?})\n\
             import library\n\
             from library import Alarm, Bug, CancelledAlarm, CodedError, Deliver, Payload, Refused, Skip\n\
             library.install({:?})\n\
             d = importlib.import_module('{gen_dir}.domain')\n\
             logic = importlib.import_module('{gen_dir}.logic')\n\
             dispatch = importlib.import_module('{module}')\n\
             def fails(run, *args):\n\
             \x20   try:\n\
             \x20       run(*args)\n\
             \x20   except (Bug, CodedError, Refused) as failed:\n\
             \x20       return failed.args\n\
             \x20   raise AssertionError('it did not fail')\n\
             {script}",
            dir.display().to_string(),
            dir.join("src").display().to_string(),
        ),
    )
    .unwrap();
    let ran = std::process::Command::new("python3")
        .arg("-I")
        .arg(&main)
        .output()
        .expect("python3 on PATH");
    let said = String::from_utf8_lossy(&ran.stderr);
    assert!(ran.status.success(), "{said}");
}

/// Why: most aggregates declare no state in their protos, and one that is told nothing of
/// what happened decides wrongly. The author's own state is made, folded and handed over,
/// a time comes and goes as Python's own, a refusal is raised to the library, and the end
/// of the stream goes out as it is.
#[test]
fn an_aggregate_that_declares_no_state_is_decided_on_its_authors_own() {
    run(
        OFFER,
        "offer",
        "\
from datetime import UTC, datetime
AT = datetime(2026, 12, 31, tzinfo=UTC)

class Offer(logic.Offer):
    def new_state(self):
        return ('new',)
    def make_offer(self, cmd, state, ctx):
        assert (state, ctx) == (('new',), 'ctx')
        return [d.OfferMade.from_command(cmd)]
    def accept_offer(self, cmd, state, ctx):
        return d.OfferNotOpen() if len(state) > 2 else [d.OfferAccepted(), d.end_stream()]
    def record_alarm(self, fact, state, ctx):
        assert fact == d.RecordAlarm(alarm_id='end', at=AT)
        return ['no event'] if ctx == 'wrong' else [d.OfferLapsed()]
    def apply_offer_made(self, state, event, page):
        return (*state, event.open_until, page)
    def apply_offer_accepted(self, state, event, page):
        return (*state, 'accepted')
    def apply_offer_lapsed(self, state, event, page):
        return (*state, 'lapsed')

table = dispatch.new_offer_dispatch(Offer())
rebuilder = table.args[2]
state = rebuilder.factory()
until = library.Message(at=AT)
[made] = table.on['offer.v1.MakeOffer'](Payload('offer.v1.MakeOffer', open_until=until), state, 'ctx')
assert made.open_until == until, made
[accepted, ended] = table.on['offer.v1.AcceptOffer'](Payload('offer.v1.AcceptOffer'), state, 'ctx')
assert type(ended).__name__ == 'StreamEnded', ended
rebuilder.folds['offer.v1.OfferMade'](state, Payload('offer.v1.OfferMade', open_until=until), 'page')
assert state.state == ('new', AT, 'page'), state.state
assert rebuilder.factory().state == ('new',)
[refusal] = fails(table.on['offer.v1.AcceptOffer'], Payload('offer.v1.AcceptOffer'), state, 'ctx')
assert type(refusal).__name__ == 'OfferNotOpen', refusal
ALARM = 'io.angzarr.scheduler.v1.RecordAlarm'
alarm = Payload(ALARM, alarm_id='end', at=until)
[lapsed] = table.on[ALARM](alarm, state, 'ctx')
assert type(lapsed).__name__ == 'OfferLapsed'
assert fails(table.on[ALARM], alarm, state, 'wrong') == ('event-not-declared', {'type': 'str'})
",
    );
}

/// Why: an author was made to ask of every time whether it is there, though its proto does
/// not say that it may be missing, and his Rust neighbour was not. It is the message's own
/// to have; one without it is not read, and is made by nobody. What may be missing stays
/// so: what the proto says `optional` of, and a state's, which begins empty.
#[test]
fn a_time_is_there_unless_its_proto_says_that_it_may_be_missing() {
    run(
        OFFER,
        "offer",
        "\
table = dispatch.new_offer_dispatch(type('O', (logic.Offer,), {
    name: lambda self, *args: None for name in vars(logic.Offer) if name[0] != '_'
})())
told = fails(table.on['offer.v1.MakeOffer'], Payload('offer.v1.MakeOffer'), table.args[2].factory(), 'ctx')
assert told == ('undecodable', {'/MakeOffer': 'open_until: not set'}), told
try:
    d.OfferMade()
except TypeError as missing:
    assert 'open_until' in str(missing)
else:
    raise AssertionError('an offer without its time')
told = fails(dispatch._from_OfferMade, d.OfferMade(open_until=None))
assert told == ('field-empty', {'field': 'offer.v1.OfferMade.open_until'}), told
",
    );
    let source = "syntax = \"proto3\"; package box.v1;\n\
        import \"google/protobuf/timestamp.proto\"; import \"io/angzarr/v1/options.proto\";\n\
        message Box { option (io.angzarr.v1.component) = {\n\
          component_name: \"box\" aggregate: {aggregate: \"box\"} };\n\
          message Takes { Fill fill = 1; } message Keeps { Held held = 1; } }\n\
        message Held { google.protobuf.Timestamp since = 1; }\n\
        message Fill { option (io.angzarr.v1.command) = {};\n\
          message Emits { Filled filled = 1; }\n\
          optional google.protobuf.Timestamp at = 1;\n\
          oneof when { google.protobuf.Timestamp first = 2; google.protobuf.Timestamp last = 3; } }\n\
        message Filled { google.protobuf.Timestamp at = 1; }\n";
    let app = PythonApp {
        aggregate: "box".to_string(),
        protos: ProtoInput::Includes,
        program_version: "0.1.0".to_string(),
    };
    let files = ["box.proto"];
    let bytes = common::descriptors_of(&[("box.proto", source)], &files);
    let project = scaffold_python(&bytes, &files, &app).unwrap();
    let domain = (project.iter()).find(|f| f.path.ends_with("_gen/domain.py"));
    let domain = &domain.unwrap().source;
    for (field, times) in [
        ("    since: _datetime | None = None\n", 1),
        ("    at: _datetime | None = None\n", 1),
        ("    first: _datetime | None = None\n", 1),
        ("    at: _datetime\n", 1),
        // Whoever looks why he is asked for it finds the word that lets it be left out.
        (
            "    # Always there, as its proto does not say `optional`.",
            1,
        ),
    ] {
        assert_eq!(domain.matches(field).count(), times, "{field} in {domain}");
    }
}

/// Why: a decision whose author left the `return` out would accept its command and record
/// nothing, and a fold would lose the state. A function that ends without an answer has
/// failed, wherever one is asked of it; a command whose proto names no event has none.
#[test]
fn a_function_that_ends_without_an_answer_has_failed() {
    let silent = "\
def silent(kind):
    return type('Silent', (kind,), {
        name: lambda self, *args: None for name in vars(kind) if name[0] != '_'
    })()
at = library.Message(at=1)
timed = lambda name: Payload(name, open_until=at, at=at)
";
    let aggregate = "\
table = dispatch.new_offer_dispatch(silent(logic.Offer))
state = table.args[2].factory()
fold = table.args[2].folds['offer.v1.OfferLapsed']
assert fails(fold, state, Payload('offer.v1.OfferLapsed'), 'page') == ('no-answer', {})
for name in ('offer.v1.MakeOffer', 'offer.v1.AcceptOffer', 'io.angzarr.scheduler.v1.RecordAlarm'):
    assert fails(table.on[name], timed(name), state, 'ctx') == ('no-answer', {}), name
";
    run(OFFER, "offer", &format!("{silent}{aggregate}"));
    let policy = "\
table = dispatch.new_offer_deadline_dispatch(silent(logic.OfferDeadline))
for name, react in table.on.items():
    assert fails(react, timed(name), 'ctx') == ('no-answer', {}), name
";
    run(OFFER, "policy-offer-deadline", &format!("{silent}{policy}"));
    let none_named = "\
table = dispatch.new_ledger_dispatch(silent(logic.Ledger))
assert table.on['kinds.v1.Raw'](Payload('kinds.v1.Raw'), table.args[2].factory(), 'ctx') == []
";
    run(
        &["kinds/v1/kinds.proto"],
        "ledger",
        &format!("{silent}{none_named}"),
    );
}

/// Why: nothing awaits an aggregate's or a policy's function. An `async` one would fail at
/// its first message, long after the start; the start says so, and names it.
#[test]
fn an_async_function_of_an_aggregate_or_a_policy_is_refused_at_the_start() {
    let policy = "\
class Late(logic.OfferDeadline):
    def offer_made(self, event, ctx): ...
    async def offer_accepted(self, event, ctx): ...
told = fails(dispatch.new_offer_deadline_dispatch, Late())
assert told == ('FUNCTION_ASYNC', {'function': 'Late.offer_accepted'}), told
";
    run(OFFER, "policy-offer-deadline", policy);
    let aggregate = "\
import inspect
late = type('Late', (logic.PlayerAggregate,), {
    name: (lambda self, *args: ...) for name in vars(logic.PlayerAggregate) if name[0] != '_'
})
async def apply(self, state, event, page): ...
late.apply_move_decided = apply
told = fails(dispatch.new_player_aggregate_dispatch, late())
assert told == ('FUNCTION_ASYNC', {'function': 'Late.apply_move_decided'}), told
";
    run(BLACKJACK, "player", aggregate);
}

/// Why: an alarm is the library's to address, so that a cancel finds its alarm: the
/// dispatch passes it on as it is, and takes nothing that the policy does not send.
#[test]
fn a_policys_alarms_go_out_as_they_are_and_nothing_undeclared_does() {
    run(
        OFFER,
        "policy-offer-deadline",
        "\
class Deadline(logic.OfferDeadline):
    def offer_made(self, event, ctx):
        return [d.alarm(ctx, 'end', event.open_until)]
    def offer_accepted(self, event, ctx):
        return [d.cancel_alarm(ctx, 'end')] if ctx else [('root', event)]
table = dispatch.new_offer_deadline_dispatch(Deadline(), 'second')
assert table.args == ('second',), table.args
until = library.Message(at='then')
made, accepted = (table.on[f'offer.v1.{name}'] for name in ('OfferMade', 'OfferAccepted'))
assert made(Payload('offer.v1.OfferMade', open_until=until), 'root') == [Alarm('end')]
assert accepted(Payload('offer.v1.OfferAccepted'), 'root') == [CancelledAlarm('end')]
told = fails(accepted, Payload('offer.v1.OfferAccepted'), None)
assert told == ('output-not-declared', {'type': 'OfferAccepted'}), told
",
    );
}

/// A reactor's logic, whose functions are `{def}`.
const BOOKER: &str = "\
import asyncio
from types import SimpleNamespace

class Booker(logic.ShipmentBooker):
    {def} order_placed_verdict(self, event, ctx):
        if ctx == 'owing nothing':
            return Skip()
        return Skip([('order', d.RecordBooking())]) if ctx == 'done' else Deliver()
    {def} order_placed(self, event, ctx):
        assert type(event) is d.OrderPlaced
        return [('stock', d.ReserveStock()), ('order', d.RecordBooking())]
    {def} refused_verdict(self, command, refusal, event, ctx):
        return Skip(d.RecordStockShort()) if ctx.done else Deliver()
    {def} refused(self, command, refusal, event, ctx):
        assert type(command) is d.ReserveStock and type(refusal) is d.OutOfStock
        return None if event is None else d.RecordStockShort()

def ran(answer):
    return asyncio.run(answer) if asyncio.iscoroutine(answer) else answer

table = dispatch.new_shipment_booker_dispatch(Booker())
names = lambda outputs: [(arm, root, type(m).__name__) for arm, root, m in outputs]
PLACED = 'booking.v1.OrderPlaced'
assert table.args == ('shipment-booker',) and not table.idempotent
acted = ran(table.on[PLACED](Payload(PLACED), 'ctx'))
assert names(acted) == [('command', 'stock', 'ReserveStock'), ('fact', 'order', 'RecordBooking')], acted
assert ran(table.verdicts[PLACED](Payload(PLACED), 'ctx')) == Deliver()
skipped = ran(table.verdicts[PLACED](Payload(PLACED), 'done'))
assert names(skipped.owed) == [('fact', 'order', 'RecordBooking')], skipped

assert ran(table.verdicts[PLACED](Payload(PLACED), 'owing nothing')) == Skip([])

def refusal(led, done=False, answer=table.refused):
    given = Payload('booking.v1.ReserveStock'), Payload('booking.v1.OutOfStock')
    event = None if led is None else Payload(led)
    return ran(answer(*given, SimpleNamespace(event=event, done=done)))

assert type(refusal(PLACED)).__name__ == 'RecordStockShort'
assert refusal(None) is None and refusal('io.angzarr.v1.StreamDeleted') is None
assert refusal(PLACED, answer=table.refused_verdict) == Deliver()
owed = refusal(PLACED, done=True, answer=table.refused_verdict).owed
assert type(owed).__name__ == 'RecordStockShort', owed
assert table.verdicts['io.angzarr.v1.StreamDeleted'](None, 'ctx') == Deliver()
";

/// Why: a reactor acts outside, and a verdict that is lost or an owed message that is not
/// sent is an act done twice, or half. A plain function and an `async` one, whose answer is
/// there only once it is awaited, come to the same: each output in its arm, what a `Skip`
/// owes too, and one bare fact for a refusal.
#[test]
fn a_reactors_acts_and_verdicts_answer_alike_plain_and_async() {
    for def in ["def", "async def"] {
        run(BOOKING, "shipment-booker", &BOOKER.replace("{def}", def));
    }
}

/// Why: most reactors act and send nothing back, and end without an answer. One of them
/// failed after it had acted, was handed its event again and acted once more, until the
/// event was a dead letter. Its names are its messages', which are named as things of the
/// library's are.
#[test]
fn a_reactor_that_sends_nothing_answers_nothing() {
    for def in ["def", "async def"] {
        let script = "\
import asyncio
rung = []
class Ringer(logic.Ringer):
    {def} sold_verdict(self, event, ctx):
        return d.AngzarrSkip() if ctx == 'done' else d.AngzarrDeliver()
    {def} skip_verdict(self, event, ctx):
        assert type(event) is d.Skip and d.Skip is not d.AngzarrSkip
        return d.AngzarrDeliver()
    {def} deliver_verdict(self, event, ctx):
        return d.AngzarrDeliver()
    {def} sold(self, event, ctx):
        rung.append(type(event).__name__)
    skip = deliver = sold
    {def} stream_deleted(self, ctx):
        rung.append('deleted')
    {def} stream_ended(self, ctx):
        rung.append('ended')
def ran(answer):
    return asyncio.run(answer) if asyncio.iscoroutine(answer) else answer
table = dispatch.new_ringer_dispatch(Ringer())
for name in ('bell.v1.Sold', 'bell.v1.Skip', 'bell.v1.Deliver'):
    assert ran(table.verdicts[name](Payload(name, mood=0, moods={}), 'ctx')) == Deliver()
    assert ran(table.on[name](Payload(name, mood=0, moods={}), 'ctx')) == []
assert ran(table.verdicts['bell.v1.Sold'](Payload('bell.v1.Sold', mood=0, moods={}), 'done')) == Skip([])
for name in ('StreamDeleted', 'StreamEnded'):
    assert ran(table.on[f'io.angzarr.v1.{name}'](None, 'ctx')) == []
assert rung == ['Sold', 'Skip', 'Deliver', 'deleted', 'ended'], rung
";
        run(BELL, "reactor-ringer", &script.replace("{def}", def));
    }
}

/// Why: what an author sets by mistake was recorded otherwise and in silence: of two
/// members of a oneof the wire holds one, and a member of another enum is the number that
/// it has there.
#[test]
fn a_value_that_the_wire_would_change_is_refused() {
    run(
        BELL,
        "agg-till",
        "\
both = {'message': 'Sold', 'fields': 'name, card'}
assert fails(lambda: d.Sold(name='a', card=5)) == ('oneof-set-twice', both)
assert fails(lambda: d.Sold(name='', card=0)) == ('oneof-set-twice', both)
assert 'Only one of ``name`` and ``card`` may be set.' in d.Sold.__doc__, d.Sold.__doc__
sold = d.Sold(card=0, mood=d.Mood.SAD, moods={'a': d.Mood.GLAD})
assert dispatch._from_Sold(sold).mood == 2
other = lambda name: ('enum-member-of-another', {'field': f'bell.v1.{name}', 'given': 'LineKind'})
soft = d.LineKind.SOFT
assert fails(dispatch._from_Sold, d.Sold(mood=soft)) == other('Sold.mood')
assert fails(dispatch._from_Sold, d.Sold(moods={'a': soft})) == other('Sold.moods')
assert fails(dispatch._from_Sell, d.Sell(mood=soft)) == other('Sell.mood')
told = fails(dispatch._from_Sell, d.Sell(lines=(soft, d.Mood.SAD)))
assert told == ('enum-member-of-another', {'field': 'bell.v1.Sell.lines', 'given': 'Mood'}), told
",
    );
}

/// Why: each act of a reactor declared idempotent may be done again, and the library
/// refuses a verdict that nobody asks.
#[test]
fn a_reactor_declared_idempotent_has_no_verdict() {
    run(
        BOOKING,
        "parcel-labeller",
        "\
assert not [name for name in vars(logic.ParcelLabeller) if 'verdict' in name]
class Labeller(logic.ParcelLabeller):
    def order_placed(self, event, ctx):
        return []
table = dispatch.new_parcel_labeller_dispatch(Labeller())
assert table.idempotent and not table.verdicts
assert table.on['booking.v1.OrderPlaced'](Payload('booking.v1.OrderPlaced'), 'ctx') == []
",
    );
}

/// Why: a sender that is newer than the project may know an enum's number that it does
/// not. In the author's code it would be a crash without a word; it is a message that
/// cannot be read, as in Rust, and the field is named.
#[test]
fn a_number_that_an_enum_does_not_know_makes_its_message_unreadable() {
    run(
        BLACKJACK,
        "player",
        "\
known = dispatch._to_Card(library.Message(rank=1, suit=2))
assert known == d.Card(rank=1, suit=d.Suit.DIAMONDS), known
code, extras = fails(dispatch._to_Card, library.Message(rank=1, suit=9))
assert code == 'undecodable', code
assert extras == {'/io.angzarr.examples.v1.Card': 'suit: 9 is not a valid Suit'}, extras
",
    );
}

/// Why: the library runs every coroutine of a projector's on one loop, so that what the
/// logic opens there lives on. The dispatch hands it over and runs none itself.
#[test]
fn a_projectors_coroutine_is_the_librarys_to_run() {
    run(
        DUO,
        "projector-duo-view",
        "\
import asyncio
seen = []
class View(logic.DuoView):
    def left_moved(self, event, ctx):
        seen.append(('plain', type(event), ctx))
    async def right_moved(self, event, ctx):
        seen.append(('async', type(event), ctx))
table = dispatch.new_duo_view_dispatch(View())
assert table.on['duo.v1.LeftMoved'](None, Payload('duo.v1.LeftMoved'), 'ctx') is None
later = table.on['duo.v1.RightMoved'](None, Payload('duo.v1.RightMoved'), 'ctx')
assert seen == [('plain', d.LeftMoved, 'ctx')], seen
asyncio.run(later)
assert seen[1:] == [('async', d.RightMoved, 'ctx')], seen
",
    );
}

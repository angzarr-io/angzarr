//! The Python scaffold of every component kind (decision 14.50): a
//! projector over several source aggregates with an async logic, a policy and
//! a process manager each with its one refusal callback, typed refusals
//! (several to a command, each an OK answer whose body is the refusal, the
//! aggregate's rejection codes as a Reason enum) and each emits cardinality,
//! the component's name from the proto (`component_name`, no default). Each generated file sits behind
//! angzarr-client-python's public API, so a hand-written one replaces it:
//! the generated code imports nothing else of the client.

use crate::common;

use angzarr_codegen::{
    CodegenError, Existing, MarkupError, Owner, ProtoInput, PythonApp, ScaffoldFile, complete,
    refusal_key, scaffold_python,
};
use common::*;

use test_dir::TestDir;

const LEDGER: &str = "io/angzarr/examples/v1/ledger.proto";
const POLICIES: &str = "io/angzarr/examples/v1/policies.proto";
const BUY_IN: &str = "io/angzarr/examples/v1/buy_in.proto";
const TABLE: &str = "io/angzarr/examples/v1/table.proto";
const TILL: &[&str] = &["pyshop/v1/till.proto"];
const KINDS: &str = "kinds/v1/kinds.proto";
const BARE: &[&str] = &["bare/v1/bare.proto"];

fn app(aggregate: &str) -> PythonApp {
    PythonApp {
        aggregate: aggregate.to_string(),
        protos: ProtoInput::Directory("proto".to_string()),
        rules_version: "0.1.0".to_string(),
    }
}

fn blackjack(file: &str, aggregate: &str) -> Vec<ScaffoldFile> {
    scaffold_python(&descriptors(BLACKJACK), &[file], &app(aggregate))
        .unwrap_or_else(|e| panic!("{file} as {aggregate}: {e:?}"))
}

/// The source of the file of `files` the scaffold writes whose path ends
/// with `suffix`.
fn source<'a>(files: &'a [ScaffoldFile], suffix: &str) -> &'a str {
    &files
        .iter()
        .filter(|f| matches!(f.owner, Owner::User | Owner::Generated))
        .find(|f| f.path.ends_with(suffix))
        .unwrap_or_else(|| {
            panic!(
                "no {suffix}: {:?}",
                files.iter().map(|f| &f.path).collect::<Vec<_>>()
            )
        })
        .source
}

/// `text` with every run of whitespace one space and black's line
/// splitting undone (`(\n    a,\n)` as `(a)`), so a pin holds whatever
/// the width puts on a line.
fn flat(text: &str) -> String {
    let spaced = text.split_whitespace().collect::<Vec<_>>().join(" ");
    spaced
        .replace("( ", "(")
        .replace(" )", ")")
        .replace(",)", ")")
        .replace("{ ", "{")
        .replace(" }", "}")
        .replace(",}", "}")
}

fn assert_has(text: &str, expected: &[&str]) {
    let flattened = flat(text);
    for e in expected {
        assert!(flattened.contains(&flat(e)), "{e}:\n{text}");
    }
}

// ------------------------------------------------------------ projector

/// The wallet ledger: a projector of the wallet's events, named by its
/// `component_name` (decision 14.96: a spec projector has one source).
fn ledger() -> Vec<ScaffoldFile> {
    blackjack(LEDGER, "projector-wallet-ledger")
}

/// The kinds' ledger view: one projector of two source aggregates, its sources
/// derived from the owners of the events it names.
fn view() -> Vec<ScaffoldFile> {
    scaffold_python(
        &descriptors(&[KINDS]),
        &[KINDS],
        &app("projector-ledger-view"),
    )
    .unwrap()
}

#[test]
fn test_a_projector_is_scaffolded_under_its_component_name() {
    let files = ledger();
    let package = "src/angzarr_projector_wallet_ledger";
    for (path, owner) in [
        (format!("{package}/_gen/logic.py"), Owner::Generated),
        (
            format!("{package}/default_wallet_ledger_projection.py"),
            Owner::User,
        ),
        (format!("{package}/_gen/domain.py"), Owner::Generated),
        (format!("{package}/_gen/main.py"), Owner::Generated),
        (format!("{package}/__main__.py"), Owner::User),
        (
            format!("{package}/_gen/io/angzarr/examples/v1/wallet_ledger_projection_angzarr.py"),
            Owner::Generated,
        ),
    ] {
        let found = files.iter().find(|f| f.path == path);
        assert_eq!(found.map(|f| f.owner), Some(owner), "{path}");
    }
}

#[test]
fn test_a_projectors_logic_projects_each_event_of_every_source_asynchronously() {
    let files = view();
    let logic = source(&files, "/logic.py");
    assert!(logic.contains("    PageContext,\n"), "{logic}");
    assert!(!logic.contains("CommandContext"), "{logic}");
    assert_has(
        logic,
        &[
            "class LedgerView(ABC):",
            "async def project_posted(self, projection: LedgerView, \
             event: Posted, ctx: PageContext) -> LedgerView: ...",
            "async def project_audited(self, projection: LedgerView, \
             event: Audited, ctx: PageContext) -> LedgerView: ...",
        ],
    );
    let implementation = implementation(&files).source.as_str();
    assert_has(
        implementation,
        &[
            "class DefaultLedgerView(LedgerView):",
            "async def project_posted(self, projection: LedgerView, \
             event: Posted, ctx: PageContext) -> LedgerView: \
             raise NotImplementedError # TODO: project Posted",
        ],
    );
}

#[test]
fn test_a_projectors_dispatch_folds_both_sources_through_its_coroutines() {
    let files = view();
    let dispatch = source(&files, "ledger_view_angzarr.py");
    assert_has(
        dispatch,
        &[
            "def new_ledger_view_dispatch(logic: LedgerView) -> _az.ProjectorDispatch:",
            "dispatch = _az.ProjectorDispatch(\"projector-ledger-view\", _kinds.LedgerView)",
            "dispatch.for_aggregates(\"ledger\", \"audit\")",
            "projected = _run(logic.project_posted(_to_ledger_view(projection), event, ctx))",
            "projection.CopyFrom(_from_ledger_view(projected))",
            "dispatch.on_event(\"kinds.v1.Posted\", _project_posted)",
            "dispatch.on_event(\"kinds.v1.Audited\", _project_audited)",
            "return asyncio.run_coroutine_threadsafe(coroutine, _LOOP).result()",
        ],
    );
    let main = source(&files, "/main.py");
    assert_has(
        main,
        &["host.add_projector(new_ledger_view_dispatch(ledger_view), DESCRIPTOR)"],
    );
}

/// A map field is a dict of the plain type, converted entry by entry.
#[test]
fn test_a_map_field_is_a_dict_of_its_plain_type() {
    let files = ledger();
    let domain = source(&files, "/domain.py");
    assert_has(
        domain,
        &[
            "from dataclasses import dataclass, field",
            "wallets: dict[str, WalletLedgerRow] = field(default_factory=dict)",
            "@dataclass(frozen=True) class WalletLedgerRow:",
            "from angzarr_client.router import PageContext as PageContext",
        ],
    );
    assert!(!domain.contains("CommandContext"), "{domain}");
    // A map's entry is no plain type of its own.
    assert!(!domain.contains("Entry"), "{domain}");
    let dispatch = source(&files, "wallet_ledger_projection_angzarr.py");
    assert_has(
        dispatch,
        &[
            "wallets={k: _to_wallet_ledger_row(v) for k, v in pb.wallets.items()},",
            "wallets={k: _from_wallet_ledger_row(v) for k, v in value.wallets.items()},",
        ],
    );
}

/// A command declaring no emits records no events (decision 14.146: empty
/// means none, never "any of its aggregate's events"), however many events
/// its aggregate has: it returns None.
#[test]
fn test_a_command_with_no_emits_returns_none_whatever_its_aggregates_events() {
    let files = scaffold_python(
        &descriptors(&["kinds/v1/kinds.proto"]),
        &["kinds/v1/kinds.proto"],
        &app("ledger"),
    )
    .unwrap();
    assert_has(
        source(&files, "/logic.py"),
        &["def raw(self, cmd: Raw, state: LedgerState, ctx: CommandContext) -> None: ..."],
    );
}

#[test]
fn test_a_command_with_no_emits_of_an_aggregate_with_no_events_returns_none() {
    let files = scaffold_python(&descriptors(BARE), BARE, &app("bare")).unwrap();
    assert_has(
        source(&files, "/logic.py"),
        &[
            "def touch(self, cmd: Touch, state: BareState, ctx: CommandContext) -> None: ...",
            "def tap(self, cmd: Tap, state: BareState, ctx: CommandContext) -> None | TapRefused: ...",
        ],
    );
}

// --------------------------------------------------------------- policy

/// table -> player: each TurnStarted becomes the player's commands, each
/// its target root.
fn table_player() -> Vec<ScaffoldFile> {
    blackjack(POLICIES, "policy-table-player")
}

/// A policy's reaction answers exactly what it declares it sends
/// (decision 14.126): the wallet's policy to the table sends a SeatPlayer,
/// never a JoinTable, the table's other command, nor the wallet's own
/// RefundCaptured, which only its refusal callback answers.
#[test]
fn test_a_policys_logic_reacts_to_each_event_with_its_sends() {
    let files = buyin_python("policy-wallet-table");
    let logic = source(&files, "/logic.py");
    assert_has(
        logic,
        &[
            "class WalletTablePolicy(ABC):",
            "def captured(self, event: Captured, source: bytes, ctx: PageContext) \
             -> list[tuple[bytes, SeatPlayer]]: ...",
        ],
    );
    for import in ["    SeatPlayer,\n", "    PageContext,\n", "    Captured,\n"] {
        assert!(logic.contains(import), "{import}:\n{logic}");
    }
    assert!(!logic.contains("JoinTable"), "{logic}");
    assert!(!logic.contains("WalletTablePolicy,"), "{logic}");
    let domain = source(&files, "/domain.py");
    assert_has(
        domain,
        &[
            "@dataclass(frozen=True) class SeatPlayer:",
            "from angzarr_client.router import PageContext as PageContext",
        ],
    );
    assert!(!domain.contains("class JoinTable:"), "{domain}");
}

/// A type its events and its target's commands both reach (`Card`, its
/// `Suit`) is declared, and converted, once: the commands are read from
/// the same protos as the events.
#[test]
fn test_a_policys_shared_types_are_declared_and_converted_once() {
    let files = table_player();
    let domain = source(&files, "/domain.py");
    for class in ["class Card:", "class Suit(enum.IntEnum):"] {
        assert_eq!(domain.matches(class).count(), 1, "{class}:\n{domain}");
    }
    let dispatch = source(&files, "table_player_policy_angzarr.py");
    for converter in ["def _to_card(pb)", "def _from_card(value"] {
        assert_eq!(
            dispatch.matches(converter).count(),
            1,
            "{converter}:\n{dispatch}"
        );
    }
}

/// A policy's dispatch addresses each output it sends to its root, a
/// command as a command and a fact as a fact (decision 14.69), declares
/// what it sends as its descriptor does (decision 14.126), registers each
/// reaction with the aggregate that records its event, and knows no output
/// it does not send: the wallet's policy to the table sends a command, the
/// buy-in's to the wallet a fact.
#[test]
fn test_a_policys_dispatch_addresses_each_output_to_its_root() {
    let files = buyin_python("policy-wallet-table");
    let dispatch = source(&files, "wallet_table_policy_angzarr.py");
    assert!(
        dispatch.contains(
            "def new_wallet_table_policy_dispatch(logic: WalletTablePolicy) -> _az.PolicyDispatch:\n"
        ),
        "{dispatch}"
    );
    assert_has(
        dispatch,
        &[
            "from angzarr_client.proto.io.angzarr.v1 import types_pb2 as _t",
            "dispatch = _az.PolicyDispatch(\"policy-wallet-table\", \"table\")",
            "dispatch.sending(\"buyin.v1.SeatPlayer\", \"buyin.v1.RefundCaptured\")",
            "uuid = _t.UUID(value=root)",
            "return _outputs(logic.captured(event, source, ctx))",
            "_COMMANDS = {_d.SeatPlayer: _from_seat_player,}",
            "outputs.append(_az.command(uuid, to_wire(output)))",
            "outputs.append(_az.fact(uuid, _SENT_FACTS[type(output)](output)))",
            "dispatch.on_event(\"wallet\", \"buyin.v1.Captured\", _captured)",
        ],
    );
    for gone in ["JoinTable", "CommandBook", "cover=", "_az.pack("] {
        assert!(!dispatch.contains(gone), "{gone}:\n{dispatch}");
    }
    let main = source(&files, "/main.py");
    assert_has(
        main,
        &["host.add_policy(new_wallet_table_policy_dispatch(wallet_table_policy), DESCRIPTOR)"],
    );
    let files = buyin_python("policy-buyin-wallet");
    let dispatch = source(&files, "buy_in_wallet_policy_angzarr.py");
    assert_has(
        dispatch,
        &[
            "dispatch = _az.PolicyDispatch(\"policy-buyin-wallet\", \"wallet\")",
            "dispatch.sending(\"buyin.v1.CaptureHeld\")",
            "return _outputs(logic.buy_in_held(event, source, ctx))",
            "_COMMANDS = {}",
            "_SENT_FACTS = {_d.CaptureHeld: _from_capture_held,}",
            "dispatch.on_event(\"buyin\", \"buyin.v1.BuyInHeld\", _buy_in_held)",
        ],
    );
    for unsent in ["Deposit", "_d.Hold:", "RefundCaptured"] {
        assert!(!dispatch.contains(unsent), "{unsent}:\n{dispatch}");
    }
    assert_parses("buy_in_wallet_policy_angzarr.py", dispatch);
}

// ------------------------------------------------------ process manager

/// The toy buy-in's process manager (`tests/fixtures/buyin`): it handles the
/// table's SeatRequested and the wallet's Held, records its own events, and
/// sends the wallet a Hold (a command, refused with InsufficientFunds) and
/// RecordBuyInRefused (a fact).
fn buy_in_manager() -> Vec<ScaffoldFile> {
    buyin_python("pmg-buyin")
}

/// A process manager is an event handler with its own state and stream
/// (decision 14.118): its logic reacts to each event of another aggregate
/// it handles, on its state, answering its `Reaction` (its own events and
/// what it sends); folds each of its own events; and, since a command it
/// sends can refuse, has its one required refusal callback, answering the
/// same way (decision 14.140). It takes no command and no fact.
#[test]
fn test_a_process_managers_logic_reacts_to_each_handled_event() {
    let files = buy_in_manager();
    let logic = source(&files, "/logic.py");
    assert_has(
        logic,
        &[
            "BuyIn: the pmg-buyin process manager's logic, for ``buyin.v1.BuyInState``",
            "class BuyIn(ABC):",
            "def held(self, event: Held, state: BuyInState, ctx: PageContext) -> Reaction: ...",
            "def seat_requested(self, event: SeatRequested, state: BuyInState, ctx: PageContext) \
             -> Reaction: ...",
            "def refused(self, command: Hold, refusal: InsufficientFunds, state: BuyInState, \
             ctx: RefusalContext) -> Reaction: ...",
            "def apply_buy_in_started(self, state: BuyInState, event: BuyInStarted) \
             -> BuyInState: ...",
            "def apply_buy_in_failed(self, state: BuyInState, event: BuyInFailed) \
             -> BuyInState: ...",
        ],
    );
    for gone in ["CommandContext", "cmd:", "fact:"] {
        assert!(!logic.contains(gone), "{gone}:\n{logic}");
    }
    let implementation = implementation(&files).source.as_str();
    assert_has(
        implementation,
        &[
            "class DefaultBuyIn(BuyIn):",
            "ctx: RefusalContext) -> Reaction: raise NotImplementedError \
             # TODO: answer the refusal",
            "ctx: PageContext) -> Reaction: raise NotImplementedError # TODO: react to Held",
        ],
    );
    let domain = source(&files, "/domain.py");
    assert_has(
        domain,
        &[
            "The pmg-buyin process manager's messages as plain Python",
            "from angzarr_client.router import Bug as Bug",
            "from angzarr_client.router import PageContext as PageContext",
            "from angzarr_client.router import Reaction as Reaction",
            "from angzarr_client.router import RefusalContext as RefusalContext",
            "@dataclass(frozen=True) class Hold:",
            "@dataclass(frozen=True) class RecordBuyInRefused:",
            "@dataclass(frozen=True) class InsufficientFunds:",
            "@dataclass(frozen=True) class SeatRequested:",
        ],
    );
    for gone in ["CommandContext", "Compensation"] {
        assert!(!domain.contains(gone), "{gone}:\n{domain}");
    }
    assert_parses("logic.py", logic);
    assert_parses("domain.py", domain);
}

/// A process manager's dispatch is the client's `ProcessManagerDispatch`
/// over a rebuilder of its own events: each reaction decodes its event,
/// hands it the state as folded, and converts its `Reaction` back (its own
/// events to the wire, each output to its root in the arm its destination
/// declares); its one refusal callback unpacks the command it sent and the
/// typed refusal (a bug for any other) and answers the same way. It is
/// served on ProcessManagerService (`add_process_manager`).
#[test]
fn test_a_process_managers_dispatch_answers_its_events_and_outputs() {
    let files = buy_in_manager();
    let dispatch = source(&files, "buy_in_angzarr.py");
    assert_has(
        dispatch,
        &[
            "from angzarr_client.proto.io.angzarr.v1 import types_pb2 as _t",
            "def new_buy_in_dispatch(logic: BuyIn) -> _az.ProcessManagerDispatch:",
            "rebuilder = _az.Rebuilder(_buy_in.BuyInState)",
            "rebuilder.apply_with_context(\"buyin.v1.BuyInStarted\", _apply_buy_in_started)",
            "dispatch = _az.ProcessManagerDispatch(\"pmg-buyin\", \"buyin\", rebuilder)",
            "event = _to_seat_requested(_decode(_buy_in.SeatRequested(), payload))",
            "return _reaction(logic.seat_requested(event, _to_buy_in_state(state), ctx))",
            "dispatch.on_event(\"buyin.v1.SeatRequested\", _seat_requested)",
            "dispatch.on_event(\"buyin.v1.Held\", _held)",
            "return _az.Reaction(events=_wire(result.events), outputs=_outputs(result.outputs))",
            "return [_EVENTS[type(event)](event) for event in result or ()]",
            "_COMMANDS = {_d.Hold: _from_hold,}",
            "_SENT_FACTS = {_d.RecordBuyInRefused: _from_record_buy_in_refused,}",
            "uuid = _t.UUID(value=root)",
            "outputs.append(_az.command(uuid, to_wire(output)))",
            "outputs.append(_az.fact(uuid, _SENT_FACTS[type(output)](output)))",
            "_SENT_COMMANDS = {\"buyin.v1.Hold\": (_wallet.Hold, _to_hold),}",
            "_TYPED_REFUSALS = {\"buyin.v1.InsufficientFunds\": (_wallet.InsufficientFunds, \
             _to_insufficient_funds),}",
            "def _refused(command, refusal, state, ctx):",
            "command = _sent_command(command)",
            "typed = _typed_refusal(refusal)",
            "return _reaction(logic.refused(command, typed, _to_buy_in_state(state), ctx))",
            "dispatch.on_refused(_refused)",
            "raise _az.Bug(\"refused-command-unknown\")",
            "raise _az.Bug(\"refusal-without-object\")",
            "raise _az.Bug(\"refusal-unknown\")",
            "a reaction's ``Reaction``, its own events into the events it records",
            "The refusal of a command it sent is converted into its one callback's",
        ],
    );
    // What it reads and sends is its descriptor's, not its table's.
    for gone in ["sending(", "on_command", "on_fact", "_decided"] {
        assert!(!dispatch.contains(gone), "{gone}:\n{dispatch}");
    }
    assert_parses("buy_in_angzarr.py", dispatch);
    let main = source(&files, "/main.py");
    assert_has(
        main,
        &[
            "angzarr-pmg-buyin: the pmg-buyin process manager as an angzarr-embedded child",
            "host.add_process_manager(new_buy_in_dispatch(buy_in), DESCRIPTOR)",
        ],
    );
}

/// The spec's buy-in process manager (blackjack's `pmg-buy-in`) is
/// generated whole: every Python file parses, its callback takes the choice
/// of each command it sends that can refuse, and it is served as a process
/// manager.
#[test]
fn test_the_spec_process_manager_is_generated() {
    let files = blackjack(BUY_IN, "pmg-buy-in");
    for f in files
        .iter()
        .filter(|f| f.owner != Owner::External && f.path.ends_with(".py"))
    {
        assert_parses(&f.path, &f.source);
    }
    assert_has(
        source(&files, "/logic.py"),
        &["def refused(self, command: HoldFunds | ConfirmSeat, \
           refusal: InsufficientFunds | SeatNotConfirmable,"],
    );
    assert_has(
        source(&files, "/main.py"),
        &["host.add_process_manager(new_buy_in_dispatch(buy_in), DESCRIPTOR)"],
    );
}

/// `--missing` completes a process manager's implementation as an
/// aggregate's: a reaction keyed by the event it takes (past its state), a
/// fold by its event, and the one refusal callback by its name.
#[test]
fn test_complete_adds_a_process_managers_absent_methods() {
    let fresh = implementation(&buy_in_manager()).clone();
    let kept = complete(&fresh, &fresh.source, Existing::Complete).unwrap();
    assert_eq!(kept.completed, None);
    let mut without = fresh.source.clone();
    let mut removed = Vec::new();
    for name in ["held", "refused", "apply_buy_in_failed"] {
        let at = without
            .find(&format!("\n    def {name}("))
            .unwrap_or_else(|| panic!("{name}:\n{without}"));
        let end = without[at + 1..]
            .find("\n    def ")
            .map_or(without.len(), |next| at + 1 + next);
        removed.push(without[at..end].to_string());
        without.replace_range(at..end, "");
    }
    let added = complete(&fresh, &without, Existing::Complete).unwrap();
    let completed = added.completed.expect("the absent methods added");
    for method in &removed {
        assert!(completed.contains(method.trim()), "{method}:\n{completed}");
    }
    let reported = complete(&fresh, &without, Existing::Keep).unwrap();
    assert_eq!(reported.completed, None);
    assert_eq!(
        reported.notes.lacks,
        vec!["held", "refused", "apply_buy_in_failed"]
    );
}

/// A process manager sending nothing that can refuse has no refusal
/// callback (C-0861): none in its logic, its plain types or its dispatch.
/// Its handled event, of another package, is imported from that package's
/// module, and it sends nothing: its outputs' tables are empty.
#[test]
fn test_a_process_manager_sending_nothing_refusable_has_no_refusal_callback() {
    const CROSSPM: &[&str] = &[
        "crosspm/orders/v1/orders.proto",
        "crosspm/shipping/v1/shipping.proto",
    ];
    let files = scaffold_python(&descriptors(CROSSPM), CROSSPM, &app("pmg-shipping"))
        .unwrap_or_else(|e| panic!("{e:?}"));
    let logic = source(&files, "/logic.py");
    assert_has(
        logic,
        &[
            "def order_placed(self, event: OrderPlaced, state: ShippingState, ctx: PageContext) \
           -> Reaction: ...",
        ],
    );
    let domain = source(&files, "/domain.py");
    assert_has(
        domain,
        &["from angzarr_client.router import Reaction as Reaction"],
    );
    let dispatch = source(&files, "shipping_angzarr.py");
    assert_has(
        dispatch,
        &[
            "_COMMANDS = {}",
            "_SENT_FACTS = {}",
            "dispatch.on_event(\"crosspm.orders.v1.OrderPlaced\", _order_placed)",
        ],
    );
    for (text, gone) in [
        (logic, "refused("),
        (logic, "RefusalContext"),
        (domain, "RefusalContext"),
        (dispatch, "on_refused"),
        (dispatch, "_typed_refusal"),
        (dispatch, "_sent_command"),
    ] {
        assert!(!text.contains(gone), "{gone}:\n{text}");
    }
    assert_parses("shipping_angzarr.py", dispatch);
}

// ------------------------------------------------ refusals, lists

fn till() -> Vec<ScaffoldFile> {
    scaffold_python(&descriptors(TILL), TILL, &app("till")).unwrap()
}

/// A decision returns a list of its events (decision 14.75; C-0797) or one
/// of its typed refusals, several to a command.
#[test]
fn test_a_decision_returns_a_list_or_one_of_its_refusals() {
    let files = till();
    let logic = source(&files, "/logic.py");
    assert_has(
        logic,
        &[
            "def charge(self, cmd: Charge, state: TillState, ctx: CommandContext) \
             -> list[Charged] | TillRefused | CardDeclined: ...",
            "def refund(self, cmd: Refund, state: TillState, ctx: CommandContext) \
             -> list[Refunded] | TillRefused: ...",
            "def settle(self, cmd: Settle, state: TillState, ctx: CommandContext) \
             -> list[Charged | Refunded]: ...",
            "def open(self, cmd: Open, state: TillState, ctx: CommandContext) \
             -> list[Charged | Refunded]: ...",
            "def close(self, cmd: Close, state: TillState, ctx: CommandContext) \
             -> list[Charged | Refunded] | Unbalanced: ...",
            "def cash_counted(self, fact: CashCounted, state: TillState, ctx: CommandContext) \
             -> list[Refunded]: ...",
        ],
    );
}

/// The dispatch answers a returned refusal as the client's `Refused`, the
/// refusal on the wire and nothing else: a refusal is an OK answer whose
/// body is the refusal (decision 14.95), with no status.
#[test]
fn test_the_dispatch_refuses_with_a_returned_typed_refusal() {
    let files = till();
    let dispatch = source(&files, "till_angzarr.py");
    assert_has(
        dispatch,
        &[
            "_REFUSALS = {_d.TillRefused: _from_till_refused, _d.CardDeclined: _from_card_declined, _d.Unbalanced: _from_unbalanced,}",
            "to_wire = _REFUSALS.get(type(result))",
            "raise _az.Refused(to_wire(result))\n",
            "return _wire(result)",
            "return _decided(logic.charge(cmd, _to_till_state(state), cctx))",
            // A command refusing nothing answers its events as they are.
            "return _wire(logic.settle(cmd, _to_till_state(state), cctx))",
            // A fact answers the events it records, never a record of itself.
            "return _wire(logic.cash_counted(fact, _to_till_state(state), cctx))",
            "dispatch.on_fact(\"pyshop.v1.CashCounted\", _on_cash_counted)",
        ],
    );
    for gone in ["EventBook", "FactRecord", "_book(", "pages.add()"] {
        assert!(!dispatch.contains(gone), "{gone}:\n{dispatch}");
    }
    // No status travels with a refusal, and nothing sets one afterwards.
    assert!(!dispatch.contains("status"), "{dispatch}");
    assert!(!dispatch.contains(".grpc"), "{dispatch}");
}

/// A refusal's codes are its Reason enum, each value by its name without
/// the enum's prefix (the ErrorInfo.reason on the wire); its diagnostic
/// key is the refusal's full name and its reason, its args its set fields;
/// it has no status (a refusal is an OK answer, decision 14.95).
#[test]
fn test_a_refusals_reason_enum_is_its_rejection_code() {
    let files = till();
    let domain = source(&files, "/domain.py");
    assert_has(
        domain,
        &[
            "class TillRefusedReason(enum.IntEnum): UNSPECIFIED = 0 TILL_CLOSED = 1 OVER_LIMIT = 2",
            "reason: TillRefusedReason = TillRefusedReason.UNSPECIFIED",
            "limit: int | None = None",
            "def key(self) -> str:",
            "return {TillRefusedReason.TILL_CLOSED: \"pyshop-v1-tillrefused-till-closed\", \
             TillRefusedReason.OVER_LIMIT: \"pyshop-v1-tillrefused-over-limit\",}\
             .get(self.reason, \"pyshop-v1-tillrefused\")",
            "def args(self) -> dict[str, object]:",
        ],
    );
    assert!(!domain.contains("def status(self)"), "{domain}");
    let out = run_domain(
        domain,
        "r = TillRefused(reason=TillRefusedReason.OVER_LIMIT, limit=5)\n\
         assert r.key() == 'pyshop-v1-tillrefused-over-limit', r.key()\n\
         assert r.args() == {'reason': 'OVER_LIMIT', 'limit': 5}, r.args()\n\
         assert TillRefused(reason=TillRefusedReason.TILL_CLOSED).args() == {'reason': 'TILL_CLOSED'}\n\
         d = CardDeclined(issuer='visa')\n\
         assert d.key() == 'pyshop-v1-carddeclined', d.key()\n\
         assert d.args() == {'issuer': 'visa'}, d.args()\n\
         assert CardDeclined().args() == {}\n\
         u = Unbalanced(reason='short')\n\
         assert u.key() == 'pyshop-v1-unbalanced', u.key()\n\
         assert u.args() == {'reason': 'short'}, u.args()\n\
         print('ok')\n",
    );
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    assert_eq!(String::from_utf8_lossy(&out.stdout), "ok\n");
}

/// A typed refusal's key is the same string in Python as in Rust
/// (`angzarr_codegen::refusal_key`, what the Rust domain layer's
/// `Diagnostic::code` is): a nested `Reason` held as `reason` keys by its
/// wire name, and a `reason` of any other enum (not nested, of another
/// name) keys as the refusal alone.
#[test]
fn test_a_refusals_key_is_the_same_in_python_as_in_rust() {
    const KINDS: &str = "kinds/v1/kinds.proto";
    let files = scaffold_python(&descriptors(&[KINDS]), &[KINDS], &app("ledger")).unwrap();
    let domain = source(&files, "/domain.py");
    let cases = [
        (
            "PostRefused(reason=PostRefusedReason.CLOSED)",
            refusal_key("kinds.v1.PostRefused", Some("CLOSED")),
        ),
        (
            "PostRefused(reason=PostRefusedReason.OVER_LIMIT)",
            refusal_key("kinds.v1.PostRefused", Some("OVER_LIMIT")),
        ),
        (
            "Unreasoned(reason=Tone.LOUD)",
            refusal_key("kinds.v1.Unreasoned", None),
        ),
        (
            "Mislabeled(reason=MislabeledCause.LATE)",
            refusal_key("kinds.v1.Mislabeled", None),
        ),
        (
            "Elsewhere(why=ElsewhereReason.AWAY)",
            refusal_key("kinds.v1.Elsewhere", None),
        ),
    ];
    let script: String = cases
        .iter()
        .map(|(value, key)| format!("assert {value}.key() == {key:?}, {value}.key()\n"))
        .chain(["print('ok')\n".to_string()])
        .collect();
    let out = run_domain(domain, &script);
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    assert_eq!(String::from_utf8_lossy(&out.stdout), "ok\n");
    let rust = std::fs::read_to_string(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/tests/golden/kinds.domain.rs"
    ))
    .unwrap();
    for (_, key) in &cases {
        assert!(rust.contains(&format!("{key:?}")), "{key} in Rust");
    }
}

#[test]
fn test_the_spec_table_is_scaffolded() {
    let files = blackjack(TABLE, "table");
    let logic = source(&files, "/logic.py");
    assert_has(
        logic,
        &[
            "def place_bet(self, cmd: PlaceBet, state: TableState, ctx: CommandContext) \
             -> list[BetPlaced] | TableNotFound | NotSeated | RoundInProgress | AlreadyBet | InsufficientStack | BetOutOfRange | BetNotEven: ...",
            "def confirm_seat(self, cmd: ConfirmSeat, state: TableState, ctx: CommandContext) \
             -> list[PlayerSeated] | SeatNotConfirmable: ...",
            // A fact: the buy-in's compensation (ruling 9, decision 14.69).
            "def release_seat(self, fact: ReleaseSeat, state: TableState, ctx: CommandContext) \
             -> list[SeatReleased]: ...",
            "def hit(self, cmd: Hit, state: TableState, ctx: CommandContext) \
             -> list[CardDealt | TurnStarted | DealerPlayed | RoundSettled] | TableNotFound | NoRoundInProgress | NotYourTurn: ...",
        ],
    );
    let dispatch = source(&files, "table_angzarr.py");
    assert_has(
        dispatch,
        &["_az.AggregateDispatch(\"table\", \"table\", rebuilder)"],
    );
}

// --------------------------------------------------------------- names

#[test]
fn test_each_component_takes_its_name_from_the_proto() {
    for (files, dispatch, name) in [
        (
            ledger(),
            "wallet_ledger_projection_angzarr.py",
            "projector-wallet-ledger",
        ),
        (view(), "ledger_view_angzarr.py", "projector-ledger-view"),
        (
            table_player(),
            "table_player_policy_angzarr.py",
            "policy-table-player",
        ),
        (till(), "till_angzarr.py", "till"),
    ] {
        let source_ = source(&files, dispatch);
        assert!(
            flat(source_).contains(&format!("Dispatch(\"{name}\"")),
            "{name}:\n{source_}"
        );
        let descriptor = source(&files, "/_descriptor.py");
        let hex: String = descriptor
            .lines()
            .filter_map(|l| l.strip_prefix("        \"")?.strip_suffix('"'))
            .collect();
        let named = format!("0a{:02x}{}", name.len(), hex_of(name));
        assert!(hex.starts_with(&named), "{name}: {hex}");
    }
}

fn hex_of(text: &str) -> String {
    text.bytes().map(|b| format!("{b:02x}")).collect()
}

#[test]
fn test_a_component_declaring_no_name_is_refused_with_no_default() {
    const FILE: &str = "bad/v1/component_name_empty.proto";
    assert_eq!(
        scaffold_python(&descriptors(&[FILE]), &[FILE], &app("things")),
        Err(CodegenError::Markup(MarkupError::ComponentName {
            component: "bad.v1.ThingState".to_string(),
            name: String::new(),
        }))
    );
}

/// A projector's sources are its events' aggregates, in order, and its name its
/// `component_name`.
#[test]
fn test_a_projectors_sources_are_its_events_aggregates() {
    const FILE: &str = "pyshop/v1/views.proto";
    let files = scaffold_python(
        &descriptors(&[FILE]),
        &[FILE],
        &app("projector-http-server-view"),
    )
    .unwrap_or_else(|e| panic!("{e:?}"));
    let dispatch = source(&files, "_angzarr.py");
    assert!(
        flat(dispatch).contains("_az.ProjectorDispatch(\"projector-http-server-view\""),
        "{dispatch}"
    );
    assert!(
        flat(dispatch).contains("dispatch.for_aggregates(\"pages\")"),
        "{dispatch}"
    );
}

// ------------------------------------------------- hand-replaceability

/// What the generated code may use of angzarr-client-python: its public
/// API only, so a hand-written file in its place is written against the
/// same. Each import of `angzarr_client`, and each attribute of the
/// router (`_az.`), is one of these.
const PUBLIC_IMPORTS: &[&str] = &[
    "from angzarr_client import ComponentHost, configure_logging",
    "from angzarr_client.child import run_child",
    "from angzarr_client.proto.io.angzarr.v1 import types_pb2 as _t",
    "import angzarr_client.router as _az",
    "from angzarr_client.router import Bug as Bug",
    "from angzarr_client.router import CommandContext as CommandContext",
    "from angzarr_client.router import PageContext as PageContext",
    "from angzarr_client.router import Reaction as Reaction",
    "from angzarr_client.router import RefusalContext as RefusalContext",
];
/// `angzarr_client.router.__all__` at the pinned client.
const ROUTER_ALL: &[&str] = &[
    "AggregateDispatch",
    "Bug",
    "CodedError",
    "CommandContext",
    "Emit",
    "GrpcCode",
    "NotIdempotent",
    "PageContext",
    "PolicyDispatch",
    "ProcessManagerDispatch",
    "ProjectorDispatch",
    "Reaction",
    "Rebuilder",
    "RefusalContext",
    "Refused",
    "RetryableBug",
    "Router",
    "UnclassifiedError",
    "any_decode_error",
    "command",
    "current_cover",
    "current_page",
    "fact",
    "pack",
];

#[test]
fn test_the_generated_code_uses_only_the_clients_public_api() {
    for files in [
        ledger(),
        view(),
        table_player(),
        till(),
        buyin_python("policy-buyin-wallet"),
        buyin_python("policy-wallet-table"),
        buy_in_manager(),
    ] {
        for f in files.iter().filter(|f| f.path.ends_with(".py")) {
            for line in f.source.lines() {
                let import = line.starts_with("from angzarr_client")
                    || line.starts_with("import angzarr_client");
                assert!(
                    !import || PUBLIC_IMPORTS.contains(&line),
                    "{}: {line}",
                    f.path
                );
            }
            for (at, _) in f.source.match_indices("_az.") {
                let name: String = f.source[at + 4..]
                    .chars()
                    .take_while(|c| c.is_alphanumeric() || *c == '_')
                    .collect();
                assert!(
                    ROUTER_ALL.contains(&name.as_str()),
                    "{}: _az.{name}",
                    f.path
                );
            }
        }
    }
}

/// The user's files of every kind name nothing of the harness.
#[test]
fn test_the_users_files_of_every_kind_name_nothing_of_the_harness() {
    for files in [
        ledger(),
        view(),
        table_player(),
        till(),
        buyin_python("policy-buyin-wallet"),
        buyin_python("policy-wallet-table"),
        buy_in_manager(),
    ] {
        for f in files
            .iter()
            .filter(|f| f.owner == Owner::User && f.path.ends_with(".py"))
        {
            for harness in ["angzarr_client", "ComponentHost", "_az", "_pb2", "protobuf"] {
                assert!(!f.source.contains(harness), "{} names {harness}", f.path);
            }
        }
    }
}

/// Runs `script` with python3 beside `domain` (a generated `domain.py`),
/// an `angzarr_client.router` stub standing in for the client.
fn run_domain(domain: &str, script: &str) -> std::process::Output {
    let dir = TestDir::new(concat!(env!("CARGO_PKG_NAME"), "-python-components"));
    let client = dir.join("angzarr_client");
    std::fs::create_dir_all(&client).unwrap();
    std::fs::write(client.join("__init__.py"), "").unwrap();
    std::fs::write(
        client.join("router.py"),
        "class Bug(Exception): ...\nclass CommandContext: ...\nclass PageContext: ...\n",
    )
    .unwrap();
    std::fs::write(dir.join("domain.py"), domain).unwrap();
    let main = dir.join("check.py");
    std::fs::write(
        &main,
        format!(
            "import sys\nsys.path.insert(0, {:?})\nfrom domain import *\n{script}",
            dir.display().to_string()
        ),
    )
    .unwrap();
    std::process::Command::new("python3")
        .arg("-I")
        .arg(&main)
        .output()
        .expect("python3 on PATH")
}

/// buf generates every proto the reached ones import, used or not: a
/// pb2 module imports each of its file's imports (lone.proto imports
/// unused.proto, none of whose messages the aggregate reaches).
#[test]
fn test_buf_generates_every_import_of_a_reached_proto() {
    const LONE: &str = "pyimport/v1/lone.proto";
    let files = scaffold_python(&descriptors(&[LONE]), &[LONE], &app("lone")).unwrap();
    let buf = source(&files, "buf.gen.yaml");
    for proto in [LONE, "pyimport/v1/unused.proto"] {
        assert!(
            buf.contains(&format!("      - proto/{proto}\n")),
            "{proto}:\n{buf}"
        );
    }
    assert!(!buf.contains("io/angzarr/v1/"), "{buf}");
}

/// A projector naming its one source as `input_aggregate` reads that aggregate.
#[test]
fn test_a_projectors_input_aggregate_is_its_one_source() {
    const FILE: &str = "pyshop/v1/views.proto";
    let files = scaffold_python(
        &descriptors(&[FILE]),
        &[FILE],
        &app("projector-page-counter"),
    )
    .unwrap_or_else(|e| panic!("{e:?}"));
    let dispatch = source(&files, "_angzarr.py");
    assert!(
        flat(dispatch).contains("dispatch.for_aggregates(\"pages\")"),
        "{dispatch}"
    );
}

/// A map of an enum converts each value through the enum, a map of a
/// scalar as it is; a well-known type is never a plain type of the aggregate.
#[test]
fn test_a_map_converts_each_value_by_its_kind() {
    let files = till();
    let dispatch = source(&files, "till_angzarr.py");
    assert_has(
        dispatch,
        &[
            "drawers={k: _d.Drawer(v) for k, v in pb.drawers.items()},",
            "drawers={k: int(v) for k, v in value.drawers.items()},",
            "floats=dict(pb.floats)",
            "floats=dict(value.floats)",
        ],
    );
    let domain = source(&files, "/domain.py");
    assert!(
        domain.contains("    drawers: dict[str, Drawer] = field(default_factory=dict)\n"),
        "{domain}"
    );
    assert!(!domain.contains("class Timestamp"), "{domain}");
}

/// A policy whose target takes facts only sends those facts, each as a
/// Fact (decision 14.69): its reactions return them, and its dispatch
/// sends none as a command.
#[test]
fn test_a_policy_whose_target_takes_facts_only_sends_its_facts() {
    const FILE: &str = "pyshop/v1/views.proto";
    let files = scaffold_python(&descriptors(&[FILE]), &[FILE], &app("policy-pages-tally"))
        .unwrap_or_else(|e| panic!("{e:?}"));
    let logic = source(&files, "/logic.py");
    assert_has(logic, &["-> list[tuple[bytes, Tallied]]: ..."]);
    let dispatch = source(&files, "pages_tally_policy_angzarr.py");
    assert_has(
        dispatch,
        &[
            "_COMMANDS = {}",
            "_SENT_FACTS = {_d.Tallied: _from_tallied,}",
            "to_wire = _COMMANDS.get(type(output))",
            "outputs.append(_az.fact(uuid, _SENT_FACTS[type(output)](output)))",
            "dispatch.sending(\"pyshop.v1.Tallied\")",
        ],
    );
    assert_parses("pages_tally_policy_angzarr.py", dispatch);
}

/// A projector's descriptor names its sources in its dispatch's order
/// (`input_aggregates`'), so the client's `describe` of the dispatch is the
/// same descriptor.
#[test]
fn test_a_projectors_descriptor_lists_its_sources_in_order() {
    let files = view();
    let descriptor = source(&files, "/_descriptor.py");
    let hex: String = descriptor
        .lines()
        .filter_map(|l| l.strip_prefix("        \"")?.strip_suffix('"'))
        .collect();
    // The projector's arm of the descriptor: its input aggregates, each a
    // string, in the order of its dispatch's.
    let sources = |aggregates: &[&str]| {
        let inner: String = aggregates
            .iter()
            .map(|d| format!("0a{:02x}{}", d.len(), hex_of(d)))
            .collect();
        format!("32{:02x}{inner}", inner.len() / 2)
    };
    assert!(hex.contains(&sources(&["ledger", "audit"])), "{hex}");
}

// ------------------------------------------------------------- refusals

/// The toy buy-in (`tests/fixtures/buyin`): the buy-in process manager is
/// the source of the BuyInWallet policy, whose target, the wallet, takes
/// Deposit and Hold, Hold refusing with InsufficientFunds.
fn buyin_python(aggregate: &str) -> Vec<ScaffoldFile> {
    scaffold_python(&descriptors(BUYIN), BUYIN, &app(aggregate))
        .unwrap_or_else(|e| panic!("{aggregate}: {e:?}"))
}

/// `source` parses as Python (python3's `ast`).
fn assert_parses(path: &str, source: &str) {
    let out = std::process::Command::new("python3")
        .arg("-I")
        .arg("-c")
        .arg("import ast, sys; ast.parse(sys.stdin.read())")
        .stdin(std::process::Stdio::piped())
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .spawn()
        .and_then(|mut child| {
            use std::io::Write;
            child.stdin.take().unwrap().write_all(source.as_bytes())?;
            child.wait_with_output()
        })
        .expect("python3 on PATH");
    assert!(
        out.status.success(),
        "{path}: {}\n{source}",
        String::from_utf8_lossy(&out.stderr)
    );
}

#[test]
fn test_an_aggregate_is_handed_no_pass_through_refusal() {
    let files = buyin_python("wallet");
    let logic = source(&files, "/logic.py");
    // Retired (C-0613): the refusal of a command a policy sends goes to
    // that policy's one callback, never to the source aggregate (the
    // wallet, WalletTable's): no `on_refused_<command>`, no reference
    // protocol, no optional method, and none of the target's types in the
    // source's plain types.
    for gone in ["on_refused", "Protocol", "WalletRefusals", "def refused("] {
        assert!(!logic.contains(gone), "{gone}:\n{logic}");
    }
    let implementation = implementation(&files);
    assert!(!implementation.source.contains("on_refused"));
    assert!(!implementation.source.contains("optional"));
    assert!(implementation.optional.is_empty());
    assert!(implementation.selected.is_empty());
    let domain = source(&files, "/domain.py");
    for foreign in ["class SeatPlayer:", "class JoinTable:", "class TableFull:"] {
        assert!(!domain.contains(foreign), "{foreign}:\n{domain}");
    }
    let dispatch = source(&files, "wallet_angzarr.py");
    for gone in ["on_refused", "_typed_refusal", "_TYPED_REFUSALS", "hasattr"] {
        assert!(!dispatch.contains(gone), "{gone}:\n{dispatch}");
    }
    assert_parses("wallet_angzarr.py", dispatch);
    assert_parses("logic.py", logic);
}

/// A policy's one refusal callback (decision 14.89) is an abstract method:
/// the command refused and the refusal, each a choice (a union a type
/// checker holds exhaustive) of the commands it sends that can refuse (a
/// SeatPlayer, never the unsent JoinTable) and of their refusal messages,
/// each once, and its `RefusalContext`; it answers outputs as a reaction
/// does, anything its sends lists, of any aggregate (decision 14.140). It
/// cannot decline: no None.
#[test]
fn test_a_policy_must_answer_each_refused_command() {
    let files = buyin_python("policy-wallet-table");
    let logic = source(&files, "/logic.py");
    assert!(!logic.contains("(Protocol):"), "{logic}");
    assert_has(
        logic,
        &[
            "@abstractmethod def refused(self, command: SeatPlayer, refusal: TableFull, \
             ctx: RefusalContext) -> list[tuple[bytes, SeatPlayer | RefundCaptured]]: ...",
            "Its one ``refused`` callback takes the command refused and the refusal",
        ],
    );
    assert_eq!(logic.matches("def refused(").count(), 1, "{logic}");
    assert!(!logic.contains("_refused("), "{logic}");
    assert!(!logic.contains("| None"), "{logic}");
    let implementation = implementation(&files).source.as_str();
    assert_has(
        implementation,
        &[
            "def refused(self, command: SeatPlayer, refusal: TableFull, ctx: RefusalContext) \
             -> list[tuple[bytes, SeatPlayer | RefundCaptured]]: \
             raise NotImplementedError # TODO: answer the refusal",
        ],
    );
    assert_eq!(implementation.matches("def refused(").count(), 1);
    let domain = source(&files, "/domain.py");
    assert!(
        domain.contains("from angzarr_client.router import RefusalContext as RefusalContext"),
        "{domain}"
    );
    for gone in ["CommandContext", "Reaction"] {
        assert!(!domain.contains(gone), "{gone}:\n{domain}");
    }
    let dispatch = source(&files, "wallet_table_policy_angzarr.py");
    assert_has(
        dispatch,
        &[
            "_SENT_COMMANDS = {\"buyin.v1.SeatPlayer\": (_buy_in.SeatPlayer, _to_seat_player),}",
            "_TYPED_REFUSALS = {\"buyin.v1.TableFull\": (_buy_in.TableFull, _to_table_full),}",
            "def _refused(command, refusal, ctx):",
            "command = _sent_command(command)",
            "typed = _typed_refusal(refusal)",
            "return _outputs(logic.refused(command, typed, ctx))",
            "dispatch.on_refused(_refused)",
            // A refusal that is not a typed one of a command it sends is a
            // bug, never a declined answer.
            "raise _az.Bug(\"refused-command-unknown\")",
            "raise _az.Bug(\"refusal-without-object\")",
            "raise _az.Bug(\"refusal-unknown\")",
            "The refusal of a command it sent is converted into its one callback's arguments",
        ],
    );
    for gone in ["hasattr", "_fact(", "refusal.command", "refusal.response"] {
        assert!(!dispatch.contains(gone), "{gone}:\n{dispatch}");
    }
    assert_parses("wallet_table_policy_angzarr.py", dispatch);
    assert_parses("logic.py", logic);
}

/// A policy's refusal callback answers anything its sends lists (decision
/// 14.140), here the wallet's RefundCaptured beside the table's
/// SeatPlayer, never only one of its source's facts; the dispatch
/// registers its one callback once, for every command it sends.
#[test]
fn test_a_policys_refusal_callback_answers_anything_it_sends() {
    let files = buyin_python("policy-wallet-table");
    let logic = source(&files, "/logic.py");
    assert_eq!(logic.matches("def refused(").count(), 1, "{logic}");
    // Its reactions send only what its target takes.
    assert_has(
        logic,
        &[
            "ctx: PageContext) -> list[tuple[bytes, SeatPlayer]]: ...",
            "ctx: RefusalContext) -> list[tuple[bytes, SeatPlayer | RefundCaptured]]: ...",
        ],
    );
    for foreign in ["RecordBuyInRefused", "CaptureHeld"] {
        assert!(!logic.contains(foreign), "{foreign}:\n{logic}");
    }
    let dispatch = source(&files, "wallet_table_policy_angzarr.py");
    assert_has(
        dispatch,
        &["_SENT_FACTS = {_d.RefundCaptured: _from_refund_captured,}"],
    );
    assert_eq!(dispatch.matches("on_refused(").count(), 1, "{dispatch}");
    assert_eq!(dispatch.matches("def _refused(").count(), 1);
}

/// The first implementation's file, the user's `default_<component>.py`.
fn implementation(files: &[ScaffoldFile]) -> &ScaffoldFile {
    files
        .iter()
        .find(|f| {
            f.owner == Owner::User
                && f.path
                    .rsplit('/')
                    .next()
                    .is_some_and(|n| n.starts_with("default_"))
        })
        .expect("default_<component>.py")
}

/// A callback answers anything its policy sends: the audit's command and
/// the ledger's fact, each with its root.
#[test]
fn test_a_callback_returns_a_choice_of_what_its_policy_sends() {
    let files = scaffold_python(
        &descriptors(&[KINDS]),
        &[KINDS],
        &app("policy-ledger-audit"),
    )
    .unwrap();
    // The ledger takes two facts, and the audit's one command refuses two
    // types: a choice each way.
    assert_has(
        source(&files, "/logic.py"),
        &[
            "def refused(self, command: RunAudit, refusal: PostRefused | Unreasoned, \
             ctx: RefusalContext) -> list[tuple[bytes, RunAudit | Arrived]]: ...",
        ],
    );
    let implementation = implementation(&files);
    assert_has(
        &implementation.source,
        &["ctx: RefusalContext) -> list[tuple[bytes, RunAudit | Arrived]]:"],
    );
    assert!(implementation.selected.is_empty());
    assert!(implementation.optional.is_empty());
}

/// `--missing` keys a policy's one refusal callback by its name, not by the
/// type of its input (a choice, which a user may alias): absent, it is
/// added at the class's end; present, however its input is annotated, it is
/// neither added again nor reported obsolete.
#[test]
fn test_complete_finds_a_policys_refusal_callback_by_its_name() {
    let fresh = implementation(&buyin_python("policy-wallet-table")).clone();
    let callback = "    def refused(\n        self, command: SeatPlayer, refusal: TableFull, ctx: RefusalContext\n    ) -> list[tuple[bytes, SeatPlayer | RefundCaptured]]:\n        raise NotImplementedError  # TODO: answer the refusal\n";
    assert!(fresh.source.contains(callback), "{}", fresh.source);
    let without = fresh.source.replace(&format!("\n{callback}"), "");
    assert_ne!(without, fresh.source);
    let added = complete(&fresh, &without, Existing::Complete).unwrap();
    assert_eq!(
        added.completed,
        Some(format!("{without}\n{callback}")),
        "{without}"
    );
    let aliased = fresh.source.replace(
        "command: SeatPlayer, refusal: TableFull,",
        "command: TableCommand, refusal: TableRefusal,",
    );
    assert_ne!(aliased, fresh.source);
    let kept = complete(&fresh, &aliased, Existing::Complete).unwrap();
    assert_eq!(kept.completed, None);
    assert!(kept.notes.obsolete.is_empty(), "{:?}", kept.notes);
    assert!(kept.notes.lacks.is_empty(), "{:?}", kept.notes);
}

/// A policy whose target cannot refuse needs no path for a refusal
/// (C-0861): no callback in its interface, no registration in its dispatch.
#[test]
fn test_a_policy_whose_target_cannot_refuse_has_no_refusal_callback() {
    const UNREFUSED: &[&str] = &["unrefused/v1/unrefused.proto"];
    let files = scaffold_python(
        &descriptors(UNREFUSED),
        UNREFUSED,
        &app("policy-order-inventory"),
    )
    .unwrap();
    for (suffix, gone) in [
        ("/logic.py", "refused("),
        ("/default_order_to_inventory_policy.py", "refused("),
        ("order_to_inventory_policy_angzarr.py", "on_refused"),
        ("order_to_inventory_policy_angzarr.py", "_typed_refusal"),
        ("/domain.py", "RefusalContext"),
    ] {
        let found = source(&files, suffix);
        assert!(!found.contains(gone), "{suffix} has {gone}:\n{found}");
    }
    // One parameter too long for a line: black's split, a trailing comma.
    let dispatch = source(&files, "order_to_inventory_policy_angzarr.py");
    assert!(
        dispatch.contains(
            "def new_order_to_inventory_policy_dispatch(\n    logic: OrderToInventoryPolicy,\n) -> _az.PolicyDispatch:\n"
        ),
        "{dispatch}"
    );
}

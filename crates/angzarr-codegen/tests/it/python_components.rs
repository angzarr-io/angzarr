//! The Python scaffold of every component kind (decision 14.50): a projector
//! over several source aggregates, a policy with its one
//! refusal callback, typed refusals (several to a command, each an OK answer
//! whose body is the refusal, the aggregate's rejection codes as a Reason enum)
//! and each emits cardinality, the component's name from the proto
//! (`component_name`, no default). Each generated file sits behind
//! angzarr-client-python's public API, so a hand-written one replaces it: the
//! generated code imports nothing else of the client.

use crate::common;

use angzarr_codegen::{
    CodegenError, Existing, MarkupError, Owner, ProtoInput, PythonApp, ScaffoldFile, UseError,
    complete, refusal_key, scaffold_python,
};
use common::*;

use test_dir::TestDir;

const LEDGER: &str = "io/angzarr/examples/v1/ledger.proto";
const POLICIES: &str = "io/angzarr/examples/v1/policies.proto";
const TABLE: &str = "io/angzarr/examples/v1/table.proto";
const TILL: &[&str] = &["pyshop/v1/till.proto"];
const KINDS: &str = "kinds/v1/kinds.proto";
const BARE: &[&str] = &["bare/v1/bare.proto"];
const OFFER: &[&str] = &["offer/v1/offer.proto"];
const BOOKING: &[&str] = &["booking/v1/booking.proto"];
const ADDRESSED: &[&str] = &["addressed/v1/addressed.proto"];

fn app(aggregate: &str) -> PythonApp {
    PythonApp {
        aggregate: aggregate.to_string(),
        protos: ProtoInput::Includes,
        program_version: "0.1.0".to_string(),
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
            format!("{package}/default_wallet_ledger_projector.py"),
            Owner::User,
        ),
        (format!("{package}/_gen/domain.py"), Owner::Generated),
        (format!("{package}/_gen/main.py"), Owner::Generated),
        (format!("{package}/__main__.py"), Owner::User),
        (
            format!("{package}/_gen/io/angzarr/examples/v1/wallet_ledger_projector_angzarr.py"),
            Owner::Generated,
        ),
    ] {
        let found = files.iter().find(|f| f.path == path);
        assert_eq!(found.map(|f| f.owner), Some(owner), "{path}");
    }
}

#[test]
fn test_a_projectors_logic_projects_each_event_of_every_source() {
    let files = view();
    let logic = source(&files, "/logic.py");
    assert!(logic.contains("    ProjectionContext,\n"), "{logic}");
    assert!(!logic.contains("CommandContext"), "{logic}");
    let domain = source(&files, "/domain.py");
    let page = "from angzarr.router import ProjectionContext as ProjectionContext";
    assert!(domain.contains(page), "{domain}");
    assert!(!domain.contains("CommandContext"), "{domain}");
    assert_has(
        logic,
        &[
            "class LedgerView(ABC):",
            "_Answer = _T | _Awaitable[_T]",
            "def posted(self, event: Posted, ctx: ProjectionContext) -> _Answer[None]: ...",
            "def audited(self, event: Audited, ctx: ProjectionContext) -> _Answer[None]: ...",
        ],
    );
    let implementation = implementation(&files).source.as_str();
    assert_has(
        implementation,
        &[
            "class DefaultLedgerView(LedgerView):",
            "def posted(self, event: Posted, ctx: ProjectionContext) -> None: \
             raise NotImplementedError # TODO: project Posted",
            "def stream_deleted(self, ctx: ProjectionContext) -> None: \
             # Copies of a deleted stream are yours to erase. \
             raise NotImplementedError(\"Nothing to do on a delete? Delete this line.\") \
             return None",
            "def stream_ended(self, ctx: ProjectionContext) -> None: \
             raise NotImplementedError(\"Nothing to do at an end? Delete this line.\") \
             return None",
        ],
    );
}

/// Why: a delete and an end are handed the same context and nothing else, so
/// `--missing` tells them apart by name: a class that answers one of them is given
/// the other, and one that answers both nothing.
#[test]
fn test_complete_tells_a_delete_from_an_end() {
    let files = view();
    let fresh = implementation(&files);
    let end = fresh.source.find("    def stream_ended(").unwrap();
    let mine = &fresh.source[..end];
    let kept = complete(fresh, mine, Existing::Keep).unwrap();
    assert_eq!(kept.notes.lacks, ["stream_ended"]);
    let completed = complete(fresh, mine, Existing::Complete).unwrap().completed;
    let completed = completed.expect("the end is added");
    assert_eq!(completed.matches("def stream_ended(").count(), 1);
    let whole = complete(fresh, &completed, Existing::Complete).unwrap();
    assert_eq!((whole.completed, whole.notes), Default::default());
}

/// Why (ruling 676): one policy or projector may be served several times, each child
/// with a name and a value of its own; the name that the proto declares is the
/// default. The child's description has the name too: its host holds the two to each
/// other. An aggregate has no second name.
#[test]
fn test_a_child_may_serve_its_component_under_another_name() {
    let files = view();
    let main = source(&files, "/_gen/main.py");
    assert_has(
        main,
        &[
            "def run(*, ledger_view: LedgerView, name: str = DESCRIPTOR.name) -> None:",
            "run_child(host(ledger_view=ledger_view, name=name))",
            "new_ledger_view_dispatch(ledger_view, name), _named(name)",
            "descriptor.name = name",
        ],
    );
    let started = source(&files, "/__main__.py");
    assert_has(started, &["run(ledger_view=DefaultLedgerView())"]);
    let aggregate = blackjack("io/angzarr/examples/v1/player.proto", "player");
    assert!(!source(&aggregate, "/_gen/main.py").contains("name: str"));
}

#[test]
fn test_a_projectors_dispatch_hands_its_logic_the_events_of_both_sources() {
    let files = view();
    let dispatch = source(&files, "ledger_view_angzarr.py");
    assert_has(
        dispatch,
        &[
            "def new_ledger_view_dispatch(logic: LedgerView, name: str = \"projector-ledger-view\") -> _az.ProjectorDispatch:",
            "dispatch = _az.ProjectorDispatch(name, lambda: None)",
            "dispatch.for_aggregates(\"ledger\", \"audit\")",
            "return logic.posted(event, ctx)",
            "dispatch.on_event(\"kinds.v1.Posted\", _on_posted)",
            "dispatch.on_event(\"kinds.v1.Audited\", _on_audited)",
        ],
    );
    let main = source(&files, "/main.py");
    assert_has(
        main,
        &[".add_projector(new_ledger_view_dispatch(ledger_view, name), _named(name))"],
    );
}

/// A map field is a dict of the plain type, converted entry by entry.
#[test]
fn test_a_map_field_is_a_dict_of_its_plain_type() {
    const FILE: &str = "pyshop/v1/views.proto";
    let files = scaffold_python(&descriptors(&[FILE]), &[FILE], &app("pages")).unwrap();
    let domain = source(&files, "/domain.py");
    assert_has(
        domain,
        &[
            "from dataclasses import dataclass, field as _field",
            "paths: dict[str, PathViews] = _field(default_factory=dict)",
            "@dataclass(frozen=True, kw_only=True) class PathViews:",
        ],
    );
    // A map's entry is no plain type of its own.
    assert!(!domain.contains("PathsEntry"), "{domain}");
    assert_has(
        source(&files, "page_angzarr.py"),
        &[
            "paths={k: _to_PathViews(v) for k, v in pb.paths.items()}",
            "paths={k: _from_PathViews(v) for k, v in value.paths.items()}",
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
        &["def raw(self, cmd: Raw, state: _State, ctx: CommandContext) -> None: ..."],
    );
}

#[test]
fn test_a_command_with_no_emits_of_an_aggregate_with_no_events_returns_none() {
    let files = scaffold_python(&descriptors(BARE), BARE, &app("bare")).unwrap();
    assert_has(
        source(&files, "/logic.py"),
        &[
            "def touch(self, cmd: Touch, ctx: CommandContext) -> None: ...",
            "def tap(self, cmd: Tap, ctx: CommandContext) -> None | TapRefused: ...",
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
            "def captured(self, event: Captured, ctx: PolicyContext) \
             -> list[tuple[StreamRoot | UUID, SeatPlayer | RefundCaptured]]: ...",
            "from uuid import UUID",
        ],
    );
    for import in [
        "    SeatPlayer,\n",
        "    PolicyContext,\n",
        "    Captured,\n",
    ] {
        assert!(logic.contains(import), "{import}:\n{logic}");
    }
    assert!(!logic.contains("JoinTable"), "{logic}");
    assert!(!logic.contains("WalletTablePolicy,"), "{logic}");
    let domain = source(&files, "/domain.py");
    assert_has(
        domain,
        &[
            "@dataclass(frozen=True, kw_only=True) class SeatPlayer:",
            "from angzarr.router import PolicyContext as PolicyContext",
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
    for converter in ["def _to_Card(pb)", "def _from_Card(value"] {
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
/// buy-in's to the wallet both.
#[test]
fn test_a_policys_dispatch_addresses_each_output_to_its_root() {
    let files = buyin_python("policy-wallet-table");
    let dispatch = source(&files, "wallet_table_policy_angzarr.py");
    assert!(
        dispatch.contains(
            "def new_wallet_table_policy_dispatch(\n    logic: WalletTablePolicy, name: str = \"policy-wallet-table\"\n) -> _az.PolicyDispatch:\n"
        ),
        "{dispatch}"
    );
    assert_has(
        dispatch,
        &[
            "dispatch = _az.PolicyDispatch(name)",
            "dispatch.sending(\"buyin.v1.SeatPlayer\", \"buyin.v1.RefundCaptured\")",
            "return _outputs(logic.captured(event, ctx))",
            "_COMMANDS = {_d.SeatPlayer: _from_SeatPlayer,}",
            "outputs.append(_az.command(root, _COMMANDS[kind](message)))",
            "outputs.append(_az.fact(root, _SENT_FACTS[kind](message)))",
            "dispatch.on_event(\"wallet\", \"buyin.v1.Captured\", _on_captured)",
        ],
    );
    for gone in ["JoinTable", "CommandBook", "cover=", "_az.pack("] {
        assert!(!dispatch.contains(gone), "{gone}:\n{dispatch}");
    }
    let main = source(&files, "/main.py");
    assert_has(
        main,
        &[".add_policy(new_wallet_table_policy_dispatch(wallet_table_policy, name), _named(name))"],
    );
    let files = buyin_python("policy-buyin-wallet");
    let dispatch = source(&files, "buy_in_wallet_policy_angzarr.py");
    assert_has(
        dispatch,
        &[
            "dispatch.sending(\"buyin.v1.Hold\", \"buyin.v1.CaptureHeld\", \"buyin.v1.RecordHoldRefused\")",
            "return _outputs(logic.buy_in_held(event, ctx))",
            "_COMMANDS = {_d.Hold: _from_Hold,}",
            "_SENT_FACTS = {_d.CaptureHeld: _from_CaptureHeld, \
             _d.RecordHoldRefused: _from_RecordHoldRefused,}",
            "dispatch.on_event(\"buyin\", \"buyin.v1.BuyInHeld\", _on_buy_in_held)",
        ],
    );
    for unsent in ["Deposit", "RefundCaptured"] {
        assert!(!dispatch.contains(unsent), "{unsent}:\n{dispatch}");
    }
    assert_parses("buy_in_wallet_policy_angzarr.py", dispatch);
}

// ------------------------------------------------ refusals, lists

fn till() -> Vec<ScaffoldFile> {
    scaffold_python(&descriptors(TILL), TILL, &app("till")).unwrap()
}

/// A decision returns a list of its events (decision 14.75; C-0797) or one
/// of its typed refusals: where there are several of either, their choice has the name
/// that Rust's has, and one alone its own.
#[test]
fn test_a_decision_returns_a_list_or_one_of_its_refusals() {
    let files = till();
    let logic = source(&files, "/logic.py");
    assert_has(
        logic,
        &[
            "def charge(self, cmd: Charge, state: TillState, ctx: CommandContext) \
             -> list[Charged] | ChargeRefuses: ...",
            "def refund(self, cmd: Refund, state: TillState, ctx: CommandContext) \
             -> list[Refunded] | TillRefused: ...",
            "def settle(self, cmd: Settle, state: TillState, ctx: CommandContext) \
             -> list[SettleEmits]: ...",
            "def open(self, cmd: Open, state: TillState, ctx: CommandContext) \
             -> list[OpenEmits]: ...",
            "def close(self, cmd: Close, state: TillState, ctx: CommandContext) \
             -> list[CloseEmits] | Unbalanced: ...",
            "def cash_counted(self, fact: CashCounted, state: TillState, ctx: CommandContext) \
             -> list[Refunded]: ...",
        ],
    );
    assert_has(
        source(&files, "/domain.py"),
        &[
            "ChargeRefuses = TillRefused | CardDeclined",
            "SettleEmits = Charged | Refunded",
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
            "_REFUSALS = {_d.TillRefused: _from_TillRefused, _d.CardDeclined: _from_CardDeclined, _d.Unbalanced: _from_Unbalanced,}",
            "to_wire = _REFUSALS.get(type(result))",
            "raise _az.Refused(to_wire(result))\n",
            "return _wire(result)",
            "return _decided(logic.charge(cmd, _to_TillState(state), ctx))",
            // A command refusing nothing answers its events as they are.
            "return _wire(logic.settle(cmd, _to_TillState(state), ctx))",
            // A fact answers the events it records, never a record of itself.
            "return _wire(logic.cash_counted(fact, _to_TillState(state), ctx))",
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

/// Why: a typed refusal's args are read by those who have the protos and no Python: a
/// field named `from` is `from` there, whatever its attribute is called, and a reason
/// is its value's name on the wire.
#[test]
fn test_a_refusals_args_have_the_names_that_the_protos_have() {
    const FILE: &str = "pyused/v1/used.proto";
    let files = scaffold_python(&descriptors(&[FILE]), &[FILE], &app("used")).unwrap();
    let out = run_domain(
        source(&files, "/domain.py"),
        "r = Missing(from_='here', key_='k', args_='a', reason=MissingReason.REASON_2)\n\
         assert r.args() == {'reason': '2', 'key': 'k', 'args': 'a', 'from': 'here'}, r.args()\n\
         assert Missing(reason=MissingReason.IN).args() == {'reason': 'IN'}\n\
         print('ok')\n",
    );
    let error = String::from_utf8_lossy(&out.stderr);
    assert_eq!(String::from_utf8_lossy(&out.stdout), "ok\n", "{error}");
}

/// Why: a component is asked for by its name or its aggregate's, and an aggregate's may
/// be the name of another component: two were written over one another then, and
/// `main.py` imported from the second what only the first had.
#[test]
fn test_a_component_is_asked_for_by_its_own_name_first() {
    const FILE: &str = "p/two.proto";
    let two = "syntax = \"proto3\"; package p; import \"io/angzarr/v1/options.proto\";\n\
         message Till { option (io.angzarr.v1.component) = \
         {component_name: \"till\" aggregate: {aggregate: \"cash\"}};\n\
         message Takes { Put put = 1; } }\n\
         message Put { option (io.angzarr.v1.command) = {}; message Emits { Did did = 1; } }\n\
         message Did {}\n\
         message Cash { option (io.angzarr.v1.component) = \
         {component_name: \"cash\" projector: {}};\n\
         message Follows { Did did = 1; } }\n";
    let set = descriptors_of(&[(FILE, two)], &[FILE]);
    let served = |name: &str| {
        let files = scaffold_python(&set, &[FILE], &app(name)).unwrap();
        let mut of: Vec<_> = files.into_iter().map(|f| f.component).collect();
        of.sort();
        of.dedup();
        of
    };
    assert_eq!(served("cash"), ["p.Cash"]);
    assert_eq!(served("till"), ["p.Till"]);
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
    let rust = crate::common::read_to_string(concat!(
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
             -> list[BetPlaced] | PlaceBetRefuses: ...",
            "def confirm_seat(self, cmd: ConfirmSeat, state: TableState, ctx: CommandContext) \
             -> list[PlayerSeated] | SeatNotConfirmable: ...",
            // A fact: the buy-in's compensation (ruling 9, decision 14.69).
            "def release_seat(self, fact: ReleaseSeat, state: TableState, ctx: CommandContext) \
             -> list[ReleaseSeatEmits]: ...",
            "def hit(self, cmd: Hit, state: TableState, ctx: CommandContext) \
             -> list[HitEmits] | HitRefuses: ...",
        ],
    );
    assert_has(
        source(&files, "/domain.py"),
        &[
            // Too long for a line: one type on each.
            "PlaceBetRefuses = (TableNotFound | NotSeated | RoundInProgress | AlreadyBet \
             | InsufficientStack | BetOutOfRange | BetNotEven)",
            "HitRefuses = TableNotFound | NoRoundInProgress | NotYourTurn",
        ],
    );
    let dispatch = source(&files, "table_aggregate_angzarr.py");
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
            "wallet_ledger_projector_angzarr.py",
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
            ["Dispatch(", "name: str = "]
                .iter()
                .any(|at| flat(source_).contains(&format!("{at}\"{name}\""))),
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
            component: "bad.v1.Thing".to_string(),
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
        flat(dispatch).contains("name: str = \"projector-http-server-view\""),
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
/// same. Each import of `angzarr`, and each attribute of the
/// router (`_az.`), is one of these.
const PUBLIC_IMPORTS: &[&str] = &[
    "from angzarr import ComponentHost",
    "from angzarr import configure_logging as _in_json",
    "from angzarr.child import resolve_socket_path, run_child",
    "from angzarr.proto.io.angzarr.scheduler.v1 import scheduler_pb2 as _s",
    "from angzarr.proto.io.angzarr.v1 import types_pb2 as _t",
    "import angzarr.router as _az",
];
/// `angzarr.router.__all__` at the pinned client.
const ROUTER_ALL: &[&str] = &[
    "AggregateDispatch",
    "Alarm",
    "Bug",
    "CancelledAlarm",
    "CodedError",
    "CommandContext",
    "Deliver",
    "Delivery",
    "Emit",
    "EventCall",
    "GrpcCode",
    "HandleCall",
    "History",
    "NotIdempotent",
    "PageContext",
    "PolicyContext",
    "PolicyDispatch",
    "ProjectionContext",
    "ProjectorDispatch",
    "ReactorContext",
    "ReactorDispatch",
    "Rebuilder",
    "RecordCall",
    "RefusalContext",
    "Refused",
    "RetryableBug",
    "RetryableStatus",
    "Router",
    "Skip",
    "StreamRoot",
    "UnclassifiedError",
    "UpcasterDispatch",
    "alarm",
    "any_decode_error",
    "cancel_alarm",
    "command",
    "current_cover",
    "current_page",
    "end_stream",
    "fact",
    "from_duration",
    "from_timestamp",
    "pack",
    "to_duration",
    "to_timestamp",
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
        scaffold_python(&descriptors(ADDRESSED), ADDRESSED, &app("alarms")).unwrap(),
        scaffold_python(&descriptors(OFFER), OFFER, &app("offer")).unwrap(),
        scaffold_python(&descriptors(OFFER), OFFER, &app("policy-offer-deadline")).unwrap(),
        scaffold_python(&descriptors(BOOKING), BOOKING, &app("shipment-booker")).unwrap(),
        scaffold_python(&descriptors(BOOKING), BOOKING, &app("parcel-labeller")).unwrap(),
    ] {
        for f in files.iter().filter(|f| f.path.ends_with(".py")) {
            for line in f.source.lines() {
                let import = line.starts_with("from angzarr") || line.starts_with("import angzarr");
                let name = (line.strip_prefix("from angzarr.router import "))
                    .and_then(|rest| rest.split(' ').next());
                let public = PUBLIC_IMPORTS.contains(&line)
                    || name.is_some_and(|name| ROUTER_ALL.contains(&name));
                assert!(!import || public, "{}: {line}", f.path);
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
    ] {
        for f in files
            .iter()
            .filter(|f| f.owner == Owner::User && f.path.ends_with(".py"))
        {
            for harness in [
                "angzarr.",
                "import angzarr",
                "ComponentHost",
                "_az",
                "_pb2",
                "protobuf",
            ] {
                assert!(!f.source.contains(harness), "{} names {harness}", f.path);
            }
        }
    }
}

/// The names that a `domain.py` re-exports, in a module that stands in for the client's.
pub(crate) const ROUTER: &str = "\
class Bug(Exception): ...
class RetryableBug(Exception): ...
class RetryableStatus: ...
class CommandContext: ...
class PageContext: ...
class PolicyContext: ...
class RefusalContext: ...
class StreamRoot: ...
class CodedError(Exception): ...
def end_stream(): ...
";

/// Runs `script` with python3 beside `domain` (a generated `domain.py`),
/// an `angzarr.router` stub standing in for the client.
fn run_domain(domain: &str, script: &str) -> std::process::Output {
    let dir = TestDir::new(concat!(env!("CARGO_PKG_NAME"), "-python-components"));
    let client = dir.join("angzarr");
    crate::common::create_dir_all(&client).unwrap();
    crate::common::write(client.join("__init__.py"), "").unwrap();
    crate::common::write(client.join("router.py"), ROUTER).unwrap();
    crate::common::write(dir.join("domain.py"), domain).unwrap();
    let main = dir.join("check.py");
    crate::common::write(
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

/// What `google.protobuf` generates, as far as a dispatch's converters use it: a
/// message made of its fields by name, the others at their defaults.
const PB2: &str = "\
class Message:
    def __init__(self, **given):
        self.given = given
        for name, default in self.FIELDS.items():
            setattr(self, name, given.get(name, default))

    def HasField(self, name):
        return self.given.get(name) is not None

    def __eq__(self, other):
        return type(self) is type(other) and vars(self) == vars(other)


def message(name, **fields):
    return type(name, (Message,), {'FIELDS': fields})
";

/// Every name that a function of `module` reads as a global, and that neither the
/// module nor Python has.
const UNDEFINED: &str = "\
import builtins, dis, types, typing


def undefined(module):
    def reads(code):
        for op in dis.get_instructions(code):
            if op.opname == 'LOAD_GLOBAL':
                yield op.argval
        for const in code.co_consts:
            if isinstance(const, types.CodeType):
                yield from reads(const)
    names = set()
    for value in list(vars(module).values()):
        if isinstance(value, types.FunctionType) and value.__module__ == module.__name__:
            names.update(reads(value.__code__))
        if isinstance(value, type) and value.__module__ == module.__name__:
            typing.get_type_hints(value)
    return {n for n in names if not hasattr(module, n) and not hasattr(builtins, n)}
";

/// Why (decision 525): a component that names another's stream or event holds
/// angzarr's own `Cover` or `Sequence`, as the scheduler's messages do. The
/// project imports whole, no name of it is undefined, and each such field goes to
/// its plain type and back as any other message's does: generation that reports
/// success for a module that fails at its first event is found only in production.
#[test]
fn test_a_field_of_angzarrs_own_address_types_converts_both_ways() {
    let files = scaffold_python(&descriptors(ADDRESSED), ADDRESSED, &app("alarms")).unwrap();
    let dir = TestDir::new(concat!(env!("CARGO_PKG_NAME"), "-python-addressed"));
    let write = |path: &str, text: &str| {
        let path = dir.join(path);
        crate::common::create_dir_all(path.parent().unwrap()).unwrap();
        crate::common::write(path, text).unwrap();
    };
    for file in files.iter().filter(|f| f.path.ends_with(".py")) {
        if matches!(file.owner, Owner::User | Owner::Generated) {
            write(&file.path, &file.source);
        }
    }
    for package in [
        "",
        "/proto",
        "/proto/io",
        "/proto/io/angzarr",
        "/proto/io/angzarr/v1",
    ] {
        write(&format!("src/angzarr{package}/__init__.py"), "");
    }
    write("src/angzarr/router.py", ROUTER);
    write("src/pb2.py", PB2);
    write("src/undefined.py", UNDEFINED);
    write(
        "src/angzarr/proto/io/angzarr/v1/types_pb2.py",
        "from pb2 import message\n\
         UUID = message('UUID', value=b'')\n\
         Cover = message('Cover', aggregate='', root=UUID(), edition='')\n\
         Sequence = message('Sequence', sequence=0)\n",
    );
    write(
        "src/angzarr_alarms/_gen/addressed/v1/addressed_pb2.py",
        "from pb2 import message\n\
         from angzarr.proto.io.angzarr.v1.types_pb2 import Cover, Sequence\n\
         AlarmState = message('AlarmState', target=Cover())\n\
         Arm = message('Arm', target=Cover())\n\
         Armed = message('Armed', target=Cover(), previous=Cover(), copies=[], at_sequence=Sequence())\n",
    );
    write(
        "src/check.py",
        "import sys\n\
         sys.path.insert(0, sys.argv[1])\n\
         from angzarr.proto.io.angzarr.v1 import types_pb2 as t\n\
         from angzarr_alarms._gen import domain as d\n\
         from angzarr_alarms._gen.addressed.v1 import addressed_pb2 as pb\n\
         from angzarr_alarms._gen.addressed.v1 import alarm_angzarr as dispatch\n\
         from undefined import undefined\n\
         for module in (d, dispatch):\n\
         \x20   assert undefined(module) == set(), (module, undefined(module))\n\
         order = t.Cover(aggregate='order', root=t.UUID(value=b'r'))\n\
         forked = t.Cover(aggregate='order', edition='what-if')\n\
         wire = pb.Armed(target=order, copies=[order, forked], at_sequence=t.Sequence(sequence=7))\n\
         plain = d.Armed(\n\
         \x20   target=d.Cover(aggregate='order', root=d.UUID(value=b'r'), edition=None),\n\
         \x20   previous=None,\n\
         \x20   copies=(\n\
         \x20       d.Cover(aggregate='order', root=d.UUID(value=b'r')),\n\
         \x20       d.Cover(aggregate='order', root=None, edition='what-if'),\n\
         \x20   ),\n\
         \x20   at_sequence=d.Sequence(sequence=7),\n\
         )\n\
         assert dispatch._to_Armed(wire) == plain, dispatch._to_Armed(wire)\n\
         assert dispatch._to_Armed(dispatch._from_Armed(plain)) == plain\n\
         back = dispatch._from_Armed(plain)\n\
         assert type(back.target) is t.Cover and type(back.target.root) is t.UUID\n\
         assert type(back.at_sequence) is t.Sequence\n\
         print('ok')\n",
    );
    let out = std::process::Command::new("python3")
        .arg("-I")
        .arg(dir.join("src/check.py"))
        .arg(dir.join("src"))
        .output()
        .expect("python3 on PATH");
    let said = String::from_utf8_lossy(&out.stderr);
    assert!(out.status.success(), "{said}");
    assert_eq!(String::from_utf8_lossy(&out.stdout), "ok\n");
}

/// buf generates every proto the reached ones import, used or not: a
/// pb2 module imports each of its file's imports (lone.proto imports
/// unused.proto, none of whose messages the aggregate reaches).
#[test]
fn test_buf_generates_every_import_of_a_reached_proto() {
    const LONE: &str = "pyimport/v1/lone.proto";
    let git = PythonApp {
        protos: ProtoInput::Git {
            url: "https://example.org/protos".to_string(),
            rev: "abc".to_string(),
        },
        ..app("lone")
    };
    let set = descriptors(&[LONE]);
    let protos = angzarr_codegen::python_protos(&set, &[LONE], &git).unwrap();
    assert_eq!(protos, [LONE, "pyimport/v1/unused.proto"]);
    let files = scaffold_python(&set, &[LONE], &git).unwrap();
    let buf = source(&files, "buf.gen.yaml");
    for proto in protos {
        assert!(buf.contains(&format!("      - {proto}\n")), "{buf}");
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
/// scalar as it is.
#[test]
fn test_a_map_converts_each_value_by_its_kind() {
    let files = till();
    let dispatch = source(&files, "till_angzarr.py");
    assert_has(
        dispatch,
        &[
            "drawers={k: _member(_d.Drawer, v, \"pyshop.v1.TillState.drawers\") for k, v in pb.drawers.items()},",
            "drawers={k: _number(_d.Drawer, v, \"pyshop.v1.TillState.drawers\") for k, v in value.drawers.items()},",
            "floats=dict(pb.floats)",
            "floats=dict(value.floats)",
        ],
    );
    let domain = source(&files, "/domain.py");
    assert!(
        domain.contains("    drawers: dict[str, Drawer] = _field(default_factory=dict)\n"),
        "{domain}"
    );
}

/// Why: a field whose type has no form in Python was written as
/// a name that nothing defines, and the scaffold said that it was done. It is refused,
/// whatever holds it, and the author is told which field it is; and so are two types
/// that would be one class, of which the second replaced the first in silence.
#[test]
fn test_a_type_that_has_no_form_in_python_is_refused_by_its_field() {
    const FILE: &str = "pytypes/v1/unwritten.proto";
    let set = descriptors(&[FILE]);
    let refused = |name: &str| scaffold_python(&set, &[FILE], &app(name)).unwrap_err();
    let unwritten = |message: &str, field: &str, type_name: &str| {
        CodegenError::Use(UseError::PythonTypeUnwritten {
            message: format!("pytypes.v1.{message}"),
            field: field.to_string(),
            type_name: format!("google.protobuf.{type_name}"),
        })
    };
    let choice = unwritten("Seared", "nothing", "NullValue");
    assert_eq!(refused("grill"), choice);
    let taken = CodegenError::Use(UseError::PythonNameTaken {
        name: "StackRow".to_string(),
        first: "pytypes.v1.Stack.Row".to_string(),
        second: "pytypes.v1.StackRow".to_string(),
    });
    assert_eq!(refused("rack"), taken);
    let protos = angzarr_codegen::python_protos(&set, &[FILE], &app("grill"));
    assert_eq!(protos, Err(choice));
}

/// Why: a field named as a word of Python's, `from` or `in`, can stand neither behind a
/// dot nor before an equals sign: its converters were no Python, and the project did not
/// start. The wire's field is read and set by its name.
#[test]
fn test_a_field_named_as_a_python_word_is_read_and_set_by_its_name() {
    const FILE: &str = "pywords/v1/words.proto";
    let set = descriptors(&[FILE]);
    let files = scaffold_python(&set, &[FILE], &app("transfer")).unwrap();
    let dispatch = source(&files, "transfer_angzarr.py");
    for line in [
        "from_=getattr(pb, \"from\"),",
        "class_=getattr(pb, \"class\") if pb.HasField(\"class\") else None,",
        "in_=tuple(getattr(pb, \"in\")),",
        "is_=dict(getattr(pb, \"is\")),",
        "**{\"from\": value.from_},",
        "**{\"with\": None if value.with_ is None else _from_Move(value.with_)},",
    ] {
        assert!(dispatch.contains(line), "{line}: {dispatch}");
    }
}

/// Why: a projector may be declared in a file of its own, which names its events and none
/// of whose messages reaches the wire: no message types are made of it.
#[test]
fn test_a_projector_needs_only_the_files_of_its_events() {
    const DUO: &[&str] = &[
        "duo/v1/left.proto",
        "duo/v1/right.proto",
        "duo/v1/view.proto",
    ];
    let set = descriptors(DUO);
    let protos = angzarr_codegen::python_protos(&set, DUO, &app("projector-duo-view")).unwrap();
    assert_eq!(protos, DUO[..2]);
}

/// Why: Python has types of its own for a time and a span, which every author knows. A
/// field is one of them whatever holds it, and goes through the library's conversion, which
/// refuses a time without its zone.
#[test]
fn test_a_time_and_a_span_are_pythons_own_in_every_shape() {
    const FILE: &str = "p/box.proto";
    let source_ = "syntax = \"proto3\"; package p; import \"io/angzarr/v1/options.proto\";\n\
         import \"google/protobuf/timestamp.proto\"; import \"google/protobuf/duration.proto\";\n\
         message Box { option (io.angzarr.v1.component) = \
         {component_name: \"box\" aggregate: {aggregate: \"box\"}};\n\
         message Takes { Put put = 1; } }\n\
         message Put { option (io.angzarr.v1.command) = {};\n\
         google.protobuf.Timestamp datetime = 1; repeated google.protobuf.Timestamp all = 2;\n\
         map<string, google.protobuf.Duration> steps = 3; google.protobuf.Duration timedelta = 4; }\n";
    let set = descriptors_of(&[(FILE, source_)], &[FILE]);
    let files = scaffold_python(&set, &[FILE], &app("box")).unwrap();
    assert_has(
        source(&files, "/domain.py"),
        &[
            "from datetime import datetime as _datetime",
            "from datetime import timedelta as _timedelta",
            "datetime: _datetime | None = None",
            "all: tuple[_datetime, ...] = ()",
            "steps: dict[str, _timedelta] = _field(default_factory=dict)",
            "timedelta: _timedelta | None = None",
        ],
    );
    assert_has(
        source(&files, "box_angzarr.py"),
        &[
            "datetime=_az.from_timestamp(pb.datetime) if pb.HasField(\"datetime\") else None,",
            "datetime=None if value.datetime is None else _az.to_timestamp(value.datetime),",
            "all=tuple(_az.from_timestamp(v) for v in pb.all),",
            "all=[_az.to_timestamp(v) for v in value.all],",
            "steps={k: _az.from_duration(v) for k, v in pb.steps.items()},",
            "steps={k: _az.to_duration(v) for k, v in value.steps.items()},",
        ],
    );
}

/// Why: what the library gives the logic stands beside the author's types in one module,
/// where one of the same name would replace the other. The author's keeps its name, for it
/// is the one that he and his users say, and the library's has another; which names clash
/// depends on what the component does.
#[test]
fn test_a_message_named_as_what_the_library_gives_keeps_its_name() {
    const BELL: &[&str] = &["bell/v1/bell.proto"];
    let bell = |name: &str| {
        scaffold_python(&descriptors(BELL), BELL, &app(name)).unwrap_or_else(|e| panic!("{e:?}"))
    };
    let ringer = bell("reactor-ringer");
    let logic = source(&ringer, "/default_ringer.py");
    assert_has(
        logic,
        &[
            "def skip(self, event: Skip, ctx: ReactorContext) -> None:",
            "def skip_verdict(self, event: Skip, ctx: ReactorContext) -> AngzarrDeliver | AngzarrSkip:",
        ],
    );
    let interface = source(&ringer, "/logic.py");
    assert_has(
        interface,
        &["``AngzarrSkip()`` says that it was done before."],
    );
    let till = bell("agg-till");
    let logic = source(&till, "/default_till.py");
    let sell = "def sell(self, cmd: Sell, state: State, ctx: AngzarrCommandContext) \
                -> list[SellEmits] | SellRefuses:";
    assert_has(logic, &[sell]);
    let seller = bell("policy-seller");
    let logic = source(&seller, "/default_seller.py");
    assert_has(
        logic,
        &[
            "from uuid import UUID as PythonUUID",
            "def alarm(self, event: Alarm, ctx: PolicyContext) \
             -> list[tuple[StreamRoot | PythonUUID, Sell | UUID]]:",
        ],
    );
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
    assert_has(logic, &["-> list[tuple[StreamRoot | UUID, Tallied]]: ..."]);
    let dispatch = source(&files, "pages_tally_policy_angzarr.py");
    assert_has(
        dispatch,
        &[
            "_COMMANDS = {}",
            "_SENT_FACTS = {_d.Tallied: _from_Tallied,}",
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
        format!("2a{:02x}{inner}", inner.len() / 2)
    };
    assert!(hex.contains(&sources(&["ledger", "audit"])), "{hex}");
}

// ------------------------------------------------------------- refusals

/// The toy buy-in (`tests/fixtures/buyin`): the buy-in aggregate is the source
/// of the BuyInWallet policy, whose target, the wallet, takes Deposit, Hold and
/// CaptureHeld, Hold refusing with InsufficientFunds.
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
/// each once, the event that led to the command (ruling 678), and its
/// `RefusalContext`. The library takes one fact for the stream of that event, or
/// nothing: never a list, nor a command.
#[test]
fn test_a_policy_must_answer_each_refused_command() {
    let files = buyin_python("policy-wallet-table");
    let logic = source(&files, "/logic.py");
    assert!(!logic.contains("(Protocol):"), "{logic}");
    assert_has(
        logic,
        &[
            "@abstractmethod def refused(self, command: SeatPlayer, refusal: TableFull, \
             event: Captured | None, ctx: RefusalContext) -> RefundCaptured | None: ...",
            "``refused`` is called when a command that it sent was refused. It gets the",
        ],
    );
    assert_eq!(logic.matches("def refused(").count(), 1, "{logic}");
    assert!(!logic.contains("_refused("), "{logic}");
    let implementation = implementation(&files).source.as_str();
    assert_has(
        implementation,
        &[
            "def refused(self, command: SeatPlayer, refusal: TableFull, \
             event: Captured | None, ctx: RefusalContext) -> RefundCaptured | None: \
             raise NotImplementedError # TODO: answer the refusal",
        ],
    );
    assert_eq!(implementation.matches("def refused(").count(), 1);
    let domain = source(&files, "/domain.py");
    assert!(
        domain.contains("from angzarr.router import RefusalContext as RefusalContext"),
        "{domain}"
    );
    for gone in ["CommandContext", "Reaction"] {
        assert!(!domain.contains(gone), "{gone}:\n{domain}");
    }
    let dispatch = source(&files, "wallet_table_policy_angzarr.py");
    assert_has(
        dispatch,
        &[
            "_SENT_COMMANDS = {\"buyin.v1.SeatPlayer\": (_buyin_dot_v1_dot_buy__in__pb2.SeatPlayer, _to_SeatPlayer),}",
            "_TYPED_REFUSALS = {\"buyin.v1.TableFull\": (_buyin_dot_v1_dot_buy__in__pb2.TableFull, _to_TableFull),}",
            "def _on_refused(command, refusal, ctx):",
            "return _compensation(logic.refused(*_refused(command, refusal, ctx)))",
            "dispatch.on_refused(_on_refused)",
            // A refusal that is not a typed one of a command it sends is a
            // bug, never a declined answer.
            "_unpacked(_SENT_COMMANDS, command, \"refused-command-unknown\")",
            "_unpacked(_TYPED_REFUSALS, refusal, \"refusal-unknown\")",
            "The refusal of a command it sent is converted into its one callback's arguments",
        ],
    );
    for gone in ["hasattr", "_fact(", "refusal.command", "refusal.response"] {
        assert!(!dispatch.contains(gone), "{gone}:\n{dispatch}");
    }
    assert_parses("wallet_table_policy_angzarr.py", dispatch);
    assert_parses("logic.py", logic);
}

/// What answers a refusal goes to the stream whose event led to it, so it is a fact that
/// the followed aggregate takes, here the wallet's RefundCaptured and not the table's
/// SeatPlayer; the dispatch registers its one callback once, for every command it sends.
#[test]
fn test_a_policys_refusal_callback_answers_a_fact_of_its_source_alone() {
    let files = buyin_python("policy-wallet-table");
    let logic = source(&files, "/logic.py");
    assert_eq!(logic.matches("def refused(").count(), 1, "{logic}");
    // Its reactions send only what its target takes.
    assert_has(
        logic,
        &[
            "ctx: PolicyContext) -> list[tuple[StreamRoot | UUID, SeatPlayer | RefundCaptured]]: ...",
            "ctx: RefusalContext) -> RefundCaptured | None: ...",
        ],
    );
    for foreign in ["RecordBuyInRefused", "CaptureHeld"] {
        assert!(!logic.contains(foreign), "{foreign}:\n{logic}");
    }
    let dispatch = source(&files, "wallet_table_policy_angzarr.py");
    assert_has(
        dispatch,
        &["_COMPENSATIONS = {_d.RefundCaptured: _from_RefundCaptured,}"],
    );
    assert_eq!(
        dispatch.matches("dispatch.on_refused(").count(),
        1,
        "{dispatch}"
    );
    assert_eq!(dispatch.matches("def _on_refused(").count(), 1);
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

/// A callback takes the choice of the refusals that its command names.
#[test]
fn test_a_callback_takes_a_choice_of_the_refusals_of_what_its_policy_sends() {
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
             event: Noted | None, ctx: RefusalContext) -> Arrived | None: ...",
        ],
    );
    let implementation = implementation(&files);
    assert_has(
        &implementation.source,
        &["ctx: RefusalContext) -> Arrived | None:"],
    );
}

/// `--missing` keys a policy's one refusal callback by its name, not by the
/// type of its input (a choice, which a user may alias): absent, it is
/// added at the class's end; present, however its input is annotated, it is
/// neither added again nor reported obsolete.
#[test]
fn test_complete_finds_a_policys_refusal_callback_by_its_name() {
    let fresh = implementation(&buyin_python("policy-wallet-table")).clone();
    let callback = "    def refused(\n        self,\n        command: SeatPlayer,\n        refusal: TableFull,\n        event: Captured | None,\n        ctx: RefusalContext,\n    ) -> RefundCaptured | None:\n        raise NotImplementedError  # TODO: answer the refusal\n";
    assert!(fresh.source.contains(callback), "{}", fresh.source);
    let without = fresh.source.replace(&format!("\n{callback}"), "");
    assert_ne!(without, fresh.source);
    let added = complete(&fresh, &without, Existing::Complete).unwrap();
    let added = added.completed.expect("the callback is added");
    assert_eq!(added, format!("{without}\n{callback}"));
    let aliased = fresh.source.replace(
        "command: SeatPlayer,\n        refusal: TableFull,",
        "command: TableCommand,\n        refusal: TableRefusal,",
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
        ("order_to_inventory_policy_angzarr.py", "_refused"),
        ("/domain.py", "RefusalContext"),
    ] {
        let found = source(&files, suffix);
        assert!(!found.contains(gone), "{suffix} has {gone}:\n{found}");
    }
    // Too long for a line: black's split.
    let dispatch = source(&files, "order_to_inventory_policy_angzarr.py");
    assert!(
        dispatch.contains(
            "def new_order_to_inventory_policy_dispatch(\n    logic: OrderToInventoryPolicy, name: str = \"policy-order-inventory\"\n) -> _az.PolicyDispatch:\n"
        ),
        "{dispatch}"
    );
}
